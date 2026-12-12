//! The admin / debug interface (ADR 0020): a read-only introspection surface
//! plus a small set of gated operator actions, served as HTTP/JSON on the node's
//! **dedicated admin port** (`RoleAddrs.admin`) — isolated from the client/dynamo
//! data edges so a deployment can firewall it off or bind it to a management
//! interface.
//!
//! Like the DynamoDB edge it is a *production-only I/O edge* (real tokio sockets +
//! the hand-rolled HTTP/1.1 helpers in [`crate::http`]); below the edge it only
//! **reads** node state (control + CP Raft, LSM/WAL) aggregated live at request
//! time, or drives an explicit, gated action. There is no auth yet — the
//! dedicated-port choice is what makes adding it later clean (assume the port is
//! bound to a trusted interface for now).
//!
//! It also serves the static **web dashboard** (ADR 0021) on `GET /` (and the
//! `/admin`, `/admin/ui` aliases): a self-contained single-page app that renders
//! the JSON below across the whole cluster via client-side fan-out, with CORS
//! enabled on every `/admin/*` response so the page (loaded from one node) can
//! read the others.
//!
//! Routes (`GET` read-only, `POST` actions):
//!
//! - `GET  /`                          — the web dashboard SPA (also `/admin/ui`)
//! - `GET  /admin/config`              — this node's ids, addresses, peers, configured backup/segment store (redacted), quiescence threshold, SigV4 auth state (access key ids only, never secrets), resolved OTLP endpoint (roadmap U-06)
//! - `GET  /admin/peers`              — every node's admin address (fan-out seed)
//! - `GET  /admin/status`              — the full replicated `Metadata`
//! - `GET  /admin/raft`                — control-plane Raft state
//! - `GET  /admin/raftkv`              — per hosted CP group Raft state
//! - `GET  /admin/txns`                — per hosted CP group transaction-tracker state (ADR 0018 §2/PR7)
//! - `GET  /admin/storage/lsm`         — LSM levels / SSTables / memtable (`?tablet=`)
//! - `GET  /admin/storage/control`     — control-plane system-keyspace engine stats (ADR 0038 PR4)
//! - `GET  /admin/storage/wal`         — WAL segments + sizes (`?tablet=`)
//! - `GET  /admin/storage/wal/segment` — decoded WAL records (`?tablet=&seg=`)
//! - `GET  /admin/storage/key`         — on-disk versions of a key (`?tablet=&key=`)
//! - `GET  /admin/storage/scan`        — first N live pairs (`?tablet=&start=&limit=`)
//! - `GET  /admin/system-table`        — browse the control-plane system keyspace (`?kind=&after=&limit=`, ADR 0038 addendum)
//! - `GET  /admin/backups`             — the replicated backup catalog: id, name, table, status, per-tablet progress (including split re-planning, ADR 0059 §6), sizes, creation time (ADR 0059 §3/§4; pure observer — the DynamoDB wire surface, `CreateBackup`/`DescribeBackup`/`ListBackups`/`DeleteBackup`, is Train 1 PR④, `animusd::dynamo`)
//! - `GET  /admin/restores`            — the replicated restore catalog: id, backup id, source/target table, status, destination tablet + its live state (ADR 0059 §7, Train 2; pure observer — the DynamoDB wire surface, `RestoreTableFromBackup`, is `animusd::dynamo::restore_table_from_backup`)
//! - `GET  /admin/metrics`             — the metrics snapshot as JSON, plus per-tablet `stream_change_rates` (ADR 0042 §14, growth PR3 Fork F) and `request_rates` (W-09, ADR 0034 amendment), plus `request_latency` (per op class and status histograms, ADR 0015 amendment)
//! - `GET  /admin/metrics/history`     — periodic snapshots, ~2h ring buffer (ADR 0021 sparklines)
//! - `GET  /admin/health`              — readiness: 503 until the control plane has had a RECENT leader, and 503 for good once a consensus-loop task has panicked (`consensus_task_panics`, issue #1220) (`leader_within` hysteresis, issue #595) — the Kubernetes readiness probe (ADR 0060); also carries the advisory `hosting_ramp` boolean plus `hosting_ramp_{hosted,deferred,unsettled}` counts (ADR 0078 section 3, staggered hosting), which never affect the verdict
//! - `GET  /admin/ready`               — data-plane readiness (issue #1274): 200 when this node can serve the DynamoDB wire, i.e. it has synced `Metadata` at least once and no consensus-loop task has panicked; deliberately NOT gated on a recent control-plane leader (`control_leader_recent` is a diagnostic only). The operator's `readinessProbe`; `/admin/health` keeps the stricter control-leader semantics
//! - `GET  /admin/live`                — liveness: 200 whenever this admin server can answer at all, independent of control-leader knowledge, hosting, or role — the Kubernetes liveness probe (ADR 0060's 2026-09-07 amendment, issue #710; `/admin/health` must never back a liveness probe, since a healthy joining process can go a full `advance_control_growth` reconcile cycle with no known leader)
//! - `POST /admin/tablet/split`        — `{tablet, split_key}`
//! - `POST /admin/stream/grow`         — `{table}` — split every tablet of a streamed table at its byte-weighted median (ADR 0042 §14, growth PR3)
//! - `POST /admin/storage/flush`       — `{tablet}`
//! - `POST /admin/storage/compact`     — `{tablet}`
//! - `POST /admin/raftkv/reconfigure`  — `{tablet, voters}`
//! - `POST /admin/tablet/force-new-config` — `{tablet, acknowledge_data_loss?, expect_last_log_index?}` — ADR 0077 phase 2: recover a tablet group that lost its voter majority from THIS node's replica (plan unless acknowledged)
//! - `GET  /admin/member/drain-status` — decommission poll `?node=` (ADR 0032 PR3)
//! - `POST /admin/drain`               — `{node}`
//! - `POST /admin/member/add`          — `{node, labels?}` — online growth (ADR 0030)
//! - `POST /admin/member/remove`       — `{node}` — decommission (ADR 0032 PR3)
//! - `GET  /admin/control/members`     — live control-plane voters + address book (ADR 0037 PR3)
//! - `POST /admin/control/member/add`    — `{node?, addr}` — grow the control group (ADR 0037 PR3; `node` optional since the ADR 0037 hardening trio's PR3, allocator-minted)
//! - `POST /admin/control/member/remove` — `{node}` — shrink the control group (ADR 0037 PR3)
//! - `GET  /admin/cluster-version`       — ADR 0073 Phase 2: active cluster version, per-node recorded range + build, safe target, Finalize blockers (any node; the control leader adds its live observation table)
//! - `GET  /admin/roll-health`           — ADR 0073 Phase 3 (D2): the server-side "safe to touch the next node" verdict (`ok` + named `reasons`, control quorum, member statuses, tablet ladder counts, this node's own group catch-up); read-only, never a probe; `GET /admin/cluster-version` also carries a derived `roll` object (phase, on_new, remaining, down, blockers, health)
//! - `GET  /admin/capacity`             — ADR 0079 section 1: every data member's declared placement capacity (`weight`, `max_replicas`), the replicas it holds, and whether placement reads capacity yet (`Gate::NodeCapacity` open); `animus cluster capacity`
//! - `POST /admin/cluster-version/finalize` — `{to?, expected?}` — raise the cluster version one step (local-control-leader-only, not relayed; 409 names every blocker, and the leader on a non-leader)
//! - `POST /admin/data/dynamo`         — run a DynamoDB op `{op, payload}` (ADR 0021), item API or Streams read API alike (ADR 0042)
//! - `POST /admin/data/drop-table`     — drop a table's schema `{table}` (ADR 0021)
//! - `POST /admin/data/seed`           — bulk-write synthetic DynamoDB items `{count, …}` (ADR 0021)
//! - `GET  /admin/credentials`         — the replicated credential catalog: id, policy, enabled, rotation state — **never secrets** (ADR 0066 §6)
//! - `POST /admin/credentials`         — `{id, secret, policy?, enabled?}` — create/redefine a credential (ADR 0066 §1/§2)
//! - `POST /admin/credentials/rotate`  — `{id, new_secret, grace_secs}` — rotate a credential's secret with a dual-secret grace window
//! - `POST /admin/credentials/revoke`  — `{id}` — revoke a credential outright
//! - `GET  /admin/backup-store`        — this node's configured backup store (redacted), a bounded local object count/bytes, and the backup janitor's own live phase (ADR 0059 §1/§3, roadmap U-07)
//! - `GET  /admin/ttl`                 — this node's own TTL reaper phase/cursor/counters, every TTL-enabled table, and the tablets this node leads of one (ADR 0051, roadmap U-07)
//! - `GET  /admin/gc`                  — the DynamoDB Streams segment janitor's own live phase/counters (ADR 0042 §10/ADR 0043 §A9, roadmap U-07)
//! - `GET  /admin/segment-store`       — this node's configured stream-segment store (redacted), the shard→replica placement it sees (`cluster` kind only), and a bounded local object count/bytes (ADR 0043 §A7b, roadmap U-07)

use std::collections::BTreeMap;
use std::time::Duration;

use animus_control::ColumnType;
use animus_control::MetaCommand;
use animus_control::syskv;
use animus_dynamo::wire::{base64url_decode, base64url_encode};
use animus_dynamo::{AttributeValue, Item};
use animus_env::Env;
#[cfg(feature = "server")]
use animus_env::MaybeTlsStream;
use animus_env::NodeId;
use animus_env::PRIMARY_STREAM;
use animus_node::host::AdminHost;
use animus_node::host::RelayClient;
use animus_storage::{StorageError, WalRecordView};
use animus_tablet::{TOKEN_BYTES, TabletId};
use async_trait::async_trait;
use futures::StreamExt;
use serde::Deserialize;
use serde_json::{Value, json};
use tokio::io::{AsyncRead, AsyncWrite};
#[cfg(feature = "server")]
use tokio::net::TcpListener;
use tracing::Instrument;

use crate::authz;
use crate::http;
use crate::{AdminInfo, ClientCtx, ClientResponse};

/// This group's Raft state for the `/admin/raftkv` view (ADR 0020). Built by
/// [`crate::CpGroup::raft_view`] over either engine arm.
#[derive(serde::Serialize)]
pub(crate) struct CpRaftView {
    pub(crate) tablet: u64,
    /// The `raftkv` id of the node hosting this replica (since ADR 0026 Stage
    /// B / ADR 0028 a tablet's CP group member id **is** simply this base id —
    /// no derived-id translation needed). `/admin/raftkv` is node-local (ADR
    /// 0031 PR2: `ClusterEdgeState` is always per-node, in `--cluster N`
    /// exactly as in one-process-per-node), so every entry in a given
    /// response already belongs to the answering node — but the dashboard's
    /// cross-node fan-out (ADR 0021) merges responses from every node into
    /// one view, and a client cannot infer which physical node a merged
    /// entry came from just from which admin port happened to answer, so this
    /// field is still carried explicitly.
    pub(crate) node: NodeId,
    pub(crate) backend: &'static str,
    pub(crate) role: String,
    pub(crate) is_leader: bool,
    pub(crate) leader: Option<NodeId>,
    pub(crate) term: u64,
    pub(crate) commit_index: u64,
    pub(crate) last_applied: u64,
    /// How far this replica's own **engine** has applied — the watermark the
    /// ADR 0055 eventual-read freshness gate (`stale_read_ready`) compares
    /// against this replica's own `commit_index`, and so the state an
    /// eventually-consistent read actually observes (`last_applied` above is
    /// the Raft core's, which leads the engine by the apply task's lag). A
    /// pure observer; lets a test prove *every replica* of a group holds
    /// the leader's committed state, which polling a node address cannot.
    pub(crate) engine_applied_index: u64,
    pub(crate) durable_index: u64,
    pub(crate) snapshot_index: u64,
    pub(crate) log_len: usize,
    pub(crate) voters: Vec<NodeId>,
    /// This tablet's current **learner** set (ADR 0058 Train 1's reconciler
    /// adoption) — non-voting members mid-catch-up on their way into
    /// `voters`, or a node the leader is about to add/promote/remove as its
    /// own `reconfigure_step`'s single-step-per-tick sequencing progresses.
    /// Empty on a converged group. Purely observational — this view never
    /// drives anything.
    pub(crate) learners: Vec<NodeId>,
    /// The peers this replica — while it leads — still owes a removal
    /// notification (issue #1061's `departing` bookkeeping): removed voters
    /// it is still telling. Empty on a follower and on a converged group. A
    /// pure observer.
    pub(crate) departing: Vec<NodeId>,
    /// The peers this replica — while it leads — has a chunked
    /// `InstallSnapshot` transfer in flight to. Empty on a follower and on
    /// an idle group; a group that keeps naming a peer here at zero write
    /// rate is re-offering an image the peer keeps declining. A pure observer.
    pub(crate) snapshot_transfer_peers: Vec<NodeId>,
    /// This tablet's live key count — **the cheap, non-materializing
    /// `CpGroup::approx_key_count` estimate by default**, the exact
    /// `local_pairs` count under `?exact=1` (see `CpGroup::raft_view` for
    /// why the polled default must not materialize). Purely informational
    /// display now — `auto_split_loop` no longer gates on a key-count
    /// threshold (the former `--auto-split K` flag was removed; only bytes
    /// and, for streamed tables, change-rate trigger a split). `None` on the
    /// **memory** backend, which has no cheap counter — `?exact=1` answers
    /// there (and on either backend) precisely.
    pub(crate) key_count: Option<usize>,
    /// This tablet's total byte size — **the cheap `CpGroup::approx_bytes`
    /// estimate by default** (ADR 0034's own auto-split gate, on either
    /// backend), the exact sum of `key.len() + value.len()` over
    /// `local_pairs` under `?exact=1`. The two differ in scope as well as
    /// precision: the estimate is **base-scoped** (ADR 0034 deliberately
    /// excludes change-log churn), while the exact sum covers every kind in
    /// the tablet's own engine.
    pub(crate) byte_size: Option<u64>,
    /// Whether this replica currently considers its group quiesced (ADR
    /// 0044 phase-1 PR7). A pure, frozen-accessor read — building this view
    /// never itself wakes the group (fork F: an operator's browser tab must
    /// not un-quiesce a fleet every dashboard poll); this field exists
    /// specifically to surface that the feature is working, the operator's
    /// own diagnostic.
    pub(crate) quiesced: bool,
    /// Whether this replica's boot-time cluster check permanently refused it
    /// as a voter (`RaftCore::refused_as_voter`): it replicates but never
    /// votes or campaigns, so the group runs a voter short. Sticky until the
    /// replica is re-admitted through the learner path. A pure observer;
    /// `Metric::CpGroupsRefusedAsVoter` counts these per node.
    pub(crate) refused_as_voter: bool,
    /// Whether this replica's WAL is suspect after an ENOSPC
    /// (`RaftKvNode::is_storage_full`, R-01 (d)): the group refuses writes with
    /// a named `StorageFull` error and acks nothing until it has rewritten its
    /// WAL onto free space, which it does by itself, without a restart. A pure
    /// observer.
    pub(crate) storage_full: bool,
    /// Every distinct voter configuration this replica has adopted, in
    /// adoption order (issue #596) — each entry the sorted `String` node ids
    /// of one voter set, oldest first, dropping the timestamp `RaftKvNode::
    /// voter_history` also carries (not wire-facing here; the ordering alone
    /// is what a caller needs). A pure diagnostic like `quiesced` above:
    /// building this view never wakes a quiesced group. Exists so a caller
    /// (a test, or an operator) can prove a transient over-replicated
    /// intermediate genuinely occurred without racing an external poll
    /// against how fast the reconciler happens to converge past it — see
    /// `RaftKvNode::voter_history`'s doc for the full incident this closes.
    pub(crate) voter_history: Vec<Vec<String>>,
    /// Every distinct **(voters, learners)** pair this replica has adopted,
    /// in adoption order (issue #944) — each entry `(voters, learners)`
    /// (both the sorted `String` node ids), oldest first. Unlike
    /// `voter_history` above (sampled once per consensus-loop tick, which
    /// is fine-grained enough for a voter-set change but NOT for a
    /// learner-set change — see `RaftKvNode::membership_history`'s doc for
    /// why), this is a thin passthrough to `RaftCore::config_history`,
    /// recorded synchronously at the one real mutation site
    /// (`apply_config`), so it lets a caller prove a member passed through
    /// ADR 0058 Train 1's learner phase before it was ever a voter, durably,
    /// without racing an external poll against how fast the reconciler
    /// promotes it — see `crates/animusd/tests/learner_reconfigure.rs` for
    /// the flake this closes.
    pub(crate) membership_history: Vec<(Vec<String>, Vec<String>)>,
}

/// One entry of a group's `pending: BTreeMap<TxnId, (record_key, created_ts)>`
/// (ADR 0018 §2/PR5's `TxnTracker`) for the `/admin/txns` view (ADR 0018 §2/
/// PR7). Built by [`crate::CpGroup::txn_view`].
#[derive(serde::Serialize)]
pub(crate) struct PendingTxnView {
    /// `Debug`-formatted `TxnId` (`{ts, node}`) — a stable, if not pretty,
    /// display; this is a debug surface, not a wire-facing identifier.
    pub(crate) txn_id: String,
    /// [`key_display`] of the record's own logical key (this tablet's the
    /// anchor, so it lives in this tablet's own scope).
    pub(crate) record_key: String,
    /// The record's own stage-time HLC wall clock, in milliseconds.
    pub(crate) created_wall_ms: u64,
    /// How long this record has sat `Pending`, in milliseconds, as of this
    /// node's own clock at request time.
    pub(crate) age_ms: u64,
    /// Whether `age_ms` has passed `RECOVERY_GRACE` — i.e. whether any actor
    /// encountering this record's intents is now eligible to push it to a
    /// decision (`ClientCtx::txn_recover`), not merely decline as still
    /// in-flight.
    pub(crate) past_grace: bool,
    /// `"{table}: {start}..{end}"` per participant this transaction staged
    /// (`TxnRecordView::intent_spans`), or `None` if the record's own
    /// `intent_spans` couldn't be read (e.g. a mid-election leader) — a
    /// best-effort barrier-gated read per pending entry, acceptable here
    /// since a tablet anchors only a handful of pending transactions at
    /// once; unlike `pending_txns()`/`unresolved_decided()` themselves
    /// (cheap lock-and-clone, no barrier), this one field costs a real
    /// ReadIndex round trip.
    pub(crate) intent_spans: Option<Vec<String>>,
}

/// One entry of a group's `unresolved_decided: BTreeMap<TxnId, (record_key,
/// outcome)>` (ADR 0018 §2/PR5's `TxnTracker`) for the `/admin/txns` view.
#[derive(serde::Serialize)]
pub(crate) struct UnresolvedTxnView {
    pub(crate) txn_id: String,
    pub(crate) record_key: String,
    /// `"Committed{commit_ts: ..}"` or `"Aborted"` (`Debug`-formatted
    /// `TxnOutcome`).
    pub(crate) outcome: String,
}

/// This group's transaction-tracker view for `/admin/txns` (ADR 0018 §2/PR7,
/// the observability surface PR4/PR5's own amendments deferred to this PR) —
/// the read-only counterpart to `CpRaftView`, built the same way
/// (`crate::CpGroup::txn_view`, one entry per hosted tablet, merged
/// cluster-wide client-side exactly like `/admin/raftkv` — see that route's
/// own doc for why `node` is carried explicitly). **Read-only**: no
/// manual-resolution POST action exists (deferred, ADR 0018 PR7 amendment) —
/// use the existing `txn_resolver_loop`/`ClientCtx::txn_recover` machinery,
/// which already drives every record here to a decision past
/// `RECOVERY_GRACE` with no operator action needed.
#[derive(serde::Serialize)]
pub(crate) struct CpTxnView {
    pub(crate) tablet: u64,
    pub(crate) node: NodeId,
    pub(crate) pending: Vec<PendingTxnView>,
    /// At most the request's `limit` entries (see `txns_view`).
    pub(crate) unresolved_decided: Vec<UnresolvedTxnView>,
    /// Exact size of the group's decided-with-no-local-resolve map.
    pub(crate) unresolved_decided_total: usize,
    /// Whether `unresolved_decided` was cut at the limit.
    pub(crate) unresolved_decided_truncated: bool,
    /// Exact count of decided records not yet settled (`Gate::TxnSettled`).
    pub(crate) unsettled_total: usize,
    /// Exact count of Settled stubs awaiting the reaper.
    pub(crate) settled_total: usize,
}

/// `GET /admin/txns` list cap when `?limit=` is absent.
const TXN_VIEW_DEFAULT_LIMIT: usize = 200;
/// The largest `?limit=` honoured.
const TXN_VIEW_MAX_LIMIT: usize = 5000;

/// Accept loop for the admin HTTP endpoint. One task per connection; HTTP/1.1
/// keep-alive lets a client reuse the connection (mirrors `dynamo::serve`).
///
/// **TLS (ADR 0064, S-01 commit 2)**: `tls` is the admin port's own
/// **server-only** acceptor (`animus_env::TlsMaterial::server_acceptor`) —
/// `None` (the default) is plain TCP, byte-for-byte unchanged. A failed
/// handshake (a plain-TCP dial into a TLS listener, or any other TLS
/// error) is logged at `warn` with the peer's address and the connection
/// dropped; the loop keeps serving every other connection. **A failed
/// `accept()` itself also never stops this loop** (issue #592,
/// `crate::ACCEPT_ERROR_BACKOFF`'s own doc) — it now genuinely mirrors
/// `animus_env::prod::spawn_accept`'s contract, which this doc comment
/// used to claim without the code actually doing it.
#[cfg(feature = "server")]
pub(crate) async fn serve(
    listener: TcpListener,
    ctx: ClientCtx,
    tls: Option<tokio_rustls::TlsAcceptor>,
) {
    // R-01 (d), ADR 0074 §2: bounded like the DynamoDB listener (a `503`, then
    // close; TLS closes outright), against `max_admin_connections`.
    let gate = crate::overload::CountGate::new(ctx.overload.limits.max_admin_connections);
    let shed_response = tls.is_none().then(|| {
        crate::overload::shed_response(
            "text/plain; charset=utf-8",
            "the admin listener is at its connection limit (max_admin_connections); retry",
        )
    });
    loop {
        match listener.accept().await {
            Ok((stream, peer_addr)) => {
                let Some(conn_permit) = gate.try_acquire() else {
                    ctx.overload
                        .metrics
                        .incr(animus_env::Metric::OverloadShedAdminConnCap);
                    crate::overload::shed_connection(
                        stream,
                        shed_response.clone(),
                        &ctx.overload.shed_tasks,
                    );
                    continue;
                };
                let ctx = ctx.clone();
                let tls = tls.clone();
                tokio::spawn(async move {
                    let _conn_permit = conn_permit;
                    let stream = match tls {
                        None => MaybeTlsStream::Plain(stream),
                        Some(acceptor) => match acceptor.accept(stream).await {
                            Ok(s) => MaybeTlsStream::Tls(Box::new(s.into())),
                            Err(err) => {
                                tracing::warn!(
                                    ?err,
                                    %peer_addr,
                                    "admin TLS handshake failed (dropping connection)"
                                );
                                return;
                            }
                        },
                    };
                    if let Err(err) = handle_conn(stream, ctx).await {
                        tracing::debug!(?err, "admin connection closed");
                    }
                });
            }
            Err(err) => {
                tracing::warn!(?err, "admin accept failed (retrying)");
                tokio::time::sleep(crate::ACCEPT_ERROR_BACKOFF).await;
            }
        }
    }
}

#[cfg(feature = "server")]
async fn handle_conn<S: AsyncRead + AsyncWrite + Unpin>(
    mut stream: S,
    ctx: ClientCtx,
) -> std::io::Result<()> {
    let mut buf = Vec::new();
    loop {
        let Some(request) = http::read_http_request(&mut stream, &mut buf).await? else {
            return Ok(()); // clean EOF
        };
        let keep_alive = request.keep_alive;
        // CORS preflight: the dashboard's cross-node fan-out (ADR 0021) may send an
        // `OPTIONS` before a `POST` action. Answer it with the CORS headers + no body.
        if request.method == "OPTIONS" {
            http::write_response_with(
                &mut stream,
                204,
                "text/plain",
                "",
                keep_alive,
                http::CORS_HEADERS,
            )
            .await?;
            if !keep_alive {
                return Ok(());
            }
            continue;
        }
        // The dashboard's CSS/JS assets (ADR 0021), served self-contained from the
        // admin port under exact paths. Checked before `is_ui_path` below, since
        // that function's `/admin/ui/` prefix match would otherwise swallow these.
        if request.method == "GET"
            && let Some((content_type, body)) = static_asset(&request.path)
        {
            http::write_response_with(
                &mut stream,
                200,
                content_type,
                body,
                keep_alive,
                http::CORS_HEADERS,
            )
            .await?;
            if !keep_alive {
                return Ok(());
            }
            continue;
        }
        // The static web dashboard asset (ADR 0021), served self-contained from the
        // admin port. A pure client of the `/admin/*` JSON below.
        if request.method == "GET" && is_ui_path(&request.path) {
            http::write_response_with(
                &mut stream,
                200,
                "text/html; charset=utf-8",
                crate::dashboard::HTML,
                keep_alive,
                http::CORS_HEADERS,
            )
            .await?;
            if !keep_alive {
                return Ok(());
            }
            continue;
        }
        // ADR 0080 section 5 (4.7): a separate in-flight gate on admin
        // handlers, with the probe routes exempt.
        let _admin_permit = if admin_gate_exempt(&request.path) {
            None
        } else {
            match ctx.overload.admin_inflight.try_acquire() {
                Some(p) => Some(p),
                None => {
                    ctx.overload
                        .metrics
                        .incr(animus_env::metrics::Metric::OverloadShedAdminInflight);
                    http::write_response_with(
                        &mut stream,
                        503,
                        "application/json",
                        &json!({"error": "the admin interface is at its in-flight limit \
                                         (max_admin_inflight); retry"})
                        .to_string(),
                        keep_alive,
                        http::CORS_HEADERS,
                    )
                    .await?;
                    if !keep_alive {
                        return Ok(());
                    }
                    continue;
                }
            }
        };
        let (status, body) = dispatch(&ctx, &request).await;
        http::write_response_with(
            &mut stream,
            status,
            "application/json",
            &body,
            keep_alive,
            http::CORS_HEADERS,
        )
        .await?;
        if !keep_alive {
            return Ok(());
        }
    }
}

/// Whether `path` should serve the dashboard SPA (ADR 0021). The root, a
/// couple of `/admin` aliases, and any `/admin/ui/<tab>` deep link all return the
/// single-page app — the client reads `location.pathname` to pick the active tab,
/// so a refresh or a bookmark of e.g. `/admin/ui/tablets` lands back on that tab
/// instead of always resetting to the default.
fn is_ui_path(path: &str) -> bool {
    matches!(
        path,
        "/" | "/admin" | "/admin/" | "/admin/ui" | "/index.html"
    ) || path.starts_with("/admin/ui/")
}

/// The dashboard's non-HTML static assets — CSS/JS files that live under the
/// same `/admin/ui/` prefix as the tab deep links, but name a real file rather
/// than a tab, so they need an exact match checked *before* [`is_ui_path`]'s
/// prefix match (which would otherwise serve the HTML shell for these paths
/// too). Returns `(content_type, body)`.
fn static_asset(path: &str) -> Option<(&'static str, &'static str)> {
    const JS: &str = "text/javascript; charset=utf-8";
    match path {
        "/admin/ui/dashboard.css" => Some(("text/css; charset=utf-8", crate::dashboard::CSS)),
        "/admin/ui/dashboard_core.js" => Some((JS, crate::dashboard::CORE_JS)),
        "/admin/ui/dashboard_overview.js" => Some((JS, crate::dashboard::OVERVIEW_JS)),
        "/admin/ui/dashboard_placement.js" => Some((JS, crate::dashboard::PLACEMENT_JS)),
        "/admin/ui/dashboard_tablets.js" => Some((JS, crate::dashboard::TABLETS_JS)),
        "/admin/ui/dashboard_txns.js" => Some((JS, crate::dashboard::TXNS_JS)),
        "/admin/ui/dashboard_streams.js" => Some((JS, crate::dashboard::STREAMS_JS)),
        "/admin/ui/dashboard_browser.js" => Some((JS, crate::dashboard::BROWSER_JS)),
        "/admin/ui/dashboard_storage.js" => Some((JS, crate::dashboard::STORAGE_JS)),
        "/admin/ui/dashboard_backups.js" => Some((JS, crate::dashboard::BACKUPS_JS)),
        "/admin/ui/dashboard_node.js" => Some((JS, crate::dashboard::NODE_JS)),
        _ => None,
    }
}

/// Route a request to its handler, returning `(http status, json body)`.
///
/// The `(method, path)` match table itself moved to `animus_node::admin`
/// (ADR 0061 rung C4d) — this is now a one-line wrapper. Every handler body
/// below is unchanged; [`AdminHost`]'s impl for [`ClientCtx`] (below) is the
/// thin, logic-free delegation that lets the moved dispatch table reach
/// them. See `animus_node::host::AdminHost`'s own doc for why the trait is
/// drawn at "one method per route" rather than the raw `ClientCtx` member
/// list.
/// Routes the admin in-flight gate never refuses: the Kubernetes probes and the
/// metrics scrape (ADR 0080 section 5).
fn admin_gate_exempt(path: &str) -> bool {
    matches!(path, "/admin/health" | "/admin/live" | "/metrics")
}

#[cfg(feature = "server")]
async fn dispatch(ctx: &ClientCtx, request: &http::HttpRequest) -> (u16, String) {
    animus_node::admin::dispatch(
        ctx,
        &request.method,
        &request.path,
        &request.query,
        &request.body,
    )
    .await
}

/// Thin, logic-free delegation from [`AdminHost`]'s route-shaped surface to
/// this file's own (unmoved) handler functions — nothing is decided here
/// that wasn't already decided by the function being called. Mirrors
/// `client_ctx_host.rs`'s rung-C2 impl blocks in spirit (same "translate,
/// don't reimplement" discipline), kept in this file instead since these
/// handlers are `admin.rs`-private and there's nothing else in the crate
/// that would want to call `AdminHost` on `ClientCtx`.
///
/// **This is the PRODUCTION impl (ADR 0061 rung H, C-08 PR 2 rework)** —
/// concrete `ClientCtx` (`E = ProdEnv, R = AnimusdRelayClient`), observably
/// byte-identical to this impl before this rung: every method still calls
/// the same (now `<E, R>`-generic, for reuse) handler function this file
/// already had, and [`action_data_dynamo`]'s own dispatch call stays the
/// concrete [`crate::dynamo::execute_routed`] via
/// [`action_data_dynamo_concrete`] — never
/// [`crate::dynamo::execute_routed_as_generic`], which would silently
/// narrow `/admin/data/dynamo` (an any-operation proxy, ADR 0021) to
/// whatever [`crate::dynamo::dispatch_item_op`] happens to cover. See
/// [`GenericAdminHost`]'s own doc for the `SimCluster`-facing sibling that
/// *does* go through the generic dispatch, and
/// `docs/engineering-lessons.md`'s matching 2026-09-08 entry for why the
/// two must stay genuinely separate impls rather than one generic one.
#[async_trait]
#[cfg(feature = "server")]
impl AdminHost for ClientCtx {
    async fn config_view(&self) -> Value {
        config_view(self)
    }
    async fn peers_view(&self) -> Value {
        peers_view(self)
    }
    async fn status_json(&self) -> Value {
        // `effective_metadata`, not `self.raft.metadata()` directly: on a
        // control-plane-follower-less growth node (ADR 0030) the local raft
        // never replicates, so this view would otherwise show an empty
        // cluster forever on exactly the node an operator most wants to
        // inspect.
        serde_json::to_value(self.effective_metadata()).unwrap_or(Value::Null)
    }
    async fn raft_view(&self) -> Value {
        raft_view(self)
    }
    async fn raftkv_view(&self, query: &str) -> Value {
        raftkv_view(self, query).await
    }
    async fn txns_view(&self, query: &str) -> Value {
        txns_view(self, query).await
    }
    async fn storage_lsm(&self, query: &str) -> (u16, Value) {
        storage_lsm(self, query).await
    }
    async fn storage_control(&self) -> (u16, Value) {
        storage_control(self).await
    }
    async fn storage_wal(&self, query: &str) -> (u16, Value) {
        storage_wal(self, query).await
    }
    async fn storage_wal_segment(&self, query: &str) -> (u16, Value) {
        storage_wal_segment(self, query).await
    }
    async fn storage_key(&self, query: &str) -> (u16, Value) {
        storage_key(self, query).await
    }
    async fn storage_scan(&self, query: &str) -> (u16, Value) {
        storage_scan(self, query).await
    }
    async fn system_table(&self, query: &str) -> (u16, Value) {
        system_table(self, query).await
    }
    async fn backups_view(&self) -> Value {
        backups_view(self)
    }
    async fn restores_view(&self) -> Value {
        restores_view(self)
    }
    async fn metrics_view(&self) -> Value {
        metrics_view(self)
    }
    async fn metrics_history_view(&self) -> Value {
        metrics_history_view(self)
    }
    async fn member_drain_status(&self, query: &str) -> (u16, Value) {
        member_drain_status(self, query)
    }
    async fn health(&self) -> (u16, Value) {
        health(self)
    }
    async fn live(&self) -> (u16, Value) {
        live(self)
    }
    async fn ready(&self) -> (u16, Value) {
        ready(self)
    }
    async fn action_split(&self, body: &[u8]) -> (u16, Value) {
        action_split(self, body).await
    }
    async fn action_stream_grow(&self, body: &[u8]) -> (u16, Value) {
        action_stream_grow(self, body).await
    }
    async fn action_flush(&self, body: &[u8]) -> (u16, Value) {
        action_flush(self, body).await
    }
    async fn action_compact(&self, body: &[u8]) -> (u16, Value) {
        action_compact(self, body).await
    }
    async fn action_reconfigure(&self, body: &[u8]) -> (u16, Value) {
        action_reconfigure(self, body)
    }
    async fn action_force_tablet_config(&self, body: &[u8]) -> (u16, Value) {
        action_force_tablet_config(self, body).await
    }
    async fn action_drain(&self, body: &[u8]) -> (u16, Value) {
        action_drain(self, body)
    }
    async fn action_add_member(&self, body: &[u8]) -> (u16, Value) {
        action_add_member(self, body).await
    }
    async fn action_remove_member(&self, body: &[u8]) -> (u16, Value) {
        action_remove_member(self, body)
    }
    async fn control_members_view(&self) -> Value {
        control_members_view(self)
    }
    async fn action_add_control_member(&self, body: &[u8]) -> (u16, Value) {
        action_add_control_member(self, body).await
    }
    async fn action_remove_control_member(&self, body: &[u8]) -> (u16, Value) {
        action_remove_control_member(self, body).await
    }
    async fn action_transfer_control_leadership(&self, body: &[u8]) -> (u16, Value) {
        action_transfer_control_leadership(self, body).await
    }
    async fn cluster_version_view(&self) -> Value {
        self.admin_cluster_version_view()
    }
    async fn roll_health_view(&self) -> Value {
        roll_health_view(self)
    }
    async fn capacity_view(&self) -> Value {
        capacity_view(self)
    }
    async fn action_finalize_cluster_version(&self, body: &[u8]) -> (u16, Value) {
        action_finalize_cluster_version(self, body).await
    }
    async fn global_tables_view(&self) -> Value {
        crate::global_tables::admin_global_tables_view(self)
    }
    async fn action_set_preferred_leader(&self, body: &[u8]) -> (u16, Value) {
        action_set_preferred_leader(self, body).await
    }
    async fn action_data_dynamo(&self, body: &[u8]) -> (u16, Value) {
        action_data_dynamo_concrete(self, body).await
    }
    async fn action_drop_table(&self, body: &[u8]) -> (u16, Value) {
        action_drop_table(self, body).await
    }
    async fn action_data_seed(&self, body: &[u8]) -> (u16, Value) {
        action_data_seed(self, body).await
    }
    async fn action_set_throttle_defaults(&self, body: &[u8]) -> (u16, Value) {
        action_set_throttle_defaults(self, body).await
    }
    async fn credentials_view(&self) -> Value {
        credentials_view(self)
    }
    async fn action_put_credential(&self, body: &[u8]) -> (u16, Value) {
        action_put_credential(self, body).await
    }
    async fn action_rotate_credential(&self, body: &[u8]) -> (u16, Value) {
        action_rotate_credential(self, body).await
    }
    async fn action_revoke_credential(&self, body: &[u8]) -> (u16, Value) {
        action_revoke_credential(self, body).await
    }
    async fn backup_store_view(&self) -> Value {
        backup_store_view(self).await
    }
    async fn ttl_view(&self) -> Value {
        ttl_view(self)
    }
    async fn gc_view(&self) -> Value {
        gc_view(self)
    }
    async fn segment_store_view(&self) -> Value {
        segment_store_view(self).await
    }
    async fn debug_inboxes_view(&self) -> Value {
        debug_inboxes_view(self)
    }
}

/// **The `SimCluster`-facing GENERIC sibling of the impl above** (ADR
/// 0061 rung H, C-08 PR 2 rework) — a thin newtype, `GenericAdminHost<E,
/// R>(pub(crate) ClientCtx<E, R>)`, so a second `impl AdminHost` can exist
/// alongside the concrete one above without violating coherence (Rust
/// forbids two overlapping `impl AdminHost for ClientCtx<..>`s). Every
/// method here calls the exact same (already `<E, R>`-generic) handler
/// function the concrete impl calls, over `&self.0` instead of `self` —
/// the **only** behavioral difference anywhere in this file is
/// [`action_data_dynamo`]'s own dispatch call, which goes through
/// [`crate::dynamo::execute_routed_as_generic`] (whatever
/// [`crate::dynamo::dispatch_item_op`] covers) rather than the concrete
/// impl's [`crate::dynamo::execute_routed`] (every operation) — a
/// deliberate, documented narrowing that is safe here specifically
/// because nothing in production ever constructs a `GenericAdminHost`;
/// only `SimCluster::admin` (`sim_cluster.rs`) does, purely for
/// deterministic test coverage. See `docs/engineering-lessons.md`'s
/// matching 2026-09-08 entry for the general lesson (a widened blanket
/// impl silently narrows production dispatch to whatever the generic
/// sibling covers; a newtype keeps the production impl's own dispatch
/// concrete and byte-identical while the sim gets the generic one).
// Issue #1423 (won't-do): the two `AdminHost` impls stay separate because they differ on `debug_inboxes_view` and `action_data_dynamo`; the trait's no-default methods force both to stay in sync.
#[cfg_attr(not(test), allow(dead_code))]
pub(crate) struct GenericAdminHost<E: Env, R: RelayClient>(pub(crate) ClientCtx<E, R>);

#[async_trait]
impl<E: Env, R: RelayClient> AdminHost for GenericAdminHost<E, R> {
    async fn config_view(&self) -> Value {
        config_view(&self.0)
    }
    async fn peers_view(&self) -> Value {
        peers_view(&self.0)
    }
    async fn status_json(&self) -> Value {
        // `effective_metadata`, not `self.raft.metadata()` directly: on a
        // control-plane-follower-less growth node (ADR 0030) the local raft
        // never replicates, so this view would otherwise show an empty
        // cluster forever on exactly the node an operator most wants to
        // inspect.
        serde_json::to_value(self.0.effective_metadata()).unwrap_or(Value::Null)
    }
    async fn raft_view(&self) -> Value {
        raft_view(&self.0)
    }
    async fn raftkv_view(&self, query: &str) -> Value {
        raftkv_view(&self.0, query).await
    }
    async fn txns_view(&self, query: &str) -> Value {
        txns_view(&self.0, query).await
    }
    async fn storage_lsm(&self, query: &str) -> (u16, Value) {
        storage_lsm(&self.0, query).await
    }
    async fn storage_control(&self) -> (u16, Value) {
        storage_control(&self.0).await
    }
    async fn storage_wal(&self, query: &str) -> (u16, Value) {
        storage_wal(&self.0, query).await
    }
    async fn storage_wal_segment(&self, query: &str) -> (u16, Value) {
        storage_wal_segment(&self.0, query).await
    }
    async fn storage_key(&self, query: &str) -> (u16, Value) {
        storage_key(&self.0, query).await
    }
    async fn storage_scan(&self, query: &str) -> (u16, Value) {
        storage_scan(&self.0, query).await
    }
    async fn system_table(&self, query: &str) -> (u16, Value) {
        system_table(&self.0, query).await
    }
    async fn backups_view(&self) -> Value {
        backups_view(&self.0)
    }
    async fn restores_view(&self) -> Value {
        restores_view(&self.0)
    }
    async fn metrics_view(&self) -> Value {
        metrics_view(&self.0)
    }
    async fn metrics_history_view(&self) -> Value {
        metrics_history_view(&self.0)
    }
    async fn member_drain_status(&self, query: &str) -> (u16, Value) {
        member_drain_status(&self.0, query)
    }
    async fn health(&self) -> (u16, Value) {
        health(&self.0)
    }
    async fn live(&self) -> (u16, Value) {
        live(&self.0)
    }
    async fn ready(&self) -> (u16, Value) {
        ready(&self.0)
    }
    async fn action_split(&self, body: &[u8]) -> (u16, Value) {
        action_split(&self.0, body).await
    }
    async fn action_stream_grow(&self, body: &[u8]) -> (u16, Value) {
        action_stream_grow(&self.0, body).await
    }
    async fn action_flush(&self, body: &[u8]) -> (u16, Value) {
        action_flush(&self.0, body).await
    }
    async fn action_compact(&self, body: &[u8]) -> (u16, Value) {
        action_compact(&self.0, body).await
    }
    async fn action_reconfigure(&self, body: &[u8]) -> (u16, Value) {
        action_reconfigure(&self.0, body)
    }
    async fn action_force_tablet_config(&self, body: &[u8]) -> (u16, Value) {
        action_force_tablet_config(&self.0, body).await
    }
    async fn action_drain(&self, body: &[u8]) -> (u16, Value) {
        action_drain(&self.0, body)
    }
    async fn action_add_member(&self, body: &[u8]) -> (u16, Value) {
        action_add_member(&self.0, body).await
    }
    async fn action_remove_member(&self, body: &[u8]) -> (u16, Value) {
        action_remove_member(&self.0, body)
    }
    async fn control_members_view(&self) -> Value {
        control_members_view(&self.0)
    }
    async fn action_add_control_member(&self, body: &[u8]) -> (u16, Value) {
        action_add_control_member(&self.0, body).await
    }
    async fn action_remove_control_member(&self, body: &[u8]) -> (u16, Value) {
        action_remove_control_member(&self.0, body).await
    }
    async fn action_transfer_control_leadership(&self, body: &[u8]) -> (u16, Value) {
        action_transfer_control_leadership(&self.0, body).await
    }
    async fn cluster_version_view(&self) -> Value {
        self.0.admin_cluster_version_view()
    }
    async fn roll_health_view(&self) -> Value {
        roll_health_view(&self.0)
    }
    async fn capacity_view(&self) -> Value {
        capacity_view(&self.0)
    }
    async fn action_finalize_cluster_version(&self, body: &[u8]) -> (u16, Value) {
        action_finalize_cluster_version(&self.0, body).await
    }
    async fn global_tables_view(&self) -> Value {
        crate::global_tables::admin_global_tables_view(&self.0)
    }
    async fn action_set_preferred_leader(&self, body: &[u8]) -> (u16, Value) {
        action_set_preferred_leader(&self.0, body).await
    }
    async fn action_data_dynamo(&self, body: &[u8]) -> (u16, Value) {
        action_data_dynamo(&self.0, body).await
    }
    async fn action_drop_table(&self, body: &[u8]) -> (u16, Value) {
        action_drop_table(&self.0, body).await
    }
    async fn action_data_seed(&self, body: &[u8]) -> (u16, Value) {
        action_data_seed(&self.0, body).await
    }
    async fn action_set_throttle_defaults(&self, body: &[u8]) -> (u16, Value) {
        action_set_throttle_defaults(&self.0, body).await
    }
    async fn credentials_view(&self) -> Value {
        credentials_view(&self.0)
    }
    async fn action_put_credential(&self, body: &[u8]) -> (u16, Value) {
        action_put_credential(&self.0, body).await
    }
    async fn action_rotate_credential(&self, body: &[u8]) -> (u16, Value) {
        action_rotate_credential(&self.0, body).await
    }
    async fn action_revoke_credential(&self, body: &[u8]) -> (u16, Value) {
        action_revoke_credential(&self.0, body).await
    }
    async fn backup_store_view(&self) -> Value {
        backup_store_view(&self.0).await
    }
    async fn ttl_view(&self) -> Value {
        ttl_view(&self.0)
    }
    async fn gc_view(&self) -> Value {
        gc_view(&self.0)
    }
    async fn segment_store_view(&self) -> Value {
        segment_store_view(&self.0).await
    }
}

// ---- read-only views ----------------------------------------------------

/// This node's own deployment role — stamped literally at assembly time
/// (ADR 0040 PR1: no longer inferred from `control_id`/`raftkv_id` presence,
/// since a node has only one id now). A node only ever authoritatively knows
/// its *own* role this way; any *other* node's role is read from its
/// self-registered `NodeAddrs.role` in replicated `Metadata` instead (see
/// [`peers_view`]) — this helper is only ever called with `ctx.admin`, never
/// with data derived from a peer.
fn node_role_str(a: &AdminInfo) -> &'static str {
    a.role
}

fn config_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let a = &ctx.admin;
    // `effective_metadata()`, not `ctx.control.metadata_cached()` directly
    // (ADR 0035 PR5 staleness-audit fix, matching `/admin/status`/
    // `/admin/peers` above): a control-plane-follower-less growth node's own
    // control raft never replicates, so `credentials_count` below would
    // otherwise show zero forever on exactly the node an operator most wants
    // to inspect.
    let meta = ctx.effective_metadata();
    let peers: std::collections::BTreeMap<String, String> = a
        .peers
        .iter()
        .map(|(id, addr)| (id.to_string(), addr.to_string()))
        .collect();
    let role = node_role_str(a);
    json!({
        "role": role,
        // ADR 0040 PR1: one identity per node — `control_id`/`raftkv_id`
        // merge into one `node_id`. `null` only for a hand-built `AdminInfo`
        // with no internal role at all (doesn't occur in practice).
        "node_id": a.node_id,
        "control_ids": a.control_ids,
        "addrs": {
            // ADR 0040 PR1: the one internal `ProdEnv` address (was
            // `control`/`raftkv`, now merged).
            "internal": a.internal_addr.map(|x| x.to_string()),
            "client": a.client_addr.to_string(),
            // `null` on a control-only node — these listeners are never bound
            // there.
            "dynamo": a.dynamo_addr.map(|x| x.to_string()),
            "admin": a.admin_addr.to_string(),
        },
        "peers": peers,
        "auto_split_bytes_threshold": a.auto_split_bytes_threshold,
        // W-09 (ADR 0034 amendment): the request-rate sibling.
        "auto_split_ops_rate_threshold": a.auto_split_ops_rate_threshold,
        // ADR 0065 §5(a), W-08 step 4: the cluster-wide default throttle
        // this node's `ClientCtx::throttle_defaults` was seeded with at
        // start (config-resolved, not the current live value — a
        // `POST /admin/throttle/defaults` override isn't reflected here).
        "throttle_read_units": a.throttle_read_units,
        "throttle_write_units": a.throttle_write_units,
        // U-06 (docs/roadmap.md): backup/segment store (redacted to kind +
        // root path, never credentials — see `StoreView`), the ADR 0048
        // quiescence threshold, ADR 0057 auth state (never the secret —
        // only the access key ids), and the resolved OTLP endpoint (ADR
        // 0027). `null` on a role/harness for which the field doesn't
        // apply — see each `AdminInfo` field's own doc.
        "backup_store": a.backup_store,
        "segment_store": a.segment_store,
        "quiesce_after_ms": a.quiesce_after_ms,
        "auth_enabled": a.auth_enabled,
        "auth_access_key_ids": a.auth_access_key_ids,
        "otlp_endpoint": a.otlp_endpoint,
        // ADR 0066 §6: the replicated credential catalog's current size —
        // `auth_enabled` above already answers "is the static bootstrap map
        // configured" (ADR 0057's own field, unchanged by this ADR), so
        // this is the one new fact this catalog needs surfaced here rather
        // than a duplicate boolean. Computed live from `meta`, never stored
        // on `AdminInfo` — unlike every other field above, this one changes
        // at runtime through the admin API, not only at node assembly.
        "credentials_count": meta.credentials.len(),
    })
}

/// The admin addresses of every node in the cluster (ADR 0021) — the seed list
/// the web dashboard fans out to. The **union** of this node's static
/// `admin_addrs` (known from its `ClusterConfig` in per-process mode, or the
/// in-process bring-up) and every address in the replicated
/// `Metadata.node_addrs[*].admin` (ADR 0032 PR1) — so a node grown into the
/// cluster after this node's own startup is still listed, closing the same ADR
/// 0030 residual gap `route_sync_loop` closes for client-op forwarding.
/// Deduplicated, stable (sorted) order so the dashboard's fan-out set doesn't
/// jitter between polls. `this` marks the node serving the page.
///
/// **`peers` (ADR 0035 residual follow-up) additionally carries each node's
/// deployment role** (`"control"`/`"data"`/`"combined"`), closing the gap
/// where role was only ever knowable by fetching that *specific* node's own
/// `/admin/config` — the dashboard used to have to fan out to every peer just
/// to learn what it was before it could gate/label anything by role. A node
/// only ever authoritatively knows its own role, so this is read straight off
/// each member's self-registered `NodeAddrs.role` (replicated via
/// `RegisterNodeAddrs`, ADR 0032 PR1 — every node proposes its own role at
/// startup, ADR 0030 growth nodes included) rather than inferred here. An
/// address known only from the static `admin_addrs` seed (this node hasn't
/// yet observed that node's self-registration commit) has no role yet, so it
/// is reported `"unknown"` — a transient startup state, not a permanent one.
/// `admin_addrs` is kept byte-for-byte as before for any older consumer.
fn peers_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let a = &ctx.admin;
    let meta = ctx.effective_metadata();
    let mut admin_addrs: std::collections::BTreeSet<String> =
        a.admin_addrs.iter().map(ToString::to_string).collect();
    let mut roles: std::collections::BTreeMap<String, String> = std::collections::BTreeMap::new();
    // This node's own role is authoritative (never learned from `node_addrs`,
    // even if this node has already self-registered) — see `node_role_str`'s
    // doc.
    roles.insert(a.admin_addr.to_string(), node_role_str(a).to_string());
    for addrs in meta.node_addrs.into_values() {
        admin_addrs.insert(addrs.admin.clone());
        roles.entry(addrs.admin).or_insert(addrs.role);
    }
    let admin_addrs: Vec<String> = admin_addrs.into_iter().collect();
    let peers: Vec<Value> = admin_addrs
        .iter()
        .map(|addr| {
            json!({
                "admin": addr,
                "role": roles.get(addr).cloned().unwrap_or_else(|| "unknown".to_string()),
            })
        })
        .collect();
    json!({
        "this": a.admin_addr.to_string(),
        "admin_addrs": admin_addrs,
        "peers": peers,
    })
}

fn raft_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let r = &ctx.control;
    // Deliberately `metadata_cached()`, NOT `effective_metadata()` (ADR 0035
    // PR5 staleness audit, documented rather than "fixed"): `/admin/raft` is
    // a diagnostic of *this replica's own* control-plane view — `believes_alive`
    // is meaningless against a mirror from a different node entirely — unlike
    // `/admin/status`/`/admin/config`/`/admin/peers`, which are cluster-wide
    // summaries and correctly prefer the mirror. Showing a growth/data-only
    // node's permanently-empty local view here is the honest answer to "what
    // does this node's own Raft role see", not a bug to paper over.
    let meta = r.metadata_cached();
    let members: Vec<Value> = meta
        .members
        .iter()
        .map(|(id, m)| {
            json!({
                "node": id,
                "believes_alive": r.believes_alive(id.clone()),
                // ADR 0040 PR6: surfaces the same signal the orphan-member
                // sweep gates on — `false` alongside `status: "Down"` names
                // exactly the claims that sweep will eventually reclaim
                // (never activated), distinct from a real member that is
                // merely currently down (`has_activated: true`).
                "has_activated": m.has_activated,
            })
        })
        .collect();
    json!({
        "role": format!("{:?}", r.role()),
        "is_leader": r.is_leader(),
        "term": r.term(),
        "leader": r.leader(),
        "commit_index": r.commit_index(),
        "last_applied": r.last_applied(),
        "durable_index": r.durable_index(),
        "snapshot_index": r.snapshot_index(),
        "log_len": r.log_len(),
        // ADR 0038 PR3: the `Metadata` async apply task's own watermark —
        // what `/admin/status` (and every other `cache`-backed read) is
        // actually gated on, which can lag `last_applied` above under
        // contention (a slow/contended engine merge never blocks the
        // consensus loop by design, but it does leave `cache` behind). See
        // `ControlHandle::engine_applied_index`'s doc.
        "engine_applied_index": r.engine_applied_index(),
        // `unwrap_or_default()`: ADR 0037 PR2 turned `config()` into an
        // honest `Option` (`None` == "unknown", not "zero voters") for a
        // `Remote` handle that hasn't observed a `Status` reply yet —
        // `/admin/raft` has no separate "unknown" slot in its JSON shape, so
        // an empty list is this endpoint's pre-existing (and still honest
        // enough) answer for that case; a `Local` replica's is always
        // `Some(..)`.
        "voters": r.config().unwrap_or_default().into_iter().collect::<Vec<_>>(),
        // ADR 0037/0009, issue #313: the voter this replica's own leader is
        // currently handing off to, if any — `null` covers both "not
        // leading" and "leading with nothing armed" (see `ControlHandle::
        // transfer_target`'s own doc for why that's the honest answer
        // here). Diagnostic only; an aborted transfer is logged +
        // `Metric::ControlTransferAborted`-metered at the moment it clears,
        // not retained here once it's gone.
        "transfer_target": r.transfer_target(),
        // Issue #864 diagnostic: a node stuck at `/admin/health` 503 with
        // `control_leader_known: false` and `is_leader: false` above is
        // ambiguous from the outside between "genuinely no leader yet" (an
        // ordinary election in progress, a real outage) and "this
        // replica's own boot-time issue #667 cluster check is still
        // pending or was refused, so it will never vote or campaign on its
        // own" — these two fields resolve that ambiguity directly instead
        // of leaving an operator to guess from a silent gap. Both are
        // always `false` for a `Remote` (data-only) handle, which never
        // holds a local `RaftCore` — see `ControlHandle::
        // cluster_check_pending`/`refused_as_voter`'s own doc.
        "cluster_check_pending": r.cluster_check_pending(),
        "refused_as_voter": r.refused_as_voter(),
        "members": members,
        // ADR 0035 PR7: this handle's control-plane mirror status — the one
        // thing a genuine control-group voter (`ControlHandle::Local`) can't
        // show here (its own Raft state above already *is* the ground truth,
        // no mirror involved), but the only window a data-only node
        // (`ControlHandle::Remote`, no local `RaftCore` at all) has onto how
        // caught-up its view of `Metadata` is. `watermark` is this handle's
        // own applied-index watch (`Local`: effectively its own
        // `last_applied`; `Remote`: the last `Status`/`WatchMetadata` reply's
        // watermark, ADR 0035 §1/§5). `leader_hint` is the control-plane
        // leader's client-API address if directly known (always `null` for
        // `Local`, which resolves a leader's address via `route_addr`
        // instead — see `ControlHandle::leader_addr_hint`'s doc). `has_synced`
        // is whether this handle's mirror has ever synced at least once
        // (always `false` for `Local`; its own `last_applied()` above already
        // tells that story for it).
        "control_mirror": {
            "watermark": r.metadata_watch().latest(),
            "leader_hint": r.leader_addr_hint().map(|a| a.to_string()),
            "has_synced": r.has_synced_metadata(),
        },
    })
}

/// `GET /admin/raftkv[?exact=1]` — this node's own per-hosted-tablet CP Raft
/// view. `key_count`/`byte_size` are the **cheap estimates** by default and
/// the exact materialized count/total under `?exact=1`; see
/// `CpGroup::raft_view`'s own doc for why the polled default must not
/// materialize (this route is fetched from every node every 5s by the
/// Console, and the exact path costs O(dataset) per node per poll).
async fn raftkv_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, q: &str) -> Value {
    let exact = matches!(
        http::query_param(q, "exact").as_deref(),
        Some("1") | Some("true")
    );
    let mut groups: Vec<CpRaftView> = Vec::new();
    for (t, g) in ctx.edge.hosted_groups() {
        groups.push(g.raft_view(t, exact).await);
    }
    json!({ "hosts_cp": !groups.is_empty(), "groups": groups })
}

/// `GET /admin/txns` (ADR 0018 §2/PR7) — this node's own per-hosted-tablet
/// transaction-tracker view (pending + unresolved-decided records), the
/// observability surface the PR4/PR5 amendments deferred to this PR. Built
/// the same way `raftkv_view` is: one `CpTxnView` per hosted tablet
/// (`CpGroup::txn_view`), node-local — a cluster-wide picture is a
/// client-side fan-out over every node's own `/admin/txns`, exactly like
/// `/admin/raftkv` (see that route's own doc). Pure observer, no gated
/// action: manual transaction resolution is deferred (see `CpTxnView`'s doc).
///
/// **Bounded (issue #1380):** a group's decided history used to be serialized
/// whole. `?limit=N` (default [`TXN_VIEW_DEFAULT_LIMIT`], at most
/// [`TXN_VIEW_MAX_LIMIT`]) caps each group's `unresolved_decided` list; the
/// `*_total` fields stay exact and `unresolved_decided_truncated` says whether
/// the list was cut.
async fn txns_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, q: &str) -> Value {
    let limit = http::query_param(q, "limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(TXN_VIEW_DEFAULT_LIMIT)
        .clamp(1, TXN_VIEW_MAX_LIMIT);
    let mut groups: Vec<CpTxnView> = Vec::new();
    for (t, g) in ctx.edge.hosted_groups() {
        groups.push(g.txn_view(t, limit).await);
    }
    json!({ "hosts_cp": !groups.is_empty(), "groups": groups })
}

async fn storage_lsm<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, q: &str) -> (u16, Value) {
    let tablet = tablet_param(q);
    let Some(g) = ctx.edge.local_cp(tablet) else {
        return not_hosted(tablet);
    };
    let Some(views) = g.lsm_sstables() else {
        return (
            200,
            json!({"tablet": tablet.0, "backend": g.backend_name()}),
        );
    };
    let mut levels: std::collections::BTreeMap<u32, usize> = std::collections::BTreeMap::new();
    for s in &views {
        *levels.entry(s.level).or_default() += 1;
    }
    let levels: Vec<Value> = levels
        .into_iter()
        .map(|(level, tables)| json!({"level": level, "tables": tables}))
        .collect();
    let sstables: Vec<Value> = views
        .iter()
        .map(|s| {
            json!({
                "seq": s.seq,
                "level": s.level,
                "min_key": s.min_key.as_deref().map(key_display),
                "max_key": s.max_key.as_deref().map(key_display),
                "min_version": s.min_version,
                "max_version": s.max_version,
                "file_size": s.file_size,
                "has_bloom": s.has_bloom,
                "format": s.format,
            })
        })
        .collect();
    let (mt_keys, mt_bytes) = g.lsm_memtable().unwrap_or((0, 0));
    (
        200,
        json!({
            "tablet": tablet.0,
            "backend": g.backend_name(),
            "levels": levels,
            "sstables": sstables,
            "memtable": {"keys": mt_keys, "approx_bytes": mt_bytes},
        }),
    )
}

/// `GET /admin/storage/control` (ADR 0038 PR4) — this node's own control-plane
/// **system-keyspace** engine's LSM/WAL/size stats, the control-plane analogue
/// of `storage_lsm`/`storage_wal` above. Node-local, like every other
/// `/admin/storage/*` route, but keyed on `ctx.control_storage` rather than
/// `ctx.edge.local_cp(tablet)` — this engine isn't a hosted CP tablet group at
/// all (a control-only node hosts none), it's the durable home of the control
/// plane's own `Metadata` apply-task cache. `{"available": false}` on a
/// data-only node (no local control role, ADR 0035) — the dashboard's Storage
/// tab isn't even shown there (ADR 0035 PR7 role gating), but the admin API
/// itself stays a plain, honest "nothing here" rather than a 404 (mirroring
/// `storage_lsm`'s memory-backend `{"sstables": null}` shape: absence is data,
/// not an error). On a **combined** node this is the exact same physical
/// engine/files a hosted tablet's own `/admin/storage/lsm` already reports —
/// `Metadata` just lives at a reserved key prefix within it (ADR 0038) — so
/// the numbers legitimately coincide; on a **control-only** node it is this
/// node's own small dedicated engine, otherwise invisible to any
/// `/admin/storage/*` route.
async fn storage_control<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> (u16, Value) {
    let Some(engine) = &ctx.control_storage else {
        return (200, json!({"available": false}));
    };
    let backend = engine.backend_name();
    let Some(views) = engine.lsm_sstables() else {
        // Memory backend: no SSTables/WAL, but this node genuinely does have
        // a control-plane engine (unlike the `None` case above).
        return (200, json!({"available": true, "backend": backend}));
    };
    let mut levels: std::collections::BTreeMap<u32, usize> = std::collections::BTreeMap::new();
    for s in &views {
        *levels.entry(s.level).or_default() += 1;
    }
    let levels: Vec<Value> = levels
        .into_iter()
        .map(|(level, tables)| json!({"level": level, "tables": tables}))
        .collect();
    let sstables: Vec<Value> = views
        .iter()
        .map(|s| {
            json!({
                "seq": s.seq,
                "level": s.level,
                "min_key": s.min_key.as_deref().map(key_display),
                "max_key": s.max_key.as_deref().map(key_display),
                "min_version": s.min_version,
                "max_version": s.max_version,
                "file_size": s.file_size,
                "has_bloom": s.has_bloom,
                "format": s.format,
            })
        })
        .collect();
    let (mt_keys, mt_bytes) = engine.lsm_memtable().unwrap_or((0, 0));
    let (durable_seq, rotations) = engine.wal_stats().unwrap_or((0, 0));
    let segments: Vec<Value> = engine
        .wal_segment_sizes()
        .await
        .unwrap_or_default()
        .iter()
        .map(|(seg, bytes)| json!({"segment": seg, "bytes": bytes}))
        .collect();
    (
        200,
        json!({
            "available": true,
            "backend": backend,
            "levels": levels,
            "sstables": sstables,
            "memtable": {"keys": mt_keys, "approx_bytes": mt_bytes},
            "wal": {
                "durable_seq": durable_seq,
                "rotations": rotations,
                "segments": segments,
            },
        }),
    )
}

async fn storage_wal<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, q: &str) -> (u16, Value) {
    let tablet = tablet_param(q);
    let Some(g) = ctx.edge.local_cp(tablet) else {
        return not_hosted(tablet);
    };
    let Some(segs) = g.wal_segment_sizes().await else {
        return (
            200,
            json!({"tablet": tablet.0, "backend": g.backend_name()}),
        );
    };
    let (durable_seq, rotations) = g.wal_stats().unwrap_or((0, 0));
    let segments: Vec<Value> = segs
        .iter()
        .map(|(seg, bytes)| json!({"segment": seg, "bytes": bytes}))
        .collect();
    (
        200,
        json!({
            "tablet": tablet.0,
            "backend": g.backend_name(),
            "durable_seq": durable_seq,
            "rotations": rotations,
            "segments": segments,
        }),
    )
}

async fn storage_wal_segment<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    q: &str,
) -> (u16, Value) {
    let tablet = tablet_param(q);
    let Some(seg) = http::query_param(q, "seg").and_then(|s| s.parse::<u64>().ok()) else {
        return (
            400,
            json!({"error": "missing or invalid `seg` query parameter"}),
        );
    };
    let Some(g) = ctx.edge.local_cp(tablet) else {
        return not_hosted(tablet);
    };
    let Some(records) = g.wal_records(seg).await else {
        return (
            200,
            json!({"tablet": tablet.0, "backend": g.backend_name()}),
        );
    };
    let records: Vec<Value> = records.iter().map(wal_record_json).collect();
    (
        200,
        json!({"tablet": tablet.0, "segment": seg, "records": records}),
    )
}

async fn storage_key<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, q: &str) -> (u16, Value) {
    let tablet = tablet_param(q);
    let Some(key) = http::query_param(q, "key") else {
        return (400, json!({"error": "missing `key` query parameter"}));
    };
    // Accept the dashboard's `<token-base64>:<remainder>` display form (so clicking a
    // browsed key looks it up faithfully) as well as a raw plain key.
    let key = parse_key_display(&key);
    let Some(g) = ctx.edge.local_cp(tablet) else {
        return not_hosted(tablet);
    };
    let live = g.local_get(&key).await;
    let Some(versions) = g.disk_versions(&key).await else {
        return (
            200,
            json!({
                "tablet": tablet.0,
                "backend": g.backend_name(),
                "key": key_display(&key),
                "live": live.as_deref().map(key_str),
            }),
        );
    };
    let disk: Vec<Value> = versions
        .iter()
        .map(|(version, tombstone)| json!({"version": version, "tombstone": tombstone}))
        .collect();
    (
        200,
        json!({
            "tablet": tablet.0,
            "backend": g.backend_name(),
            "key": key_display(&key),
            "live": live.as_deref().map(key_str),
            "disk_versions": disk,
        }),
    )
}

/// `GET /admin/storage/scan?tablet=&start=&limit=` — the first `limit` live
/// `(key, value)` pairs with `key >= start`, in key order, from this node's local
/// engine (the dashboard "browse keys" view, ADR 0021). `start` defaults to the
/// beginning, `limit` to 50 (capped at 1000). Node-local, like the other storage
/// routes — scrape the leader for its committed state.
async fn storage_scan<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, q: &str) -> (u16, Value) {
    let tablet = tablet_param(q);
    // Decode the dashboard's `<token-base64>:<remainder>` display form (so paging by
    // pasting the last displayed key works), falling back to a raw plain prefix.
    let start = parse_key_display(&http::query_param(q, "start").unwrap_or_default());
    let limit = http::query_param(q, "limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(50)
        .clamp(1, 1000);
    let Some(g) = ctx.edge.local_cp(tablet) else {
        return not_hosted(tablet);
    };
    let pairs = g.local_scan(&start, limit).await;
    let truncated = pairs.len() == limit;
    let items: Vec<Value> = pairs
        .iter()
        .map(|(key, value)| {
            json!({
                "key": key_display(key),
                "value": key_str(value),
                "value_len": value.len(),
            })
        })
        .collect();
    (
        200,
        json!({
            "tablet": tablet.0,
            "backend": g.backend_name(),
            "count": items.len(),
            "limit": limit,
            "truncated": truncated,
            "items": items,
        }),
    )
}

/// `GET /admin/system-table?kind=&after=&limit=` (plan-syskv-ui, an ADR 0038
/// addendum) — a read-only browse of this node's own control-plane **system
/// keyspace** (`animus_control::syskv::RESERVED_NAMESPACE`): every mirrored
/// `Metadata` entity (tablets, members, schemas, policies, the node address
/// book, split provenance) **plus** the internal/legacy bookkeeping
/// kinds (the monotonic tablet-id-allocator counter, the legacy CP-member
/// address book) — full transparency by default, no kind hidden here; only
/// the dashboard labels the internal/legacy ones for an operator's benefit.
///
/// `{"available": false}` on a data-only node (`ctx.control_storage` is
/// `None` — no local control role at all, ADR 0035), the same honest-absence
/// shape `/admin/storage/control` already uses. `kind`, if given, must be one
/// of `syskv::EntityKind::as_str`'s values (400 on an unrecognized one — the
/// dashboard's own select only ever offers valid values, so this only fires
/// on a hand-crafted URL/bug). `limit` defaults to 100, capped at 1000.
///
/// **Load-bearing implementation choice**: scans
/// [`syskv::reserved_scan_bounds`]'s `[start, end)` — the reserved
/// namespace's own range — via one [`animus_storage::StorageEngine::scan`]
/// call, filtering by `kind` **in memory** afterward. This deliberately never
/// calls [`animus_storage::StorageEngine::entries`], which would scan the
/// **whole engine**: on a combined node this engine is shared with the CP
/// data plane (ADR 0028), so `entries()` would be O(all user data on this
/// node), not O(system-keyspace) — a future "simplification" to `entries()`
/// would silently reintroduce that cost. See `docs/engineering-lessons.md`
/// and `syskv::reserved_scan_bounds`'s own doc for the same warning at the
/// source.
///
/// `applied_index` is a **dedicated point read** of the `_applied_index`
/// watermark key ([`syskv::applied_index_key`]) — never derived from the scan
/// window itself (which may be empty, kind-filtered, or a later page) — so it
/// always reflects this node's own apply-task watermark regardless of what
/// `items` happens to contain.
///
/// **Cursor**: `after`/`next_after` are the base64url (`animus_dynamo::wire`,
/// **not** [`key_display`] — a system key isn't a data-plane key, and
/// `key_display` mangles anything that isn't one) of the raw engine key of
/// the last item on a page. The next page's scan lower bound is that key's
/// bytes with one `0x00` byte appended — an exact exclusive-after bound
/// because `syskv`'s keys are prefix-free (`syskv`'s own
/// `no_two_distinct_entity_keys_prefix_one_another` test): no other key can
/// start with `after`'s bytes, so appending `0x00` steps past it with no gap
/// and no chance of re-showing it on the next page. `after` is otherwise
/// **unvalidated** client-supplied base64url — a crafted value decoding past
/// the reserved namespace's own end bound makes `scan_start > ns_end`, which
/// is handled as a clean 400 (see the scan call below), not a panic. (The
/// `applied_index` watermark read just above is a fixed, non-`after`-derived
/// key, so it carries no equivalent client-input exposure.)
async fn system_table<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, q: &str) -> (u16, Value) {
    let Some(engine) = &ctx.control_storage else {
        return (200, json!({"available": false}));
    };

    let kind_filter = match http::query_param(q, "kind") {
        Some(k) => match syskv::EntityKind::from_segment(k.as_bytes()) {
            Some(kind) => Some(kind),
            None => {
                return (
                    400,
                    json!({"error": format!("unknown system-table kind {k:?}")}),
                );
            }
        },
        None => None,
    };
    let limit = http::query_param(q, "limit")
        .and_then(|s| s.parse::<usize>().ok())
        .unwrap_or(100)
        .clamp(1, 1000);
    let after = http::query_param(q, "after").and_then(|s| base64url_decode(&s));

    let (ns_start, ns_end) = syskv::reserved_scan_bounds();
    let scan_start = match after {
        Some(mut bytes) => {
            bytes.push(0x00);
            bytes
        }
        None => ns_start,
    };

    // Dedicated point read — never derived from the (possibly empty/
    // kind-filtered/paginated) scan window below.
    let applied_index = engine
        .get(&syskv::applied_index_key())
        .await
        .expect("system-keyspace engine read (watermark)")
        .and_then(|v| <[u8; 8]>::try_from(v.value.as_slice()).ok())
        .map(u64::from_be_bytes)
        .unwrap_or(0);

    // The load-bearing whole-reserved-namespace RANGE scan — see this
    // function's doc for why this must never become `engine.entries()`.
    // `scan_start` is derived from the client-supplied `after` cursor
    // (unvalidated base64url), so `start > end` (`StorageError::
    // InvalidRange`) is reachable with a crafted cursor, not just an engine
    // bug — a clean 400, the same "bad hand-crafted input" contract `kind`
    // already gets above, not a panic that would take down the request task.
    let pairs = match engine.scan(&scan_start, &ns_end).await {
        Ok(pairs) => pairs,
        Err(StorageError::InvalidRange) => {
            return (
                400,
                json!({"error": "invalid `after` cursor: past the end of the system keyspace"}),
            );
        }
        Err(e) => panic!("system-keyspace engine scan: {e}"),
    };

    let mut items: Vec<Value> = Vec::new();
    let mut truncated = false;
    let mut last_included_key: Option<Vec<u8>> = None;
    for (key, versioned) in pairs {
        let Some(syskv::DecodedKey::Entity { kind, id }) = syskv::decode_key(&key) else {
            // The `_applied_index` watermark itself, or anything undecodable
            // — never a browsable row.
            continue;
        };
        if let Some(want) = kind_filter
            && kind != want
        {
            continue;
        }
        if items.len() == limit {
            truncated = true;
            break;
        }
        items.push(system_table_item(
            kind,
            &id,
            &versioned.value,
            versioned.version,
        ));
        last_included_key = Some(key);
    }
    let next_after = if truncated {
        last_included_key.map(|k| base64url_encode(&k))
    } else {
        None
    };

    (
        200,
        json!({
            "available": true,
            "applied_index": applied_index,
            "kind_filter": kind_filter.map(syskv::EntityKind::as_str),
            "count": items.len(),
            "limit": limit,
            "truncated": truncated,
            "next_after": next_after,
            "items": items,
        }),
    )
}

/// Whether `kind`'s entity id is a big-endian `u64` (a `TabletId`) — see
/// [`system_table_id_display`]. **ADR 0040 PR3**: `Member`/`NodeAddrs`
/// are keyed by `NodeId` now, and `NodeId` is a validated
/// UTF-8 string, not a fixed-width `u64` (`member_key`/`node_addrs_key`
/// both encode `id.as_str().as_bytes()`) — they moved
/// out of this list. Leaving them in would occasionally *silently*
/// misrender a coincidentally-8-byte-long id (e.g. `"n1234567"`) as a bogus
/// decoded number instead of the real string, rather than just falling
/// through to the string branch every time as it did for any other length.
fn system_table_id_is_numeric(kind: syskv::EntityKind) -> bool {
    matches!(
        kind,
        syskv::EntityKind::Tablet
            | syskv::EntityKind::Policy
            | syskv::EntityKind::SplitLineage
            | syskv::EntityKind::SplitPlacing
    )
}

/// Render one system-keyspace entry's decoded `id` bytes: a numeric kind's id
/// ([`system_table_id_is_numeric`]) is 8 big-endian bytes, rendered as a
/// decimal **string** (not a JSON number — a `u64` can exceed `f64`'s exact
/// integer range, and JSON has no native 64-bit integer type); every other
/// kind's id is a UTF-8 name (a `NodeId` string, a schema name, or a
/// join nonce), rendered verbatim (lossy on malformed UTF-8, defensive only
/// — this module never writes anything else there).
fn system_table_id_display(kind: syskv::EntityKind, id: &[u8]) -> Value {
    if kind == syskv::EntityKind::StreamShard {
        // A composite (tablet, epoch) id (ADR 0042 §3) — not a single
        // numeric field `system_table_id_is_numeric` handles, and not a
        // UTF-8 string either (`key_str` would render it lossily); render
        // as `"<tablet>-<epoch>"`, both decimal (mirroring every other
        // `TabletId`'s decimal-string rendering here, e.g. `SplitParent`'s
        // value).
        return match syskv::decode_stream_shard_id(id) {
            Some((tablet, epoch)) => json!(format!("{}-{epoch}", tablet.0)),
            None => json!(key_str(id)),
        };
    }
    if kind == syskv::EntityKind::PitrSegment {
        // A composite (tablet, epoch) id (ADR 0059 §9, Train 3) — the
        // identical shape `StreamShard` just above renders.
        return match syskv::decode_pitr_segment_id(id) {
            Some((tablet, epoch)) => json!(format!("{}-{epoch}", tablet.0)),
            None => json!(key_str(id)),
        };
    }
    if kind == syskv::EntityKind::IndexBackfill {
        // A composite (tablet, index name) id (ADR 0045 §4) — same "not a
        // single numeric field, not cleanly a UTF-8 string either" shape as
        // `StreamShard` just above; render as `"<tablet>-<index name>"`.
        return match syskv::decode_index_backfill_id(id) {
            Some((tablet, index)) => json!(format!("{}-{index}", tablet.0)),
            None => json!(key_str(id)),
        };
    }
    if kind == syskv::EntityKind::BackupProgress {
        // A composite (tablet, backup id) id (ADR 0059 §3/§4, physical
        // encoding order — see `EntityKind::BackupProgress`'s own doc) —
        // same shape as `IndexBackfill` just above; render as
        // `"<tablet>-<backup id>"`.
        return match syskv::decode_backup_progress_id(id) {
            Some((tablet, backup_id)) => json!(format!("{}-{backup_id}", tablet.0)),
            None => json!(key_str(id)),
        };
    }
    if system_table_id_is_numeric(kind) {
        match <[u8; 8]>::try_from(id) {
            Ok(bytes) => json!(u64::from_be_bytes(bytes).to_string()),
            Err(_) => json!(key_str(id)),
        }
    } else {
        json!(key_str(id))
    }
}

/// Render one system-keyspace entry's raw `value` bytes, mirroring
/// `animus_control::mirror::apply_put`'s decode exactly: `Tablet`/`Member`/
/// `Schema`/`Policy`/`NodeAddrs` are `serde_json` passthrough
/// (`null` on a malformed value — defensive only, every real writer produces
/// valid JSON here); `Counter` is a raw big-endian `u64` (`null` if not
/// exactly 8 bytes); `IndexBackfill` (ADR 0045 §4) is
/// presence-only (its value is always empty) — always `null`, regardless
/// of the actual bytes.
/// `SplitParent` (ADR 0018 §2 amendment) stores the other
/// tablet's id as a raw big-endian `u64`, same shape as `Counter` but
/// rendered as a decimal **string** (like a numeric entity id,
/// [`system_table_id_display`]) since it too is a `TabletId`, not a scalar
/// counter value.
fn system_table_value_display(kind: syskv::EntityKind, value: &[u8]) -> Value {
    match kind {
        syskv::EntityKind::Tablet
        | syskv::EntityKind::Member
        | syskv::EntityKind::Schema
        | syskv::EntityKind::Policy
        | syskv::EntityKind::NodeAddrs
        // A `StreamShardRow` (ADR 0042 §3) — `serde_json` passthrough like
        // every other JSON-encoded entity kind above.
        | syskv::EntityKind::StreamShard
        // A `SplitLineage` (ADR 0050 fork F9) — same JSON passthrough
        // convention.
        | syskv::EntityKind::SplitLineage
        // A `SplitPlacing` (ADR 0062 §2) — same JSON passthrough convention.
        | syskv::EntityKind::SplitPlacing
        // A `NodeVersion` (ADR 0073 Phase 2, P2-A) — same JSON passthrough
        // convention.
        | syskv::EntityKind::NodeVersion
        // A `Capacity` (ADR 0079) — same JSON passthrough convention.
        | syskv::EntityKind::NodeCapacity => {
            serde_json::from_slice::<Value>(value).unwrap_or(Value::Null)
        }
        syskv::EntityKind::Counter => match <[u8; 8]>::try_from(value) {
            Ok(bytes) => json!(u64::from_be_bytes(bytes)),
            Err(_) => Value::Null,
        },
        // Presence-only (ADR 0045 §4: the value is always empty — the
        // row's existence is the fact).
        syskv::EntityKind::IndexBackfill => Value::Null,
        // A `BackupRow`/`BackupTabletProgress` (ADR 0059 §3) — same JSON
        // passthrough convention as `Schema`/`StreamShard`/etc. above.
        syskv::EntityKind::Backup | syskv::EntityKind::BackupProgress => {
            serde_json::from_slice::<Value>(value).unwrap_or(Value::Null)
        }
        // A `RestoreRow` (ADR 0059 §7, Train 2) — same JSON passthrough
        // convention as `Backup`/etc. above.
        syskv::EntityKind::Restore => serde_json::from_slice::<Value>(value).unwrap_or(Value::Null),
        // A `PitrSegmentRow` (ADR 0059 §9, Train 3) — same JSON passthrough
        // convention as `StreamShard`/etc. above.
        syskv::EntityKind::PitrSegment => {
            serde_json::from_slice::<Value>(value).unwrap_or(Value::Null)
        }
        // Presence-only (ADR 0059 §9: the value is always empty — the tag
        // row's existence is the fact), same convention as `IndexBackfill`.
        syskv::EntityKind::PitrBaseBackup => Value::Null,
        // A `CredentialRow` (ADR 0066 §1) — **deliberately NOT** the plain
        // `serde_json` passthrough every other JSON-encoded kind above
        // uses: the raw value contains the secret (current and, mid-
        // rotation, previous) in the clear, and this generic system-table
        // browse must never render one, matching the dedicated `GET
        // /admin/credentials` view's own redaction (ADR 0066 §6). Decodes
        // the row and re-renders only its non-secret fields; a malformed
        // value (defensive only — every real writer produces valid JSON
        // here) renders as `null` rather than falling through to the raw
        // bytes.
        syskv::EntityKind::Credential => {
            match serde_json::from_slice::<animus_control::CredentialRow>(value) {
                Ok(row) => credential_row_redacted(&row),
                Err(_) => Value::Null,
            }
        }
        // An `ExportRow` (ADR 0068 §3) — same JSON passthrough convention
        // as `Backup`/`Restore`/etc. above (no secret to redact — an S3
        // bucket name/prefix is not a credential).
        syskv::EntityKind::Export => serde_json::from_slice::<Value>(value).unwrap_or(Value::Null),
        // An `ImportRow` (ADR 0068 §6, S-05 PR 2) — the identical
        // passthrough convention `Export` just above uses.
        syskv::EntityKind::Import => serde_json::from_slice::<Value>(value).unwrap_or(Value::Null),
    }
}

/// One `GET /admin/system-table` row: `{kind, id, version, value}`.
fn system_table_item(kind: syskv::EntityKind, id: &[u8], value: &[u8], version: u64) -> Value {
    json!({
        "kind": kind.as_str(),
        "id": system_table_id_display(kind, id),
        "version": version,
        "value": system_table_value_display(kind, value),
    })
}

/// `GET /admin/backups` (ADR 0059 §3/§4/§6): the replicated backup catalog —
/// one entry per row in `Metadata::backups`, each carrying its status,
/// source table, creation time, total captured bytes so far, and a
/// per-pinned-tablet progress breakdown. Pure observer, like every other
/// `GET` here (ADR 0020). `effective_metadata()`, not `metadata_cached()`
/// (matching `/admin/status`/`/admin/peers`): a growth/data-only node's own
/// mirror is the honest cluster-wide view here too.
///
/// **Split re-planning visibility (ADR 0059 §6, Train 1 PR③)**: each
/// pinned-tablet entry's own `tablet`/`reported`/`cut_version`/`bytes`
/// fields keep their PR① meaning exactly (a direct report at that tablet
/// id, when it has one) for backward compatibility, but `reported` is now
/// computed against the tablet's own **current live capture frontier**
/// (`Metadata::live_split_descendants`) rather than a bare direct-progress
/// check — so a pinned tablet that split mid-capture correctly shows
/// `reported: true` only once every one of its live descendants has
/// reported, not "never" forever. Two new fields make the re-planning
/// itself visible rather than merely folded into a boolean: `retired`
/// (this pinned tablet id is no longer live) and `capturing` (every one of
/// its current live descendants — one entry, itself, for a tablet that
/// never split).
fn backups_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let meta = ctx.effective_metadata();
    let backups: Vec<Value> = meta
        .backups
        .iter()
        .map(|(backup_id, row)| {
            let tablets: Vec<Value> = row
                .manifest
                .pinned_tablets
                .iter()
                .map(|pinned| {
                    let direct_progress = meta
                        .backup_tablet_progress
                        .get(&(backup_id.clone(), pinned.tablet));
                    let live_descendants = meta.live_split_descendants(pinned.tablet);
                    let capturing: Vec<Value> = live_descendants
                        .iter()
                        .map(|&tablet| {
                            let progress = meta
                                .backup_tablet_progress
                                .get(&(backup_id.clone(), tablet));
                            json!({
                                "tablet": tablet.0.to_string(),
                                "reported": progress.is_some(),
                                "cut_version": progress.map(|p| p.cut_version),
                                "bytes": progress.map(|p| p.bytes),
                            })
                        })
                        .collect();
                    let reported = !live_descendants.is_empty()
                        && live_descendants.iter().all(|&tablet| {
                            meta.backup_tablet_progress
                                .contains_key(&(backup_id.clone(), tablet))
                        });
                    json!({
                        "tablet": pinned.tablet.0.to_string(),
                        "reported": reported,
                        "cut_version": direct_progress.map(|p| p.cut_version),
                        "bytes": direct_progress.map(|p| p.bytes),
                        "retired": !meta.tablets.contains_key(&pinned.tablet),
                        "capturing": capturing,
                    })
                })
                .collect();
            let status = match &row.status {
                animus_control::BackupStatus::Creating => json!({"state": "CREATING"}),
                animus_control::BackupStatus::Available => json!({"state": "AVAILABLE"}),
                animus_control::BackupStatus::Failed { reason } => {
                    json!({"state": "FAILED", "reason": reason})
                }
                animus_control::BackupStatus::Expired => json!({"state": "EXPIRED"}),
            };
            // While `Creating`, the live re-derivation is genuinely more
            // useful (real-time progress an operator is watching); once
            // terminal, the row's own frozen `total_bytes` (ADR 0059 Train 1
            // PR④, `MetaCommand::CompleteBackup`'s apply-time freeze) is the
            // one that survives a later drop of the source table —
            // `Metadata::backup_total_bytes`'s own live re-derivation would
            // otherwise silently report `0` here the moment every one of
            // this backup's tablets is gone, exactly the regression
            // `docs/engineering-lessons.md`'s matching entry records.
            let total_bytes = if matches!(row.status, animus_control::BackupStatus::Creating) {
                meta.backup_total_bytes(backup_id)
            } else {
                row.total_bytes
            };
            json!({
                "backup_id": backup_id,
                "backup_name": row.backup_name,
                "table": row.table,
                "status": status,
                "created_wall_ms": row.manifest.created_wall_ms,
                "total_bytes": total_bytes,
                "tablets": tablets,
            })
        })
        .collect();
    json!({ "backups": backups })
}

/// `GET /admin/restores` (ADR 0059 §7, Train 2): the replicated restore
/// catalog — one entry per row in `Metadata::restores`, each carrying its
/// status, source backup/table, target table, and the destination tablet's
/// own live state (`Building` while seeding, `Active` once
/// `CompleteRestore` has landed — the same tablet-state derivation
/// `dynamo::table_status` uses for `DescribeTable`'s `TableStatus`). Pure
/// observer, like every other `GET` here (ADR 0020).
fn restores_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let meta = ctx.effective_metadata();
    let restores: Vec<Value> = meta
        .restores
        .iter()
        .map(|(restore_id, row)| {
            let status = match &row.status {
                animus_control::RestoreStatus::Seeding => json!({"state": "SEEDING"}),
                animus_control::RestoreStatus::Done => json!({"state": "DONE"}),
                animus_control::RestoreStatus::Failed { reason } => {
                    json!({"state": "FAILED", "reason": reason})
                }
            };
            let tablet_state = meta
                .tablets
                .get(&row.tablet)
                .map(|t| format!("{:?}", t.state));
            json!({
                "restore_id": restore_id,
                "backup_id": row.backup_id,
                "source_table": row.source_table,
                "target_table": row.target_table,
                "status": status,
                "tablet": row.tablet.0.to_string(),
                "tablet_state": tablet_state,
                "gsi_names": row.gsi_defs.iter().map(|d| d.name.clone()).collect::<Vec<_>>(),
                // ADR 0059 §10, Train 3 PR②: which wire op started this
                // restore — `RestoreTableFromBackup` (an ordinary backup)
                // or `RestoreTableToPointInTime` (`row.pitr` carries the
                // resolved segment-replay plan only in the latter case).
                "source": if row.pitr.is_some() { "POINT_IN_TIME" } else { "BACKUP" },
                "pitr_target_wall_ms": row.pitr.as_ref().map(|p| p.target_wall_ms),
                "pitr_segments_planned": row.pitr.as_ref().map(|p| p.segments.len()),
            })
        })
        .collect();
    json!({ "restores": restores })
}

/// `GET /admin/backup-store` (ADR 0059 §1/§3, roadmap U-07) — the template
/// the next three U-07 observability routes (`/admin/ttl`, `/admin/gc`,
/// `/admin/segment-store`) copy.
///
/// **Object counts are a live, bounded local scan, not a maintained
/// counter** — `BackupStoreHandle` tracks no running count/byte total, and
/// this is a debug-posture route, the same class `/admin/raftkv`'s own
/// `?exact=1` materializing path already is (see that route's own "a
/// polled observer must not materialize" doc note) — so a bounded scan is
/// acceptable here specifically, unlike a route a dashboard polls on a
/// tight interval by default. `count` is exact (one cheap
/// [`animus_env::SegmentStore::list`] call, scoped to the whole
/// `backup/` namespace — never load-bearing for correctness, only for this
/// view); `bytes` sums each object's length via a **local-only** read
/// ([`BackupStoreHandle::get_local`], never the cluster-fallback
/// [`BackupStoreHandle::get_any`] — every id in this scan is already known
/// to live here), capped at [`BACKUP_STORE_OBJECT_BYTES_SCAN_CAP`] objects;
/// past that cap, `bytes` covers only the first
/// `BACKUP_STORE_OBJECT_BYTES_SCAN_CAP` objects and `"truncated": true` says
/// so — `count` itself is never truncated.
///
/// `store` is this node's own configured backup store: kind plus a
/// credential-safe `location` (`redact_store_location`, `lib.rs` — the
/// helper every future store-shaped admin view should reuse rather than
/// re-deriving its own redaction; neither variant this node can be
/// configured with today actually carries a credential, but the next PR to
/// add an S3-backed store inherits the safety for free). `janitor` is the
/// live `animus_node::backup_janitor::JanitorProgress` snapshot
/// `animus_node::backup_janitor::backup_janitor_loop` maintains on this
/// node (`ClientCtx::backup_janitor_progress`) — a non-leader's copy simply
/// stays `Idle` forever, since the loop only ever advances it while
/// `control_leader()` answers `Some`. `leader` reports this node's own
/// current control-plane-leader belief (`ctx.control.is_leader()`) — the
/// exact condition the janitor loop itself gates its whole tick on.
const BACKUP_STORE_OBJECT_BYTES_SCAN_CAP: usize = 200;

async fn backup_store_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let store = ctx.admin.backup_store.as_ref().map_or(Value::Null, |v| {
        json!({
            "kind": v.kind,
            "location": v.path.as_deref().map(crate::redact_store_location),
        })
    });

    let prefix = format!("{}/", animus_cp_data::backup::BACKUP_NAMESPACE);
    let objects = match ctx.backup_store.list_local(&prefix).await {
        Ok(ids) => {
            let total = ids.len();
            let truncated = total > BACKUP_STORE_OBJECT_BYTES_SCAN_CAP;
            let scan = &ids[..total.min(BACKUP_STORE_OBJECT_BYTES_SCAN_CAP)];
            let mut bytes: u64 = 0;
            for id in scan {
                if let Ok(Some(b)) = ctx.backup_store.get_local(id).await {
                    bytes += b.len() as u64;
                }
            }
            json!({"count": total, "bytes": bytes, "truncated": truncated})
        }
        Err(e) => {
            tracing::warn!(error = %e, "admin backup-store: local object list failed");
            Value::Null
        }
    };

    let janitor = ctx.backup_janitor_progress.lock().unwrap().clone();

    json!({
        "store": store,
        "objects": objects,
        "janitor": janitor,
        "leader": ctx.control.is_leader(),
    })
}

/// `GET /admin/ttl` (ADR 0051, roadmap U-07) — the second of U-07's
/// observability routes, copying `backup_store_view`'s own template above
/// with one deliberate difference: the TTL reaper runs on **every** node
/// (self-gated per tablet, `TtlScanHost::led_tablets`), never only on the
/// control leader — so every node's own `reaper` field is a genuinely live
/// answer, not a stand-in for "not the leader" the way a follower's own
/// `janitor` field on `/admin/backup-store` is.
///
/// `reaper` is this node's own live
/// `animus_node::ttl_reaper::TtlReaperProgress` snapshot
/// (`ClientCtx::ttl_reaper_progress`, published by `ttl_reaper_loop`
/// through the `TtlReaperProgressHost` impl in `client_ctx_host.rs`) — its
/// own `cursor` field is already a JSON-safe, hex-truncated projection of
/// the loop's real driver-local resume key (never raw bytes). `tables` is
/// every TTL-enabled table in the replicated catalog
/// (`{name, attribute, enabled}` — `enabled` is always `true` here since a
/// disabled table carries no `TtlSpec` at all and so never appears,
/// mirroring `DescribeTimeToLive`'s own `ENABLED`/`TtlSpec::is_some`
/// convention). `leader_tablets` counts this node's own currently-hosted
/// tablets (`ctx.edge.hosted_groups()`) that are (a) this node's own
/// leader and (b) belong to a TTL-enabled table — the tablets this node's
/// reaper is actually reaping right now, distinct from control-plane
/// leadership (which the backup janitor's own `leader` field reports).
fn ttl_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let meta = ctx.effective_metadata();
    let tables: Vec<Value> = meta
        .schemas
        .iter()
        .filter_map(|(name, schema)| {
            schema.ttl.as_ref().map(|ttl| {
                json!({
                    "name": name,
                    "attribute": ttl.attribute_name,
                    "enabled": true,
                })
            })
        })
        .collect();
    let leader_tablets = ctx
        .edge
        .hosted_groups()
        .into_iter()
        .filter(|(tablet, group)| {
            group.is_leader()
                && meta
                    .tablets
                    .get(tablet)
                    .and_then(|t| t.table.as_ref())
                    .is_some_and(|table| meta.table_ttl(table).is_some())
        })
        .count();
    let reaper = ctx.ttl_reaper_progress.lock().unwrap().clone();

    json!({
        "reaper": reaper,
        "tables": tables,
        "leader_tablets": leader_tablets,
    })
}

/// `GET /admin/gc` (ADR 0042 §10/ADR 0043 §A9, roadmap U-07) — the third of
/// U-07's four observability routes, copying `backup_store_view`'s own
/// template above: the DynamoDB Streams **segment janitor**
/// (`segment_janitor::segment_janitor_loop`) is control-plane-**leader**-
/// only, exactly like the backup janitor, so this route's own `leader`
/// field and a follower's honestly-`idle` `janitor` field mean the same
/// thing here as they do on `/admin/backup-store` — see the lesson recorded
/// in `docs/engineering-lessons.md` on why this route therefore copies that
/// route's single-fetch dashboard shape rather than `/admin/ttl`'s
/// per-node fan-out.
///
/// `janitor` is the live `segment_janitor::SegmentJanitorProgress` snapshot
/// (`ClientCtx::segment_janitor_progress`) — see that type's own doc for
/// what each phase/counter means; unlike the backup-store and TTL routes,
/// this progress type lives entirely in `animusd` (`segment_janitor.rs`
/// never moved to `animus-node`, see that crate's own `CLAUDE.md`), so
/// there is no capability trait between the loop and this field.
///
/// **`dropped_tables_pending` is deliberately omitted**: `MetaCommand::
/// DropTableTablets` removes a table's tablet rows from the replicated
/// catalog *synchronously*, at apply time — there is no durable "dropped
/// table tombstone" row anywhere in `Metadata` for this route to count.
/// What genuinely stays pending after a drop is each node's own *local*
/// on-disk reclaim of that tablet's now-orphaned engine files, tracked only
/// as an ephemeral, per-node diff the tablet-host reconciler (ADR 0024,
/// `animus_cp_data::host::plan`) recomputes fresh every tick from live
/// hosted-vs-catalog state — not a replicated count this route (or any
/// single node) can answer cheaply without a local filesystem scan across
/// every node in the cluster. See ADR 0024's own doc for that mechanism;
/// it is a different subsystem from the segment janitor this route
/// reports on, despite both being colloquially "garbage collection."
fn gc_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let janitor = ctx.segment_janitor_progress.lock().unwrap().clone();
    json!({
        "janitor": janitor,
        "leader": ctx.control.is_leader(),
    })
}

/// `GET /admin/segment-store` (ADR 0043 §A7b, roadmap U-07) — the fourth
/// and last of U-07's observability routes, copying `backup_store_view`'s
/// own template (cab41a8) with one addition on top of the store-config/
/// bounded-local-object-scan shape every earlier U-07 route already
/// established: the shard→replica **placement** every stream shard was
/// given, which the route's own name promises and which the roadmap notes
/// is "already inside `ClusterSegmentStore`" — a shard's replica set is
/// decided exactly once, at seal time, by
/// [`animus_cp_data::cluster_segment_store::ClusterSegmentStore::
/// put_replicated`]'s own placement selection, and recorded durably right
/// there in [`animus_control::StreamShardRow::replicas`] — so this route
/// reads that already-agreed record rather than recomputing placement a
/// second way.
///
/// `store` is this node's own configured segment store (same redaction/
/// control-only-node-absence convention as `backup_store_view`'s `store`
/// field — see [`crate::AdminInfo::segment_store`]'s own doc). `shards` is
/// `null` for the single-shared-directory `fs` opt-in — every node already
/// reads the identical directory there, so there is no per-node replica
/// concept to report (the exact "empty `replicas`, ask any node" signal
/// [`crate::SegmentStoreHandle::put_sealed`]'s own doc describes) — and
/// otherwise one entry per row in the replicated `stream_shards` catalog
/// (identical on every node, ADR 0038): `shard` rendered via
/// [`animus_cp_data::segment::shard_id`] (`shardId-<tablet>-<epoch>`, the
/// same wire id ADR 0042 §2 defines), `replicas` the recorded node ids
/// (already sorted, `ClusterSegmentStore::put_replicated`'s own doc), and
/// `local` whether this node's own id is among them. `local_objects` is a
/// bounded live local scan
/// ([`crate::SegmentStoreHandle::list_local`]/[`crate::
/// SegmentStoreHandle::get_local`] — this store's own local building
/// block, never the cluster-fallback `get_from`/`get_sealed` read path),
/// mirroring `backup_store_view`'s identical object-count/byte scan (same
/// cap, same truncation flag). Segment ids carry no fixed top-level
/// namespace the way a backup object's `backup/` prefix does (`animus_
/// cp_data::segment::segment_id`'s own doc: `{table}/{label}/{tablet}/
/// {epoch}/...`), so this scan lists the store's WHOLE local directory —
/// safe because that directory (`dir.join("segments")`) is already
/// disjoint from the backup store's own (`dir.join("backups")`), never
/// mixing the two stores' objects.
const SEGMENT_STORE_OBJECT_BYTES_SCAN_CAP: usize = 200;

async fn segment_store_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let store = ctx.admin.segment_store.as_ref().map_or(Value::Null, |v| {
        json!({
            "kind": v.kind,
            "location": v.path.as_deref().map(crate::redact_store_location),
        })
    });
    let is_cluster = matches!(ctx.admin.segment_store.as_ref(), Some(v) if v.kind == "cluster");

    let shards = if is_cluster {
        let meta = ctx.effective_metadata();
        let self_id = ctx.env.node_id();
        let rows: Vec<Value> = meta
            .stream_shards
            .iter()
            .map(|((tablet, epoch), row)| {
                json!({
                    "shard": animus_cp_data::segment::shard_id(tablet.0, *epoch),
                    "replicas": row.replicas.iter().map(NodeId::to_string).collect::<Vec<_>>(),
                    "local": row.replicas.contains(&self_id),
                })
            })
            .collect();
        Value::Array(rows)
    } else {
        Value::Null
    };

    let local_objects = match ctx.segment_store.list_local("").await {
        Ok(ids) => {
            let total = ids.len();
            let truncated = total > SEGMENT_STORE_OBJECT_BYTES_SCAN_CAP;
            let scan = &ids[..total.min(SEGMENT_STORE_OBJECT_BYTES_SCAN_CAP)];
            let mut bytes: u64 = 0;
            for id in scan {
                if let Ok(Some(b)) = ctx.segment_store.get_local(id).await {
                    bytes += b.len() as u64;
                }
            }
            json!({"count": total, "bytes": bytes, "truncated": truncated})
        }
        Err(e) => {
            tracing::warn!(error = %e, "admin segment-store: local object list failed");
            Value::Null
        }
    };

    json!({
        "store": store,
        "shards": shards,
        "local_objects": local_objects,
    })
}

/// `GET /admin/debug/inboxes` (ADR 0026 inbox-growth investigation,
/// measure-first PR) — this node's own `ProdEnv` demultiplexed-inbox
/// snapshot (`animus_env::ProdEnv::inbox_stats`, `top_n = 20`): total
/// queued frames/bytes, and the 20 largest streams by queued bytes,
/// descending, each decoded as far as this node's own replicated
/// `Metadata` allows (ADR 0026/0040: stream `0` is `PRIMARY_STREAM`, the
/// control plane or a non-split tablet's own CP group on this combined
/// node; a nonzero stream id is a tablet id, `stream = tablet_id`) —
/// naming the tablet's table and lifecycle state when the id still names
/// a live tablet, or flagging it as a stream this node's own tablet map no
/// longer recognizes (a retired split parent, or a tablet this node no
/// longer replicates) when it doesn't. **Concrete, not `<E: Env>`-generic**
/// — `inbox_stats` is a `ProdEnv`-only inherent method with no `SimEnv`
/// analogue, so this is reached only from the concrete `impl AdminHost for
/// ClientCtx` (`E = ProdEnv` by default); `GenericAdminHost`'s own request
/// falls through to the trait's default `{"available": false}` body
/// instead. Pure observer (ADR 0020) — never wakes/touches a stream, only
/// reads the demux's own bookkeeping.
const DEBUG_INBOXES_TOP_N: usize = 20;

#[cfg(feature = "server")]
fn debug_inboxes_view(ctx: &ClientCtx) -> Value {
    let stats = ctx.env.inbox_stats(DEBUG_INBOXES_TOP_N);
    let meta = ctx.effective_metadata();
    let self_id = ctx.env.node_id();
    let top_streams: Vec<Value> = stats
        .top_streams
        .iter()
        .map(|s| {
            let decoded = if s.stream == PRIMARY_STREAM {
                json!({"kind": "primary", "note": "control plane, or a non-split tablet's CP group"})
            } else if s.stream == animus_cp_data::heartbeat_batch::HEARTBEAT_BATCH_STREAM {
                json!({"kind": "heartbeat_batch", "note": "reserved HEARTBEAT_BATCH_STREAM (ADR 0044 phase 2, C-02)"})
            } else if s.stream == animus_cp_data::backup::BACKUP_SEGMENT_STREAM {
                json!({"kind": "backup_segment", "note": "reserved BACKUP_SEGMENT_STREAM (the on-demand backup store's ClusterSegmentStore)"})
            } else {
                match meta.tablets.get(&TabletId(s.stream)) {
                    Some(t) => json!({
                        "kind": "tablet",
                        "tablet": s.stream,
                        "table": t.table,
                        "state": format!("{:?}", t.state),
                        "hosted_here": t.replicas.contains(&self_id),
                    }),
                    None => json!({
                        "kind": "tablet",
                        "tablet": s.stream,
                        "table": Value::Null,
                        "note": "not in this node's current tablet map (retired split parent, or never/no-longer replicated here)",
                    }),
                }
            };
            json!({
                "stream": s.stream,
                "decoded": decoded,
                "frames": s.frames,
                "bytes": s.bytes,
                "waker_parked": s.waker_parked,
                "ever_polled": s.ever_polled,
                "since_last_pop_ms": s.since_last_pop_ms,
            })
        })
        .collect();
    json!({
        "available": true,
        "total_frames": stats.total_frames,
        "total_bytes": stats.total_bytes,
        "top_streams": top_streams,
    })
}

fn metrics_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let (counters, is_leader) = ctx.metrics_json();
    // Growth PR3 Fork F (ADR 0042 §14): this node's own per-tablet
    // change-append-rate estimates (bytes/sec) — the signal an operator
    // needs since a high-churn, small-footprint streamed table never
    // crosses the base-scoped byte auto-split threshold. Empty on a
    // control-only node.
    let stream_change_rates: Vec<Value> = ctx
        .stream_change_rates()
        .into_iter()
        .map(|(tablet, bytes_per_sec)| json!({"tablet": tablet.0, "bytes_per_sec": bytes_per_sec}))
        .collect();
    // W-09 (ADR 0034 amendment): the request-rate sibling of
    // `stream_change_rates` above — this node's own per-tablet **write**
    // rate estimates (ops/sec), the signal that catches a hot-but-small
    // tablet neither the byte nor the (streamed-only) change-rate trigger
    // can see. Empty on a control-only node. The two configured thresholds
    // ride alongside so an operator/dashboard doesn't have to fetch
    // `/admin/config` separately to know what "hot" means here.
    let request_rates: Vec<Value> = ctx
        .request_rates()
        .into_iter()
        .map(|(tablet, ops_per_sec)| json!({"tablet": tablet.0, "ops_per_sec": ops_per_sec}))
        .collect();
    // ADR 0065 (per-table throttling, W-08 step 3): this node's own
    // per-tablet throttle-bucket state — one entry per currently-tracked
    // tablet, mirroring `request_rates`'s own shape.
    let throttle: Vec<Value> = ctx
        .throttle_snapshot()
        .into_iter()
        .map(|e| {
            json!({
                "tablet": e.tablet.0,
                "read_tokens": e.read_tokens,
                "read_rate": e.read_rate,
                "read_throttled": e.read_throttled,
                "write_tokens": e.write_tokens,
                "write_rate": e.write_rate,
                "write_throttled": e.write_throttled,
            })
        })
        .collect();
    // ADR 0015 histogram amendment: the request-latency histograms, one entry
    // per `(op_class, status)` series that has seen a request (the Prometheus
    // text on `/metrics` always carries every series). Buckets are cumulative
    // with their `le` in seconds; `p50`/`p95`/`p99` are the same linear
    // bucket interpolation as `histogram_quantile` (an estimate, bounded by
    // the bucket width).
    let request_latency: Vec<Value> = ctx
        .latency_snapshot()
        .series
        .iter()
        .filter(|(_, h)| h.count() > 0)
        .map(|((class, status), h)| {
            let mut cum = 0_u64;
            let mut buckets: Vec<Value> = animus_env::metrics::latency_bucket_les()
                .iter()
                .zip(h.buckets.iter())
                .map(|(le, c)| {
                    cum += c;
                    json!({"le": le, "count": cum})
                })
                .collect();
            cum += h.buckets[h.buckets.len() - 1];
            buckets.push(json!({"le": "+Inf", "count": cum}));
            json!({
                "op_class": class.label(),
                "status": status.label(),
                "count": cum,
                "sum_seconds": animus_env::metrics::nanos_as_seconds(h.sum_nanos),
                "p50": h.quantile_seconds(0.50),
                "p95": h.quantile_seconds(0.95),
                "p99": h.quantile_seconds(0.99),
                "buckets": buckets,
            })
        })
        .collect();
    json!({
        "counters": counters,
        "is_leader": is_leader,
        "request_latency": request_latency,
        "stream_change_rates": stream_change_rates,
        "request_rates": request_rates,
        "throttle": throttle,
        "auto_split_bytes_threshold": ctx.admin.auto_split_bytes_threshold,
        "auto_split_ops_rate_threshold": ctx.admin.auto_split_ops_rate_threshold,
        // ADR 0065 §5(a), W-08 step 4: the effective cluster-wide throttle
        // default, alongside the per-tablet `throttle` array above.
        "throttle_read_units": ctx.admin.throttle_read_units,
        "throttle_write_units": ctx.admin.throttle_write_units,
    })
}

/// This node's metrics-history ring buffer (ADR 0020), backing the Overview
/// tab's read-path sparklines (docs/roadmap.md U-01) — a real live snapshot
/// each `/admin/metrics` sample, not a cluster-wide aggregate (the same
/// "per-node sink" caveat `/admin/metrics` itself carries).
fn metrics_history_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    json!({ "samples": ctx.metrics_history() })
}

/// How many of the control plane's own election timeouts a `leader_within`
/// read (issue #595) tolerates with no fresh contact before `/admin/health`
/// gives up on "recently had a leader" and degrades to 503.
///
/// Sized in election timeouts, not a flat duration, because the failure
/// mode this exists to survive is itself measured in election timeouts:
/// `RaftCore::start_pre_vote` clears the raw `leader_id` belief
/// (`RaftCore::leader`) the instant a node's OWN election timer lapses —
/// one missed heartbeat window is enough, even though the real leader may
/// be, and usually is, fully healthy. `3×` gives a couple of heartbeat
/// misses' worth of slack (a single scheduling stall, a slow GC pause, one
/// dropped UDP-equivalent heartbeat) before treating the node as genuinely
/// leaderless — small enough that a truly leaderless node (a real outage,
/// a stuck election) still flips to `503` within roughly one second at the
/// default 150ms election base, not tens of seconds.
pub(crate) const HEALTH_LEADER_GRACE_ELECTION_TIMEOUTS: u32 = 3;

fn health<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> (u16, Value) {
    let r = &ctx.control;
    // The raw, pre-vote-driven consensus belief (see `RaftCore::leader`'s
    // own doc) — kept in the body, unchanged, as an honest diagnostic:
    // `control_leader_known` still means exactly what it always has.
    let leader_known = r.leader().is_some();
    // Issue #595: the READINESS signal instead uses `leader_within`'s
    // hysteresis, so a follower whose own election timer merely lapsed
    // (no evidence the real leader is unhealthy) does not flip this node's
    // Kubernetes readiness probe (ADR 0060) to not-ready on every transient
    // one-sided delay of one election timeout or more. A genuinely
    // leaderless node still degrades to 503, just after
    // `HEALTH_LEADER_GRACE_ELECTION_TIMEOUTS` election timeouts of no
    // fresh contact rather than after exactly one. See
    // `docs/engineering-lessons.md`'s matching entry and ADR 0012/0060 for
    // the full account.
    let health_grace = r.election_timeout() * HEALTH_LEADER_GRACE_ELECTION_TIMEOUTS;
    let leader_recent = r.leader_within(health_grace).is_some();
    let hosted = ctx.edge.hosted_groups();
    let hosts_cp = !hosted.is_empty();
    // R-01 (d), ADR 0074 §2: a degraded `storage_full` signal while this node's
    // control WAL, or any hosted tablet group's WAL, is suspect after an ENOSPC.
    // The status code deliberately does NOT flip: the node still serves reads
    // (and the readiness probe pulling it out of rotation would take those
    // away too) — what it refuses is writes, with a named 503 `StorageFull`.
    let storage_full_groups: Vec<u64> = hosted
        .iter()
        .filter(|(_, g)| g.is_storage_full())
        .map(|(t, _)| t.0)
        .collect();
    let control_storage_full = r.is_storage_full();
    let storage_full = control_storage_full || !storage_full_groups.is_empty();
    // Issue #1220: a panicked consensus-loop task (control Raft driver /
    // Metadata apply loop, a CP-data group's driver / apply loop) is never
    // restarted, so the node is permanently dead for that group while every
    // other signal looks fine. Unlike `storage_full` this DOES fail
    // readiness: only a restart repairs it, so pull the node from rotation.
    // Read from this node's own env sink (what `ProdEnv` records into).
    let consensus_task_panics = ctx
        .env
        .metrics()
        .get(animus_env::metrics::Metric::ConsensusTaskPanics);
    let healthy = leader_recent && consensus_task_panics == 0;
    // ADR 0078 section 3: staggered hosting is an operational fact ("up but
    // still hosting"), not an error — advisory only. It is deliberately NOT
    // part of `healthy`, so it can neither fail this check nor the roll gate.
    let ramp = ctx.edge.hosting_ramp().get();
    let body = json!({
        "ok": healthy,
        "hosting_ramp": ramp.active(),
        "hosting_ramp_hosted": ramp.hosted,
        "hosting_ramp_deferred": ramp.deferred,
        "hosting_ramp_unsettled": ramp.unsettled,
        "consensus_task_panics": consensus_task_panics,
        "control_leader_known": leader_known,
        "control_leader_recent": leader_recent,
        "is_control_leader": r.is_leader(),
        "hosts_cp": hosts_cp,
        "storage_full": storage_full,
        "storage_full_control": control_storage_full,
        "storage_full_tablets": storage_full_groups,
        // ADR 0078, advisory only (never part of `ok`): the load monitor's
        // smoothed scheduling lag and the election-timeout stretch it implies
        // for the LAN base (ms; both 0 inside the dead band or when the
        // monitor is off), and the campaign governor's in-flight / queued
        // campaigns.
        "election_lag_ms": ctx.env.metrics().get(animus_env::metrics::Metric::CpElectionLagNanos) / 1_000_000,
        "election_stretch_ms": ctx.env.metrics().get(animus_env::metrics::Metric::CpElectionStretchNanos) / 1_000_000,
        "campaigns_inflight": ctx.env.metrics().get(animus_env::metrics::Metric::CpCampaignInflight),
        "campaigns_queued": ctx.env.metrics().get(animus_env::metrics::Metric::CpCampaignQueueDepth),
        // ADR 0079 layer 2, advisory only (never part of `ok`): awake data-plane
        // replicas, the effective awake cap (0 = the cap is off), bulk wakes
        // queued and ever deferred, and wakes that left quiescence over the cap.
        "awake": ctx.env.metrics().get(animus_env::metrics::Metric::CpAwakeReplicas),
        "awake_max_effective": ctx.env.metrics().get(animus_env::metrics::Metric::CpAwakeMaxEffective),
        "wake_queue_depth": ctx.env.metrics().get(animus_env::metrics::Metric::CpWakeQueueDepth),
        "wake_deferred": ctx.env.metrics().get(animus_env::metrics::Metric::CpWakeDeferred),
        "overcap_wakes": ctx.env.metrics().get(animus_env::metrics::Metric::CpWakeOvercap),
        // ADR 0079 layer 3, advisory only: per background pool (snapshot send /
        // receive, learner catch-up, split, compaction) the permits held now,
        // the high-water mark and the requests deferred; plus compactions that
        // bypassed the pool at the L0 safety valve. A pool that is off reads 0.
        "bg_permits": bg_permits_json(&ctx.env.metrics()),
        // ADR 0081 decision 5, advisory only (never part of `ok`: a node under
        // write load is working, not unhealthy, and a stall must not fail
        // readiness or the roll gate): tablet engines whose writes are being
        // delayed / are waiting now, the highest L0 table count on the node
        // (now and ever), the compaction write budget's effective bytes/s
        // (0 = off) and its debt, and the longest maintenance failure streak.
        "lsm_stall": lsm_stall_json(&ctx.env.metrics()),
        // ADR 0080 section 4, advisory only (never part of `ok`, so it can
        // neither fail readiness nor the roll gate): the node `QueuedBytes`
        // budget (0 = unlimited), what is charged now and its high-water mark,
        // whether the soft watermark (70 %) is crossed, and the transport
        // outbox's queued bytes. Refusals are the `overload_shed_*` counters.
        "queued_bytes_budget": ctx.overload.admission.budget().budget(),
        "queued_bytes": ctx.overload.admission.budget().used(),
        "queued_bytes_hwm": ctx.overload.admission.budget().hwm(),
        "queued_bytes_over_soft": ctx.overload.admission.budget().over_soft(),
        "transport_outbox_bytes": ctx.env.metrics().get(animus_env::metrics::Metric::TransportOutboxBytes),
    });
    // 503 until the control plane has had a RECENT leader (the readiness
    // signal, hysteresis-gated per issue #595); 200 once it does (whether
    // this node leads or follows).
    (if healthy { 200 } else { 503 }, body)
}

/// `GET /admin/live` (ADR 0060's 2026-09-07 amendment, issue #710): the
/// **liveness** signal, deliberately unconditional — `200` whenever this
/// admin server is up enough to answer at all, with **no** dependency on
/// control-leader knowledge, tablet hosting, or node role.
///
/// This exists because [`health`] above must NOT double as a liveness
/// probe: a pod recreated by the config-hash rolling restart (or joining
/// fresh) has no control leader until `animus-operator`'s
/// `advance_control_growth` adds it as a voter, which happens at most once
/// per reconcile — a healthy, correctly-joining process can go well past a
/// `livenessProbe`'s failure window with `/admin/health` legitimately
/// `503`. Gating liveness on the same hysteresis-gated `leader_within`
/// signal as readiness (issue #595) turned that ordinary join window into
/// a `SIGTERM` of a healthy process, restarting the join and, in the
/// worst case, cycling forever. See
/// `docs/adr/0060-kubernetes-operator.md`'s 2026-09-07 amendment and
/// `docs/engineering-lessons.md`'s matching entry for the full account.
///
/// `control_leader_recent` is carried in the body as a pure diagnostic
/// (mirroring [`health`]'s own field) so an operator staring at
/// `/admin/live` mid-incident can see readiness state at a glance — it
/// never affects this route's own status code.
fn live<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> (u16, Value) {
    let r = &ctx.control;
    let health_grace = r.election_timeout() * HEALTH_LEADER_GRACE_ELECTION_TIMEOUTS;
    let leader_recent = r.leader_within(health_grace).is_some();
    let body = json!({
        "ok": true,
        "role": node_role_str(&ctx.admin),
        "control_leader_recent": leader_recent,
    });
    (200, body)
}

/// `GET /admin/ready` (issue #1274): **data-plane readiness** -- `200` when
/// this node can serve the DynamoDB wire, `503` otherwise. Unlike [`health`]
/// it is NOT gated on a recent control-plane leader: the per-tablet Raft
/// groups keep serving linearizable reads/writes through a control-plane
/// quorum loss, and the client `Service` only routes to Ready pods, so
/// gating readiness on the control leader removed every client endpoint for
/// an outage that did not affect the data plane. What it does require: this
/// node has a trustworthy view of `Metadata` (the tablet map and schemas the
/// wire edge routes with: the same three-way signal the host reconciler's
/// pre-recovery guard uses), and no consensus-loop task has panicked (issue
/// #1220: only a restart repairs that). `control_leader_recent` is a pure
/// diagnostic. `/admin/health` keeps its stricter semantics unchanged.
fn ready<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> (u16, Value) {
    let r = &ctx.control;
    let health_grace = r.election_timeout() * HEALTH_LEADER_GRACE_ELECTION_TIMEOUTS;
    let leader_recent = r.leader_within(health_grace).is_some();
    let metadata_synced = r.last_applied() > 0
        || r.has_synced_metadata()
        || ctx
            .remote_metadata
            .lock()
            .expect("remote metadata poisoned")
            .is_some();
    let consensus_task_panics = ctx
        .env
        .metrics()
        .get(animus_env::metrics::Metric::ConsensusTaskPanics);
    let ok = metadata_synced && consensus_task_panics == 0;
    let body = json!({
        "ok": ok,
        "metadata_synced": metadata_synced,
        "consensus_task_panics": consensus_task_panics,
        "control_leader_recent": leader_recent,
    });
    (if ok { 200 } else { 503 }, body)
}

// ---- operator actions ---------------------------------------------------

#[derive(Deserialize)]
struct SplitReq {
    tablet: u64,
    split_key: String,
}

#[derive(Deserialize)]
struct TabletReq {
    tablet: u64,
}

#[derive(Deserialize)]
struct ReconfigureReq {
    tablet: u64,
    voters: Vec<NodeId>,
}

#[derive(Deserialize)]
struct DrainReq {
    node: NodeId,
    /// Drain even when `node` is the last Active member of a Region a global
    /// table pins (the decommission guard, ADR 0075 plan D10).
    #[serde(default)]
    force: bool,
}

/// `POST /admin/member/remove` request body (ADR 0032 PR3 decommission):
/// `node` is the drained member's **raftkv** id (the same id space every
/// other membership admin view/action already speaks).
#[derive(Deserialize)]
struct RemoveMemberReq {
    node: NodeId,
}

/// `POST /admin/member/add` request body (ADR 0030 online growth): `node` is
/// the new node's **raftkv** id (the id every other admin/status view already
/// speaks — `/admin/status`'s `members`, `/admin/config`'s `raftkv_id`), and
/// `labels` are optional residency/failure-domain labels (ADR 0005), same shape
/// as an existing member's.
#[derive(Deserialize)]
struct AddMemberReq {
    node: NodeId,
    #[serde(default)]
    labels: BTreeMap<String, String>,
}

/// `POST /admin/control/member/add` request body (ADR 0037 PR3, `node`
/// optional since the hardening trio's PR3, re-based onto ADR 0040 Decision C
/// in PR4): `node`, when given, is an **operator-supplied** control-plane
/// voter id, re-validated via `NodeId::propose` (see
/// `ClientCtx::admin_add_control_member`'s doc); omitted (`null` or absent,
/// `#[serde(default)]`), the control plane self-mints one (`NodeId::mint`)
/// instead. `addr` is that node's internal control-Raft listen address, not
/// its admin/client address. `labels` seed the minted member's topology
/// labels (ignored for an operator-supplied `node` that's already a member —
/// see the doc above), the same shape `AddMemberReq`'s does.
///
/// **`addr` is a plain wire-format string, not `SocketAddr` (issue #913)**:
/// a numeric `ip:port` or a DNS hostname:port, uninterpreted here — exactly
/// the shape `ProdEnv::merge_peer`/`NodeAddrs`'s own address fields already
/// use, and every other Kubernetes-pod-facing address surface in this
/// codebase (`RoleAddrs::advertise_host`, `ClientResponse::JoinInfo`) picked
/// for the identical reason: a pod's IP is not stable across a restart while
/// its per-ordinal DNS name is. Before this fix, `SocketAddr`'s own `FromStr`
/// could only ever parse a numeric address, forcing every caller (the
/// Kubernetes operator's own growth step included) to resolve and pin a
/// pod's *current* IP rather than pass its stable hostname — under mutual
/// TLS with DNS-only certificate SANs, dialing that pinned IP fails the
/// handshake outright (`ServerName::IpAddress` against a cert with no IP
/// SAN), permanently, since the very re-registration that would otherwise
/// replace the IP with the real hostname itself needs a working dial to the
/// newly-promoted node to land. See `docs/adr/0037-control-plane-membership-change.md`'s
/// issue #913 amendment and `crates/animus-operator/CLAUDE.md`'s S-07d
/// section for the full account.
///
/// Since widening `addr` to `String` also removed the free shape-checking
/// `SocketAddr::deserialize` used to give for free, the handler now runs a
/// cheap `host:port` shape guard of its own (issue #662,
/// [`looks_like_host_port`]) and returns a clean `400` for a garbled `addr`
/// instead of accepting anything or failing later as an opaque dial error.
#[derive(Deserialize)]
struct AddControlMemberReq {
    #[serde(default)]
    node: Option<NodeId>,
    addr: String,
    #[serde(default)]
    labels: BTreeMap<String, String>,
}

/// Cheap shape check for [`AddControlMemberReq::addr`] (and every other
/// `host:port` string this admin surface accepts): require a `:port` suffix,
/// the same minimal guard `main.rs::parse_seed_arg`/`animus_node::topology::
/// parse_not_leader_refusal` already use for the identical `host:port`
/// shape elsewhere in this codebase. This is deliberately **not** a real DNS
/// resolution — this handler runs generic over `E: Env` (a `SimEnv` test
/// drives it directly), and real I/O may only ever happen behind the `Env`
/// seam (ADR 0003); an unresolvable-but-shape-valid hostname is instead
/// caught later, as an ordinary dial failure, the same way a bad `--seed`
/// entry is.
fn looks_like_host_port(addr: &str) -> bool {
    addr.contains(':')
}

/// `POST /admin/control/member/remove` request body (ADR 0037 PR3): `node` is
/// the control-plane voter id to remove. `force` (ADR 0037 hardening PR2,
/// `#[serde(default)]` so pre-existing callers/old scripts keep working
/// unchanged) bypasses the liveness-aware quorum-loss guard — see
/// `ClientCtx::admin_remove_control_member`'s doc.
#[derive(Deserialize)]
struct RemoveControlMemberReq {
    node: NodeId,
    #[serde(default)]
    force: bool,
}

/// `POST /admin/control/transfer` request body (ADR 0020/0037, roadmap
/// U-05): `to` is the control-plane voter id leadership should move to. Named
/// `to` rather than `node` — every other control-member request body's
/// `node` names the member the action targets directly, whereas this one
/// names a *destination*, so a distinct field name avoids reading "remove
/// this node" and "hand leadership to this node" the same way at a glance.
#[derive(Deserialize)]
struct TransferControlLeadershipReq {
    to: NodeId,
}

async fn action_split<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, body: &[u8]) -> (u16, Value) {
    let req: SplitReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let resp = ctx
        .trigger_split(TabletId(req.tablet), req.split_key.into_bytes())
        .await;
    client_response_to_json(resp, json!({"ok": true, "tablet": req.tablet}))
}

#[derive(Deserialize)]
struct ThrottleDefaultsReq {
    read_units: Option<u64>,
    write_units: Option<u64>,
}

/// `POST /admin/throttle/defaults` (ADR 0065, W-08 step 3) — sets this
/// node's cluster-wide default throttle limits (`{"read_units": N|null,
/// "write_units": N|null}`, either field omitted/`null` disables that
/// direction) via `ClientCtx::set_throttle_defaults`. **This is the
/// test-reachable hook step 4's own config surface
/// (`ClusterSettings`/CLI/`CreateTable`'s `BillingMode`/
/// `ProvisionedThroughput`) is meant to replace** — a real deployment has
/// no other route to configure throttling today, since `TableSchema`
/// carries no `throughput` field yet. Local-node-only (matches every other
/// action here — no relay, no cluster-wide propagation): a multi-node
/// cluster's real-thread throttle test sets this on the node the client
/// actually dials, which for a leader-hosted write is sufficient since the
/// check runs where the write is served.
async fn action_set_throttle_defaults<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: ThrottleDefaultsReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    ctx.set_throttle_defaults(req.read_units, req.write_units);
    (
        200,
        json!({"ok": true, "read_units": req.read_units, "write_units": req.write_units}),
    )
}

#[derive(Deserialize)]
struct StreamGrowReq {
    table: String,
}

/// `POST /admin/stream/grow` (ADR 0042 §14, growth PR3): split every tablet
/// of a streamed table at its own byte-weighted median in one action — the
/// manual convenience the plan's own headline names ("split every tablet of
/// this streamed table now, without making me compute keys"). Reuses
/// `auto_split_loop`'s own materializing confirm path (`ClientCtx::
/// grow_stream` → `grow_stream_tablet` → `median_split_key` →
/// `trigger_split`, the last of which applies F11 rounding and Fork E's
/// single-token skip on its own). A per-tablet skip (Fork E's single-token
/// limit, or an empty/singleton tablet) is reported as `"skipped"` in that
/// tablet's own entry, never escalated into an overall failure — only a
/// request-shaped problem (unknown/unstreamed table) is a `400`.
async fn action_stream_grow<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: StreamGrowReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let results = match ctx.grow_stream(&req.table).await {
        Ok(results) => results,
        Err(e) => return (400, json!({"error": e})),
    };
    let mut split_count = 0u64;
    let mut skipped_count = 0u64;
    let mut error_count = 0u64;
    let tablets: Vec<Value> = results
        .into_iter()
        .map(|(tablet, resp)| {
            let (outcome, detail) = match resp {
                ClientResponse::PutOk => {
                    split_count += 1;
                    ("split", None)
                }
                ClientResponse::Error(e)
                    if e == crate::SPLIT_KEY_NOT_TOKEN_VIABLE
                        || e == crate::STREAM_GROW_NO_SPLIT_POINT
                        || e == crate::STREAM_GROW_MID_SPLIT =>
                {
                    skipped_count += 1;
                    ("skipped", Some(e))
                }
                ClientResponse::Error(e) => {
                    error_count += 1;
                    ("error", Some(e))
                }
                other => {
                    error_count += 1;
                    ("error", Some(format!("unexpected response: {other:?}")))
                }
            };
            json!({"tablet": tablet.0, "outcome": outcome, "detail": detail})
        })
        .collect();
    (
        200,
        json!({
            "ok": true,
            "table": req.table,
            "split_count": split_count,
            "skipped_count": skipped_count,
            "error_count": error_count,
            "tablets": tablets,
        }),
    )
}

async fn action_flush<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, body: &[u8]) -> (u16, Value) {
    let req: TabletReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let tablet = TabletId(req.tablet);
    let Some(g) = ctx.edge.local_cp(tablet) else {
        return not_hosted(tablet);
    };
    match g.flush_now().await {
        Some(Ok(())) => (
            200,
            json!({"ok": true, "tablet": req.tablet, "flushed": true}),
        ),
        Some(Err(e)) => (500, json!({"error": e})),
        None => (
            200,
            json!({"ok": true, "tablet": req.tablet, "backend": "memory", "flushed": false}),
        ),
    }
}

async fn action_compact<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: TabletReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let tablet = TabletId(req.tablet);
    let Some(g) = ctx.edge.local_cp(tablet) else {
        return not_hosted(tablet);
    };
    match g.compact_now().await {
        Some(Ok(())) => (
            200,
            json!({"ok": true, "tablet": req.tablet, "compacted": true}),
        ),
        Some(Err(e)) => (500, json!({"error": e})),
        None => (
            200,
            json!({"ok": true, "tablet": req.tablet, "backend": "memory", "compacted": false}),
        ),
    }
}

fn action_reconfigure<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, body: &[u8]) -> (u16, Value) {
    let req: ReconfigureReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let tablet = TabletId(req.tablet);
    // Reconfigure is leader-only — resolve the leader handle for this tablet.
    let Some(leader) = ctx.edge.cp_leader(tablet) else {
        return if ctx.edge.local_cp(tablet).is_some() {
            (
                409,
                json!({"error": "this node does not lead the tablet's CP group; retry on the leader"}),
            )
        } else {
            not_hosted(tablet)
        };
    };
    let desired: std::collections::BTreeSet<NodeId> = req.voters.into_iter().collect();
    // A manual admin step has no failure-detector input, so it always takes the
    // safe "healthy move" priority order (add before remove, gated on the
    // newcomer catching up) rather than the "remove first" failure-repair order
    // — see `RaftKvNode::reconfigure_step` (ADR 0029).
    match leader.reconfigure_step(&desired, &std::collections::BTreeSet::new()) {
        Some(stepped) => (
            200,
            json!({"ok": true, "tablet": req.tablet, "stepped_to": stepped.into_iter().collect::<Vec<_>>()}),
        ),
        None => (
            200,
            json!({"ok": true, "tablet": req.tablet, "stepped": false, "note": "already at target or no single-server step available"}),
        ),
    }
}

fn action_drain<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, body: &[u8]) -> (u16, Value) {
    let req: DrainReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match ctx.admin_drain(req.node.clone(), req.force) {
        Ok(()) => (
            200,
            json!({"ok": true, "node": req.node, "status": "Leaving"}),
        ),
        Err(e) => (409, json!({"error": e})),
    }
}

/// `GET /admin/member/drain-status?node=<id>` (ADR 0032 PR3) — the
/// decommission poll: whether `node` has finished draining (no tablet still
/// lists it as a replica) and isn't mid-service. Read-only, serves on any
/// node (reads `effective_metadata()`, so it works on a growth node too, and
/// takes no lock a concurrent drain/remove could contend on).
///
/// `status` is `"absent"` once the member has actually been removed (the
/// terminal state a `POST /admin/member/remove` reaches for), otherwise the
/// member's current status string (`"Active"`/`"Joining"`/`"Leaving"`/
/// `"Down"`) — the operator (or `animus admin decommission`) polls until
/// `tablets_remaining == 0` and `status` is not `"Active"`.
fn member_drain_status<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>, q: &str) -> (u16, Value) {
    let Some(node) = http::query_param(q, "node").and_then(|s| s.parse::<NodeId>().ok()) else {
        return (
            400,
            json!({"error": "missing or invalid `node` query parameter"}),
        );
    };
    let meta = ctx.effective_metadata();
    let tablets_remaining = meta.tablets_referencing(&node);
    let status = meta.members.get(&node).map_or(json!("absent"), |m| {
        serde_json::to_value(m.status).unwrap_or(Value::Null)
    });
    (
        200,
        json!({"node": node, "status": status, "tablets_remaining": tablets_remaining}),
    )
}

/// `POST /admin/member/remove {node}` — decommission (ADR 0032 PR3): remove a
/// drained member from the replicated `Metadata` (membership + address book).
/// **Local-control-leader-only**, deliberately **not** relayed — same shape
/// as `/admin/drain` (see [`crate::is_relayable_command`]'s doc and
/// `ClientCtx::admin_remove_member`'s doc for why removal specifically stays
/// off the relay path). An operator drains first (`/admin/drain`), polls
/// `/admin/member/drain-status` to completion, then calls this — exactly the
/// sequence `animus admin decommission` automates.
fn action_remove_member<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: RemoveMemberReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match ctx.admin_remove_member(req.node.clone()) {
        Ok(()) => (200, json!({"ok": true, "node": req.node, "removed": true})),
        Err(e) => (409, json!({"error": e})),
    }
}

/// `POST /admin/member/add {node, labels?}` — online cluster growth (ADR 0030):
/// register `node` (a new raftkv id) as `Down`, promoted to `Active` by its own
/// first heartbeat. Relayed (unlike `/admin/drain`), so it works from any
/// reachable admin port — including the new node's own, whose control role is
/// never a real control-group voter (see `ClientCtx::admin_add_member`'s doc).
async fn action_add_member<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: AddMemberReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match ctx.admin_add_member(req.node.clone(), req.labels).await {
        Ok(()) => (200, json!({"ok": true, "node": req.node})),
        Err(e) => (504, json!({"error": e})),
    }
}

/// `GET /admin/control/members` (ADR 0037 PR3) — the live control-plane voter
/// set plus the replicated address book, read-only and served on **any**
/// node (unlike the two mutating actions below, this is a plain view — a
/// `Remote`/data-only node answers honestly off the last `Status`/
/// `WatchMetadata` reply it observed, per `ControlHandle::config`'s doc).
/// `voters` is `null`, not `[]`, if this handle has never observed a voter set
/// at all (a `Remote` handle before its first sync) — the same "unknown vs.
/// genuinely empty" distinction `ControlHandle::config()`'s `Option` exists
/// to preserve; `/admin/raft`'s `voters` field predates that distinction and
/// stays an always-empty-list default for back-compat, but this new view has
/// no back-compat constraint to honor. The poll target for "has my
/// `control/member/add` committed / caught up" — `animus admin control-add`
/// polls this (via `ControlHandle::config` observed on the **new node's own**
/// admin port) until it reports itself a voter.
fn control_members_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let addrs = ctx.effective_metadata().node_addrs;
    json!({
        "voters": ctx.control.config().map(|v| v.into_iter().collect::<Vec<_>>()),
        "addrs": addrs,
    })
}

/// `POST /admin/control/member/add {node?, addr}` — grow the control group by
/// one voter (ADR 0037 PR3; `node` optional since the hardening trio's PR3).
/// **Local-control-leader-only, not relayed** — see
/// [`crate::ClientCtx::admin_add_control_member`]'s doc for the full
/// rationale, the collision/idempotence rules, and the allocator-minted path.
/// `addr` is the new voter's **internal control-Raft** listen address
/// (distinct from its admin/client/raftkv ports), a `host:port` string that
/// may be a literal address or a hostname (issue #662, see
/// [`AddControlMemberReq`]'s own doc) — `animus admin control-add` resolves
/// it from the new node's own `/admin/config` before calling this. Returns
/// `400` for a malformed `addr` ([`looks_like_host_port`]), never `500`.
/// The response's `"node"` is the **effective** id either way: echoed back
/// when operator-supplied, or the freshly-minted one when `node` was omitted
/// — the caller (the CLI, an operator) needs this to know what id the new
/// process should actually come up as.
async fn action_add_control_member<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: AddControlMemberReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    if !looks_like_host_port(&req.addr) {
        return (
            400,
            json!({"error": format!(
                "invalid `addr` {:?}: expected a `host:port` string (a literal address or a \
                 resolvable hostname)",
                req.addr
            )}),
        );
    }
    match ctx
        .admin_add_control_member(req.node, req.addr, req.labels)
        .await
    {
        Ok(node) => (200, json!({"ok": true, "node": node})),
        Err(e) => (409, json!({"error": e})),
    }
}

/// `POST /admin/control/member/remove {node}` — shrink the control group by
/// one voter (ADR 0037 PR3). **Local-control-leader-only, not relayed** — see
/// [`crate::ClientCtx::admin_remove_control_member`]'s doc for the quorum-loss
/// warning policy and the leader-self-removal transfer flow. A successful
/// removal's `warning` field is `null` in the ordinary case, or a non-empty
/// string for the deliberately-allowed-but-risky quorum-loss cases (ADR 0037
/// §2) — surfaced here, never swallowed, so `animus admin control-remove`
/// can print it.
async fn action_remove_control_member<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: RemoveControlMemberReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match ctx
        .admin_remove_control_member(req.node.clone(), req.force)
        .await
    {
        Ok(outcome) => (
            200,
            json!({"ok": true, "node": req.node, "warning": outcome.warning}),
        ),
        Err(e) => (409, json!({"error": e})),
    }
}

/// `POST /admin/tablet/force-new-config` request body (ADR 0077 phase 2).
#[derive(Deserialize)]
struct ForceTabletConfigReq {
    tablet: u64,
    /// The operator's explicit acknowledgement that writes this replica never
    /// received are lost and that the group's other replicas must be wiped.
    /// Absent or `false`: a read-only plan.
    #[serde(default)]
    acknowledge_data_loss: bool,
    /// When acknowledging: refuse unless the survivor's log still ends at
    /// this index (the plan's `last_log_index`).
    #[serde(default)]
    expect_last_log_index: Option<u64>,
}

fn force_config_plan_json(p: &animus_control::recover::ForceNewConfigPlan) -> Value {
    json!({
        "survivor": p.node,
        "old_term": p.old_term,
        "highest_known_term": p.highest_known_term,
        "new_term": p.new_term,
        "old_voters": p.old_voters,
        "old_learners": p.old_learners,
        "snapshot_index": p.snapshot_index,
        "last_log_index": p.last_log_index,
        "tail_entries_commit_unknown": p.tail_entries,
        "config_entry_index": p.config_entry_index,
        "already_single_voter": p.already_single_voter,
    })
}

/// `POST /admin/tablet/force-new-config {tablet, acknowledge_data_loss?,
/// expect_last_log_index?}` (ADR 0077 phase 2, issue #1273): force a new
/// single-voter configuration on THIS node's replica of a tablet group that
/// permanently lost its majority. Never automatic and never unacknowledged.
///
/// Order (ADR section 9): the node's reconciler rewrites the group's WAL
/// first (stopping only that group), then this handler commits
/// `CasTabletReplicas { tablet, expected_epoch, [survivor] }` on the control
/// plane, which keeps its own majority. The normal repair machinery then
/// re-grows the group to its policy RF. A CAS that does not commit leaves the
/// survivor serving as a one-voter group; re-running the same request is
/// safe (the WAL step is idempotent and the CAS is re-derived from the
/// current epoch).
async fn action_force_tablet_config<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: ForceTabletConfigReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let tablet = TabletId(req.tablet);
    let args = animus_cp_data::host::TabletRecoveryRequestArgs {
        tablet,
        acknowledged: req.acknowledge_data_loss,
        expect_last_log_index: req.expect_last_log_index,
    };
    let report = match ctx.edge.request_tablet_recovery(&ctx.env, args).await {
        Ok(r) => r,
        Err(e) => return (409, json!({"error": e})),
    };
    let txns: Vec<Value> = report
        .in_doubt_txns
        .iter()
        .map(|t| serde_json::to_value(t).unwrap_or(Value::Null))
        .collect();
    let mut out = json!({
        "tablet": req.tablet,
        "applied": report.applied,
        "plan": force_config_plan_json(&report.plan),
        "backup_file": report.backup_file,
        "commit_index": report.commit_index,
        "in_doubt_txns": txns,
        "may_lose": "writes the old group acknowledged that this replica never received; \
                     multi-item transactions can be left partial (each in-doubt id above is \
                     resolved by the coordinator, an absent record aborts)",
    });
    if !report.applied {
        out["next"] = json!(
            "re-send with acknowledge_data_loss=true and expect_last_log_index set to the \
             plan's last_log_index, on the replica with the HIGHEST log; wipe every other \
             replica's data before it runs again"
        );
        return (200, out);
    }

    // Step 2: correct the control plane's replica set, CAS on the current epoch.
    let survivor = report.plan.node.clone();
    let deadline = ctx
        .env
        .now()
        .saturating_add(std::time::Duration::from_secs(15));
    let mut committed = false;
    let mut last_err = String::new();
    while ctx.env.now() < deadline {
        let meta = ctx.effective_metadata();
        let Some(t) = meta.tablets.get(&tablet) else {
            last_err = "the tablet left the tablet map".to_string();
            break;
        };
        if t.replicas == [survivor.clone()] {
            committed = true;
            break;
        }
        let cmd = animus_control::MetaCommand::CasTabletReplicas {
            tablet,
            expected_epoch: t.epoch,
            replicas: vec![survivor.clone()],
        };
        if !ctx.propose_schema(&cmd).await {
            last_err = "no control leader accepted the proposal".to_string();
        }
        ctx.env.sleep(std::time::Duration::from_millis(250)).await;
    }
    out["control_plane_committed"] = json!(committed);
    if !committed {
        out["control_plane_note"] = json!(format!(
            "the WAL was rewritten but the control plane's replica set was not corrected \
             ({last_err}); the survivor serves as a one-voter group meanwhile. Re-send the \
             same request to retry the CAS."
        ));
        return (202, out);
    }
    (200, out)
}

/// `POST /admin/control/transfer {to}` — move control-plane leadership to
/// another live voter (ADR 0020/0037, roadmap U-05). **Local-control-leader-
/// only, not relayed** — see [`crate::ClientCtx::admin_transfer_control_leadership`]'s
/// doc for the full rationale and its idempotent-if-already-leader/refuse-if-
/// not-a-voter/bounded-timeout contract. Mirrors
/// `action_remove_control_member`'s response shape (`{"ok": true, ...}` on
/// success, `409 {"error": ...}` on any refusal, including a timed-out
/// transfer) for the same reason every other control-member action here
/// does — a uniform shape for the dashboard/CLI to render.
async fn action_transfer_control_leadership<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: TransferControlLeadershipReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match ctx.admin_transfer_control_leadership(req.to.clone()).await {
        Ok(()) => (200, json!({"ok": true, "to": req.to})),
        Err(e) => (409, json!({"error": e})),
    }
}

/// `POST /admin/table/preferred-leader {table, region}` (ADR 0075 plan D3).
#[derive(Deserialize)]
struct PreferredLeaderReq {
    table: String,
    region: String,
}

async fn action_set_preferred_leader<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: PreferredLeaderReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    crate::global_tables::admin_set_preferred_leader(ctx, &req.table, &req.region).await
}

/// `GET /admin/capacity` (ADR 0079 section 1): the declared placement capacity
/// of every data-plane member, from this node's applied view. `declared` is
/// what `Metadata::node_capacity` holds (the default for a node that declares
/// nothing); `effective` is what placement actually uses, which is the default
/// for every node until `Gate::NodeCapacity` opens. `replicas` counts the
/// replicas (voters and learners) the tablet map puts on the node.
fn capacity_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let meta = ctx.effective_metadata();
    let mut replicas: std::collections::BTreeMap<&animus_env::NodeId, usize> =
        std::collections::BTreeMap::new();
    for t in meta.tablets.values() {
        for r in &t.replicas {
            *replicas.entry(r).or_insert(0) += 1;
        }
    }
    let cap_json =
        |c: animus_control::Capacity| json!({"weight": c.weight, "max_replicas": c.max_replicas});
    let nodes: Vec<Value> = meta
        .members
        .iter()
        .map(|(id, m)| {
            json!({
                "node": id,
                "status": format!("{:?}", m.status),
                "declared": cap_json(meta.capacity_of(id)),
                "effective": cap_json(meta.placement_capacity(id)),
                "replicas": replicas.get(id).copied().unwrap_or(0),
            })
        })
        .collect();
    json!({
        "gate_open": meta.capacity_gate_open(),
        "cluster_version": meta.cluster_version(),
        "nodes": nodes,
    })
}

/// `GET /admin/roll-health` (ADR 0073 Phase 3, D2): the server-side verdict
/// from this node's own view, see [`crate::roll_health`]. Always 200: `ok`
/// in the body is the verdict, so a caller polling it never mistakes "not
/// healthy yet" for a transport failure.
fn roll_health_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    ctx.roll_health_verdict(&ctx.effective_metadata()).to_json()
}

/// `POST /admin/cluster-version/finalize {to?, expected?}` (ADR 0073 Phase 2,
/// P2-C). **Local-control-leader-only, not relayed** — see
/// [`crate::ClientCtx::admin_finalize_cluster_version`].
#[derive(Deserialize)]
struct FinalizeClusterVersionReq {
    /// The version to raise to; must be `active + 1` when given.
    #[serde(default)]
    to: Option<u32>,
    /// Optional CAS on the currently active version.
    #[serde(default)]
    expected: Option<u32>,
}

async fn action_finalize_cluster_version<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    // An empty body is a plain "finalize the next version".
    let req: FinalizeClusterVersionReq = if body.iter().all(u8::is_ascii_whitespace) {
        FinalizeClusterVersionReq {
            to: None,
            expected: None,
        }
    } else {
        match parse_body(body) {
            Ok(r) => r,
            Err(e) => return e,
        }
    };
    ctx.admin_finalize_cluster_version(req.to, req.expected)
        .await
}

// ---- data write proxies (ADR 0021 dashboard) ----------------------------

#[derive(Deserialize)]
struct DynamoDataReq {
    /// The DynamoDB operation, e.g. `PutItem` (or the full `DynamoDB_20120810.PutItem`).
    op: String,
    /// The operation's JSON payload (the DynamoDB request body).
    #[serde(default)]
    payload: Value,
}

/// The `DynamoDB Streams` op names (ADR 0042 §3) — used to resolve a bare
/// `op` (no target-prefix dot) to the Streams read API rather than the item
/// API. Unambiguous: the item API has no op sharing any of these names, so a
/// bare op needs no further disambiguation.
const STREAMS_OPS: &[&str] = &[
    "ListStreams",
    "DescribeStream",
    "GetShardIterator",
    "GetRecords",
];

/// Resolve a `POST /admin/data/dynamo` request's bare-or-qualified `op` into
/// the full `X-Amz-Target` string, and its JSON `payload` into wire bytes —
/// the pure, dispatch-free half of [`action_data_dynamo`]/
/// [`action_data_dynamo_concrete`], factored out so the two dispatch-call
/// variants below can share it byte-for-byte rather than risk drifting.
fn resolve_dynamo_data_request(req: &DynamoDataReq) -> (String, Vec<u8>) {
    let target = if req.op.contains('.') {
        req.op.clone()
    } else if STREAMS_OPS.contains(&req.op.as_str()) {
        format!("DynamoDBStreams_20120810.{}", req.op)
    } else {
        format!("DynamoDB_20120810.{}", req.op)
    };
    let payload = serde_json::to_vec(&req.payload).unwrap_or_default();
    (target, payload)
}

/// Reshape a dispatch call's raw `(status, json-string)` result into the
/// `(status, Value)` shape [`action_data_dynamo`]/
/// [`action_data_dynamo_concrete`] both return.
fn dynamo_data_response(status: u16, json_body: String) -> (u16, Value) {
    let value = serde_json::from_str::<Value>(&json_body).unwrap_or(Value::String(json_body));
    (status, value)
}

/// `POST /admin/data/dynamo` — run a DynamoDB operation from the dashboard, by
/// reusing the DynamoDB edge's decode + execute path in-process (ADR 0021).
/// Reaches **both** services on that edge (ADR 0042 §3's same-listener fork):
/// a fully-qualified `op` (containing a `.`) passes through unchanged and is
/// routed by its own prefix; a bare `op` is resolved by name — one of
/// [`STREAMS_OPS`] gets the `DynamoDBStreams_20120810.` prefix, anything else
/// the item API's `DynamoDB_20120810.` prefix (the pre-existing default) —
/// then both go through [`crate::dynamo::execute_routed_as_generic`].
///
/// **This is the GENERIC variant — [`GenericAdminHost`]'s own `SimCluster`-
/// facing sibling, not production's** (ADR 0061 rung H, C-08 PR 2 rework):
/// `execute_routed_as_generic` only covers whatever
/// [`crate::dynamo::dispatch_item_op`] does, narrower than the full
/// DynamoDB operation set. The concrete `impl AdminHost for ClientCtx`
/// production actually serves `/admin/data/dynamo` through calls
/// [`action_data_dynamo_concrete`] instead, which reaches the full,
/// unmodified [`crate::dynamo::execute_routed`] — see that function's own
/// doc, and `docs/engineering-lessons.md`'s matching 2026-09-08 entry, for
/// why the two must stay genuinely separate rather than one generic
/// function used everywhere. Only called from [`GenericAdminHost`], itself
/// constructed solely by `SimCluster::admin` — the `cfg_attr` below mirrors
/// `crate::dynamo::execute_item_op_as`'s own dead-code allowance.
#[cfg_attr(not(test), allow(dead_code))]
async fn action_data_dynamo<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: DynamoDataReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let (target, payload) = resolve_dynamo_data_request(&req);
    let (status, json_body) = crate::dynamo::execute_routed_as_generic(
        ctx,
        &crate::authz::Principal::unrestricted(),
        &target,
        &payload,
    )
    .await;
    dynamo_data_response(status, json_body)
}

/// `POST /admin/data/dynamo`'s PRODUCTION dispatch — the concrete
/// `impl AdminHost for ClientCtx`'s own `action_data_dynamo` method calls
/// this, not the generic [`action_data_dynamo`] above. Same request
/// resolution ([`resolve_dynamo_data_request`], shared byte-for-byte with
/// the generic sibling so the two variants cannot silently drift apart),
/// but dispatches through the concrete, unmodified
/// [`crate::dynamo::execute_routed`] — every DynamoDB operation, not just
/// [`crate::dynamo::dispatch_item_op`]'s subset — exactly as this route
/// behaved before ADR 0061 rung H's `AdminHost` widening (and its rework:
/// see `docs/engineering-lessons.md`'s matching 2026-09-08 entry for why a
/// second, general-purpose "run whatever operation a client asks for"
/// proxy like this one is a materially different situation from every
/// other generic-dispatch widening in this crate's own `SimCluster`
/// series, which only ever paralleled the primary DynamoDB wire edge's own
/// caller).
#[cfg(feature = "server")]
async fn action_data_dynamo_concrete(ctx: &ClientCtx, body: &[u8]) -> (u16, Value) {
    let req: DynamoDataReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let (target, payload) = resolve_dynamo_data_request(&req);
    let (status, json_body) = crate::dynamo::execute_routed(ctx, &target, &payload).await;
    dynamo_data_response(status, json_body)
}

#[derive(Deserialize)]
struct DropTableReq {
    table: String,
}

/// `POST /admin/data/drop-table {table}` — drop a table: remove its schema from
/// the replicated catalog (ADR 0021 table management) **and** its tablets from
/// the replicated map, which triggers every replica's GC loop to reclaim the
/// table's data on disk (ADR 0024). Same sink as the
/// DynamoDB wire's own `DeleteTable` (`dynamo.rs::delete_table`); idempotent.
/// This is the dashboard's delete primitive.
async fn action_drop_table<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: DropTableReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    match ctx.drop_table(req.table.clone()).await {
        Ok(()) => (200, json!({ "ok": true, "table": req.table })),
        Err(e) => (409, json!({ "error": e })),
    }
}

/// Most keys a single `/admin/data/seed` request will write (the dashboard chunks
/// a larger seed into several requests so it can show progress + let tablets split
/// between chunks).
const SEED_MAX_PER_REQUEST: u64 = 200_000;
/// Cap on a synthetic value's size.
const SEED_MAX_VALUE_BYTES: usize = 1 << 20;
/// DynamoDB's own per-call cap on a `BatchWriteItem` request's items — the
/// unit this route batches at (ADR 0021 amendment, 2026-09-09): seeding now
/// rides the same real `BatchWriteItem` wire operation a client would call
/// (`crate::dynamo::execute_routed_as_generic`, the identical generic
/// dispatcher [`action_data_dynamo`]/`GenericAdminHost` use for `POST
/// /admin/data/dynamo`), so it inherits the wire operation's own item cap
/// rather than the old internal marker-batch arm's own tuned
/// `SEED_BATCH_SIZE`/`SEED_BATCH_MAX_BYTES` constants (now deleted — see
/// `docs/adr/0021-web-dashboard.md`'s matching amendment for why a
/// server-side seeder duplicating `PutItem`'s own byte shapes was the wrong
/// design in the first place, and `crates/animus-cli/CLAUDE.md`'s `seed`
/// entry for the client-side tool this route now mirrors byte-for-byte).
const SEED_BATCH_WRITE_CAP: u64 = 25;
/// Bound on in-flight `BatchWriteItem` chunks — mirrors `animus-cli seed`'s
/// own `--concurrency` default (see that command's own doc for why: each
/// chunk is dominated by *waiting* on the tablet leader's confirm loop, not
/// CPU, so several chunks in flight at once overlaps that latency instead
/// of paying it once per chunk sequentially).
const SEED_CONCURRENCY: usize = 8;
/// Bounded whole-chunk retry attempts for a chunk's own `UnprocessedItems`
/// (ADR 0065 §6 throttling, or a transient tablet-split refusal) before
/// giving up and reporting the remainder unwritten — the real wire
/// operation's own `UnprocessedItems` contract replaces the old seeder's
/// silent-drop behavior with something a caller can actually act on.
const SEED_MAX_RETRY_ATTEMPTS: usize = 6;
/// Backoff before a chunk's first retry; doubled (capped) each further
/// attempt. Clocked on `ctx.env.sleep` (never `tokio::time::sleep`), since
/// this route is `<E: Env, R: RelayClient>`-generic and reachable under
/// `SimEnv` (`SimCluster::admin`, via `GenericAdminHost`).
const SEED_RETRY_INITIAL_BACKOFF: Duration = Duration::from_millis(200);
/// Ceiling on the doubling backoff between retry attempts.
const SEED_RETRY_MAX_BACKOFF: Duration = Duration::from_secs(5);

#[derive(Deserialize)]
struct SeedReq {
    /// How many keys to write this request.
    count: u64,
    /// First index (partition keys are `key_prefix + zero-padded index`); the
    /// dashboard advances this per chunk.
    #[serde(default)]
    start: u64,
    /// Partition-key prefix (default `seed:`). Each seeded row is token-prefixed
    /// like any edge write (ADR 0022), so sequential indices still spread evenly
    /// across the table's hash ring. Ignored when the table declares a
    /// Number-typed partition key (the value must stay numeric — see
    /// [`seed_attr_value`]).
    #[serde(default)]
    key_prefix: Option<String>,
    /// Approximate serialized size of each seeded item in bytes (default 64),
    /// reached by padding a filler `payload` string attribute. An item's key
    /// attributes alone may exceed a tiny `value_bytes`; the floor is the
    /// unpadded item.
    #[serde(default)]
    value_bytes: Option<usize>,
    /// The table to seed into. **Required** (ADR 0023: every key names a table — no
    /// default, so a seed request without `table` fails to decode), and it must
    /// already have a tablet — seeding never creates or provisions one (a
    /// tablet-less table is a `404`).
    table: String,
}

/// The attribute value for a seeded key column: the column's declared catalog
/// type (ADR 0013) picks the DynamoDB scalar family, so a seeded item carries
/// its key with the type the table declared and `GetItem`/`Query` round-trips.
/// Number-family columns get the bare zero-padded index (a `key_prefix` would
/// not be numeric); `Binary` gets the prefixed text's bytes; everything else —
/// including types that are not valid DynamoDB keys (`Bool`/`Uuid`) — falls
/// back to a string, mirroring `animus_dynamo::schema::column_type_for`'s
/// permissive default. The exact typing convention `animus-cli seed`'s own
/// `seed_attr_value` mirrors client-side, so a row this route seeds and a row
/// the CLI seeds are byte-identical for the same `(table, index)`.
fn seed_attr_value(ty: ColumnType, prefix: &str, index_text: &str) -> AttributeValue {
    match ty {
        ColumnType::Number | ColumnType::Int | ColumnType::BigInt => {
            AttributeValue::N(index_text.to_string())
        }
        ColumnType::Binary => AttributeValue::B(format!("{prefix}{index_text}").into_bytes()),
        _ => AttributeValue::S(format!("{prefix}{index_text}")),
    }
}

/// Split `count` rows starting at `start` into `(chunk_start, chunk_len)`
/// pairs of at most `batch` rows each — pure so the boundary math (a shorter
/// last chunk, zero chunks for `count == 0`) is unit-testable without a
/// cluster. Mirrors `animus-cli`'s own `seed_chunk_bounds` (deliberately not
/// shared across the crate boundary — see this route's own doc).
fn seed_chunk_bounds(start: u64, count: u64, batch: u64) -> Vec<(u64, u64)> {
    let mut chunks = Vec::new();
    let mut i = 0u64;
    while i < count {
        let len = batch.min(count - i);
        chunks.push((start + i, len));
        i += len;
    }
    chunks
}

/// Recover the `PutRequest.Item` values a `BatchWriteItem` response's own
/// `UnprocessedItems.<table>` array names for `table` — the rows a chunk
/// needs to retry (ADR 0065 §6: a throttled or transiently-refused row is
/// echoed here, never silently dropped, unlike the deleted internal seeder
/// arms which had no such contract to report through at all).
fn seed_unprocessed_items(response: &Value, table: &str) -> Vec<Item> {
    response
        .get("UnprocessedItems")
        .and_then(|v| v.get(table))
        .and_then(Value::as_array)
        .into_iter()
        .flatten()
        .filter_map(|req| req.get("PutRequest")?.get("Item")?.as_object())
        .filter_map(|obj| animus_dynamo::wire::decode_item(obj).ok())
        .collect()
}

/// Submit one `BatchWriteItem` chunk through the **same generic dispatcher**
/// `POST /admin/data/dynamo` itself uses
/// (`crate::dynamo::execute_routed_as_generic`, `Principal::unrestricted()`
/// — this route has always been an unauthenticated internal proxy, ADR
/// 0020's trusted-operator-network posture, so there is no caller identity
/// to scope a policy to), retrying its own `UnprocessedItems` with a
/// bounded exponential backoff. `<E: Env, R: RelayClient>` so `SimCluster`
/// covers this route too (`GenericAdminHost`). Returns `(written,
/// unprocessed, first_error)` — `unprocessed` is nonzero only once every
/// retry attempt is exhausted.
async fn submit_seed_chunk<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    table: &str,
    mut items: Vec<Item>,
) -> (u64, u64, Option<String>) {
    let total = items.len() as u64;
    let mut backoff = SEED_RETRY_INITIAL_BACKOFF;
    let mut last_error = None;
    for attempt in 0..SEED_MAX_RETRY_ATTEMPTS {
        if items.is_empty() {
            return (total, 0, None);
        }
        if attempt > 0 {
            ctx.env.sleep(backoff).await;
            backoff = (backoff * 2).min(SEED_RETRY_MAX_BACKOFF);
        }
        let requests: Vec<Value> = items
            .iter()
            .map(|item| json!({"PutRequest": {"Item": animus_dynamo::wire::encode_item(item)}}))
            .collect();
        let payload = json!({"RequestItems": {table: requests}});
        let body = serde_json::to_vec(&payload).unwrap_or_default();
        let (status, resp) = crate::dynamo::execute_routed_as_generic(
            ctx,
            &authz::Principal::unrestricted(),
            "DynamoDB_20120810.BatchWriteItem",
            &body,
        )
        .await;
        if (200..300).contains(&status) {
            let resp_json: Value = serde_json::from_str(&resp).unwrap_or(Value::Null);
            let remaining = seed_unprocessed_items(&resp_json, table);
            if remaining.is_empty() {
                return (total, 0, None);
            }
            items = remaining;
        } else {
            last_error = Some(format!("BatchWriteItem failed (HTTP {status}): {resp}"));
        }
    }
    let remaining = items.len() as u64;
    (total - remaining, remaining, last_error)
}

/// `POST /admin/data/seed {table, count, start?, key_prefix?, value_bytes?}` —
/// bulk-write synthetic **DynamoDB items** to the CP plane to drive sharding
/// tests (ADR 0021). `table` is **required** and must **already exist** (ADR
/// 0023: seeding writes into a table, it does not create one — a non-existent
/// table is a `404`). Each row is a real item — the exact key/value shape
/// `animus-cli seed`'s own client-side generator produces — so seeded data
/// reads back through the DynamoDB edge's `GetItem`/`Query`/`Scan`, not just
/// the raw storage views. The key attributes come from the table's replicated
/// catalog schema (ADR 0013): partition key `key_prefix + zero-padded
/// (start..start+count)` (typed per the declared column, [`seed_attr_value`]),
/// plus the sort key (same index) when the table is composite; a table with
/// no catalog schema follows the legacy hash-only `pk` convention. A filler
/// `payload` attribute pads each item to ~`value_bytes`.
///
/// **This is a thin proxy over the real `BatchWriteItem` wire operation
/// (ADR 0021 amendment, 2026-09-09)** — the same operation, and the same
/// generic dispatcher, `POST /admin/data/dynamo` itself uses: every seeded
/// row is chunked at DynamoDB's own [`SEED_BATCH_WRITE_CAP`]-item
/// `BatchWriteItem` cap, issued with up to [`SEED_CONCURRENCY`] chunks in
/// flight, retrying a chunk's own `UnprocessedItems` ([`submit_seed_chunk`])
/// rather than silently dropping a throttled or transiently-refused row —
/// closing the drift hazard (re-deriving `PutItem`'s exact byte shapes by
/// hand) and the throttling-fidelity gap the old internal marker-batch/
/// per-item-funnel seeder arms both had. See `docs/adr/0021-web-dashboard.md`'s
/// matching amendment and `crates/animus-cli/CLAUDE.md`'s `seed` entry for
/// the full account, including why a server-side route still exists at all
/// (the dashboard's own bulk-seed form has no way to shell out to a
/// separate process).
async fn action_data_seed<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: SeedReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let count = req.count.min(SEED_MAX_PER_REQUEST);
    let prefix = req.key_prefix.unwrap_or_else(|| "seed:".to_string());
    let value_bytes = req.value_bytes.unwrap_or(64).min(SEED_MAX_VALUE_BYTES);
    // Every key names a table (ADR 0023), and seeding **writes into an existing
    // table** — it never creates one. Look the table up (a read of the replicated
    // tablet map); reject if it doesn't exist — the caller must create it first.
    let table = req.table;
    let meta = ctx.effective_metadata();
    if !meta.has_table_tablet(&table) {
        return (
            404,
            serde_json::json!({
                "error": format!("table `{table}` does not exist — create it first")
            }),
        );
    }
    // Resolve the row's DynamoDB key shape from the replicated catalog (ADR
    // 0013), the same source the wire edge's `schema_for` reads: attribute
    // names + declared types, sort key included when the table is composite.
    // A table with no catalog schema follows the legacy convention, hash-only
    // `pk` — a legacy table treats a missing sort key as absent
    // (`SchemaRegistry::extract_key`), so omitting `sk` keeps `GetItem{pk}`
    // addressable.
    let (pk_name, pk_ty, sort) = match meta.table_schema(&table) {
        Some(cs) => {
            let ty_of = |name: &str| {
                cs.columns
                    .iter()
                    .find(|c| c.name == name)
                    .map_or(ColumnType::String, |c| c.ty)
            };
            let sort = cs
                .clustering_keys
                .first()
                .map(|name| (name.clone(), ty_of(name)));
            (cs.partition_key.clone(), ty_of(&cs.partition_key), sort)
        }
        None => ("pk".to_string(), ColumnType::String, None),
    };
    // One seeded row: the exact item the DynamoDB edge's `PutItem` would
    // store, built the identical way `animus-cli seed` builds it
    // client-side. The filler `payload` attribute pads the serialized item
    // toward `value_bytes` (skipped in the corner case where the schema
    // claims that name for a key attribute).
    let seed_row = |index: u64, fill: usize| -> Item {
        let index_text = format!("{index:012}");
        let mut item = Item::new();
        item.insert(
            pk_name.clone(),
            seed_attr_value(pk_ty, &prefix, &index_text),
        );
        if let Some((sk_name, sk_ty)) = &sort {
            item.insert(sk_name.clone(), seed_attr_value(*sk_ty, "", &index_text));
        }
        item.entry("payload".to_string())
            .or_insert_with(|| AttributeValue::S("x".repeat(fill)));
        item
    };
    // Every row serializes to the same length (the index is fixed-width), so
    // measure the zero-filler envelope once — via the real wire item
    // encoding, the same JSON a `BatchWriteItem` request actually carries —
    // and derive the padding that lands the item at ~`value_bytes` (floored
    // at the unpadded item).
    let envelope =
        serde_json::to_string(&animus_dynamo::wire::encode_item(&seed_row(req.start, 0)))
            .unwrap_or_default()
            .len();
    let fill = value_bytes.saturating_sub(envelope);
    let row_bytes = envelope + fill;

    // ADR 0027: the seeder emulates a client issuing many `BatchWriteItem`
    // requests — one root span per request (not per chunk) mirrors a
    // `client_request` span's granularity.
    let span = tracing::info_span!("admin_seed", table = %table, count, start = req.start);
    let (written, unprocessed, first_err) = async {
        let written = std::sync::atomic::AtomicU64::new(0);
        let unprocessed_total = std::sync::atomic::AtomicU64::new(0);
        let first_err: std::sync::Mutex<Option<String>> = std::sync::Mutex::new(None);
        let chunks = seed_chunk_bounds(req.start, count, SEED_BATCH_WRITE_CAP);
        futures::stream::iter(chunks.into_iter().map(|(chunk_start, chunk_len)| {
            let table = &table;
            let written = &written;
            let unprocessed_total = &unprocessed_total;
            let first_err = &first_err;
            async move {
                let items: Vec<Item> = (0..chunk_len)
                    .map(|j| seed_row(chunk_start + j, fill))
                    .collect();
                let batch_span = tracing::info_span!(
                    "admin_seed_batch",
                    start_index = chunk_start,
                    len = chunk_len
                );
                let (w, u, err) = submit_seed_chunk(ctx, table, items)
                    .instrument(batch_span)
                    .await;
                written.fetch_add(w, std::sync::atomic::Ordering::Relaxed);
                unprocessed_total.fetch_add(u, std::sync::atomic::Ordering::Relaxed);
                if let Some(e) = err {
                    let mut fe = first_err.lock().unwrap();
                    if fe.is_none() {
                        *fe = Some(e);
                    }
                }
            }
        }))
        .buffer_unordered(SEED_CONCURRENCY)
        .for_each(|()| async {})
        .await;
        (
            written.load(std::sync::atomic::Ordering::Relaxed),
            unprocessed_total.load(std::sync::atomic::Ordering::Relaxed),
            first_err.into_inner().unwrap_or(None),
        )
    }
    .instrument(span)
    .await;

    // All writes failing is a server error; a partial failure still reports what
    // landed (so the dashboard can surface it without losing the count) — rows
    // still unprocessed after every retry attempt are named in `unprocessed`
    // and folded into `error` rather than silently dropped (ADR 0065 §6).
    let status = if written == 0 && count > 0 { 500 } else { 200 };
    let error = if unprocessed > 0 {
        Some(first_err.unwrap_or_else(|| {
            format!("{unprocessed} row(s) left unprocessed after {SEED_MAX_RETRY_ATTEMPTS} retry attempts")
        }))
    } else {
        first_err
    };
    (
        status,
        json!({
            "written": written,
            "requested": count,
            "start": req.start,
            "key_prefix": prefix,
            "value_bytes": value_bytes,
            // What each row actually serialized to (≥ `value_bytes` only when
            // the unpadded item alone is bigger).
            "item_bytes": row_bytes,
            "unprocessed": unprocessed,
            "error": error,
        }),
    )
}

// ---- helpers ------------------------------------------------------------

/// The `tablet` query parameter, defaulting to the bootstrap tablet (id 1) — the
/// whole-keyspace CP group on a cluster that has not split.
fn tablet_param(q: &str) -> TabletId {
    TabletId(
        http::query_param(q, "tablet")
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(1),
    )
}

/// Render a *value* (or any opaque byte string) as a lossy UTF-8 string for
/// human-readable debug output. For a data-plane **key**, use [`key_display`]
/// instead — its leading bytes are a binary partition token.
fn key_str(bytes: &[u8]) -> String {
    String::from_utf8_lossy(bytes).into_owned()
}

/// The display width of a base64url-rendered partition token: unpadded base64
/// of `n` bytes is `ceil(4n/3)` chars (11 for the 8-byte token).
const TOKEN_B64_LEN: usize = (TOKEN_BYTES * 4).div_ceil(3);

/// Unpadded base64url (RFC 4648 §5, `-`/`_` instead of `+`/`/`, no `=`) of the
/// binary partition token. URL-safe because a displayed key is pasted back into
/// `?key=`/`?start=` query strings, where the standard alphabet's `+` decodes as
/// a space (and `=` padding would percent-encode noisily).
fn token_base64(token: &[u8]) -> String {
    base64url_encode(token)
}

/// Inverse of [`token_base64`]. Strict: the canonical unpadded base64url form
/// only (see [`parse_key_display`], which leans on that strictness).
fn parse_token_base64(s: &str) -> Option<Vec<u8>> {
    base64url_decode(s)
}

/// Render a data-plane **key** for the dashboard's key views. A key written
/// through the DynamoDB wire edge or the bulk seeder is
/// `token || escape(pk) || rk` (ADR 0022/0023): the leading [`TOKEN_BYTES`] bytes
/// are the big-endian Murmur3 **partition token** — binary, not text — so lossy
/// UTF-8 would mangle them into replacement characters. Show that token as
/// unpadded base64url, a `:` separator, then the human-readable
/// `escape(pk) || rk` remainder as a lossy UTF-8 string.
///
/// But a plain-client `Put` stores its key **verbatim**, un-prefixed, so not every
/// key has a token. Distinguish by *content*: only a leading `TOKEN_BYTES`-run that
/// isn't all printable ASCII is a real binary token (a Murmur3 token is
/// overwhelmingly likely to contain a non-printable byte). A fully-printable key —
/// or one shorter than the token width — is shown as text unchanged. Inverse of
/// [`parse_key_display`], so a token-prefixed key shown in the browse view
/// round-trips back through the key inspector.
///
/// **An `N` sort key's remainder is no longer readable decimal text (ADR
/// 0063)** — `numkey`'s order-preserving encoding is binary, so it renders
/// through the same lossy-UTF-8 fallback as any other binary key bytes
/// (replacement characters, not the original digits). This is unchanged
/// display behavior for *this* function (it never special-cased `N`), just a
/// new case that now hits the binary path instead of showing clean text.
pub(crate) fn key_display(bytes: &[u8]) -> String {
    let printable = |b: &u8| (0x20..0x7f).contains(b);
    if bytes.len() < TOKEN_BYTES || bytes[..TOKEN_BYTES].iter().all(printable) {
        return String::from_utf8_lossy(bytes).into_owned();
    }
    let (token, rest) = bytes.split_at(TOKEN_BYTES);
    let mut s = token_base64(token);
    s.push(':');
    s.push_str(&String::from_utf8_lossy(rest));
    s
}

/// Inverse of [`key_display`]: turn a `<token-base64>:<remainder>` string (as
/// shown in the dashboard's key views) back into the raw key bytes, so clicking
/// a browsed key sends the *real* key to the inspector. A string not in that
/// form — no [`TOKEN_B64_LEN`]-char, `:`-terminated prefix decoding to exactly
/// [`TOKEN_BYTES`] bytes (e.g. a hand-typed plain key: the decode is strict —
/// URL-safe alphabet only, canonical trailing bits — so an accidental match is
/// rare) — is taken verbatim as raw bytes. The
/// remainder round-trips exactly when the original was valid UTF-8 (the common
/// printable-pk case); bytes that lossy UTF-8 already replaced cannot be
/// recovered, same as before this formatting.
fn parse_key_display(s: &str) -> Vec<u8> {
    let b = s.as_bytes();
    if b.len() > TOKEN_B64_LEN && b[TOKEN_B64_LEN] == b':' {
        let token = std::str::from_utf8(&b[..TOKEN_B64_LEN])
            .ok()
            .and_then(parse_token_base64)
            .filter(|t| t.len() == TOKEN_BYTES);
        if let Some(mut key) = token {
            key.extend_from_slice(&b[TOKEN_B64_LEN + 1..]);
            return key;
        }
    }
    b.to_vec()
}

fn wal_record_json(r: &WalRecordView) -> Value {
    match r {
        WalRecordView::Put {
            key,
            version,
            value_len,
        } => {
            json!({"type": "put", "key": key_display(key), "version": version, "value_len": value_len})
        }
        WalRecordView::Delete { key, version } => {
            json!({"type": "delete", "key": key_display(key), "version": version})
        }
        WalRecordView::DeleteRange {
            start,
            end,
            keys,
            version,
        } => json!({
            "type": "delete_range",
            "start": key_display(start),
            "end": key_display(end),
            "keys": keys,
            "version": version,
        }),
        WalRecordView::Batch { version, ops } => {
            json!({"type": "batch", "version": version, "ops": ops})
        }
        WalRecordView::MergeBatch { ops, max_version } => {
            json!({"type": "merge_batch", "ops": ops, "max_version": max_version})
        }
    }
}

// ---- credential catalog (ADR 0066 §6, S-02 step 2) -----------------------

/// Render one [`animus_control::CredentialRow`] with **no secret material
/// at all** — never `secret`, never `previous.secret`. Shared by `GET
/// /admin/credentials` and `system_table_value_display`'s own `Credential`
/// arm, so there is exactly one place in this crate that decides what a
/// credential row's admin-visible shape is.
fn credential_row_redacted(row: &animus_control::CredentialRow) -> Value {
    json!({
        "enabled": row.enabled,
        "policy": policy_json(&row.policy),
        "created_at": row.created_at,
        "updated_at": row.updated_at,
        // `rotation` is `null` outside a grace window — a caller checks
        // `rotation != null` rather than `previous_valid_until` alone
        // (which, absent a wrapper, could be confused with "0" or a stale
        // reading of a field that isn't there).
        "rotation": row.previous.as_ref().map(|p| json!({
            "previous_valid_until": p.valid_until,
        })),
    })
}

/// Render a [`animus_control::Policy`] as its own small JSON shape — not
/// `serde_json::to_value` on the type directly, so the wire shape is
/// stable and human-readable regardless of how `animus_control::TableMatch`/
/// `OpClass`'s own `#[derive(Serialize)]` happens to render (externally
/// tagged enum JSON, not the friendliest shape for an operator or the CLI
/// to read/build by hand).
fn policy_json(policy: &animus_control::Policy) -> Value {
    let tables = match &policy.tables {
        animus_control::TableMatch::All => json!({"kind": "all"}),
        animus_control::TableMatch::Names(names) => json!({"kind": "names", "names": names}),
        animus_control::TableMatch::Prefixes(prefixes) => {
            json!({"kind": "prefixes", "prefixes": prefixes})
        }
    };
    json!({
        "tables": tables,
        "ops": policy.ops.iter().map(op_class_str).collect::<Vec<_>>(),
    })
}

fn op_class_str(class: &animus_control::OpClass) -> &'static str {
    match class {
        animus_control::OpClass::Read => "read",
        animus_control::OpClass::Write => "write",
        animus_control::OpClass::Ddl => "ddl",
        animus_control::OpClass::Streams => "streams",
        animus_control::OpClass::Backup => "backup",
        animus_control::OpClass::Admin => "admin",
    }
}

/// The inverse of [`op_class_str`] — used only by [`parse_policy`] below.
fn parse_op_class(s: &str) -> Option<animus_control::OpClass> {
    Some(match s {
        "read" => animus_control::OpClass::Read,
        "write" => animus_control::OpClass::Write,
        "ddl" => animus_control::OpClass::Ddl,
        "streams" => animus_control::OpClass::Streams,
        "backup" => animus_control::OpClass::Backup,
        "admin" => animus_control::OpClass::Admin,
        _ => return None,
    })
}

/// The request-body shape [`policy_json`] renders, parsed back — the
/// `{"tables": {"kind": "all"|"names"|"prefixes", ...}, "ops": [...]}`
/// shape `animus-cli`'s `--policy-tables`/`--policy-ops` flags build.
#[derive(Deserialize)]
struct PolicyBody {
    tables: PolicyTablesBody,
    ops: Vec<String>,
}

#[derive(Deserialize)]
struct PolicyTablesBody {
    kind: String,
    #[serde(default)]
    names: Vec<String>,
    #[serde(default)]
    prefixes: Vec<String>,
}

/// Parse a [`PolicyBody`] into a real `animus_control::Policy`, or a `400`
/// error response naming exactly what was wrong.
fn parse_policy(body: PolicyBody) -> Result<animus_control::Policy, (u16, Value)> {
    let tables = match body.tables.kind.as_str() {
        "all" => animus_control::TableMatch::All,
        "names" => animus_control::TableMatch::Names(body.tables.names.into_iter().collect()),
        "prefixes" => {
            animus_control::TableMatch::Prefixes(body.tables.prefixes.into_iter().collect())
        }
        other => {
            return Err((
                400,
                json!({"error": format!("unknown policy.tables.kind `{other}` (expected all/names/prefixes)")}),
            ));
        }
    };
    let mut ops = std::collections::BTreeSet::new();
    for op in &body.ops {
        match parse_op_class(op) {
            Some(class) => {
                ops.insert(class);
            }
            None => {
                return Err((
                    400,
                    json!({"error": format!("unknown policy op `{op}` (expected read/write/ddl/streams/backup/admin)")}),
                ));
            }
        }
    }
    Ok(animus_control::Policy { tables, ops })
}

/// `GET /admin/credentials` (ADR 0066 §6) — every replicated credential
/// catalog row, redacted. **Never a secret** — see
/// [`credential_row_redacted`]'s own doc; regression:
/// `tests/admin_endpoint.rs::admin_credentials_view_never_serves_a_secret`.
fn credentials_view<E: Env, R: RelayClient>(ctx: &ClientCtx<E, R>) -> Value {
    let meta = ctx.effective_metadata();
    let rows: Vec<Value> = meta
        .credentials
        .iter()
        .map(|(id, row)| {
            let mut v = credential_row_redacted(row);
            v["id"] = json!(id);
            v
        })
        .collect();
    json!({ "credentials": rows })
}

#[derive(Deserialize)]
struct PutCredentialReq {
    id: String,
    secret: String,
    #[serde(default)]
    policy: Option<PolicyBody>,
    #[serde(default = "default_credential_enabled")]
    enabled: bool,
}

fn default_credential_enabled() -> bool {
    true
}

/// `POST /admin/credentials {id, secret, policy?, enabled?}` (ADR 0066
/// §1/§2/§6) — create or redefine a credential. `policy` defaults to
/// [`animus_control::Policy::allow_all`] (the pre-S-02 "every table, every
/// class but Admin" behaviour) when omitted. Proposes through the control
/// plane exactly like `dynamo.rs::update_time_to_live` — relayed to the
/// leader when this node isn't one — and commit-waits before answering, so
/// a `200` means the row is genuinely durable and replicated, not merely
/// accepted locally.
async fn action_put_credential<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: PutCredentialReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    if req.id.is_empty() {
        return (400, json!({"error": "`id` must not be empty"}));
    }
    let policy = match req.policy {
        Some(p) => match parse_policy(p) {
            Ok(policy) => policy,
            Err(e) => return e,
        },
        None => animus_control::Policy::allow_all(),
    };
    let now = ctx.env.wall_now().0 / 1000;
    let command_secret = animus_control::SecretKey::new(req.secret);
    let command_policy = policy;
    let command = MetaCommand::PutCredential {
        id: req.id.clone(),
        secret: command_secret.clone(),
        policy: command_policy.clone(),
        enabled: req.enabled,
        now,
    };
    let deadline = ctx
        .env
        .now()
        .saturating_add(crate::dynamo::SCHEMA_COMMIT_TIMEOUT);
    loop {
        ctx.propose_schema(&command).await;
        let meta = ctx.metadata_fresh().await;
        // The convergence check compares CONTENT (secret/policy/enabled),
        // never `updated_at == now` alone — `now` is whole seconds
        // (`CredentialRow::created_at`'s own doc), so a `Put` and a later
        // `Rotate`/`Put` issued within the same wall-clock second can
        // legitimately share the identical `now` value; a timestamp-only
        // check can then spuriously match the row from *before* this
        // specific command applied, on the very first poll, before the
        // propose above has had any chance to take effect. Content
        // equality has no such collision (see
        // `docs/engineering-lessons.md`'s matching entry, and the sibling
        // "a commit-wait must never pin a transient value" lesson this is
        // an instance of).
        if let Some(row) = meta.credential(&req.id)
            && row.secret == command_secret
            && row.policy == command_policy
            && row.enabled == req.enabled
        {
            let mut v = credential_row_redacted(row);
            v["id"] = json!(req.id);
            // ADR 0066 §1 (S-02 step 3): a `Put` can be the catalog's very
            // first row — refresh the SigV4 gate's fast path from the
            // `meta` this poll already fetched, no extra clone.
            ctx.refresh_catalog_credentials_flag(&meta);
            return (200, v);
        }
        if ctx.env.now() >= deadline {
            return (
                500,
                json!({"error": "PutCredential did not commit to the control plane in time \
                     (no leader reachable?)"}),
            );
        }
        ctx.env.sleep(crate::dynamo::SCHEMA_POLL_INTERVAL).await;
    }
}

#[derive(Deserialize)]
struct RotateCredentialReq {
    id: String,
    new_secret: String,
    grace_secs: u64,
}

/// `POST /admin/credentials/rotate {id, new_secret, grace_secs}` (ADR 0066
/// §2/§3/§6) — rotate a credential's secret with a dual-secret grace
/// window; the same propose-then-commit-wait shape as
/// [`action_put_credential`]. Rejected (`404`) against an unknown id —
/// there is nothing to rotate, mirroring `MetaCommand::RotateCredential`'s
/// own apply-time rejection.
async fn action_rotate_credential<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: RotateCredentialReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    if ctx.metadata_fresh().await.credential(&req.id).is_none() {
        return (
            404,
            json!({"error": format!("no such credential `{}`", req.id)}),
        );
    }
    let now = ctx.env.wall_now().0 / 1000;
    let command_new_secret = animus_control::SecretKey::new(req.new_secret);
    let command = MetaCommand::RotateCredential {
        id: req.id.clone(),
        new_secret: command_new_secret.clone(),
        grace_secs: req.grace_secs,
        now,
    };
    let deadline = ctx
        .env
        .now()
        .saturating_add(crate::dynamo::SCHEMA_COMMIT_TIMEOUT);
    loop {
        ctx.propose_schema(&command).await;
        let meta = ctx.metadata_fresh().await;
        // Content equality (the new current secret), never `updated_at ==
        // now` alone — see `action_put_credential`'s matching comment for
        // why a timestamp-only check can spuriously match pre-mutation
        // state when two commands share the same whole-second `now`.
        if let Some(row) = meta.credential(&req.id)
            && row.secret == command_new_secret
        {
            let mut v = credential_row_redacted(row);
            v["id"] = json!(req.id);
            return (200, v);
        }
        if ctx.env.now() >= deadline {
            return (
                500,
                json!({"error": "RotateCredential did not commit to the control plane in time \
                     (no leader reachable?)"}),
            );
        }
        ctx.env.sleep(crate::dynamo::SCHEMA_POLL_INTERVAL).await;
    }
}

#[derive(Deserialize)]
struct RevokeCredentialReq {
    id: String,
}

/// `POST /admin/credentials/revoke {id}` (ADR 0066 §2/§6) — revoke a
/// credential outright; the same propose-then-commit-wait shape as
/// [`action_put_credential`]. Idempotent — revoking an already-absent id
/// is a `200`, not an error, mirroring `MetaCommand::RevokeCredential`'s
/// own no-op-on-repeat semantics.
async fn action_revoke_credential<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    body: &[u8],
) -> (u16, Value) {
    let req: RevokeCredentialReq = match parse_body(body) {
        Ok(r) => r,
        Err(e) => return e,
    };
    let command = MetaCommand::RevokeCredential { id: req.id.clone() };
    let deadline = ctx
        .env
        .now()
        .saturating_add(crate::dynamo::SCHEMA_COMMIT_TIMEOUT);
    loop {
        ctx.propose_schema(&command).await;
        let meta = ctx.metadata_fresh().await;
        if meta.credential(&req.id).is_none() {
            // ADR 0066 §1 (S-02 step 3): a `Revoke` can be the catalog's
            // last row — refresh the fast path from the `meta` this poll
            // already fetched.
            ctx.refresh_catalog_credentials_flag(&meta);
            return (200, json!({"ok": true, "id": req.id}));
        }
        if ctx.env.now() >= deadline {
            return (
                500,
                json!({"error": "RevokeCredential did not commit to the control plane in time \
                     (no leader reachable?)"}),
            );
        }
        ctx.env.sleep(crate::dynamo::SCHEMA_POLL_INTERVAL).await;
    }
}

fn not_hosted(tablet: TabletId) -> (u16, Value) {
    (
        404,
        json!({
            "error": format!("this node hosts no replica of tablet {}; scrape a node that does", tablet.0)
        }),
    )
}

/// Parse a JSON request body into `T`, or return a `400` error response.
fn parse_body<T: for<'de> Deserialize<'de>>(body: &[u8]) -> Result<T, (u16, Value)> {
    serde_json::from_slice(body)
        .map_err(|e| (400, json!({"error": format!("invalid JSON body: {e}")})))
}

/// Map a wire [`ClientResponse`] (from a routed action like split) to an admin
/// JSON response: `PutOk` → `ok`, an error → `409`.
fn client_response_to_json(resp: ClientResponse, ok: Value) -> (u16, Value) {
    match resp {
        ClientResponse::PutOk => (200, ok),
        ClientResponse::Error(e) => (409, json!({"error": e})),
        other => (
            500,
            json!({"error": format!("unexpected response: {other:?}")}),
        ),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// A token-prefixed key: the binary 8-byte token renders as 11 chars of
    /// unpadded base64url, the printable `escape(pk)` remainder as text, and it
    /// round-trips exactly.
    #[test]
    fn key_display_shows_binary_token_as_base64_and_round_trips() {
        // A token with a guaranteed non-printable byte (0x00), so the heuristic
        // classifies it as binary regardless of the hash — then the readable pk.
        let mut key = vec![0x8a, 0x3f, 0x1c, 0x00, 0x77, 0xd2, 0xb6, 0xe1];
        key.extend_from_slice(b"user#42");
        let shown = key_display(&key);
        let (tok_b64, sep_rest) = shown.split_at(TOKEN_B64_LEN);
        assert_eq!(tok_b64, "ij8cAHfStuE");
        assert_eq!(sep_rest, ":user#42");
        assert_eq!(parse_key_display(&shown), key);
    }

    /// A token whose standard-base64 form contains `+`/`/` renders with the
    /// URL-safe `-`/`_` instead (a displayed key is pasted into `?key=` query
    /// strings, where a raw `+` decodes as a space), with no `=` padding, and
    /// still round-trips.
    #[test]
    fn key_display_token_base64_is_url_safe() {
        // 0xfb 0xff... encodes to base64 starting "+/" in the standard alphabet.
        let mut key = vec![0xfb, 0xff, 0xfe, 0x00, 0x77, 0xd2, 0xb6, 0xe1];
        key.extend_from_slice(b"user#42");
        let shown = key_display(&key);
        assert!(
            !shown.contains('+') && !shown.contains('/') && !shown.contains('='),
            "token must be unpadded URL-safe base64: {shown}"
        );
        assert_eq!(parse_key_display(&shown), key);
    }

    /// A key whose real token happens to be all binary also encodes, exercising
    /// the production seeded-item key layout (`dynamo::item_key`, the same bytes
    /// the DynamoDB edge writes) end to end (the display always reverses).
    #[test]
    fn key_display_round_trips_a_seed_key() {
        let key = crate::dynamo::item_key(&AttributeValue::S("user#42".to_string()), None);
        assert_eq!(parse_key_display(&key_display(&key)), key);
    }

    /// A plain-client `Put` stores its key verbatim (no token). A fully-printable
    /// key — or one shorter than the token width — is shown as text unchanged, and
    /// a plain string with no base64-token prefix is taken raw by the inverse.
    #[test]
    fn key_display_leaves_printable_keys_as_text() {
        assert_eq!(key_display(b"admin-key"), "admin-key");
        assert_eq!(key_display(b"ab"), "ab");
        assert_eq!(parse_key_display("admin-key"), b"admin-key".to_vec());
        assert_eq!(parse_key_display("seed:"), b"seed:".to_vec());
        // 11 printable chars then ':' — every char is in the URL-safe alphabet,
        // but the trailing bits are non-canonical (no byte string encodes to
        // "seed-000042"), so the strict decode rejects it and it is NOT
        // mistaken for a token prefix.
        assert_eq!(
            parse_key_display("seed-000042:x"),
            b"seed-000042:x".to_vec()
        );
        // A 12-char prefix (the old padded width) has no ':' at index 11, so it
        // never enters the token path at all.
        assert_eq!(
            parse_key_display("seed-0000042:x"),
            b"seed-0000042:x".to_vec()
        );
    }

    /// Issue #913: `AddControlMemberReq.addr` is a plain wire-format string,
    /// not `SocketAddr` — before this fix, `SocketAddr`'s own `FromStr`
    /// rejected any non-numeric address, forcing every caller (the
    /// Kubernetes operator's own growth step included) to resolve a pod's
    /// *current* IP rather than pass its stable per-ordinal DNS name. A DNS
    /// hostname:port must deserialize cleanly now, byte-for-byte, exactly
    /// as a numeric address always did.
    #[test]
    fn add_control_member_req_accepts_a_dns_hostname_addr() {
        let hostname = "e2e-3.e2e-internal.animus-e2e.svc.cluster.local:14000";
        let body = serde_json::json!({"node": "e2e-3", "addr": hostname, "labels": {}}).to_string();
        let req: AddControlMemberReq =
            serde_json::from_str(&body).expect("a DNS hostname:port addr must deserialize");
        assert_eq!(req.addr, hostname);
        assert_eq!(req.node.as_ref().map(NodeId::as_str), Some("e2e-3"));
    }

    /// The pre-existing numeric shape must keep working unchanged — this
    /// fix widens the accepted shape, it does not narrow or reinterpret the
    /// one every existing caller (the CLI's own `run_control_add*`, every
    /// `SimCluster` test) already sends.
    #[test]
    fn add_control_member_req_still_accepts_a_numeric_socket_addr() {
        let body = serde_json::json!({"addr": "127.0.0.1:14000"}).to_string();
        let req: AddControlMemberReq =
            serde_json::from_str(&body).expect("a numeric ip:port addr must still deserialize");
        assert_eq!(req.addr, "127.0.0.1:14000");
        assert_eq!(req.node, None);
    }

    /// [`looks_like_host_port`] is the handler's own shape guard now that
    /// `addr` is a bare `String` — every JSON string value deserializes, so
    /// this is what actually rejects a garbled `addr` with a `400` instead
    /// of silently accepting it (issue #662).
    #[test]
    fn looks_like_host_port_accepts_literal_and_hostname_forms() {
        assert!(looks_like_host_port("127.0.0.1:9001"));
        assert!(looks_like_host_port("localhost:9001"));
        assert!(looks_like_host_port(
            "pod-1.animus-internal.ns.svc.cluster.local:9001"
        ));
    }

    #[test]
    fn looks_like_host_port_rejects_a_portless_addr() {
        assert!(!looks_like_host_port("127.0.0.1"));
        assert!(!looks_like_host_port("localhost"));
        assert!(!looks_like_host_port(""));
    }
}

/// A second in-crate test module (mirrors `lib.rs`'s `confirm_futility_tests`/
/// `auto_split_median_tests` idiom): `system_table` needs a real `ClientCtx`
/// backed by a live control-plane system-keyspace engine, which only a real
/// node bring-up provides — no external `tests/` file can reach the
/// `pub(crate)`, `#[cfg(test)]`-only `Node::ctx_for_test`.
#[cfg(test)]
mod system_table_tests {
    use std::net::SocketAddr;
    use std::path::Path;
    use std::time::Duration;

    use animus_dynamo::wire::base64url_encode;
    use tokio::time::sleep;

    use crate::config::NodeRole;
    use crate::{ClusterConfig, RoleAddrs, run_node};

    use super::*;

    fn free_addrs(count: usize) -> Vec<SocketAddr> {
        let ls: Vec<std::net::TcpListener> = (0..count)
            .map(|_| std::net::TcpListener::bind("127.0.0.1:0").unwrap())
            .collect();
        ls.iter().map(|l| l.local_addr().unwrap()).collect()
    }

    fn single_node_config() -> ClusterConfig {
        let addrs = free_addrs(6);
        ClusterConfig {
            version: crate::config::CLUSTER_CONFIG_VERSION,
            nodes: vec![RoleAddrs {
                id: crate::config::node_id(0),
                role: NodeRole::Both,
                internal: addrs[0],
                client: addrs[1],
                dynamo: addrs[2],
                admin: addrs[3],
                intra: addrs[4],
                console: addrs[5],
                advertise_host: None,
                tls: None,
                encryption_key_path: None,
                labels: Default::default(),
                overload: None,
            }],
            dynamo_auth: None,
            cluster_settings: None,
        }
    }

    /// Bring up a single combined node, retrying against the documented
    /// port-TOCTOU race (`docs/engineering-lessons.md`): `free_addrs`'s probe
    /// releases its ports before the real bind, so another test binary can
    /// steal one under `cargo test --workspace` contention. Each attempt
    /// allocates a **fresh** config.
    async fn single_node(dir: &Path) -> crate::Node {
        let mut last_err = None;
        for attempt in 0..16 {
            let config = single_node_config();
            match run_node(&config, 0, dir.join(format!("node-{attempt}"))).await {
                Ok(node) => return node,
                Err(e) => {
                    last_err = Some(e);
                    sleep(Duration::from_millis(50)).await;
                }
            }
        }
        panic!(
            "could not bring up single node after retries (ports kept getting stolen): {last_err:?}"
        );
    }

    /// Regression: a crafted `after` cursor decoding to bytes past the
    /// reserved namespace's own end bound used to panic the request task
    /// (`engine.scan(start, end)` returns `Err(InvalidRange)` when `start >
    /// end`, and `after` is unvalidated client-supplied base64url) — now a
    /// clean 400 instead. The valid-cursor case rides the **same** node
    /// deliberately: bringing a node up is by far the expensive part, and
    /// this binary also carries wall-clock-sensitive liveness tests
    /// (`confirm_futility_tests`) that share the runner with whatever else
    /// is in flight, so one bring-up serves both assertions rather than two.
    #[tokio::test(flavor = "multi_thread", worker_threads = 2)]
    async fn after_cursor_is_validated_not_panicked_on() {
        let dir = tempfile::tempdir().unwrap();
        let node = single_node(dir.path()).await;
        let ctx = node.ctx_for_test();

        // Every byte 0xFF: guaranteed to sort past the reserved namespace's
        // own (ASCII-bytes-only) escaped end bound (`syskv::reserved_scan_
        // bounds`), so `scan_start > ns_end` deterministically.
        let bogus_after = base64url_encode(&[0xFF; 8]);
        let (status, body) = system_table(&ctx, &format!("after={bogus_after}")).await;
        assert_eq!(status, 400, "body: {body}");
        assert!(
            body.get("error").is_some(),
            "expected an error field, got {body}"
        );

        // A well-formed `after` at the start of the reserved namespace (the
        // empty-bytes cursor) is NOT out of range — the ordinary valid-input
        // path, proving the fix didn't turn a legitimate cursor into a 400.
        let after = base64url_encode(&[]);
        let (status, body) = system_table(&ctx, &format!("after={after}")).await;
        assert_eq!(status, 200, "body: {body}");
        assert_eq!(body["available"], true);
    }
}

/// `/admin/health`'s `bg_permits` object (ADR 0079 layer 3): one entry per
/// pool, read from the node's metrics.
fn bg_permits_json(m: &animus_env::MetricsHandle) -> serde_json::Value {
    use animus_env::metrics::Metric as M;
    let pool = |inflight, hwm, deferred| {
        serde_json::json!({
            "inflight": m.get(inflight),
            "hwm": m.get(hwm),
            "deferred": m.get(deferred),
        })
    };
    serde_json::json!({
        "snapshot_send": pool(M::BgPermitInflightSnapshotSend, M::BgPermitInflightHwmSnapshotSend, M::BgPermitDeferredSnapshotSend),
        "snapshot_recv": pool(M::BgPermitInflightSnapshotRecv, M::BgPermitInflightHwmSnapshotRecv, M::BgPermitDeferredSnapshotRecv),
        "catchup": pool(M::BgPermitInflightCatchup, M::BgPermitInflightHwmCatchup, M::BgPermitDeferredCatchup),
        "split": pool(M::BgPermitInflightSplit, M::BgPermitInflightHwmSplit, M::BgPermitDeferredSplit),
        "compaction": pool(M::BgPermitInflightCompaction, M::BgPermitInflightHwmCompaction, M::BgPermitDeferredCompaction),
        "compaction_overcap": m.get(M::BgCompactionOvercap),
    })
}

/// `/admin/health`'s `lsm_stall` object (ADR 0081 decision 5), read from the
/// node's metrics. Advisory only.
fn lsm_stall_json(m: &animus_env::MetricsHandle) -> serde_json::Value {
    use animus_env::metrics::Metric as M;
    serde_json::json!({
        "engines_slowed": m.get(M::StorageEnginesSlowed),
        "engines_stopped": m.get(M::StorageEnginesStopped),
        "l0_max": m.get(M::StorageL0TablesMax),
        "l0_hwm": m.get(M::StorageL0TablesHwm),
        "compaction_io_rate": m.get(M::StorageCompactionIoRate),
        "compaction_io_debt": m.get(M::StorageCompactionIoDebtBytes),
        "maintenance_failure_streak": m.get(M::StorageMaintenanceFailureStreak),
    })
}

#[cfg(test)]
mod admin_gate_tests {
    use super::admin_gate_exempt;

    /// ADR 0080 section 5 (4.7): probes and the scrape are never refused by the
    /// admin in-flight gate; everything else is.
    #[test]
    fn only_the_probe_routes_are_exempt() {
        for p in ["/admin/health", "/admin/live", "/metrics"] {
            assert!(admin_gate_exempt(p), "{p}");
        }
        for p in ["/admin/tablets", "/admin/roll-health", "/admin/config", "/"] {
            assert!(!admin_gate_exempt(p), "{p}");
        }
    }

    #[test]
    fn a_zero_admin_inflight_is_refused_by_validation() {
        let s = crate::config::OverloadSection {
            max_admin_inflight: Some(0),
            ..Default::default()
        };
        assert!(s.validate().is_err());
    }
}
