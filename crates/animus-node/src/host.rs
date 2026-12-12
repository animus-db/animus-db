//! Narrow **host-capability traits** (ADR 0061 rung C2, the second
//! 2026-08-28 amendment) that let a leaf background loop move into this
//! crate ahead of `ClientCtx` itself, which does not move until rung C5.
//!
//! Every one of `animusd`'s six background loops takes `ClientCtx` (four
//! also take `&RaftNode<ProdEnv>`), and `ClientCtx` is the 5,569-line brain
//! C5 moves last — so none of them can move as originally planned without
//! either dragging `ClientCtx` into this crate early or reimplementing its
//! logic here. Scoping each loop found it uses only a small, named slice of
//! `ClientCtx`'s surface: a control-plane leader handle, a read of
//! replicated `Metadata`, a handful of I/O primitives against a backup
//! object store, or (for the TTL reaper) a per-tablet scan/write pair. The
//! traits below name exactly that slice, one small trait per cohesive
//! capability rather than one fat trait — a loop's own generic bound is the
//! intersection of only the traits it actually needs, and no trait exists
//! that nothing but one loop uses only part of.
//!
//! `animusd`'s `ClientCtx` implements every trait here as a **thin,
//! logic-free delegation** to its own existing (unmoved) methods — see
//! `animusd/src/client_ctx_host.rs`. The loop's own control flow (the
//! sleep/tick/decide/propose shape, and — for the TTL reaper — the scan
//! cursor and per-item expiry decision) is what actually moves into this
//! crate; the deeper mechanics each capability method delegates to (Raft
//! apply, the ADR 0049 kind-write path, OCC, the segment-store wire format)
//! stay exactly where they are today, untouched, until C5 or later rungs
//! choose to move them on their own merits.

use std::io;
use std::time::Duration;

use animus_control::{Metadata, RaftNode};
use animus_dynamo::AttributeValue;
use animus_env::{Env, NodeId};
use animus_tablet::TabletId;
use async_trait::async_trait;
use serde_json::Value;

use crate::wire::{ClientRequest, ClientResponse};

/// This node's control-plane leader handle, if it currently believes it
/// leads — the one capability every loop in this rung needs, since each
/// self-gates its own tick on "am I the control-plane leader right now"
/// (`animusd`'s "run everywhere, self-gate" spawn pattern — see e.g.
/// `segment_janitor.rs`'s module doc). A control-only node and a combined
/// node answer this identically; a data-only node, which never runs a
/// local control `RaftNode` at all, always answers `None`.
///
/// Deliberately hands back a whole [`RaftNode<E>`] rather than exposing
/// `metadata()`/`propose()` as two separate trait methods: `RaftNode<E>` is
/// already `E`-generic (`animus-control`, no `ClientCtx` involved) and
/// already the type every loop's own tick function wants to hold locally
/// across an `await` — wrapping it a second time would add a layer with no
/// benefit.
pub trait ControlLeaderHost<E: Env> {
    /// The control-plane leader handle, or `None` if this node doesn't
    /// currently believe it leads.
    fn control_leader(&self) -> Option<RaftNode<E>>;
}

/// Durable object I/O for the **backup store** (ADR 0059 Train 1/3) — the
/// capability `backup_completion`/`backup_janitor`/`pitr_janitor` each use
/// a different slice of. Every method returns `None` on a **control-only**
/// leader, which provisions no backup-store handle at all (the documented
/// control-only-leader scope gap each of those modules' own doc restates
/// for its own phase) — a caller checks for `None` the same way the
/// pre-move code checked `ClientCtx::data_opt()`.
///
/// All four methods mirror `animusd`'s own `BackupStoreHandle` contract
/// exactly (see that type's doc): `put` returns the replica set the object
/// landed on (empty for a single-directory store); `list_local`/
/// `delete_local` are the local-only debug/sweep primitives
/// `SegmentStore::list`'s own contract licenses; `delete_at` targets a
/// specific, already-known replica set.
#[async_trait]
pub trait BackupObjectStore: Send + Sync {
    /// Durably store `bytes` at `id`, returning the replica set it landed
    /// on. `None` on a control-only leader.
    async fn backup_put(&self, id: &str, bytes: &[u8]) -> Option<io::Result<Vec<NodeId>>>;

    /// List this node's own locally-held object ids under `prefix`. `None`
    /// on a control-only leader.
    async fn backup_list_local(&self, prefix: &str) -> Option<io::Result<Vec<String>>>;

    /// Delete one of this node's own locally-held objects. `None` on a
    /// control-only leader.
    async fn backup_delete_local(&self, id: &str) -> Option<io::Result<()>>;

    /// Delete the object at `id` from every one of `replicas`. `None` on a
    /// control-only leader.
    async fn backup_delete_at(&self, replicas: &[NodeId], id: &str) -> Option<io::Result<()>>;
}

/// The on-demand backup janitor's own progress-reporting capability
/// (roadmap U-07) — lets [`crate::backup_janitor::backup_janitor_loop`]
/// publish its current phase/counters to a shared, admin-readable slot
/// without dragging any admin-surface type into this crate. Not
/// `async` — every implementation is a short, synchronous lock/mutate/drop
/// (see [`crate::backup_janitor::JanitorProgress`]'s own doc), so there is
/// nothing here for `async_trait` to buy.
///
/// `animusd::ClientCtx` backs this with an
/// `Arc<std::sync::Mutex<JanitorProgress>>`, mirroring `metrics_history`'s
/// own "plain `std::sync::Mutex` is fine, nothing here holds it across an
/// `.await`" precedent in that crate.
pub trait BackupJanitorProgressHost: Send + Sync {
    /// Apply `update` to the shared
    /// [`crate::backup_janitor::JanitorProgress`] under a short-held lock.
    fn update_backup_janitor_progress(
        &self,
        update: &mut dyn FnMut(&mut crate::backup_janitor::JanitorProgress),
    );
}

/// The TTL reaper's own narrow slice: a `Metadata` read, which tablets this
/// node leads, a pure local non-waking scan, and the one conditional-delete
/// write the reaper ever performs — see `ttl_reaper`'s module doc for the
/// full per-item contract each method must uphold (in particular: never
/// wake a quiesced group on a read, and every delete is conditional on the
/// exact TTL attribute value the scan observed).
#[async_trait]
pub trait TtlScanHost {
    /// This node's current view of replicated `Metadata` — mirrors
    /// `ClientCtx::effective_metadata()`'s own freshness contract (a
    /// possibly-cached read; see that method's doc for which callers must
    /// use the fresher alternative instead — the TTL reaper isn't one of
    /// them, since every decision here is idempotent and re-derived fresh
    /// next tick regardless).
    fn ttl_metadata(&self) -> Metadata;

    /// Every tablet id this node currently leads (any table, any state) —
    /// the reaper filters by table/TTL/state itself.
    fn led_tablets(&self) -> Vec<TabletId>;

    /// A pure **local, non-waking** scan of `tablet`'s own base-row kind,
    /// starting at `start` (inclusive), returning at most `limit` rows in
    /// key order. Must never wake a quiesced group (ADR 0048) — see
    /// `ttl_reaper`'s module doc for why that is load-bearing, not just an
    /// optimization.
    async fn scan_base_capped(
        &self,
        tablet: TabletId,
        start: &[u8],
        limit: usize,
    ) -> Vec<(Vec<u8>, Vec<u8>)>;

    /// Delete `table`'s item (`pk`/`sk`) on `tablet` through the ordinary
    /// kind-write path, conditional on `attribute` still holding exactly
    /// `expected` — a client's concurrent TTL refresh/removal must make
    /// this a no-op rather than raced. Tags the resulting change record as
    /// a TTL-reaper deletion (ADR 0051 §7). Wakes the group first (it is
    /// about to propose), mirroring the pre-move code's own
    /// wake-only-to-delete discipline.
    ///
    /// `Ok(true)` — deleted. `Ok(false)` — the condition failed (routine,
    /// not an error: the item was no longer known-expired by the time the
    /// delete reached the leader). `Err` — the write failed outright.
    #[allow(clippy::too_many_arguments)]
    async fn ttl_delete_if_attribute_equals(
        &self,
        tablet: TabletId,
        table: &str,
        pk: &AttributeValue,
        sk: Option<&AttributeValue>,
        attribute: &str,
        expected: AttributeValue,
    ) -> Result<bool, String>;
}

/// The TTL reaper's own progress-reporting capability (roadmap U-07) — the
/// `TtlScanHost`-driven sibling of [`BackupJanitorProgressHost`]: lets
/// [`crate::ttl_reaper::ttl_reaper_loop`] publish its own phase/cursor/
/// counters to a shared, admin-readable slot without dragging any
/// admin-surface type into this crate. Not `async` for the identical reason
/// `BackupJanitorProgressHost` isn't — every implementation is a short,
/// synchronous lock/mutate/drop (see [`crate::ttl_reaper::TtlReaperProgress`]'s
/// own doc), so there is nothing here for `async_trait` to buy.
///
/// `animusd::ClientCtx` backs this with an
/// `Arc<std::sync::Mutex<TtlReaperProgress>>`, the identical
/// `BackupJanitorProgressHost`/`metrics_history` precedent — **unlike** the
/// backup janitor (control-plane-leader-only, so only one node's progress
/// is ever meaningful), the TTL reaper runs on *every* node, self-gated
/// per tablet, so every node's own progress is a genuine, independently
/// meaningful answer.
pub trait TtlReaperProgressHost: Send + Sync {
    /// Apply `update` to the shared
    /// [`crate::ttl_reaper::TtlReaperProgress`] under a short-held lock.
    fn update_ttl_reaper_progress(
        &self,
        update: &mut dyn FnMut(&mut crate::ttl_reaper::TtlReaperProgress),
    );
}

/// A synchronous call/await RPC to another node's client API (ADR 0061 rung
/// C3b, the third 2026-08-28 amendment) — the capability behind
/// `control_handle::RemoteControlClient::metadata_fresh`'s leader-directed
/// `Status` fetch, and the seam a future sim-only implementor (rung C3d,
/// deferred) will need to let a `SimEnv`-driven cluster relay at all.
///
/// **Why this is a capability trait and not `Network` (ADR 0026)**:
/// `Network` is fire-and-forget `send_stream`/single-consumer `recv_stream`
/// with no request/response correlation, while relay is synchronous call/
/// await — riding it on `Network` would need `req_id`-correlated pending-
/// reply machinery this rung deliberately does not build (deferred whole to
/// C3d). Worse, `Network`'s `ProdEnv` impl dials the **`internal`** port
/// (raw Raft/`KvWire` frames) while relay dials **`intra`**/`client`; riding
/// relay on `Network` would collapse ADR 0047's port split, a production
/// wire-topology change this testability rung disclaims. See ADR 0061's
/// third 2026-08-28 amendment for the full argument.
///
/// `animusd` implements this over its own **unchanged** `relay_request`/
/// `relay_request_with_timeout` — still a fresh `TcpStream` per call, still
/// dialing the `intra`/`client` ports, still framed via [`crate::codec`]'s
/// C3a functions. **The transport timeout stays entirely inside the
/// implementor**: this trait takes `timeout` as a plain value handed to
/// whatever the implementor uses to enforce it (`animusd`'s impl wraps the
/// call in `tokio::time::timeout`, which cannot live in this crate at all —
/// see this crate's own `CLAUDE.md`'s "no tokio" invariant). A default
/// method here calling `tokio::time::timeout` would violate that same
/// invariant just as surely as a call site would, so there is deliberately
/// no default method — every implementor supplies its own enforcement.
///
/// Returns [`ClientResponse`] directly, never a `Result`: this mirrors
/// `animusd`'s existing `relay_request`, which already folds every
/// transport failure (connect/write/read/decode/timeout) into
/// `ClientResponse::Error(..)` rather than a separate error channel — a
/// caller that already branches on `ClientResponse` (every existing relay
/// call site) needs no new failure shape to handle.
///
/// **Supertrait bounds (`Clone + Send + Sync + 'static`) added by ADR 0061
/// rung C5 step 3a**, mirroring [`animus_env::Env`]'s own shape: once
/// `ClientCtx<E, R>` (`animusd`) carries an `R: RelayClient` alongside its
/// `E: Env`, its own `#[derive(Clone)]` and every background task that
/// spawns a future capturing a cloned `ClientCtx` need `ClientCtx<E, R>:
/// Clone + Send + Sync + 'static` to hold for *any* `R: RelayClient` — not
/// just the one concrete implementor that happens to exist today
/// (`animusd::AnimusdRelayClient`, a zero-sized type that already satisfied
/// all four trivially). Declaring the bounds here, once, is what lets every
/// `ClientCtx` method cluster stay written as `impl<E: Env, R: RelayClient>
/// ClientCtx<E, R>` without each one separately re-deriving (or forgetting)
/// the same bound — the alternative was a per-file bound that would have had
/// to cascade through every method-call chain crossing an `impl` block
/// boundary, which is most of them (`forwarding.rs` alone calls into all
/// four siblings by name).
#[async_trait]
pub trait RelayClient: Clone + Send + Sync + 'static {
    /// Relay `request` to `addr`'s client API and return its reply, or a
    /// `ClientResponse::Error` describing any transport failure
    /// (connect/write/read/decode/timeout) — never a panic, never a hang
    /// past `timeout`.
    async fn relay(
        &self,
        addr: String,
        request: &ClientRequest,
        timeout: Duration,
    ) -> ClientResponse;
}

/// The admin/debug HTTP-JSON endpoint's capability seam (ADR 0061 rung C4d,
/// ADR 0020) — one async method per `/admin/*` route this node's dispatch
/// table serves, each returning the exact `(status, body)`/`body` shape the
/// route already produces.
///
/// **Why one method per route, not the ~19 raw `ClientCtx` members
/// `admin.rs` actually touches** (`admin`, `admin_add_control_member`,
/// `admin_add_member`, `admin_drain`, `admin_remove_control_member`,
/// `admin_remove_member`, `control`, `control_storage`,
/// `cp_kind_write_item`, `data_opt`, `drop_table`, `edge`,
/// `effective_metadata`, `grow_stream`, `metrics_history`, `metrics_json`,
/// `raft`, `stream_change_rates`, `trigger_split` — a wider set than this
/// rung's own starting estimate found by actually scoping it): several of
/// those fields (`edge`, `control`, `control_storage`) are handles
/// (`ClusterEdgeState`, `ControlHandle`, `SharedEngine`) whose *own* further
/// methods (`hosted_groups`, `local_cp`, `lsm_sstables`, `wal_stats`, raw
/// engine/WAL scans, …) are what most handler bodies actually call, and
/// those handle types are hardcoded to `ProdEnv` in `animusd` today (they
/// move to `E: Env` only in rung C5, alongside `ClientCtx` itself). Naming
/// each of those as a *narrower* capability here — one trait method per raw
/// fact a handler reads — would mean rebuilding `ClientCtx`'s own shape one
/// accessor at a time, exactly the "contorted trait" failure mode the
/// second 2026-08-28 amendment named for rung C2 and the fourth named again
/// for `dynamo.rs`'s handlers. Instead each method here is "compute and
/// return this whole named admin view/action" — the same granularity
/// [`ControlLeaderHost::control_leader`] already established for handing
/// back a whole `RaftNode<E>` rather than decomposing it further. A future
/// sim-only implementor is free to synthesize each view however it likes;
/// nothing here requires it to reconstruct `animusd`'s own internals.
///
/// `animusd`'s `ClientCtx` implements this by **thin delegation to its own
/// existing, unmoved handler functions** (`admin.rs`'s `config_view`,
/// `raft_view`, `storage_lsm`, …) — every one of those functions, and the
/// full ~19-member `ClientCtx` surface + the deeper `ProdEnv`-hardcoded
/// handle types they reach, stays exactly where it is; only the *dispatch
/// table* (this trait plus [`crate::admin::dispatch`]) crossed the crate
/// boundary. `action_data_dynamo` still reaches `dynamo::execute_routed`
/// and `action_data_seed` still reaches the kind-write path — both
/// unmoved, unmodified — matching this rung's exclusion of `dynamo.rs`'s
/// `run_operation`/DDL handlers.
#[async_trait]
pub trait AdminHost: Send + Sync {
    /// `GET /admin/config`.
    async fn config_view(&self) -> Value;
    /// `GET /admin/peers`.
    async fn peers_view(&self) -> Value;
    /// `GET /admin/status` — this node's `effective_metadata()`, rendered.
    async fn status_json(&self) -> Value;
    /// `GET /admin/raft`.
    async fn raft_view(&self) -> Value;
    /// `GET /admin/raftkv?exact=`.
    async fn raftkv_view(&self, query: &str) -> Value;
    /// `GET /admin/txns?limit=` (issue #1380: the per-group decided list is
    /// capped at `limit`, totals are always exact).
    async fn txns_view(&self, query: &str) -> Value;
    /// `GET /admin/storage/lsm?tablet=`.
    async fn storage_lsm(&self, query: &str) -> (u16, Value);
    /// `GET /admin/storage/control`.
    async fn storage_control(&self) -> (u16, Value);
    /// `GET /admin/storage/wal?tablet=`.
    async fn storage_wal(&self, query: &str) -> (u16, Value);
    /// `GET /admin/storage/wal/segment?...`.
    async fn storage_wal_segment(&self, query: &str) -> (u16, Value);
    /// `GET /admin/storage/key?tablet=&key=`.
    async fn storage_key(&self, query: &str) -> (u16, Value);
    /// `GET /admin/storage/scan?tablet=&...`.
    async fn storage_scan(&self, query: &str) -> (u16, Value);
    /// `GET /admin/system-table?kind=&after=&limit=`.
    async fn system_table(&self, query: &str) -> (u16, Value);
    /// `GET /admin/backups`.
    async fn backups_view(&self) -> Value;
    /// `GET /admin/restores`.
    async fn restores_view(&self) -> Value;
    /// `GET /admin/metrics`.
    async fn metrics_view(&self) -> Value;
    /// `GET /admin/metrics/history`.
    async fn metrics_history_view(&self) -> Value;
    /// `GET /admin/member/drain-status?node=`.
    async fn member_drain_status(&self, query: &str) -> (u16, Value);
    /// `GET /admin/health` — readiness.
    async fn health(&self) -> (u16, Value);
    /// `GET /admin/live` — liveness (issue #710): unconditional `200`, no
    /// dependency on control-leader knowledge, hosting, or role — never
    /// gate this on the same signal [`health`](Self::health) uses.
    async fn live(&self) -> (u16, Value);
    /// `GET /admin/ready` -- data-plane readiness (issue #1274): `200` when
    /// this node can serve the DynamoDB wire (synced `Metadata`, no panicked
    /// consensus task); NOT gated on a recent control leader, unlike
    /// [`health`](Self::health).
    async fn ready(&self) -> (u16, Value);
    /// `POST /admin/tablet/split`.
    async fn action_split(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/stream/grow`.
    async fn action_stream_grow(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/storage/flush`.
    async fn action_flush(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/storage/compact`.
    async fn action_compact(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/raftkv/reconfigure`.
    async fn action_reconfigure(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/tablet/force-new-config` (ADR 0077 phase 2, issue #1273)
    /// -- force-new-configuration recovery of one tablet group that lost its
    /// voter majority, on the surviving replica's own node. Without the
    /// explicit acknowledgement it is a read-only plan.
    async fn action_force_tablet_config(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/drain`.
    async fn action_drain(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/member/add`.
    async fn action_add_member(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/member/remove`.
    async fn action_remove_member(&self, body: &[u8]) -> (u16, Value);
    /// `GET /admin/control/members`.
    async fn control_members_view(&self) -> Value;
    /// `POST /admin/control/member/add`.
    async fn action_add_control_member(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/control/member/remove`.
    async fn action_remove_control_member(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/control/transfer` (ADR 0020/0037, roadmap U-05) —
    /// transfer control-plane leadership to another live voter. Standalone
    /// sibling of `admin_remove_control_member`'s own internal self-removal
    /// transfer arm — this route lets an operator move leadership without
    /// also removing anyone.
    async fn action_transfer_control_leadership(&self, body: &[u8]) -> (u16, Value);
    /// `GET /admin/cluster-version` (ADR 0073 Phase 2, P2-C) — the active
    /// cluster version, every node's recorded range and build, the safe
    /// target and the Finalize blockers. Served by any node; the control
    /// leader additionally reports its live observation table.
    async fn cluster_version_view(&self) -> Value;
    /// `GET /admin/roll-health` (ADR 0073 Phase 3, D2) — the server-side
    /// "is it safe to touch the next node" verdict: control quorum, member
    /// statuses, the tablet ladder and this node's own group catch-up. Pure
    /// observer; never a readiness probe.
    async fn roll_health_view(&self) -> Value;
    /// `GET /admin/capacity` (ADR 0079 section 1) -- every data member's
    /// declared placement capacity (weight, `max_replicas`), the replicas it
    /// holds now, and whether placement is allowed to read capacity yet
    /// (`Gate::NodeCapacity`). Pure observer.
    async fn capacity_view(&self) -> Value;
    /// `POST /admin/cluster-version/finalize` (ADR 0073 Phase 2, P2-C) —
    /// raise the cluster version by one. Local-control-leader-only, not
    /// relayed (the ADR 0037 `admin_remove_member` pattern).
    async fn action_finalize_cluster_version(&self, body: &[u8]) -> (u16, Value);
    /// `GET /admin/global-tables` (ADR 0075 section 8, G-01 G-c) — every MRSC
    /// global table's Regions, witness, preferred-leader Region, derived
    /// replica status and per-tablet placement by Region, with the node-local
    /// leader view and the operator warnings. Pure observer; empty `tables`
    /// on a cluster with no global table.
    async fn global_tables_view(&self) -> Value;
    /// `POST /admin/table/preferred-leader {table, region}` (ADR 0075 3.3,
    /// plan D3) — re-point a global table's preferred-leader Region
    /// (`MetaCommand::SetGlobalPreferredLeader`). Relayed like a schema
    /// proposal, so it works from any node.
    async fn action_set_preferred_leader(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/data/dynamo` — the admin dashboard's `execute_routed`
    /// proxy (ADR 0021); reaches `dynamo.rs`, unmoved, unmodified.
    async fn action_data_dynamo(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/data/drop-table`.
    async fn action_drop_table(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/data/seed`.
    async fn action_data_seed(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/throttle/defaults` (ADR 0065 W-08 step 3) — sets this
    /// node's cluster-wide default throttle limits
    /// (`ClientCtx::set_throttle_defaults`), the smallest test-reachable
    /// hook until roadmap W-08 step 4 threads a real `ClusterSettings`/CLI/
    /// `CreateTable` config surface through instead. See that method's own
    /// doc for the full "step 4 should replace this" note.
    async fn action_set_throttle_defaults(&self, body: &[u8]) -> (u16, Value);
    /// `GET /admin/credentials` (ADR 0066 §6) — the replicated credential
    /// catalog, redacted: never a secret, current or previous.
    async fn credentials_view(&self) -> Value;
    /// `POST /admin/credentials` (ADR 0066 §1/§2) — create or redefine a
    /// credential.
    async fn action_put_credential(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/credentials/rotate` (ADR 0066 §2/§3) — rotate a
    /// credential's secret with a dual-secret grace window.
    async fn action_rotate_credential(&self, body: &[u8]) -> (u16, Value);
    /// `POST /admin/credentials/revoke` (ADR 0066 §2) — revoke a credential
    /// outright.
    async fn action_revoke_credential(&self, body: &[u8]) -> (u16, Value);
    /// `GET /admin/backup-store` (ADR 0059 §1/§3, roadmap U-07) — this
    /// node's own configured backup store (redacted), a bounded live scan
    /// of its local object count/bytes, the backup janitor's own live
    /// [`crate::backup_janitor::JanitorProgress`], and whether this node is
    /// currently the control-plane leader (the janitor only ever runs
    /// there). The template the next three U-07 observability routes
    /// (`/admin/ttl`, `/admin/gc`, `/admin/segment-store`) copy.
    async fn backup_store_view(&self) -> Value;
    /// `GET /admin/ttl` (ADR 0051, roadmap U-07) — this node's own live
    /// [`crate::ttl_reaper::TtlReaperProgress`] (unlike the backup janitor,
    /// the TTL reaper runs on *every* node, self-gated per tablet, so
    /// every node answers about its own reaper, never a control-leader-
    /// only view), every TTL-enabled table in the replicated catalog
    /// (`{name, attribute, enabled}`), and how many tablets this node
    /// currently leads of a TTL-enabled table.
    async fn ttl_view(&self) -> Value;
    /// `GET /admin/gc` (ADR 0042 §10/ADR 0043 §A9, roadmap U-07) — the
    /// third of U-07's four observability routes: the DynamoDB Streams
    /// **segment janitor**'s own live phase/counters (a control-plane-
    /// leader-only loop, exactly like the backup janitor above — a
    /// follower's own view simply stays `idle` forever) plus whether this
    /// node currently believes it is the control-plane leader. Unlike
    /// `backup_store_view`/`ttl_view`, the janitor's own progress type
    /// (`animusd::segment_janitor::SegmentJanitorProgress`) lives entirely
    /// in `animusd` — `segment_janitor.rs` never moved to this crate
    /// (see this crate's own `CLAUDE.md`, rung C2's "segment_janitor did
    /// NOT move" entry: its replica-repair phase is real placement/
    /// membership orchestration, not a value one narrow capability method
    /// can capture), so there is no new type to name here at all, only
    /// this one more `Value`-returning route method.
    async fn gc_view(&self) -> Value;
    /// `GET /admin/segment-store` (ADR 0043 §A7b, roadmap U-07) — the
    /// fourth and last of U-07's observability routes: this node's own
    /// configured DynamoDB Streams segment store (redacted, same
    /// convention as `backup_store_view`'s `store` field), the
    /// shard→replica placement it currently sees for the `cluster` store
    /// kind (`null` for the single-shared-directory `fs` opt-in, which has
    /// no per-node replica concept), and a bounded live scan of this
    /// node's own local object count/bytes. Unlike `backup_store_view`'s
    /// `objects`/`ttl_view`'s `reaper`, this route publishes no janitor/
    /// reaper progress of its own — the segment janitor's progress is
    /// already `gc_view`'s job, and the placement this route reports is a
    /// durable catalog fact (`Metadata::stream_shards`), not a live loop's
    /// phase.
    async fn segment_store_view(&self) -> Value;
    /// `GET /admin/debug/inboxes` (ADR 0026 inbox-growth investigation,
    /// measure-first PR) — this node's own `ProdEnv` demultiplexed-inbox
    /// snapshot: total queued frames/bytes plus the largest streams by
    /// queued bytes, each with its frame/byte count, whether a receiver is
    /// parked or has ever polled it, and time since its last pop (or
    /// "never popped"). **Default body**, unlike every route above:
    /// this is inherently `ProdEnv`-only observability (`animus_env::
    /// ProdEnv::inbox_stats`) with no `SimEnv`/generic-host analogue at
    /// all, so a host with no such env (`GenericAdminHost` under
    /// `SimCluster`, this crate's own `FakeHost` test double) answers the
    /// honest `{"available": false}` this default returns, rather than
    /// needing a bespoke impl of its own — only the concrete, `ProdEnv`-
    /// backed `impl AdminHost for ClientCtx` (`animusd::admin`) overrides
    /// it with real data.
    async fn debug_inboxes_view(&self) -> Value {
        serde_json::json!({"available": false})
    }
}
