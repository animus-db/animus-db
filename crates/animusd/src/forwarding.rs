//! ClientCtx's forwarding/routing cluster (ADR 0061 rung C5 step 2):
//! leader/tablet routing (`cp_route`, `resolve_cp_route`, `tablet_for`,
//! `cp_leader_hint`), one-hop forwarding (`cp_forward`,
//! `forward_to_tablet_leader`, `relay`), route/intra-addr accessors, and
//! the top-level forwarded-request dispatch (`cp_serve_forwarded`).
//! Moved verbatim out of `lib.rs`'s `impl<E: Env> ClientCtx<E>` block --
//! no logic changes.

use crate::CpGroup;
use std::collections::{BTreeMap, BTreeSet};

use animus_cp_data::hlc;
use animus_cp_data::{TxnDecisionStatus, TxnOutcome};
use animus_env::{Env, Metric, Nanos, NodeId};
use animus_node::host::RelayClient;
use animus_tablet::{KeyRange, TabletId};

use crate::{
    CLIENT_TIMEOUT, CP_ROUTE_FANOUT_PROBE_TIMEOUT, CP_ROUTE_FANOUT_RETRY_INTERVAL,
    CP_ROUTE_LOCAL_SUB_BUDGET, ClientCtx, ClientRequest, ClientResponse, CpRoute,
    FORWARD_ELECTION_BACKOFF, FORWARD_HOP_TIMEOUT, FORWARDED_SPLIT_WAIT,
    HINTED_FORWARD_HOP_TIMEOUT, RELAY_HOP_TIMEOUT, RELAY_TRANSPORT_FAILURE, SCHEMA_POLL_INTERVAL,
    STALE_READ_REFUSAL, STREAM_GROW_NO_SPLIT_POINT, SnapshotRead, TxnAbortReason, decide, dynamo,
    index_drain, median_split_key, topology,
};

/// The plain-text prefix on the error [`ClientCtx::forward_to_tablet_leader`]
/// returns when its own whole-attempt `deadline` is exhausted while still
/// chasing a **transient** condition (a timed-out hop, a confirmed-dead
/// transport, or a not-yet-elected leader) — as opposed to a genuine
/// application-level failure from a live, leading peer, which is returned
/// verbatim (see that method's own doc).
///
/// **Issue #961**: once `cp_route`/`cp_forward`/`forward_to_tablet_leader`
/// began sharing ONE caller-minted deadline instead of each re-minting its
/// own, the chase runs out of budget more often than before — and used to
/// return the LAST HOP's raw response in that case: a relay timeout /
/// transport failure / not-leader-refusal string with no `"; retry"`
/// suffix, so `decide::read_should_retry` (the house convention: an error is
/// transient iff it ends in `"; retry"`) classified it as terminal, and
/// every caller (`cp_kind_write_raw_bounded`, a test's own retry helper,
/// eventually the DynamoDB wire's typed error mapping) treated a
/// merely-exhausted transient chase as a permanent failure. This prefix —
/// via [`format_forward_budget_exhausted`] — always ends in `"; retry"`, so
/// the house convention classifies it correctly: the caller's own retry
/// loop (or, eventually, the DynamoDB client) sees a transient condition,
/// never the last hop's raw transport error.
const FORWARD_BUDGET_EXHAUSTED: &str =
    "forward to tablet leader: budget exhausted chasing the leader";

/// Whether `error` is [`format_forward_budget_exhausted`]'s transient
/// exhaustion shape (a chase that ran out of its budget, not a refusal).
pub(crate) fn is_forward_budget_exhausted(error: &str) -> bool {
    error.starts_with(FORWARD_BUDGET_EXHAUSTED)
}

/// Format [`FORWARD_BUDGET_EXHAUSTED`]'s full message, citing the last
/// hop's own (transient) failure for diagnosis. Pure and clock-free — safe
/// to call from this module, which carries a hard
/// `#[deny(clippy::disallowed_methods)]` (ADR 0061 Phase C's closing rung).
fn format_forward_budget_exhausted(last_hop_error: &str) -> String {
    format!("{FORWARD_BUDGET_EXHAUSTED} (last hop: {last_hop_error}); retry")
}

/// What the serve step of an eventual read (ADR 0055) produced; see
/// [`ClientCtx::serve_stale_read`].
enum StaleServe {
    /// Answered: the reply and the byte count to post-charge.
    Served {
        response: Box<ClientResponse>,
        bytes: usize,
    },
    /// This replica could not answer cheaply; the caller falls back.
    NotServed,
    /// The engine failed mid-read (a scan error). A refusal, never an empty
    /// page (issue #1419).
    Failed(String),
}

impl StaleServe {
    fn pairs(p: Vec<(Vec<u8>, Vec<u8>)>) -> Self {
        let bytes = p.iter().map(|(k, v)| k.len() + v.len()).sum();
        Self::Served {
            response: Box::new(ClientResponse::Pairs(p)),
            bytes,
        }
    }
}

impl<E: Env, R: RelayClient> ClientCtx<E, R> {
    /// The shared skeleton of the three forwarded **eventual-read** arms
    /// (`Get`, `Scan`, `KindScan` with `stale: true`; issue #1424): resolve
    /// the tablet, find a serveable local replica whose scope passes
    /// `scope_ok`, pre-charge (ADR 0065 §2/§3: the check happens on the
    /// serving replica, and a throttle refusal is deliberately distinct from
    /// `STALE_READ_REFUSAL`), `serve`, then post-charge the real bytes.
    ///
    /// Charge contract, pinned by `sim_cluster_eventual_charge`: served =
    /// pre-charge corrected to the real byte count; not served or failed =
    /// the pre-charge is **refunded** (nothing was served). Serve-or-refuse
    /// only, never re-forwards. The leader (strong) arms are deliberately
    /// not folded in: they refuse differently (`leader_for`).
    async fn serve_stale_read<S, Fut>(
        &self,
        table: &str,
        tablet: Option<TabletId>,
        scope_ok: impl FnOnce(&CpGroup<E>) -> bool,
        serve: S,
    ) -> ClientResponse
    where
        S: FnOnce(CpGroup<E>) -> Fut,
        Fut: std::future::Future<Output = StaleServe>,
    {
        let Some(tablet) = tablet else {
            return ClientResponse::Error(STALE_READ_REFUSAL.into());
        };
        let Some(group) = self.cp_stale_local(tablet).filter(|g| scope_ok(g)) else {
            return ClientResponse::Error(STALE_READ_REFUSAL.into());
        };
        let precharge = match self.throttle_precharge_read(table, tablet, false) {
            Ok(p) => p,
            Err(e) => return ClientResponse::Error(e),
        };
        match serve(group).await {
            StaleServe::Served { response, bytes } => {
                self.throttle_postcharge_read(precharge, bytes, false);
                *response
            }
            StaleServe::NotServed => {
                self.throttle_refund_read(precharge);
                ClientResponse::Error(STALE_READ_REFUSAL.into())
            }
            StaleServe::Failed(e) => {
                self.throttle_refund_read(precharge);
                ClientResponse::Error(e)
            }
        }
    }
}

impl<E: Env, R: RelayClient> ClientCtx<E, R> {
    /// The client-API address `id` currently routes to, if known (ADR 0032
    /// PR1) — a single lookup into the live [`client_route`](Self::client_route)
    /// map, kept fresh by [`route_sync_loop`]. Never holds the lock across an
    /// `.await`.
    fn route_addr(&self, id: NodeId) -> Option<String> {
        self.client_route
            .lock()
            .expect("client route poisoned")
            .get(&id)
            .cloned()
    }

    /// A clone of the whole live `client_route` map (ADR 0032 PR1), for a
    /// caller that needs to search/iterate it — cloning out under the lock
    /// keeps every subsequent lookup lock-free (and safe to hold across an
    /// `.await`).
    pub(crate) fn route_snapshot(&self) -> BTreeMap<NodeId, String> {
        self.client_route
            .lock()
            .expect("client route poisoned")
            .clone()
    }

    /// This node's own best-known control-plane leader, as `(id, client-API
    /// address)` — the `leader_hint` every `Status` reply now carries (ADR
    /// 0035 §1), so a `Remote` data node's mirror-sync/live-fetch loop can
    /// hop toward the real leader without a separate `route_addr` lookup on
    /// the *answering* side. `None` if this node doesn't currently know a
    /// leader (mid-election, or — for this node itself, if it's a growth/data
    /// node — no leader signal at all).
    pub(crate) fn control_leader_hint(&self) -> Option<(NodeId, String)> {
        let id = self.control.leader()?;
        let addr = self.route_addr(id.clone())?;
        Some((id, addr))
    }

    /// The intra-cluster RPC address `id` currently routes to (ADR 0047) — the
    /// [`route_addr`](Self::route_addr) sibling for machine-to-machine hops:
    /// `cp_leader_hint`/`other_tablet_replica_addr`/`propose_schema`'s relay
    /// all resolve a forwarding target through this, never through
    /// `route_addr`, since the receiving end (`cp_serve_forwarded`, the
    /// relayed `ProposeSchema`) is only ever reachable on the intra listener.
    /// Kept fresh by [`intra_route_sync_loop`].
    pub(crate) fn intra_addr(&self, id: NodeId) -> Option<String> {
        self.intra_route
            .lock()
            .expect("intra route poisoned")
            .get(&id)
            .cloned()
    }

    /// The [`route_snapshot`](Self::route_snapshot) sibling for the intra
    /// routing table (ADR 0047).
    pub(crate) fn intra_route_snapshot(&self) -> BTreeMap<NodeId, String> {
        self.intra_route
            .lock()
            .expect("intra route poisoned")
            .clone()
    }

    /// This node's own best-known control-plane leader, as `(id, intra
    /// address)` (ADR 0047) — the [`control_leader_hint`](Self::control_leader_hint)
    /// sibling that feeds `intra_leader_hint` on `ClientResponse::Status`/
    /// `MetadataDelta`, and `remote_metadata_watch_loop`'s own dial
    /// candidates via `RemoteControlClient::intra_leader_addr_hint`. Machine-
    /// relay-only — never surfaced to a human (see the root `CLAUDE.md`'s
    /// hint-field-conflation lesson: anything a human reads keeps using
    /// `control_leader_hint`/`leader_hint`).
    pub(crate) fn intra_control_leader_hint(&self) -> Option<(NodeId, String)> {
        let id = self.control.leader()?;
        let addr = self.intra_addr(id.clone())?;
        Some((id, addr))
    }

    /// The id of the tablet whose key range covers `key`, from this node's cached
    /// `Metadata` tablet map (the control plane's placement authority). `None` if no
    /// tablet covers it yet (the cluster is still bootstrapping its first tablet).
    ///
    /// **Table-scoped routing (ADR 0023).** Every table owns its own tablet(s):
    /// a key of table `T` is encoded `escape(T) || …` and routes to the
    /// **table-scoped tablet** (`table: Some(T)`) whose range contains it. There is
    /// no whole-keyspace fallback for table data — a table that has not yet had its
    /// tablet provisioned returns `None` (the caller waits), so a write is never
    /// silently absorbed by a catch-all tablet. A legacy `table: None` tablet may
    /// still exist in a snapshot written before scoping; it is the last-resort owner
    /// only for a **raw, non-table-prefixed** key (e.g. the plain test client),
    /// never for a table whose own tablet exists. Iteration is over a `BTreeMap`, so
    /// the choice is deterministic on every node.
    pub(crate) fn tablet_for(&self, table: &str, key: &[u8]) -> Option<TabletId> {
        // Table-scoped routing (ADR 0023): the table is the routing dimension and the
        // key is `token(pk) || escape(pk) || rk` (no table prefix). We look only at
        // `table`'s tablets and match the key's leading token against their token
        // sub-ranges. Two tables' tablets may share a token range, so we never scan
        // the global tablet map. No catch-all: a key of an unprovisioned table yields
        // `None` and the caller waits. The range-match lookup itself is pure — see
        // `topology::tablet_for_key`.
        topology::tablet_for_key(self.effective_metadata().tablets_for_table(table), key)
    }

    /// Resolve how to reach the CP group leader for an op on `key` (shared by every
    /// CP op — read/write/delete/scan — so the leader-resolution + forwarding policy
    /// lives in one place). The key first resolves to its **owning tablet** (Phase 2
    /// multi-tablet CP), then to that tablet's group:
    ///
    /// - this node hosts the tablet's current leader → serve **locally**;
    /// - this node hosts a replica that points at a **remote** leader → **forward**
    ///   there (ADR 0017 #3b);
    /// - this node hosts a replica but the group is still electing → **wait** for it
    ///   to settle (don't forward — the only "route" might be this very node, and
    ///   forwarding a CP op to a non-leader just errors; the edges must not flap
    ///   during election);
    /// - this node hosts **no** replica of the tablet → it can never serve locally,
    ///   so forward to any known route (the receiver serves iff it is the leader,
    ///   else the client retries with fresh routing);
    /// - the tablet itself is not in the map yet (bootstrap) → **wait** for it.
    ///
    /// **Cross-replica fan-out on a stale local view (issue #950).** The
    /// "this node hosts a replica but its own leader hint is unknown" case
    /// above (`topology::decide_cp_route`'s `RouteDecision::Wait`) used to
    /// mean this whole method polled **only** this node's own local state —
    /// `self.edge.cp_leader`/a local replica's own `leader()` hint — every
    /// [`SCHEMA_POLL_INTERVAL`] for up to the full deadline, with no
    /// fallback, even when the tablet's OTHER known replicas had all known a
    /// stable leader the entire time. That reasoning ("the only real route
    /// might be this very node, mid-election") is sound for a genuinely
    /// short election, but a node's own Raft replica can also simply lag
    /// its group under severe scheduling pressure (bulk client-request
    /// handling starving this node's own heartbeat/apply processing) — a
    /// state indistinguishable from a real election using only local
    /// evidence. Issue #950's own reproduction showed exactly this: an
    /// independent `/admin/raftkv` poll of the SAME group saw a
    /// continuously known, stable leader the whole time, while a routed
    /// write on this node burned the entire `CLIENT_TIMEOUT` reporting "no
    /// CP group leader reachable."
    ///
    /// Once this node's own local view has stayed unresolved past
    /// [`CP_ROUTE_LOCAL_SUB_BUDGET`] — comfortably above the CP-data plane's
    /// own election-timeout range, so a real election is never mistaken for
    /// staleness — this method asks every OTHER known replica of the tablet,
    /// **concurrently** (there is no vouching signal to prefer one probed
    /// replica over another, so racing them costs nothing extra over trying
    /// them one at a time — see `docs/lessons/code-patterns/2026-09-15-a-
    /// per-hop-timeout-cap-does-not-bound-a-serial-fallbacks-total-cost.md`),
    /// what THEIR own local replica believes
    /// ([`ClientRequest::CpLeaderHintProbe`]) instead of continuing to poll
    /// only its own. The first usable answer resolves this call to a real,
    /// **hinted** forward (`CpRoute::Forward(addr, true)` — vouched for by a
    /// live replica, exactly [`resolve_cp_route`](Self::resolve_cp_route)'s
    /// own `Hinted` classification), handing off to the already-hardened
    /// [`forward_to_tablet_leader`](Self::forward_to_tablet_leader) chase for
    /// the rest. A fan-out round that finds nothing retries every
    /// [`CP_ROUTE_FANOUT_RETRY_INTERVAL`] (a real election needs more than
    /// one round) — this call still never exceeds `deadline`.
    ///
    /// **`deadline` is caller-minted, never re-derived here (issue #961).**
    /// Every caller already owns a single, whole-attempt budget (typically
    /// `now + CLIENT_TIMEOUT`, sometimes `now + SCHEMA_COMMIT_TIMEOUT` for a
    /// schema-adjacent forward) and mints it once at the top of its own
    /// retry loop; this method (and [`cp_forward`](Self::cp_forward)/
    /// [`forward_to_tablet_leader`](Self::forward_to_tablet_leader) below)
    /// spend from that SAME deadline rather than each minting an
    /// independent `now + CLIENT_TIMEOUT` of their own. Before this fix,
    /// `cp_route` and the forward chase that usually follows it each
    /// re-minted their own full budget, so one logical attempt (route, then
    /// forward) could cost up to ~2x the nominal timeout before the
    /// caller's own outer loop ever got to check its deadline.
    pub(crate) async fn cp_route(&self, table: &str, key: &[u8], deadline: Nanos) -> CpRoute<E> {
        let mut next_fanout_at = self.env.now().saturating_add(CP_ROUTE_LOCAL_SUB_BUDGET);
        let mut fanned_out = false;
        loop {
            let tablet = self.tablet_for(table, key);
            if let Some(tablet) = tablet
                && let Some(route) = self.resolve_cp_route(tablet)
            {
                self.overload.leaderless.resolved(tablet);
                return route;
            }
            // ADR 0080 2b: a tablet that has been leaderless for
            // `leaderless_wait` is refused at once (no polling, no slot held);
            // before that the request parks only until that same instant, not
            // the caller's whole budget.
            let mut deadline = deadline;
            if let Some(tablet) = tablet {
                match self.overload.leaderless.unresolved(tablet, self.env.now()) {
                    crate::overload::LeaderlessVerdict::Refuse { .. } => {
                        self.overload.metrics.incr(Metric::OverloadShedNoLeader);
                        return CpRoute::None;
                    }
                    crate::overload::LeaderlessVerdict::Wait { until } => {
                        deadline = deadline.min(until);
                    }
                }
            }
            if let Some(tablet) = tablet
                && self.env.now() >= next_fanout_at
            {
                fanned_out = true;
                if let Some((_, addr)) = self.probe_replica_leader_hints(tablet).await {
                    if let Some(data) = self.data.as_ref() {
                        data.raftkv_metrics
                            .incr(Metric::CpRouteFanoutRecoveredLeader);
                    }
                    tracing::warn!(
                        tablet = tablet.0,
                        %addr,
                        "cp_route: local view stale past sub-budget, recovered leader via \
                         cross-replica fan-out"
                    );
                    return CpRoute::Forward(addr, true);
                }
                next_fanout_at = self
                    .env
                    .now()
                    .saturating_add(CP_ROUTE_FANOUT_RETRY_INTERVAL);
            }
            if self.env.now() >= deadline {
                if fanned_out {
                    if let Some(data) = self.data.as_ref() {
                        data.raftkv_metrics.incr(Metric::CpRouteFanoutExhausted);
                    }
                    tracing::warn!(
                        table,
                        "cp_route: gave up after CLIENT_TIMEOUT; cross-replica fan-out also \
                         found no leader"
                    );
                }
                return CpRoute::None;
            }
            self.env.sleep(SCHEMA_POLL_INTERVAL).await;
        }
    }

    /// Ask every other known replica of `tablet` (per replicated
    /// `Metadata`, excluding this node) what THEIR own local replica
    /// currently believes the leader is — concurrently, each capped at
    /// [`CP_ROUTE_FANOUT_PROBE_TIMEOUT`] — and return the first usable
    /// answer. `None` if the tablet has no other known replica address, or
    /// none of them currently know a leader either (a genuine
    /// group-wide-unknown-leader window, e.g. a real election). See
    /// [`cp_route`](Self::cp_route)'s own doc for why this exists and when
    /// it's called (issue #950).
    async fn probe_replica_leader_hints(&self, tablet: TabletId) -> Option<(NodeId, String)> {
        let meta = self.effective_metadata();
        let replicas = meta.tablets.get(&tablet)?.replicas.clone();
        let route = self.intra_route_snapshot();
        let self_id = self.data.as_ref().map(|d| d.base_id.clone());
        let targets: Vec<String> = replicas
            .into_iter()
            .filter(|id| Some(id) != self_id.as_ref())
            .filter_map(|id| route.get(&id).cloned())
            .collect();
        if targets.is_empty() {
            return None;
        }
        let probes = targets
            .into_iter()
            .map(|addr| self.probe_one_leader_hint(tablet, addr));
        futures::future::join_all(probes)
            .await
            .into_iter()
            .flatten()
            .next()
    }

    /// One [`ClientRequest::CpLeaderHintProbe`] round trip to `addr` (always
    /// wrapped in [`Forwarded`](ClientRequest::Forwarded), like every other
    /// tablet-addressed internal RPC) — `None` on any transport failure,
    /// timeout, or a replica that itself has no hint right now. Never
    /// retried on its own; [`probe_replica_leader_hints`](Self::probe_replica_leader_hints)
    /// races one of these per candidate replica.
    async fn probe_one_leader_hint(
        &self,
        tablet: TabletId,
        addr: String,
    ) -> Option<(NodeId, String)> {
        let resp = self
            .relay
            .relay(
                addr,
                &ClientRequest::Forwarded {
                    request: Box::new(ClientRequest::CpLeaderHintProbe { tablet: tablet.0 }),
                    traceparent: crate::otel::current_traceparent(),
                },
                CP_ROUTE_FANOUT_PROBE_TIMEOUT,
            )
            .await;
        match resp {
            ClientResponse::CpLeaderHint { hint } => hint,
            _ => None,
        }
    }

    /// One attempt at resolving a *known* tablet's group leader to a [`CpRoute`], or
    /// `None` if it isn't settled yet (caller should wait + retry). The leader-
    /// resolution policy behind [`cp_route`](Self::cp_route) (key→tablet→leader).
    ///
    /// The branching itself — serve locally / forward-to-hint / forward-anywhere
    /// / wait — is the pure [`topology::decide_cp_route`]; this method's job is
    /// only to gather its inputs (cheaply, and lazily where a fact needs a
    /// `Metadata` deep clone) and execute the resulting decision.
    pub(crate) fn resolve_cp_route(&self, tablet: TabletId) -> Option<CpRoute<E>> {
        // ADR 0044 phase-1 PR4 (the wake-on-demand edge): wake any locally
        // registered replica of this tablet before deciding anything, so a
        // first touch on a possibly-quiesced cold group doesn't wait out its
        // own idle-detection latency on top of ordinary election-wait.
        // `RaftKvNode::wake()` is cheap and safe on every other state (not
        // quiesced, or this node isn't the leader) — an idempotent notify
        // that costs one inert extra loop iteration at worst.
        if let Some(group) = self.edge.local_cp(tablet) {
            group.wake();
        }
        let leader = self.edge.cp_leader(tablet);
        if let Some(leader) = leader {
            return Some(CpRoute::Local(leader));
        }
        // Forward only to a concrete leader *hint* a local replica gives us
        // -- a real, live-vouched-for hint (issue #585's `hinted: true`).
        let forward_hint = self.cp_forward_target(tablet);
        if let Some(addr) = forward_hint {
            return Some(CpRoute::Forward(addr, true));
        }
        // No local leader and no leader hint. Whether this node hosts *any* local
        // handle for the group is cheap (no `Metadata` clone); only fetch the
        // metadata-derived facts (`is_replica`, a fallback forward address) in the
        // one case that needs them, matching `decide_cp_route`'s own short-circuit
        // order (avoids the "re-clone `Metadata` per request" cost the wire edges
        // already learned to snapshot around).
        //
        // A registered local handle only counts as "this node hosts a replica"
        // for routing if this node's *own durable Raft config* still lists it as
        // a voter (a local, non-`Metadata` check — `CpGroup::config()`). ADR 0029
        // introduced a window where that is not true: a node moved off a tablet
        // (a healthy rebalance/repair swap) keeps its handle registered until the
        // release-GC's grace period confirms the move and erases it. Before that
        // gate closes, `local_cp` still returns `Some`, and this used to make
        // every branch below short-circuit to `Wait` forever — routing waited on
        // a group this node had already left, instead of forwarding to the
        // node(s) that actually replicate it now. A departing/stale handle must
        // fall through to the metadata-derived path below exactly as if there
        // were no local handle at all.
        //
        // A control-only node (ADR 0035 PR3, `self.data` is `None`) never hosts
        // a local handle at all (`local_group` is always `None` for it), so
        // `has_local_replica`/`is_replica` are correctly `false` without ever
        // needing a real `base_id` — this is the "zero new rejection code"
        // degrade path: a control node is just the limit case of "hosts
        // nothing," handled by the same logic every other non-replica node
        // already goes through.
        let local_group = self.edge.local_cp(tablet);
        let has_local_replica = match (&self.data, local_group) {
            (Some(data), Some(g)) => g.config().contains(&data.base_id),
            _ => false,
        };
        let (is_replica, fallback_forward) = if has_local_replica {
            (false, None)
        } else {
            let meta = self.effective_metadata();
            let replicas = meta.tablets.get(&tablet).map(|t| &t.replicas);
            let is_replica = self
                .data
                .as_ref()
                .is_some_and(|data| replicas.is_some_and(|r| r.contains(&data.base_id)));
            // Intra-flavored (ADR 0047): this is a forwarding target — the
            // receiving node's `cp_serve_forwarded` is only reachable on the
            // intra listener.
            let route = self.intra_route_snapshot();
            let fallback = replicas
                .into_iter()
                .flatten()
                .find_map(|id| route.get(id).cloned())
                .or_else(|| route.values().next().cloned());
            (is_replica, fallback)
        };
        // `has_local_leader: false` and `forward_hint: None` here are exactly the
        // facts already established by the two early returns above — `Local` is
        // therefore unreachable from this call by construction.
        if let topology::RouteDecision::Forward(addr) =
            topology::decide_cp_route(false, None, has_local_replica, is_replica, fallback_forward)
        {
            // `decide_cp_route`'s `forward_hint` argument is `None` above, so
            // reaching `Forward` here can only be through its `fallback_forward`
            // branch -- a deterministic pick among the tablet's replicas with no
            // liveness signal behind it (issue #585's `hinted: false`).
            return Some(CpRoute::Forward(addr, false));
        }
        None
    }

    /// This node's local replica's own leader **hint** for `tablet` — `(id,
    /// client-API address)` — as it currently sees it (`leader()` hint →
    /// `client_route`). `None` if this node hosts no replica of `tablet`, the
    /// replica has no leader hint yet (mid-election), or the hinted id has no
    /// known route. The one shared lookup behind both
    /// [`cp_forward_target`](Self::cp_forward_target) (this node deciding
    /// where to route/forward *before* proposing) and a "not the leader
    /// here" refusal's embedded hint
    /// ([`topology::format_not_leader_refusal`]) — a node refusing a
    /// forwarded op always hosts *some* local replica of the tablet (that's
    /// why it was targeted), so its own knowledge of the group's leader is
    /// exactly the hint a forwarder chasing a wrong first guess needs.
    fn cp_leader_hint(&self, tablet: TabletId) -> Option<(NodeId, String)> {
        // Since ADR 0026 Stage B a tablet's CP group member id **is** simply the
        // base `raftkv` id, so the local replica's leader hint is already an
        // `intra_route` key — no more base<->member translation needed.
        // Intra-flavored (ADR 0047): the receiving end of a forward
        // (`cp_serve_forwarded`) is only ever reachable on the intra port.
        let leader = self.edge.local_cp(tablet).and_then(|n| n.leader())?;
        let addr = self.intra_addr(leader.clone())?;
        Some((leader, addr))
    }

    /// The intra-cluster address to forward a `tablet` op to — see
    /// [`cp_leader_hint`](Self::cp_leader_hint) (the caller waits rather than
    /// guessing when there is no hint yet, so it never forwards a CP op to a
    /// non-leader, including itself).
    fn cp_forward_target(&self, tablet: TabletId) -> Option<String> {
        self.cp_leader_hint(tablet).map(|(_, addr)| addr)
    }

    /// A "not the leader here" refusal for a forwarded CP op that resolved to
    /// `tablet` (or `None`, if this node couldn't even resolve which tablet
    /// the op belongs to) — enriched with this node's own
    /// [`cp_leader_hint`](Self::cp_leader_hint) for `tablet`, if it has one.
    fn not_leader_refusal(&self, tablet: Option<TabletId>) -> ClientResponse {
        let hint = tablet.and_then(|t| self.cp_leader_hint(t));
        ClientResponse::Error(topology::format_not_leader_refusal(hint))
    }

    /// ADR 0080 2b: the `NoLeader:` refusal for `(table, key)`'s tablet, naming
    /// how long it has been leaderless. Mapped to 503 `ServiceUnavailable` at
    /// the terminal return; `"; retry"`-suffixed like every transient refusal.
    pub(crate) fn no_leader_message(&self, table: &str, key: &[u8]) -> String {
        let tablet = self.tablet_for(table, key);
        let waited = tablet.map_or(0, |t| {
            self.overload.leaderless.waited(t, self.env.now()).as_secs()
        });
        decide::no_leader_refusal(tablet.map_or(0, |t| t.0), waited)
    }

    /// ADR 0080 2c: take a per-tablet in-flight slot for a request on
    /// `(table, key)`'s tablet from this node's edge, held by the returned
    /// guard until the request finishes. `Err` is the `Busy:` refusal.
    pub(crate) fn group_permit(
        &self,
        table: &str,
        key: &[u8],
    ) -> Result<Option<crate::overload::GroupPermit>, String> {
        let Some(tablet) = self.tablet_for(table, key) else {
            return Ok(None);
        };
        self.overload
            .group_inflight
            .try_acquire(tablet)
            .map_err(|()| {
                self.overload
                    .metrics
                    .incr(Metric::OverloadShedGroupInflight);
                decide::group_inflight_refusal(tablet.0)
            })
    }

    /// Another known client-API address for `tablet`, distinct from every
    /// address already in `tried` — the fallback
    /// [`cp_forward`](Self::cp_forward)'s hinted retry chases once the
    /// refusal's own leader hint is exhausted (already tried, or absent
    /// because the refusing node's own replica was mid-election). Gathers
    /// the tablet's replicas in `Metadata` order (deterministic) and its
    /// known routes, then hands off to the pure walk,
    /// [`decide::other_tablet_replica_addr`] (ADR 0061 A6) — `None` once
    /// every known replica address has been tried (or the tablet/its route
    /// isn't known at all).
    fn other_tablet_replica_addr(
        &self,
        tablet: TabletId,
        tried: &BTreeSet<String>,
    ) -> Option<String> {
        let meta = self.effective_metadata();
        let replicas = meta.tablets.get(&tablet)?.replicas.clone();
        // Intra-flavored (ADR 0047): this is a forwarding fallback, same as
        // `cp_leader_hint` above.
        let route = self.intra_route_snapshot();
        decide::other_tablet_replica_addr(&replicas, &route, tried)
    }

    /// Forward a CP op for `(table, key)` to `addr` (wrapped so the receiver
    /// serves-or-errors, never re-forwards) and relay its reply. Carries the
    /// current span's trace context (ADR 0027) so the receiving node's
    /// handling of the forwarded op joins the same distributed trace.
    ///
    /// **Hinted retry — closes the "zero-replica blind-forward" hazard (root
    /// `CLAUDE.md`).** A node with no local replica of the op's tablet can
    /// only *guess* a first forward target among the tablet's replicas
    /// (`resolve_cp_route`'s no-local-replica fallback); previously a wrong
    /// guess errored forever, because the receiver never re-forwards
    /// (routing stays bounded to one hop by design) and this method had no
    /// better address to retry with. Now a "not the leader here" refusal
    /// carries the refusing (replica-hosting) node's own leader hint
    /// (`topology::format_not_leader_refusal`), and this is the single choke
    /// point every CP forward call goes through (all six call sites), so the
    /// retry lives here once: on a parseable not-leader refusal, retry at the
    /// hint's address if untried, else at another of the tablet's known
    /// replica addresses ([`other_tablet_replica_addr`](Self::other_tablet_replica_addr)),
    /// skipping every address already tried. Bounded to at most one pass
    /// over {hint} ∪ replicas (each address tried at most once — the
    /// tablet's replica set is small and finite) and to the overall
    /// [`CLIENT_TIMEOUT`] budget for the *whole* sequence, not per attempt,
    /// so a forwarder chasing a bad guess still fails within one hop's usual
    /// time budget rather than several multiples of it. The one-hop
    /// invariant itself is unchanged: only the *forwarder* retries; the
    /// receiver ([`cp_serve_forwarded`](Self::cp_serve_forwarded)) still only
    /// ever serves-or-refuses, never re-forwards.
    ///
    /// **Leaderless pass — wait out the election, don't give up.** When a
    /// whole pass exhausts with every candidate refusing `leader_hint=none`,
    /// the tablet's group has no elected leader *yet* — the split-child /
    /// first-provision formation window, or a leader crash mid-election —
    /// a state that resolves itself within an election timeout or two. The
    /// local-serve path already waits for exactly this
    /// (`RouteDecision::Wait`); the forwarded path now does too: back off
    /// [`FORWARD_ELECTION_BACKOFF`], clear the tried-set, and run another
    /// pass, still hard-bounded by the same overall deadline. Gated on the
    /// tablet being resolvable so an op this node can't even map to a tablet
    /// keeps failing fast instead of consuming the whole budget.
    ///
    /// `hinted` is [`CpRoute::Forward`]'s own second field, threaded
    /// straight through from the caller's route resolution — whether `addr`
    /// was vouched for by a live replica or merely guessed (issue #585, a
    /// third continuation). See
    /// [`forward_to_tablet_leader`](Self::forward_to_tablet_leader)'s own
    /// doc for why this governs the very first hop's timeout.
    ///
    /// `deadline` is the caller's own single, whole-attempt budget —
    /// threaded straight through to [`forward_to_tablet_leader`], never
    /// re-derived here (issue #961; see [`cp_route`](Self::cp_route)'s
    /// matching doc).
    pub(crate) async fn cp_forward(
        &self,
        table: &str,
        key: &[u8],
        addr: String,
        hinted: bool,
        request: ClientRequest,
        deadline: Nanos,
    ) -> ClientResponse {
        let tablet = self.tablet_for(table, key);
        self.forward_to_tablet_leader(tablet, addr, hinted, request, deadline)
            .await
    }

    /// The tablet-id-addressed core of [`cp_forward`](Self::cp_forward) —
    /// the ONE hint-chasing forward implementation, shared with every
    /// internal RPC addressed by **tablet id** rather than by a client key
    /// ([`seed_child_rows`](Self::seed_child_rows), [`force_seal_tablet`](Self::force_seal_tablet),
    /// [`grow_stream_tablet`](Self::grow_stream_tablet),
    /// `clear_backfill_cursor_tablet`, [`read_stream_hot_records`](Self::read_stream_hot_records)).
    ///
    /// Those callers used to relay once and, on a "not the leader here"
    /// refusal, re-run `resolve_cp_route` from scratch — which **never
    /// converges when this node hosts no replica of the target tablet**:
    /// the no-local-replica fallback deterministically returns the same
    /// first replica address every time, that follower refuses with a
    /// leader hint every time, and the hint was thrown away every time.
    /// The split-build driver hit exactly this (ADR 0050 fork F5 places a
    /// child at fresh homes, so on a >RF-node cluster the parent's leader
    /// routinely hosts no replica of one child): seeding that child spun
    /// against the same follower forever and the split never converged,
    /// never froze, never cut over — the parent kept all its keys with two
    /// empty/half-seeded `Building` children parked beside it, indefinitely.
    /// Chasing the refusal's own embedded hint here (identically to a
    /// client-key forward) is what actually reaches the leader.
    ///
    /// **A dead first guess is chased too (issue #316), not just a "wrong
    /// but reachable" one.** The fix above only helps when the guessed
    /// candidate is alive and answers with a proper refusal — it did
    /// nothing when the candidate itself was a node that had since
    /// crashed/been killed: `relay_request_with_timeout` (production's underlying
    /// transport, reached via `self.relay` since this rung) folds every
    /// transport-level failure into one plain-text sentinel
    /// ([`RELAY_TRANSPORT_FAILURE`]), which doesn't parse as a "not the
    /// leader here" refusal, so the pre-fix chase gave up on the very
    /// first unreachable hop. Since the guess is deterministic (both the
    /// no-local-replica fallback above and a refusal's own embedded hint
    /// are plain reads, not liveness-checked), every later call — the
    /// split-build driver's next tick included — reproduced the identical
    /// dead end forever: exactly `split_survives_losing_one_childs_
    /// leader_mid_build`'s reported hang (`tests/split_build.rs`), which
    /// kills a `Building` child's own leader mid-build. The fix: a
    /// transport failure now gets the identical "no hint" treatment a
    /// live-but-mid-election refusal already gets — try another known
    /// replica — rather than a terminal `return resp`.
    ///
    /// **A reachable-but-slow candidate is bounded too (issue #585), not
    /// just an outright-dead one.** The fix above only helps once a
    /// transport failure has actually happened; each hop's own transport
    /// timeout used to be `remaining` — the *entire* time left before
    /// `deadline` — handed whole to the relay call (`self.relay.relay`). A
    /// candidate that accepts the TCP connection but is merely slow (a
    /// loaded sandbox, a starved disk) or simply never answers isn't a
    /// transport failure at all until its own timeout fires — so it could
    /// consume the *whole* remaining budget on one hop, leaving the loop
    /// nothing to retry with: it would find `now >= deadline` immediately
    /// after and give up having tried exactly one replica, bimodally,
    /// under load. Each hop's timeout is now capped to
    /// [`FORWARD_HOP_TIMEOUT`] (see that constant's own doc for the sizing
    /// rationale) — `remaining.min(FORWARD_HOP_TIMEOUT)` below — so a slow
    /// candidate can eat at most one hop's worth of budget, never the
    /// whole chase's; the overall [`CLIENT_TIMEOUT`] ceiling on the whole
    /// sequence is unchanged, since the final hop before `deadline` still
    /// gets whatever (smaller) time is actually left.
    ///
    /// **The cap above regressed the case it was supposed to leave intact:
    /// a genuinely slow-but-LIVE leader (issue #585, continued).** Capping
    /// every hop closes the starvation hole, but the first cut also folded
    /// "ran out of time" into the *same* [`RELAY_TRANSPORT_FAILURE`]
    /// sentinel a confirmed-dead candidate returns — and `tried` treats
    /// both identically: permanently excluded from this pass, including
    /// from ever being the target of another replica's own hint. Under a
    /// real membership-change storm (a group carrying five voters, some
    /// being added or removed), the group's actual leader can legitimately
    /// take **several seconds** to commit — well past one
    /// [`FORWARD_HOP_TIMEOUT`], comfortably inside [`CLIENT_TIMEOUT`]. The
    /// first hop to that leader times out, marks it `tried`, and every
    /// other replica's own "not the leader here" refusal then names that
    /// *same* address as its hint — filtered out every time by `!tried.
    /// contains(a)`, so the chase falls through to the tablet's other
    /// (non-leader) replicas over and over, burning a full round's worth of
    /// [`FORWARD_HOP_TIMEOUT`]s before [`ForwardRetryStep::WaitElection`]'s
    /// `tried.clear()` ever lets it circle back — routinely enough to blow
    /// the whole [`CLIENT_TIMEOUT`] budget on a leader that would have
    /// answered in three. Observed live in CI as a transient ~3s
    /// leaderless window during a real 5-voter placing reconfiguration
    /// (`tests/split_placing_two_replica_diff_e2e.rs`) surfacing as a
    /// `RELAY_TRANSPORT_FAILURE` put error, not a timeout — the write
    /// simply ran out of retries, having tried real candidates the whole
    /// time.
    ///
    /// **Fixed by telling "confirmed dead" and "timed out" apart at the
    /// source** ([`RELAY_HOP_TIMEOUT`] vs. [`RELAY_TRANSPORT_FAILURE`],
    /// `relay_request_with_timeout`'s own doc) and tracking the latter in a
    /// second set, `timed_out`, alongside `tried`. A hint naming an address
    /// in `timed_out` is now retried immediately — the exact signal that
    /// timed-out node is the live leader — rather than filtered out just
    /// because it's also in `tried`; once every other known replica is
    /// exhausted with nothing else to try, the chase falls back to
    /// retrying a `timed_out` candidate directly instead of giving up. The
    /// actual candidate-selection logic is the pure, unit-tested
    /// [`decide::resolve_forward_candidate`] (ADR 0061 A6) — see its own
    /// doc for the full priority order and why `timed_out` has to be a
    /// separate set rather than folded into `tried`. This preserves BOTH
    /// properties at once: a reachable-but-silent candidate still can't
    /// consume the whole budget (every other known replica is always tried
    /// first, exactly as the first #585 fix established), and a
    /// genuinely slow-but-live leader is still waited out within
    /// `CLIENT_TIMEOUT` rather than permanently written off after one
    /// capped hop (the pre-#585 property this second fix restores).
    ///
    /// **The second fix let the chase RETURN to a slow-but-live leader —
    /// but every hop it's retried at, hinted or not, was still individually
    /// capped at [`FORWARD_HOP_TIMEOUT`] (issue #585, a third
    /// continuation).** Restoring `timed_out` retry eligibility fixed which
    /// candidate the chase picks; it did nothing about how long any one
    /// attempt is allowed to run, since every `relay_request_with_timeout`
    /// call still used `remaining.min(FORWARD_HOP_TIMEOUT)` regardless of
    /// *why* this hop's target was chosen. That is fatal for exactly the
    /// case the second fix exists for: each attempt is a **fresh** proposal
    /// on the receiving leader, not a resumed wait on the original one, so
    /// if the leader genuinely needs longer than `FORWARD_HOP_TIMEOUT` to
    /// commit (a membership-change storm serializing its proposes ahead of
    /// this one), a capped retry can never outlast the leader's own real
    /// commit latency no matter how many times the chase circles back —
    /// each attempt restarts the clock and dies at the same wall. Confirmed
    /// live: `tests/split_placing_two_replica_diff_e2e.rs`'s paced writer
    /// failed `put failed: Error("no CP group leader reachable")` twice out
    /// of two runs even with the second fix in place, during the 5-voter →
    /// 3-voter trajectory where the leader moves n2 → m0 — the chase was
    /// demonstrably returning to the right candidate (per the second fix)
    /// and still never succeeding, because every return trip was capped
    /// exactly like a first guess.
    ///
    /// **Fixed by capping only a candidate nothing has vouched for.** A
    /// forward candidate is now classified [`Hinted`](decide::ForwardCandidate::Hinted)
    /// (some live replica named this address as the leader — this node's
    /// own local replica's `cp_leader_hint` for the very first hop, or a
    /// refusal's own embedded hint thereafter, including the `timed_out`
    /// last-resort retry, which by construction has nothing else left to
    /// protect a cap from) or [`Guessed`](decide::ForwardCandidate::Guessed)
    /// (a deterministic pick with zero liveness signal — the
    /// no-local-replica fallback, or an untried replica the chase reaches
    /// for on its own). Only a `Guessed` hop is capped at
    /// `FORWARD_HOP_TIMEOUT`; a `Hinted` one gets the full remaining
    /// `CLIENT_TIMEOUT` budget, exactly like every hop did before the first
    /// #585 fix — see [`decide::ForwardCandidate`]'s own doc for the full
    /// per-case reasoning. This preserves the starvation fix (a bad guess
    /// still can't consume the whole budget — every known replica is always
    /// tried, capped, before the chase ever falls back to retrying a
    /// `Guessed` candidate a second time) while finally letting a
    /// genuinely slow-but-live leader actually finish once the chase is
    /// pointed at it with a real vouch behind it, rather than merely being
    /// retried at it forever with the same 2-second wall each time.
    ///
    /// **`deadline` is caller-minted, never re-derived here (issue #961).**
    /// This used to mint its own `now + CLIENT_TIMEOUT` on every call,
    /// independent of whatever budget the caller's own retry loop (or
    /// [`cp_route`](Self::cp_route), which usually runs immediately before
    /// this) was already tracking — so one logical write/read/schema
    /// attempt could burn up to ~2x its nominal timeout (a full `cp_route`
    /// wait, then a full independent forward chase) before the caller's
    /// own outer deadline check ever ran. Every caller now passes the SAME
    /// deadline it mints once at the top of its own loop (`CLIENT_TIMEOUT`
    /// for an ordinary client op, `SCHEMA_COMMIT_TIMEOUT` for a
    /// tablet-id-addressed internal RPC), so this hop-capping logic still
    /// bounds any one hop as before, but the WHOLE chase — and, when
    /// [`cp_route`] shares the identical deadline, the routing wait ahead
    /// of it too — is now bounded by that one shared budget, not a fresh
    /// one minted per call.
    ///
    /// **Exhaustion is reported as retryable, not as the last hop's raw
    /// error (issue #961).** Sharing one budget means this chase now runs
    /// out of it more often than before; when that happens while still
    /// chasing a TRANSIENT condition (a timed-out hop, a confirmed-dead
    /// transport, or a not-yet-elected leader — never a genuine
    /// application-level refusal from a live peer, which is still returned
    /// verbatim), this method returns [`FORWARD_BUDGET_EXHAUSTED`] via
    /// [`format_forward_budget_exhausted`] instead of that last hop's own
    /// raw response, so the house `"; retry"` convention
    /// (`decide::read_should_retry`) classifies it as transient for every
    /// caller's own retry loop, rather than as a terminal failure.
    pub(crate) async fn forward_to_tablet_leader(
        &self,
        tablet: Option<TabletId>,
        addr: String,
        hinted: bool,
        request: ClientRequest,
        deadline: Nanos,
    ) -> ClientResponse {
        let mut tried: BTreeSet<String> = BTreeSet::new();
        // Issue #585, continued: addresses whose hop merely ran out of its
        // own capped timeout (RELAY_HOP_TIMEOUT) — not confirmed dead, so
        // still eligible for a hint naming them back, or a last-resort
        // retry once every other known replica is exhausted. See this
        // method's own doc and `decide::resolve_forward_candidate`'s.
        let mut timed_out: BTreeSet<String> = BTreeSet::new();
        let mut next = addr;
        // Issue #585, a third continuation: whether the *current* `next` was
        // vouched for by a live replica (`Hinted`) or merely guessed
        // (`Guessed`) — see this method's own doc. Only a guessed hop's
        // transport timeout is capped.
        let mut next_hinted = hinted;
        loop {
            tried.insert(next.clone());
            let remaining = deadline.duration_since(self.env.now());
            // Issue #961: the whole-attempt budget can already be gone
            // before this hop ever gets a chance to run (a prior hop, or
            // the `WaitElection` backoff below, can consume the very last
            // of it). Issuing a relay call with a zero timeout here would
            // be a hop in name only — some `RelayClient` implementors treat
            // a zero timeout as "wait forever" rather than "fail
            // immediately" — so this returns the same exhaustion shape the
            // two mid-loop exhaustion exits below use, rather than ever
            // issuing a zero-budget hop. No hop has run this iteration yet,
            // so there is no "last hop" error of its own to cite.
            if remaining.is_zero() {
                return ClientResponse::Error(format_forward_budget_exhausted(
                    "no time remained to attempt a hop",
                ));
            }
            // Issue #585 / #585 third continuation: cap a GUESSED hop to
            // `FORWARD_HOP_TIMEOUT`; issue #900 follow-up: cap a HINTED hop
            // to the more generous `HINTED_FORWARD_HOP_TIMEOUT` instead of
            // the old uncapped `remaining` — see that constant's own doc
            // for why an uncapped hinted hop, safe under `ProdEnv` (a dead
            // hinted peer fails fast there), let a `SimEnv` crash strand
            // the whole chase on one hop with zero budget left to try
            // another candidate. Either way the final hop before `deadline`
            // still gets whatever (smaller) time is actually left, so the
            // overall `CLIENT_TIMEOUT` ceiling is unchanged.
            let hop_timeout = if next_hinted {
                remaining.min(HINTED_FORWARD_HOP_TIMEOUT)
            } else {
                remaining.min(FORWARD_HOP_TIMEOUT)
            };
            let resp = self
                .relay
                .relay(
                    next.clone(),
                    &ClientRequest::Forwarded {
                        request: Box::new(request.clone()),
                        traceparent: crate::otel::current_traceparent(),
                    },
                    hop_timeout,
                )
                .await;
            let ClientResponse::Error(e) = &resp else {
                return resp;
            };
            // A genuine "not the leader here" refusal carries a hint (or
            // `None` if the refusing replica is itself mid-election) —
            // chase it below exactly as before. A **confirmed-dead**
            // transport failure (issue #316: the candidate itself is
            // unreachable — e.g. it was just killed) gets the identical
            // no-hint treatment: `next` was a live guess that turned out
            // wrong in a different way, but the fix is the same either
            // way, "try another known replica" — never a terminal `return
            // resp` for either. A hop that merely **timed out** (issue
            // #585 continued: reachable, just slow — see
            // `RELAY_HOP_TIMEOUT`'s own doc) gets the same no-hint
            // treatment too, but additionally stays in `timed_out` so it
            // remains eligible for an immediate retry if some other
            // replica's own hint names it back. Any OTHER error is a
            // genuine application-level failure from a live, leading peer
            // (e.g. a rejected propose) and stays terminal, unchanged.
            //
            // Issue #900 follow-up: `SimRelayClient::relay` (the whole
            // `RelayClient` implementation `SimEnv` uses) has no equivalent
            // to `relay_request_with_timeout`'s outright-connection-refused
            // signal — under `SimEnv` a crashed/partitioned peer and a
            // merely slow one are indistinguishable (nothing arrives
            // either way), so it only ever produces one shape,
            // `SIM_RELAY_TIMEOUT_PREFIX`, regardless of which is true.
            // Classifying it as `RELAY_HOP_TIMEOUT` (never `RELAY_
            // TRANSPORT_FAILURE`) is the conservative, always-correct
            // choice: a `SimEnv` test's confirmed-dead first guess (issue
            // #316's own scenario, `sim_cluster_data_only.rs`'s seed
            // `3665440779`) needs exactly this "try another known replica"
            // treatment, and staying in `timed_out` (rather than being
            // permanently excluded) costs nothing extra when the peer
            // really is dead — no later hint can ever re-vouch for an
            // identity that never answers again. Before this, `SimEnv`'s
            // own relay timeout matched neither sentinel and fell through
            // to the terminal "genuine application failure" arm below,
            // silently defeating this whole chase under every `SimCluster`
            // fixture — production's issue #316/#585 mechanism was real
            // and tested, but only ever exercised over `ProdEnv`.
            let hint = if e.as_str() == RELAY_HOP_TIMEOUT
                || e.starts_with(animus_node::sim_relay::SIM_RELAY_TIMEOUT_PREFIX)
            {
                timed_out.insert(next.clone());
                None
            } else if e.as_str() == RELAY_TRANSPORT_FAILURE {
                None
            } else if let Some(hint) = topology::parse_not_leader_refusal(e) {
                // A definitive answer (however unhelpful) resolves this
                // candidate for real — drop any earlier timeout record for
                // it so `timed_out` stays precise (it answered; it is no
                // longer merely "ran out of time").
                timed_out.remove(&next);
                hint
            } else {
                // A genuine application-level failure from a live, leading
                // peer (e.g. a rejected propose) — a real answer, not an
                // exhaustion; return it verbatim, unlike the two exhaustion
                // exits below.
                return resp;
            };
            if self.env.now() >= deadline {
                // Issue #961: every arm that reaches here classified `e` as
                // TRANSIENT (a timed-out hop, a confirmed-dead transport, or
                // a parsed not-leader refusal) — the genuinely terminal case
                // already returned above. Report the exhaustion, not the
                // last hop's raw error, so the house `"; retry"` convention
                // classifies this correctly.
                return ClientResponse::Error(format_forward_budget_exhausted(e));
            }
            let other = tablet.and_then(|t| self.other_tablet_replica_addr(t, &tried));
            // The pure decision (ADR 0061 A6) over the already-gathered
            // facts — see `decide::resolve_forward_candidate`'s own doc for
            // the priority order (an untried-or-timed-out hint, then a
            // fresh replica, then a last-resort retry of a timed-out one).
            let candidate = decide::resolve_forward_candidate(hint, other, &tried, &timed_out);
            match decide::decide_forward_retry(candidate, tablet.is_some()) {
                decide::ForwardRetryStep::Retry(c) => {
                    next_hinted = c.is_hinted();
                    next = c.into_addr();
                }
                decide::ForwardRetryStep::WaitElection => {
                    // Every known candidate refused with no leader to point
                    // at, AND none is merely a timed-out one still worth a
                    // retry (`resolve_forward_candidate` already checked):
                    // the group is mid-election (formation window after a
                    // split/provision, or a crashed leader). Wait it out and
                    // re-run the pass — bounded by the same overall deadline.
                    let remaining = deadline.duration_since(self.env.now());
                    if remaining.is_zero() {
                        // Issue #961: reached only via a transient arm
                        // above (same reasoning as the exhaustion exit
                        // right after this loop's hop) — report the
                        // exhaustion, not `e`'s raw shape.
                        return ClientResponse::Error(format_forward_budget_exhausted(e));
                    }
                    self.env
                        .sleep(FORWARD_ELECTION_BACKOFF.min(remaining))
                        .await;
                    tried.clear();
                    // `timed_out` is already empty here by construction
                    // (see `resolve_forward_candidate`'s own doc — a
                    // non-empty `timed_out` always yields a candidate,
                    // which would have taken the `Retry` arm instead of
                    // `WaitElection`); cleared anyway as a cheap invariant,
                    // not a load-bearing reset.
                    timed_out.clear();
                    // `next` unchanged: re-probe the same replica first — once
                    // the election completes it either serves or hints.
                }
                decide::ForwardRetryStep::GiveUp => return resp,
            }
        }
    }

    /// Send `request` to a peer node's client API and return its reply (or
    /// an error on any transport failure), at this crate's own
    /// [`CLIENT_TIMEOUT`]. The cross-node relay primitive for CP forwarding
    /// (A1) and schema-DDL relay (A2). Thin wrapper over
    /// `self.relay: R` (ADR 0061 rung C3d/C5 step 3a follow-up) — production
    /// goes through [`AnimusdRelayClient`], an unchanged wrapper over the
    /// free [`relay_request_with_timeout`] (still a fresh `TcpStream` dial),
    /// so this method's own production behavior is byte-for-byte what it
    /// was before this field existed. `animus_node::control_handle::
    /// RemoteControlClient`, which has no `ClientCtx` of its own, holds and
    /// calls the identical `R: RelayClient` directly rather than through
    /// this method (ADR 0061 rung C3c) — the two never share this one call
    /// site, only the same underlying trait/implementor.
    pub(crate) async fn relay(&self, addr: String, request: ClientRequest) -> ClientResponse {
        self.relay.relay(addr, &request, CLIENT_TIMEOUT).await
    }

    /// Resolve the leader this node holds for `tablet`, or the exact
    /// [`not_leader_refusal`](Self::not_leader_refusal) for it (with its
    /// leader hint) — "serve here or refuse", never re-forward. `tablet` is
    /// `None` when the op's `(table, key)` did not resolve to any tablet.
    fn leader_for(
        &self,
        tablet: Option<TabletId>,
    ) -> Result<(TabletId, crate::CpGroup<E>), Box<ClientResponse>> {
        match tablet.and_then(|t| self.edge.cp_leader(t).map(|leader| (t, leader))) {
            Some(found) => Ok(found),
            None => Err(Box::new(self.not_leader_refusal(tablet))),
        }
    }

    /// The `Ok(()) => PutOk, Err(e) => Error(e)` reply of a leader-local write.
    fn put_ok(result: Result<(), String>) -> ClientResponse {
        match result {
            Ok(()) => ClientResponse::PutOk,
            Err(e) => ClientResponse::Error(e),
        }
    }

    /// Serve a **forwarded** CP op locally: this node must lead the op's tablet (it
    /// does not re-forward — bounding routing to one hop). The op's `(table, key)`
    /// resolves to its owning tablet, then to that tablet's leader on this node.
    pub(crate) async fn cp_serve_forwarded(&self, inner: ClientRequest) -> ClientResponse {
        match inner {
            ClientRequest::Put { key, value, table } => {
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &key)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                Self::put_ok(Self::cp_put_local(&leader, key, value).await)
            }
            ClientRequest::PutBatch { entries, table } => {
                // All entries share one tablet (the forwarder grouped by tablet), so
                // resolve the leader by the first key and serve the whole batch here.
                let Some(first) = entries.first().map(|(k, _)| k.clone()) else {
                    return ClientResponse::PutOk; // empty batch is a no-op
                };
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &first)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                Self::put_ok(Self::cp_batch_local(&leader, entries).await)
            }
            ClientRequest::KindWrite {
                table,
                writes,
                change_log,
                housekeeping,
            } => {
                // Every write shares one tablet (they share a partition key), so
                // resolve the leader by the first key and serve the whole entry.
                let Some(first) = writes.first().map(|(_, k, _)| k.clone()) else {
                    return ClientResponse::PutOk; // empty batch is a no-op
                };
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &first)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                // The identical confirm `cp_kind_write_raw`'s own Local arm
                // runs — never a second implementation (the now-deleted
                // `cp_kind_local`'s Some-base-write requirement wrongly
                // refused a forwarded whole-partition raw DELETE, whose
                // base write is a tombstone; see `cp_kind_raw_local`'s
                // doc). `housekeeping` travels with the request (issue
                // #1037) so this remote leader's own local execution marks
                // its accepted propose the identical way the originating
                // node would have, had it been the leader itself.
                Self::put_ok(Self::cp_kind_raw_local(&leader, writes, change_log, housekeeping).await)
            }
            // ADR 0046 U3: the evaluate-at-leader write RPC — resolve the
            // leader by the item's own base key, recomputed here from
            // `pk`/`sk` rather than trusted from the caller (the same
            // discipline `Get`'s arm below already follows), then defer to
            // the identical leader-side evaluator `ClientCtx::
            // cp_kind_write_item`'s own `Local` branch calls in-process.
            ClientRequest::KindWriteItem {
                table,
                pk,
                sk,
                op,
                condition,
            } => {
                let key = dynamo::item_key(&pk, sk.as_ref());
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &key)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                let meta = self.effective_metadata();
                match dynamo::kind_write_item_at_leader::<E, R>(
                    self,
                    &leader,
                    &meta,
                    &table,
                    &pk,
                    sk.as_ref(),
                    op,
                    condition.as_ref(),
                    // `ClientRequest::KindWriteItem` is always a forwarded
                    // *client* write (ADR 0051 §7) — the TTL reaper only
                    // ever acts on a tablet it already leads, so it never
                    // forwards through this arm.
                    false,
                )
                .await
                {
                    Ok(dynamo::KindWriteOutcome::Ok {
                        old,
                        new,
                        collection_bytes,
                    }) => ClientResponse::KindWriteOk {
                        old,
                        new,
                        collection_bytes,
                    },
                    Ok(dynamo::KindWriteOutcome::ConditionFailed) => {
                        ClientResponse::ConditionFailed
                    }
                    Ok(dynamo::KindWriteOutcome::Superseded) => ClientResponse::Error(
                        "a singular kind write came back superseded (MREC replicate rides \
                         KindWriteBatch only)"
                            .into(),
                    ),
                    // Preserve the error's own code across the hop (a typed
                    // evaluation error — e.g. size() on an N attribute, a
                    // real ValidationException — must not degrade to a 500
                    // just because the leader was remote); see
                    // `dynamo::encode_relayed_error`.
                    Err(e) => ClientResponse::Error(dynamo::encode_relayed_error(&e)),
                }
            }
            // Issue #996 layer 2: the batched evaluate-at-leader write RPC —
            // resolve the leader by the FIRST item's own base key (every
            // item in one `KindWriteBatch` request shares one tablet by
            // construction — the caller groups by tablet before sending,
            // mirroring `KindWrite`'s own arm above resolving by
            // `writes.first()`), then defer to the identical leader-side
            // batch evaluator `kind_write_batch_at_leader` — the SAME
            // function `ClientCtx::cp_kind_write_batch`'s own `Local`
            // branch calls in-process, never a re-implementation (per the
            // house lesson: a forwarded RPC's serve arm must run the same
            // confirm discipline as its local counterpart).
            ClientRequest::KindWriteBatch { table, items } => {
                let Some(first) = items
                    .first()
                    .map(|item| dynamo::item_key(&item.pk, item.sk.as_ref()))
                else {
                    return ClientResponse::KindWriteBatchOk {
                        results: Vec::new(),
                    };
                };
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &first)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                let meta = self.effective_metadata();
                let results = dynamo::kind_write_batch_at_leader::<E, R>(
                    self, &leader, &meta, &table, items, false,
                )
                .await;
                ClientResponse::KindWriteBatchOk {
                    results: results
                        .into_iter()
                        .map(dynamo::kind_write_outcome_to_reply)
                        .collect(),
                }
            }
            // ADR 0055: an eventual read is answered by whichever replica
            // of the tablet this node happens to hold — the forwarder chose
            // this node for hosting one, not for leading it. Serve-or-refuse
            // only, exactly like the strong arm below: the refusal is the
            // forwarder's signal to fall back to the linearizable path, so
            // it never re-forwards and never waits out an election.
            ClientRequest::Get {
                key,
                table,
                stale: true,
            } => {
                let tablet = self.tablet_for(&table, &key);
                let key = &key;
                self.serve_stale_read(
                    &table,
                    tablet,
                    |g| g.scope_range().contains(key),
                    |group| async move {
                        match group.stale_get_served(key).await {
                            Some(v) => StaleServe::Served {
                                bytes: v.as_ref().map_or(0, Vec::len),
                                response: Box::new(ClientResponse::Value(v)),
                            },
                            None => StaleServe::NotServed,
                        }
                    },
                )
                .await
            }
            ClientRequest::Get {
                key,
                table,
                stale: false,
            } => {
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &key)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                // Read-side scope pre-check + served/absent disambiguation
                // (ADR 0033) — the same `cp_get_local` decision as `cp_read`'s
                // Local arm. Serve-or-error only (never re-forward, never
                // wait): the forwarder's own retry loop re-resolves routing on
                // a `"; retry"` error.
                match self.cp_get_local_resolving(&leader, &table, &key).await {
                    Ok(v) => ClientResponse::Value(v),
                    Err(e) => ClientResponse::Error(e),
                }
            }
            // ADR 0018 §2, torn-pair-fix stack PR2: the non-blocking
            // single-shot analog of `Get` just above, the forwarding
            // payload behind `ClientCtx::cp_read_snapshot` — see
            // `GetSnapshot`'s own doc. Same serve-or-error discipline as
            // `Get` (never re-forward, never wait) — a still-`Pending`
            // outcome maps to `ClientResponse::Unresolved`, distinct from
            // `Get`'s own `"; retry"` `Error`, since the two callers'
            // outer loops act on those differently.
            ClientRequest::GetSnapshot { key, table } => {
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &key)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                match self.cp_get_local_snapshot(&leader, &key).await {
                    Ok(SnapshotRead::Value(v)) => ClientResponse::Value(v),
                    Ok(SnapshotRead::Unresolved) => ClientResponse::Unresolved,
                    Err(e) => ClientResponse::Error(e),
                }
            }
            ClientRequest::Delete { key, table } => {
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &key)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                Self::put_ok(Self::cp_delete_local(&leader, key).await)
            }
            // ADR 0055's scan arm — same serve-or-refuse discipline as the
            // eventual `Get` above.
            ClientRequest::Scan {
                start,
                end,
                limit,
                reverse,
                table,
                stale: true,
                max_bytes,
            } => {
                let tablet = self.tablet_for(&table, &start);
                let requested = KeyRange::new(start.clone(), end.clone());
                self.serve_stale_read(
                    &table,
                    tablet,
                    |g| g.scope_range().contains_range(&requested),
                    |group| async move {
                        match group
                            .stale_scan(&start, end.as_deref(), limit, reverse, max_bytes)
                            .await
                        {
                            Ok(p) => StaleServe::pairs(p),
                            Err(e) => StaleServe::Failed(crate::stale_scan_failed(&e)),
                        }
                    },
                )
                .await
            }
            ClientRequest::Scan {
                start,
                end,
                limit,
                reverse,
                table,
                stale: false,
                max_bytes,
            } => {
                let (tablet, leader) = match self.leader_for(self.tablet_for(&table, &start)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                // Read-side scope pre-check (ADR 0033) — the same
                // `cp_scan_local` decision as `cp_scan_one`'s Local arm: a
                // scope lagging the metadata-derived scan window would
                // silently truncate results, not error.
                //
                // ADR 0065 §2/§3 — the identical per-tablet check
                // `cp_scan_one`'s own Local arm makes.
                let precharge = match self.throttle_precharge_read(&table, tablet, true) {
                    Ok(p) => p,
                    Err(e) => return ClientResponse::Error(e),
                };
                match Self::cp_scan_local(&leader, &start, end.as_deref(), limit, reverse, max_bytes)
                    .await
                {
                    Ok(p) => {
                        let bytes: usize = p.iter().map(|(k, v)| k.len() + v.len()).sum();
                        self.throttle_postcharge_read(precharge, bytes, true);
                        ClientResponse::Pairs(p)
                    }
                    Err(e) => ClientResponse::Error(e),
                }
            }
            // ADR 0041 §5: the LSI `Query` forwarding payload. `start`/`end`
            // resolve to one tablet by construction (the forwarder already
            // checked this in `cp_scan_kind`), so resolve the leader by
            // `start` alone.
            // ADR 0055's kind-scoped scan arm (an eventual LSI/GSI page).
            ClientRequest::KindScan {
                table,
                kind,
                start,
                end,
                limit,
                reverse,
                stale: true,
                max_bytes,
            } => {
                let tablet = self.tablet_for(&table, &start);
                let requested = KeyRange::new(start.clone(), end.clone());
                self.serve_stale_read(
                    &table,
                    tablet,
                    |g| g.scope_range().contains_range(&requested),
                    |group| async move {
                        match group
                            .stale_scan_kind(kind, &start, end.as_deref(), limit, reverse, max_bytes)
                            .await
                        {
                            Ok(p) => StaleServe::pairs(p),
                            Err(e) => StaleServe::Failed(crate::stale_scan_failed(&e)),
                        }
                    },
                )
                .await
            }
            ClientRequest::KindScan {
                table,
                kind,
                start,
                end,
                limit,
                reverse,
                stale: false,
                max_bytes,
            } => {
                let (tablet, leader) = match self.leader_for(self.tablet_for(&table, &start)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                // ADR 0065 §2/§3 — the identical per-tablet check
                // `cp_scan_kind_one`'s own Local arm makes.
                let precharge = match self.throttle_precharge_read(&table, tablet, true) {
                    Ok(p) => p,
                    Err(e) => return ClientResponse::Error(e),
                };
                match Self::cp_scan_kind_local(
                    &leader,
                    kind,
                    &start,
                    end.as_deref(),
                    limit,
                    reverse,
                    max_bytes,
                )
                .await
                {
                    Ok(p) => {
                        let bytes: usize = p.iter().map(|(k, v)| k.len() + v.len()).sum();
                        self.throttle_postcharge_read(precharge, bytes, true);
                        ClientResponse::Pairs(p)
                    }
                    Err(e) => ClientResponse::Error(e),
                }
            }
            // ADR 0042/0043 round-3 sealer PR: the force-seal RPC —
            // addressed by `tablet` directly (see the variant's own doc for
            // why there is no client key to derive it from).
            ClientRequest::ForceSeal { tablet } => {
                let tablet = TabletId(tablet);
                let (_, leader) = match self.leader_for(Some(tablet)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                let table = self
                    .effective_metadata()
                    .tablets
                    .get(&tablet)
                    .and_then(|t| t.table.clone());
                let Some(table) = table else {
                    return ClientResponse::Error("no such tablet".into());
                };
                match index_drain::seal_now(self, &table, tablet, &leader).await {
                    Ok(_) => ClientResponse::PutOk,
                    Err(e) => ClientResponse::Error(e),
                }
            }
            // ADR 0059 §9, Train 3: the PITR force-seal RPC — the PITR twin
            // of `ForceSeal` just above, identical shape.
            ClientRequest::ForcePitrSeal { tablet } => {
                let tablet = TabletId(tablet);
                let (_, leader) = match self.leader_for(Some(tablet)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                let table = self
                    .effective_metadata()
                    .tablets
                    .get(&tablet)
                    .and_then(|t| t.table.clone());
                let Some(table) = table else {
                    return ClientResponse::Error("no such tablet".into());
                };
                match index_drain::pitr_seal_now(self, &table, tablet, &leader).await {
                    Ok(_) => ClientResponse::PutOk,
                    Err(e) => ClientResponse::Error(e),
                }
            }
            // Growth PR3 (ADR 0042 §14): the manual-growth split-trigger
            // RPC — addressed by `tablet` directly, mirroring `ForceSeal`
            // just above. Materializes this tablet's own live pairs
            // (leader-local — only reachable once this arm confirms this
            // node hosts it) and splits at their byte-weighted median via
            // `trigger_split`, which itself applies F11 rounding and Fork
            // E's single-token skip.
            ClientRequest::TriggerAutoSplit { tablet } => {
                let tablet = TabletId(tablet);
                let (_, leader) = match self.leader_for(Some(tablet)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                match median_split_key(&leader).await {
                    None => ClientResponse::Error(STREAM_GROW_NO_SPLIT_POINT.into()),
                    // Waits for the split pool, but inside one relay hop; the
                    // caller (`grow_stream_tablet`) re-asks on SPLIT_BUSY.
                    Some(split_key) => {
                        self.trigger_split_within(tablet, split_key, FORWARDED_SPLIT_WAIT)
                            .await
                    }
                }
            }
            // ADR 0042 §7/§8, PR6: the open-shard hot-read RPC — addressed
            // by `tablet` directly, mirroring `ForceSeal` just above (see
            // this variant's own doc for why). Leader-local, no ReadIndex
            // barrier (F8) — `index_drain::hot_read` is the one function
            // that knows how to filter/sort/limit the tablet's own hot tail.
            ClientRequest::StreamHotRead {
                tablet,
                from_position_hlc,
                from_position_ordinal,
                limit,
            } => {
                let tablet = TabletId(tablet);
                let (_, leader) = match self.leader_for(Some(tablet)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                // The ADR 0048 scope-transition latch died with the mutable
                // scope (ADR 0050 rung 7): ranges are immutable and a split
                // retires the parent whole, so there is no transition window
                // left to latch.
                let pairs = match index_drain::hot_read(
                    &leader,
                    (from_position_hlc, from_position_ordinal),
                    limit,
                )
                .await
                {
                    Ok(rows) => rows
                        .into_iter()
                        .map(|(key, _, _, value)| (key, value))
                        .collect(),
                    // Issue #1419: a scan error is an error reply, never an
                    // empty page (which would read as "caught up").
                    Err(e) => return ClientResponse::Error(e),
                };
                ClientResponse::Pairs(pairs)
            }
            // Issue #859: the open-shard max-position RPC — addressed by
            // `tablet` directly, mirroring `StreamHotRead` just above (see
            // this variant's own doc). Leader-local `Arc<Mutex<_>>` read —
            // no engine scan, unlike `StreamHotRead`.
            ClientRequest::StreamHotChangeMax { tablet } => {
                let tablet = TabletId(tablet);
                let (_, leader) = match self.leader_for(Some(tablet)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                let pairs = match leader.hot_change_max().await {
                    Some((ts, ordinal)) => {
                        let mut key = hlc::pack(ts).to_be_bytes().to_vec();
                        key.extend_from_slice(&ordinal.to_be_bytes());
                        vec![(key, Vec::new())]
                    }
                    None => Vec::new(),
                };
                ClientResponse::Pairs(pairs)
            }
            // ADR 0045 §5 step 3: the backfill-cursor-cleanup RPC —
            // addressed by `tablet` directly, mirroring `ForceSeal`/
            // `StreamHotRead` above (see this variant's own doc for why).
            ClientRequest::ClearBackfillCursor { tablet, index } => {
                let tablet = TabletId(tablet);
                let (_, leader) = match self.leader_for(Some(tablet)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                Self::put_ok(index_drain::clear_backfill_cursor(&leader, &index).await)
            }
            // Issue #950: the cross-replica leader-hint probe — answered by
            // ANY replica of `tablet`, leader or follower, straight from its
            // own local `cp_leader_hint`. Deliberately no leader requirement
            // (unlike every other arm here): the whole point is to learn
            // what this node's own local replica believes even when it
            // isn't the leader, so `cp_route`'s fan-out (`ClientCtx::
            // probe_replica_leader_hints`) can find a leader another
            // replica already knows about while THIS node's own view is
            // stale. Never a refusal — no hint is a legitimate answer
            // (`None`, e.g. this replica is itself mid-election), not an
            // error.
            ClientRequest::CpLeaderHintProbe { tablet } => ClientResponse::CpLeaderHint {
                hint: self.cp_leader_hint(TabletId(tablet)),
            },
            // ADR 0018 §2/PR4: the four internal 2PC coordinator RPCs.
            // Routed by the first write key (`TxnPrepare`) or one of `keys`
            // (`TxnResolve`) — **never** `record_key` for a non-anchor
            // participant, whose own tablet is a different table's keyspace
            // entirely (see each variant's doc). `TxnDecide`/`TxnStatus`
            // always target the anchor's own tablet, so `record_key` (which
            // lives there by construction) is the right routing key.
            ClientRequest::TxnPrepare {
                table,
                anchor,
                writes,
                conditions,
                participant_spans,
                pending_kind_writes,
            } => {
                let Some(first) = writes.first().map(|w| w.key.clone()).or_else(|| {
                    pending_kind_writes
                        .first()
                        .map(|p| dynamo::item_key(&p.pk, p.sk.as_ref()))
                }) else {
                    return ClientResponse::Error(
                        TxnAbortReason::Other("txn prepare: writes must be non-empty".into())
                            .encode(),
                    );
                };
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &first)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                // ADR 0046 U3 (PR2): the shared local-stage step also used by
                // `txn_prepare`'s own `CpRoute::Local` branch — see
                // `txn_stage_local`'s doc.
                match self
                    .txn_stage_local(
                        &leader,
                        &table,
                        anchor,
                        writes,
                        conditions,
                        participant_spans,
                        pending_kind_writes,
                    )
                    .await
                {
                    Ok((txn_id, record_key, record_table, ts, outcome)) => {
                        ClientResponse::TxnPrepared {
                            txn_id,
                            record_key,
                            record_table,
                            ts,
                            outcome,
                        }
                    }
                    // ADR 0018's 2026-08-24 `CancellationReasons` amendment
                    // (issue #374 C2b): encode the typed reason into this
                    // hop's only error channel — `txn_prepare`'s `Forward`
                    // branch decodes it back out via `TxnAbortReason::decode`.
                    Err(e) => ClientResponse::Error(e.encode()),
                }
            }
            ClientRequest::TxnDecide {
                table,
                txn_id,
                record_key,
                commit,
                min_commit_ts,
                orphan_created_ts,
            } => {
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &record_key)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                // ADR 0018 §2/PR5: resolves nothing here (the caller does,
                // uniformly, for every participant including the anchor's
                // own keys) — and reports the record's ACTUAL decision,
                // which may differ from what was proposed (a duelling
                // recovery decision may have already won). See
                // `ClientCtx::txn_decide_anchor`'s doc for the full account.
                // `orphan_created_ts` overrides `commit`/`min_commit_ts`
                // entirely — a recovery pusher that found no record at all
                // (the orphan-record fix).
                let decide_ok = if let Some(created_ts) = orphan_created_ts {
                    leader
                        .txn_abort_orphan(txn_id.clone(), record_key.clone(), created_ts)
                        .await
                        .is_some()
                } else if commit {
                    leader
                        .txn_commit_at_least(txn_id.clone(), record_key.clone(), min_commit_ts)
                        .await
                        .is_some()
                } else {
                    leader
                        .txn_abort(txn_id.clone(), record_key.clone())
                        .await
                        .is_some()
                };
                if !decide_ok {
                    return ClientResponse::Error(
                        "CP group leader moved during anchor decide; retry".into(),
                    );
                }
                match leader.txn_status_local(&record_key).await {
                    Some(TxnDecisionStatus::Committed { commit_ts }) => {
                        ClientResponse::TxnDecided {
                            outcome: TxnOutcome::Committed { commit_ts },
                        }
                    }
                    Some(TxnDecisionStatus::Aborted) => ClientResponse::TxnDecided {
                        outcome: TxnOutcome::Aborted,
                    },
                    Some(TxnDecisionStatus::Pending) => ClientResponse::Error(
                        "txn decide: record still Pending immediately after its own decide \
                         applied — protocol bug"
                            .into(),
                    ),
                    None => {
                        ClientResponse::Error("CP group leader moved after decide; retry".into())
                    }
                }
            }
            ClientRequest::TxnResolve {
                table,
                txn_id,
                record_key,
                keys,
                outcome,
            } => {
                let Some(first) = keys.first().cloned() else {
                    return ClientResponse::PutOk; // nothing to resolve
                };
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &first)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                match leader.txn_resolve(txn_id, record_key, keys, outcome).await {
                    Some((_, outcome)) => ClientResponse::TxnResolved { outcome },
                    None => {
                        ClientResponse::Error("CP group leader moved during resolve; retry".into())
                    }
                }
            }
            ClientRequest::TxnStatus { table, record_key } => {
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &record_key)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                match leader.txn_status_local(&record_key).await {
                    Some(status) => ClientResponse::TxnStatusReply { status },
                    None => ClientResponse::Error(
                        "CP group leader moved, or no record yet, during status query; retry"
                            .into(),
                    ),
                }
            }
            // ADR 0018 §2/PR5: the two recovery-only internal RPCs — see
            // `ClientCtx::txn_record_view`/`txn_verify`, the one callers.
            ClientRequest::TxnRecordView { table, record_key } => {
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &record_key)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                match leader.txn_record_view(&record_key).await {
                    Some(view) => ClientResponse::TxnRecordViewReply { view },
                    None => ClientResponse::Error(
                        "CP group leader moved during record view query; retry".into(),
                    ),
                }
            }
            ClientRequest::TxnVerify {
                table,
                span,
                txn_id,
            } => {
                let (_, leader) = match self.leader_for(self.tablet_for(&table, &span.start)) {
                    Ok(found) => found,
                    Err(refusal) => return *refusal,
                };
                match leader.txn_verify_staged(&span, &txn_id).await {
                    Some(staged) => ClientResponse::TxnVerifyReply { staged },
                    None => ClientResponse::Error(
                        "CP group leader moved during txn verify; retry".into(),
                    ),
                }
            }
            // ADR 0061 rung C1 hardening (root `CLAUDE.md`'s "grep every
            // gating match site when adding a variant to a
            // replicated/forwarded command enum" lesson — the exact
            // precedent `wire::is_relayable_command` set): every remaining
            // `ClientRequest` variant is named explicitly below, in place of
            // the `_` wildcard this replaces, so a 29th variant is a compile
            // error here until someone deliberately decides whether it needs
            // a real arm above. Byte-for-byte behavior-preserving — all
            // seven fell through the old wildcard to this exact response,
            // and still do.
            //
            // None of these seven is a payload `cp_serve_forwarded` is ever
            // handed in production: each is either served directly by
            // `handle_request`'s own top-level match (never itself wrapped
            // in `Forwarded`) or would be a protocol violation if it were.
            //
            // - `Status`/`JoinInfo`: answered locally by whichever node the
            //   client happens to be connected to (`handle_request`'s own
            //   arms) — neither needs leader resolution, so neither is ever
            //   forwarded.
            // - `WatchMetadata`: served only by a genuine control-group
            //   replica via `ClientCtx::watch_metadata` (`handle_request`'s
            //   own arm) — a `Remote`-handle node rejects it outright rather
            //   than forwarding it on (see that method's own doc).
            // - `ProposeSchema`: `handle_request`'s own arm gates it
            //   (`is_relayable_command`) and reaches the control leader via
            //   `ClientCtx::relay`/`propose_schema` directly — it IS a
            //   one-hop relay mechanism, never the payload of another one.
            // - `SplitTablet`: `handle_request`'s own arm calls
            //   `ClientCtx::trigger_split` directly, which reaches the
            //   control leader through `MetaCommand::SplitTablet`'s own
            //   `is_relayable_command` relay — not through `Forwarded`.
            // - `Txn`: `handle_request`'s own arm calls `ClientCtx::cp_txn`,
            //   the 2PC coordinator — it forwards its own `TxnPrepare`/
            //   `TxnDecide`/`TxnResolve`/`TxnStatus`/`TxnRecordView`/
            //   `TxnVerify` sub-RPCs (handled by the arms above), but the
            //   top-level `Txn` request itself is never re-wrapped.
            // - `Forwarded`: a nested forward would be a second hop —
            //   `cp_serve_forwarded`'s only caller (`handle_request`'s own
            //   `Forwarded` arm) already unwrapped one, and this function
            //   never re-forwards (the documented one-hop invariant, ADR
            //   0017 #3b) — so a `Forwarded` carrying another `Forwarded`
            //   has nothing valid to do here.
            ClientRequest::Status
            | ClientRequest::Forwarded { .. }
            | ClientRequest::ProposeSchema(_)
            | ClientRequest::SplitTablet { .. }
            | ClientRequest::JoinInfo
            | ClientRequest::WatchMetadata { .. }
            | ClientRequest::Txn { .. }
            // ADR 0075 G-d M3: a peer cluster's replication batch is received
            // bare on the intra port, never relayed inside `Forwarded`.
            | ClientRequest::MrecApply(_) => {
                ClientResponse::Error("unexpected forwarded request".into())
            }
        }
    }
}

/// Dispatch a [`ClientRequest`] arriving over a **sim-only relay**
/// (`animus_node::sim_relay::SimRelayClient`, ADR 0061 rung C3d) — the
/// `E: Env`/`R: RelayClient`-generic sibling of production's concrete
/// `handle_request` (`lib.rs`, hardcoded to `ClientCtx<ProdEnv,
/// AnimusdRelayClient>`, since it also does the listener-kind/`Surface`
/// gating a bare TCP connection needs and reaches `dynamo.rs`'s still-
/// `ProdEnv`-only handlers for `Put`/`PutBatch`/`Get`/`Scan`/`Delete`).
///
/// **Covers exactly the relay traffic this rung's threading actually
/// produces**, not `ClientRequest`'s full surface — the three variants a
/// `ClientCtx<E, R>` method calls `self.relay`/`R::relay` with today:
///
/// - [`ClientRequest::Forwarded`] — what [`ClientCtx::forward_to_tablet_leader`]
///   (this file) and `read_path.rs`'s `relay_stale_read` send. Delegates to
///   [`ClientCtx::cp_serve_forwarded`] (this file) — the identical dispatch
///   production's own `handle_request`'s `Forwarded` arm calls.
/// - [`ClientRequest::ProposeSchema`] — what `schema.rs`'s `propose_schema`
///   sends (both its single-hint relay and its ADR 0030 growth-node
///   broadcast fallback). Gates on [`is_relayable_command`] and proposes
///   via [`ClientCtx::propose_schema`] on success, exactly mirroring
///   production's own arm.
/// - [`ClientRequest::Status`] — what `animus_node::control_handle::
///   RemoteControlClient::metadata_fresh` sends through this same `R`.
///   Answers with the identical `ClientResponse::Status` shape production's
///   own `handle_request` builds.
/// - [`ClientRequest::JoinInfo`] (added C-13/ADR 0061 rung M PR 2) — what a
///   `SimCluster`-native seed/join dial sends over a
///   [`SimRelayClient`](animus_node::SimRelayClient) before it has any
///   `ClientCtx` of its own. **Not** part of the three arms production's
///   own `handle_request` delegates here (see the next paragraph) — added
///   purely for `SimRelayClient`'s own inbound dispatch, which (unlike
///   production's `handle_request`) has no separate `JoinInfo` arm of its
///   own to fall through to. Answers with the identical
///   `ClientResponse::JoinInfo` shape `lib.rs`'s real serve arm builds.
///
/// Every other variant returns a plain [`ClientResponse::Error`] — this is
/// deliberately **not** an attempt to cover `ClientRequest`'s whole surface
/// under `SimEnv` (the plain `Put`/`Get`/etc. client-facing ops never reach
/// a node-to-node relay at all; they're served directly by whichever
/// `ClientCtx` method the caller invokes), so leaving them unhandled here is
/// not a gap this rung owes a fix for — `SimCluster` (ADR 0061 rung D1) can
/// widen this dispatcher's coverage when a corpus scenario actually needs to
/// relay a variant not listed above.
///
/// **Production's `handle_request` delegates the first three arms
/// (`Status`/`Forwarded`/`ProposeSchema`) to this exact function** (`lib.rs`)
/// — a pure refactor (byte-identical behavior, since those three arms'
/// bodies are copied here verbatim) that leaves exactly one dispatch table
/// for the relayed set instead of two independently-maintained copies.
/// Every other `handle_request` arm (the plain client-facing ops,
/// `SplitTablet`, `WatchMetadata`, `Txn`, and the internal-only
/// tablet-addressed RPCs) stays exactly where it was — none of those are
/// part of the relayed set this rung threads through `R`. **`JoinInfo` is
/// the one exception**: production's own `handle_request` keeps its own,
/// separate `JoinInfo` arm (never delegating here — it is not one of the
/// three named above), so this function's own `JoinInfo` arm (added by
/// C-13 PR 2) is reachable ONLY through a `SimRelayClient` inbound
/// dispatch, never through production's real client/intra listener.
pub(crate) async fn handle_relayed_request<E: Env, R: RelayClient>(
    ctx: &ClientCtx<E, R>,
    req: ClientRequest,
) -> ClientResponse {
    match req {
        ClientRequest::Status => ClientResponse::Status {
            metadata: ctx.effective_metadata(),
            leader_hint: ctx.control_leader_hint(),
            intra_leader_hint: ctx.intra_control_leader_hint(),
            watermark: ctx.control.metadata_watch().latest(),
            control_voters: ctx.control.config().unwrap_or_default(),
        },
        ClientRequest::Forwarded { request, .. } => {
            // ADR 0080 2d: forwarded work has its own gate, separate from the
            // client gate, so a client flood cannot starve a leader of the
            // forwards that complete its writes (and the reverse). A refusal
            // is a string, executed nothing, retryable by the forwarder.
            let Some(_permit) = ctx.overload.forwarded.try_acquire() else {
                ctx.overload.metrics.incr(Metric::OverloadShedForwarded);
                return ClientResponse::Error(decide::FORWARDED_GATE_REFUSAL.to_string());
            };
            ctx.cp_serve_forwarded(*request).await
        }
        ClientRequest::ProposeSchema(command) => {
            if !crate::is_relayable_command(&command) {
                ClientResponse::Error("command not allowed over the relay path".into())
            } else if let Err(refusal) = crate::version_wiring::relay_gate_verdict(ctx, &command) {
                // ADR 0073 Phase 2 (P2-C): the sender gates its own emit, but
                // the receiver's view is the one that proposes — a command
                // whose feature gate is closed here (an era-only command on a
                // pre-era node) is refused by name and never reaches the
                // control log, where a peer that cannot decode it would wedge.
                ClientResponse::Error(refusal)
            } else {
                // `propose_schema_local_or_hinted`, never the full
                // `propose_schema` — issue #610's own fd-exhaustion
                // regression: this is the RECEIVING end of a relay, and
                // letting it fall into its own broadcast fallback turned a
                // documented "single, bounded hop" into an unbounded-depth
                // fan-out whenever the receiving node also had no
                // locally-known leader (the common case cluster-wide during
                // a fresh bootstrap's pre-election window). See that
                // method's own doc for the full account.
                match ctx.propose_schema_local_or_hinted(&command).await {
                    Some(_) => ClientResponse::PutOk,
                    None => ClientResponse::Error(
                        "this node has no locally-known control-plane leader either; try \
                         another known address"
                            .into(),
                    ),
                }
            }
        }
        // Join discovery (ADR 0032 PR2, C-13/ADR 0061 rung M PR 2): widens
        // this dispatcher's own three-arm allowlist by one — purely
        // additive, no existing arm above touched. Production's real
        // `handle_request` never reaches this arm for `JoinInfo` (it has
        // its own, separate arm serving the identical shape directly,
        // `lib.rs`'s top-level match — only `Status`/`Forwarded`/
        // `ProposeSchema` delegate here, see this function's own doc), so
        // this is reachable ONLY from a `SimRelayClient` inbound dispatch —
        // a genuine `AnimusdRelayClient`-served production node never sends
        // a bare `JoinInfo` through the relay envelope at all (a real
        // joiner dials a seed's listener directly). Mirrors `lib.rs`'s own
        // `JoinInfo` serve arm exactly, field for field — every one of
        // these accessors is already `<E, R>`-generic-reachable here, the
        // same way the neighboring `Status` arm above already reads
        // `ctx.control`/`ctx.route_snapshot()`.
        ClientRequest::JoinInfo => ClientResponse::JoinInfo {
            control_ids: ctx.admin.control_ids.clone(),
            peers: ctx.admin.peers.clone(),
            client_route: ctx.route_snapshot(),
            intra_route: ctx.intra_route_snapshot(),
            admin_addrs: ctx.admin.admin_addrs.clone(),
            cluster_version: ctx.effective_metadata().cluster_version,
        },
        _ => ClientResponse::Error("not relayable under sim".into()),
    }
}

#[cfg(test)]
mod forward_budget_exhausted_tests {
    use super::{FORWARD_BUDGET_EXHAUSTED, format_forward_budget_exhausted};

    /// The one property every caller actually depends on: the house
    /// `"; retry"` retryability convention must classify this message as
    /// transient (issue #961) — a caller's own loop, or the DynamoDB wire's
    /// eventual typed mapping, must see "try again," never a terminal
    /// error carrying the last hop's raw transport failure.
    #[test]
    fn always_ends_in_the_house_retry_suffix() {
        let msg = format_forward_budget_exhausted("relay hop timed out");
        assert!(msg.ends_with("; retry"), "{msg}");
        assert!(msg.contains("relay hop timed out"), "{msg}");
        assert!(msg.starts_with(FORWARD_BUDGET_EXHAUSTED), "{msg}");
    }
}
