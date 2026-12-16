//! ClientCtx's read-path cluster (ADR 0061 rung C5 step 2): linearizable
//! point reads/scans (`cp_read`, `cp_read_snapshot`, `cp_scan*`) and the
//! eventually-consistent (ADR 0055) read fast path. Moved verbatim out of
//! `lib.rs`'s `impl<E: Env> ClientCtx<E>` blocks -- no logic changes.

use animus_cp_data::{FastRead, IntentInfo, TxnDecisionStatus};
use animus_dynamo::capacity;
use animus_env::{Env, Metric};
use animus_node::host::RelayClient;
use animus_tablet::{KeyRange, TabletId};

use crate::{
    CLIENT_TIMEOUT, ClientCtx, ClientRequest, ClientResponse, CpGroup, CpRoute, ReadConsistency,
    SCHEMA_POLL_INTERVAL, STALE_READ_FORWARD_TIMEOUT, SnapshotRead, decide,
};

/// The serving-side byte cap of one per-tablet `Query`/`Scan` RPC (D-6,
/// `docs/resource-bounds.md` finding 4.3): the serving replica stops reading
/// and shipping once it has collected more than this many key+value bytes
/// (the row that crosses it is included). 4 MiB is the 1 MiB evaluated page
/// (`MAX_QUERY_SCAN_PAGE_BYTES`, the AWS page size) plus headroom for rows the
/// coordinator skips (tombstones, other indexes' rows) so a typical page is
/// one RPC, while a tablet can never be made to materialize or ship more than
/// about 4 MiB (plus one 400 KB row) per call. The page semantics are
/// unchanged: the coordinator resumes from the last key when a reply is
/// possibly truncated ([`scan_page_truncated`]).
pub(crate) const SCAN_RPC_MAX_BYTES: usize = 4 << 20;

/// The key+value bytes of a scan reply, the quantity the cap is stated in.
pub(crate) fn scan_page_bytes(pairs: &[(Vec<u8>, Vec<u8>)]) -> usize {
    pairs.iter().map(|(k, v)| k.len() + v.len()).sum()
}

/// Whether a reply to a request carrying `max_bytes` may have been cut short
/// by the cap: its total exceeds it. Self-describing, so it is also right
/// for a replica that ignored the field (an older binary) and for a fan-out
/// that stopped at a tablet that hit the cap. A false positive (a range that
/// happened to end exactly at the cap) costs one empty follow-up scan.
pub(crate) fn scan_page_truncated(pairs: &[(Vec<u8>, Vec<u8>)], max_bytes: usize) -> bool {
    scan_page_bytes(pairs) > max_bytes
}

impl<E: Env, R: RelayClient> ClientCtx<E, R> {
    /// The local replica this node may serve an **eventually-consistent**
    /// read of `tablet` from (ADR 0055), or `None` if it may not.
    ///
    /// Three conditions, all local and all cheap:
    ///
    /// - this node has a data role at all (a control-only node hosts no
    ///   tablet, ADR 0035);
    /// - the local handle is a voter in the group's **own durable Raft
    ///   config** — the identical check
    ///   [`resolve_cp_route`](Self::resolve_cp_route) makes, and for the
    ///   identical reason: a node moved off a tablet by a rebalance keeps
    ///   its handle registered until the release-GC erases it (ADR 0029),
    ///   and that departing handle's engine is not this tablet's state to
    ///   serve;
    /// - the replica passes [`RaftKvNode::stale_read_ready`] — it knows a
    ///   leader and its engine holds everything it knows to be committed.
    ///
    /// **Deliberately does not `wake()` the group**, unlike
    /// `resolve_cp_route`'s wake-on-demand edge (ADR 0048 PR4). An eventual
    /// read needs no Raft activity whatsoever, and a quiesced group is idle
    /// by construction — hence fully applied, hence exactly as current as it
    /// will ever be. Waking a fleet's worth of cold groups to serve reads
    /// that do not need them waking is precisely the cost ADR 0044's
    /// cheap-groups roadmap exists to avoid.
    /// Count one eventually-consistent read's outcome (ADR 0055, ADR 0015).
    ///
    /// Silently a no-op on a control-only node, which has no data-role
    /// metrics sink — and no replicas either, so it can only ever record
    /// fallbacks. `self.data()` would panic there; `resolve_cp_route`'s own
    /// rule (this path must never panic) applies just as much to counting as
    /// to routing.
    fn record_eventual_read(&self, metric: Metric) {
        if let Some(data) = self.data.as_ref() {
            data.raftkv_metrics.incr(metric);
        }
    }

    /// ADR 0065 §2/§3 read-side pre-charge, shared by every read enforcement
    /// point in this module and `forwarding.rs`'s serving arms. Resolves
    /// `table`'s effective limit via [`ClientCtx::throttle_limits_for`]
    /// (the cluster default or a per-table override) — but only fetches
    /// `Metadata` at all when [`ClientCtx::throttle_maybe_configured`]
    /// says something might actually throttle: a per-table override can
    /// throttle even with no cluster-wide default set, so the fast path
    /// checks both `self.throttle_defaults` and `self.
    /// any_table_throughput` (see that field's own doc) rather than either
    /// silently missing the override case or paying `effective_metadata()`'s
    /// clone on every read regardless. When a limit *is* configured,
    /// resolves `tablet`'s current per-tablet share and pre-charges the
    /// cheapest this read could possibly cost (`1.0` RCU for a consistent
    /// read, `0.5` for an eventual one — the same halving
    /// `capacity::read_units` applies), refusing (`Err`, deliberately never
    /// `"; retry"`-suffixed — a refused read must not be silently retried
    /// inline, nor an eventual refusal fall back to the linearizable path,
    /// ADR 0065 §2) if the bucket can't cover even that minimum. Returns
    /// `Some((tablet, share, precharge))` for [`Self::
    /// throttle_postcharge_read`] to correct once the real byte count is
    /// known, or `None` when nothing was configured for `table`
    /// (post-charge is then a no-op).
    pub(crate) fn throttle_precharge_read(
        &self,
        table: &str,
        tablet: TabletId,
        consistent: bool,
    ) -> Result<Option<(TabletId, f64)>, String> {
        if !self.throttle_maybe_configured() {
            return Ok(None);
        }
        let meta = self.effective_metadata();
        let Some(read_limit) = self.throttle_limits_for(&meta, table).read_units else {
            return Ok(None);
        };
        let share = read_limit as f64 / meta.tablets_for_table(table).count().max(1) as f64;
        let cost = if consistent { 1.0 } else { 0.5 };
        if self
            .throttle
            .check_read(tablet, share, cost, self.env.now())
        {
            Ok(Some((tablet, cost)))
        } else {
            if let Some(data) = self.data.as_ref() {
                data.raftkv_metrics.incr(Metric::ThrottledReads);
            }
            Err(crate::dynamo::THROTTLE_READ_REFUSAL.to_string())
        }
    }

    /// [`Self::throttle_precharge_read`]'s post-charge correction: `bytes`
    /// is what the read actually returned (`0` for an absent key, or the
    /// summed key+value length of every returned scan pair). A no-op when
    /// `precharge` is `None` (nothing was configured at pre-charge time).
    /// Deliberately re-reads `tablet`'s share as `1.0`/`0.5` was already
    /// spent — `charge_read` takes only the *delta*, so this recomputes the
    /// actual cost and debits `actual - precharge` (may be negative,
    /// correcting an over-charge; ADR 0065 §3 explicitly allows the bucket
    /// to go negative the other way too, for an oversized read).
    pub(crate) fn throttle_postcharge_read(
        &self,
        precharge: Option<(TabletId, f64)>,
        bytes: usize,
        consistent: bool,
    ) {
        let Some((tablet, pre)) = precharge else {
            return;
        };
        let actual = capacity::read_units(bytes, consistent);
        self.throttle
            .charge_read(tablet, actual - pre, self.env.now());
    }

    /// Give back a read's pre-charge when nothing was served (maintainer
    /// decision, issue #1424): an eventual read that is "not served" (the
    /// replica could not answer, or its scan failed) must not leave the 0.5
    /// RCU minimum debited, since the client received nothing for it. The
    /// forwarded (`forwarding.rs`) and local eventual paths both call this,
    /// so they agree. A no-op when nothing was configured at pre-charge time.
    pub(crate) fn throttle_refund_read(&self, precharge: Option<(TabletId, f64)>) {
        if let Some((tablet, pre)) = precharge {
            self.throttle.charge_read(tablet, -pre, self.env.now());
        }
    }

    pub(crate) fn cp_stale_local(&self, tablet: TabletId) -> Option<CpGroup<E>> {
        let data = self.data.as_ref()?;
        let group = self.edge.local_cp(tablet)?;
        (group.config().contains(&data.base_id) && group.stale_read_ready()).then_some(group)
    }

    /// Where to send an eventually-consistent read this node cannot serve
    /// itself (ADR 0055): **any** replica of `tablet`, deliberately not its
    /// leader.
    ///
    /// This is the one place the eventual path's routing genuinely differs
    /// in kind rather than in cost from [`cp_forward_target`](Self::cp_forward_target):
    /// there is no leader to resolve, nothing to hint at, and nothing to
    /// chase — every voter holds an answer this read is allowed to return.
    /// Intra-flavored (ADR 0047), like every forwarding target: the
    /// receiving node's `cp_serve_forwarded` is only reachable there.
    ///
    /// Picks the first **other** replica with a known intra address, in
    /// `NodeId` order, which is deterministic on every node. This node is
    /// excluded deliberately: this is only reached after
    /// [`cp_stale_local`](Self::cp_stale_local) already declined, so relaying
    /// to ourselves would spend a round trip re-deriving the identical
    /// refusal.
    ///
    /// It deliberately does **not** spread a table's forwarded eventual reads
    /// across its replicas — read-spreading here comes from clients reaching
    /// different nodes, each answering locally, not from a coordinator fanning
    /// out. A replica-picking policy (latency, load) is a later question and a
    /// bigger one; this returns a correct, stable answer until it is asked.
    fn cp_stale_forward_target(&self, tablet: TabletId) -> Option<String> {
        let meta = self.effective_metadata();
        let replicas = &meta.tablets.get(&tablet)?.replicas;
        let me = self.data.as_ref().map(|d| &d.base_id);
        let route = self.intra_route_snapshot();
        // ADR 0075 section 3.6: never forward an eventual read to a witness
        // replica (it declines every one, see `RaftKvNode::set_witness`).
        let witness_region = meta
            .tablets
            .get(&tablet)
            .and_then(|t| t.table.as_deref())
            .and_then(|t| meta.schemas.get(t))
            .and_then(|s| s.global.as_ref())
            .filter(|g| g.is_mrsc())
            .and_then(|g| g.witness.as_deref());
        replicas
            .iter()
            .filter(|id| Some(*id) != me)
            .filter(|id| {
                witness_region.is_none_or(|w| {
                    meta.members
                        .get(*id)
                        .and_then(|m| m.labels.get(animus_control::timing::REGION_LABEL))
                        .is_none_or(|r| r != w)
                })
            })
            .find_map(|id| route.get(id).cloned())
    }

    /// One-shot `Forwarded` relay for an eventually-consistent read (ADR
    /// 0055).
    ///
    /// Deliberately **not** [`forward_to_tablet_leader`](Self::forward_to_tablet_leader):
    /// that function's whole job is chasing a group's leader through
    /// not-the-leader refusals and election backoff, and an eventual read
    /// has no leader to chase — a refusal from the replica it asked means
    /// "not cheaply, then", which is a fallback signal, not something to
    /// retry. One connection, one reply, [`STALE_READ_FORWARD_TIMEOUT`],
    /// no retries, no waiting out an election.
    async fn relay_stale_read(&self, addr: String, request: ClientRequest) -> ClientResponse {
        self.relay
            .relay(
                addr,
                &ClientRequest::Forwarded {
                    request: Box::new(request),
                    traceparent: crate::otel::current_traceparent(),
                },
                STALE_READ_FORWARD_TIMEOUT,
            )
            .await
    }

    /// One attempt at serving an **eventually-consistent** point read of
    /// `key` cheaply (ADR 0055) — locally if this node holds a serveable
    /// replica, else one forwarded hop to a replica that might.
    ///
    /// `None` means "not served cheaply"; the caller
    /// ([`cp_read`](Self::cp_read)) falls through to the linearizable path,
    /// which is always correct. `Some(v)` is a served answer, with the
    /// inner `Option` carrying genuine presence/absence exactly as
    /// [`RaftKvNode::stale_get_served`] defines it.
    /// **`Ok(None)`** means "not served cheaply, fall back to the
    /// linearizable path" (unchanged from before ADR 0065). **`Err`**
    /// (ADR 0065 §2) means this tablet's own read bucket refused the
    /// admission — deliberately **not** folded into the `Ok(None)`
    /// fallback case: falling back to the linearizable path on a throttle
    /// refusal would silently defeat the limit (an eventually-consistent
    /// caller could always retry as a strong read and bypass it), so the
    /// refusal propagates as a genuine error instead.
    async fn cp_read_eventual(
        &self,
        table: &str,
        key: &[u8],
    ) -> Result<Option<Option<Vec<u8>>>, String> {
        let served = self.cp_read_eventual_inner(table, key).await?;
        if served.is_none() {
            self.record_eventual_read(Metric::CpEventualReadsFellBack);
        }
        Ok(served)
    }

    /// [`cp_read_eventual`](Self::cp_read_eventual)'s body, split out only so
    /// the fallback counter has exactly one place to live rather than one per
    /// `return Ok(None)`.
    async fn cp_read_eventual_inner(
        &self,
        table: &str,
        key: &[u8],
    ) -> Result<Option<Option<Vec<u8>>>, String> {
        let Some(tablet) = self.tablet_for(table, key) else {
            return Ok(None);
        };
        if let Some(group) = self.cp_stale_local(tablet) {
            // The same read-side scope pre-check the linearizable local arm
            // makes (ADR 0033): routing that has raced a split crossover
            // must fall back, never answer from a scope that does not own
            // the key.
            if !group.scope_range().contains(key) {
                return Ok(None);
            }
            // ADR 0065 §2/§3: this node is the one serving the read, so the
            // check/charge happens right here — pre-charge the cheapest
            // possible (eventual = 0.5 RCU minimum) before touching the
            // engine, post-charge the real byte count after.
            let precharge = self.throttle_precharge_read(table, tablet, false)?;
            let Some(served) = group.stale_get_served(key).await else {
                self.throttle_refund_read(precharge);
                return Ok(None);
            };
            self.throttle_postcharge_read(precharge, served.as_ref().map_or(0, Vec::len), false);
            self.record_eventual_read(Metric::CpEventualReadsLocal);
            return Ok(Some(served));
        }
        let Some(addr) = self.cp_stale_forward_target(tablet) else {
            return Ok(None);
        };
        let request = ClientRequest::Get {
            key: key.to_vec(),
            table: table.to_owned(),
            stale: true,
        };
        match self.relay_stale_read(addr, request).await {
            ClientResponse::Value(v) => {
                self.record_eventual_read(Metric::CpEventualReadsForwarded);
                Ok(Some(v))
            }
            // The serving replica's own throttle check refused (ADR 0065 §2
            // — the check runs on whichever node serves the read, so a
            // forwarded eventual read is throttled there, not here); this
            // is the one `ClientResponse::Error` this relay must NOT treat
            // as "not served cheaply, fall back" — see this method's own
            // doc.
            ClientResponse::Error(e) if e == crate::dynamo::THROTTLE_READ_REFUSAL => Err(e),
            _ => Ok(None),
        }
    }

    /// [`cp_read_eventual`](Self::cp_read_eventual)'s scan twin — one
    /// attempt at serving one tablet's share of an eventually-consistent
    /// base-scope range scan (ADR 0055). `None` falls back to
    /// [`cp_scan_one`](Self::cp_scan_one)'s linearizable loop.
    ///
    /// `Ok(None)` means "not served cheaply, fall back"; `Err` (ADR 0065
    /// §2, mirroring [`cp_read_eventual_inner`](Self::cp_read_eventual_inner))
    /// means the serving tablet's own read bucket refused — never folded
    /// into the fallback case.
    async fn cp_scan_one_eventual(
        &self,
        table: &str,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: Option<usize>,
    ) -> Result<Option<Vec<(Vec<u8>, Vec<u8>)>>, String> {
        let Some(tablet) = self.tablet_for(table, start) else {
            return Ok(None);
        };
        if let Some(group) = self.cp_stale_local(tablet) {
            // The scan-side scope pre-check (ADR 0033, `cp_scan_local`'s own
            // rationale): a scope narrower than the requested window would
            // silently truncate the page rather than error, so fall back
            // instead of serving a short answer.
            let requested = KeyRange::new(start.to_vec(), end.map(<[u8]>::to_vec));
            if !group.scope_range().contains_range(&requested) {
                return Ok(None);
            }
            let precharge = self.throttle_precharge_read(table, tablet, false)?;
            let p = match group
                .stale_scan(start, end, limit, reverse, max_bytes)
                .await
            {
                Ok(p) => p,
                Err(e) => {
                    // A failed scan is an error, never an empty page (issue
                    // #1419), and nothing was served, so refund.
                    self.throttle_refund_read(precharge);
                    return Err(crate::stale_scan_failed(&e));
                }
            };
            let bytes: usize = p.iter().map(|(k, v)| k.len() + v.len()).sum();
            self.throttle_postcharge_read(precharge, bytes, false);
            return Ok(Some(p));
        }
        let Some(addr) = self.cp_stale_forward_target(tablet) else {
            return Ok(None);
        };
        let request = ClientRequest::Scan {
            start: start.to_vec(),
            end: end.map(<[u8]>::to_vec),
            limit,
            reverse,
            table: table.to_owned(),
            stale: true,
            max_bytes,
        };
        match self.relay_stale_read(addr, request).await {
            ClientResponse::Pairs(p) => Ok(Some(p)),
            ClientResponse::Error(e) if e == crate::dynamo::THROTTLE_READ_REFUSAL => Err(e),
            _ => Ok(None),
        }
    }

    /// [`cp_scan_one_eventual`](Self::cp_scan_one_eventual)'s **kind-scoped**
    /// sibling (ADR 0041 §3 scopes) — one tablet's share of an
    /// eventually-consistent LSI `Query`/`Scan`. `None` falls back to
    /// [`cp_scan_kind_one`](Self::cp_scan_kind_one)'s linearizable loop.
    ///
    /// `Ok(None)`/`Err` follow [`cp_scan_one_eventual`](Self::cp_scan_one_eventual)'s
    /// identical ADR 0065 §2 contract.
    #[allow(clippy::too_many_arguments)] // one tablet's scan page, plus consistency and the byte cap
    async fn cp_scan_kind_one_eventual(
        &self,
        table: &str,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: Option<usize>,
    ) -> Result<Option<Vec<(Vec<u8>, Vec<u8>)>>, String> {
        let Some(tablet) = self.tablet_for(table, start) else {
            return Ok(None);
        };
        if let Some(group) = self.cp_stale_local(tablet) {
            let requested = KeyRange::new(start.to_vec(), end.map(<[u8]>::to_vec));
            if !group.scope_range().contains_range(&requested) {
                return Ok(None);
            }
            let precharge = self.throttle_precharge_read(table, tablet, false)?;
            let p = match group
                .stale_scan_kind(kind, start, end, limit, reverse, max_bytes)
                .await
            {
                Ok(p) => p,
                Err(e) => {
                    self.throttle_refund_read(precharge);
                    return Err(crate::stale_scan_failed(&e));
                }
            };
            self.record_eventual_read(Metric::CpEventualReadsLocal);
            let bytes: usize = p.iter().map(|(k, v)| k.len() + v.len()).sum();
            self.throttle_postcharge_read(precharge, bytes, false);
            return Ok(Some(p));
        }
        let Some(addr) = self.cp_stale_forward_target(tablet) else {
            return Ok(None);
        };
        let request = ClientRequest::KindScan {
            table: table.to_owned(),
            kind,
            start: start.to_vec(),
            end: end.map(<[u8]>::to_vec),
            limit,
            reverse,
            stale: true,
            max_bytes,
        };
        match self.relay_stale_read(addr, request).await {
            ClientResponse::Pairs(p) => {
                self.record_eventual_read(Metric::CpEventualReadsForwarded);
                Ok(Some(p))
            }
            ClientResponse::Error(e) if e == crate::dynamo::THROTTLE_READ_REFUSAL => Err(e),
            _ => Ok(None),
        }
    }

    /// As [`cp_get_local`](Self::cp_get_local), but additionally chases a
    /// **foreign intent** (ADR 0018 §2/PR4 — a multi-participant
    /// transaction's intent whose covering record lives on a *different*
    /// tablet, so this replica has no local copy to resolve against): tries
    /// the non-blocking [`RaftKvNode::linearizable_get_served_fast`] first;
    /// on `Foreign`, routes a [`ClientCtx::txn_status`] query to the
    /// record's actual owner and, once decided, finishes the read via
    /// [`RaftKvNode::resolve_intent_given_status`] — the exact round trip
    /// `foreign_intent_resolves_via_the_anchor_records_status` (`animus-cp-
    /// data`'s `tests/txn_multi.rs`) proves at the primitive level.
    ///
    /// **ADR 0018 §2/PR5 (lifting PR4's deferral)**: a still-`Pending`
    /// status (or a failed status query — the same "can't confirm, treat
    /// conservatively" posture) no longer immediately reports "retry" —
    /// this pushes the transaction via [`txn_recover`](Self::txn_recover)
    /// first. `txn_recover` itself declines (returns `Pending`, unchanged
    /// behavior) while the record hasn't sat `Pending` past
    /// [`animus_cp_data::RECOVERY_GRACE`] yet — a still-live coordinator's
    /// ordinary in-flight commit is never disturbed by this.
    ///
    /// Falls back to the bounded local wait
    /// ([`cp_get_local`](Self::cp_get_local)) for a **locally**-`Pending`
    /// intent (the single-participant/anchor case, unchanged from PR3 — the
    /// background `txn_resolver_loop`, not this synchronous read path, is
    /// what eventually pushes a stale local record) and for the
    /// still-undecided foreign case after a declined push (the caller's own
    /// retry loop — `cp_read`'s `"; retry"` handling — tries again).
    pub(crate) async fn cp_get_local_resolving(
        &self,
        leader: &CpGroup<E>,
        table: &str,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, String> {
        // ADR 0065 §2/§3: this node is the one serving the read (this
        // method runs only on a tablet's own leader, local or forwarded —
        // see `cp_read`'s Local arm and `forwarding.rs`'s `Get{stale:
        // false}` arm), so the check/charge happens right here, before any
        // engine work. `tablet_for` re-resolves independently of the
        // caller's own routing (the same redundant-but-cheap lookup
        // `cp_read_eventual_inner` already does) — `None` (an extremely
        // rare routing race) skips throttling entirely rather than
        // refusing a read this node was just asked to serve.
        let precharge = match self.tablet_for(table, key) {
            Some(tablet) => self.throttle_precharge_read(table, tablet, true)?,
            None => None,
        };
        let result = self.cp_get_local_resolving_inner(leader, key).await;
        if let Ok(v) = &result {
            self.throttle_postcharge_read(precharge, v.as_ref().map_or(0, Vec::len), true);
        }
        result
    }

    /// [`Self::cp_get_local_resolving`]'s body — unchanged from before ADR
    /// 0065, split out only so the pre-/post-charge wrapper has a single
    /// exit point to hook rather than one per `return` in the match below.
    async fn cp_get_local_resolving_inner(
        &self,
        leader: &CpGroup<E>,
        key: &[u8],
    ) -> Result<Option<Vec<u8>>, String> {
        if !leader.scope_range().contains(key) {
            return Err(format!(
                "key {key:?} outside tablet's current range (stale routing, likely a split crossover); retry"
            ));
        }
        match leader.linearizable_get_served_fast(key).await {
            Some(FastRead::Value(v)) => Ok(v),
            // Deliberately still the *blocking* chase, unchanged from PR3
            // (ADR 0018 §2, torn-pair-fix stack PR2's own doc): correct for
            // a genuinely single-key read (`cp_read`/plain `GetItem`), where
            // waiting out a contended local intent is the right behavior —
            // never for a `TransactGetItems` round, which uses
            // `cp_get_local_snapshot` below instead. `info` (now carried by
            // this variant, ADR 0018 §2 amendment) is unused on this arm;
            // see `cp_get_local_snapshot` for the single-shot alternative
            // that *does* need it.
            Some(FastRead::Pending(_)) => match leader.linearizable_get_served(key).await {
                Some(v) => Ok(v),
                None => Err("CP group leader moved; retry".into()),
            },
            Some(FastRead::Foreign(info)) => {
                let status = self.confirm_or_push(&info).await;
                match status {
                    TxnDecisionStatus::Committed { .. } | TxnDecisionStatus::Aborted => {
                        match leader
                            .resolve_intent_given_status(key, &info.txn_id, status)
                            .await
                        {
                            Some(v) => Ok(v),
                            None => Err("transaction resolution race; retry".into()),
                        }
                    }
                    TxnDecisionStatus::Pending => {
                        Err("transaction covering this key is still pending; retry".into())
                    }
                }
            }
            None => Err("CP group leader moved; retry".into()),
        }
    }

    /// The shared "confirm-or-push" step behind both
    /// [`cp_get_local_resolving`](Self::cp_get_local_resolving)'s
    /// foreign-intent arm and [`cp_get_local_snapshot`](Self::cp_get_local_snapshot)
    /// (ADR 0018 §2, torn-pair-fix stack PR2): a single status query for
    /// the transaction `info` describes, routed to its actual owner
    /// (`ClientCtx::txn_status`, transparently local when `info.record_key`
    /// happens to resolve back to this same tablet — see [`IntentInfo`]'s
    /// updated doc). A still-`Pending` status (or a failed query — the same
    /// "can't confirm, treat conservatively" posture) pushes it once via
    /// [`txn_recover`](Self::txn_recover) before giving up (`txn_recover`
    /// itself declines, returning `Pending` unchanged, while the record
    /// hasn't sat `Pending` past [`animus_cp_data::RECOVERY_GRACE`] yet — a
    /// still-live coordinator's ordinary in-flight commit is never
    /// disturbed). Never retries past that single push — the two callers
    /// differ only in what they do with a still-`Pending` result
    /// afterwards (one reports a retryable error for `cp_read`'s own outer
    /// loop to chase; the other reports "unresolved this instant" for a
    /// quiescent round to discard).
    async fn confirm_or_push(&self, info: &IntentInfo) -> TxnDecisionStatus {
        match self.txn_status(&info.record_table, &info.record_key).await {
            Ok(TxnDecisionStatus::Pending) | Err(_) => match self
                .txn_recover(
                    &info.record_table,
                    &info.record_key,
                    &info.txn_id,
                    Some(info.version),
                )
                .await
            {
                Ok(s) => s,
                Err(_) => TxnDecisionStatus::Pending,
            },
            Ok(s) => s,
        }
    }

    /// Non-blocking, single-shot analog of
    /// [`cp_get_local_resolving`](Self::cp_get_local_resolving) — the read
    /// primitive `TransactGetItems`'s quiescent round needs (ADR 0018 §2,
    /// torn-pair-fix stack PR2): every branch below makes **exactly one**
    /// resolution attempt, never a per-key wait/retry, so every key of a
    /// round samples at approximately the same instant regardless of
    /// whether its own intent happened to be local or foreign — the
    /// asymmetry `cp_get_local_resolving` deliberately keeps (a correct,
    /// intentional design for a genuinely single-key read) is exactly what
    /// let a `TransactGetItems` round accept a torn snapshot: seed
    /// `[`FastRead::Pending`]'s bounded *blocking* chase against
    /// `[`FastRead::Foreign`]'s *immediate*-give-up-and-outer-retry shape,
    /// and under a tight back-to-back writer the two keys of one round
    /// systematically sample different instants — a corpus/production
    /// reproduction that stabilized as a genuine, repeatable failure (see
    /// `docs/engineering-lessons.md`'s Testing entries on this
    /// investigation, and the ADR 0018 §2 amendment for the full account).
    ///
    /// Both `Pending` and `Foreign` now carry the identical [`IntentInfo`]
    /// shape (this same amendment), so [`confirm_or_push`](Self::confirm_or_push)
    /// handles them in one arm: one status query (transparently local or
    /// cross-tablet) plus, if still `Pending`, one push attempt — never a
    /// second query, never a sleep-and-retry. A still-undecided outcome, or
    /// a resolve landing on a race (something else already resolved this
    /// exact key underneath), maps to [`SnapshotRead::Unresolved`] rather
    /// than the retryable `"; retry"` error `cp_get_local_resolving` would
    /// report — this function's caller (the round loop, not this call)
    /// decides what "unresolved" means.
    pub(crate) async fn cp_get_local_snapshot(
        &self,
        leader: &CpGroup<E>,
        key: &[u8],
    ) -> Result<SnapshotRead, String> {
        if !leader.scope_range().contains(key) {
            return Err(format!(
                "key {key:?} outside tablet's current range (stale routing, likely a split crossover); retry"
            ));
        }
        match leader.linearizable_get_served_fast(key).await {
            Some(FastRead::Value(v)) => Ok(SnapshotRead::Value(v)),
            Some(FastRead::Pending(info)) | Some(FastRead::Foreign(info)) => {
                let status = self.confirm_or_push(&info).await;
                match status {
                    TxnDecisionStatus::Committed { .. } | TxnDecisionStatus::Aborted => {
                        match leader
                            .resolve_intent_given_status(key, &info.txn_id, status)
                            .await
                        {
                            Some(v) => Ok(SnapshotRead::Value(v)),
                            // A resolution race (something else resolved or
                            // overwrote this key between the status query
                            // and here) — not sampled cleanly this instant,
                            // never a hard error; the round loop retries.
                            None => Ok(SnapshotRead::Unresolved),
                        }
                    }
                    TxnDecisionStatus::Pending => Ok(SnapshotRead::Unresolved),
                }
            }
            None => Err("CP group leader moved; retry".into()),
        }
    }

    /// Non-blocking analog of [`cp_read`](Self::cp_read), backing
    /// `TransactGetItems`'s quiescent round (`dynamo::quiescent_multi_get`,
    /// ADR 0018 §2, torn-pair-fix stack PR2): routing/leadership failures
    /// ("leader moved", stale scope) are retried internally exactly like
    /// `cp_read` — bounded by [`CLIENT_TIMEOUT`], the same routing
    /// discipline every CP primitive shares — since those are never a
    /// meaningful round-level signal; only an unresolved intent
    /// ([`SnapshotRead::Unresolved`]) is surfaced to the caller, since only
    /// the round loop (never this per-key call) may retry on that.
    pub(crate) async fn cp_read_snapshot(
        &self,
        table: &str,
        key: Vec<u8>,
    ) -> Result<SnapshotRead, String> {
        // ADR 0080 2c: one slot on this tablet for the request's whole park.
        let _group = self.group_permit(table, &key)?;
        let deadline = self.env.now().saturating_add(CLIENT_TIMEOUT);
        loop {
            let err = match self.cp_route(table, &key, deadline).await {
                CpRoute::Local(leader) => match self.cp_get_local_snapshot(&leader, &key).await {
                    Ok(outcome) => return Ok(outcome),
                    Err(e) => e,
                },
                CpRoute::Forward(addr, hinted) => {
                    match self
                        .cp_forward(
                            table,
                            &key,
                            addr,
                            hinted,
                            ClientRequest::GetSnapshot {
                                key: key.clone(),
                                table: table.to_owned(),
                            },
                            deadline,
                        )
                        .await
                    {
                        ClientResponse::Value(v) => return Ok(SnapshotRead::Value(v)),
                        ClientResponse::Unresolved => return Ok(SnapshotRead::Unresolved),
                        ClientResponse::Error(e) => e,
                        other => {
                            return Err(format!(
                                "unexpected reply to forwarded CP snapshot read: {other:?}"
                            ));
                        }
                    }
                }
                CpRoute::None => return Err(self.no_leader_message(table, &key)),
            };
            if !decide::read_should_retry(&err) || self.env.now() >= deadline {
                return Err(err);
            }
            self.env.sleep(SCHEMA_POLL_INTERVAL).await;
            // Issue #994: re-check the deadline immediately after the
            // sleep, before looping back to a fresh attempt. Without this,
            // the final iteration can start a fresh cp_route/cp_forward
            // attempt with effectively zero time left, and that attempt's
            // own generic "budget exhausted" error then overwrites this
            // iteration's actually-informative one (e.g. a frozen-tablet
            // refusal) the next time the loop-top check runs.
            if self.env.now() >= deadline {
                return Err(err);
            }
        }
    }

    /// Serve a linearizable **scan** on a known-leader local handle, enforcing
    /// the read-side scope pre-check — the scan flavor of
    /// [`cp_get_local`](Self::cp_get_local): `linearizable_scan` filters every
    /// row through the group's live scope (`strip_in_range`), so a scope that
    /// has not yet caught up to the metadata-derived request window (a
    /// split's narrow in flight) would **silently truncate** the results
    /// rather than error. Shared by [`cp_scan_one`] and `cp_serve_forwarded`'s
    /// `Scan` arm.
    pub(crate) async fn cp_scan_local(
        leader: &CpGroup<E>,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let requested = KeyRange::new(start.to_vec(), end.map(<[u8]>::to_vec));
        if !leader.scope_range().contains_range(&requested) {
            return Err(format!(
                "scan window {requested:?} outside tablet's current range (stale routing, likely a split crossover); retry"
            ));
        }
        // Same range, same barrier either way — `reverse` only decides which
        // end of it `limit` keeps and what order the rows come back in.
        let served = if let Some(m) = max_bytes {
            leader
                .linearizable_scan_capped(start, end, limit, reverse, m)
                .await
        } else if reverse {
            leader.linearizable_scan_rev(start, end, limit).await
        } else {
            leader.linearizable_scan(start, end, limit).await
        };
        match served {
            Some(p) => Ok(p),
            None => Err("CP group leader moved; retry".into()),
        }
    }

    /// Linearizable CP **read** of `key` (ADR 0017): ReadIndex on the group leader,
    /// forwarded to the leader's node if this node isn't it. `Ok(None)` is an
    /// absent key — and **only** a genuinely served absent (ADR 0033 read-path
    /// fix): a read-barrier failure (deposed/mid-election leader) is a
    /// retryable condition, never reported as absence, and a leader whose live
    /// `scope_range()` does not contain `key` (this node's routing raced a
    /// split's narrow — metadata says the group owns the
    /// key, its scope hasn't caught up) is likewise retried until routing and
    /// scope agree, mirroring the write side's pre-propose range check. `Err`
    /// is "no leader reachable / did not become serveable in time". The CP
    /// read primitive the wire edges call directly.
    pub(crate) async fn cp_read(
        &self,
        table: &str,
        key: Vec<u8>,
        consistency: ReadConsistency,
    ) -> Result<Option<Vec<u8>>, String> {
        // ADR 0055: try the cheap path first for a `ConsistentRead: false`
        // read, and fall straight through to the linearizable loop below
        // when no replica can serve it. The strong path is untouched — a
        // `Strong` read compiles down to exactly what it always did.
        //
        // ADR 0065 §2: a throttle refusal on the eventual path (`Err`) is
        // NOT the same as "not served cheaply" (`Ok(None)`) — the former
        // must propagate as a genuine error, never silently fall through to
        // the linearizable loop below (which would defeat the limit).
        if consistency.is_eventual() {
            match self.cp_read_eventual(table, &key).await {
                Ok(Some(v)) => return Ok(v),
                Err(e) => return Err(e),
                Ok(None) => {}
            }
        }
        // ADR 0080 2c: one slot on this tablet for the request's whole park.
        let _group = self.group_permit(table, &key)?;
        let deadline = self.env.now().saturating_add(CLIENT_TIMEOUT);
        loop {
            let err = match self.cp_route(table, &key, deadline).await {
                CpRoute::Local(leader) => {
                    match self.cp_get_local_resolving(&leader, table, &key).await {
                        Ok(v) => return Ok(v),
                        Err(e) => e,
                    }
                }
                CpRoute::Forward(addr, hinted) => {
                    match self
                        .cp_forward(
                            table,
                            &key,
                            addr,
                            hinted,
                            ClientRequest::Get {
                                key: key.clone(),
                                table: table.to_owned(),
                                stale: false,
                            },
                            deadline,
                        )
                        .await
                    {
                        ClientResponse::Value(v) => return Ok(v),
                        ClientResponse::Error(e) => e,
                        other => {
                            return Err(format!(
                                "unexpected reply to forwarded CP read: {other:?}"
                            ));
                        }
                    }
                }
                CpRoute::None => return Err(self.no_leader_message(table, &key)),
            };
            if !decide::read_should_retry(&err) || self.env.now() >= deadline {
                return Err(err);
            }
            self.env.sleep(SCHEMA_POLL_INTERVAL).await;
            // Issue #994: re-check the deadline immediately after the
            // sleep, before looping back to a fresh attempt. Without this,
            // the final iteration can start a fresh cp_route/cp_forward
            // attempt with effectively zero time left, and that attempt's
            // own generic "budget exhausted" error then overwrites this
            // iteration's actually-informative one (e.g. a frozen-tablet
            // refusal) the next time the loop-top check runs.
            if self.env.now() >= deadline {
                return Err(err);
            }
        }
    }

    /// Linearizable CP range **scan** of `table` over `[start, end)` up to `limit`
    /// keys (ADR 0017/0023): a **per-table fan-out**. The scan is split across the
    /// `table`'s tablets whose token sub-range overlaps `[start, end)` (token order),
    /// each scanned on its own group leader (ReadIndex, forwarded if this node isn't
    /// it) and merged — so the result is in token order, the only order a hash ring
    /// offers. A freshly created table has a single whole-ring tablet, so the loop
    /// runs once; a split table fans out across its halves.
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "the uncapped form: production callers use the `_page` form with the serving-side byte cap; tests drive this one"
        )
    )]
    pub(crate) async fn cp_scan(
        &self,
        table: &str,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        limit: Option<usize>,
        reverse: bool,
        consistency: ReadConsistency,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        self.cp_scan_page(table, start, end, limit, reverse, consistency, None)
            .await
    }

    /// [`cp_scan`](Self::cp_scan) with the **serving-side byte cap** (D-6):
    /// every tablet read stops once it has collected more than `max_bytes`
    /// of key+value bytes (see [`RaftKvNode::linearizable_scan_capped`]), and
    /// the fan-out stops at the first tablet that leaves the running total
    /// above the cap. A returned total `> max_bytes` therefore means "the
    /// range may not be exhausted": the caller resumes after the last key
    /// ([`scan_page_truncated`]). `None` is the uncapped `cp_scan`.
    #[allow(clippy::too_many_arguments)] // one scan's full shape plus the cap
    pub(crate) async fn cp_scan_page(
        &self,
        table: &str,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        limit: Option<usize>,
        reverse: bool,
        consistency: ReadConsistency,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        // The table's tablets overlapping [start, end), in token (range.start) order.
        // `end == None` is unbounded above (a whole-table scan).
        //
        // `effective_metadata()`, not `self.control.metadata_cached()`
        // directly (ADR 0035 PR5 staleness-audit fix): the latter is
        // permanently empty on a control-plane-follower-less growth node
        // (ADR 0030), which would silently compute zero overlapping ranges
        // and make `cp_scan` return an empty result forever on such a
        // node — the exact staleness class `cp_put`/`cp_get`/`cp_batch_write`'s
        // `has_table_tablet` gate already guards against, just missed here.
        let mut ranges: Vec<KeyRange> = self
            .effective_metadata()
            .tablets_for_table(table)
            // ADR 0050: a `Building` split child overlaps its still-serving
            // parent — scanning both would double-serve (or serve a
            // half-copied engine's slice of) the overlap.
            .filter(|(_, t)| t.is_routable())
            .map(|(_, t)| t.range.clone())
            .filter(|r| {
                // [r.start, r.end) overlaps [start, end), each upper bound optional.
                end.as_deref().is_none_or(|e| r.start.as_slice() < e)
                    && r.end.as_deref().is_none_or(|re| start.as_slice() < re)
            })
            .collect();
        ranges.sort();
        // Descending: visit the overlapping tablets highest-token-first too,
        // so `limit` fills from the top of the whole scanned span rather than
        // from the top of merely its lowest tablet.
        if reverse {
            ranges.reverse();
        }
        let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for r in ranges {
            if let Some(l) = limit
                && out.len() >= l
            {
                break;
            }
            // Clip the scan window to this tablet's sub-range; the exclusive upper
            // bound is the lesser of the tablet's end and the scan's end (None = ∞).
            let sub_start = start.clone().max(r.start);
            let sub_end: Option<Vec<u8>> = match (r.end, &end) {
                (None, e) => e.clone(),
                (Some(re), None) => Some(re),
                (Some(re), Some(e)) => Some(re.min(e.clone())),
            };
            if let Some(se) = &sub_end
                && sub_start.as_slice() >= se.as_slice()
            {
                continue;
            }
            let remaining = limit.map(|l| l - out.len());
            out.extend(
                self.cp_scan_one(
                    table,
                    sub_start,
                    sub_end,
                    remaining,
                    reverse,
                    consistency,
                    max_bytes,
                )
                .await?,
            );
            // A tablet that stopped on the byte cap leaves the total above
            // it; never move on to the next tablet then, or the rest of
            // this one would be skipped.
            if max_bytes.is_some_and(|m| scan_page_bytes(&out) > m) {
                break;
            }
        }
        if let Some(l) = limit {
            out.truncate(l);
        }
        Ok(out)
    }

    /// Scan a single tablet's sub-range on its group leader (the body the fan-out
    /// [`cp_scan`](Self::cp_scan) calls per overlapping tablet). `start` resolves to
    /// exactly one tablet of `table`, so it routes/forwards like any other CP op.
    /// `end == None` is unbounded above (the last tablet of a whole-table scan).
    #[allow(clippy::too_many_arguments)] // one tablet's scan page, plus consistency and the cap
    async fn cp_scan_one(
        &self,
        table: &str,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        limit: Option<usize>,
        reverse: bool,
        consistency: ReadConsistency,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        // ADR 0055: the cheap path, per tablet — a fan-out falls back only
        // for the sub-ranges no replica could serve, never wholesale.
        //
        // ADR 0065 §2: a throttle refusal (`Err`) is never folded into the
        // "not served cheaply" fallback — see `cp_read`'s identical note.
        if consistency.is_eventual() {
            match self
                .cp_scan_one_eventual(table, &start, end.as_deref(), limit, reverse, max_bytes)
                .await
            {
                Ok(Some(p)) => return Ok(p),
                Err(e) => return Err(e),
                Ok(None) => {}
            }
        }
        // ADR 0080 2c: one slot on this tablet for the request's whole park.
        let _group = self.group_permit(table, &start)?;
        let deadline = self.env.now().saturating_add(CLIENT_TIMEOUT);
        loop {
            let err = match self.cp_route(table, &start, deadline).await {
                CpRoute::Local(leader) => {
                    // ADR 0065 §2/§3: one check per tablet actually
                    // visited — this is that tablet's own leader-local
                    // scan.
                    let tablet = self.tablet_for(table, &start);
                    let precharge = match tablet {
                        // A throttle refusal is terminal here (never
                        // `"; retry"`-suffixed) — surface it immediately
                        // rather than looping.
                        Some(t) => match self.throttle_precharge_read(table, t, true) {
                            Ok(p) => p,
                            Err(e) => return Err(e),
                        },
                        None => None,
                    };
                    match Self::cp_scan_local(
                        &leader,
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
                            return Ok(p);
                        }
                        Err(e) => e,
                    }
                }
                CpRoute::Forward(addr, hinted) => {
                    let request = ClientRequest::Scan {
                        start: start.clone(),
                        end: end.clone(),
                        limit,
                        reverse,
                        table: table.to_owned(),
                        stale: false,
                        max_bytes,
                    };
                    match self
                        .cp_forward(table, &start, addr, hinted, request, deadline)
                        .await
                    {
                        ClientResponse::Pairs(p) => return Ok(p),
                        ClientResponse::Error(e) => e,
                        other => {
                            return Err(format!(
                                "unexpected reply to forwarded CP scan: {other:?}"
                            ));
                        }
                    }
                }
                CpRoute::None => return Err(self.no_leader_message(table, &start)),
            };
            if !decide::read_should_retry(&err) || self.env.now() >= deadline {
                return Err(err);
            }
            self.env.sleep(SCHEMA_POLL_INTERVAL).await;
            // Issue #994: re-check the deadline immediately after the
            // sleep, before looping back to a fresh attempt. Without this,
            // the final iteration can start a fresh cp_route/cp_forward
            // attempt with effectively zero time left, and that attempt's
            // own generic "budget exhausted" error then overwrites this
            // iteration's actually-informative one (e.g. a frozen-tablet
            // refusal) the next time the loop-top check runs.
            if self.env.now() >= deadline {
                return Err(err);
            }
        }
    }

    /// Linearizable CP range scan of one of `table`'s non-base row-kind
    /// scopes over `[start, end)` (ADR 0041 §3/§5) — the LSI `Query` read
    /// primitive. **Not** a per-table fan-out like [`cp_scan`](Self::cp_scan):
    /// an LSI query is scoped to one base partition, which is one tablet by
    /// construction (the same tablet the base row itself lives on), so
    /// `start` and `end` must resolve to that same tablet — checked here
    /// rather than assumed, mirroring [`cp_kind_write`](Self::cp_kind_write)'s
    /// cross-tablet guard: silently scanning only the first tablet's share of
    /// a straddling range would be a silent partial read. `limit` is pushed
    /// down to [`cp_scan_kind_one`](Self::cp_scan_kind_one) — the LSI `Query`
    /// pagination primitive (`animusd::dynamo`'s bounded, windowed
    /// `paginated_kind_examine_one`) now pages the same way a base/GSI
    /// `Query` does, rather than the `None`-always gap this used to have.
    #[allow(clippy::too_many_arguments)] // one kind-scoped Query's full shape
    #[cfg_attr(
        not(test),
        allow(
            dead_code,
            reason = "the uncapped form: production callers use the `_page` form with the serving-side byte cap; tests drive this one"
        )
    )]
    pub(crate) async fn cp_scan_kind(
        &self,
        table: &str,
        kind: u8,
        start: Vec<u8>,
        end: Vec<u8>,
        limit: Option<usize>,
        reverse: bool,
        consistency: ReadConsistency,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        self.cp_scan_kind_page(table, kind, start, end, limit, reverse, consistency, None)
            .await
    }

    /// [`cp_scan_kind`](Self::cp_scan_kind) with the serving-side byte cap
    /// (see [`cp_scan_page`](Self::cp_scan_page)).
    #[allow(clippy::too_many_arguments)] // one kind-scoped Query's full shape plus the cap
    pub(crate) async fn cp_scan_kind_page(
        &self,
        table: &str,
        kind: u8,
        start: Vec<u8>,
        end: Vec<u8>,
        limit: Option<usize>,
        reverse: bool,
        consistency: ReadConsistency,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let start_tablet = self
            .tablet_for(table, &start)
            .ok_or_else(|| format!("no tablet owns the kind-scan start of table `{table}`"))?;
        if self.tablet_for(table, &end) != Some(start_tablet) {
            return Err(format!(
                "kind-scan range of table `{table}` spans more than one tablet; \
                 an LSI query is scoped to one partition"
            ));
        }
        self.cp_scan_kind_one(
            table,
            kind,
            start,
            Some(end),
            limit,
            reverse,
            consistency,
            max_bytes,
        )
        .await
    }

    /// A **table-wide fan-out** of the kind-scoped scan (ADR 0041 §5) — the
    /// LSI `Scan` read primitive. Unlike [`cp_scan_kind`](Self::cp_scan_kind)'s
    /// single-tablet routing (an LSI `Query` is scoped to one base partition,
    /// hence one tablet by construction), a table-wide `Scan` against an LSI
    /// sweeps every tablet of `table`'s own ring in token order — mirroring
    /// [`cp_scan`](Self::cp_scan)'s per-table fan-out exactly, but scanning
    /// each overlapping tablet's `kind`-scoped scope instead of its base
    /// scope. `end == None` is unbounded above (a whole-table scan); the one
    /// tablet whose *own* metadata range end is also `None` (an unsplit or
    /// not-yet-split tail tablet) is asked to scan `[sub_start, None)` too —
    /// no finite byte string can bound a kind scope's logical keyspace in
    /// general (see [`RaftKvNode::linearizable_scan_kind`]'s doc), so that
    /// bound is derived inside the primitive itself, not computed here.
    #[allow(clippy::too_many_arguments)] // one tablet's scan page, plus consistency and the byte cap
    pub(crate) async fn cp_scan_kind_table(
        &self,
        table: &str,
        kind: u8,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        limit: Option<usize>,
        consistency: ReadConsistency,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        // The table's tablets overlapping [start, end), in token order — the
        // identical range math `cp_scan` uses (see that method's doc for the
        // `effective_metadata()` staleness-audit rationale, which applies
        // here unchanged).
        let mut ranges: Vec<KeyRange> = self
            .effective_metadata()
            .tablets_for_table(table)
            // ADR 0050: skip `Building` children (see `cp_scan`'s own filter).
            .filter(|(_, t)| t.is_routable())
            .map(|(_, t)| t.range.clone())
            .filter(|r| {
                end.as_deref().is_none_or(|e| r.start.as_slice() < e)
                    && r.end.as_deref().is_none_or(|re| start.as_slice() < re)
            })
            .collect();
        ranges.sort();
        let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        for r in ranges {
            if let Some(l) = limit
                && out.len() >= l
            {
                break;
            }
            let sub_start = start.clone().max(r.start);
            let sub_end: Option<Vec<u8>> = match (r.end, &end) {
                (None, e) => e.clone(),
                (Some(re), None) => Some(re),
                (Some(re), Some(e)) => Some(re.min(e.clone())),
            };
            if let Some(se) = &sub_end
                && sub_start.as_slice() >= se.as_slice()
            {
                continue;
            }
            // Per-tablet cap (ADR 0041 §5 as-built) — the identical
            // `remaining` math `cp_scan` applies across its own tablets: how
            // many more rows this table-wide fan-out still needs after what
            // prior tablets already contributed. Threaded into the
            // `KindScan` request so a tablet with far more matching rows
            // than `remaining` doesn't ship its whole sub-range over the
            // wire only to be truncated here — this is still **not
            // pushdown** (`StorageEngine::scan` has no limit of its own; see
            // `RaftKvNode::local_scan_kind`'s doc), just a smaller reply and
            // less coordinator-side memory.
            let remaining = limit.map(|l| l - out.len());
            out.extend(
                self.cp_scan_kind_one(
                    table,
                    kind,
                    sub_start,
                    sub_end,
                    remaining,
                    false,
                    consistency,
                    max_bytes,
                )
                .await?,
            );
            if max_bytes.is_some_and(|m| scan_page_bytes(&out) > m) {
                break;
            }
        }
        if let Some(l) = limit {
            out.truncate(l);
        }
        Ok(out)
    }

    /// Scan a single tablet's kind-scoped sub-range on its group leader (the
    /// body both [`cp_scan_kind`](Self::cp_scan_kind) and
    /// [`cp_scan_kind_table`](Self::cp_scan_kind_table) call). `start`
    /// resolves to exactly one tablet of `table`, so it routes/forwards like
    /// any other CP op. `end == None` is unbounded above. `limit` is a
    /// **per-tablet cap, not pushdown** (see `RaftKvNode::local_scan_kind`'s
    /// doc) — [`cp_scan_kind`](Self::cp_scan_kind) always passes `None` (an
    /// LSI `Query` has no `Limit`, ADR 0041); only
    /// [`cp_scan_kind_table`](Self::cp_scan_kind_table) passes a real value.
    #[allow(clippy::too_many_arguments)] // one tablet's kind-scoped page, plus consistency
    async fn cp_scan_kind_one(
        &self,
        table: &str,
        kind: u8,
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        limit: Option<usize>,
        reverse: bool,
        consistency: ReadConsistency,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        // ADR 0055/0065, per tablet — see `cp_scan_one`'s identical arm.
        if consistency.is_eventual() {
            match self
                .cp_scan_kind_one_eventual(
                    table,
                    kind,
                    &start,
                    end.as_deref(),
                    limit,
                    reverse,
                    max_bytes,
                )
                .await
            {
                Ok(Some(p)) => return Ok(p),
                Err(e) => return Err(e),
                Ok(None) => {}
            }
        }
        // ADR 0080 2c: one slot on this tablet for the request's whole park.
        let _group = self.group_permit(table, &start)?;
        let deadline = self.env.now().saturating_add(CLIENT_TIMEOUT);
        loop {
            let err = match self.cp_route(table, &start, deadline).await {
                CpRoute::Local(leader) => {
                    // ADR 0065 §2/§3 — see `cp_scan_one`'s identical arm.
                    let precharge = match self.tablet_for(table, &start) {
                        Some(t) => match self.throttle_precharge_read(table, t, true) {
                            Ok(p) => p,
                            Err(e) => return Err(e),
                        },
                        None => None,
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
                            return Ok(p);
                        }
                        Err(e) => e,
                    }
                }
                CpRoute::Forward(addr, hinted) => {
                    let request = ClientRequest::KindScan {
                        table: table.to_owned(),
                        kind,
                        start: start.clone(),
                        end: end.clone(),
                        limit,
                        reverse,
                        stale: false,
                        max_bytes,
                    };
                    match self
                        .cp_forward(table, &start, addr, hinted, request, deadline)
                        .await
                    {
                        ClientResponse::Pairs(p) => return Ok(p),
                        ClientResponse::Error(e) => e,
                        other => {
                            return Err(format!(
                                "unexpected reply to forwarded CP kind scan: {other:?}"
                            ));
                        }
                    }
                }
                CpRoute::None => return Err(self.no_leader_message(table, &start)),
            };
            if !decide::read_should_retry(&err) || self.env.now() >= deadline {
                return Err(err);
            }
            self.env.sleep(SCHEMA_POLL_INTERVAL).await;
            // Issue #994: re-check the deadline immediately after the
            // sleep, before looping back to a fresh attempt. Without this,
            // the final iteration can start a fresh cp_route/cp_forward
            // attempt with effectively zero time left, and that attempt's
            // own generic "budget exhausted" error then overwrites this
            // iteration's actually-informative one (e.g. a frozen-tablet
            // refusal) the next time the loop-top check runs.
            if self.env.now() >= deadline {
                return Err(err);
            }
        }
    }

    /// Serve a linearizable **kind-scoped scan** on a known-leader local
    /// handle, enforcing the read-side scope pre-check (ADR 0033) — the
    /// kind-scan dual of [`cp_scan_local`](Self::cp_scan_local): a scope that
    /// has not yet caught up to the metadata-derived request window (a
    /// split's narrow in flight) would otherwise silently truncate the
    /// results rather than error. `end == None` is unbounded above; `limit`
    /// is a **per-tablet cap, not pushdown** (see
    /// `RaftKvNode::local_scan_kind`'s doc).
    pub(crate) async fn cp_scan_kind_local(
        leader: &CpGroup<E>,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, String> {
        let requested = KeyRange::new(start.to_vec(), end.map(<[u8]>::to_vec));
        if !leader.scope_range().contains_range(&requested) {
            return Err(format!(
                "scan window {requested:?} outside tablet's current range (stale routing, likely a split crossover); retry"
            ));
        }
        let served = if let Some(m) = max_bytes {
            leader
                .linearizable_scan_kind_capped(kind, start, end, limit, reverse, m)
                .await
        } else if reverse {
            leader
                .linearizable_scan_kind_rev(kind, start, end, limit)
                .await
        } else {
            leader.linearizable_scan_kind(kind, start, end, limit).await
        };
        match served {
            Some(p) => Ok(p),
            None => Err("CP group leader moved; retry".into()),
        }
    }

    /// Route a CP-mode **read** for the plain client API (returns a wire
    /// [`ClientResponse`]). Thin adapter over [`cp_read`](Self::cp_read).
    pub(crate) async fn cp_get(&self, table: &str, key: Vec<u8>, stale: bool) -> ClientResponse {
        // A table with no tablet has no data (ADR 0023) — absent, no routing wait.
        // `effective_metadata` (not `metadata_cached()` directly): on a growth
        // node (ADR 0030) the local raft never reflects a table created
        // before it existed.
        if !self.effective_metadata().has_table_tablet(table) {
            return ClientResponse::Value(None);
        }
        match self
            .cp_read(table, key, ReadConsistency::from_consistent_read(!stale))
            .await
        {
            Ok(v) => ClientResponse::Value(v),
            Err(e) => ClientResponse::Error(e),
        }
    }
}
