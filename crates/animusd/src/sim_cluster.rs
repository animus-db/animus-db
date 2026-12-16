//! `SimCluster` (ADR 0061 rung D1, C-04 D1 step 2): a multi-node
//! `ClientCtx<SimEnv, SimRelayClient<SimEnv>>` fixture, generalizing
//! [`super::two_node_relay_tests`]'s hand-built two-node smoke to N nodes
//! with a real fault surface (crash/restart/partition/heal). One
//! `Simulator`, `nodes` node ids, a real **multi-voter** control
//! `RaftNode<SimEnv>` quorum (every node id is a voter — the
//! `animus-control/tests/control_raft.rs::cluster` shape, not the
//! single-voter/shared-`Arc` stand-in [`super::two_node_relay_tests`] used
//! for its own two-node smoke), a [`SimRelayClient<SimEnv>`] per node with
//! its relay server installed, and a `ClientCtx<SimEnv, SimRelayClient
//! <SimEnv>>` per node whose `client_route`/`intra_route` map **every**
//! node id to `NodeId::to_string()` up front (ADR 0061 rung C3d's address
//! convention) — a real cluster's routing tables grow as nodes join
//! (ADR 0030/0032), but this fixture's whole node set is known at
//! construction, so pre-populating once is both simpler and sufficient for
//! every scenario D1 needs.
//!
//! In-crate `#[cfg(test)] mod`, exactly like its two siblings above (`lib.rs`'s
//! own top-of-file doc on `ClientCtx`'s private fields explains why: no
//! external `tests/*.rs` file can construct one without widening
//! visibility this rung does not need to widen).
//!
//! # Design choices (read before extending)
//!
//! - **Tablets are hosted by a real per-node `animus_cp_data::host::
//!   Reconciler` (ADR 0061 rung D4 PR 1, closing issue #715 — see "Updated
//!   since D3" below for the full account of what this replaced).**
//!   [`SimCluster::new`] builds one `Reconciler<SimEnv, MemoryEngine>` per
//!   node (its own `MemoryTabletEngines` registry, `on_host`/`on_teardown`
//!   hooks mirroring hosting changes into that node's `ClusterEdgeState` —
//!   the identical read-only-mirror discipline `animusd`'s own production
//!   node assembly uses) and spawns a driving loop
//!   ([`spawn_reconciler_loop`]) that ticks it whenever `Metadata` changes.
//!   [`SimCluster::create_table_with_replication`] (the hand-hosted bypass)
//!   and a wire-issued `CreateTable` (`dynamo::dispatch_table_op` →
//!   `ClientCtx::provision_tablet`) both provision a tablet the identical
//!   way now — `CreateTableSchema`/`CreateTablet` plus a `SetTabletPolicy`
//!   — and are discovered/hosted/reconfigured/released by the SAME
//!   reconciler loop, purely off `Tablet.replicas.contains(&base_id)`
//!   (`host.rs`'s own hosting predicate). This is deliberately the real
//!   production mechanism (ADR 0031), not a stand-in — see
//!   `crates/animus-cp-data/tests/reconciler_corpus.rs`'s `Cluster`/
//!   `ClusterNode` for the harness shape this file's own per-node wiring
//!   mirrors.
//! - **DDL is a control-plane-Raft bypass, not `ClientCtx::propose_schema`.**
//!   Every table this fixture creates is seeded by proposing directly on
//!   whichever control `RaftNode` [`SimCluster::control_leader_index`]
//!   currently finds leading — never through a `ClientCtx` method — for the
//!   identical reason `simenv_client_ctx_tests`/`two_node_relay_tests`
//!   above bypass it. A genuine multi-voter control quorum reaching
//!   agreement on a `ProposeSchema` **relayed** through `ClientCtx` (rather
//!   than proposed directly on a `RaftNode` handle this test module holds)
//!   is still unexercised by this fixture — see the "What commit 3 needs"
//!   note in this crate's `CLAUDE.md` SimCluster section.
//! - **Restart is a true process restart, on `MemoryEngine` — but no
//!   longer a wipe.** [`SimCluster::restart`] mirrors `raftkv_
//!   linearizable.rs`'s own `StopRestart` nemesis: `Simulator::stop` (drops
//!   every task the node owns — its control `RaftNode` driver, every
//!   hosted `RaftKvNode` driver, its reconciler-loop task, its relay
//!   receive loop — durable disk aside) followed by fresh `RaftNode::
//!   start` and a fresh `Reconciler` on the same node id. **Since ADR
//!   0061 rung D4 PR 1, the fresh reconciler reuses the SAME
//!   `MemoryTabletEngines` handle this node was built with** — mirroring
//!   `reconciler_corpus.rs::Cluster::crash_restart`'s own "a durable
//!   engine (`LsmEngine` in production) survives a process crash" modeling
//!   — so a restarted node's own tablet data is **not** wiped any more (a
//!   deliberate behavior change from this fixture's pre-D4 restart, which
//!   always built a brand-new `MemoryEngine::new()`; see the ADR's
//!   matching amendment). Recovery either way is via ordinary peer
//!   catch-up / chunked `InstallSnapshot`, never local WAL replay — a
//!   caught-up engine just needs less of it. A durable (`LsmEngine`)
//!   `SimCluster` tier is a natural follow-on (mirroring `raftkv_
//!   linearizable.rs`'s own two-tier design) but is not built here.
//! - **What is still `ProdEnv`-only.** `SegmentStoreHandle`'s own `Cluster`
//!   variant (this fixture still uses an `Fs` placeholder there — nothing
//!   this fixture drives reads `ctx.segment_store`), and quiescence/
//!   heartbeat-batching/shared-WAL (the reconciler's own `enable_
//!   quiescence`/`enable_heartbeat_batching`/`enable_shared_wal` opt-ins
//!   are never called here, exactly as before this rung). **`ctx.
//!   backup_store` is NO LONGER a placeholder (ADR 0061 rung D4 PR 5)** —
//!   every node's own `BackupStoreHandle::S3` wraps a clone of one real,
//!   shared `SimSegmentStore` (see [`SimCluster::new`]'s own construction
//!   comment), and `animus_node::backup_janitor::backup_janitor_loop`
//!   runs on every node for real — see `sim_cluster_backup_janitor.rs`'s
//!   own module doc.
//!
//! # Updated since D1 (read this before trusting the bullets above at face
//! value)
//!
//! **ADR 0061 rung D3 PR 2a** closed the gap the "DDL is a control-plane-
//! Raft bypass" bullet above describes for `create_table_with_replication`
//! specifically (that bypass is still exactly how *this fixture's own*
//! hand-hosted tables are seeded — the bullet is accurate for that one
//! method) but is no longer true of `ClientCtx::propose_schema` in
//! general: [`ClusterEdgeState::control`] widened from a fixed
//! `Arc<Mutex<Vec<RaftNode<ProdEnv>>>>` to `Arc<Mutex<Vec<RaftNode<E>>>>`,
//! and [`SimCluster::new`] now calls `register_control` for every node —
//! `propose_schema`'s real leader-local fast path (and its non-leader
//! relay branch, now genuinely exercised for the first time rather than a
//! leader relaying `ProposeSchema` to itself and recursing to timeout)
//! both work under `SimEnv`. Reached today via `dynamo::create_table`/
//! `delete_table` (through `dynamo::dispatch_table_op`, `SimClusterHandle::
//! dynamo`'s own new DDL arm) — see `dynamo.rs`'s own doc.
//!
//! That same rung needed [`SimCluster::seed_members`] (populates
//! `Metadata::members` — `SimCluster::new` used to leave it permanently
//! empty) and a per-node `animus_control::node::heartbeat_loop` spawned in
//! both [`SimCluster::new`] and [`SimCluster::restart`] (a real,
//! previously-unreachable bug: a member seeded `Active` flipped back to
//! `Down` within `DETECT_TIMEOUT` with no heartbeat loop running — see
//! `docs/engineering-lessons.md`) to make wire DDL work at all, and a
//! minimal per-node watcher (`spawn_policy_tablet_host_loop`, since
//! deleted — see below) to host a wire-provisioned tablet, since this
//! fixture ran no reconciler at all at the time. That watcher's own
//! investigation found a real, deterministic gap (ADR 0061 rung D3 PR 2a's
//! own "reconciler-hazard" finding): it only ever *added* a replica newly
//! named in a tablet's `Metadata.tablets[t].replicas`, never tearing down
//! one a rebalance dropped — reachable with a plain `CreateTable` whenever
//! `node_count > MAX_REPLICATION_FACTOR` (3), genuinely split-brain-shaped.
//! `create_table_with_replication`'s own tablet-id minting also changed at
//! that rung — it used to keep its own fixture-local counter
//! (`next_tablet_id`, deleted), which could and did collide with
//! `Metadata::next_free_tablet_id()` (the wire path's own live allocator)
//! the moment a test used both paths in one cluster; it now reads that same
//! live allocator instead.
//!
//! **ADR 0061 rung D4 PR 1 (closing issue #715) deletes
//! `spawn_policy_tablet_host_loop` outright** and replaces it with the real
//! `animus_cp_data::host::Reconciler` (see the "Design choices" bullet
//! above) — `create_table_with_replication` no longer constructs a
//! `RaftKvNode` directly either; it provisions through `CreateTableSchema`/
//! `CreateTablet`/`SetTabletPolicy` and waits for the reconciler to host it,
//! exactly like a wire-created table. This closes the reconciler-hazard gap
//! structurally: the SAME mechanism that tears down a dropped replica in
//! production now runs under this fixture too, so `node_count >
//! MAX_REPLICATION_FACTOR` is no longer a hazard a `CreateTable` caller has
//! to avoid — see `sim_cluster_dynamo_table_ops.rs::
//! every_node_hosts_exactly_its_replica_set_after_rebalance` (the former
//! `reconciler_hazard_fires_deterministically_when_node_count_exceeds_
//! replication`, flipped from a characterization of the hazard to a
//! convergence proof it's closed). See `crates/animusd/CLAUDE.md`'s own D4
//! PR 1 entry and ADR 0061's matching 2026-09-07 amendment for the full
//! account of all of the above.
#![cfg_attr(
    not(test),
    allow(
        dead_code,
        reason = "the embedded build exposes a subset of this fixture through `EmbeddedCluster`; the rest is the SimCluster test tier's surface"
    )
)]

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use animus_cp_data::hlc::HlcTimestamp;
use animus_cp_data::{KIND_BASE, ResolveOutcome, StageOutcome, TxnId, TxnOutcome};
use animus_dynamo::AttributeValue;
use animus_env::{EnvExt, nid};
use animus_node::SimRelayClient;
// ADR 0061 rung D4 PR 4: the generic `RemoteControlClient<R>` — distinct
// from this crate's own `RemoteControlClient` (a `control_handle.rs` alias
// bound to `R = AnimusdRelayClient`, brought in by `super::*` and useless
// here) — is what [`SimCluster::grow`] installs on a growth node, bound to
// `R = SimRelayClient<SimEnv>` instead.
use animus_node::control_handle::RemoteControlClient as GenericRemoteControlClient;
use animus_sim::{NetConfig, SimEnv, SimSegmentStore, Simulator};

use super::*;
// ADR 0061 rung L, C-12 PR 2: per-node roles under `SimCluster`. Already
// production-shipped (`crates/animusd/CLAUDE.md`'s own "control/data role
// split" entry) — this fixture only consumes it, no widening needed.
use super::sim_cluster_lsm::{SimEngineBackend, SimLsmTabletFactory, SimReconciler, start_control};
use crate::config::NodeRole;

/// How long a single client op ([`SimCluster::put`]/`get`/`delete`/`scan`)
/// is driven before it's recorded as timed out. Generous: `CLIENT_TIMEOUT`
/// itself is 10s (the overall budget `forward_to_tablet_leader`'s own
/// hint-chasing loop and `cp_read`'s retry loop are bounded by), so this
/// covers one full such budget plus headroom for the surrounding
/// `spawn_task`/poll overhead — see `simenv_client_ctx_tests::
/// spawn_and_capture`'s own doc for why a generous, fixed budget (rather
/// than a tighter one tuned per call site) is the right shape here: a
/// multi-node fault scenario (a crashed leader, a partitioned minority)
/// can legitimately need the whole `CLIENT_TIMEOUT` window to either
/// converge or fail cleanly.
const OP_BUDGET: Duration = Duration::from_secs(12);

/// The cadence of every `SimCluster`-only periodic fallback tick: the
/// reconciler's own missed-`metadata_watch`-wake safety net
/// ([`RECONCILER_FALLBACK`]), and the always-on backup/segment/TTL/
/// index-backfill janitor loops' own poll interval (`SimCluster::new`/
/// `restart`'s spawn sites) — every one of these is a background loop that
/// exists *only* in this fixture (or, for the reconciler/TTL/backup/
/// segment/index-backfill janitors, is production infrastructure whose
/// *production* cadence is a completely separate, much coarser constant —
/// `RECONCILE_FALLBACK_INTERVAL`/`BACKUP_JANITOR_INTERVAL`/
/// `SEGMENT_JANITOR_INTERVAL`/`DEFAULT_TTL_SWEEP_INTERVAL`/
/// `INDEX_BACKFILL_LOOP_INTERVAL_MS`, none of which this constant touches).
///
/// **Must comfortably clear [`OP_BUDGET`] (12s virtual) several times per
/// op** — every scenario's own `run_for`/`put`/`get`/`dynamo`/`drive_*`
/// call burns a full `OP_BUDGET` window of virtual time regardless of how
/// quickly the awaited future itself resolves
/// (`spawn_and_capture`'s own doc), so this tick's real cost is measured
/// against how many times each of these loops fires inside ONE such
/// window, **times the node count**, not against how "responsive" it
/// feels judged against a single scenario in isolation.
///
/// **This constant's own value must be picked by measurement against
/// `ANIMUS_DYNAMO_WIRE_SEEDS=25` (the 25-seed corpus depth held in the
/// nightly `corpus-deep` tier — `crates/animusd/src/
/// sim_cluster_dynamo_corpus.rs`), never against this crate's own depth-1
/// `sim_cluster` lib tier alone.** Every rung that ever added one of these
/// loops (D4 PR 1's reconciler fallback; D4 PR 5's backup janitor; C-07
/// PR 5's segment janitor; C-09's TTL reaper; C-10's index backfill)
/// validated its own tick only at depth 1 (a handful of scenarios, ~seconds
/// each) — reasonable in isolation, but each rung's own cost, compounded
/// across five rungs and up to `MAX_REPLICATION_FACTOR`-plus-growth-node
/// nodes, went unnoticed until it pushed the 25-seed nightly tier from its
/// ADR 0061 rung D2 PR 2 baseline (~601s) to a 30-minute CI timeout
/// (2026-09-09, 181/200 scenarios complete when it fired — see
/// `docs/engineering-lessons.md`'s matching entry: a background loop's own
/// cheap-when-idle self-assessment is per-loop, not per-fixture, and the
/// tier to measure a NEW always-on `SimCluster` loop's added cost against
/// is `ANIMUS_DYNAMO_WIRE_SEEDS=25`'s wall time, not this crate's own
/// depth-1 default). One shared constant — rather than five independently
/// "reasonable-looking" 200ms ones — is what makes that total cost
/// auditable in one place: change this one value, and the aggregate cost
/// of every always-on loop this fixture spawns moves with it.
const SIM_FALLBACK_TICK: Duration = Duration::from_millis(1000);

/// The poll granularity [`SimCluster::spawn_and_capture_fast`] steps
/// virtual time in while waiting for its future to resolve — small enough
/// that a genuinely fast op (the overwhelming common case: no fault
/// active, one small write/read) is detected and returned well before any
/// meaningful amount of control-plane heartbeat traffic accumulates
/// (`RaftCore::heartbeat_interval` = 50ms, `animus-control/src/raft.rs`),
/// large enough that a call which genuinely needs the whole `OP_BUDGET`
/// (a real timeout) doesn't pay excessive polling-loop overhead getting
/// there (`OP_BUDGET / SPAWN_CAPTURE_FAST_STEP` = 120 iterations, worst
/// case).
const SPAWN_CAPTURE_FAST_STEP: Duration = Duration::from_millis(100);

/// The fallback poll interval each node's own [`spawn_reconciler_loop`]
/// falls back to when no `metadata_watch()` wake fires — mirrors
/// `animusd::RECONCILE_FALLBACK_INTERVAL`'s event-driven-with-fallback
/// shape (that constant is 500ms in production), shorter here since
/// `SimEnv` virtual time costs nothing and a caller's own convergence
/// polls (`SimCluster::poll_until`, 50-100ms steps) still want the
/// reconciler to react promptly on the rare tick a real commit's own wake
/// is somehow missed. **Deliberately not as short as `poll_until`'s own
/// step** (an earlier draft used 50ms): every real hosting/reconfigure
/// decision is driven by `metadata_watch()`'s own wake, which resolves in
/// near-zero virtual time on an actual commit regardless of this value —
/// this constant only bounds the missed-wake safety net, and a long-
/// running scenario (the corpus's own multi-second `SETTLE`/fault-window/
/// `DRAIN`) pays for every fallback tick whether or not anything changed.
/// A first draft at 50ms measured ~3s/scenario in `sim_cluster_corpus.rs`
/// at `ANIMUS_SIMCLUSTER_SEEDS=3` (vs. ~1.75s/scenario pre-D4-PR-1); 200ms
/// cut that back down with no change in which scenario passes — still
/// 2.5x more responsive than production's own fallback. **Now an alias of
/// [`SIM_FALLBACK_TICK`] (2026-09-09)**, not an independently-chosen value
/// — see that constant's own doc for why every one of this fixture's
/// always-on fallback ticks now shares one cadence, picked by measurement
/// against the 25-seed nightly corpus rather than this file's own depth-1
/// default.
const RECONCILER_FALLBACK: Duration = SIM_FALLBACK_TICK;

/// Bounded retry budget for [`SimCluster::drive_stream_seal`]'s own
/// `seal_now` exhaustion loop, mirroring `index_drain::
/// SPLIT_DRIVER_SEAL_RETRIES` (private to that module, so not reused
/// directly) — a losing `seal_now` call races a dueling seal for the same
/// `(tablet, next_epoch)` slot (`index_drain::is_retryable_elsewhere`'s own
/// doc) and is worth a bounded number of in-place retries rather than an
/// unconditional loop with no wall-clock deadline to fall back on.
const STREAM_SEAL_RETRIES: u32 = 5;

/// [`SimCluster::new`]'s own default segment-janitor retention window (ADR
/// 0061 rung G, C-07 PR 5) — generous enough that no scenario's own virtual-
/// time budget crosses it by accident (every scenario's own `run_for`/`put`/
/// `get`/`dynamo` calls together stay comfortably under an hour of virtual
/// time), so a caller that never asks for a shorter one gets, in effect,
/// "the janitor's retention phase never fires." A scenario that DOES want
/// retention to actually elapse (this rung's own `sim_cluster_stream_
/// janitor.rs` expiry/repair/metrics scenarios) calls [`SimCluster::
/// new_with_segment_janitor_retention`] instead, mirroring `create_table`/
/// `create_table_with_replication`'s own "default constructor + a sibling
/// exposing one more knob" shape — not a live setter, since the loop's own
/// `retention: Duration` parameter is captured by value at spawn time
/// (identical to production's own `segment_janitor_loop` signature, which
/// this rung's own widening deliberately left byte-identical), so changing
/// it after the fact would mean spawning a second, concurrent loop rather
/// than reconfiguring the first one.
const DEFAULT_SIM_SEGMENT_JANITOR_RETENTION: Duration = Duration::from_secs(3600);

/// The TTL reaper's own sim sweep interval (ADR 0061 rung I, C-09 PR 2) —
/// mirrors the segment janitor's (`DEFAULT_SIM_SEGMENT_JANITOR_RETENTION`'s
/// neighbor, `segment_janitor_loop`) and backup janitor's own hardcoded
/// 200ms `SimCluster` interval exactly (D4 PR 5, C-07 PR 5): the reaper
/// (`animus_node::ttl_reaper::ttl_reaper_loop`) is spawned unconditionally,
/// always-on, on every node, its own leader gate (`TtlScanHost::
/// led_tablets`) already making a non-leading node's own tick a cheap idle
/// scan-nothing sleep — no reason to gate spawning it behind an opt-in the
/// way `auto_split_loop`'s `set_auto_split_thresholds` is. Unlike the
/// segment janitor's retention window, this has no per-scenario override —
/// the reaper's own interval is not something a scenario needs to widen to
/// avoid a premature reap (a scenario that must assert an *intermediate*
/// pre-sweep state instead calls [`SimCluster::drive_ttl_sweep`], never
/// waits out this cadence). **Now an alias of [`SIM_FALLBACK_TICK`]
/// (2026-09-09)**, not an independently-chosen 200ms value — see that
/// constant's own doc for why.
const SIM_TTL_SWEEP_INTERVAL: Duration = SIM_FALLBACK_TICK;

/// ADR 0079 step 7: the density knobs a `SimCluster` node assembles with, for
/// the C-17 scale cells that measure the awake cap and the background pools.
/// `SimCluster` has no constructor parameter for them (it has nine
/// constructors and six reconciler build sites, restarts included), so a cell
/// installs them for the current thread with [`SimDensity::install`] before it
/// builds its cluster; the returned guard removes them. Every other cluster
/// runs with both layers off, as before.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SimDensity {
    /// `--cores` (never autodetected).
    pub(crate) cores: usize,
    /// `--awake-max-per-core`.
    pub(crate) awake_max_per_core: usize,
    /// The background pool sizes (`BudgetSizes::resolve(None, None, None, None,
    /// Some(cores))` is the production default for `cores`).
    pub(crate) sizes: animus_cp_data::background_budget::BudgetSizes,
}

thread_local! {
    static SIM_DENSITY: std::cell::Cell<Option<SimDensity>> =
        const { std::cell::Cell::new(None) };
}

/// Removes the thread's [`SimDensity`] when dropped.
pub(crate) struct SimDensityGuard(());

impl Drop for SimDensityGuard {
    fn drop(&mut self) {
        SIM_DENSITY.with(|d| d.set(None));
    }
}

impl SimDensity {
    /// Install `self` for every node this thread's `SimCluster` builds from now
    /// on, until the guard drops.
    pub(crate) fn install(self) -> SimDensityGuard {
        SIM_DENSITY.with(|d| d.set(Some(self)));
        SimDensityGuard(())
    }

    fn current() -> Option<SimDensity> {
        SIM_DENSITY.with(std::cell::Cell::get)
    }
}

/// ADR 0080: the overload knobs a `SimCluster` node assembles with (the propose
/// bound's limits and the `QueuedBytes` budget), installed per thread exactly
/// like [`SimDensity`]. Every other cluster runs with the propose bound off.
#[derive(Clone, Copy, Debug)]
pub(crate) struct SimOverload {
    /// The per-group propose-backlog limits (`BacklogLimits::off()` = unbounded).
    pub(crate) backlog: animus_cp_data::admission::BacklogLimits,
    /// The node `QueuedBytes` budget in bytes (`0` = unlimited).
    pub(crate) budget: u64,
    /// The leaderless fast-fail wait (ADR 0080 2b). A very large value is the
    /// "fast-fail off" negative control.
    pub(crate) leaderless_wait: Duration,
    /// The per-group in-flight cap at the edge (ADR 0080 2c; `0` = off).
    pub(crate) group_inflight_max: usize,
}

impl SimOverload {
    /// The production defaults for the edge knobs, with the propose bound as
    /// given.
    pub(crate) fn with_backlog(
        backlog: animus_cp_data::admission::BacklogLimits,
        budget: u64,
    ) -> Self {
        let d = crate::config::ResolvedLimits::default();
        Self {
            backlog,
            budget,
            leaderless_wait: d.leaderless_wait,
            group_inflight_max: d.group_inflight_max,
        }
    }

    /// The `OverloadState` a `SimCluster` node's `ClientCtx` carries: the
    /// installed knobs on top of the production defaults, or plain defaults.
    pub(crate) fn state() -> crate::overload::OverloadState {
        let mut limits = crate::config::ResolvedLimits::default();
        if let Some(o) = Self::current() {
            limits.leaderless_wait = o.leaderless_wait;
            limits.group_inflight_max = o.group_inflight_max;
        }
        crate::overload::OverloadState::new(limits, animus_env::MetricsHandle::recording())
    }
}

thread_local! {
    static SIM_OVERLOAD: std::cell::Cell<Option<SimOverload>> =
        const { std::cell::Cell::new(None) };
}

/// Removes the thread's [`SimOverload`] when dropped.
pub(crate) struct SimOverloadGuard(());

impl Drop for SimOverloadGuard {
    fn drop(&mut self) {
        SIM_OVERLOAD.with(|d| d.set(None));
    }
}

impl SimOverload {
    /// Install `self` for every node this thread's `SimCluster` builds from now
    /// on, until the guard drops.
    pub(crate) fn install(self) -> SimOverloadGuard {
        SIM_OVERLOAD.with(|d| d.set(Some(self)));
        SimOverloadGuard(())
    }

    fn current() -> Option<SimOverload> {
        SIM_OVERLOAD.with(std::cell::Cell::get)
    }
}

/// The split-pool handle a node's `DataRole` carries (`ClientCtx::
/// trigger_split` takes a permit from it), when a [`SimDensity`] is installed.
/// Its own `BackgroundBudget` (not the reconciler's): the pools are separate
/// per-pool state, so only the split pool of this one records.
fn sim_split_permits(env: &SimEnv) -> Option<animus_cp_data::background_budget::SplitPermits> {
    let d = SimDensity::current()?;
    let budget = animus_cp_data::background_budget::BackgroundBudget::new(d.sizes, env.metrics());
    Some(animus_cp_data::background_budget::SplitPermits::new(budget))
}

/// Build a fresh per-node `Reconciler<SimEnv, MemoryEngine>` (ADR 0061 rung
/// D4 PR 1) — mirrors `animusd`'s own production node assembly exactly
/// (`BoundNode::start_with`'s `on_host`/`on_teardown` closures): a fresh
/// hosting/re-registered-after-a-timed-out-teardown mirrors into `edge`'s
/// own routing registry, and a teardown unregisters from it — `Reconciler`
/// stays the single writer of "does this node host tablet T," `edge`'s own
/// `raftkv` map a read-only mirror of it, exactly like production.
fn build_reconciler(
    env: SimEnv,
    engines: MemoryTabletEngines,
    backend: SimEngineBackend,
    node_id: NodeId,
    edge: ClusterEdgeState<SimEnv>,
) -> SimReconciler {
    let host_edge = edge.clone();
    let teardown_edge = edge.clone();
    let base_id = node_id.clone();
    let density = SimDensity::current();
    // ADR 0078 sections 1 and 2 at their defaults, as production's node
    // assembly installs them (`--campaign-max-inflight 32`,
    // `--lag-stretch-max 4`).
    let backpressure = super::node_election_backpressure(
        &env,
        animus_cp_data::campaign_governor::DEFAULT_CAMPAIGN_MAX_INFLIGHT,
        animus_cp_data::load_monitor::DEFAULT_LAG_STRETCH_MAX_X,
        // ADR 0079 layer 2: the awake cap is off (no `--cores`), as on any
        // node that does not configure a core count, unless the C-17 scale
        // cell installed a [`SimDensity`].
        density.and_then(|d| {
            animus_cp_data::awake_admission::resolve_awake_max(Some(d.cores), d.awake_max_per_core)
        }),
        // ADR 0079 layer 3: every background pool off in the simulated cluster,
        // unless the cell installed a [`SimDensity`] (the reconciler-held
        // snapshot send/receive and catch-up pools).
        density.map(|d| {
            animus_cp_data::background_budget::BackgroundBudget::new(d.sizes, env.metrics())
        }),
        // ADR 0080: the propose bound is off in the simulated cluster unless a
        // cell installs one (`SimOverload`).
        SimOverload::current().map(|o| {
            animus_cp_data::admission::NodeAdmission::new(
                o.backlog,
                animus_env::QueuedBytes::new(o.budget),
                env.metrics(),
            )
        }),
    );
    let mut reconciler = if backend == SimEngineBackend::Lsm {
        let factory = SimLsmTabletFactory::new(env.clone());
        SimReconciler::Lsm(Reconciler::new(
            env,
            factory,
            node_id,
            move |tablet, node: &RaftKvNode<SimEnv, LsmEngine<SimEnv>>| {
                host_edge.register_raftkv(tablet, CpGroup::Lsm(node.clone()));
            },
            move |tablet| {
                teardown_edge.unregister_raftkv(tablet, base_id.clone());
            },
        ))
    } else {
        SimReconciler::Mem(Reconciler::new(
            env,
            engines,
            node_id,
            move |tablet, node: &RaftKvNode<SimEnv, MemoryEngine>| {
                host_edge.register_raftkv(tablet, CpGroup::Mem(node.clone()));
            },
            move |tablet| {
                teardown_edge.unregister_raftkv(tablet, base_id.clone());
            },
        ))
    };
    // ADR 0073 Phase 2 (P2-C): the same injection production's node assembly
    // makes, so the sim exercises the control-fed handle on every hosted
    // group.
    reconciler.set_cluster_features(edge.version().features.clone());
    // ADR 0078 section 3: staggered hosting is on by default (the ADR's
    // defaults, as in production); the gauge feeds `/admin/health`.
    reconciler.set_ramp_gauge(edge.hosting_ramp());
    reconciler.set_election_backpressure(backpressure);
    reconciler
}

thread_local! {
    /// Test-only negative-control switch (`sim_cluster_mrsc`): while set, every
    /// node's reconciler loop feeds an EMPTY preferred-leader map, so the
    /// preferred-leader step has nothing to act on. `SimEnv` runs on the
    /// calling thread, so a thread-local scopes it to one test.
    static PREFERRED_LEADER_DISABLED: std::cell::Cell<bool> = const { std::cell::Cell::new(false) };
}

/// Switch the preferred-leader step off (`true`) or back on for this test's
/// cluster (see [`PREFERRED_LEADER_DISABLED`]).
pub(crate) fn set_preferred_leader_disabled(disabled: bool) {
    PREFERRED_LEADER_DISABLED.with(|c| c.set(disabled));
}

fn preferred_leader_disabled() -> bool {
    PREFERRED_LEADER_DISABLED.with(std::cell::Cell::get)
}

/// Drive `reconciler`'s per-tick lifecycle on `ctx`'s own node — this
/// fixture's ONE tablet-hosting path since ADR 0061 rung D4 PR 1 (closing
/// issue #715, see the module doc's own "Updated since D3" section),
/// mirroring `animusd::tablet_host_reconciler_loop`'s own event-driven-
/// with-fallback shape: race `ctx.control.metadata_watch().changed(..)`
/// against a fixed [`RECONCILER_FALLBACK`] sleep, coalesce to the freshest
/// observed index regardless of which arm woke the loop, then tick once.
///
/// Spawned as its own task, **never `block_on`'d** — see this crate's own
/// `CLAUDE.md` (and `animus-cp-data/CLAUDE.md`'s Tests section): a tick
/// whose planned action tears a group down internally polls `env.sleep()`
/// while waiting for the driver to stop, which only resolves while
/// `Simulator::run_for` is advancing virtual time from OUTSIDE this task —
/// exactly the shape every caller of this fixture already drives through
/// (`SimCluster::poll_until`/`run_for`/`spawn_and_capture`).
///
/// **No `fork_wake()` arm and no pre-recovery `last_applied() == 0`
/// guard**, unlike `animusd::tablet_host_reconciler_loop`: this fixture
/// never splits a tablet (no `SplitTablet` fork this arm would ever need
/// to notice sooner — see the module doc's own restart bullet), and
/// [`SimCluster::new`] already drives the control group's first election
/// to completion before any caller can reach this loop, so
/// `effective_metadata()` never reads as the pre-recovery empty default a
/// genuinely cold node's `ctx.control.last_applied() == 0` window guards
/// against in production.
fn spawn_reconciler_loop(ctx: SimNodeCtx, mut reconciler: SimReconciler) {
    // ADR 0077 phase 2: the mailbox the admin action reaches this loop by.
    let mut recovery_rx = ctx.edge.install_tablet_recovery();
    ctx.env.clone().spawn_task(async move {
        let watch = ctx.control.metadata_watch();
        let mut last_seen = watch.latest();
        loop {
            let env = ctx.env.clone();
            // ADR 0078 section 3: a deferred hosting ramp asks for a sooner
            // re-tick than the fallback, as production's loop does.
            let fallback = reconciler
                .next_wake()
                .map_or(RECONCILER_FALLBACK, |w| w.min(RECONCILER_FALLBACK));
            let mut recovery_request = None;
            {
                use futures::StreamExt;
                let timers = futures::future::select(watch.changed(last_seen), env.sleep(fallback));
                match futures::future::select(Box::pin(timers), recovery_rx.next()).await {
                    futures::future::Either::Right((req, _)) => recovery_request = req,
                    futures::future::Either::Left(_) => {}
                }
            }
            // Coalesce: take the freshest observed index regardless of
            // which arm woke the loop, mirroring `tablet_host_reconciler_
            // loop`'s own identical comment.
            last_seen = watch.latest();

            let meta = ctx.effective_metadata_arc();
            let down: BTreeSet<NodeId> = meta
                .members
                .iter()
                .filter(|(_, m)| m.status == NodeStatus::Down)
                .map(|(id, _)| id.clone())
                .collect();
            let regions = animus_control::timing::region_map(
                meta.members.iter().map(|(id, m)| (id, &m.labels)),
            );
            let preferred_leader = if preferred_leader_disabled() {
                BTreeMap::new()
            } else {
                crate::leader_preferences(&meta)
            };
            let view = MetadataView {
                tablets: animus_cp_data::host::TabletMap::from_metadata(Arc::clone(&meta)),
                down,
                regions,
                preferred_leader,
            };
            if let Some(req) = recovery_request {
                reconciler.force_new_configuration(&view, req).await;
            }
            reconciler.tick(&view).await;
        }
    });
}

/// A `SimEnv`-native re-implementation of `animusd`'s own
/// `remote_metadata_watch_loop`/`remote_metadata_sync_loop` (ADR 0061 rung
/// D4 PR 4) — those functions are structurally unreachable under `SimEnv`:
/// `ClientCtx`'s bare name defaults to `E = ProdEnv`/`R = AnimusdRelayClient`
/// (so a `ClientCtx<SimEnv, SimRelayClient<SimEnv>>` doesn't even type-check
/// as their parameter), and `remote_metadata_watch_loop`'s own retry backoff
/// is a bare `tokio::time::sleep` — the `Env`-seam violation this fixture's
/// whole reason for existing (`SimEnv`-driven determinism) can't route
/// around. This is a **new, parallel implementation of the same long-poll
/// protocol**, not a generalization of the production function (which
/// stays untouched) — it drives the exact same wire round trip
/// (`ClientRequest::WatchMetadata`/`Status`, `RemoteControlClient::observe`/
/// `observe_delta`) against the exact same [`GenericRemoteControlClient`]
/// type production's own `ControlHandle::Remote` wraps, so what's actually
/// exercised — the mirror's real observe/delta/leader-hint logic — is
/// identical; only the executor and the sleep primitive differ. This is
/// the one genuinely new mechanism [`SimCluster::grow`] adds: a
/// `ControlHandle::Remote` node's mirror-sync path had never run under
/// `SimEnv` before this rung.
///
/// Spawned once per growth node, mirroring [`spawn_reconciler_loop`]'s own
/// "spawn as its own task, never `block_on`'d" discipline — every `.await`
/// inside only resolves while a caller elsewhere is driving
/// `Simulator::run_for`.
fn spawn_remote_mirror_sync_loop(
    ctx: SimNodeCtx,
    remote: GenericRemoteControlClient<SimRelayClient<SimEnv>>,
    seeds: Vec<String>,
) {
    ctx.env.clone().spawn_task(async move {
        loop {
            let last_seen = remote.metadata_watch().latest();
            let mut candidates = Vec::with_capacity(seeds.len() + 1);
            if let Some(addr) = remote.intra_leader_addr_hint() {
                candidates.push(addr);
            }
            candidates.extend(seeds.iter().cloned());

            let mut synced = false;
            for addr in candidates {
                match remote
                    .relay()
                    .relay(
                        addr,
                        &ClientRequest::WatchMetadata { last_seen },
                        WATCH_METADATA_CLIENT_TIMEOUT,
                    )
                    .await
                {
                    ClientResponse::Status {
                        metadata,
                        leader_hint,
                        intra_leader_hint,
                        watermark,
                        control_voters,
                    } => {
                        remote.observe(
                            metadata,
                            leader_hint,
                            intra_leader_hint,
                            watermark,
                            control_voters,
                        );
                        synced = true;
                        break;
                    }
                    ClientResponse::MetadataDelta {
                        writes,
                        watermark,
                        leader_hint,
                        intra_leader_hint,
                        control_voters,
                    } => {
                        remote.observe_delta(
                            last_seen,
                            &writes,
                            leader_hint,
                            intra_leader_hint,
                            watermark,
                            control_voters,
                        );
                        synced = true;
                        break;
                    }
                    _ => {}
                }
            }
            if synced {
                continue;
            }
            for addr in &seeds {
                if let ClientResponse::Status {
                    metadata,
                    leader_hint,
                    intra_leader_hint,
                    watermark,
                    control_voters,
                } = remote
                    .relay()
                    .relay(addr.clone(), &ClientRequest::Status, CLIENT_TIMEOUT)
                    .await
                {
                    remote.observe(
                        metadata,
                        leader_hint,
                        intra_leader_hint,
                        watermark,
                        control_voters,
                    );
                    break;
                }
            }
            ctx.env.sleep(REMOTE_WATCH_RETRY_BACKOFF).await;
        }
    });
}

// ---------------------------------------------------------------------
// C-13 / ADR 0061 rung M PR 2: the real seed/join discovery+claim dial,
// ported to `SimRelayClient` — `RelayClient`-generic siblings of `lib.rs`'s
// own pre-bind join functions (`join_request`/`poll_seeds_for`/
// `discover_join_info`/`claim_join_identity`/`register_node_over_wire`,
// `lib.rs:15188-15602`), never a change to them. Each sibling below is a
// SEPARATE, standalone function — not a generalization of its production
// counterpart in place — kept entirely in this `#[cfg(test)]`-only module
// rather than a shared generic core in `lib.rs`: this rung's own hard
// constraint is that the production pre-bind functions stay byte-identical
// (verified by `git diff` on every PR touching this area), and those
// functions have no `Env`/`RelayClient` parameter of any kind today (they
// are free functions called before any `ClientCtx`/env exists at all) —
// widening their own signatures to accept a generic transport, just so a
// sim-only caller could reuse them, would touch code with zero other
// motivation to change and would need its own review budget independent of
// this rung's actual goal. The one place a genuine, behavior-preserving
// EXTRACTION was possible without touching a production call site's own
// logic — `forwarding::handle_relayed_request`'s new `JoinInfo` arm — reuses
// existing generic accessors already reachable there (`ctx.admin.*`,
// `ctx.route_snapshot()`/`ctx.intra_route_snapshot()`) rather than
// duplicating anything; see that function's own doc.
//
// Same request/response shapes as production throughout
// (`ClientRequest::JoinInfo`/`Status`/`ProposeSchema`, `ClientResponse::
// JoinInfo`/`Status`), same retry-until-budget loop shape as
// `poll_seeds_for`, but `relay.relay(addr, req, timeout)` instead of a raw
// `TcpStream` dial, and `env.now()`/`env.sleep()` (`Nanos`-based deadline
// arithmetic, mirroring `SimRelayClient::relay`'s own) instead of
// `tokio::time::{Instant, sleep}`. No `HashMap`, no raw `tokio::spawn`, no
// wall clock anywhere below.
// ---------------------------------------------------------------------

/// [`SimCluster::join_via_seed`]'s own bundled discovery reply — named
/// (rather than a tuple threaded through a spawned-task result slot) purely
/// for readability at that call site. Carries only the fields
/// `join_via_seed` actually uses (`control_ids` for the heartbeat/`Remote`
/// mirror targets, `client_route`/`intra_route` for the new node's own
/// route tables — see that method's own doc on the route-table fork);
/// [`ClientResponse::JoinInfo`]'s `peers`/`admin_addrs` are discovered too
/// (inside [`discover_join_info_via_relay`]) but deliberately dropped at
/// that call site, matching [`SimCluster::grow`]'s own placeholder
/// treatment of both (nothing in this fixture reads `AdminInfo::peers`/
/// `admin_addrs` for any behavioral purpose).
struct DiscoveredJoinInfo {
    control_ids: Vec<NodeId>,
    client_route: BTreeMap<NodeId, String>,
    intra_route: BTreeMap<NodeId, String>,
}

/// [`SimCluster::join_via_seed`]'s own Phase 1 dial result — named (rather
/// than nested inline in its own result slot's type) to keep clippy's
/// `type_complexity` lint happy, mirroring [`ScanRows`]/[`SimNodeCtx`]'s
/// own precedent elsewhere in this file for the identical reason.
type JoinDialOutcome = Result<(NodeId, NodeAddrs, DiscoveredJoinInfo), String>;

/// **C-13 / ADR 0061 rung M PR 4**: [`SimCluster::join_via_seed_with_
/// explicit_id`]'s own Phase 1 dial result — the explicit-id claim's
/// [`RegisterOutcome`] (`Registered`/`Collision`) instead of a claimed
/// `(NodeId, NodeAddrs)` pair (already known to the caller, never chosen by
/// the dial itself), otherwise the identical shape as [`JoinDialOutcome`]
/// for the identical clippy `type_complexity` reason.
type ExplicitJoinDialOutcome = Result<(RegisterOutcome, DiscoveredJoinInfo), String>;

/// Virtual-time budget [`SimCluster::join_via_seed`] drives the simulator
/// forward while its own discovery+claim dial task runs — generous enough
/// to comfortably clear two back-to-back [`JOIN_DISCOVERY_BUDGET`] windows
/// (discovery, then claim, strictly sequential — the theoretical worst
/// case if a seed never once answers cleanly) plus slack, even though a
/// healthy cluster resolves both within a handful of retry intervals. Pure
/// virtual time — costs nothing in real wall-clock terms to size
/// generously.
const JOIN_DIAL_DRIVE_BUDGET: Duration = Duration::from_secs(25);

/// `SimEnv`-native counterpart of `lib.rs`'s `join_request` — one pass over
/// `seeds`, trying each in order for `request` via [`RelayClient::relay`]
/// instead of a raw socket dial; returns the first
/// non-[`Error`](ClientResponse::Error) reply.
async fn join_request_via_relay<R: RelayClient>(
    relay: &R,
    seeds: &[String],
    request: &ClientRequest,
) -> Option<ClientResponse> {
    for addr in seeds {
        let reply = relay
            .relay(addr.clone(), request, JOIN_ATTEMPT_TIMEOUT)
            .await;
        if !matches!(reply, ClientResponse::Error(_)) {
            return Some(reply);
        }
    }
    None
}

/// `SimEnv`-native counterpart of `lib.rs`'s `poll_seeds_for` — one
/// [`join_request_via_relay`] pass per [`JOIN_RETRY_INTERVAL`] until one
/// seed answers or `budget` elapses, timed on `env.now()`/`env.sleep()`
/// (never a wall clock, ADR 0003) exactly like [`SimRelayClient::relay`]'s
/// own deadline arithmetic.
async fn poll_seeds_for_via_relay<E: Env, R: RelayClient>(
    env: &E,
    relay: &R,
    seeds: &[String],
    request: &ClientRequest,
    budget: Duration,
) -> Result<ClientResponse, String> {
    let deadline = env.now().saturating_add(budget);
    loop {
        if let Some(resp) = join_request_via_relay(relay, seeds, request).await {
            return Ok(resp);
        }
        let remaining = deadline.duration_since(env.now());
        if remaining.is_zero() {
            return Err(format!("no seed in {seeds:?} answered within {budget:?}"));
        }
        env.sleep(JOIN_RETRY_INTERVAL.min(remaining)).await;
    }
}

/// `SimEnv`-native counterpart of `lib.rs`'s `discover_join_info` — the
/// `ClientRequest::JoinInfo` discovery half of the real join dial, reached
/// over a [`SimRelayClient`] (only possible since this rung's own
/// `forwarding::handle_relayed_request` `JoinInfo` widening).
#[allow(clippy::type_complexity)] // mirrors `discover_join_info`'s own five-tuple return, unnamed there too
async fn discover_join_info_via_relay<E: Env, R: RelayClient>(
    env: &E,
    relay: &R,
    seeds: &[String],
    own_range: Option<&animus_control::version::VersionRange>,
) -> Result<
    (
        Vec<NodeId>,
        BTreeMap<NodeId, String>,
        BTreeMap<NodeId, String>,
        BTreeMap<NodeId, String>,
        Vec<SocketAddr>,
    ),
    String,
> {
    match poll_seeds_for_via_relay(
        env,
        relay,
        seeds,
        &ClientRequest::JoinInfo,
        JOIN_DISCOVERY_BUDGET,
    )
    .await?
    {
        ClientResponse::JoinInfo {
            control_ids,
            peers,
            client_route,
            intra_route,
            admin_addrs,
            cluster_version,
        } => {
            // ADR 0073 P2-C / P2-D: production's `discover_join_info` refuses
            // a cluster this binary's range excludes before claiming an
            // identity. `None` (every pre-P2-D caller) skips the check.
            if let Some(own) = own_range {
                crate::version_wiring::check_join_range(cluster_version, own)?;
            }
            Ok((control_ids, peers, client_route, intra_route, admin_addrs))
        }
        other => Err(format!(
            "seed returned an unexpected reply to JoinInfo: {other:?}"
        )),
    }
}

/// `SimEnv`-native counterpart of `lib.rs`'s `register_node_over_wire` —
/// the pre-bind `RegisterNode` propose-then-poll CAS, reached via a relayed
/// [`ClientRequest::ProposeSchema`] — this is what exercises the real
/// `is_relayable_command` allowlist and `ClientCtx::propose_schema`'s own
/// relay-to-leader fallback end to end, including from a
/// follower-connected seed, exactly like production's own `RegisterNode`
/// round trip.
async fn register_node_over_wire_via_relay<E: Env, R: RelayClient>(
    env: &E,
    relay: &R,
    seeds: &[String],
    node: &NodeId,
    addrs: &NodeAddrs,
    labels: &BTreeMap<String, String>,
) -> Result<RegisterOutcome, String> {
    let deadline = env.now().saturating_add(JOIN_DISCOVERY_BUDGET);
    let command = MetaCommand::RegisterNode {
        node: node.clone(),
        addrs: addrs.clone(),
        labels: labels.clone(),
        capacity: None,
    };
    loop {
        // Best-effort (re-)propose — mirrors `register_node_over_wire`'s own
        // "a relay/leader race just gets retried next pass" shape.
        let _ =
            join_request_via_relay(relay, seeds, &ClientRequest::ProposeSchema(command.clone()))
                .await;
        if let Some(ClientResponse::Status { metadata, .. }) =
            join_request_via_relay(relay, seeds, &ClientRequest::Status).await
        {
            match metadata.node_addrs.get(node) {
                Some(existing) if existing == addrs => return Ok(RegisterOutcome::Registered),
                Some(_) => return Ok(RegisterOutcome::Collision),
                None => {}
            }
        }
        let remaining = deadline.duration_since(env.now());
        if remaining.is_zero() {
            return Err(format!(
                "no seed in {seeds:?} confirmed registration for node {node} within \
                 {JOIN_DISCOVERY_BUDGET:?}"
            ));
        }
        env.sleep(JOIN_RETRY_INTERVAL.min(remaining)).await;
    }
}

/// `SimEnv`-native counterpart of `lib.rs`'s `claim_join_identity` —
/// **self-minted identities only** (this rung's own smallest-slice scope;
/// the explicit-`--id` claim branch mirrors production's other, unbuilt
/// half and is left for a future rung if a converted test ever needs it).
/// Mints via `NodeId::mint` over `env`'s own seeded `Rng` draw (`env: &E
/// where E: Env` — never `animus_env::prod::PreBindRng`, a `ProdEnv`-only
/// pre-bind entropy source with no `SimEnv` analogue), retrying up to
/// `MAX_JOIN_MINT_ATTEMPTS` times on a mint collision, exactly like
/// `claim_join_identity`'s own self-mint branch.
///
/// **C-13 / ADR 0061 rung M PR 5's own `forced_first_candidate` knob** —
/// used ONLY by this rung's own deterministic mint-collision proof
/// ([`SimCluster::join_via_seed_forcing_mint_collision`], see that method's
/// own doc). When `Some`, attempt 0 of the retry loop uses the
/// CALLER-SUPPLIED candidate instead of a fresh `NodeId::mint` draw —
/// forcing a genuine, reproducible collision against an id the caller
/// already knows is claimed by a DIFFERENT registration — while every
/// subsequent attempt (`1..MAX_JOIN_MINT_ATTEMPTS`) mints for real,
/// identically to the plain self-mint loop. Every OTHER caller passes
/// `None` (a real mint on every attempt, exactly as before this knob
/// existed — [`spawn_self_mint_dial`]'s own `forced_first_candidate: None`
/// call for [`SimCluster::join_via_seed_concurrently`]'s ordinary joiners),
/// so a real-socket join can only ever hit this loop's retry branch by
/// astronomically unlikely luck
/// (`two_concurrent_allocated_joins_get_distinct_ids`'s own real-socket
/// counterpart proves the loop exists but never controls whether it is
/// actually exercised) — exactly the gap this knob closes deterministically.
async fn claim_join_identity_via_relay<E: Env, R: RelayClient>(
    env: &E,
    relay: &R,
    seeds: &[String],
    role: &str,
    forced_first_candidate: Option<NodeId>,
) -> Result<(NodeId, NodeAddrs), String> {
    for attempt in 0..MAX_JOIN_MINT_ATTEMPTS {
        let candidate = match (attempt, &forced_first_candidate) {
            (0, Some(forced)) => forced.clone(),
            _ => NodeId::mint(env),
        };
        let addr = animus_node::sim_addr(&candidate);
        let addrs = NodeAddrs {
            internal: addr.clone(),
            client: addr.clone(),
            intra: addr.clone(),
            admin: addr,
            role: role.to_owned(),
        };
        match register_node_over_wire_via_relay(
            env,
            relay,
            seeds,
            &candidate,
            &addrs,
            &BTreeMap::new(),
        )
        .await?
        {
            RegisterOutcome::Registered => return Ok((candidate, addrs)),
            RegisterOutcome::Collision => continue,
        }
    }
    Err(format!(
        "exhausted {MAX_JOIN_MINT_ATTEMPTS} self-minted id collisions in a row \
         (practically impossible) — this points at a real bug, not bad luck"
    ))
}

/// **C-13 / ADR 0061 rung M PR 5**: spawns exactly ONE self-mint discover+
/// claim dial task onto `mint_env`'s own executor, writing its resolved
/// [`JoinDialOutcome`] into `outcome` once the task completes — the common
/// Phase 1 body [`SimCluster::join_via_seed_concurrently`] spawns once per
/// concurrent dial (`forced_first_candidate: None` every time) and
/// [`SimCluster::join_via_seed_forcing_mint_collision`] spawns once with
/// `Some` (forcing attempt 0's collision). **Never drives the simulator
/// itself** — every caller spawns every dial it needs FIRST, then runs ONE
/// shared [`Simulator::run_for`] afterward; this is the entire point of
/// factoring the spawn out of the single-dial method that used to inline it
/// (PR 2/3/4's own `join_via_seed_with_role`): N dials racing through
/// discovery+claim before a single shared drive, instead of N sequential
/// single-dial drives, is what makes them genuinely concurrent rather than
/// merely N calls in a row.
fn spawn_self_mint_dial(
    seeds: &[String],
    wire_role: &'static str,
    mint_env: SimEnv,
    mint_relay: SimRelayClient<SimEnv>,
    forced_first_candidate: Option<NodeId>,
    outcome: Arc<Mutex<Option<JoinDialOutcome>>>,
    own_range: Option<animus_control::version::VersionRange>,
) {
    let dial_env = mint_env.clone();
    let dial_relay = mint_relay.clone();
    let dial_seeds = seeds.to_vec();
    mint_env.spawn_task(async move {
        let result = async {
            let (control_ids, _peers, client_route, intra_route, _admin_addrs) =
                discover_join_info_via_relay(
                    &dial_env,
                    &dial_relay,
                    &dial_seeds,
                    own_range.as_ref(),
                )
                .await?;
            let (id, addrs) = claim_join_identity_via_relay(
                &dial_env,
                &dial_relay,
                &dial_seeds,
                wire_role,
                forced_first_candidate,
            )
            .await?;
            Ok((
                id,
                addrs,
                DiscoveredJoinInfo {
                    control_ids,
                    client_route,
                    intra_route,
                },
            ))
        }
        .await;
        *outcome.lock().expect("join dial result slot poisoned") = Some(result);
    });
}

/// This fixture's fixed key encoding: every table's items are addressed by
/// a `(pk, sk)` pair of DynamoDB `S` (string) attributes, run through the
/// real `dynamo::item_key` (ADR 0022/0023 token + escape) — the identical
/// wire-key shape `cp_kind_write_raw`/`cp_get`'s production callers build,
/// not a simplified stand-in. A table need not actually declare a sort key
/// in its own `TableSchema` for this to work (the KV write/read path below
/// `dynamo.rs` never validates a key against the schema), but every
/// `SimCluster` table this fixture creates does declare one (`composite_schema`)
/// so a real composite-key table is what's actually being exercised.
fn item_key(pk: &str, sk: &str) -> Vec<u8> {
    dynamo::item_key(
        &AttributeValue::S(pk.to_owned()),
        Some(&AttributeValue::S(sk.to_owned())),
    )
}

/// A placeholder socket address for `AdminInfo`'s fields — never dialed
/// (this fixture never binds a listener), the same stand-in
/// `simenv_client_ctx_tests`/`two_node_relay_tests` use.
fn placeholder_addr() -> SocketAddr {
    "127.0.0.1:1".parse().expect("valid placeholder addr")
}

/// [`SimCluster::scan`]'s own row shape — named, mirroring `lib.rs`'s own
/// `StageConditions` alias, to keep clippy's `type_complexity` lint happy
/// (the same "name it instead of nesting it inline" convention that
/// alias's own doc states).
type ScanRows = Vec<(Vec<u8>, Vec<u8>)>;

/// [`SimCluster::get`]/[`SimCluster::get_timed`]'s own result shape, named
/// for the same clippy `type_complexity` reason as [`ScanRows`].
type GetResult = Result<Option<Vec<u8>>, String>;

/// One node's `ClientCtx` handle, named for the same clippy `type_complexity`
/// reason as [`ScanRows`] — [`SimClusterHandle`]'s own `ctxs` field is a
/// `Vec` of these behind an `Arc<Mutex<..>>`.
pub(crate) type SimNodeCtx = ClientCtx<SimEnv, SimRelayClient<SimEnv>>;

/// ADR 0073 Phase 2 (P2-C): spawn one node's version feeder
/// (`version_wiring::version_wiring_loop`) — the same generic task production's
/// `spawn_common_tail` spawns on every role. Spawned on every `SimCluster`
/// node (construction, restart, every growth/join path); `Simulator::stop`
/// drops it with the rest of the node's tasks, so `restart` respawns it.
fn spawn_version_loop(ctx: &SimNodeCtx) {
    let env = ctx.env.clone();
    env.spawn_task(version_wiring::version_wiring_loop(ctx.clone()));
}

/// An `E`-free, plain-data projection of [`CpRoute`] — issue #950's own
/// [`SimClusterHandle::cp_route`]/[`SimCluster::cp_route_timed`] use this
/// instead of `CpRoute<SimEnv>` directly, since the real type's `Local`
/// variant carries a whole [`CpGroup`] handle that has no business crossing
/// the `spawn_and_capture`-style result-slot boundary [`SimCluster::
/// cp_route_timed`] drives this through — a test only ever needs to know
/// WHICH kind of route resolved, not the live handle itself.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CpRouteOutcome {
    /// This node hosts the current leader.
    Local,
    /// Forward to this address; `bool` is whether it was vouched for by a
    /// live replica (`CpRoute::Forward`'s own second field, unchanged).
    Forward(String, bool),
    /// No leader reachable within the caller's own budget.
    None,
}

impl From<CpRoute<SimEnv>> for CpRouteOutcome {
    fn from(route: CpRoute<SimEnv>) -> Self {
        match route {
            CpRoute::Local(_) => CpRouteOutcome::Local,
            CpRoute::Forward(addr, hinted) => CpRouteOutcome::Forward(addr, hinted),
            CpRoute::None => CpRouteOutcome::None,
        }
    }
}

/// What this fixture knows about one tablet it has provisioned: its table
/// name (diagnostics only), and the node ids named as its INITIAL replica
/// set (in the order [`SimCluster::create_table`] chose them —
/// `replicas[0]` has no special status, it's simply this fixture's own
/// bookkeeping order, not a leader hint). **A static snapshot, not a live
/// mirror** — since ADR 0061 rung D4 PR 1, the tablet's real `Metadata`
/// replica set can move under the control plane's own ordinary rebalance
/// (`cluster.metadata(node).tablets[..].replicas` is the live source; see
/// [`SimClusterHandle::hosted_tablets`]).
///
/// `Clone` (ADR 0061 rung D1 step 3, the [`SimClusterHandle`] refactor
/// below): a corpus's own concurrently-spawned client tasks read a
/// **snapshot** of this map (`SimClusterHandle::replicas_of`) rather than
/// holding the shared lock across an `.await`.
#[derive(Clone)]
struct TabletInfo {
    table: String,
    replicas: Vec<u64>,
}

/// A cheap, `Clone`-able handle onto this cluster's per-node `ClientCtx`s
/// and provisioned-tablet bookkeeping (ADR 0061 rung D1 step 3, "What
/// commit 3 needs" item (b)) — every field the *driver* (`SimCluster`,
/// below) mutates, behind a `Mutex` so a corpus's own concurrently
/// `env.spawn_task`-ed client-op tasks can share one cluster: each op
/// method below clones the target node's own `ClientCtx` out from under a
/// **brief** lock (never held across an `.await` — `ClientCtx::clone` is
/// cheap, every field is either `Copy`, an `Arc`, or a small handle) and
/// then awaits on that owned clone, so many concurrent ops on different
/// (or the same) node never contend on the lock for longer than a clone.
///
/// **Why a handle at all, instead of just `Arc<Mutex<SimCluster>>`**: the
/// driver's own fault-injection methods (`crash`/`restart`/`partition`/
/// `heal_all`/`run_for`) also need `&mut self.sim` (`Simulator` is not
/// `Sync`-shareable the way a plain data map is) — see the module's own
/// "Design decisions" doc, below, for why those stay `&mut self` methods
/// on the outer [`SimCluster`] rather than moving onto this handle too.
/// `SimClusterHandle` carries only the two fields client-issued ops
/// actually read/write (`ctxs`, `tablets`); `sim`/`controls`/`crashed` stay
/// exclusively on the driver.
///
/// Every op method here is self-bounded: `ClientCtx::cp_kind_write_raw`/
/// `cp_get`/`cp_scan` each carry their own internal `CLIENT_TIMEOUT`-bounded
/// retry loop (`cp_route`'s own deadline, `forward_to_tablet_leader`'s own
/// hint-chasing deadline), so a call here always resolves — `Ok` or a
/// timeout-shaped `Err` — well inside the corpus's own per-op poll window,
/// with **no wrapper `spawn_and_capture`/`OP_BUDGET` needed for a handle
/// method awaited directly inside an already-spawned task** (unlike
/// [`SimCluster::put`]/`get`/`delete`/`scan` below, which still need that
/// wrapper because they're driven synchronously from a test's own `&mut
/// self` call, not from inside a task the corpus itself spawned).
#[derive(Clone)]
pub(crate) struct SimClusterHandle {
    ctxs: Arc<Mutex<Vec<SimNodeCtx>>>,
    tablets: Arc<Mutex<BTreeMap<TabletId, TabletInfo>>>,
}

impl SimClusterHandle {
    fn new(ctxs: Vec<SimNodeCtx>) -> Self {
        SimClusterHandle {
            ctxs: Arc::new(Mutex::new(ctxs)),
            tablets: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }

    /// A brief-lock clone of `node`'s own `ClientCtx` — every op method
    /// below builds on this rather than holding the lock across an
    /// `.await`. `ClientCtx::clone` is cheap (every field is `Copy`, an
    /// `Arc`, or a small handle) — see [`SimClusterHandle`]'s own doc.
    fn ctx(&self, node: u64) -> SimNodeCtx {
        self.ctxs.lock().expect("ctxs poisoned")[node as usize].clone()
    }

    /// A clone of `node`'s own `ClientCtx` for code that runs the node's real
    /// handlers by hand (G-d M3: the MREC receiver driven through `SimWorld`).
    pub(crate) fn node_ctx(&self, node: u64) -> SimNodeCtx {
        self.ctx(node)
    }

    /// Give every node's `ClientCtx` the MREC peer configuration `cfg` (G-d M4b:
    /// the wire-edge `UpdateTable` and the saga read `ctx.mrec`).
    pub(crate) fn set_mrec_config(&self, cfg: std::sync::Arc<crate::mrec_peer::MrecConfig>) {
        for ctx in self.ctxs.lock().expect("ctxs poisoned").iter_mut() {
            ctx.mrec = cfg.clone();
        }
    }

    fn set_ctx(&self, node: u64, ctx: SimNodeCtx) {
        self.ctxs.lock().expect("ctxs poisoned")[node as usize] = ctx;
    }

    /// Append a freshly built node's own `ClientCtx` (ADR 0061 rung D4 PR 4,
    /// [`SimCluster::grow`]) — unlike [`set_ctx`](Self::set_ctx), which
    /// replaces an existing index, this grows the vec by one. The pushed
    /// ctx's own index becomes its node id, so the caller must push at
    /// exactly `ctxs.len()` (i.e. `SimCluster::node_count()`, read BEFORE
    /// this call) — [`SimCluster::grow`] is this fixture's one caller and
    /// upholds that by construction.
    fn push_ctx(&self, ctx: SimNodeCtx) {
        self.ctxs.lock().expect("ctxs poisoned").push(ctx);
    }

    fn insert_tablet(&self, tablet: TabletId, info: TabletInfo) {
        self.tablets
            .lock()
            .expect("tablets poisoned")
            .insert(tablet, info);
    }

    fn all_have_table_tablet(&self, table: &str) -> bool {
        self.ctxs
            .lock()
            .expect("ctxs poisoned")
            .iter()
            .all(|ctx| ctx.effective_metadata().has_table_tablet(table))
    }

    /// ADR 0061 rung D3 PR 2a: every node's own view of `Metadata::members`
    /// shows every id in `expected` `Active` — the convergence check
    /// [`SimCluster::seed_members`] polls on, mirroring
    /// [`all_have_table_tablet`]'s own shape.
    ///
    /// **ADR 0061 rung L, C-12 PR 2**: takes `expected` explicitly rather
    /// than deriving `0..node_count` itself — a `NodeRole::Control` node's
    /// id is deliberately never claimed into `members` at all (mirroring
    /// production: `RegisterNode`'s own `claims_membership` gate never
    /// inserts for a `role: "control"` registration, `animus-control/src/
    /// meta.rs`), so requiring every node id, control-only ones included,
    /// would never converge. For an all-combined cluster `expected` is
    /// every node id, the identical set this method's own pre-PR-2 `0..
    /// count` derived — no behavior change there.
    fn all_members_active(&self, expected: &BTreeSet<NodeId>) -> bool {
        let ctxs = self.ctxs.lock().expect("ctxs poisoned");
        ctxs.iter().all(|ctx| {
            let meta = ctx.effective_metadata();
            expected.iter().all(|id| {
                meta.members
                    .get(id)
                    .is_some_and(|m| m.status == NodeStatus::Active)
            })
        })
    }

    /// ADR 0065 §5(b): every node's own view of `table`'s per-table
    /// `throughput` matches `spec` — the `SetTableThroughput` convergence
    /// check [`SimCluster::set_table_throughput`] polls on, mirroring
    /// [`all_have_table_tablet`]'s own shape.
    fn all_have_table_throughput(
        &self,
        table: &str,
        spec: Option<&animus_control::ProvisionedThroughput>,
    ) -> bool {
        self.ctxs
            .lock()
            .expect("ctxs poisoned")
            .iter()
            .all(|ctx| ctx.effective_metadata().table_throughput(table) == spec)
    }

    /// Issue #993: every node's own view of `table`'s PITR enablement
    /// matches `enabled` — the `UpdateContinuousBackups` convergence check
    /// [`SimCluster::enable_pitr`] polls on, mirroring
    /// [`all_have_table_throughput`]'s own shape.
    fn all_have_table_pitr(&self, table: &str, enabled: bool) -> bool {
        self.ctxs
            .lock()
            .expect("ctxs poisoned")
            .iter()
            .all(|ctx| ctx.effective_metadata().table_pitr(table).is_some() == enabled)
    }

    /// ADR 0065 §5(b): recompute every node's own `ClientCtx::
    /// any_table_throughput` flag from that node's own just-converged
    /// `effective_metadata()` — this fixture never spawns
    /// `index_drain::change_consumer_loop` (the real cluster's own
    /// metadata-watch recompute site), and its DDL calls
    /// (`SimCluster::create_table_with_replication`/`set_table_throughput`)
    /// propose directly on the control leader rather than through
    /// `dynamo::create_table`/`update_table_throughput` (the real
    /// cluster's own synchronous recompute site), so nothing in this
    /// harness would otherwise ever flip the flag at all. Called after
    /// [`SimCluster::set_table_throughput`]'s own convergence poll, once
    /// every node's metadata already agrees.
    fn recompute_any_table_throughput_all(&self) {
        for ctx in self.ctxs.lock().expect("ctxs poisoned").iter() {
            let meta = ctx.effective_metadata();
            ctx.recompute_any_table_throughput(&meta);
        }
    }

    fn is_leader_local(&self, node: u64, tablet: TabletId) -> bool {
        self.ctxs.lock().expect("ctxs poisoned")[node as usize]
            .edge
            .local_cp(tablet)
            .is_some_and(|g| g.is_leader())
    }

    /// ADR 0065's test-reachable hook (`ClientCtx::set_throttle_defaults`)
    /// on one node — mutates through the node's own `Arc<ThrottleDefaults>`,
    /// so it's visible to every clone of that node's `ClientCtx`, including
    /// the one closed over by its own relay-serving handler (installed
    /// before this handle's `ctxs` vec was ever built — both clones share
    /// the identical `Arc`). Plain sync: `set_throttle_defaults` itself
    /// does no I/O and needs no simulator drive.
    fn set_throttle_defaults(&self, node: u64, read_units: Option<u64>, write_units: Option<u64>) {
        self.ctxs.lock().expect("ctxs poisoned")[node as usize]
            .set_throttle_defaults(read_units, write_units);
    }

    /// `node`'s own internal `SimEnv` — the env a corpus spawns a
    /// node-issued op's own driving task onto, mirroring [`SimCluster::
    /// spawn_and_capture`]'s identical read. Cheap: `SimEnv` is itself a
    /// small `Clone`-able handle.
    pub(crate) fn env(&self, node: u64) -> SimEnv {
        self.ctx(node).env.clone()
    }

    /// The tablet id [`SimCluster::create_table`] minted for `table`, if
    /// this fixture created one.
    pub(crate) fn tablet_of(&self, table: &str) -> Option<TabletId> {
        self.tablets
            .lock()
            .expect("tablets poisoned")
            .iter()
            .find(|(_, info)| info.table == table)
            .map(|(&tablet, _)| tablet)
    }

    /// `tablet`'s own provisioned replica set, in [`SimCluster::
    /// create_table`]'s own bookkeeping order — empty if this fixture never
    /// provisioned `tablet` (should not happen for a tablet id this handle
    /// itself minted, but a corpus's own bug should read "no replicas"
    /// rather than panic).
    pub(crate) fn replicas_of(&self, tablet: TabletId) -> Vec<u64> {
        self.tablets
            .lock()
            .expect("tablets poisoned")
            .get(&tablet)
            .map(|info| info.replicas.clone())
            .unwrap_or_default()
    }

    /// The node id currently hosting `tablet`'s own leader replica, if any
    /// one of its known replicas believes it leads — [`SimCluster::
    /// leader_index_of`]'s handle-callable twin.
    ///
    /// **Scans every node id, not just [`Self::replicas_of`]'s own
    /// bookkeeping** (ADR 0061 rung D3 PR 3b) — `replicas_of` only ever
    /// knows about a table `SimCluster::create_table_with_replication`
    /// hand-hosted (the one call site that populates `self.tablets`); a
    /// **wire**-provisioned table (`ClientCtx::provision_tablet`, reached
    /// through `dynamo::dispatch_table_op`'s own `CreateTable` arm) never
    /// gets an entry there at all, so the old `replicas_of`-scoped scan
    /// always came up empty for one — found live converting `SimCluster::
    /// drain_gsi`'s own callers, every one of which creates its table
    /// through the real wire (`cluster.dynamo(.., "..CreateTable", ..)`),
    /// not `create_table_with_replication`. Scanning every node is strictly
    /// more general and no less correct for a hand-hosted table either:
    /// `is_leader_local` already answers `false` for any node hosting no
    /// replica of `tablet` at all (`ClusterEdgeState::local_cp` returns
    /// `None` there), so a non-replica node was always going to be skipped
    /// regardless of which set this loop iterates.
    pub(crate) fn leader_index_of(&self, tablet: TabletId) -> Option<u64> {
        let count = self.ctxs.lock().expect("ctxs poisoned").len() as u64;
        (0..count).find(|&n| self.is_leader_local(n, tablet))
    }

    /// `node`'s own view of the replicated control-plane `Metadata`.
    pub(crate) fn metadata(&self, node: u64) -> Metadata {
        self.ctx(node).effective_metadata()
    }

    /// The ADR 0073 Phase 3 roll-health verdict body `node` computes over the
    /// **given** metadata snapshot, with no simulated time passing — so a test
    /// can compare it to a ladder computed over the very same snapshot.
    pub(crate) fn roll_health_over(&self, node: u64, meta: &Metadata) -> serde_json::Value {
        self.ctx(node).roll_health_verdict(meta).to_json()
    }

    /// The body `GET /admin/cluster-version` serves on `node`, computed
    /// synchronously (no simulated time passes). ADR 0073 Phase 3 (P3-C): the
    /// roll orchestrator corpus observes the cluster once per tick.
    pub(crate) fn cluster_version_view(&self, node: u64) -> serde_json::Value {
        self.ctx(node).admin_cluster_version_view()
    }

    /// The body `GET /admin/roll-health` serves on `node`, computed
    /// synchronously (no simulated time passes).
    pub(crate) fn roll_health_view(&self, node: u64) -> serde_json::Value {
        let ctx = self.ctx(node);
        ctx.roll_health_verdict(&ctx.effective_metadata()).to_json()
    }

    /// Every tablet id `node`'s own `ClusterEdgeState` currently holds a
    /// live CP group handle for (ADR 0061 rung D4 PR 1) — regardless of a
    /// tablet's origin (hand-hosted via [`SimCluster::
    /// create_table_with_replication`] or wire-provisioned), since both are
    /// discovered and hosted by the same real `host::Reconciler` now. The
    /// "no zombie groups" invariant (a stale handle for a replica a
    /// rebalance moved off this node) compares this directly against
    /// `Metadata::tablets`' own current replica sets — see
    /// `sim_cluster_dynamo_table_ops.rs::
    /// every_node_hosts_exactly_its_replica_set_after_rebalance`.
    pub(crate) fn hosted_tablets(&self, node: u64) -> BTreeSet<TabletId> {
        self.ctx(node)
            .edge
            .hosted_groups()
            .into_iter()
            .map(|(tablet, _group)| tablet)
            .collect()
    }

    /// C-17 Tier 1: `(hosted CP groups, of which quiesced)` on `node` — a
    /// pure local read of `CpGroup::is_quiesced` (ADR 0048 fork F: never
    /// wakes anything, and costs no virtual time, unlike an `/admin/raftkv`
    /// call through `spawn_and_capture`).
    pub(crate) fn quiesced_counts(&self, node: u64) -> (usize, usize) {
        let groups = self.ctx(node).edge.hosted_groups();
        let quiesced = groups.iter().filter(|(_, g)| g.is_quiesced()).count();
        (groups.len(), quiesced)
    }

    /// Issue #1389: `(hosted LSM groups, groups with a non-empty memtable,
    /// total memtable bytes)` on `node`, a pure local read.
    pub(crate) fn lsm_memtable_totals(&self, node: u64) -> (usize, usize, usize) {
        let (mut groups, mut dirty, mut bytes) = (0, 0, 0);
        for (_, g) in self.ctx(node).edge.hosted_groups() {
            if let Some((_, b)) = g.lsm_memtable() {
                groups += 1;
                dirty += usize::from(b > 0);
                bytes += b;
            }
        }
        (groups, dirty, bytes)
    }

    /// Each CP group `node` hosts as `(tablet, believes it leads, term)`: a
    /// pure local read (no virtual time), for C-17 Tier 2's election
    /// metrics (ADR 0078).
    pub(crate) fn group_leads_terms(&self, node: u64) -> Vec<(TabletId, bool, u64)> {
        self.ctx(node)
            .edge
            .hosted_groups()
            .into_iter()
            .map(|(t, g)| (t, g.is_leader(), g.term()))
            .collect()
    }

    /// Each CP group `node` hosts as `tablet:role@term->known leader`, for a
    /// corpus's convergence-timeout dump.
    pub(crate) fn group_states(&self, node: u64) -> Vec<String> {
        self.ctx(node)
            .edge
            .hosted_groups()
            .into_iter()
            .map(|(t, g)| format!("{}:{}->{:?}", t.0, g.role_term(), g.leader()))
            .collect()
    }

    /// Per-replica progress of every CP group `node` hosts, read straight off
    /// its `RaftKvNode`s: `(tablet, commit_index, engine_applied_index,
    /// voter count)`. Input to [`SimCluster::await_replicas_caught_up`].
    pub(crate) fn replica_progress(&self, node: u64) -> Vec<(TabletId, u64, u64, usize)> {
        self.ctx(node)
            .edge
            .hosted_groups()
            .into_iter()
            .map(|(t, g)| {
                (
                    t,
                    g.commit_index(),
                    g.engine_applied_index(),
                    g.config().len(),
                )
            })
            .collect()
    }

    /// Resolve a CP route for `(table, key)` from `node`'s own `ClientCtx`
    /// (`ClientCtx::cp_route`) directly — issue #950's regression drives
    /// this instead of a full [`put`](Self::put) so it can measure the
    /// routing DECISION alone (whether it stayed stuck on a stale local
    /// view or recovered via the cross-replica fan-out), independent of
    /// whether a subsequent forward hop can physically complete under
    /// whatever fault the scenario also has in place.
    pub(crate) async fn cp_route(&self, node: u64, table: &str, key: &[u8]) -> CpRouteOutcome {
        let ctx = self.ctx(node);
        // Issue #961: `cp_route` no longer mints its own deadline — mint
        // the identical `CLIENT_TIMEOUT` budget a production caller would,
        // here at the one place this harness calls it standalone.
        let deadline = ctx.env.now().saturating_add(CLIENT_TIMEOUT);
        ctx.cp_route(table, key, deadline).await.into()
    }

    /// Write `value` at `(pk, sk)` in `table`, issued from `node`'s own
    /// `ClientCtx` — awaited directly (no wrapper): see this type's own doc
    /// for why every op here is already self-bounded.
    pub(crate) async fn put(
        &self,
        node: u64,
        table: &str,
        pk: &str,
        sk: &str,
        value: &[u8],
    ) -> Result<(), String> {
        let ctx = self.ctx(node);
        let key = item_key(pk, sk);
        ctx.cp_kind_write_raw(
            table,
            vec![(KIND_BASE, key, Some(value.to_vec()))],
            Vec::new(),
        )
        .await
    }

    /// Write `value` at the **literal, un-encoded** `key` in `table` —
    /// [`SimClusterHandle::put`]'s raw sibling, mirroring `ClientRequest::
    /// Put`'s own wire contract exactly (`lib.rs`'s own doc: "a raw key has
    /// no pk/sk decomposition") rather than [`item_key`]'s DynamoDB
    /// composite-key (hash-token-prefixed) encoding `put` uses. Needed
    /// wherever a scenario's own split-key argument must be a literal,
    /// human-readable byte string — [`ClientCtx::trigger_split`]'s
    /// `split_key: Vec<u8>` is compared directly against each stored key's
    /// own raw bytes, with no decoding step, and `POST /admin/tablet/split`'s
    /// own request body carries it as a plain JSON string (so it must be
    /// valid UTF-8 too) — `put`'s own `item_key`-encoded keys (a Murmur3
    /// hash token prefix, ADR 0022/0023) are neither ordered by `pk`'s own
    /// literal bytes nor generally valid UTF-8, making them impractical to
    /// pick a meaningful split boundary from inside a test.
    pub(crate) async fn put_raw(
        &self,
        node: u64,
        table: &str,
        key: &[u8],
        value: &[u8],
    ) -> Result<(), String> {
        let ctx = self.ctx(node);
        ctx.cp_kind_write_raw(
            table,
            vec![(KIND_BASE, key.to_vec(), Some(value.to_vec()))],
            Vec::new(),
        )
        .await
    }

    /// Delete the item at `(pk, sk)` in `table`, issued from `node`'s own
    /// `ClientCtx` — [`SimClusterHandle::put`]'s sibling.
    pub(crate) async fn delete(
        &self,
        node: u64,
        table: &str,
        pk: &str,
        sk: &str,
    ) -> Result<(), String> {
        let ctx = self.ctx(node);
        let key = item_key(pk, sk);
        ctx.cp_kind_write_raw(table, vec![(KIND_BASE, key, None)], Vec::new())
            .await
    }

    /// Read `(pk, sk)` in `table`, issued from `node`'s own `ClientCtx` —
    /// see [`SimCluster::get`]'s own doc for the `consistent` contract.
    pub(crate) async fn get(
        &self,
        node: u64,
        table: &str,
        pk: &str,
        sk: &str,
        consistent: bool,
    ) -> Result<Option<Vec<u8>>, String> {
        let ctx = self.ctx(node);
        let key = item_key(pk, sk);
        match ctx.cp_get(table, key, !consistent).await {
            ClientResponse::Value(v) => Ok(v),
            ClientResponse::Error(e) => Err(e),
            other => Err(format!("unexpected get response: {other:?}")),
        }
    }

    /// Whole-table scan, issued from `node`'s own `ClientCtx`.
    pub(crate) async fn scan(
        &self,
        node: u64,
        table: &str,
        consistent: bool,
    ) -> Result<ScanRows, String> {
        let ctx = self.ctx(node);
        let consistency = ReadConsistency::from_consistent_read(consistent);
        ctx.cp_scan(table, Vec::new(), None, None, false, consistency)
            .await
    }

    /// A **raw, unrouted** local-engine read of `(pk, sk)` on `node`'s own
    /// replica of `tablet` — `None` if `node` hosts no replica of `tablet`
    /// or the key is absent there. Mirrors `raftkv_linearizable.rs`'s own
    /// `final_state`'s use of `local_get` (never `cp_get`, which always
    /// routes to *a* leader and so can never distinguish two replicas'
    /// own raw state) — the primitive a corpus's own cross-replica
    /// durability/convergence check needs.
    pub(crate) async fn local_value(
        &self,
        node: u64,
        tablet: TabletId,
        pk: &str,
        sk: &str,
    ) -> Option<Vec<u8>> {
        let ctx = self.ctx(node);
        let group = ctx.edge.local_cp(tablet)?;
        group.local_get(&item_key(pk, sk)).await
    }

    /// Run a decoded DynamoDB wire request (`X-Amz-Target` + JSON body)
    /// against `node`'s own `ClientCtx`, through the exact same
    /// `dynamo::execute_item_op_as` production's TCP listener calls
    /// (ADR 0061 rung D2 PR 1) — never a bespoke test-only reimplementation.
    /// An unrestricted [`crate::authz::Principal`], mirroring `admin.rs::
    /// action_data_dynamo`'s own unauthenticated proxy: this fixture has no
    /// SigV4 listener in front of it to resolve a scoped one from (see the
    /// module doc's own "still `ProdEnv`-only" bullet — `ctx.dynamo_auth` is
    /// `None` on every node here, exactly like every sibling `SimEnv`
    /// harness). Only the eight operations `dispatch_item_op` covers today
    /// succeed; everything else decodes fine and comes back a clean
    /// `InternalServerError` — see that function's own doc for the list.
    /// Self-bounded like every other op method here (`ClientCtx::
    /// cp_kind_write_item`/`cp_read`/`cp_scan`'s own internal
    /// `CLIENT_TIMEOUT` budgets), so callable directly inside an
    /// `env.spawn_task`-ed future with no wrapper needed.
    pub(crate) async fn dynamo(&self, node: u64, target: &str, body: &[u8]) -> (u16, String) {
        let ctx = self.ctx(node);
        crate::dynamo::execute_item_op_as(
            &ctx,
            &crate::authz::Principal::unrestricted(),
            target,
            body,
        )
        .await
    }

    /// Send `request` from node `from` to node `to` through `from`'s own
    /// `ClientCtx::relay` (the sim's `SimRelayClient`, whose receiving end is
    /// `forwarding::handle_relayed_request`: the very function production's
    /// relay receiver runs). The way a test plays "a follower-connected node
    /// relays this to its peer" without a socket. ADR 0073 Phase 2 (P2-C).
    pub(crate) async fn relay_request(
        &self,
        from: u64,
        to: u64,
        request: ClientRequest,
    ) -> ClientResponse {
        let target = self.ctx(to).env.node_id().to_string();
        self.ctx(from).relay(target, request).await
    }

    /// Issue #1230: `node`'s own `ClientCtx::register_node` — the single
    /// bounded attempt (10 s) the pre-fix self-registration task made.
    pub(crate) async fn register_node_once(
        &self,
        node: u64,
        id: NodeId,
        addrs: NodeAddrs,
        labels: BTreeMap<String, String>,
    ) -> Result<RegisterOutcome, String> {
        self.ctx(node).register_node(id, addrs, labels).await
    }

    /// Issue #1230: `node`'s own `ClientCtx::register_node_until_settled` —
    /// what production's self-registration task runs.
    pub(crate) async fn register_node_retrying(
        &self,
        node: u64,
        id: NodeId,
        addrs: NodeAddrs,
        labels: BTreeMap<String, String>,
    ) -> RegisterOutcome {
        self.ctx(node)
            .register_node_until_settled(id, addrs, labels)
            .await
    }

    /// ADR 0079: `node`'s own `ClientCtx::sync_node_capacity` -- what
    /// production's self-registration task runs once registered. Returns once
    /// `Metadata` holds `capacity` for `id` (it waits for `Gate::NodeCapacity`).
    pub(crate) async fn sync_node_capacity(
        &self,
        node: u64,
        id: NodeId,
        capacity: animus_control::Capacity,
    ) {
        self.ctx(node).sync_node_capacity(&id, capacity).await;
    }

    /// Call `node`'s own `ClientCtx::propose_schema` directly, bypassing a
    /// full DynamoDB `CreateTable`'s own confirmation-poll loop — issue
    /// #610's own regression needs to measure `propose_schema`'s latency
    /// and success in isolation, since that confirmation loop (correctly)
    /// can never observe a commit from a node PERMANENTLY partitioned from
    /// the leader, even when `propose_schema` itself reaches the leader
    /// fine via a relay through a third node: a partitioned node's own
    /// Raft log can never advance to the committed entry regardless of how
    /// the proposal got into the leader's log. `propose_schema`'s own
    /// return value already carries everything this needs — whether the
    /// command reached *some* leader's log, without the caller polling
    /// this exact node's own replicated view for it.
    pub(crate) async fn propose_schema_direct(&self, node: u64, command: MetaCommand) -> bool {
        let ctx = self.ctx(node);
        ctx.propose_schema(&command).await
    }

    /// Run a decoded DynamoDB **Streams** wire request
    /// (`DynamoDBStreams_20120810.<Op>` + JSON body) against `node`'s own
    /// `ClientCtx`, through the exact same
    /// `dynamo_streams::execute_streams_op_as` production's TCP listener
    /// calls (ADR 0061 rung G, C-07 PR 3) — [`SimClusterHandle::dynamo`]'s
    /// Streams sibling, identical shape (an unrestricted [`crate::authz::
    /// Principal`], self-bounded like every op method here). Covers all
    /// four Streams operations — `ListStreams`/`DescribeStream`/
    /// `GetShardIterator`/`GetRecords`, both the sealed and open-tail serve
    /// paths — since `dynamo_streams::execute_streams_op_as` has no
    /// `unsupported_by_generic_dispatch` gap the way the item API's
    /// `dispatch_item_op` still does.
    pub(crate) async fn dynamo_streams(
        &self,
        node: u64,
        target: &str,
        body: &[u8],
    ) -> (u16, String) {
        let ctx = self.ctx(node);
        crate::dynamo_streams::execute_streams_op_as(
            &ctx,
            &crate::authz::Principal::unrestricted(),
            target,
            body,
        )
        .await
    }

    /// Run an admin HTTP-JSON request (`GET`/`POST`, `/admin/*`) against
    /// `node`'s own `ClientCtx`, through the exact same `animus_node::
    /// admin::dispatch` production's admin TCP listener calls (ADR 0061
    /// rung H, C-08 PR 2 — the groundwork step, no scenario coverage of its
    /// own yet, see `sim_cluster_admin.rs`/PR 5-6 for that) — never a
    /// bespoke test-only reimplementation. `dispatch` never sees HTTP
    /// framing (headers, keep-alive, the `Content-Length`/CORS-preflight
    /// dance `admin.rs::handle_conn` does before ever reaching `dispatch`)
    /// — only `(method, path, query, body)` — so this mirrors
    /// [`SimClusterHandle::dynamo`]'s own shape exactly: no framing to
    /// build, self-bounded by whichever `AdminHost` method the route maps
    /// to (every one of which is itself already `CLIENT_TIMEOUT`-bounded
    /// through the ordinary `ClientCtx` primitives it calls), so callable
    /// directly inside an `env.spawn_task`-ed future with no wrapper
    /// needed.
    ///
    /// **Goes through [`crate::admin::GenericAdminHost`], not `node`'s bare
    /// `ClientCtx` directly** (ADR 0061 rung H, C-08 PR 2 rework): the
    /// concrete `impl AdminHost for ClientCtx` is production's own impl,
    /// whose `action_data_dynamo` reaches the full, unmodified
    /// `crate::dynamo::execute_routed` — a `ClientCtx<SimEnv, ..>` can
    /// never satisfy that concrete impl at all, so this fixture reaches
    /// `AdminHost` only through the generic sibling, whose own
    /// `action_data_dynamo` goes through `execute_routed_as_generic`
    /// instead (whatever `dispatch_item_op` covers) — see that struct's own
    /// doc, and `docs/engineering-lessons.md`'s matching 2026-09-08 entry,
    /// for why the two must stay genuinely separate.
    pub(crate) async fn admin(
        &self,
        node: u64,
        method: &str,
        path: &str,
        query: &str,
        body: &[u8],
    ) -> (u16, String) {
        let ctx = self.ctx(node);
        let host = crate::admin::GenericAdminHost(ctx);
        animus_node::admin::dispatch(&host, method, path, query, body).await
    }

    /// Run a console HTTP request (`/console/api/*`/`/console/ui/*`)
    /// against `node`'s own `ClientCtx`, through the exact same
    /// `animus_node::console::route` production's console TCP listener
    /// calls (ADR 0061 rung H, C-08 PR 2). Builds a minimal
    /// [`crate::http::HttpRequest`] itself (`target`/`headers`/
    /// `keep_alive` are unused by `route`'s own JSON-API paths — this
    /// fixture never exercises the shell/CORS-preflight machinery
    /// `console.rs::handle_conn` layers in front of `route`, mirroring
    /// [`SimClusterHandle::admin`]'s own "no framing to build" note
    /// above) and passes `""` for the HTML/CSS/JS shell content `route`'s
    /// static-asset arms would otherwise serve — this fixture has no
    /// reason to duplicate `console.rs`'s own `include_str!`'d assets, and
    /// every scenario this primitive backs exercises the JSON API, never
    /// a shell/static-asset path. `tables` is built fresh on every call
    /// from this node's own live `effective_metadata()` (via the same
    /// `console_table_summaries` production's own `spawn_common_tail`
    /// closure calls) — never a snapshot taken once at construction, per
    /// this crate's own accessor-staleness discipline (C-06 PR 4
    /// appendix's Finding A, `docs/engineering-lessons.md`).
    ///
    /// **Goes through [`crate::GenericConsoleBackend`], not `node`'s bare
    /// `ClientCtx` directly** — the identical reasoning
    /// [`SimClusterHandle::admin`] states for `GenericAdminHost` just
    /// above: the concrete `impl ConsoleBackend for ClientCtx` is
    /// production's own, unreachable for a `ClientCtx<SimEnv, ..>`, so
    /// `add_gsi`/`drop_gsi` here return whatever the generic dispatch's own
    /// blocker-(d) gap produces (an `UpdateTable` index change has no
    /// `dispatch_table_op` sub-arm) — a real, documented residual, not a
    /// bug — while every other mutation reaches the identical DynamoDB wire
    /// operation production does.
    pub(crate) async fn console(
        &self,
        node: u64,
        method: &str,
        path: &str,
        query: &str,
        body: &[u8],
    ) -> (u16, &'static str, String) {
        let ctx = self.ctx(node);
        let request = crate::http::HttpRequest {
            method: method.to_string(),
            path: path.to_string(),
            query: query.to_string(),
            target: String::new(),
            headers: BTreeMap::new(),
            body: body.to_vec(),
            keep_alive: false,
        };
        let table_ctx = ctx.clone();
        let tables: crate::console::TableSnapshotFn =
            Arc::new(move || crate::console_table_summaries(&table_ctx.effective_metadata()));
        let backend = crate::GenericConsoleBackend(ctx);
        animus_node::console::route(&request, &tables, &backend, "", "", "").await
    }

    /// Stage a **fresh anchor** transaction writing `value` at `key` on
    /// `table`, retrying through a decided-but-still-unresolved blocker via
    /// `push_resolution_if_decided` exactly like production — issue #734's
    /// `ClientCtx::txn_prepare_pushing`, issued from `node`'s own
    /// `ClientCtx`. This fixture spawns no `txn_resolver_loop`
    /// (`SimCluster`'s own module doc — no background loops at all), so
    /// unlike the real-thread `issue_298_conflict_tests` regression this is
    /// immune to that loop's real-time race by construction: nothing but a
    /// scenario's own explicit calls can ever touch an intent here.
    pub(crate) async fn txn_prepare_pushing(
        &self,
        node: u64,
        table: &str,
        key: Vec<u8>,
        value: Option<Vec<u8>>,
    ) -> Result<(TxnId, Vec<u8>, String, HlcTimestamp), TxnAbortReason> {
        let ctx = self.ctx(node);
        ctx.txn_prepare_pushing(
            table,
            None,
            vec![TxnWrite::plain(key, value)],
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await
    }

    /// A single, direct anchor stage attempt for `value` at `key` on
    /// `table` — never [`txn_prepare_pushing`](Self::txn_prepare_pushing)'s
    /// own retry loop, so a caller can observe exactly what ONE stage
    /// attempt reports (`StageOutcome::IntentBlocked`/`Staged`/...),
    /// issued from `node`'s own `ClientCtx`.
    pub(crate) async fn txn_prepare_once(
        &self,
        node: u64,
        table: &str,
        key: Vec<u8>,
        value: Option<Vec<u8>>,
    ) -> Result<(TxnId, Vec<u8>, String, HlcTimestamp, StageOutcome), TxnAbortReason> {
        let ctx = self.ctx(node);
        ctx.txn_prepare(
            table,
            None,
            vec![TxnWrite::plain(key, value)],
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await
    }

    /// A single anchor stage attempt for a **multi-key group** — the shape the
    /// coordinator stages for every key it grouped onto one tablet from a
    /// metadata snapshot, issued from `node`'s own `ClientCtx` with no retry.
    /// A test uses it to stage a group that a later split has made span two
    /// tablets (R-01 F-2).
    pub(crate) async fn txn_prepare_group_once(
        &self,
        node: u64,
        table: &str,
        group: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<(TxnId, Vec<u8>, String, HlcTimestamp, StageOutcome), TxnAbortReason> {
        let ctx = self.ctx(node);
        ctx.txn_prepare(
            table,
            None,
            group
                .into_iter()
                .map(|(k, v)| TxnWrite::plain(k, v))
                .collect(),
            Vec::new(),
            Vec::new(),
            Vec::new(),
        )
        .await
    }

    /// Decide `txn_id`'s anchor record `commit`/abort — `ClientCtx::
    /// txn_decide_anchor`, issued from `node`'s own `ClientCtx`. Never
    /// resolves the transaction's own intents (matching production: decide
    /// and resolve are always two separate calls) — see
    /// [`push_resolution_if_decided`](Self::push_resolution_if_decided)/
    /// [`txn_resolve_participant`](Self::txn_resolve_participant) for that.
    pub(crate) async fn txn_decide_anchor(
        &self,
        node: u64,
        table: &str,
        txn_id: TxnId,
        record_key: Vec<u8>,
        commit: bool,
        min_commit_ts: HlcTimestamp,
    ) -> Result<TxnOutcome, String> {
        let ctx = self.ctx(node);
        ctx.txn_decide_anchor(table, txn_id, record_key, commit, min_commit_ts, None)
            .await
    }

    /// **R-01 (`Gate::TxnSealChecked`)**: propose a txn decision directly on
    /// `node`'s own replica of `tablet` (bypassing the coordinator's
    /// pre-propose frozen refusal, so the decision lands on an already-sealed
    /// group exactly like the propose-vs-apply sliver does), wait for it to
    /// apply, and return the record's status read back from that replica.
    /// `None` when `node` hosts no replica, is not its leader, or the call
    /// does not complete.
    pub(crate) async fn txn_decide_on_group(
        &self,
        node: u64,
        tablet: TabletId,
        txn_id: TxnId,
        record_key: Vec<u8>,
        commit: bool,
    ) -> Option<animus_cp_data::TxnDecisionStatus> {
        let group = self.ctx(node).edge.local_cp(tablet)?;
        let proposed = if commit {
            group
                .txn_commit_at_least(txn_id, record_key.clone(), HlcTimestamp::zero())
                .await
        } else {
            group.txn_abort(txn_id, record_key.clone()).await
        };
        proposed?;
        group.txn_status_local(&record_key).await
    }

    /// Issue #1380: propose a `TxnSettle` for one record on `node`'s replica
    /// of `tablet` (the leader). `None` when `node` hosts no replica; otherwise
    /// the group's own answer (`false`: gate closed, not leader or no apply).
    pub(crate) async fn txn_settle_on_group(
        &self,
        node: u64,
        tablet: TabletId,
        txn_id: TxnId,
        record_key: Vec<u8>,
    ) -> Option<bool> {
        let group = self.ctx(node).edge.local_cp(tablet)?;
        Some(group.txn_settle(vec![(txn_id, record_key)]).await)
    }

    /// The raw bytes of the txn record at `record_key` on `node`'s own replica
    /// of `tablet` (a plain local engine read: any replica, no read barrier),
    /// so a test can compare replicas byte for byte. `None` when `node` hosts
    /// no replica or holds no record.
    pub(crate) async fn txn_record_bytes_on(
        &self,
        node: u64,
        tablet: TabletId,
        record_key: Vec<u8>,
    ) -> Option<Vec<u8>> {
        self.ctx(node)
            .edge
            .local_cp(tablet)?
            .local_get(&record_key)
            .await
    }

    /// `ClientCtx::push_resolution_if_decided` (issue #298 residual fix,
    /// this fixture's regression for the mechanism issue #734's `Node::
    /// abort_background_tasks_for_test` had to isolate on the real-thread
    /// side) — if `blocker`'s own record already decided, pushes its
    /// resolution before returning; a no-op otherwise. Issued from `node`'s
    /// own `ClientCtx`.
    pub(crate) async fn push_resolution_if_decided(
        &self,
        node: u64,
        table: &str,
        blocked_key: Vec<u8>,
        blocker: TxnId,
        blocker_record_table: String,
        blocker_record_key: Vec<u8>,
    ) {
        let ctx = self.ctx(node);
        ctx.push_resolution_if_decided(
            table,
            &blocked_key,
            blocker,
            blocker_record_table,
            blocker_record_key,
            0,
        )
        .await
    }

    /// `ClientCtx::txn_resolve_participant` — a single, one-shot resolve of
    /// `keys` per `outcome`, issued from `node`'s own `ClientCtx`. See that
    /// method's own doc for why `Ok(ResolveOutcome::Fenced)` means "retry
    /// with fresh routing," never "done."
    pub(crate) async fn txn_resolve_participant(
        &self,
        node: u64,
        table: &str,
        txn_id: TxnId,
        record_key: Vec<u8>,
        keys: Vec<Vec<u8>>,
        outcome: TxnOutcome,
    ) -> Result<ResolveOutcome, String> {
        let ctx = self.ctx(node);
        ctx.txn_resolve_participant(table, txn_id, record_key, keys, outcome)
            .await
    }
}

/// See the module doc for the full design. Every node id is `0..nodes`; a
/// [`SimCluster`] method addresses a node by that plain `u64` index (never
/// a wrapped [`NodeId`] — `nid(index)` is the one, infallible conversion
/// this whole fixture uses, mirroring `raftkv_linearizable.rs`'s own
/// `GROUP_IDS: [u64; N]` convention), except [`SimCluster::leader_of`],
/// which hands back a real `NodeId` since that's what a caller comparing
/// against `Metadata`/wire-level identities actually wants.
pub(crate) struct SimCluster {
    sim: Simulator,
    /// Total node count — every id in `0..nodes` is a control-plane voter.
    nodes: usize,
    /// The default replication factor [`SimCluster::create_table`] hosts a
    /// fresh table's tablet on (nodes `0..replication`) — a caller wanting
    /// a different factor for one table uses
    /// [`SimCluster::create_table_with_replication`] instead.
    replication: usize,
    /// Per-node topology labels registered by `seed_members` (G-01 stage G-a);
    /// empty for every constructor but `new_with_node_labels`.
    node_labels: BTreeMap<u64, BTreeMap<String, String>>,
    /// One control `RaftNode<SimEnv>` per node id, index == node id — the
    /// real multi-voter quorum (see the module doc's DDL-bypass bullet for
    /// why this fixture proposes on these handles directly rather than
    /// through any node's own `ClientCtx`).
    controls: Vec<RaftNode<SimEnv>>,
    /// Each control node's own system-keyspace `MemoryEngine` (the durable
    /// home of its `Metadata` under `DRIVER_APPLIED`, ADR 0038), parallel
    /// to `controls` (same vec index). `MemoryEngine` clones share state, so
    /// [`SimCluster::restart`] re-hands the SAME engine to the fresh
    /// `RaftNode`, exactly as a real node reopens its persistent syskv
    /// engine next to its retained WAL. A fresh engine over a retained,
    /// compacted WAL silently loses every entry below the snapshot base.
    /// Only consulted by the `Memory` backend (`Lsm` reopens its disk).
    control_syskv: Vec<MemoryEngine>,
    /// The `Clone`-able, `Mutex`-backed handle onto every node's own
    /// `ClientCtx<SimEnv, SimRelayClient<SimEnv>>` and the provisioned-
    /// tablet bookkeeping (ADR 0061 rung D1 step 3) — [`SimCluster::
    /// handle`] hands a cheap clone of this to a corpus's own concurrently
    /// spawned client-op tasks; every driver method below that used to read
    /// `self.ctxs`/`self.tablets` directly now goes through it too, so
    /// there is exactly one copy of this bookkeeping, shared identically by
    /// the driver and by any handle a corpus holds.
    shared: SimClusterHandle,
    /// One [`MemoryTabletEngines`] registry per node, index == node id (ADR
    /// 0061 rung D4 PR 1) — the per-node engine seam each node's own
    /// `Reconciler` opens through. Kept here (not just inside the
    /// reconciler each node's driving task owns) so [`SimCluster::restart`]
    /// can hand the SAME registry to a freshly built `Reconciler`, modeling
    /// a durable engine surviving a process crash — see the module doc's
    /// own restart bullet.
    engines: Vec<MemoryTabletEngines>,
    /// Node ids currently [`SimCluster::crash`]ed (muted, tasks still
    /// alive) — tracked so [`SimCluster::heal_all`] knows which ones need
    /// `Simulator::restart` (the un-mute call, unrelated to this struct's
    /// own [`SimCluster::restart`] method despite the shared name — see
    /// that method's own doc).
    crashed: BTreeSet<u64>,
    /// ADR 0073 Phase 2 (P2-D): the `BinaryProfile` each node plays (absent =
    /// `Phase1`, today's behavior for every pre-existing scenario). Applied
    /// only through [`SimCluster::apply_profile`], which construction-time
    /// callers (`set_binary_profile`) and [`SimCluster::restart`] both use, so
    /// a restart never silently resets a node to the old profile.
    profiles: BTreeMap<u64, animus_control::sim_versions::BinaryProfile>,
    /// Every capped-decode rejection log ever installed, `(node, log)` (a
    /// restart installs a fresh one on the new `RaftNode`).
    cap_logs: Vec<(u64, animus_control::sim_versions::CapLog)>,
    /// ADR 0061 rung D4 PR 2: the auto-split trigger thresholds this
    /// cluster is opted into, if any — `None` (the default every existing
    /// scenario gets) means `auto_split_loop` is never spawned at all.
    /// Stored so [`SimCluster::restart`] can respawn the loop with the
    /// SAME configuration a restarted node's `Simulator::stop` just
    /// dropped, mirroring how it already respawns `heartbeat_loop`/the
    /// reconciler. Set via [`SimCluster::set_auto_split_thresholds`].
    auto_split: Option<AutoSplitThresholds>,
    /// ADR 0061 rung D4 PR 5: the ONE `SimSegmentStore` every node's own
    /// `ClientCtx::backup_store` (`BackupStoreHandle::S3`) wraps a clone
    /// of — see [`SimCluster::new`]'s own construction comment for why one
    /// shared store, not a per-node local directory. Kept here (not just
    /// inside each `ClientCtx`) so [`SimCluster::backup_store`] can hand a
    /// test a handle for direct assertions/seeding, mirroring `engines`'
    /// own "kept at the driver level for outside access" role above.
    backup_store: SimSegmentStore,
    /// ADR 0061 rung G (C-07 PR 2): the ONE `SimSegmentStore` every node's
    /// own `ClientCtx::segment_store` (`SegmentStoreHandle::S3`) wraps a
    /// clone of — the identical D4 PR 5 trick `backup_store` above already
    /// validated, applied to the DynamoDB Streams segment store instead of
    /// the on-demand backup store (two independently configured stores in
    /// production, ADR 0059 §1's own "deliberately parallel, not shared"
    /// design — kept as two distinct `SimSegmentStore` instances here for
    /// the same reason, not one shared object wearing two hats). Kept here
    /// so [`SimCluster::segment_store`] can hand a test a handle for direct
    /// assertions, mirroring `backup_store`'s own role.
    segment_store: SimSegmentStore,
    /// ADR 0061 rung G (C-07 PR 5): the retention window every node's own
    /// `segment_janitor::segment_janitor_loop` was spawned with — see
    /// [`DEFAULT_SIM_SEGMENT_JANITOR_RETENTION`]'s own doc for why this is
    /// a constructor knob rather than a live setter. Stored so
    /// [`SimCluster::restart`] can respawn a restarted node's own loop with
    /// the SAME retention its `Simulator::stop` just dropped, mirroring how
    /// it already respawns `heartbeat_loop`/the reconciler/the backup
    /// janitor.
    segment_janitor_retention: Duration,
    /// ADR 0061 rung L, C-12 PR 2: this node's own [`NodeRole`], index ==
    /// node id — every node built by [`SimCluster::new`]/[`SimCluster::
    /// new_with_roles`] gets an entry here (`new`'s own all-`Both` shape is
    /// just `new_with_roles`'s default), and [`SimCluster::grow`] pushes one
    /// too (always `NodeRole::Data`, its own only supported shape today).
    /// [`SimCluster::restart`] consults this to rebuild a node in its own
    /// original shape rather than unconditionally forcing a combined one —
    /// see that method's own doc.
    roles: Vec<NodeRole>,
    /// The CP-data quiescence (ADR 0048) threshold every node's own
    /// `Reconciler` was opted into at construction, if any — see
    /// [`SimCluster::new_with_cp_quiescence`]'s own doc for why this is a
    /// constructor-only knob (unlike `auto_split`'s own post-construction
    /// setter) and [`SimCluster::restart`]/[`SimCluster::grow`] for why it
    /// still needs to be stored: a restarted/grown node's fresh
    /// `Reconciler` must be opted in again with the SAME threshold, exactly
    /// like `segment_janitor_retention` above. `None` (every caller except
    /// `new_with_cp_quiescence`) means every CP-data group in this cluster
    /// stays permanently unquiesced — today's behavior, unchanged.
    cp_quiesce_after: Option<Duration>,
    /// Which engine every node's control plane and tablet reconciler is
    /// built over (ADR 0073 P1-D tier 2) — [`SimEngineBackend::Memory`]
    /// (the default; every historic constructor) or `Lsm`.
    backend: SimEngineBackend,
    /// Node id -> index into `self.controls` (ADR 0061 rung N, C-14 PR 2)
    /// — decouples "which node id is a control voter" from "position in
    /// the `self.controls` vec", so a control voter minted AFTER
    /// construction ([`SimCluster::grow_control`]) can take any unused
    /// node id while `self.controls` itself only ever grows by pushing at
    /// the end (no existing entry's own index ever shifts). At
    /// construction this is exactly `{0: 0, 1: 1, ..., control_count - 1:
    /// control_count - 1}` — every control-bearing node's own id already
    /// IS its `self.controls` index, matching `new_with_roles`'s own
    /// control-prefix invariant for the nodes present at construction
    /// time (see that method's own doc: the invariant is scoped to
    /// construction, not the cluster's whole lifetime — growth may append
    /// a control voter whose id is not contiguous with this prefix, e.g.
    /// past an existing `NodeRole::Data` node's own id). `BTreeMap`, never
    /// `HashMap` (ADR 0003's determinism seam). See [`SimCluster::
    /// control_index_of`]/[`SimCluster::control_node_id`] for the two
    /// accessors every call site that used to assume `node_id ==
    /// self.controls`-index now goes through.
    control_index: BTreeMap<u64, usize>,
    /// The inverse of `control_index` — `self.controls`-vec index -> node
    /// id. At construction, `control_node_ids[i] == i as u64` for every
    /// `i < control_count`. Kept as a plain `Vec`, not re-derived from
    /// `control_index` on every read, since every growth site already
    /// knows its own index (the position it's about to push to) and can
    /// push here in the same breath.
    control_node_ids: Vec<u64>,
}

/// Breaks the `Simulator`/`SimEnv` reference cycle (`animus_sim::Simulator::
/// shutdown`'s own doc has the full mechanism) once a test is done with its
/// `SimCluster`, so the simulated world this fixture built — every node's
/// `ClientCtx`, every hosted CP group, the whole task queue behind every
/// perpetual driver loop this module spawns (heartbeat, reconciler,
/// auto-split, the backup janitor, …) — is actually freed instead of
/// leaking for the rest of the test **process**' lifetime.
///
/// **This is the root cause of the animusd `sim_cluster_*` test tier's
/// per-test RSS growth** (evidence: `cargo test -p animusd --lib` climbing
/// linearly, ~10 MB/s once the `sim_cluster_*` modules start, no drop
/// between tests): every one of `SimCluster::new`/`restart`'s own spawned
/// loops (`animus_control::node::heartbeat_loop`, `spawn_reconciler_loop`,
/// `auto_split_loop` when opted in, `backup_janitor_loop`, …) is a `loop {
/// .. env.sleep(..).await .. }` that never resolves, and every one of them
/// captures a `SimEnv` — so the previous state of affairs (a bare `let _ =
/// SimCluster::new(..)` going out of scope at the end of each `#[test]` fn,
/// with nothing draining the task queue) left every one of those tasks'
/// own captured `Arc<Shared>` alive, keeping the *entire* simulated
/// world reachable for as long as the test **process** ran — one whole
/// leaked cluster per test, monotonically, matching the observed growth
/// exactly. `Simulator` itself cannot fix this via its own `Drop` (it is
/// deliberately `Clone` — several handles legitimately share one world, so
/// no single clone's own drop can tell whether it's the "last" one); a
/// `SimCluster`, by contrast, is not `Clone` and is the one type every
/// `sim_cluster_*` test scenario already owns for its whole duration, so
/// its own `Drop` is exactly the point every scenario already reaches
/// automatically, success or `panic!` (unwind) alike, with zero change to
/// any of the ~30 sibling `sim_cluster_*` modules that construct one.
impl Drop for SimCluster {
    fn drop(&mut self) {
        // Break every node's own relay-handler self-cycle FIRST (see
        // `SimRelayClient::shutdown`'s own doc): the closure installed by
        // `serve()` captured a `ClientCtx` clone that itself holds another
        // clone of the same relay, so — independent of the simulator's own
        // task queue — nothing frees this on its own. `SimCluster::restart`
        // already clears each OLD relay generation as it's superseded (see
        // that method's own comment); this covers the FINAL generation for
        // every node, grown ones included, since `self.shared`'s own `ctxs`
        // vec is kept current by both `new`/`restart`/`grow`.
        for ctx in self.shared.ctxs.lock().expect("ctxs poisoned").iter() {
            ctx.relay.shutdown();
        }
        // Then drain the simulator's own still-pending tasks, breaking the
        // SEPARATE Simulator/SimEnv task-queue cycle a perpetual background
        // loop (heartbeat, the reconciler, auto-split, the backup janitor,
        // …) forms — see `Simulator::shutdown`'s own doc in `animus-sim`.
        self.sim.shutdown();
    }
}

/// `(leader node, [(replica node, applied index it last reported)])`.
pub(crate) type LeaderPeerApplied = (u64, Vec<(u64, Option<u64>)>);

impl SimCluster {
    /// Build a fresh `nodes`-node cluster: one `Simulator::new(seed)`, a
    /// real `nodes`-voter control `RaftNode<SimEnv>` quorum, a
    /// `SimRelayClient<SimEnv>` per node with its relay server already
    /// installed, and a `ClientCtx<SimEnv, SimRelayClient<SimEnv>>` per
    /// node whose `client_route`/`intra_route` already name every node
    /// (see the module doc). `replication` is this fixture's own default
    /// replication factor for [`SimCluster::create_table`] — it does not
    /// itself constrain `nodes` beyond the obvious `1..=nodes`.
    ///
    /// Settles the control group (drives past its first election) before
    /// returning, so a caller's very first [`SimCluster::create_table`]
    /// call finds a leader immediately rather than needing its own
    /// warm-up wait.
    ///
    /// Uses [`DEFAULT_SIM_SEGMENT_JANITOR_RETENTION`] for every node's own
    /// segment-janitor loop (ADR 0061 rung G, C-07 PR 5) — a scenario that
    /// needs retention to actually elapse within its own virtual-time
    /// budget calls [`SimCluster::new_with_segment_janitor_retention`]
    /// instead.
    pub(crate) fn new(seed: u64, nodes: usize, replication: usize) -> Self {
        Self::new_with_segment_janitor_retention(
            seed,
            nodes,
            replication,
            DEFAULT_SIM_SEGMENT_JANITOR_RETENTION,
        )
    }

    /// [`SimCluster::new`]'s own sibling exposing one more knob — this
    /// cluster's own segment-janitor retention window (ADR 0061 rung G,
    /// C-07 PR 5), mirroring [`SimCluster::create_table`]/[`SimCluster::
    /// create_table_with_replication`]'s own "default constructor + a
    /// sibling with one extra parameter" shape. See
    /// [`DEFAULT_SIM_SEGMENT_JANITOR_RETENTION`]'s own doc for why this is
    /// a constructor knob rather than a live setter.
    ///
    /// **ADR 0061 rung L, C-12 PR 2**: a thin, behavior-preserving wrapper
    /// over [`SimCluster::new_with_roles_and_segment_janitor_retention`] —
    /// every node built `NodeRole::Both`, byte-identical to this method's
    /// own pre-PR-2 body (which built every node combined unconditionally).
    pub(crate) fn new_with_segment_janitor_retention(
        seed: u64,
        nodes: usize,
        replication: usize,
        segment_janitor_retention: Duration,
    ) -> Self {
        Self::new_with_roles_and_segment_janitor_retention(
            seed,
            &vec![NodeRole::Both; nodes],
            replication,
            segment_janitor_retention,
        )
    }

    /// **ADR 0061 rung L, C-12 PR 2/3**: [`SimCluster::new`]'s role-aware
    /// sibling — `roles[i]` is node `i`'s own [`NodeRole`], so a caller can
    /// build a mix of control-only (`NodeRole::Control`), combined
    /// (`NodeRole::Both`), and — since C-12 PR 3 — data-only
    /// (`NodeRole::Data`) nodes from construction, rather than only ever
    /// getting an all-`Both` cluster the way [`SimCluster::new`] does.
    /// **`roles` must be control-prefixed**: every `Control`/`Both` entry
    /// must sort before every `Data` entry (control-bearing node ids are
    /// always `0..control_count`, `Data` node ids always
    /// `control_count..nodes`) — the same append-only shape
    /// [`SimCluster::grow`] already established for a *post*-construction
    /// data-only node, generalized to construction time. At least one node
    /// must run the control plane (`Control`/`Both`) — a cluster with no
    /// control-bearing node cannot function at all. A `NodeRole::Data`
    /// node built here is constructed via the identical `ControlHandle::
    /// Remote`/reconciler/mirror-sync-loop shape [`SimCluster::grow`]
    /// itself uses (factored into this method's own tail, alongside
    /// `grow`'s), dialing the cluster's own control-bearing node ids as its
    /// `WatchMetadata` seeds — see this file's own "Per-node roles" module
    /// doc entry for the full account, including what stays deferred (the
    /// real ADR 0030/0032 join dance — every node here still self-registers
    /// via a direct control-plane-Raft-bypass propose, exactly like
    /// [`SimCluster::grow`]/[`SimCluster::seed_members`] already do). Uses
    /// [`DEFAULT_SIM_SEGMENT_JANITOR_RETENTION`], mirroring [`SimCluster::
    /// new`]'s own default.
    pub(crate) fn new_with_roles(seed: u64, roles: &[NodeRole], replication: usize) -> Self {
        Self::new_with_roles_and_segment_janitor_retention(
            seed,
            roles,
            replication,
            DEFAULT_SIM_SEGMENT_JANITOR_RETENTION,
        )
    }

    /// [`SimCluster::new`]'s own sibling for a scenario that needs CP-data
    /// tablet-group quiescence (ADR 0048) opted in from the very first
    /// tick. This has to be a constructor-time knob rather than a post-
    /// construction setter the way [`SimCluster::set_auto_split_thresholds`]
    /// is: by the time `SimCluster::new` returns, every node's own
    /// `Reconciler` has already been moved into its driving task
    /// ([`spawn_reconciler_loop`]), so there is no live `&mut Reconciler`
    /// left to call `enable_quiescence` on afterward. Builds every node
    /// `NodeRole::Both`, mirroring [`SimCluster::new`]'s own default — a
    /// scenario that needs both a non-`Both` role mix AND quiescence calls
    /// [`SimCluster::new_with_roles_and_segment_janitor_retention_and_cp_quiescence`]
    /// directly. `cp_quiesce_after: None` (every existing caller, via
    /// [`SimCluster::new`]/[`SimCluster::new_with_segment_janitor_retention`]/
    /// [`SimCluster::new_with_roles`]) is byte-for-byte today's behavior —
    /// every CP-data group stays permanently unquiesced, exactly as before
    /// this knob existed.
    pub(crate) fn new_with_cp_quiescence(
        seed: u64,
        nodes: usize,
        replication: usize,
        cp_quiesce_after: Option<Duration>,
    ) -> Self {
        Self::new_with_roles_and_segment_janitor_retention_and_cp_quiescence(
            seed,
            &vec![NodeRole::Both; nodes],
            replication,
            DEFAULT_SIM_SEGMENT_JANITOR_RETENTION,
            cp_quiesce_after,
        )
    }

    /// [`SimCluster::new_with_roles`]'s own sibling exposing the segment-
    /// janitor retention knob — a thin, behavior-preserving wrapper
    /// (`cp_quiesce_after: None`) over [`SimCluster::new_with_roles_and_
    /// segment_janitor_retention_and_cp_quiescence`], the actual constructor
    /// every other `new*` method above ultimately delegates to. See that
    /// method's own doc, and each field/role-conditional's own comment
    /// below it, for what a [`NodeRole::Control`] node does and does not
    /// get, mirroring `BoundControlNode::start_control_with`'s production
    /// shape (`crates/animusd/src/lib.rs`) as closely as this fixture's
    /// existing per-node loop set allows — see `crates/animusd/CLAUDE.md`'s
    /// own SimCluster roles entry for the full account of which loops a
    /// control-only node here does and does not run, and why.
    pub(crate) fn new_with_roles_and_segment_janitor_retention(
        seed: u64,
        roles: &[NodeRole],
        replication: usize,
        segment_janitor_retention: Duration,
    ) -> Self {
        Self::new_with_roles_and_segment_janitor_retention_and_cp_quiescence(
            seed,
            roles,
            replication,
            segment_janitor_retention,
            None,
        )
    }

    /// The actual constructor every other `new*` method above delegates to
    /// (directly or through [`SimCluster::new_with_roles_and_segment_
    /// janitor_retention`]) — [`SimCluster::new_with_cp_quiescence`]'s own
    /// CP-data quiescence (ADR 0048) opt-in (ADR 0061 rung I C-09 PR 3's
    /// follow-on, #772 2/2, 2026-09-09) threaded through the SAME
    /// role-aware workhorse [`SimCluster::new_with_roles`] already builds
    /// every node's `Reconciler` at, rather than two independently-forking
    /// constructor trees (role mix vs. quiescence opt-in) that would need
    /// to be kept in sync by hand. `cp_quiesce_after: None` (every caller
    /// except `new_with_cp_quiescence`) is a no-op, byte-for-byte today's
    /// behavior. See each field/role-conditional's own comment below for
    /// what a [`NodeRole::Control`] node does and does not get.
    pub(crate) fn new_with_roles_and_segment_janitor_retention_and_cp_quiescence(
        seed: u64,
        roles: &[NodeRole],
        replication: usize,
        segment_janitor_retention: Duration,
        cp_quiesce_after: Option<Duration>,
    ) -> Self {
        Self::new_with_engine_backend(
            seed,
            roles,
            replication,
            segment_janitor_retention,
            cp_quiesce_after,
            SimEngineBackend::Memory,
            BTreeMap::new(),
        )
    }

    /// An all-`Both`, in-memory cluster whose members carry topology labels
    /// (G-01 stage G-a): `node_labels[i]` is node `i`'s label set, registered
    /// through both `RegisterNode` and the founding `UpsertMember`, exactly
    /// as production self-registration does. Tables created over the wire
    /// (`CreateTable`, i.e. `ClientCtx::provision_tablet`) then get the
    /// zone-spread policy when the labels span >= RF zones.
    pub(crate) fn new_with_node_labels(
        seed: u64,
        replication: usize,
        node_labels: Vec<BTreeMap<String, String>>,
    ) -> Self {
        let roles = vec![NodeRole::Both; node_labels.len()];
        Self::new_with_engine_backend(
            seed,
            &roles,
            replication,
            DEFAULT_SIM_SEGMENT_JANITOR_RETENTION,
            None,
            SimEngineBackend::Memory,
            node_labels
                .into_iter()
                .enumerate()
                .map(|(i, l)| (i as u64, l))
                .collect(),
        )
    }

    /// [`SimCluster::new_with_node_labels`] over real `LsmEngine<SimEnv>`s
    /// (see [`SimEngineBackend::Lsm`]): a restarted node reopens its retained
    /// disk, so its tablet groups' Raft state survives the restart exactly as
    /// in production. With the `Memory` backend a restarted data group replays
    /// an EMPTY Raft state, which the issue #667 boot-time cluster check
    /// (correctly) treats as a wiped voter that never campaigns again — right
    /// for a wiped disk, wrong for a model of a plain process restart.
    pub(crate) fn new_with_node_labels_lsm(
        seed: u64,
        replication: usize,
        node_labels: Vec<BTreeMap<String, String>>,
    ) -> Self {
        let roles = vec![NodeRole::Both; node_labels.len()];
        Self::new_with_engine_backend(
            seed,
            &roles,
            replication,
            DEFAULT_SIM_SEGMENT_JANITOR_RETENTION,
            None,
            SimEngineBackend::Lsm,
            node_labels
                .into_iter()
                .enumerate()
                .map(|(i, l)| (i as u64, l))
                .collect(),
        )
    }

    /// A cluster whose engines are real `LsmEngine<SimEnv>`s over each
    /// node's retained disk (ADR 0073 P1-D tier 2) — see
    /// [`SimEngineBackend::Lsm`]. Otherwise identical to
    /// [`SimCluster::new_with_cp_quiescence`].
    pub(crate) fn new_with_lsm_engines(
        seed: u64,
        roles: &[NodeRole],
        replication: usize,
        cp_quiesce_after: Option<Duration>,
    ) -> Self {
        Self::new_with_engine_backend(
            seed,
            roles,
            replication,
            DEFAULT_SIM_SEGMENT_JANITOR_RETENTION,
            cp_quiesce_after,
            SimEngineBackend::Lsm,
            BTreeMap::new(),
        )
    }

    /// The workhorse every constructor above funnels into: the same body
    /// that was `..._and_cp_quiescence`, plus the engine `backend`.
    fn new_with_engine_backend(
        seed: u64,
        roles: &[NodeRole],
        replication: usize,
        segment_janitor_retention: Duration,
        cp_quiesce_after: Option<Duration>,
        backend: SimEngineBackend,
        node_labels: BTreeMap<u64, BTreeMap<String, String>>,
    ) -> Self {
        let nodes = roles.len();
        assert!(nodes >= 1, "a cluster needs at least one node");
        assert!(
            (1..=nodes).contains(&replication),
            "replication must be between 1 and the node count"
        );
        assert!(
            roles.iter().any(|r| r.has_control()),
            "SimCluster::new_with_roles: at least one node must run the control plane \
             (NodeRole::Control or NodeRole::Both) — a cluster with no control-bearing node \
             cannot function"
        );
        // ADR 0061 rung L, C-12 PR 3: `roles` must be control-prefixed — every
        // control-bearing (`Control`/`Both`) entry before every `NodeRole::Data`
        // one — so that `self.controls` (built below, one `RaftNode<SimEnv>` per
        // control-bearing node) stays index-aligned with node ids `0..
        // control_count` AT CONSTRUCTION (the same invariant `SimCluster::grow`
        // already relies on for its own data-only node — always appended past
        // every existing id, never spliced in). ADR 0061 rung N, C-14 PR 2: this
        // is a construction-time-only invariant, not a whole-lifetime one — a
        // control voter minted after construction (`SimCluster::grow_control`)
        // is admitted at the next free node id (which may sit past an existing
        // `NodeRole::Data` node's own id) while its own `self.controls`-vec
        // index is simply the next position pushed; `self.control_index`/
        // `self.control_node_ids` (below) are what let node id and
        // controls-vec index diverge safely from that point on.
        // `SimCluster::restart` no longer dispatches on `node <
        // self.controls.len()` for this reason — it uses `self.
        // control_index_of(node)` instead, see that method's own doc.
        assert!(
            {
                let mut seen_data = false;
                roles.iter().all(|r| {
                    if matches!(r, NodeRole::Data) {
                        seen_data = true;
                        true
                    } else {
                        !seen_data
                    }
                })
            },
            "SimCluster::new_with_roles: `roles` must be control-prefixed — every \
             NodeRole::Control/NodeRole::Both entry must come before every NodeRole::Data \
             entry, so control-bearing node ids stay a contiguous 0..control_count prefix \
             (the same shape SimCluster::grow's own append-only NodeRole::Data node already \
             establishes)"
        );
        // The control-bearing prefix's own length — every node id in
        // `0..control_count` runs a real local `RaftNode<SimEnv>`
        // (`self.controls[i]`); every id in `control_count..nodes` is a
        // `NodeRole::Data` node reaching the control plane only through a
        // `ControlHandle::Remote` mirror (ADR 0061 rung L, C-12 PR 3).
        let control_count = roles.iter().filter(|r| r.has_control()).count();
        let sim = Simulator::new(seed);
        let ids: Vec<NodeId> = (0..nodes as u64).map(nid).collect();
        // The control-bearing node ids, by construction always `ids[..
        // control_count]` — this is both the real control `RaftNode` quorum's
        // own membership list and every `NodeRole::Data` node's `WatchMetadata`
        // seed list (`ControlHandle::Remote`'s own `seeds`).
        let control_ids: Vec<NodeId> = ids[..control_count].to_vec();
        let control_seeds: Vec<String> = control_ids.iter().map(NodeId::to_string).collect();

        // ADR 0061 rung C3d's own convention: a `SimRelayClient` address
        // IS `NodeId::to_string()`. Every node's whole address book is
        // known up front (this fixture never grows), so both routing
        // tables are simply "every node, by its own address" from the
        // start — no `route_sync_loop`/`intra_route_sync_loop` equivalent
        // is needed here.
        let route: BTreeMap<NodeId, String> = ids
            .iter()
            .map(|id| (id.clone(), animus_node::sim_addr(id)))
            .collect();

        // One private `MetricsHandle::recording()` sink per node (ADR 0061
        // rung H, C-08 PR 5 fix, a real latent bug this rung's own gate
        // surfaced — see `ClientCtx::data`'s own construction below, in
        // this function's tail, for the full account): `RaftNode::start`'s
        // own default (`env.metrics()`) resolves through `Env::metrics`'s
        // trait-default method, which unconditionally returns
        // `MetricsHandle::noop()` — ONE process-wide `static` shared sink
        // — for any `Env` that doesn't override it, and `SimEnv` doesn't.
        // Every node's control `RaftNode` would then share the identical
        // mutable `is_leader` gauge (and every counter) with every OTHER
        // node's control raft **and every other `SimCluster` instance in
        // the same test binary process**. `start_with_metrics` opts out of
        // that default explicitly. This node's own `DataRole::
        // raftkv_metrics` reuses the SAME handle (built once, cloned
        // below), matching production's own "a combined node's control
        // Raft and CP group record into the same sink" contract
        // (`ClientCtx::metrics_json`'s own doc) — not two separate private
        // sinks, which would silently double-count every shared counter
        // relative to what `is_same_sink`'s own skip-if-identical guard
        // assumes. (A hosted `RaftKvNode`'s own INTERNAL metrics — as
        // opposed to this `DataRole::raftkv_metrics` bookkeeping handle,
        // a separate `ClientCtx`-level field no `RaftKvNode` constructor
        // ever receives — still default via the identical `env.metrics()`
        // path inside `Reconciler::host` (`animus-cp-data/src/host.rs`);
        // harmless today only because nothing under this fixture reads
        // that internal handle at all, `/admin/metrics` included — not
        // fixed here, out of this rung's own scope.)
        let node_metrics: Vec<MetricsHandle> =
            ids.iter().map(|_| MetricsHandle::recording()).collect();
        // ADR 0061 rung L, C-12 PR 3: only the control-bearing prefix
        // (`ids[..control_count]`) gets a local `RaftNode<SimEnv>` at all — a
        // `NodeRole::Data` node has no local control Raft (`ControlHandle::
        // Remote` instead, built in this function's own tail below) — and
        // that `RaftNode`'s own membership is `control_ids`, never the whole
        // node set: a `NodeRole::Data` id is not, and never becomes, a
        // control-plane Raft voter.
        let control_syskv: Vec<MemoryEngine> =
            (0..control_count).map(|_| MemoryEngine::new()).collect();
        let controls: Vec<RaftNode<SimEnv>> = ids[..control_count]
            .iter()
            .zip(node_metrics[..control_count].iter())
            .zip(control_syskv.iter())
            .map(|((id, metrics), syskv)| {
                start_control(
                    backend,
                    sim.env(id.clone()),
                    control_ids.clone(),
                    Some(metrics.clone()),
                    syskv.clone(),
                )
            })
            .collect();

        // ADR 0061 rung D3 PR 2a — real finding, not part of the original
        // design pass: every node heartbeats every control voter
        // (`animus_control::node::heartbeat_loop`, the identical loop a
        // real deployment's `BoundNode::start_with` spawns per member),
        // load-bearing for `Metadata::members` to stay `Active` at all.
        // Without this, `RaftNode`'s own `detect_loop` — spawned
        // unconditionally by `RaftNode::start` itself, not by this fixture
        // — flips every seeded member back to `Down` within `DETECT_TIMEOUT`
        // (500ms) of `SimCluster::new` returning: `detect_loop`'s "phantom-
        // member hardening" (ADR 0030, `node.rs`) gives an `Active`-but-
        // untracked member exactly one **synthetic** observation the first
        // tick it sees one, and with no further *real* heartbeat ever
        // arriving, that synthetic timestamp ages out like any other and
        // the member is judged dead — the opposite of the design pass's own
        // claim that "a directly-activated member cannot flip back to
        // `Down`" (that claim covers only the *orphan sweep*, a different
        // mechanism gated on `has_activated`, not the liveness detector
        // gated on `FailureDetector::tracks`). Confirmed empirically before
        // this fix landed: a `provision_tablet` call issued more than
        // ~500ms of virtual time after `SimCluster::new` (i.e. essentially
        // every real one, since a single `SimCluster::dynamo` call alone
        // burns `OP_BUDGET` = 12s) found every member `Down` and could never
        // pick a non-empty replica set, hanging until its own commit-wait
        // deadline. See `docs/engineering-lessons.md`'s matching entry.
        //
        // ADR 0061 rung L, C-12 PR 2: skipped for a `NodeRole::Control`
        // node — mirroring `BoundControlNode::start_control_with`'s own
        // doc verbatim ("Deliberately spawns none of: ... `heartbeat_loop`
        // (raftkv-env-specific — this node has no raftkv env to sync or
        // heartbeat from)", `crates/animusd/src/lib.rs`). This loop exists
        // to keep THIS node's own `Metadata::members` row `Active`
        // (`seed_members`'s own doc, below); a control-only node is never
        // registered into `members` at all (`seed_members` only proposes
        // `UpsertMember` for a `has_data()` node), so it has nothing here
        // to heartbeat about. Applies to every `has_data()` node uniformly
        // — `NodeRole::Both` **and**, since C-12 PR 3, `NodeRole::Data` —
        // heartbeating the real control-bearing prefix (`control_ids`),
        // never the whole node set (a `NodeRole::Data` id is not a control
        // voter to heartbeat *at*, only a heartbeater keeping its own row
        // alive).
        for (i, id) in ids.iter().enumerate() {
            if !roles[i].has_data() {
                continue;
            }
            let env = sim.env(id.clone());
            env.spawn_task(animus_control::node::heartbeat_loop(
                env.clone(),
                control_ids.clone(),
            ));
        }

        let relays: Vec<SimRelayClient<SimEnv>> = ids
            .iter()
            .map(|id| SimRelayClient::new(sim.env(id.clone())))
            .collect();

        // ADR 0061 rung D4 PR 5: ONE shared `SimSegmentStore`, not a
        // per-node placeholder — see the module doc's own "backup store
        // choice" note for why `BackupStoreHandle::S3` (a single shared
        // object store, no per-node local directory) is the right variant
        // to wrap it in, unlike `Fs`/`Cluster`'s own per-node-local-
        // directory shape every other `sim_cluster_*` fixture's placeholder
        // uses. Every node's own `BackupStoreHandle::S3` below wraps its
        // own `Arc<dyn SegmentStore>` around the SAME underlying
        // `SimSegmentStore` (cheap to clone — its own state lives behind an
        // `Arc<Mutex<..>>`), so every node's `list_local`/`delete_local`
        // sees every other node's own writes, exactly like a real S3
        // bucket would.
        let backup_store = SimSegmentStore::new(sim.env(ids[0].clone()));
        // ADR 0061 rung G (C-07 PR 2): a SECOND, independent shared
        // `SimSegmentStore` for the DynamoDB Streams segment store — see
        // `SimCluster::segment_store`'s own field doc for why this is a
        // distinct object from `backup_store` above, not a second wrapper
        // around the same one.
        let segment_store = SimSegmentStore::new(sim.env(ids[0].clone()));

        let mut ctxs: Vec<SimNodeCtx> = Vec::with_capacity(nodes);
        // ADR 0061 rung L, C-12 PR 3: `(node index, its own GenericRemoteControlClient)`
        // for every `NodeRole::Data` node, collected while building `ctxs`
        // below and drained by this function's own tail to spawn each one's
        // mirror-sync loop (`spawn_remote_mirror_sync_loop`) once every
        // `ClientCtx` in `ctxs` exists.
        let mut data_remotes: Vec<(usize, GenericRemoteControlClient<SimRelayClient<SimEnv>>)> =
            Vec::new();
        for (i, id) in ids.iter().enumerate() {
            // ADR 0061 rung L, C-12 PR 2/3: `AdminInfo::role` mirrors
            // production's own per-shape string (`BoundNode::start_with`'s
            // `"combined"`, `BoundControlNode::start_control_with`'s
            // `"control"`, `BoundDataNode::start_data_with_growth`'s
            // `"data"` — since C-12 PR 3 all three shapes are reachable
            // here).
            let role_str = match roles[i] {
                NodeRole::Both => "combined",
                NodeRole::Control => "control",
                NodeRole::Data => "data",
            };
            let admin = Arc::new(AdminInfo {
                auto_split_ops_rate_threshold: None,
                throttle_read_units: None,
                throttle_write_units: None,
                pitr_retention: crate::pitr_janitor::DEFAULT_PITR_RETENTION,
                node_id: Some(id.clone()),
                internal_addr: Some(placeholder_addr()),
                client_addr: placeholder_addr(),
                dynamo_addr: None,
                admin_addr: placeholder_addr(),
                role: role_str,
                // The real control-bearing voter set, never the whole node
                // set (ADR 0061 rung L, C-12 PR 3) — matches
                // `SimCluster::grow`'s own `AdminInfo::control_ids` choice.
                control_ids: control_ids.clone(),
                peers: BTreeMap::new(),
                admin_addrs: vec![placeholder_addr()],
                auto_split_bytes_threshold: None,
                // Every node in this fixture carries a real `DataRole` with
                // a per-node metrics sink since ADR 0061 rung D2 PR 1 (`data:
                // Some(DataRole { .. })` below) — throttled reads/writes
                // increment under this fixture, asserted by ADR 0061 rung K's
                // `sim_cluster_dynamo_throttle.rs`/`sim_cluster_admin.rs`
                // scenarios.
                backup_store: None,
                segment_store: None,
                quiesce_after_ms: None,
                auth_enabled: None,
                auth_access_key_ids: None,
                otlp_endpoint: None,
            });
            // ADR 0061 rung L, C-12 PR 3: `Local` for a control-bearing node
            // (`i < control_count`, so `controls[i]` is a valid index — the
            // control-prefix assert above is what makes this safe); `Remote`
            // for a `NodeRole::Data` node, dialing the control-bearing prefix
            // (`control_seeds`) — the identical `ControlHandle::Remote`
            // construction `SimCluster::grow` already uses for a
            // post-construction data-only node. Recorded into `data_remotes`
            // so this function's own tail can spawn each `NodeRole::Data`
            // node's mirror-sync loop once every `ClientCtx` exists.
            let control = if roles[i].has_control() {
                GenericControlHandle::Local(controls[i].clone())
            } else {
                let remote = GenericRemoteControlClient::new(
                    control_seeds.clone(),
                    relays[i].clone(),
                    CLIENT_TIMEOUT,
                );
                data_remotes.push((i, remote.clone()));
                GenericControlHandle::Remote(remote)
            };
            let ctx: SimNodeCtx = ClientCtx {
                control,
                edge: ClusterEdgeState::<SimEnv>::new(),
                env: sim.env(id.clone()),
                // ADR 0061 rung D2 PR 1: a real `DataRole`, not `None` — the
                // generic `dynamo::dispatch_item_op`/`write_path::
                // kind_write_item_at_leader` paths this rung wires up call
                // `ctx.data()` (a panic on `None`, ADR 0035 PR3's own
                // control-only-node guard) on their hot paths
                // (`raftkv_metrics.incr`/`request_rates.observe`). Every
                // `DataRole` field is a plain, `Env`-free `Default`-able
                // handle (`MetricsHandle`/`StreamSealKnobs`/
                // `ChangeRateTracker`/`RequestRateTracker`, none of them
                // touch `E` at all) — see that struct's own doc — so
                // constructing a real one costs nothing and needs no
                // `ProdEnv`. `base_id` is this node's own id, `DataRole`'s
                // real-cluster meaning (ADR 0023's replica-set identity).
                // `raftkv_metrics` reuses `node_metrics[i]` — the SAME
                // handle this node's own `controls[i]` was built with above
                // — matching production's own "a combined node's control
                // Raft and CP group record into the same sink" contract
                // (`ClientCtx::metrics_json`'s own doc, and `node_metrics`'s
                // own doc above for the real bug this whole node-local
                // sink discipline fixes).
                //
                // ADR 0061 rung L, C-12 PR 2: `None` for a `NodeRole::
                // Control` node — mirroring `BoundControlNode::
                // start_control_with`'s own `data: None` exactly
                // (`crates/animusd/src/lib.rs`). Every dispatch path this
                // fixture drives already tolerates `None` correctly
                // (`ClientCtx::resolve_cp_route`'s own "a control-only node
                // is just the limit case of hosts nothing" degrade,
                // `forwarding.rs`) — no new rejection code needed here.
                data: if roles[i].has_data() {
                    Some(DataRole {
                        raftkv_metrics: node_metrics[i].clone(),
                        base_id: id.clone(),
                        stream_seal_knobs: StreamSealKnobs::default(),
                        change_rates: ChangeRateTracker::default(),
                        request_rates: RequestRateTracker::default(),
                        bg: sim_split_permits(&sim.env(id.clone())),
                    })
                } else {
                    None
                },
                // ADR 0061 rung G (C-07 PR 2): every node's own handle
                // wraps the SAME shared `segment_store` built above — the
                // identical D4 PR 5 trick `backup_store` immediately below
                // already validated (`SimSegmentStore::clone` is cheap,
                // `Arc<Mutex<..>>`-backed, so every node's own
                // `list_local`/`put`/`get` sees every other node's writes,
                // exactly like a real S3 bucket would). `cp_kind_write_raw`/
                // `cp_get`/`cp_scan` still never read this field — only
                // `index_drain::seal_now` (via `SimCluster::
                // drive_stream_seal`) and, once PR 5 lands, the stream
                // segment janitor do.
                segment_store: SegmentStoreHandle::S3(Arc::new(segment_store.clone())),
                // ADR 0061 rung D4 PR 5: every node's own handle wraps the
                // SAME shared `backup_store` built above — see that
                // binding's own comment for why `S3` (a genuinely shared
                // object store) is the right variant here, matching
                // `segment_store`'s own `S3` shape immediately above.
                backup_store: BackupStoreHandle::S3(Arc::new(backup_store.clone())),
                export_store_factory: Arc::new(Mutex::new(default_export_store_factory(
                    None,
                    sim.env(id.clone()),
                ))),
                backup_janitor_progress: Arc::new(Mutex::new(
                    animus_node::backup_janitor::JanitorProgress::default(),
                )),
                mrec: Arc::new(crate::mrec_peer::MrecConfig::default()),
                ttl_reaper_progress: Arc::new(Mutex::new(
                    animus_node::ttl_reaper::TtlReaperProgress::default(),
                )),
                segment_janitor_progress: Arc::new(Mutex::new(
                    segment_janitor::SegmentJanitorProgress::default(),
                )),
                client_route: Arc::new(Mutex::new(route.clone())),
                intra_route: Arc::new(Mutex::new(route.clone())),
                admin,
                metrics_history: Arc::new(Mutex::new(VecDeque::new())),
                remote_metadata: Arc::new(Mutex::new(None)),
                control_storage: None,
                dynamo_auth: None,
                tls: None,
                relay: relays[i].clone(),
                throttle: ThrottleTracker::new(),
                throttle_defaults: Arc::new(ThrottleDefaults::default()),
                any_table_throughput: Arc::new(std::sync::atomic::AtomicBool::new(false)),
                overload: SimOverload::state(),
            };
            ctxs.push(ctx);
        }

        // Install the generic relayed-request dispatcher (ADR 0061 rung
        // C3d Deliverable A) on every node, closed over that node's own
        // (now fully built) `ClientCtx` — the same wiring
        // `two_node_relay_tests::two_node_ctx` does for its one relaying
        // node, done here for all of them.
        for (i, relay) in relays.iter().enumerate() {
            let ctx = ctxs[i].clone();
            relay.serve(move |req| {
                let ctx = ctx.clone();
                async move { forwarding::handle_relayed_request(&ctx, req).await }
            });
        }

        // ADR 0061 rung D3 PR 2a: register each node's own control handle
        // onto its own edge — restores `ClientCtx::propose_schema`'s real
        // leader-local fast path under `SimEnv` (see `ClusterEdgeState::
        // control`'s own doc for the full account). Before this,
        // `leader_handle()` always answered `None` regardless of which node
        // actually led the control group, so every schema proposal —
        // including one issued on the leader itself — took the relay
        // branch, which under `SimEnv` meant relaying to **itself**;
        // `forwarding::handle_relayed_request`'s own `ProposeSchema` arm
        // re-resolves the leader the identical way and re-relays, recursing
        // until the caller's own timeout. `SimCluster::new` is the one
        // place this fixture builds its `RaftNode<SimEnv>` handles, so this
        // is the natural home for the registration — mirrors `BoundNode::
        // start_with`'s own `edge.register_control(raft.clone())` call in
        // production.
        for (i, control) in controls.iter().enumerate() {
            ctxs[i].edge.register_control(control.clone());
        }

        // ADR 0061 rung D4 PR 1: one real `animus_cp_data::host::
        // Reconciler` per node — see `build_reconciler`/
        // `spawn_reconciler_loop`'s own docs. This is now this fixture's
        // ONLY tablet-hosting path (closing issue #715 — see the module
        // doc's own "Updated since D3" section): both
        // `create_table_with_replication`'s hand-hosted tables and a
        // wire-provisioned `CreateTable`'s policy-carrying tablet are
        // discovered and hosted/reconfigured/released identically, through
        // the SAME reconciler loop.
        let engines: Vec<MemoryTabletEngines> =
            (0..nodes).map(|_| MemoryTabletEngines::new()).collect();
        // ADR 0061 rung L, C-12 PR 2: skipped for a `NodeRole::Control`
        // node — mirroring `BoundControlNode::start_control_with`'s own doc
        // verbatim ("Deliberately spawns none of: ... the tablet-host
        // reconciler / `auto_split_loop` (nothing to host, no engine to
        // sample)", `crates/animusd/src/lib.rs`). `engines[i]` is still
        // built above for every node uniformly (cheap, `MemoryTabletEngines
        // ::new()` — keeps every node index-aligned across
        // `engines`/`ctxs`/`roles` for `SimCluster::restart`), just never
        // opened by a `Reconciler` on a control-only node.
        for (i, id) in ids.iter().enumerate() {
            if !roles[i].has_data() {
                continue;
            }
            let mut reconciler = build_reconciler(
                ctxs[i].env.clone(),
                engines[i].clone(),
                backend,
                id.clone(),
                ctxs[i].edge.clone(),
            );
            // Opt into CP-data quiescence (ADR 0048) BEFORE this node's
            // reconciler ever hosts anything — see `enable_quiescence`'s own
            // doc (`animus-cp-data::host::Reconciler`) for why this has to
            // happen before the first tablet is hosted, and
            // `SimCluster::new_with_cp_quiescence`'s own doc for why this
            // constructor-time call site is the only place this fixture can
            // make it. `cp_quiesce_after: None` (every caller except
            // `new_with_cp_quiescence`) makes this a no-op, byte-for-byte
            // today's behavior.
            if let Some(after) = cp_quiesce_after {
                reconciler.enable_quiescence(after);
            }
            spawn_reconciler_loop(ctxs[i].clone(), reconciler);
        }

        // ADR 0073 Phase 2 (P2-C): the per-node version feeder, every role.
        for ctx in ctxs.iter() {
            spawn_version_loop(ctx);
        }

        // ADR 0061 rung D4 PR 5: one `animus_node::backup_janitor::
        // backup_janitor_loop` per **control-bearing** node — mirrors
        // `heartbeat_loop`'s own always-on spawn above (D4 PR 1), not
        // `auto_split_loop`'s own opt-in shape (D4 PR 2): this loop's own
        // leader gate (`ControlLeaderHost::control_leader`) already makes
        // it a cheap no-op idle sleep on every non-leader node, so there is
        // no reason to gate spawning it behind an opt-in — but it IS gated
        // on `has_control()` (ADR 0061 rung L, C-12 PR 3): a `NodeRole::
        // Data` node's control handle is `ControlHandle::Remote`, which
        // structurally can never become control-plane leader (`is_leader()`
        // is an inert `false`), so spawning this control-plane-leader-only
        // loop there would be permanent dead weight — production's
        // `BoundDataNode::start_data_with_growth` never spawns it either
        // (verified: `crates/animusd/src/lib.rs`'s data-only bring-up has
        // no `backup_janitor_loop`/`segment_janitor_loop`/`index_backfill_
        // loop` call at all, only `backup_capture`/`backup_restore`/
        // `change_consumer_loop`/`ttl_reaper_loop`/`auto_split_loop`, all
        // data-role- not control-plane-leader-gated).
        for (i, ctx) in ctxs.iter().enumerate() {
            if !roles[i].has_control() {
                continue;
            }
            let env = ctx.env.clone();
            env.spawn_task(backup_janitor::backup_janitor_loop(
                ctx.clone(),
                SIM_FALLBACK_TICK,
            ));
        }

        // ADR 0061 rung G (C-07 PR 5): one `segment_janitor::
        // segment_janitor_loop` per **control-bearing** node — mirrors the
        // backup janitor's own always-on spawn immediately above exactly:
        // this loop's own leader gate (`ctx.edge.leader_handle()` answering
        // `None`) already makes a non-leader's own tick a cheap idle sleep,
        // so there is no reason to gate spawning it behind an opt-in — but
        // it IS gated on `has_control()` (ADR 0061 rung L, C-12 PR 3), the
        // identical reasoning the backup janitor's own gate above states.
        for (i, ctx) in ctxs.iter().enumerate() {
            if !roles[i].has_control() {
                continue;
            }
            let env = ctx.env.clone();
            env.spawn_task(segment_janitor::segment_janitor_loop(
                ctx.clone(),
                segment_janitor_retention,
                SIM_FALLBACK_TICK,
            ));
        }

        // ADR 0061 rung I (C-09 PR 2): one `ttl_reaper::ttl_reaper_loop` per
        // **data-capable** node — mirrors the backup/segment janitors' own
        // always-on spawns immediately above, except gated on `has_data()`
        // (ADR 0061 rung L, C-12 PR 2): `BoundControlNode::
        // start_control_with` never spawns this loop either (it scans
        // `TtlScanHost::led_tablets`, which a control-only node can never
        // have any of — no engine, no hosted tablet). This loop's own
        // leader gate (per-tablet, not per-node) already makes a
        // data-capable node leading nothing this tick a cheap idle
        // scan-nothing sleep, so there is no reason to gate ITS spawn
        // behind an opt-in the way `auto_split_loop` is — only the
        // control-only exclusion is new here.
        for (i, ctx) in ctxs.iter().enumerate() {
            if !roles[i].has_data() {
                continue;
            }
            let env = ctx.env.clone();
            env.spawn_task(ttl_reaper::ttl_reaper_loop(
                ctx.clone(),
                SIM_TTL_SWEEP_INTERVAL,
            ));
        }

        // ADR 0061 rung J (C-10 PR 2): one `index_backfill::
        // index_backfill_loop` per **control-bearing** node — mirrors the
        // backup/segment janitors' own always-on spawns immediately above
        // exactly: this loop's own leader gate (`ControlLeaderHost::
        // control_leader`, the identical gate the backup janitor uses)
        // already makes a non-leader's own tick a cheap idle sleep, so
        // there is no reason to gate spawning it behind an opt-in — but it
        // IS gated on `has_control()` (ADR 0061 rung L, C-12 PR 3), the
        // identical reasoning the backup/segment janitors' own gates above
        // state (production's `start_data_with_growth` never spawns this
        // loop on a data-only node either). Needs no new `Drop`/`restart`
        // handling beyond what every other always-on loop here already
        // gets (issue #753's own discipline) — it captures a plain
        // `ClientCtx` clone, the identical shape every janitor above
        // already captures.
        for (i, ctx) in ctxs.iter().enumerate() {
            if !roles[i].has_control() {
                continue;
            }
            let env = ctx.env.clone();
            env.spawn_task(index_backfill::index_backfill_loop(
                ctx.clone(),
                SIM_FALLBACK_TICK,
            ));
        }

        // ADR 0061 rung L, C-12 PR 3: one `SimEnv`-native mirror-sync loop
        // per `NodeRole::Data` node (`spawn_remote_mirror_sync_loop`,
        // `SimCluster::grow`'s own new mechanism, ADR 0061 rung D4 PR 4 —
        // see that function's own doc for why this can't just call
        // `animusd`'s own `remote_metadata_sync_loop`) — every `NodeRole::
        // Data` node's *only* way to see `Metadata` at all, exactly like a
        // real data-only node's own `ControlHandle::Remote` mirror. Drains
        // `data_remotes` (populated while building `ctxs` above, one entry
        // per `NodeRole::Data` node) now that every `ClientCtx` in `ctxs`
        // exists.
        for (i, remote) in data_remotes {
            spawn_remote_mirror_sync_loop(ctxs[i].clone(), remote, control_seeds.clone());
        }

        // ADR 0061 rung N, C-14 PR 2: at construction every control-bearing
        // node's own id already IS its `controls`-vec index (the
        // control-prefix assert above) — `control_index`/`control_node_ids`
        // just make that mapping explicit and queryable, so growth can
        // diverge from it later without any existing site needing to
        // change. `BTreeMap`, never `HashMap` (ADR 0003).
        let control_index: BTreeMap<u64, usize> = (0..control_count as u64)
            .map(|id| (id, id as usize))
            .collect();
        let control_node_ids: Vec<u64> = (0..control_count as u64).collect();

        let mut cluster = SimCluster {
            sim,
            nodes,
            replication,
            controls,
            control_syskv,
            shared: SimClusterHandle::new(ctxs),
            engines,
            crashed: BTreeSet::new(),
            profiles: BTreeMap::new(),
            cap_logs: Vec::new(),
            auto_split: None,
            backup_store,
            segment_store,
            segment_janitor_retention,
            roles: roles.to_vec(),
            cp_quiesce_after,
            backend,
            control_index,
            control_node_ids,
            node_labels,
        };
        // Let the control group elect before any caller touches it —
        // generous for up to a handful of voters under `SimEnv`'s
        // near-instant elections.
        cluster.sim.run_for(Duration::from_secs(2));
        // ADR 0061 rung D3 PR 2a: populate `Metadata::members` — see
        // `SimCluster::seed_members`'s own doc.
        cluster.seed_members();
        cluster
    }

    /// Populate `Metadata::members` for every node in this cluster (ADR
    /// 0061 rung D3 PR 2a). `SimCluster` used to leave `members`
    /// permanently empty — harmless to every hand-hosted DDL scenario this
    /// module's own tests drive (see the confirmation below), but it blocks
    /// the real, wire-driven `dynamo::create_table` path this rung adds:
    /// `ClientCtx::provision_tablet` reads `meta.members` to size a fresh
    /// table's initial replica set, and would otherwise always come up
    /// empty, so a wire `CreateTable` issued against this fixture could
    /// never actually provision a tablet.
    ///
    /// For every node: `RegisterNode` with a role string matching its own
    /// [`NodeRole`] (`"combined"` for `Both`, `"control"` for `Control` —
    /// **ADR 0061 rung L, C-12 PR 2**: previously hardcoded `"combined"`
    /// for every node, since this method predates per-node roles). A
    /// `"control"` registration is deliberate: `RegisterNode`'s own
    /// `claims_membership` gate (`animus_control::meta`) never inserts into
    /// `members` at all for it (a control-only node can never host a
    /// tablet, so appearing in `members` would make it a placement
    /// candidate and silently corrupt placement the moment it's picked) —
    /// then `UpsertMember { status: Active }`, but **only for a
    /// `has_data()` node**: `UpsertMember` unconditionally inserts/updates
    /// a member row with no `role`-awareness of its own (unlike
    /// `RegisterNode`), so proposing it for a control-only node would
    /// silently reintroduce exactly the placement-candidate hazard the
    /// `"control"` `RegisterNode` role was chosen to avoid — mirroring
    /// production exactly: `BoundControlNode::start_control_with` never
    /// spawns `bootstrap` (the loop that would ever call `UpsertMember` for
    /// this node), so a real control-only node's own id never appears in
    /// `Metadata::members` either. `RegisterNode` alone inserts the member
    /// `Down`; this fixture runs no heartbeat loop
    /// (`heartbeat_loop_live`/the control leader's `detect_loop`) to ever
    /// promote it the way a real cluster's failure detector would, so a
    /// direct `UpsertMember{Active}` is the only way this fixture's members
    /// ever become `Active` at all. It also sets `Member::has_activated`
    /// (`UpsertMember`'s apply arm, sticky once true), so the orphan-member
    /// sweep — not that this fixture runs one either — could never reclaim
    /// the id even if it did. Converged-or-timeout polled, the same shape
    /// `create_table_with_replication`'s own tail uses.
    ///
    /// **Confirmed harmless to every hand-hosted scenario** (verified
    /// against `animus-control`'s own source, not assumed): `reconcile_
    /// placement`/`rebalance_placement` iterate `Metadata::policies`, never
    /// `members` directly, and this fixture never proposes
    /// `SetTabletPolicy` for a hand-hosted table (only `ClientCtx::
    /// provision_tablet`'s own real wire path does) — so populating
    /// `members` here cannot make the reconciler (which this fixture never
    /// runs in the first place — DDL is a direct `RaftNode::propose` bypass,
    /// see the module doc) touch a hand-hosted table's tablet. `cargo test
    /// -p animusd --lib` keeps its identical pass count before and after
    /// this change (240 both before and after, at the time this rung
    /// landed).
    fn seed_members(&mut self) {
        let leader = self.control_leader_index();
        let mut expected_active = BTreeSet::new();
        for n in 0..self.nodes as u64 {
            let id = nid(n);
            let addr = animus_node::sim_addr(&id);
            let role = self.roles[n as usize];
            let has_data = role.has_data();
            // ADR 0061 rung L, C-12 PR 3: the same 3-way role string
            // `SimCluster::new_with_roles_and_segment_janitor_retention`'s
            // own per-node `role_str` uses (`"combined"`/`"control"`/
            // `"data"`) — previously a 2-way `has_data`-derived choice
            // (`"combined"`/`"control"`) that predates `NodeRole::Data`
            // ever reaching this method; `claims_membership`
            // (`animus_control::meta`) only ever special-cases the literal
            // `"control"`, so this was functionally harmless for `Both` vs.
            // `Control`, but would have mislabeled a `NodeRole::Data`
            // node's own `Metadata::node_addrs` row as `"combined"`.
            let role_str = match role {
                NodeRole::Both => "combined",
                NodeRole::Control => "control",
                NodeRole::Data => "data",
            };
            let addrs = NodeAddrs {
                internal: addr.clone(),
                client: addr.clone(),
                intra: addr.clone(),
                admin: addr,
                role: role_str.to_owned(),
            };
            assert!(
                matches!(
                    self.controls[leader].propose(MetaCommand::RegisterNode {
                        node: id.clone(),
                        addrs,
                        labels: self.node_labels.get(&n).cloned().unwrap_or_default(),
                        capacity: None,
                    }),
                    ProposeResult::Accepted { .. }
                ),
                "RegisterNode must be accepted by the current control leader (node={id})"
            );
            if !has_data {
                continue;
            }
            assert!(
                matches!(
                    self.controls[leader].propose(MetaCommand::UpsertMember {
                        node: id.clone(),
                        labels: self.node_labels.get(&n).cloned().unwrap_or_default(),
                        status: NodeStatus::Active,
                    }),
                    ProposeResult::Accepted { .. }
                ),
                "UpsertMember must be accepted by the current control leader (node={id})"
            );
            expected_active.insert(id);
        }
        self.poll_until(Duration::from_secs(5), move |c| {
            c.shared.all_members_active(&expected_active)
        });
    }

    /// The number of nodes this cluster was built with.
    pub(crate) fn node_count(&self) -> usize {
        self.nodes
    }

    /// ADR 0061 rung L, C-12 PR 2/3: `node`'s own [`NodeRole`], as recorded
    /// at construction ([`SimCluster::new`]/[`SimCluster::new_with_roles`],
    /// which since PR 3 can mint a `NodeRole::Data` node directly) or growth
    /// ([`SimCluster::grow`]) — the test-reachable observable behind "this
    /// node runs no control/data plane at all."
    pub(crate) fn role_of(&self, node: u64) -> NodeRole {
        self.roles[node as usize]
    }

    /// A cheap `Clone` of this cluster's [`SimClusterHandle`] — the one
    /// thing a corpus hands into its own concurrently `env.spawn_task`-ed
    /// client-op tasks (ADR 0061 rung D1 step 3). The driver itself
    /// (`crash`/`restart`/`partition`/`heal_all`/`run_for`, plus DDL) stays
    /// on `&mut self` here — see [`SimClusterHandle`]'s own doc for why
    /// those don't move onto the handle too.
    pub(crate) fn handle(&self) -> SimClusterHandle {
        self.shared.clone()
    }

    /// A `SimEnv` for a **client-only** id, disjoint from every node id
    /// this cluster's own `0..nodes` range uses (mirroring `animus_test`'s
    /// `raftkv_linearizable.rs::CLIENT_IDS` convention) — never targeted by
    /// [`SimCluster::crash`]/`restart`/`partition`, so a corpus's own
    /// client-driver task spawned on this env always keeps making progress
    /// (retrying/rotating nodes) regardless of which node it currently
    /// targets. `idx` is the corpus's own client index (`0..clients`);
    /// distinct `idx`s never collide with each other or with a real node id
    /// for any `nodes` this fixture is ever built with (well under this
    /// offset).
    pub(crate) fn client_env(&self, idx: u64) -> SimEnv {
        const CLIENT_ID_BASE: u64 = 10_000;
        self.sim.env(nid(CLIENT_ID_BASE + idx))
    }

    /// Index (in `0..node_count()`) of whichever control `RaftNode`
    /// currently believes it leads, waiting out an election if none does
    /// yet. Panics if no leader emerges within a generous bound — every
    /// scenario this fixture drives keeps the control group itself
    /// healthy (it is never a fault target), so a failure here means the
    /// cluster is broken, not that the caller should retry.
    ///
    /// `pub(crate)` since ADR 0061 rung D3 PR 2a: `sim_cluster_dynamo_
    /// table_ops.rs`'s own control-leader-vs-follower `CreateTable`/
    /// `DeleteTable` regressions need to pick a leader-issued and a
    /// follower-issued target node — the identical "widen only what a
    /// sibling `#[cfg(test)] mod` genuinely needs, nothing else" discipline
    /// this crate's own visibility lesson (`docs/engineering-lessons.md`)
    /// documents.
    pub(crate) fn control_leader_index(&mut self) -> usize {
        for _ in 0..40 {
            if let Some(i) = self.controls.iter().position(RaftNode::is_leader) {
                return i;
            }
            self.sim.run_for(Duration::from_millis(50));
        }
        panic!("control group never elected a leader");
    }

    /// [`SimCluster::control_leader_index`]'s own sibling for a scenario
    /// that has just [`SimCluster::crash`]ed the CURRENT leader and needs
    /// to observe the survivors' real re-election — ADR 0061 rung L, C-12
    /// PR 4b. A crashed control node is muted, not stopped
    /// ([`SimCluster::crash`]'s own doc): nothing ever delivers it a
    /// higher-term vote telling it to step down from a term it already
    /// won, so its own `RaftCore::is_leader()` keeps answering `true`
    /// forever — a plain, unfiltered [`SimCluster::control_leader_index`]
    /// call right after crashing the leader can therefore keep returning
    /// that same crashed node's own index, never noticing the survivors'
    /// real election. `exclude` (the crashed former leader's own index) is
    /// skipped on every poll iteration. Mirrors the identical stale-
    /// self-belief gotcha `sim_cluster_auto_split.rs`'s own module doc
    /// already documents for a CP-data tablet leader's
    /// [`SimCluster::leader_index_of`], generalized here to the control
    /// plane.
    pub(crate) fn control_leader_index_excluding(&mut self, exclude: u64) -> usize {
        for _ in 0..40 {
            if let Some(i) = self
                .controls
                .iter()
                .enumerate()
                .position(|(i, n)| i as u64 != exclude && n.is_leader())
            {
                return i;
            }
            self.sim.run_for(Duration::from_millis(50));
        }
        panic!("control group never elected a new leader excluding node {exclude}");
    }

    /// The number of control-bearing nodes (`self.controls.len()`) — at
    /// CONSTRUCTION, `new_with_roles`'s own control-prefix invariant
    /// guarantees this is exactly the ids `0..this value`; after a
    /// [`SimCluster::grow_control`] call (ADR 0061 rung N, C-14 PR 2) this
    /// is still the live control-plane voter COUNT, but the voter ids
    /// themselves may no longer be a contiguous `0..this value` prefix —
    /// use [`SimCluster::control_index_of`]/[`SimCluster::control_node_id`]
    /// to translate between a node id and its `self.controls`-vec index. A
    /// thin, `&self`-only accessor for a sibling `#[cfg(test)] mod` that
    /// needs to enumerate the control-bearing prefix without reaching the
    /// private `controls` field directly (ADR 0061 rung M, C-13 PR 2).
    pub(crate) fn control_count(&self) -> usize {
        self.controls.len()
    }

    /// The `self.controls`-vec index for `node`, or `None` if `node` is
    /// not (or is no longer) a control-bearing voter this fixture tracks
    /// locally — ADR 0061 rung N, C-14 PR 2. At construction this is
    /// simply `(node < control_count).then_some(node as usize)`; after a
    /// [`SimCluster::grow_control`] call it is a real `BTreeMap` lookup,
    /// since a grown voter's own node id need not equal its position in
    /// `self.controls`. This is the one primitive every site that used to
    /// assume `node_id == self.controls`-index (`SimCluster::restart`'s
    /// own dispatch, most notably) now goes through instead.
    pub(crate) fn control_index_of(&self, node: u64) -> Option<usize> {
        self.control_index.get(&node).copied()
    }

    /// Whether `node`'s own `RaftNode<SimEnv>` currently believes ITSELF the
    /// control-plane leader — a plain, single read of `RaftNode::is_leader`
    /// with **no hidden retry**, unlike [`SimCluster::control_leader_index`]
    /// (which silently `run_for`s up to 2s of virtual time if no leader is
    /// found on its first check). A scenario pinning a narrow post-election
    /// timing window (issue #923) needs to poll leadership in small,
    /// explicit steps of its own choosing without a helper's own retry loop
    /// invisibly consuming part of that window out from under it.
    pub(crate) fn is_control_leader(&self, node: u64) -> bool {
        self.control_index_of(node)
            .is_some_and(|idx| self.controls[idx].is_leader())
    }

    /// Arm a control-plane leadership transfer directly on `from`'s own
    /// `RaftNode<SimEnv>` (`RaftNode::transfer_leadership`) — bypassing the
    /// `POST /admin/control/transfer` HTTP-JSON route entirely, unlike every
    /// other mutating call this fixture drives through [`SimCluster::admin`].
    /// Exists for a scenario that needs the transfer armed without
    /// `SimCluster::admin`'s own `spawn_and_capture` unconditionally burning
    /// a full `OP_BUDGET` (12s) of virtual time regardless of how fast the
    /// request actually resolves (its own doc's "load-bearing for other
    /// consumers" tradeoff) — a scenario pinning a race in a narrow post-
    /// election window (issue #923) needs virtual time to advance by
    /// EXACTLY what the caller asks for, nothing implicit on top. Returns
    /// whether the transfer was armed (mirrors `RaftNode::
    /// transfer_leadership`'s own bool), never blocks/polls for completion —
    /// the caller drives that itself via `run_for`/`control_leader_index`.
    pub(crate) fn transfer_leadership(&mut self, from: u64, to: u64) -> bool {
        let idx = self
            .control_index_of(from)
            .unwrap_or_else(|| panic!("node {from} is not a control-bearing voter"));
        self.controls[idx].transfer_leadership(nid(to))
    }

    /// The node id `self.controls[index]` belongs to — the inverse of
    /// [`SimCluster::control_index_of`] (ADR 0061 rung N, C-14 PR 2).
    /// Panics if `index` is out of range, mirroring a plain `Vec` index
    /// panic (the same discipline every other `self.controls[i]` site in
    /// this file already has). Needed wherever a caller has a
    /// `self.controls`-vec index (e.g. from [`SimCluster::
    /// control_leader_index`], which — unchanged by this rung — still
    /// returns an index, not a node id) and needs the real node id to pass
    /// to another `SimCluster` method (`admin`/`crash`/`restart`/…, all of
    /// which take a plain `u64` node id).
    pub(crate) fn control_node_id(&self, index: usize) -> u64 {
        self.control_node_ids[index]
    }

    /// `node`'s own randomized-election-timeout base
    /// (`RaftNode::election_timeout()`) — every control voter this fixture
    /// builds shares the identical default, so any voter's own value is
    /// representative, but reading `node`'s own removes any doubt for a
    /// caller sizing a `run_for` window relative to a *specific* voter it
    /// is about to partition. Issue #610's own regression
    /// (`sim_cluster_schema_broadcast.rs`) uses this to hold a partition
    /// open just past the window `start_pre_vote` needs to clear that
    /// voter's own `leader()` belief (issue #595).
    pub(crate) fn control_election_timeout(&self, node: u64) -> Duration {
        self.controls[self
            .control_index_of(node)
            .expect("node is not a control voter")]
        .election_timeout()
    }

    /// Whether `node`'s own control `RaftNode::leader()` currently believes
    /// a leader exists — the direct analogue of `ClientCtx::propose_schema`'s
    /// own `self.control.leader()` read on a `Local` control handle.
    /// `pub(crate)` for issue #610's own regression, which needs to observe
    /// one specific follower's transient "no known leader" window (cleared
    /// by `start_pre_vote` on a bare election-timer expiry, issue #595)
    /// rather than the whole group's [`SimCluster::control_leader_index`].
    pub(crate) fn control_knows_leader(&self, node: u64) -> bool {
        self.controls[self
            .control_index_of(node)
            .expect("node is not a control voter")]
        .leader()
        .is_some()
    }

    /// Any control-bearing node index that is NOT the current control-
    /// plane leader — the "dial a follower, not the leader" seed a real
    /// seed/join joiner's own discovery round trip needs to exercise the
    /// relay-to-leader path (ADR 0061 rung M, C-13 PR 2). Panics if the
    /// control group has fewer than two control-bearing voters (nothing to
    /// pick besides the leader itself).
    pub(crate) fn control_follower_index(&mut self) -> u64 {
        let leader = self.control_leader_index() as u64;
        let control_count = self.control_count() as u64;
        (0..control_count)
            .find(|&i| i != leader)
            .unwrap_or_else(|| {
                panic!(
                    "no control follower available (only {control_count} control-bearing \
                 node(s), leader={leader})"
                )
            })
    }

    /// Drive the simulator forward in `step`-sized increments, calling
    /// `done(self)` after each, until it returns `true` or `budget` is
    /// exhausted — the converged-or-timeout idiom root `CLAUDE.md`'s
    /// Testing rule requires for every eventual property in this repo,
    /// generalized into one shared helper so `create_table`'s own setup
    /// waits and every test's convergence assertions share one
    /// implementation.
    fn poll_until(&mut self, budget: Duration, mut done: impl FnMut(&Self) -> bool) {
        const STEP: Duration = Duration::from_millis(50);
        let mut elapsed = Duration::ZERO;
        loop {
            if done(self) {
                return;
            }
            assert!(
                elapsed < budget,
                "condition did not converge within {budget:?} (seed={})",
                self.sim.seed()
            );
            self.sim.run_for(STEP);
            elapsed += STEP;
        }
    }

    /// [`SimCluster::create_table_with_replication`] at this cluster's own
    /// default replication factor (the `replication` passed to
    /// [`SimCluster::new`]).
    pub(crate) fn create_table(&mut self, table: &str) -> TabletId {
        self.create_table_with_replication(table, self.replication)
    }

    /// Create `table` (a composite `(pk, sk)` schema, both `S`/string
    /// attributes — see `item_key`'s own doc), targeting the first
    /// `replication` node ids (`0..replication`) as its tablet's initial
    /// replica set. DDL is seeded by proposing directly on the control
    /// group's current leader; this call drives the simulator itself
    /// (never requires a caller-side `run_for`) and returns only once
    /// every node's own `Metadata` shows the table **and** the tablet's
    /// freshly hosted group has elected a leader — so a caller's very next
    /// `put`/`get` can rely on both being true immediately.
    ///
    /// **Since ADR 0061 rung D4 PR 1, this no longer constructs a
    /// `RaftKvNode` by hand** — it provisions the tablet the same way a
    /// wire-issued `CreateTable` does (`CreateTableSchema`/`CreateTablet`
    /// plus a `MetaCommand::SetTabletPolicy`, mirroring `ClientCtx::
    /// provision_tablet`'s own shape) and waits for every node's own real
    /// `host::Reconciler` (see the module doc) to discover and host it.
    /// The policy's own recorded replication factor is `replication`
    /// itself, not the wire path's fixed `MAX_REPLICATION_FACTOR` — this
    /// preserves the pre-existing "exactly `replication` replicas, on
    /// nodes `0..replication`" contract for a caller wanting a specific
    /// factor different from what a real `CreateTable` would pick.
    pub(crate) fn create_table_with_replication(
        &mut self,
        table: &str,
        replication: usize,
    ) -> TabletId {
        assert!(
            (1..=self.nodes).contains(&replication),
            "replication must be between 1 and the node count"
        );
        self.create_table_on(table, (0..replication as u64).collect())
    }

    /// [`create_table_with_replication`](Self::create_table_with_replication)
    /// with an explicit replica set (node indices), so a cell can spread
    /// tablets over every node instead of always the first `replication`
    /// (ADR 0079 step 1: the data-bearing node-loss cell).
    pub(crate) fn create_table_on(&mut self, table: &str, replicas: Vec<u64>) -> TabletId {
        let replication = replicas.len();
        assert!(
            replicas.iter().all(|&n| (n as usize) < self.nodes),
            "replica index out of range"
        );
        let replica_ids: Vec<NodeId> = replicas.iter().copied().map(nid).collect();

        let leader = self.control_leader_index();
        // ADR 0061 rung D3 PR 2a fix: derive the fresh id from this leader's
        // own **live** `Metadata` (`next_free_tablet_id`), never a
        // fixture-local counter — a real finding from this rung's own work,
        // not a pre-existing concern: before this rung, every `SimCluster`
        // test used *either* this hand-hosted path *or* the wire-provisioned
        // path (`ClientCtx::provision_tablet`, which already reads
        // `Metadata::next_free_tablet_id()` fresh), never both in the same
        // cluster. This module's own `list_tables_sorts_paginates_and_
        // excludes_gsi_hidden_tables` test is the first to mix them (three
        // wire-created tables, then one hand-hosted one) and is what
        // surfaced the bug: a fixture-local counter starting at 1 and
        // incrementing only on THIS method's own calls collided with
        // `TabletId(1)` already minted by the first wire-created table,
        // silently wedging the hand-hosted `CreateTablet` propose behind a
        // "tablet already exists" rejection until this method's own
        // `poll_until` timed out. See `docs/engineering-lessons.md`'s
        // matching entry.
        let tablet = self.controls[leader].metadata().next_free_tablet_id();
        let schema = TableSchema::composite("pk", ColumnType::String, "sk", ColumnType::String);
        assert!(
            matches!(
                self.controls[leader].propose(MetaCommand::CreateTableSchema {
                    table: table.to_owned(),
                    schema,
                }),
                ProposeResult::Accepted { .. }
            ),
            "CreateTableSchema must be accepted by the current control leader (table={table})"
        );
        assert!(
            matches!(
                self.controls[leader].propose(MetaCommand::CreateTablet {
                    tablet,
                    table: Some(table.to_owned()),
                    range: KeyRange::whole(),
                    replicas: replica_ids.clone(),
                }),
                ProposeResult::Accepted { .. }
            ),
            "CreateTablet must be accepted by the current control leader (table={table})"
        );
        // ADR 0061 rung D4 PR 1: attach a placement policy — the signal
        // every node's own `host::Reconciler` hosts a tablet off of
        // (`Tablet.replicas.contains(&base_id)` alone isn't enough; see
        // `host.rs`'s own `plan` doc: only a *policy-carrying* tablet is
        // this fixture's live territory at all, matching the real
        // `reconcile_placement`/`rebalance_placement` gate). Proposed
        // against a freshly re-resolved leader (the earlier one may have
        // changed while the two proposals above committed).
        let leader = self.control_leader_index();
        assert!(
            matches!(
                self.controls[leader].propose(MetaCommand::SetTabletPolicy {
                    tablet,
                    policy: Some(PlacementPolicy::simple("cp-rf", replication)),
                }),
                ProposeResult::Accepted { .. }
            ),
            "SetTabletPolicy must be accepted by the current control leader (table={table})"
        );

        // Converged-or-timeout: every node's own control read must show
        // the freshly seeded schema/tablet before this fixture waits on
        // any node's own reconciler to have hosted it.
        self.poll_until(Duration::from_secs(5), |c| {
            c.shared.all_have_table_tablet(table)
        });

        self.shared.insert_tablet(
            tablet,
            TabletInfo {
                table: table.to_owned(),
                replicas: replicas.clone(),
            },
        );

        // Let every node's own reconciler discover and host the fresh
        // policy-carrying tablet, then let the freshly formed group elect
        // a leader — same converged-or-timeout shape as before, never a
        // fixed sleep, just no longer built by this method's own hand.
        self.poll_until(Duration::from_secs(5), move |c| {
            replicas
                .iter()
                .any(|&n| c.shared.is_leader_local(n, tablet))
        });

        tablet
    }

    /// The tablet id [`SimCluster::create_table`] minted for `table`, if
    /// this fixture created one (this fixture never splits a table, so the
    /// mapping is always 1:1 and stable for the table's whole lifetime).
    pub(crate) fn tablet_of(&self, table: &str) -> Option<TabletId> {
        self.shared.tablet_of(table)
    }

    /// The node id currently hosting `tablet`'s own leader replica, if
    /// any one of its known replicas believes it leads (there is at most
    /// one true leader at a time; a stale double-belief during an
    /// election is possible but transient — callers wanting a stable
    /// answer should poll via [`SimCluster::run_for`] first).
    pub(crate) fn leader_of(&self, tablet: TabletId) -> Option<NodeId> {
        self.leader_index_of(tablet).map(nid)
    }

    /// [`SimCluster::leader_of`]'s own plain-`u64` sibling — every other
    /// method on this fixture (`put`/`get`/`crash`/`restart`/…) addresses a
    /// node by this same index (see the struct's own doc for why: `nid`'s
    /// concrete string encoding, `"n{n}"`, is `animus-env`'s own
    /// implementation detail, not something a caller of this fixture
    /// should ever need to parse back out of a `NodeId` to get a usable
    /// index again).
    pub(crate) fn leader_index_of(&self, tablet: TabletId) -> Option<u64> {
        self.shared.leader_index_of(tablet)
    }

    /// ADR 0061 rung D4 PR 2: whether `node`'s own local `CpGroup` handle
    /// for `tablet` currently believes IT leads — the exact fact
    /// `auto_split_loop`'s own `ctx.edge.cp_leader(tablet)` gate is built
    /// on (a `None` there is this same predicate answering `false`). A thin
    /// public wrapper over `SimClusterHandle::is_leader_local`, which
    /// [`SimCluster::leader_index_of`] already uses internally.
    pub(crate) fn is_leader_local(&self, node: u64, tablet: TabletId) -> bool {
        self.shared.is_leader_local(node, tablet)
    }

    /// `node`'s own live-voter belief (`ClientCtx::control.config()`,
    /// `animus_node::control_handle::ControlHandle::config`) — ADR 0061
    /// rung L, C-12 PR 4a: the fixture-side primitive
    /// `data_node_observes_live_control_voters_after_a_fresh_fetch`
    /// (`tests/data_only.rs`) needs, which no other `SimCluster` accessor
    /// exposes. For a control-bearing (`Local`) node this is always
    /// `Some(raft.config())` — this node's own real, always-current Raft
    /// config. For a `NodeRole::Data` node's `Remote` handle it is `None`
    /// until at least one `Status`/`WatchMetadata` round trip has landed
    /// (`RemoteControlClient::control_voters`, populated by
    /// `spawn_remote_mirror_sync_loop`'s own `observe`/`observe_delta`
    /// calls), then the last-observed live voter set — the wire-fetched
    /// fact, never a local belief, which is exactly what that test's own
    /// name means by "a fresh fetch."
    pub(crate) fn control_voters(&self, node: u64) -> Option<BTreeSet<NodeId>> {
        self.shared.ctx(node).control.config()
    }

    /// **ADR 0073 Phase 2 (P2-A), residual risk #1**: a snapshot of `node`'s
    /// own control `RaftNode`'s leader-local version observation table
    /// (`RaftNode::version_observations`) — what that node has heard of every
    /// peer's advertised range/build off its inbound control envelopes.
    /// Meaningful on the control leader. `node` must be control-bearing.
    pub(crate) fn control_version_observations(
        &self,
        node: u64,
    ) -> BTreeMap<NodeId, animus_control::version_observe::VersionObservation> {
        let idx = self
            .control_index_of(node)
            .unwrap_or_else(|| panic!("node {node} is not control-bearing"));
        self.controls[idx].version_observations()
    }

    /// ADR 0073 Phase 2 (P2-C): make `node` run "a binary" supporting
    /// `range` (`None` = a Phase 1 binary: empty handshake `ext`, never
    /// evaluates the era, never self-reports). Does all three things a binary
    /// is: the node's own version profile (what its `version_wiring_loop` and
    /// admin view use), its control `RaftNode`'s own range + build (when
    /// control-bearing; a data-only node has no `RaftNode`), and the
    /// simulated network `ext` its peers observe (`Simulator::
    /// set_network_ext_for`). Takes effect immediately, no restart needed.
    pub(crate) fn set_node_version(
        &mut self,
        node: u64,
        range: Option<animus_control::version::VersionRange>,
    ) {
        let ctx = self.shared.ctx(node);
        let build = version_wiring::BUILD.to_string();
        ctx.edge
            .version()
            .set_profile(version_wiring::VersionProfile {
                range,
                build: build.clone(),
            });
        if let Some(idx) = self.control_index_of(node) {
            self.controls[idx].set_own_build(build.clone());
            self.controls[idx].set_own_version_range(range);
        }
        self.sim
            .set_network_ext_for(ctx.env.node_id(), version_wiring::ext_for(range, &build));
    }

    /// Set ONLY a control-bearing node's `RaftNode` own range, leaving its
    /// profile and network `ext` alone — a test hook to switch the leader's
    /// era upkeep (`era_on_proposals`) off while the (sticky) era stays on, so
    /// a test can prove a node's own self-report lands through the relay path
    /// and not merely through the leader noticing a changed `ext`.
    pub(crate) fn set_raft_own_range(
        &mut self,
        node: u64,
        range: Option<animus_control::version::VersionRange>,
    ) {
        let idx = self
            .control_index_of(node)
            .unwrap_or_else(|| panic!("node {node} is not control-bearing"));
        self.controls[idx].set_own_version_range(range);
    }

    /// [`set_node_version`](Self::set_node_version) for every node.
    pub(crate) fn set_all_node_versions(
        &mut self,
        range: Option<animus_control::version::VersionRange>,
    ) {
        for node in 0..self.nodes as u64 {
            self.set_node_version(node, range);
        }
    }

    /// The node's own `ClusterFeatures` handle (ADR 0073 Phase 2, P2-C): the
    /// one handle every gated emitter consults.
    pub(crate) fn features(&self, node: u64) -> animus_control::version::ClusterFeatures {
        self.shared.ctx(node).edge.version().features.clone()
    }

    /// The control `RaftNode`'s own feature handle (the one its `propose`
    /// consults), distinct from the node-level handle of
    /// [`features`](Self::features) that the wire/relay emitters use.
    pub(crate) fn control_features(&self, node: u64) -> animus_control::version::ClusterFeatures {
        let idx = self
            .control_index_of(node)
            .unwrap_or_else(|| panic!("node {node} is not control-bearing"));
        self.controls[idx].features()
    }

    /// The feature-gate handle of every CP group `node` currently hosts, in
    /// tablet order (ADR 0073 Phase 2, P2-C): what the node's reconciler
    /// injected into each `RaftKvNode`.
    pub(crate) fn hosted_group_features(
        &self,
        node: u64,
    ) -> Vec<animus_control::version::ClusterFeatures> {
        self.shared
            .ctx(node)
            .edge
            .hosted_groups()
            .iter()
            .map(|(_, g)| g.features())
            .collect()
    }

    /// The applied index each other replica of `tablet` last reported to
    /// `tablet`'s leader (issue #1330, `Gate::FollowerAppliedIndex`): `(leader
    /// node, [(replica node, reported index)])`, `None` while no node leads.
    pub(crate) fn leader_peer_applied(&self, tablet: TabletId) -> Option<LeaderPeerApplied> {
        let leader = self.leader_index_of(tablet)?;
        let groups = self.shared.ctx(leader).edge.hosted_groups();
        let (_, g) = groups.iter().find(|(t, _)| *t == tablet)?;
        Some((
            leader,
            self.shared
                .replicas_of(tablet)
                .into_iter()
                .filter(|&n| n != leader)
                .map(|n| (n, g.peer_applied_index(&nid(n))))
                .collect(),
        ))
    }

    /// One metric's current value on `node` (the node's aggregated control +
    /// data sinks, as `/admin/metrics` reports it).
    pub(crate) fn metric(&self, node: u64, metric: animus_env::Metric) -> u64 {
        self.shared.ctx(node).metrics_json().0[metric.name()]
    }

    /// One metric's current value in `node`'s `SimEnv::metrics()` sink: where
    /// every hosted `RaftKvNode` and the ADR 0078 campaign governor and load
    /// monitor record (a different sink from [`SimCluster::metric`]'s, see
    /// this fixture's `node_metrics` note).
    pub(crate) fn env_metric(&self, node: u64, metric: animus_env::Metric) -> u64 {
        self.sim.env(nid(node)).metrics().get(metric)
    }

    /// The node's version halt reason, if its feeder latched one.
    pub(crate) fn version_halt(&self, node: u64) -> Option<String> {
        self.shared.ctx(node).edge.version().halt.get()
    }

    /// **C-13 / ADR 0061 rung M PR 6**: `(commit_index, engine_applied_index)`
    /// read directly off `node`'s own local control `RaftNode<SimEnv>` —
    /// bypasses the `/admin/raft` HTTP-JSON round trip entirely (unlike
    /// [`SimCluster::admin`], which always burns a full `OP_BUDGET` virtual-
    /// time jump internally — [`SimCluster::spawn_and_capture`]'s own doc —
    /// making it useless for observing a narrow, `Duration`-scale timing
    /// window). This is what lets a scenario reproduce the real `tests/
    /// control_membership_admin_races_a_control_only_self_registration_and_
    /// still_converges`-style "committed but not yet locally applied on
    /// this leader specifically" window (ADR 0038's async apply task lagging
    /// a leader's own just-committed entry) deterministically, by stepping
    /// [`SimCluster::run_for`] in small increments between reads instead of
    /// polling a real `/admin/raft` at real-clock cadence the way the
    /// real-socket test does. `node` must be control-bearing (a
    /// `NodeRole::Data` node has no local `RaftNode` at all). **ADR 0061
    /// rung N, C-14 PR 2**: `node` is a node id, resolved to its
    /// `self.controls`-vec index via [`SimCluster::control_index_of`]
    /// rather than used as the index directly — byte-identical behavior
    /// for a construction-time node (where the two coincide), correct for
    /// a voter minted past construction via [`SimCluster::grow_control`]
    /// too. Panics with the same message either way if `node` isn't
    /// control-bearing.
    pub(crate) fn control_raft_indices(&self, node: u64) -> (u64, u64) {
        let idx = self
            .control_index_of(node)
            .unwrap_or_else(|| panic!("control_raft_indices: node {node} is not control-bearing"));
        let raft = &self.controls[idx];
        (raft.commit_index(), raft.engine_applied_index())
    }

    /// Test-only (ADR 0073 P2-D): `node`'s control `RaftNode` last log index,
    /// so a corpus can prove a capped (Phase 1) replica never appended a batch
    /// it was meant to drop.
    pub(crate) fn control_last_log_index(&self, node: u64) -> u64 {
        let idx = self.control_index_of(node).unwrap_or_else(|| {
            panic!("control_last_log_index: node {node} is not control-bearing")
        });
        self.controls[idx].last_log_index()
    }

    /// **C-13 / ADR 0061 rung M PR 4**: `node`'s own current `client_route`
    /// map's key set — the sim-native equivalent of a real node's own
    /// `GET /admin/peers` response (this fixture never binds an admin HTTP
    /// listener at all, so there is no literal endpoint a converted test
    /// could poll; `client_route`'s own key set IS the underlying data that
    /// response is derived from on a real node — every node this one
    /// currently knows how to route a client request to). See
    /// [`join_via_seed_with_role`](Self::join_via_seed_with_role)'s own doc
    /// on the route-table fork for how a joiner's entry lands here (a
    /// direct patch on every pre-existing node) and how the joiner's own
    /// map is populated (derived from its `JoinInfo` discovery reply).
    pub(crate) fn client_route_ids(&self, node: u64) -> BTreeSet<NodeId> {
        self.shared
            .ctx(node)
            .client_route
            .lock()
            .expect("client route poisoned")
            .keys()
            .cloned()
            .collect()
    }

    /// `node`'s own view of the replicated control-plane `Metadata` —
    /// `ClientCtx::effective_metadata`'s exact read, so a caller can
    /// assert on tablet placement / schema visibility per node.
    pub(crate) fn metadata(&self, node: u64) -> Metadata {
        self.shared.metadata(node)
    }

    /// See `SimClusterHandle::cluster_version_view` (no simulated time passes).
    pub(crate) fn cluster_version_view(&self, node: u64) -> serde_json::Value {
        self.shared.cluster_version_view(node)
    }

    /// See `SimClusterHandle::roll_health_view` (no simulated time passes).
    pub(crate) fn roll_health_view(&self, node: u64) -> serde_json::Value {
        self.shared.roll_health_view(node)
    }

    /// See `SimClusterHandle::roll_health_over` (verdict over a snapshot).
    pub(crate) fn roll_health_over(&self, node: u64, meta: &Metadata) -> serde_json::Value {
        self.shared.roll_health_over(node, meta)
    }

    /// Whether **every replica of every tablet** hosted across the cluster's
    /// nodes has its own engine caught up to the highest commit index any
    /// replica of that tablet reports, with every voter actually reporting
    /// (a tablet with fewer reporting replicas than voters is a replica not
    /// hosted yet). `Err` carries a per-replica dump for the timeout message.
    /// Covers GSI/LSI rows too: index rows live in their base tablet's own
    /// engine, so they are not separate Raft groups.
    fn replicas_caught_up(&self) -> Result<(), String> {
        /// `(max commit, per-node (node, applied), max voter count)`.
        type TabletProgress = (u64, Vec<(u64, u64)>, usize);
        // tablet -> (max commit, per-node applied, max voter count)
        let mut tablets: BTreeMap<TabletId, TabletProgress> = BTreeMap::new();
        for node in 0..self.node_count() as u64 {
            // A crashed (muted) node cannot catch up; its stale replica of a
            // group that was repaired away from it is not a progress signal.
            if self.crashed.contains(&node) {
                continue;
            }
            for (t, commit, applied, voters) in self.shared.replica_progress(node) {
                let e = tablets.entry(t).or_insert((0, Vec::new(), 0));
                e.0 = e.0.max(commit);
                e.1.push((node, applied));
                e.2 = e.2.max(voters);
            }
        }
        let behind: Vec<String> = tablets
            .iter()
            .filter(|(_, (commit, applied, voters))| {
                *voters == 0 || applied.len() < *voters || applied.iter().any(|(_, a)| a < commit)
            })
            .map(|(t, (commit, applied, voters))| {
                format!("{t:?}: max_commit={commit} voters={voters} applied(node,idx)={applied:?}")
            })
            .collect();
        if tablets.is_empty() {
            Err("no tablet hosted anywhere".to_owned())
        } else if behind.is_empty() {
            Ok(())
        } else {
            Err(behind.join("; "))
        }
    }

    /// Converged-or-timeout poll (virtual time, 50ms steps, 20s budget)
    /// until [`replicas_caught_up`](Self::replicas_caught_up): every
    /// replica's own `engine_applied_index` >= its tablet's highest
    /// `commit_index`. The `SimCluster` twin of the real-socket
    /// `tests/support::await_replicas_caught_up` (#1128).
    ///
    /// Needed before any multi-node / rotating-replica **eventual**
    /// (`ConsistentRead: false`) read walk: polling each node's *address*
    /// proves only that whichever replica answered was complete then. The
    /// ADR 0055 gate (`stale_read_ready`) is replica-local
    /// (`engine_applied >= own commit_index`), and a follower learns the
    /// commit index only from the leader's next AppendEntries, so it can
    /// pass the gate one entry behind and serve a short page. See
    /// `docs/lessons/testing/2026-09-30-polling-every-node-address-does-
    /// not-prove-every-replica-caught-up.md`. Reads node state directly, not
    /// via `/admin/raftkv`, so it burns no `OP_BUDGET`.
    pub(crate) fn await_replicas_caught_up(&mut self, what: &str) {
        let mut last = String::new();
        for _ in 0..400 {
            match self.replicas_caught_up() {
                Ok(()) => return,
                Err(dump) => last = dump,
            }
            self.run_for(Duration::from_millis(50));
        }
        panic!(
            "{what}: replicas never caught up to their tablet's commit index (seed={}): {last}",
            self.seed()
        );
    }

    /// [`SimClusterHandle::lsm_memtable_totals`]'s driver-callable twin.
    pub(crate) fn lsm_memtable_totals(&self, node: u64) -> (usize, usize, usize) {
        self.shared.lsm_memtable_totals(node)
    }

    /// [`SimClusterHandle::quiesced_counts`]'s driver-callable twin
    /// (C-17 Tier 1).
    pub(crate) fn quiesced_counts(&self, node: u64) -> (usize, usize) {
        self.shared.quiesced_counts(node)
    }

    /// [`SimClusterHandle::group_leads_terms`]'s driver-callable twin.
    pub(crate) fn group_leads_terms(&self, node: u64) -> Vec<(TabletId, bool, u64)> {
        self.shared.group_leads_terms(node)
    }

    /// [`SimClusterHandle::group_states`]'s driver-callable twin.
    pub(crate) fn group_states(&self, node: u64) -> Vec<String> {
        self.shared.group_states(node)
    }

    /// Issue #1380: the txn-tracker entry counts and Raft commit index of
    /// `node`'s replica of `tablet`, as a pure local read (no virtual time):
    /// `None` when `node` hosts no replica.
    pub(crate) fn txn_tracker_state(
        &self,
        node: u64,
        tablet: TabletId,
    ) -> Option<(animus_cp_data::TxnTrackerCounts, u64)> {
        let groups = self.shared.ctx(node).edge.hosted_groups();
        let (_, g) = groups.iter().find(|(t, _)| *t == tablet)?;
        Some((g.txn_tracker_counts(), g.commit_index()))
    }

    /// [`SimClusterHandle::hosted_tablets`]'s own driver-callable twin.
    pub(crate) fn hosted_tablets(&self, node: u64) -> BTreeSet<TabletId> {
        self.shared.hosted_tablets(node)
    }

    /// ADR 0061 rung D4 PR 5: the ONE shared `SimSegmentStore` every node's
    /// own `ClientCtx::backup_store` wraps a clone of — a cheap `Clone`
    /// (its own state lives behind an `Arc<Mutex<..>>`), so a caller can
    /// inspect it directly (`SimSegmentStore::stored_ids`/`get`, both
    /// plain sync/async methods needing no simulator drive for a genuine
    /// read of already-landed state) without going through any one node's
    /// own `ClientCtx`.
    pub(crate) fn backup_store(&self) -> SimSegmentStore {
        self.backup_store.clone()
    }

    /// ADR 0061 rung G (C-07 PR 2): the ONE shared `SimSegmentStore` every
    /// node's own `ClientCtx::segment_store` wraps a clone of — mirrors
    /// [`SimCluster::backup_store`] exactly, for the DynamoDB Streams
    /// segment store instead of the on-demand backup store. A cheap
    /// `Clone` (`Arc<Mutex<..>>`-backed), so a caller can inspect it
    /// directly (`SimSegmentStore::stored_ids`/`get`) to confirm a sealed
    /// shard's own segment object actually landed, without going through
    /// any one node's own `ClientCtx`.
    pub(crate) fn segment_store(&self) -> SimSegmentStore {
        self.segment_store.clone()
    }

    /// Durably `put` a backup object directly into this cluster's shared
    /// `SimSegmentStore` (ADR 0061 rung D4 PR 5) — the corpus's own way to
    /// place a real manifest/data object under a backup id before proposing
    /// its catalog transitions on the control leader, mirroring
    /// `backup_capture.rs`/`backup_completion.rs`'s own production `put`
    /// call. Driven via [`SimCluster::spawn_and_capture`] on node 0's own
    /// env — which node spawns it on is arbitrary (`SimSegmentStore` draws
    /// off the `Simulator`'s one shared RNG stream regardless of which
    /// node's handle is used, and `put` sends no network message), the
    /// same "any env will do" reasoning [`SimCluster::client_env`] states
    /// for a client-only id.
    pub(crate) fn seed_backup_object(&mut self, id: &str, bytes: &[u8]) {
        let store = self.backup_store.clone();
        let (id, bytes) = (id.to_owned(), bytes.to_vec());
        self.spawn_and_capture(0, async move {
            use animus_env::SegmentStore;
            store.put(&id, &bytes).await.expect("seed backup object")
        });
    }

    /// `node`'s own live `animus_node::backup_janitor::JanitorProgress`
    /// snapshot (ADR 0061 rung D4 PR 5, roadmap U-07) — the identical
    /// `GET /admin/backup-store` reads back in production, a plain
    /// synchronous lock/clone/drop (never held across an `.await`,
    /// `client_ctx_host.rs`'s own `BackupJanitorProgressHost` impl).
    pub(crate) fn backup_janitor_progress(
        &self,
        node: u64,
    ) -> animus_node::backup_janitor::JanitorProgress {
        self.shared
            .ctx(node)
            .backup_janitor_progress
            .lock()
            .expect("backup janitor progress poisoned")
            .clone()
    }

    /// `node`'s own live `segment_janitor::SegmentJanitorProgress` snapshot
    /// (ADR 0061 rung G, C-07 PR 5) — mirrors [`SimCluster::backup_janitor_
    /// progress`] exactly (the identical `GET /admin/gc` read in
    /// production, a plain synchronous lock/clone/drop — never held across
    /// an `.await`, `segment_janitor.rs`'s own `update_segment_janitor_
    /// progress`).
    pub(crate) fn segment_janitor_progress(
        &self,
        node: u64,
    ) -> segment_janitor::SegmentJanitorProgress {
        self.shared
            .ctx(node)
            .segment_janitor_progress
            .lock()
            .expect("segment janitor progress poisoned")
            .clone()
    }

    /// `tablet`'s own private engine on node `node` (ADR 0050 rung 1) —
    /// get-or-create through the SAME [`MemoryTabletEngines`] registry the
    /// node's own `Reconciler` opens from (ADR 0061 rung D4 PR 1, C-04 D4
    /// PR 3), mirroring `animus-cp-data/tests/reconciler_corpus.rs::
    /// Cluster::storage`'s own convention exactly: a reclaimed tablet's
    /// engine reads back **empty** (a fresh, just-recreated `MemoryEngine`),
    /// which is what a drop-table GC assertion actually wants to see — the
    /// real proof that `HostAction::Reclaim`'s teardown deleted the
    /// tablet's own data, not merely a `Metadata`/hosted-set bookkeeping
    /// check. `node` may host no replica of `tablet` at all (or never has)
    /// — this still returns a valid, empty engine rather than panicking,
    /// same as the production registry.
    pub(crate) fn storage(&self, node: u64, tablet: TabletId) -> MemoryEngine {
        self.engines[node as usize].engine(tablet)
    }

    /// ADR 0061 rung D4 PR 2: opt this cluster into the auto-split trigger
    /// — spawns [`auto_split_loop`] on EVERY node, right now (mirroring
    /// [`SimCluster::new`]'s own `heartbeat_loop` spawn, D4 PR 1, exactly
    /// — a loop spawned this way starts sleeping for `AUTO_SPLIT_INTERVAL`
    /// immediately, so calling this before or after any writes is
    /// equally fine). **OFF by default** — every scenario that never
    /// calls this pays nothing extra: no loop is spawned, so there is
    /// nothing to poll and nothing to skip. `thresholds` is stored (this
    /// struct's own `auto_split` field) so a later [`SimCluster::restart`]
    /// respawns the identical configuration on the restarted node — its
    /// `Simulator::stop` drops every task the node owned, including this
    /// one, exactly like `heartbeat_loop`/the reconciler loop.
    pub(crate) fn set_auto_split_thresholds(&mut self, thresholds: AutoSplitThresholds) {
        self.auto_split = Some(thresholds);
        for node in 0..self.nodes as u64 {
            self.spawn_auto_split(node, thresholds);
        }
    }

    /// Spawn one [`auto_split_loop`] task on `node`'s own env, closed over
    /// a fresh clone of `node`'s own current `ClientCtx` — the identical
    /// "clone the ctx, spawn on its own env" shape [`SimCluster::restart`]
    /// already uses for `heartbeat_loop`.
    fn spawn_auto_split(&self, node: u64, thresholds: AutoSplitThresholds) {
        let ctx = self.shared.ctx(node);
        let env = ctx.env.clone();
        env.spawn_task(auto_split_loop(ctx, thresholds));
    }

    /// ADR 0065 §5(b): `node`'s own current `ClientCtx::
    /// any_table_throughput` flag — a relaxed load, matching the flag's
    /// own real-request read. Test-only accessor proving the flag's
    /// recompute points (`SimCluster::set_table_throughput`'s tail call to
    /// [`SimClusterHandle::recompute_any_table_throughput_all`]) actually
    /// flip it, both directions.
    pub(crate) fn any_table_throughput(&self, node: u64) -> bool {
        self.shared
            .ctx(node)
            .any_table_throughput
            .load(std::sync::atomic::Ordering::Relaxed)
    }

    /// ADR 0065's test-reachable hook: set `node`'s cluster-wide default
    /// throttle limits — `None`/`None` (every node's own default) means
    /// `PAY_PER_REQUEST`, unthrottled. See `ClientCtx::set_throttle_
    /// defaults`'s own doc for why this exists at all (step 4's real
    /// config surface doesn't yet).
    pub(crate) fn set_throttle_defaults(
        &self,
        node: u64,
        read_units: Option<u64>,
        write_units: Option<u64>,
    ) {
        self.shared
            .set_throttle_defaults(node, read_units, write_units);
    }

    /// [`SimCluster::set_throttle_defaults`] on every node at once — the
    /// shape a real cluster-wide config knob would have, once step 4 adds
    /// one.
    pub(crate) fn set_throttle_defaults_all(
        &self,
        read_units: Option<u64>,
        write_units: Option<u64>,
    ) {
        for node in 0..self.nodes as u64 {
            self.set_throttle_defaults(node, read_units, write_units);
        }
    }

    /// ADR 0065 §5(b), W-08 step 4: set (or clear, `spec: None`) `table`'s
    /// own **per-table** provisioned throughput — `MetaCommand::
    /// SetTableThroughput`, proposed on the control group's current leader
    /// and converged-or-timeout polled across every node, the identical
    /// shape [`SimCluster::create_table_with_replication`]'s own tail uses.
    /// Overrides [`SimCluster::set_throttle_defaults_all`]'s cluster-wide
    /// default for this table (ADR 0065 Decision 5(b)) — `ClientCtx::
    /// throttle_limits_for` reads this back before falling through to it.
    pub(crate) fn set_table_throughput(
        &mut self,
        table: &str,
        spec: Option<animus_control::ProvisionedThroughput>,
    ) {
        let leader = self.control_leader_index();
        let outcome = self.controls[leader].propose(MetaCommand::SetTableThroughput {
            table: table.to_owned(),
            spec,
        });
        assert!(
            matches!(outcome, ProposeResult::Accepted { .. }),
            "SetTableThroughput must be accepted by the current control leader (table={table})"
        );
        self.poll_until(Duration::from_secs(5), |c| {
            c.shared.all_have_table_throughput(table, spec.as_ref())
        });
        self.shared.recompute_any_table_throughput_all();
    }

    /// Re-run, on every node, the "anything throttled" flag recompute that
    /// production's metadata-watch loop (`index_drain`) performs each tick and
    /// this fixture never spawns: for a test that changed throttle-relevant
    /// catalog state through a path other than `set_table_throughput` (e.g.
    /// an MREC per-replica read override).
    pub(crate) fn recompute_throttle_flags(&self) {
        self.shared.recompute_any_table_throughput_all();
    }

    /// Enable point-in-time recovery (PITR, ADR 0059 §9) for `table` —
    /// `MetaCommand::UpdateContinuousBackups{enabled: true}`, proposed on
    /// the control group's current leader and converged-or-timeout polled
    /// across every node, the identical shape
    /// [`SimCluster::set_table_throughput`]'s own tail uses. Issue #993: a
    /// sim-native bypass of the wire's own `UpdateContinuousBackups`
    /// (`dynamo::update_continuous_backups`) — that function is still
    /// `ProdEnv`-only (no `dispatch_item_op`/`dispatch_table_op` arm exists
    /// for `Operation::UpdateContinuousBackups` yet, a documented residual
    /// this crate's own C-08/C-10 close-outs both name), so this proposes
    /// the same `MetaCommand` directly the identical way
    /// [`SimCluster::set_table_throughput`]/[`SimCluster::
    /// create_table_with_replication`] already bypass the wire for their
    /// own DDL. `wall_ms` is drawn from the leader's own `env.wall_now()`
    /// (ADR 0051 discipline — `UpdateContinuousBackups`'s own `wall_ms`
    /// field feeds `PitrSpec::enabled_wall_ms`, never a bare `env.now()`).
    pub(crate) fn enable_pitr(&mut self, table: &str) {
        let leader = self.control_leader_index();
        let wall_ms = self.controls[leader].env().wall_now().0;
        let outcome = self.controls[leader].propose(MetaCommand::UpdateContinuousBackups {
            table: table.to_owned(),
            enabled: true,
            wall_ms,
        });
        assert!(
            matches!(outcome, ProposeResult::Accepted { .. }),
            "UpdateContinuousBackups must be accepted by the current control leader (table={table})"
        );
        self.poll_until(Duration::from_secs(5), |c| {
            c.shared.all_have_table_pitr(table, true)
        });
    }

    /// Propose `command` directly on this cluster's CURRENT control-plane
    /// leader (ADR 0061 rung D4 PR 5) — the same `self.controls[leader]
    /// .propose(..)` bypass every DDL helper above already uses (see the
    /// module doc's own "DDL is a control-plane-Raft bypass" bullet),
    /// generalized to any `MetaCommand` rather than the handful this
    /// file's own methods build by hand. The backup-janitor corpus uses
    /// this to drive the backup catalog's own commands
    /// (`BeginBackup`/`RecordBackupTabletComplete`/`CompleteBackup`/
    /// `FailBackup`/`MarkBackupDeleted`/`DeleteBackup`) the identical way
    /// `animus-control/tests/backup_catalog.rs`'s own `propose_accepted`
    /// helper does against a bare `RaftNode` handle — this crate's own
    /// analogue, just resolving the leader through this fixture instead of
    /// a caller-supplied index. Returns the raw `ProposeResult` rather than
    /// asserting `Accepted` itself, since a corpus scenario legitimately
    /// wants to assert a REJECTION too (e.g. proposing against an unknown
    /// backup id).
    pub(crate) fn propose_meta(&mut self, command: MetaCommand) -> ProposeResult {
        let leader = self.control_leader_index();
        self.controls[leader].propose(command)
    }

    /// ADR 0073 P2-B x P2-D negative-control helper: like [`Self::propose_meta`]
    /// but **bypassing the gate check**, so a buggy emitter's closed-gate
    /// variant is actually appended (the wedge N1 must detect).
    pub(crate) fn propose_meta_ungated(&mut self, command: MetaCommand) -> ProposeResult {
        let leader = self.control_leader_index();
        self.controls[leader].propose_ungated_for_negative_control(command)
    }

    /// **Issue #994 regression helper.** Propose the ADR 0050 split-cutover
    /// freeze (`RaftKvNode::propose_freeze`) directly on `tablet`'s CP-data
    /// group as hosted on `node`, and drive the simulator until it is
    /// durably applied (`CpGroup::is_frozen()`) on every replica this
    /// fixture can see — the fixture's own way of putting a tablet into
    /// the exact latched state `decide::frozen_refusal`/`RaftKvNode::
    /// is_frozen` gate on, without waiting out a real in-place split's own
    /// fork→cutover window (which this fixture never runs as a background
    /// loop — see `drive_inplace_split_cutover`'s own doc). `node` must
    /// currently **lead** `tablet` — `propose_freeze` is leader-only, the
    /// same discipline every other direct-propose helper in this file
    /// (`propose_meta`, `set_table_throughput`) already assumes for its own
    /// target.
    pub(crate) fn freeze_tablet(&mut self, node: u64, tablet: TabletId) {
        let group = self
            .shared
            .ctx(node)
            .edge
            .local_cp(tablet)
            .unwrap_or_else(|| panic!("freeze_tablet: node {node} hosts no replica of {tablet:?}"));
        assert!(
            group.is_leader(),
            "freeze_tablet: node {node} does not lead {tablet:?}"
        );
        let outcome = group.propose_freeze();
        assert!(
            matches!(outcome, ProposeResult::Accepted { .. }),
            "propose_freeze must be accepted by the current leader (node={node}, tablet={tablet:?}): {outcome:?}"
        );
        self.wait_for_fork_freeze(node, tablet, Duration::from_secs(5));
    }

    /// Whether `node`'s own replica of `tablet` currently reports frozen
    /// (`RaftKvNode::is_frozen`, ADR 0050 rung 5) — `false` (never a panic)
    /// if `node` hosts no replica of `tablet` at all, so a caller can poll
    /// this across a fork/teardown window with no separate existence check.
    fn is_tablet_frozen(&self, node: u64, tablet: TabletId) -> bool {
        self.shared
            .ctx(node)
            .edge
            .local_cp(tablet)
            .map(|g| g.is_frozen())
            .unwrap_or(false)
    }

    /// **Issue #994 regression helper.** Poll until `node`'s own replica of
    /// `tablet` latches frozen — used to wait out a REAL in-place split's
    /// own data-plane fork (`KvCommand::SplitTablet`, `animus_cp_data::
    /// host::Reconciler` adding learners/catching up/forking on its own,
    /// ADR 0058 rung 3), as opposed to [`freeze_tablet`](Self::
    /// freeze_tablet)'s own direct injection. **Load-bearing distinction**:
    /// `Metadata`'s own `Splitting` intent (`POST /admin/tablet/split`'s
    /// own commit) does NOT mean frozen yet — the parent keeps serving
    /// fully until the fork itself actually applies, which is what this
    /// polls for, never a metadata-only proxy.
    pub(crate) fn wait_for_fork_freeze(&mut self, node: u64, tablet: TabletId, budget: Duration) {
        self.poll_until(budget, |c| c.is_tablet_frozen(node, tablet));
    }

    /// Stage (prepare) ONE write of a raw plain 2PC transaction against
    /// `table`, issued from `node`'s own coordinator — and, deliberately,
    /// never decides or resolves it (ADR 0061 rung F, C-06 PR 3). This is
    /// this fixture's own way of expressing "the coordinator crashed right
    /// after prepare," mirroring `cp_txn.rs`'s own `prepare_via_any_node`
    /// idiom (see that test file's own doc for why driving the internal
    /// prepare step directly and simply never sending decide/resolve is the
    /// cleanest way to express a vanished coordinator over a real cluster)
    /// — but via a direct in-process `ClientCtx::txn_prepare` call, which
    /// already resolves/forwards to the correct tablet leader internally,
    /// rather than a hand-rolled per-node wire retry loop.
    ///
    /// `anchor` is `None` for the very first write of a transaction (which
    /// mints the anchor record) and `Some((txn_id, record_key,
    /// record_table))` — this call's own returned triple — for every
    /// subsequent participant. `participant_spans` is meaningful only for
    /// the anchor call (`anchor: None`) — every OTHER participant's own
    /// `(table, span)` pair, exactly what `ClientCtx::cp_txn`'s own anchor
    /// stage builds (see that method's doc): omitting it (an empty `Vec`)
    /// leaves the anchor's own record unaware of any participant, so
    /// in-doubt recovery's `all_staged` check can only ever verify the
    /// anchor's own keys — a caller staging more than one participant must
    /// pass every later participant's own `(table, key)` here, one entry
    /// per key, each covering exactly that key
    /// (`KeyRange::new(key.clone(), Some(key-with-a-trailing-0-byte)`,
    /// `cp_txn`'s own per-key span shape). Ignored (and safe to leave
    /// empty) for a participant call (`anchor: Some(..)`), which never
    /// creates a record to populate. Panics if the stage did not fully
    /// apply (`StageOutcome::Staged`, the only outcome any of this rung's
    /// own scenarios should ever see — none of these calls carry a
    /// condition to fail) or did not complete within [`OP_BUDGET`], both
    /// fixture-setup bugs, not a legitimate scenario outcome.
    pub(crate) fn txn_prepare_only(
        &mut self,
        node: u64,
        table: &str,
        anchor: Option<(animus_cp_data::TxnId, Vec<u8>, String)>,
        participant_spans: Vec<(String, KeyRange)>,
        key: Vec<u8>,
        value: Option<Vec<u8>>,
    ) -> (animus_cp_data::TxnId, Vec<u8>, String) {
        let ctx = self.shared.ctx(node);
        let table = table.to_owned();
        let outcome = self.spawn_and_capture(node, async move {
            ctx.txn_prepare(
                &table,
                anchor,
                vec![animus_cp_data::TxnWrite::plain(key, value)],
                Vec::new(),
                participant_spans,
                Vec::new(),
            )
            .await
        });
        match outcome {
            Some(Ok((
                txn_id,
                record_key,
                record_table,
                _ts,
                animus_cp_data::StageOutcome::Staged,
            ))) => (txn_id, record_key, record_table),
            Some(Ok((.., other))) => {
                panic!("txn_prepare_only: stage did not fully apply: {other:?}")
            }
            Some(Err(e)) => panic!("txn_prepare_only: stage failed: {e:?}"),
            None => panic!("txn_prepare_only on node {node} did not complete within {OP_BUDGET:?}"),
        }
    }

    /// A **raw, routed** read of `key` (arbitrary physical bytes) in
    /// `table`, issued from `node`'s own `ClientCtx` — [`SimClusterHandle::
    /// get`]'s sibling for a caller (like [`SimCluster::txn_prepare_only`])
    /// that already has the exact physical key bytes in hand, skipping
    /// `item_key`'s pk/sk `AttributeValue` encoding entirely — the raw
    /// plain-KV read `cp_txn.rs`'s own `ClientRequest::Get` uses.
    pub(crate) fn raw_get(
        &mut self,
        node: u64,
        table: &str,
        key: Vec<u8>,
        consistent: bool,
    ) -> Result<Option<Vec<u8>>, String> {
        let ctx = self.shared.ctx(node);
        let table = table.to_owned();
        self.spawn_and_capture(node, async move {
            match ctx.cp_get(&table, key, !consistent).await {
                ClientResponse::Value(v) => Ok(v),
                ClientResponse::Error(e) => Err(e),
                other => Err(format!("unexpected get response: {other:?}")),
            }
        })
        .unwrap_or_else(|| {
            Err(format!(
                "raw_get on node {node} did not complete within {OP_BUDGET:?}"
            ))
        })
    }

    /// Move control-plane leadership to `target` (a node id, ADR 0061 rung
    /// D4 PR 5) — `RaftCore::transfer_leadership`'s own real handoff (ADR
    /// 0029/0037), not a `crash`/`restart`-driven forced re-election: the
    /// current leader freezes new proposes and hands off cleanly once
    /// `target`'s own log has caught up. A no-op if `target` already
    /// leads. Retries the arm attempt (bounded) since a single attempt
    /// only succeeds if `target`'s replicated log has caught up to the
    /// leader's current commit index at that precise instant — the
    /// identical one-shot-arm caveat `animusd::CLAUDE.md`'s own issue #405
    /// entry documents for `admin_remove_control_member`'s self-removal
    /// transfer.
    ///
    /// **ADR 0061 rung N, C-14 PR 2**: `leader`/`new_leader` (from
    /// [`SimCluster::control_leader_index`]) are `self.controls`-vec
    /// indices, never node ids — comparing either directly against
    /// `target` (a node id) conflates the two, silently correct only for a
    /// construction-time node (where they coincide) and silently wrong the
    /// moment `target` is a voter minted past construction via
    /// [`SimCluster::grow_control`] (whose own node id need not equal its
    /// `self.controls`-vec index). Every comparison below goes through
    /// [`SimCluster::control_node_id`] instead.
    pub(crate) fn transfer_control_leadership_to(&mut self, target: u64) {
        // Issue #900 follow-up: re-issue the arm against whoever is
        // CURRENTLY leading, every iteration, rather than arming once
        // against the leader observed at entry and then passively waiting
        // out a fixed window. The original one-shot-arm-then-wait shape
        // assumed the leader `transfer_leadership` was armed on stays
        // leader until the handoff completes — true the overwhelming
        // majority of the time, but not guaranteed: an ordinary,
        // Raft-legal split-vote/re-election sequence (any randomized
        // election timeout can put two candidates within one round-trip of
        // each other) can depose the armed leader in favor of a THIRD node
        // that never received the arm at all, at which point the original
        // one-shot design stranded the transfer forever — the new leader
        // has no memory of any pending transfer and simply keeps leading,
        // and nothing ever re-arms it. Found live: seed `0xBAC7_4002`
        // (`sim_cluster_backup_janitor::c2_leadership_transfer_yields_
        // one_clean_reclaim`) reproducibly drives exactly this churn
        // (`term` 1 -> 2 -> 3 -> 4 across all three voters within ~300ms,
        // settling on a stable leader that was never the transfer's own
        // target) once issue #900's own boot-path entropy shift (this
        // crate's tablet groups now draw extra entropy at fresh-group
        // formation, reshuffling every later random draw in the same run —
        // ADR 0009/0017's own "boot-path entropy desync" collateral)
        // landed this specific seed's election timeouts close enough
        // together to trigger it — never observed against any of this
        // fixture's five original seeds before. This is a genuine, if
        // narrow, pre-existing gap in this test helper (not in
        // `RaftCore::transfer_leadership` itself, which behaves exactly to
        // its own documented contract throughout), fixed here rather than
        // avoided by picking a seed that doesn't trigger it, since a
        // different unlucky seed could hit the identical shape again at
        // any time this fixture's own entropy footprint next shifts.
        for _ in 0..40 {
            let leader = self.control_leader_index();
            if self.control_node_id(leader) == target {
                return;
            }
            self.controls[leader].transfer_leadership(nid(target));
            self.sim.run_for(Duration::from_millis(200));
        }
        let new_leader = self.control_leader_index();
        let new_leader_id = self.control_node_id(new_leader);
        assert_eq!(
            new_leader_id, target,
            "control leadership must move to node {target} within budget (still on \
             {new_leader_id})"
        );
    }

    /// Spawn `fut` onto `node`'s own env and drive the simulator for
    /// [`OP_BUDGET`], returning its result — `None` means `fut` never
    /// resolved in that window. Mirrors `simenv_client_ctx_tests`/
    /// `two_node_relay_tests`'s own `spawn_and_capture` exactly (see
    /// either's doc for the `futures::executor::block_on`-hangs-under-
    /// `SimEnv` gotcha this avoids), generalized to pick the spawning
    /// env by node index instead of always using one fixed `ClientCtx`.
    fn spawn_and_capture<T, F>(&mut self, node: u64, fut: F) -> Option<T>
    where
        T: Send + 'static,
        F: std::future::Future<Output = T> + Send + 'static,
    {
        let env = self.shared.env(node);
        let slot: Arc<Mutex<Option<T>>> = Arc::new(Mutex::new(None));
        let out = slot.clone();
        env.spawn_task(async move {
            let result = fut.await;
            *out.lock().expect("result slot poisoned") = Some(result);
        });
        self.sim.run_for(OP_BUDGET);
        slot.lock().expect("result slot poisoned").take()
    }

    /// Run `f` against `node`'s own `ClientCtx` as a task on that node's env
    /// and capture its output ([`spawn_and_capture`](Self::spawn_and_capture)'s
    /// contract: `None` if it did not resolve within [`OP_BUDGET`]). For a test
    /// that drives a `ClientCtx` method no wire operation reaches under
    /// `SimEnv` (issue #1292: `propose_and_await`'s commit-wait).
    pub(crate) fn run_with_ctx<T, Fut>(
        &mut self,
        node: u64,
        f: impl FnOnce(SimNodeCtx) -> Fut,
    ) -> Option<T>
    where
        T: Send + 'static,
        Fut: std::future::Future<Output = T> + Send + 'static,
    {
        let ctx = self.shared.ctx(node);
        self.spawn_and_capture(node, f(ctx))
    }

    /// Spawn `f(ctx)` as a background task on `node`'s env WITHOUT advancing
    /// the simulator, returning the slot its output lands in (`None` until
    /// it resolves). The non-blocking twin of [`SimCluster::run_with_ctx`]:
    /// a race test (`sim_cluster_seal_races.rs`) needs several tasks in
    /// flight at once, started at chosen virtual instants and advanced with
    /// [`SimCluster::run_for`], which the blocking `spawn_and_capture`
    /// family cannot express. Also how a test runs a stand-in for a
    /// production loop this fixture never spawns (the periodic seal arm).
    pub(crate) fn spawn_detached<T, Fut>(
        &self,
        node: u64,
        f: impl FnOnce(SimNodeCtx) -> Fut,
    ) -> Arc<Mutex<Option<T>>>
    where
        T: Send + 'static,
        Fut: std::future::Future<Output = T> + Send + 'static,
    {
        let fut = f(self.shared.ctx(node));
        let slot: Arc<Mutex<Option<T>>> = Arc::new(Mutex::new(None));
        let out = slot.clone();
        self.shared.env(node).spawn_task(async move {
            let result = fut.await;
            *out.lock().expect("result slot poisoned") = Some(result);
        });
        slot
    }

    /// [`SimCluster::spawn_detached`]'s DynamoDB-wire sibling: start one
    /// wire request on `node` without advancing the simulator.
    pub(crate) fn spawn_dynamo_detached(
        &self,
        node: u64,
        target: &str,
        body: &[u8],
    ) -> Arc<Mutex<Option<(u16, String)>>> {
        let handle = self.shared.clone();
        let (target, body) = (target.to_owned(), body.to_vec());
        let slot: Arc<Mutex<Option<(u16, String)>>> = Arc::new(Mutex::new(None));
        let out = slot.clone();
        self.shared.env(node).spawn_task(async move {
            let result = handle.dynamo(node, &target, &body).await;
            *out.lock().expect("result slot poisoned") = Some(result);
        });
        slot
    }

    /// [`SimCluster::spawn_and_capture`]'s early-returning sibling — same
    /// spawn/capture shape, same `Some(T)`-once-resolved/`None`-on-timeout
    /// contract, but polls in [`SPAWN_CAPTURE_FAST_STEP`] increments and
    /// stops the INSTANT the result slot is populated, rather than always
    /// burning the full [`OP_BUDGET`] window regardless of how quickly `fut`
    /// resolved.
    ///
    /// **Why this exists, and why it is a SEPARATE method rather than a
    /// change to `spawn_and_capture` itself (this corpus's own C-06 PR 4
    /// investigation, see `SCENARIO_TIMER_FIRES_BUDGET`'s own doc in
    /// `sim_cluster_dynamo_corpus.rs`).** `spawn_and_capture`'s own "always
    /// burn the full budget" shape is load-bearing for at least one other
    /// consumer: `sim_cluster_dynamo_update_table.rs`'s own
    /// `update_table_raising_units_admits_more` relies on every
    /// `SimCluster::dynamo` call unconditionally advancing the cluster's
    /// virtual clock by `OP_BUDGET` so a `ThrottleBucket` has genuinely
    /// refilled by the time the next retry attempt runs, with no explicit
    /// `run_for`/sleep of its own between attempts — changing
    /// `spawn_and_capture` itself would silently break that (and
    /// potentially other, unaudited) reliance across the ~30 sibling
    /// `sim_cluster_*` modules built on it. This method is instead
    /// **additive** — every existing `SimCluster::dynamo`/`put`/`get`/
    /// `scan`/… caller is completely unaffected, byte-for-byte — and is
    /// used only by [`SimCluster::dynamo_fast`], which only this corpus's
    /// own probe/verification helpers
    /// (`run_delete_probe`/`run_batch_write_probe`/`run_transact_probe`/
    /// `force_resolve_all_keys`) call: each issues MANY sequential ops back
    /// to back with no dependency on the full-budget virtual-time advance
    /// (nothing in any of those four functions relies on OP_BUDGET as an
    /// implicit clock — every wait they need is either the op's own
    /// resolution or an explicit assertion against its response).
    ///
    /// **Why this is the real root cause of this corpus's own executor-cost
    /// regression, not a workaround.** `SimCluster::new_with_cp_quiescence`
    /// (`SimCluster::new`'s own doc) closes the "an idle CP-data tablet
    /// group keeps ticking its own Raft heartbeat/election-timeout
    /// machinery for the group's whole remaining lifetime" waste, but does
    /// NOT touch the CONTROL plane's own `RaftCore` (ADR 0044 phase-1 fork
    /// G: "the control plane never quiesces," by design — `animus-control`'s
    /// `heartbeat_loop` and every control voter's own consensus loop keep
    /// ticking at `RaftCore::heartbeat_interval` = 50ms regardless). A
    /// `spawn_and_capture`-driven call that blindly runs the full 12s
    /// `OP_BUDGET` after its own op already resolved (typically within a
    /// small fraction of a second of virtual time for an ordinary
    /// successful op) pays ~240 rounds of control-plane heartbeat traffic
    /// it has no reason to pay — measured directly (`Simulator::stats()`)
    /// on `dynamowire_baseline`: quiescence alone cut this corpus's own
    /// executor cost by ~24%, and narrowing `quiesce_after` from
    /// production's 5s default down toward the floor barely moved it
    /// further (~5%) — proving the REMAINING cost was never really about
    /// CP-data quiescence timing at all, but about every probe call
    /// continuing to burn virtual time it had already stopped needing.
    /// `dynamo_fast` closes that: measured together with quiescence, the
    /// combination cuts this corpus's own `dynamowire_baseline` executor
    /// cost by well over half relative to the pre-fix (`SimCluster::new`)
    /// baseline — see `SCENARIO_TIMER_FIRES_BUDGET`'s own doc for the exact
    /// before/after numbers this fix was measured against.
    pub(crate) fn spawn_and_capture_fast<T, F>(&mut self, node: u64, fut: F) -> Option<T>
    where
        T: Send + 'static,
        F: std::future::Future<Output = T> + Send + 'static,
    {
        let env = self.shared.env(node);
        let slot: Arc<Mutex<Option<T>>> = Arc::new(Mutex::new(None));
        let out = slot.clone();
        env.spawn_task(async move {
            let result = fut.await;
            *out.lock().expect("result slot poisoned") = Some(result);
        });
        let mut remaining = OP_BUDGET;
        loop {
            let step = remaining.min(SPAWN_CAPTURE_FAST_STEP);
            self.sim.run_for(step);
            if let Some(result) = slot.lock().expect("result slot poisoned").take() {
                return Some(result);
            }
            remaining = remaining.saturating_sub(step);
            if remaining.is_zero() {
                return None;
            }
        }
    }

    /// Write `value` at `(pk, sk)` in `table`, issued from `node`'s own
    /// `ClientCtx` — the real `cp_kind_write_raw` route → propose →
    /// confirm loop, forwarded over the real `SimRelayClient` wire when
    /// `node` doesn't host the tablet's leader (or hosts no replica of it
    /// at all). `Err` on a timeout or a routing/propose failure — this
    /// fixture never panics on a failed op, since several scenarios
    /// (a partitioned minority) expect one.
    pub(crate) fn put(
        &mut self,
        node: u64,
        table: &str,
        pk: &str,
        sk: &str,
        value: &[u8],
    ) -> Result<(), String> {
        let handle = self.shared.clone();
        let (table, pk, sk, value) = (
            table.to_owned(),
            pk.to_owned(),
            sk.to_owned(),
            value.to_vec(),
        );
        // Early-returning (`spawn_and_capture_fast`), NOT the full-`OP_BUDGET`
        // `spawn_and_capture`: burning 12s of virtual time per put on an
        // N-node cluster retains ~5 MB of `Simulator` trace per call (idle
        // control-plane heartbeat traffic, issue #1305), which caps how many
        // items any cell can preload. A put resolves in a fraction of a
        // second; a timed-out one still waits out the whole budget.
        self.spawn_and_capture_fast(node, async move {
            handle.put(node, &table, &pk, &sk, &value).await
        })
        .unwrap_or_else(|| {
            Err(format!(
                "put on node {node} did not complete within {OP_BUDGET:?}"
            ))
        })
    }

    /// `rows` written one after another (separate Raft entries) by ONE task,
    /// returning at the first failure or when all are acked. Unlike calling
    /// [`SimCluster::put`] in a loop, this does not burn a full
    /// [`OP_BUDGET`] of virtual time per write (about 5 MB of retained sim
    /// trace per put at 6 nodes; ADR 0079 step 1's data-bearing node-loss
    /// cell preloads thousands of entries), and the whole batch shares one
    /// [`OP_BUDGET`] window.
    pub(crate) fn put_many_fast(
        &mut self,
        node: u64,
        table: &str,
        pk: &str,
        rows: Vec<(String, Vec<u8>)>,
    ) -> Result<(), String> {
        let handle = self.shared.clone();
        let (table, pk) = (table.to_owned(), pk.to_owned());
        self.spawn_and_capture_fast(node, async move {
            for (sk, value) in rows {
                handle.put(node, &table, &pk, &sk, &value).await?;
            }
            Ok(())
        })
        .unwrap_or_else(|| {
            Err(format!(
                "put_many_fast on node {node} did not complete within {OP_BUDGET:?}"
            ))
        })
    }

    /// [`SimClusterHandle::put_raw`], driven from a test's own `&mut self`
    /// call exactly like [`SimCluster::put`] above.
    pub(crate) fn put_raw(
        &mut self,
        node: u64,
        table: &str,
        key: Vec<u8>,
        value: Vec<u8>,
    ) -> Result<(), String> {
        let handle = self.shared.clone();
        let table = table.to_owned();
        self.spawn_and_capture(node, async move {
            handle.put_raw(node, &table, &key, &value).await
        })
        .unwrap_or_else(|| {
            Err(format!(
                "put_raw on node {node} did not complete within {OP_BUDGET:?}"
            ))
        })
    }

    /// Delete the item at `(pk, sk)` in `table`, issued from `node`'s own
    /// `ClientCtx` — the [`SimCluster::put`] sibling.
    pub(crate) fn delete(
        &mut self,
        node: u64,
        table: &str,
        pk: &str,
        sk: &str,
    ) -> Result<(), String> {
        let handle = self.shared.clone();
        let (table, pk, sk) = (table.to_owned(), pk.to_owned(), sk.to_owned());
        self.spawn_and_capture(
            node,
            async move { handle.delete(node, &table, &pk, &sk).await },
        )
        .unwrap_or_else(|| {
            Err(format!(
                "delete on node {node} did not complete within {OP_BUDGET:?}"
            ))
        })
    }

    /// Read `(pk, sk)` in `table`, issued from `node`'s own `ClientCtx`.
    /// `consistent == true` is the real `ConsistentRead: true` path
    /// (ADR 0055's `Strong`/ReadIndex, forwarded to the tablet's actual
    /// leader when `node` doesn't host it); `false` is the cheap
    /// replica-local eventual path, which can only ever be served by a
    /// node hosting a replica of the tablet. `Ok(None)` is a genuine
    /// absent read (never an error, matching the production wire's own
    /// contract) — see `cp_get`'s own doc.
    pub(crate) fn get(
        &mut self,
        node: u64,
        table: &str,
        pk: &str,
        sk: &str,
        consistent: bool,
    ) -> Result<Option<Vec<u8>>, String> {
        let handle = self.shared.clone();
        let (table, pk, sk) = (table.to_owned(), pk.to_owned(), sk.to_owned());
        self.spawn_and_capture(node, async move {
            handle.get(node, &table, &pk, &sk, consistent).await
        })
        .unwrap_or_else(|| {
            Err(format!(
                "get on node {node} did not complete within {OP_BUDGET:?}"
            ))
        })
    }

    /// [`SimCluster::get`]'s timing-instrumented sibling — [`SimCluster::
    /// admin_timed`]'s identical shape (step the simulator forward in
    /// `step`-sized increments, up to `max_steps`, and report the virtual
    /// [`Duration`] elapsed when the read's own future actually resolves)
    /// applied to a CP read instead of an admin call. Used by issue #920's
    /// quiesced-group rolling-restart regression to measure how long a
    /// `ConsistentRead: true` read takes to succeed once every replica of
    /// a quiesced group has been crashed and restarted, rather than only
    /// whether it eventually does. Never panics on exhaustion: returns
    /// `max_steps * step` and a synthetic timeout `Err` when the read
    /// never resolves in that window.
    #[allow(clippy::too_many_arguments)] // a plain (node, table, pk, sk, consistent, step, max_steps) parameter list — mirrors `admin_timed`'s own five plus the two timing knobs
    pub(crate) fn get_timed(
        &mut self,
        node: u64,
        table: &str,
        pk: &str,
        sk: &str,
        consistent: bool,
        step: Duration,
        max_steps: usize,
    ) -> (Duration, GetResult) {
        let handle = self.shared.clone();
        let (table, pk, sk) = (table.to_owned(), pk.to_owned(), sk.to_owned());
        let env = self.shared.env(node);
        let slot: Arc<Mutex<Option<GetResult>>> = Arc::new(Mutex::new(None));
        let out = slot.clone();
        let start = self.sim.now();
        env.spawn_task(async move {
            let result = handle.get(node, &table, &pk, &sk, consistent).await;
            *out.lock().expect("result slot poisoned") = Some(result);
        });
        for _ in 0..max_steps {
            self.sim.run_for(step);
            if let Some(result) = slot.lock().expect("result slot poisoned").take() {
                return (self.sim.now().duration_since(start), result);
            }
        }
        (
            self.sim.now().duration_since(start),
            Err(format!(
                "get on node {node} did not resolve within {max_steps} x {step:?} of virtual \
                 time"
            )),
        )
    }

    /// Whole-table scan, issued from `node`'s own `ClientCtx` — the cheap
    /// extra read shape beyond point `get`, at the same `consistent`
    /// granularity as [`SimCluster::get`].
    pub(crate) fn scan(
        &mut self,
        node: u64,
        table: &str,
        consistent: bool,
    ) -> Result<ScanRows, String> {
        let handle = self.shared.clone();
        let table = table.to_owned();
        self.spawn_and_capture(
            node,
            async move { handle.scan(node, &table, consistent).await },
        )
        .unwrap_or_else(|| {
            Err(format!(
                "scan on node {node} did not complete within {OP_BUDGET:?}"
            ))
        })
    }

    /// Run a decoded DynamoDB wire request against `node`'s own `ClientCtx`
    /// (ADR 0061 rung D2 PR 1) — [`SimClusterHandle::dynamo`]'s synchronous
    /// sibling, driven from a test's own `&mut self` call exactly like
    /// [`SimCluster::put`]/`get`/`scan` above (never panics on a timeout;
    /// returns a synthetic `500`/timeout-message body instead, so a caller
    /// asserting on the returned status code sees a real, if unlikely,
    /// failure mode rather than a panic).
    pub(crate) fn dynamo(&mut self, node: u64, target: &str, body: &[u8]) -> (u16, String) {
        let handle = self.shared.clone();
        let (target, body) = (target.to_owned(), body.to_vec());
        self.spawn_and_capture(
            node,
            async move { handle.dynamo(node, &target, &body).await },
        )
        .unwrap_or_else(|| {
            (
                500,
                format!("dynamo request on node {node} did not complete within {OP_BUDGET:?}"),
            )
        })
    }

    /// One DynamoDB request from `node`, polled every `step` for at most
    /// `max_steps`: the virtual time it took and its `(status, body)`, `None`
    /// when it had not resolved by then (ADR 0080 Tier 2 latency assertions).
    pub(crate) fn dynamo_timed(
        &mut self,
        node: u64,
        target: &str,
        body: &[u8],
        step: Duration,
        max_steps: usize,
    ) -> (Duration, Option<(u16, String)>) {
        let handle = self.shared.clone();
        let (target, body) = (target.to_owned(), body.to_vec());
        let env = self.shared.env(node);
        let slot: Arc<Mutex<Option<(u16, String)>>> = Arc::new(Mutex::new(None));
        let out = slot.clone();
        let start = self.sim.now();
        env.spawn_task(async move {
            let result = handle.dynamo(node, &target, &body).await;
            *out.lock().expect("result slot poisoned") = Some(result);
        });
        for _ in 0..max_steps {
            self.sim.run_for(step);
            if let Some(result) = slot.lock().expect("result slot poisoned").take() {
                return (self.sim.now().duration_since(start), Some(result));
            }
        }
        (self.sim.now().duration_since(start), None)
    }

    /// [`SimCluster::dynamo`]'s early-returning sibling — same request/
    /// response shape, same timeout contract, but driven through
    /// [`SimCluster::spawn_and_capture_fast`] instead of
    /// [`SimCluster::spawn_and_capture`] — see that method's own doc for
    /// why this exists as a separate method and who calls it (this
    /// corpus's own `run_delete_probe`/`run_batch_write_probe`/
    /// `run_transact_probe`/`force_resolve_all_keys`, never anything
    /// outside `sim_cluster_dynamo_corpus.rs`).
    pub(crate) fn dynamo_fast(&mut self, node: u64, target: &str, body: &[u8]) -> (u16, String) {
        let handle = self.shared.clone();
        let (target, body) = (target.to_owned(), body.to_vec());
        self.spawn_and_capture_fast(
            node,
            async move { handle.dynamo(node, &target, &body).await },
        )
        .unwrap_or_else(|| {
            (
                500,
                format!("dynamo request on node {node} did not complete within {OP_BUDGET:?}"),
            )
        })
    }

    /// [`SimClusterHandle::relay_request`]'s `&mut self` driver sibling.
    /// `None` when the relay never resolved within the op budget.
    pub(crate) fn relay_request(
        &mut self,
        from: u64,
        to: u64,
        request: ClientRequest,
    ) -> Option<ClientResponse> {
        let handle = self.shared.clone();
        self.spawn_and_capture(from, async move {
            handle.relay_request(from, to, request).await
        })
    }

    /// [`SimClusterHandle::propose_schema_direct`]'s own `&mut self` driver
    /// sibling — same early-returning shape as [`SimCluster::dynamo_fast`]
    /// (stops the instant the result lands, [`SPAWN_CAPTURE_FAST_STEP`]
    /// increments), used by issue #610's own regression to measure how
    /// long a single `propose_schema` call actually takes rather than a
    /// full `CreateTable`'s own confirmation loop. `false` on a timeout,
    /// indistinguishable from a genuine "reached no leader" — this
    /// fixture's own scenarios never rely on telling the two apart.
    pub(crate) fn propose_schema_fast(&mut self, node: u64, command: MetaCommand) -> bool {
        let handle = self.shared.clone();
        self.spawn_and_capture_fast(node, async move {
            handle.propose_schema_direct(node, command).await
        })
        .unwrap_or(false)
    }

    /// Run a decoded DynamoDB **Streams** wire request against `node`'s own
    /// `ClientCtx` (ADR 0061 rung G, C-07 PR 3) — [`SimClusterHandle::
    /// dynamo_streams`]'s synchronous sibling, driven from a test's own
    /// `&mut self` call exactly like [`SimCluster::dynamo`] above (never
    /// panics on a timeout; returns a synthetic `500`/timeout-message body
    /// instead).
    pub(crate) fn dynamo_streams(&mut self, node: u64, target: &str, body: &[u8]) -> (u16, String) {
        let handle = self.shared.clone();
        let (target, body) = (target.to_owned(), body.to_vec());
        self.spawn_and_capture(node, async move {
            handle.dynamo_streams(node, &target, &body).await
        })
        .unwrap_or_else(|| {
            (
                500,
                format!(
                    "dynamo_streams request on node {node} did not complete within {OP_BUDGET:?}"
                ),
            )
        })
    }

    /// `node`'s real `GET /metrics` text exposition — the exact string
    /// production's DynamoDB listener serves (`ClientCtx::metrics_text`), read
    /// synchronously (no simulated I/O). Used by the R-01 (f) metrics-reference
    /// check (`sim_cluster_admin::metric_references_exist_in_exposition`).
    pub(crate) fn metrics_text(&self, node: u64) -> String {
        self.shared.ctx(node).metrics_text()
    }

    /// `node`'s request-latency histograms (ADR 0015's histogram amendment),
    /// merged across its role sinks.
    pub(crate) fn latency_snapshot(&self, node: u64) -> animus_env::metrics::LatencySnapshot {
        self.shared.ctx(node).latency_snapshot()
    }

    /// Run an admin HTTP-JSON request against `node`'s own `ClientCtx` (ADR
    /// 0061 rung H, C-08 PR 2) — [`SimClusterHandle::admin`]'s synchronous
    /// sibling, driven from a test's own `&mut self` call exactly like
    /// [`SimCluster::dynamo`] above (never panics on a timeout; returns a
    /// synthetic `500`/timeout-message body instead).
    pub(crate) fn admin(
        &mut self,
        node: u64,
        method: &str,
        path: &str,
        query: &str,
        body: &[u8],
    ) -> (u16, String) {
        let handle = self.shared.clone();
        let (method, path, query, body) = (
            method.to_owned(),
            path.to_owned(),
            query.to_owned(),
            body.to_vec(),
        );
        self.spawn_and_capture(node, async move {
            handle.admin(node, &method, &path, &query, &body).await
        })
        .unwrap_or_else(|| {
            (
                500,
                format!("admin request on node {node} did not complete within {OP_BUDGET:?}"),
            )
        })
    }

    /// [`SimCluster::admin`]'s timing-instrumented sibling: instead of
    /// blindly running the simulator forward by the fixed [`OP_BUDGET`]
    /// jump (which tells a caller only whether the request resolved, never
    /// *when*), this steps the simulator forward in `step`-sized
    /// increments — up to `max_steps` of them — and returns the virtual
    /// [`Duration`] elapsed at the moment the request's own future actually
    /// resolved, alongside its `(status, body)`. Used by seed-latency
    /// assertions (`sim_cluster_seed_latency.rs`) that need a real
    /// measurement of virtual elapsed time, not just success/failure —
    /// [`SimCluster::admin`]'s own `spawn_and_capture` deliberately hides
    /// that by construction (its own doc). Never panics on exhaustion
    /// (mirrors every other `SimCluster` driver method): returns
    /// `max_steps * step` and a synthetic `504` body when the request never
    /// resolves in that window.
    #[allow(clippy::too_many_arguments)] // a plain (node, method, path, query, body, step, max_steps) parameter list — mirrors `admin`'s own five plus the two timing knobs `admin` doesn't need; a struct would just move the same seven pieces of information one level of indirection away
    pub(crate) fn admin_timed(
        &mut self,
        node: u64,
        method: &str,
        path: &str,
        query: &str,
        body: &[u8],
        step: Duration,
        max_steps: usize,
    ) -> (Duration, u16, String) {
        let handle = self.shared.clone();
        let (method, path, query, body) = (
            method.to_owned(),
            path.to_owned(),
            query.to_owned(),
            body.to_vec(),
        );
        let env = self.shared.env(node);
        let slot: Arc<Mutex<Option<(u16, String)>>> = Arc::new(Mutex::new(None));
        let out = slot.clone();
        let start = self.sim.now();
        env.spawn_task(async move {
            let result = handle.admin(node, &method, &path, &query, &body).await;
            *out.lock().expect("result slot poisoned") = Some(result);
        });
        for _ in 0..max_steps {
            self.sim.run_for(step);
            if let Some((status, resp)) = slot.lock().expect("result slot poisoned").take() {
                return (self.sim.now().duration_since(start), status, resp);
            }
        }
        (
            self.sim.now().duration_since(start),
            504,
            format!(
                "admin request on node {node} did not resolve within {max_steps} x {step:?} \
                 of virtual time"
            ),
        )
    }

    /// [`SimCluster::admin_timed`]'s sibling for [`SimClusterHandle::
    /// cp_route`] — issue #950's own regression harness: measures how long
    /// `ClientCtx::cp_route` takes to resolve (or exhaust `max_steps *
    /// step` of virtual time without resolving), alongside the resolved
    /// [`CpRouteOutcome`], rather than a full [`SimCluster::put`]'s
    /// route-then-forward-then-confirm sequence — see [`SimClusterHandle::
    /// cp_route`]'s own doc for why the routing decision alone is what this
    /// mechanism's regression needs to isolate. Never panics on exhaustion:
    /// returns `CpRouteOutcome::None` and the full elapsed budget, mirroring
    /// [`admin_timed`](Self::admin_timed)'s own convention.
    pub(crate) fn cp_route_timed(
        &mut self,
        node: u64,
        table: &str,
        key: &[u8],
        step: Duration,
        max_steps: usize,
    ) -> (Duration, CpRouteOutcome) {
        let handle = self.shared.clone();
        let (table, key) = (table.to_owned(), key.to_vec());
        let env = self.shared.env(node);
        let slot: Arc<Mutex<Option<CpRouteOutcome>>> = Arc::new(Mutex::new(None));
        let out = slot.clone();
        let start = self.sim.now();
        env.spawn_task(async move {
            let result = handle.cp_route(node, &table, &key).await;
            *out.lock().expect("result slot poisoned") = Some(result);
        });
        for _ in 0..max_steps {
            self.sim.run_for(step);
            if let Some(outcome) = slot.lock().expect("result slot poisoned").take() {
                return (self.sim.now().duration_since(start), outcome);
            }
        }
        (self.sim.now().duration_since(start), CpRouteOutcome::None)
    }

    /// **Issue #961 regression driver.** Spawns `fut` (already bound to
    /// `node`'s own env) and steps the simulator forward in `step`
    /// increments up to `max_total`, healing `heal_pair` the first time
    /// elapsed virtual time reaches `heal_at` — the one mid-call network
    /// mutation no existing spawn/capture helper interleaves (`SimCluster::
    /// put`/`get`/`spawn_and_capture` each drive one uninterrupted
    /// `OP_BUDGET` burst with no interleaving point at all). This is what
    /// lets a single logical attempt reproduce BOTH stalls issue #961 fixed
    /// — a `cp_route` fan-out that finds nothing for a while, then a
    /// resolved forward hint that itself stalls — deterministically rather
    /// than merely plausibly. Never panics on exhaustion: returns
    /// `max_total` elapsed and a `"did not resolve"` error instead,
    /// mirroring [`cp_route_timed`](Self::cp_route_timed)'s own convention.
    fn spawn_stepped_with_heal(
        &mut self,
        node: u64,
        fut: std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>>,
        heal_pair: (u64, u64),
        heal_at: Duration,
        step: Duration,
        max_total: Duration,
    ) -> (Duration, Result<(), String>) {
        let env = self.shared.env(node);
        let slot: Arc<Mutex<Option<Result<(), String>>>> = Arc::new(Mutex::new(None));
        let out = slot.clone();
        let start = self.sim.now();
        env.spawn_task(async move {
            let result = fut.await;
            *out.lock().expect("result slot poisoned") = Some(result);
        });
        let mut healed = false;
        loop {
            let elapsed = self.sim.now().duration_since(start);
            if elapsed >= max_total {
                break;
            }
            if !healed && elapsed >= heal_at {
                self.sim.heal(nid(heal_pair.0), nid(heal_pair.1));
                healed = true;
            }
            self.sim.run_for(step);
            if slot.lock().expect("result slot poisoned").is_some() {
                break;
            }
        }
        let elapsed = self.sim.now().duration_since(start);
        let result = slot
            .lock()
            .expect("result slot poisoned")
            .take()
            .unwrap_or_else(|| Err("op did not resolve within max_total".into()));
        (elapsed, result)
    }

    /// **Issue #961 regression**: drive `ClientCtx::cp_kind_write_raw` on
    /// `node` for one raw base-kind write of `key`/`value`, healing
    /// `heal_pair` partway through — see
    /// [`spawn_stepped_with_heal`](Self::spawn_stepped_with_heal)'s own doc
    /// for the mechanism and why this needs its own stepped driver rather
    /// than [`SimCluster::put`].
    #[allow(clippy::too_many_arguments)] // a stepped fault-schedule driver's full shape
    pub(crate) fn deadline_regression_write(
        &mut self,
        node: u64,
        table: &str,
        key: Vec<u8>,
        value: Vec<u8>,
        heal_pair: (u64, u64),
        heal_at: Duration,
        step: Duration,
        max_total: Duration,
    ) -> (Duration, Result<(), String>) {
        let ctx = self.shared.ctx(node);
        let table = table.to_owned();
        let fut: std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>> =
            Box::pin(async move {
                ctx.cp_kind_write_raw(&table, vec![(KIND_BASE, key, Some(value))], Vec::new())
                    .await
            });
        self.spawn_stepped_with_heal(node, fut, heal_pair, heal_at, step, max_total)
    }

    /// **Issue #961 regression**: drive `ClientCtx::cp_read` (`Strong`
    /// consistency — the linearizable, `cp_route`+`cp_forward`-bound path
    /// this whole fix is about) on `node` for `key`, healing `heal_pair`
    /// partway through — see [`spawn_stepped_with_heal`](Self::
    /// spawn_stepped_with_heal)'s own doc for the mechanism.
    #[allow(clippy::too_many_arguments)] // a stepped fault-schedule driver's full shape
    pub(crate) fn deadline_regression_read(
        &mut self,
        node: u64,
        table: &str,
        key: Vec<u8>,
        heal_pair: (u64, u64),
        heal_at: Duration,
        step: Duration,
        max_total: Duration,
    ) -> (Duration, Result<(), String>) {
        let ctx = self.shared.ctx(node);
        let table = table.to_owned();
        let fut: std::pin::Pin<Box<dyn std::future::Future<Output = Result<(), String>> + Send>> =
            Box::pin(async move {
                ctx.cp_read(&table, key, ReadConsistency::Strong)
                    .await
                    .map(|_| ())
            });
        self.spawn_stepped_with_heal(node, fut, heal_pair, heal_at, step, max_total)
    }

    /// Run a console HTTP request against `node`'s own `ClientCtx` (ADR
    /// 0061 rung H, C-08 PR 2) — [`SimClusterHandle::console`]'s
    /// synchronous sibling, driven from a test's own `&mut self` call
    /// exactly like [`SimCluster::admin`] above (never panics on a
    /// timeout; returns a synthetic `500`/timeout-message body instead).
    pub(crate) fn console(
        &mut self,
        node: u64,
        method: &str,
        path: &str,
        query: &str,
        body: &[u8],
    ) -> (u16, &'static str, String) {
        let handle = self.shared.clone();
        let (method, path, query, body) = (
            method.to_owned(),
            path.to_owned(),
            query.to_owned(),
            body.to_vec(),
        );
        self.spawn_and_capture(node, async move {
            handle.console(node, &method, &path, &query, &body).await
        })
        .unwrap_or_else(|| {
            (
                500,
                "application/json",
                format!("console request on node {node} did not complete within {OP_BUDGET:?}"),
            )
        })
    }

    /// [`SimClusterHandle::txn_prepare_pushing`], driven from a test's own
    /// `&mut self` call exactly like [`SimCluster::put`] above.
    pub(crate) fn txn_prepare_pushing(
        &mut self,
        node: u64,
        table: &str,
        key: Vec<u8>,
        value: Option<Vec<u8>>,
    ) -> Result<(TxnId, Vec<u8>, String, HlcTimestamp), TxnAbortReason> {
        let handle = self.shared.clone();
        let table = table.to_owned();
        self.spawn_and_capture(node, async move {
            handle.txn_prepare_pushing(node, &table, key, value).await
        })
        .unwrap_or_else(|| {
            Err(TxnAbortReason::Other(format!(
                "txn_prepare_pushing on node {node} did not complete within {OP_BUDGET:?}"
            )))
        })
    }

    /// [`SimClusterHandle::txn_prepare_once`], driven from a test's own
    /// `&mut self` call exactly like [`SimCluster::put`] above.
    pub(crate) fn txn_prepare_once(
        &mut self,
        node: u64,
        table: &str,
        key: Vec<u8>,
        value: Option<Vec<u8>>,
    ) -> Result<(TxnId, Vec<u8>, String, HlcTimestamp, StageOutcome), TxnAbortReason> {
        let handle = self.shared.clone();
        let table = table.to_owned();
        self.spawn_and_capture(node, async move {
            handle.txn_prepare_once(node, &table, key, value).await
        })
        .unwrap_or_else(|| {
            Err(TxnAbortReason::Other(format!(
                "txn_prepare_once on node {node} did not complete within {OP_BUDGET:?}"
            )))
        })
    }

    /// [`SimClusterHandle::txn_prepare_group_once`], driven from a test's own
    /// `&mut self` call exactly like [`SimCluster::put`] above.
    pub(crate) fn txn_prepare_group_once(
        &mut self,
        node: u64,
        table: &str,
        group: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<(TxnId, Vec<u8>, String, HlcTimestamp, StageOutcome), TxnAbortReason> {
        let handle = self.shared.clone();
        let table = table.to_owned();
        self.spawn_and_capture(node, async move {
            handle.txn_prepare_group_once(node, &table, group).await
        })
        .unwrap_or_else(|| {
            Err(TxnAbortReason::Other(format!(
                "txn_prepare_group_once on node {node} did not complete within {OP_BUDGET:?}"
            )))
        })
    }

    /// [`SimClusterHandle::txn_decide_anchor`], driven from a test's own
    /// `&mut self` call exactly like [`SimCluster::put`] above.
    pub(crate) fn txn_decide_anchor(
        &mut self,
        node: u64,
        table: &str,
        txn_id: TxnId,
        record_key: Vec<u8>,
        commit: bool,
        min_commit_ts: HlcTimestamp,
    ) -> Result<TxnOutcome, String> {
        let handle = self.shared.clone();
        let table = table.to_owned();
        self.spawn_and_capture(node, async move {
            handle
                .txn_decide_anchor(node, &table, txn_id, record_key, commit, min_commit_ts)
                .await
        })
        .unwrap_or_else(|| {
            Err(format!(
                "txn_decide_anchor on node {node} did not complete within {OP_BUDGET:?}"
            ))
        })
    }

    /// [`SimClusterHandle::txn_decide_on_group`], driven from a test's own
    /// `&mut self` call exactly like [`SimCluster::put`] above.
    pub(crate) fn txn_decide_on_group(
        &mut self,
        node: u64,
        tablet: TabletId,
        txn_id: TxnId,
        record_key: Vec<u8>,
        commit: bool,
    ) -> Option<animus_cp_data::TxnDecisionStatus> {
        let handle = self.shared.clone();
        self.spawn_and_capture(node, async move {
            handle
                .txn_decide_on_group(node, tablet, txn_id, record_key, commit)
                .await
        })
        .flatten()
    }

    /// [`SimClusterHandle::txn_settle_on_group`], driven from a test's own
    /// `&mut self` call.
    pub(crate) fn txn_settle_on_group(
        &mut self,
        node: u64,
        tablet: TabletId,
        txn_id: TxnId,
        record_key: Vec<u8>,
    ) -> Option<bool> {
        let handle = self.shared.clone();
        self.spawn_and_capture(node, async move {
            handle
                .txn_settle_on_group(node, tablet, txn_id, record_key)
                .await
        })
        .flatten()
    }

    /// [`SimClusterHandle::txn_record_bytes_on`], driven from a test's own
    /// `&mut self` call.
    pub(crate) fn txn_record_bytes_on(
        &mut self,
        node: u64,
        tablet: TabletId,
        record_key: Vec<u8>,
    ) -> Option<Vec<u8>> {
        let handle = self.shared.clone();
        self.spawn_and_capture(node, async move {
            handle.txn_record_bytes_on(node, tablet, record_key).await
        })
        .flatten()
    }

    /// [`SimClusterHandle::push_resolution_if_decided`], driven from a
    /// test's own `&mut self` call exactly like [`SimCluster::put`] above.
    pub(crate) fn push_resolution_if_decided(
        &mut self,
        node: u64,
        table: &str,
        blocked_key: Vec<u8>,
        blocker: TxnId,
        blocker_record_table: String,
        blocker_record_key: Vec<u8>,
    ) {
        let handle = self.shared.clone();
        let table = table.to_owned();
        self.spawn_and_capture(node, async move {
            handle
                .push_resolution_if_decided(
                    node,
                    &table,
                    blocked_key,
                    blocker,
                    blocker_record_table,
                    blocker_record_key,
                )
                .await
        });
    }

    /// [`SimClusterHandle::txn_resolve_participant`], driven from a test's
    /// own `&mut self` call exactly like [`SimCluster::put`] above.
    pub(crate) fn txn_resolve_participant(
        &mut self,
        node: u64,
        table: &str,
        txn_id: TxnId,
        record_key: Vec<u8>,
        keys: Vec<Vec<u8>>,
        outcome: TxnOutcome,
    ) -> Result<ResolveOutcome, String> {
        let handle = self.shared.clone();
        let table = table.to_owned();
        self.spawn_and_capture(node, async move {
            handle
                .txn_resolve_participant(node, &table, txn_id, record_key, keys, outcome)
                .await
        })
        .unwrap_or_else(|| {
            Err(format!(
                "txn_resolve_participant on node {node} did not complete within {OP_BUDGET:?}"
            ))
        })
    }

    /// Run several DynamoDB wire requests **concurrently** (ADR 0061 rung
    /// D3 PR 1 — the shared fixture helper every converted `ProdEnv`
    /// `tokio::spawn`-raced-writers test now uses), each `(node, target,
    /// body)` triple spawned onto its own node's env via `env.spawn_task`
    /// exactly like [`SimCluster::dynamo`]'s single-request form, but all
    /// spawned *before* the one shared `Simulator::run_for(OP_BUDGET)` call
    /// that drives every one of them at once — so two requests genuinely
    /// race the same key/tablet the way the original real-thread
    /// `tokio::spawn` pair did, rather than resolving one at a time the way
    /// calling [`SimCluster::dynamo`] in a loop would. Results come back in
    /// the same order as `requests`; a request that does not complete
    /// within [`OP_BUDGET`] reports the same synthetic `500`/timeout body
    /// `dynamo`'s own single-request form does, rather than panicking.
    pub(crate) fn dynamo_concurrent(
        &mut self,
        requests: &[(u64, &str, &[u8])],
    ) -> Vec<(u16, String)> {
        type Slot = Arc<Mutex<Option<(u16, String)>>>;
        let slots: Vec<Slot> = requests
            .iter()
            .map(|_| Arc::new(Mutex::new(None)))
            .collect();
        for ((node, target, body), slot) in requests.iter().zip(slots.iter()) {
            let handle = self.shared.clone();
            let env = self.shared.env(*node);
            let (node, target, body) = (*node, (*target).to_owned(), body.to_vec());
            let out = slot.clone();
            env.spawn_task(async move {
                let result = handle.dynamo(node, &target, &body).await;
                *out.lock().expect("result slot poisoned") = Some(result);
            });
        }
        self.sim.run_for(OP_BUDGET);
        slots
            .into_iter()
            .zip(requests.iter())
            .map(|(slot, (node, _, _))| {
                slot.lock().expect("result slot poisoned").take().unwrap_or_else(|| {
                    (
                        500,
                        format!("dynamo request on node {node} did not complete within {OP_BUDGET:?}"),
                    )
                })
            })
            .collect()
    }

    /// Drain pending GSI writes for `table`'s tablets that `node` leads
    /// (ADR 0061 rung D3 PR 3b) — a test-only stand-in for `index_drain::
    /// change_consumer_loop`'s GSI-drain arm, which this fixture never
    /// spawns at all (see the module doc's own "hand-hosted, not
    /// reconciler-hosted" bullet). Closes the gap named in
    /// `sim_cluster_dynamo_table_ops.rs`'s former `gsi_query_reads_empty_
    /// under_the_fixture_until_the_drain_generalizes` (now a positive
    /// assertion — see that module's own doc): before this method existed,
    /// a GSI's own hidden `<base>$<index>` table was never materialized
    /// under `SimCluster` at all, so a GSI `Query`/`Scan` always read back
    /// `Count: 0`.
    ///
    /// Replicates `change_consumer_loop`'s own per-led-tablet guard
    /// sequence **by hand**, not by calling into the loop itself (this
    /// fixture drives one tick's worth of work synchronously rather than
    /// spawning the real background loop, which polls forever and has
    /// nothing else — quiescence, the seal/trim arms, the backfill seeder —
    /// this method has any use for):
    ///
    /// - **Leader check**: only a tablet `node`'s own edge both hosts *and*
    ///   currently leads is drained (`group.is_leader()`) — an unled or
    ///   unhosted tablet of `table` is silently skipped, mirroring the
    ///   production loop's own `if !group.is_leader() { continue }`.
    /// - **Hidden-table skip**: refuses outright (`debug_assert!`-free,
    ///   just a no-op return) if `table` is itself a GSI's own hidden
    ///   `<base>$<index>` table (`is_index_table_name`), mirroring the
    ///   production loop's identical guard — "a hidden index table holds
    ///   index rows; it has no indexes of its own, and must never recurse
    ///   into maintaining any." No caller of this method is expected to
    ///   ever pass one, but the guard costs nothing to keep for parity.
    /// - **`is_quiesced()`/`Building`-child skips are NOT replicated here —
    ///   they are unreachable under this fixture.** `SimCluster` never
    ///   calls `RaftKvNode::enable_quiescence` (quiescence stays
    ///   permanently off for every group this fixture hosts — see
    ///   `CpGroup::is_quiesced`'s own doc: it answers `false` until
    ///   quiescence is explicitly enabled), and this fixture never splits a
    ///   tablet (no `TabletState::Building` row is ever minted here — see
    ///   the module doc's own "hand-hosted, not reconciler-hosted" bullet:
    ///   every tablet this fixture ever hosts is minted straight to
    ///   `Active`). Both of the production loop's own skips are therefore
    ///   dead code in this harness; a future rung that gives `SimCluster`
    ///   real quiescence or splitting would need to add them back here too.
    ///
    /// `gsis` is computed exactly as `change_consumer_loop` does:
    /// `meta.table_indexes(table)` filtered to `IndexKind::Global` with
    /// status `Creating` or `Active` (a `Deleting` index is excluded,
    /// matching production — this loop must stop touching an index being
    /// torn down).
    ///
    /// Calls [`index_drain::drain_tablet`] once per matching tablet, then
    /// drives the simulator up to [`OP_BUDGET`] so every resulting
    /// `cp_kind_write_raw` call (the GSI row writes/deletes and the
    /// trailing cursor write) actually commits before this call returns —
    /// `drain_tablet` itself already awaits each of those to completion
    /// internally, so this is [`SimCluster::spawn_and_capture`]'s own
    /// bounded-wait shape, not a fixed sleep.
    ///
    /// **A table's tablets can have different leaders.** This fixture never
    /// splits a table into more than one tablet today (a table minted by
    /// [`SimCluster::create_table_with_replication`] always has exactly
    /// one), so there is only ever one tablet to drain in practice — but
    /// this method does not assume that: it only touches tablets `node`
    /// itself leads, so a caller with a multi-tablet table should call this
    /// once per node that leads one of that table's tablets (find each via
    /// [`SimCluster::leader_index_of`]), not expect one call to reach every
    /// tablet regardless of who leads it.
    ///
    /// Panics on a genuine drain failure (a `String` error out of
    /// `drain_tablet`) or on not completing within `OP_BUDGET` — both are
    /// fixture-setup bugs a converted test should never see, unlike
    /// `put`/`get`/`scan`/`dynamo`'s own `Result`/status-code returns,
    /// which exist because *those* are the very outcomes several scenarios
    /// deliberately provoke.
    pub(crate) fn drain_gsi(&mut self, node: u64, table: &str) {
        let table_owned = table.to_owned();
        let handle = self.shared.clone();
        let outcome: Option<Result<(), String>> = self.spawn_and_capture(node, async move {
            let ctx = handle.ctx(node);
            let meta = ctx.effective_metadata();
            if animus_dynamo::is_index_table_name(&table_owned) {
                return Ok(());
            }
            let gsis: Vec<animus_control::IndexDef> = meta
                .table_indexes(&table_owned)
                .iter()
                .filter(|i| {
                    i.kind == animus_control::IndexKind::Global
                        && matches!(i.status, IndexStatus::Creating | IndexStatus::Active)
                })
                .cloned()
                .collect();
            for (tablet, group) in ctx.edge.hosted_groups() {
                let led_here = meta
                    .tablets
                    .get(&tablet)
                    .is_some_and(|t| t.table.as_deref() == Some(table_owned.as_str()));
                if !led_here || !group.is_leader() {
                    continue;
                }
                index_drain::drain_tablet(&ctx, &meta, &table_owned, &group, &gsis).await?;
            }
            Ok(())
        });
        match outcome {
            Some(Ok(())) => {}
            Some(Err(e)) => panic!("drain_gsi(node={node}, table={table}) failed: {e}"),
            None => panic!(
                "drain_gsi(node={node}, table={table}) did not complete within {OP_BUDGET:?}"
            ),
        }
    }

    /// Drive one backfill-seeder tick (ADR 0045 §2, `index_drain::
    /// backfill_seed_tick`) for every `Creating` GSI of `table`, over every
    /// tablet [`node`] both hosts and currently leads — a test-only
    /// stand-in for `index_drain::change_consumer_loop`'s own backfill-seeder
    /// arm, which this fixture never spawns at all (see
    /// [`SimCluster::drain_gsi`]'s own doc for the identical
    /// hand-hosted-not-reconciler-hosted reasoning; the always-on
    /// `index_backfill_loop` — ADR 0061 rung J, C-10 PR 2 — is the *separate*
    /// control-plane-leader-only aggregator that flips a fully-backfilled
    /// index `Active` once every tablet has reported, and IS spawned
    /// unconditionally by [`SimCluster::new`]/[`SimCluster::restart`]; this
    /// method drives only the per-tablet seeding half feeding it).
    ///
    /// Mirrors [`SimCluster::drain_gsi`]'s exact shape: the same leader
    /// check (`group.is_leader()`), the same `is_quiesced()`/`Building`-child
    /// skip omission (unreachable under this fixture, identical reasoning),
    /// and the same [`SimCluster::spawn_and_capture`]-driven-to-[`OP_BUDGET`]
    /// bounded wait rather than a fixed sleep. `gsis` is filtered to
    /// `IndexStatus::Creating` only (never `Active` — an already-backfilled
    /// index has nothing left to seed, unlike `drain_gsi`'s own
    /// `Creating | Active` filter, since ordinary live writes keep draining
    /// an `Active` index forever but a one-shot seed tick has no reason to
    /// touch one).
    ///
    /// **One call seeds at most [`index_drain::BACKFILL_SEED_BATCH`] newly
    /// discovered partitions per `(tablet, index)` pair — never assume one
    /// call finishes backfilling a populated table.** A table with more
    /// partitions than that needs several calls (poll `DescribeTable`'s own
    /// per-index `Backfilling`/status field, or just call this in a loop
    /// until the index flips `Active`), the same "several ticks, not one"
    /// contract the real per-node loop has in production.
    ///
    /// Panics on a genuine seed failure or on not completing within
    /// [`OP_BUDGET`] — both are fixture-setup bugs, mirroring
    /// [`SimCluster::drain_gsi`]'s identical panic contract.
    pub(crate) fn drive_backfill_seed(&mut self, node: u64, table: &str) {
        let table_owned = table.to_owned();
        let handle = self.shared.clone();
        let outcome: Option<Result<(), String>> = self.spawn_and_capture(node, async move {
            let ctx = handle.ctx(node);
            let meta = ctx.effective_metadata();
            let gsis: Vec<animus_control::IndexDef> = meta
                .table_indexes(&table_owned)
                .iter()
                .filter(|i| {
                    i.kind == animus_control::IndexKind::Global && i.status == IndexStatus::Creating
                })
                .cloned()
                .collect();
            for (tablet, group) in ctx.edge.hosted_groups() {
                let led_here = meta
                    .tablets
                    .get(&tablet)
                    .is_some_and(|t| t.table.as_deref() == Some(table_owned.as_str()));
                if !led_here || !group.is_leader() {
                    continue;
                }
                for idx in &gsis {
                    index_drain::backfill_seed_tick(&ctx, &group, tablet, &table_owned, idx)
                        .await?;
                }
            }
            Ok(())
        });
        match outcome {
            Some(Ok(())) => {}
            Some(Err(e)) => panic!("drive_backfill_seed(node={node}, table={table}) failed: {e}"),
            None => panic!(
                "drive_backfill_seed(node={node}, table={table}) did not complete within \
                 {OP_BUDGET:?}"
            ),
        }
    }

    /// Drive on-demand shard sealing for every led, streamed tablet
    /// [`node`] hosts (ADR 0061 rung G, C-07 PR 2) — a test-only stand-in
    /// for `index_drain::change_consumer_loop`'s stream-seal arm
    /// (`seal_tick`), which this fixture never spawns at all (see the
    /// module doc's own "hand-hosted, not reconciler-hosted" bullet and
    /// [`SimCluster::drain_gsi`]'s own doc for the identical reasoning).
    ///
    /// Rather than replicating `seal_tick`'s own size/age trigger check
    /// (`ctx.data().stream_seal_knobs` — populated on every node's
    /// `DataRole` here since ADR 0061 rung D2 PR 1, so there is nothing to
    /// plumb, only nothing this method's own unconditional call needs to
    /// consult), this method calls the trigger-free
    /// [`index_drain::seal_now`] directly and unconditionally, looped to
    /// exhaustion — mirroring `index_drain::inplace_split_driver_tick`'s
    /// own streams final-seal loop exactly, including its bounded retry on
    /// a losing dueling-seal race (`index_drain::is_retryable_elsewhere`,
    /// `"; retry"`-suffixed transient errors only — any other error is a
    /// genuine failure and panics, matching [`SimCluster::drain_gsi`]'s own
    /// panic-on-genuine-failure contract).
    ///
    /// - **Leader check**: only a tablet `node` both hosts and currently
    ///   leads is sealed (`group.is_leader()`), mirroring `seal_tick`'s/
    ///   `inplace_split_driver_tick`'s own guard and [`SimCluster::
    ///   drain_gsi`]'s identical precedent.
    /// - **`is_quiesced()`/`Building`-child guards are NOT replicated
    ///   here — they are unreachable under this fixture**, the identical
    ///   reasoning [`SimCluster::drain_gsi`]'s own doc gives: `SimCluster`
    ///   never calls `RaftKvNode::enable_quiescence` (every group this
    ///   fixture hosts answers `is_quiesced() == false` permanently) and
    ///   never splits a hand/wire-created table's own tablet into a
    ///   `Building` child through this driver's own on-demand path. A
    ///   future rung that gives `SimCluster` real quiescence or splitting
    ///   would need to add both guards back here too.
    ///
    /// Loops `seal_now` per matching tablet until it returns `Ok(None)`
    /// (nothing left pending to seal), driving the simulator up to
    /// [`OP_BUDGET`] so every resulting `SealStreamShard` propose actually
    /// commits before this call returns — [`SimCluster::spawn_and_capture`]'s
    /// own bounded-wait shape, not a fixed sleep.
    pub(crate) fn drive_stream_seal(&mut self, node: u64) {
        let handle = self.shared.clone();
        let outcome: Option<Result<(), String>> = self.spawn_and_capture(node, async move {
            let ctx = handle.ctx(node);
            let meta = ctx.effective_metadata();
            for (tablet, group) in ctx.edge.hosted_groups() {
                if !group.is_leader() {
                    continue;
                }
                let Some(table) = meta.tablets.get(&tablet).and_then(|t| t.table.as_deref()) else {
                    continue;
                };
                if meta.table_stream(table).is_none() {
                    continue;
                }
                let mut retries_left = STREAM_SEAL_RETRIES;
                loop {
                    match index_drain::seal_now(&ctx, table, tablet, &group).await {
                        Ok(Some(_)) => {}  // sealed a segment; more may remain
                        Ok(None) => break, // nothing left pending; done
                        Err(e) if retries_left > 0 && index_drain::is_retryable_elsewhere(&e) => {
                            retries_left -= 1; // dueling seal; retry
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            Ok(())
        });
        match outcome {
            Some(Ok(())) => {}
            Some(Err(e)) => panic!("drive_stream_seal(node={node}) failed: {e}"),
            None => panic!("drive_stream_seal(node={node}) did not complete within {OP_BUDGET:?}"),
        }
    }

    /// Issue #993: [`SimCluster::drive_stream_seal`]'s PITR twin — drive
    /// [`index_drain::pitr_seal_now`] to exhaustion for every tablet `node`
    /// both hosts and currently leads of a table with PITR enabled
    /// (`meta.table_pitr(table).is_some()`, mirroring `drive_stream_seal`'s
    /// own `meta.table_stream` gate). Same leader-check/no-quiescence-or-
    /// split-guard/bounded-dueling-seal-retry/panic-on-genuine-failure
    /// shape as `drive_stream_seal` — see that method's own doc for the
    /// full reasoning, which applies identically here (`pitr_seal_now`'s
    /// own commit-wait loop shares `seal_now`'s exact structure, including
    /// the same `is_retryable_elsewhere`-classified dueling-seal race).
    pub(crate) fn drive_pitr_seal(&mut self, node: u64) {
        let handle = self.shared.clone();
        let outcome: Option<Result<(), String>> = self.spawn_and_capture(node, async move {
            let ctx = handle.ctx(node);
            let meta = ctx.effective_metadata();
            for (tablet, group) in ctx.edge.hosted_groups() {
                if !group.is_leader() {
                    continue;
                }
                let Some(table) = meta.tablets.get(&tablet).and_then(|t| t.table.as_deref()) else {
                    continue;
                };
                if meta.table_pitr(table).is_none() {
                    continue;
                }
                let mut retries_left = STREAM_SEAL_RETRIES;
                loop {
                    match index_drain::pitr_seal_now(&ctx, table, tablet, &group).await {
                        Ok(Some(_)) => {}  // sealed a segment; more may remain
                        Ok(None) => break, // nothing left pending; done
                        Err(e) if retries_left > 0 && index_drain::is_retryable_elsewhere(&e) => {
                            retries_left -= 1; // dueling seal; retry
                        }
                        Err(e) => return Err(e),
                    }
                }
            }
            Ok(())
        });
        match outcome {
            Some(Ok(())) => {}
            Some(Err(e)) => panic!("drive_pitr_seal(node={node}) failed: {e}"),
            None => panic!("drive_pitr_seal(node={node}) did not complete within {OP_BUDGET:?}"),
        }
    }

    /// ADR 0061 rung I (C-09 PR 2): drive one full TTL-reaper sweep, to
    /// exhaustion, over every tablet `node` currently leads — through the
    /// SAME per-tablet sweep function
    /// (`animus_node::ttl_reaper::ttl_sweep_one_tablet`, widened to `pub`
    /// for this reuse) the always-on loop [`SimCluster::new`]/`restart`
    /// spawn on every node already calls every [`SIM_TTL_SWEEP_INTERVAL`]
    /// tick — for a scenario that must assert an INTERMEDIATE (pre-cadence)
    /// reaper state without waiting out that cadence, mirroring
    /// [`SimCluster::drive_stream_seal`]'s own on-demand-drive shape
    /// exactly. Not a strict necessity given `OP_BUDGET` (12s) is 60x
    /// [`SIM_TTL_SWEEP_INTERVAL`] — an ordinary op call already advances
    /// virtual time past dozens of ticks — but useful for a single,
    /// deterministic sweep with no leftover cadence noise. Uses its own
    /// driver-local resume cursor, entirely separate from the always-on
    /// loop's own — calling this does not perturb that loop's own
    /// progress or cursor state. A tablet whose table has no TTL enabled
    /// (or that isn't currently led) is a cheap no-op via the sweep
    /// function's own self-gating — see that function's own doc.
    pub(crate) fn drive_ttl_sweep(&mut self, node: u64) {
        let handle = self.shared.clone();
        let outcome: Option<()> = self.spawn_and_capture(node, async move {
            let ctx = handle.ctx(node);
            let env = ctx.env.clone();
            let meta = ctx.effective_metadata();
            let led = animus_node::host::TtlScanHost::led_tablets(&ctx);
            let mut cursors: BTreeMap<TabletId, Vec<u8>> = BTreeMap::new();
            for tablet in led {
                loop {
                    let mut tick_error: Option<String> = None;
                    animus_node::ttl_reaper::ttl_sweep_one_tablet(
                        &env,
                        &ctx,
                        &meta,
                        tablet,
                        &mut cursors,
                        &mut tick_error,
                    )
                    .await;
                    if !cursors.contains_key(&tablet) {
                        break;
                    }
                }
            }
        });
        if outcome.is_none() {
            panic!("drive_ttl_sweep(node={node}) did not complete within {OP_BUDGET:?}");
        }
    }

    /// ADR 0061 rung I (C-09 PR 2): `node`'s own live
    /// `animus_node::ttl_reaper::TtlReaperProgress` snapshot — the
    /// identical `GET /admin/ttl` read production serves, a plain
    /// synchronous lock/clone/drop (never held across an `.await`,
    /// `client_ctx_host.rs`'s own `TtlReaperProgressHost` impl), mirroring
    /// [`SimCluster::backup_janitor_progress`]/[`SimCluster::
    /// segment_janitor_progress`] exactly.
    pub(crate) fn ttl_reaper_progress(
        &self,
        node: u64,
    ) -> animus_node::ttl_reaper::TtlReaperProgress {
        self.shared
            .ctx(node)
            .ttl_reaper_progress
            .lock()
            .expect("ttl reaper progress poisoned")
            .clone()
    }

    /// ADR 0061 rung D4 PR 2: drive one pass of `index_drain::
    /// inplace_split_driver_tick` — the propose of `MetaCommand::
    /// CutoverSplit` — for every currently-`Splitting` tablet `node`
    /// leads. This fixture never spawns `index_drain::change_consumer_loop`
    /// itself (see [`SimClusterHandle::recompute_any_table_throughput_all`]'s
    /// own doc for the identical reason — no production loop this fixture
    /// runs would otherwise ever propose the cutover, so the fork made by
    /// the real `host::Reconciler` (already running here since D4 PR 1)
    /// would stall forever in `Splitting`), so a caller polls this
    /// alongside [`SimCluster::run_for`] until convergence (two `Active`
    /// children, no `Splitting` parent) — mirroring [`SimCluster::
    /// drain_gsi`]'s own manual-drive shape exactly, one node/pass at a
    /// time. Widened `index_drain::{inplace_split_driver_tick,
    /// gsi_caught_up}` to `<E: Env, R: RelayClient>`/`<E: Env>`
    /// (previously concrete `ProdEnv` only) to make this possible — every
    /// callee they use was already generic (rung C5 step 3b). A no-op
    /// (`Ok(())` immediately) on a node that leads no `Splitting` tablet,
    /// so calling this on every node every poll tick is cheap. Panics on a
    /// genuine driver error or a timeout, exactly like `drain_gsi`.
    pub(crate) fn drive_inplace_split_cutover(&mut self, node: u64) {
        let handle = self.shared.clone();
        let outcome: Option<Result<(), String>> = self.spawn_and_capture(node, async move {
            let ctx = handle.ctx(node);
            let meta = ctx.effective_metadata();
            for (tablet, group) in ctx.edge.hosted_groups() {
                if !group.is_leader() {
                    continue;
                }
                let splitting = meta
                    .tablets
                    .get(&tablet)
                    .is_some_and(|t| t.state == TabletState::Splitting);
                if !splitting {
                    continue;
                }
                index_drain::inplace_split_driver_tick(&ctx, &meta, tablet, &group).await?;
            }
            Ok(())
        });
        match outcome {
            Some(Ok(())) => {}
            Some(Err(e)) => panic!("drive_inplace_split_cutover(node={node}) failed: {e}"),
            None => panic!(
                "drive_inplace_split_cutover(node={node}) did not complete within {OP_BUDGET:?}"
            ),
        }
    }

    /// `POST /admin/stream/grow`'s own primitive (`ClientCtx::grow_stream`,
    /// ADR 0042 §14's growth PR3 manual trigger), issued from `node`'s own
    /// `ClientCtx` (ADR 0061 rung G, C-07 PR 5) — this fixture has no admin
    /// HTTP surface to reach the real route through, so this is a direct
    /// driver call, mirroring [`SimCluster::drain_gsi`]/[`SimCluster::
    /// drive_stream_seal`]'s own "call the production `ClientCtx` method
    /// directly, drive the simulator, return the result" shape. Splits
    /// EVERY tablet of `table` at its own byte-weighted median (never a
    /// `Splitting`/`Building` mid-split one, which classifies as a skip, not
    /// a failure) — kickoff only; the fork/cutover itself still needs
    /// [`SimCluster::drive_inplace_split_cutover`] polled afterward, exactly
    /// like every other split this fixture drives (see `sim_cluster_auto_
    /// split.rs`'s own `poll_split_converged` for the shape). Used by
    /// `sim_cluster_stream_janitor.rs`'s own retired-tablet scenarios —
    /// every other `sim_cluster_*` module reaches a split via the
    /// byte/rate auto-split triggers instead ([`SimCluster::
    /// set_auto_split_thresholds`]'s own opt-in loop), which a Streams
    /// disable/retention scenario has no reason to arm; a stream-triggered
    /// split needs `grow_stream`'s own byte-weighted-median kickoff
    /// specifically. Panics on a genuine driver error or a timeout, exactly
    /// like `drain_gsi`/`drive_stream_seal` — a caller wanting a per-tablet
    /// skip/error inspects the returned `Vec` itself.
    pub(crate) fn grow_stream(
        &mut self,
        node: u64,
        table: &str,
    ) -> Vec<(TabletId, ClientResponse)> {
        let ctx = self.shared.ctx(node);
        let table_owned = table.to_owned();
        let outcome: Option<Result<Vec<(TabletId, ClientResponse)>, String>> =
            self.spawn_and_capture(node, async move { ctx.grow_stream(&table_owned).await });
        match outcome {
            Some(Ok(results)) => results,
            Some(Err(e)) => panic!("grow_stream(node={node}, table={table}) failed: {e}"),
            None => panic!(
                "grow_stream(node={node}, table={table}) did not complete within {OP_BUDGET:?}"
            ),
        }
    }

    /// ADR 0073 Phase 2 (P2-D): make `node` play `profile` from now on — its
    /// handshake `ext`, and (control-bearing) its `RaftNode`'s own range,
    /// build and capped decode — through the single [`SimCluster::
    /// apply_profile`] helper that [`SimCluster::restart`] also uses. A node
    /// never given a profile is `Phase1`. `SimCluster` grow/join paths do not
    /// consult profiles (a grown node is Phase 1).
    pub(crate) fn set_binary_profile(
        &mut self,
        node: u64,
        profile: animus_control::sim_versions::BinaryProfile,
    ) {
        self.profiles.insert(node, profile);
        let live = self
            .control_index_of(node)
            .map(|idx| self.controls[idx].clone());
        self.apply_profile(node, live.as_ref());
    }

    /// The one place a node's profile is applied: wire `ext` for every role,
    /// plus the `RaftNode` side when `control` is given.
    fn apply_profile(&mut self, node: u64, control: Option<&RaftNode<SimEnv>>) {
        use animus_control::sim_versions::BinaryProfile;
        let p = self
            .profiles
            .get(&node)
            .copied()
            .unwrap_or(BinaryProfile::Phase1);
        self.sim.set_network_ext_for(nid(node), p.ext());
        if let Some(c) = control {
            let log = c.set_binary_profile(p);
            self.cap_logs.push((node, log));
        }
    }

    /// The profile `node` plays.
    pub(crate) fn profile_of(&self, node: u64) -> animus_control::sim_versions::BinaryProfile {
        self.profiles
            .get(&node)
            .copied()
            .unwrap_or(animus_control::sim_versions::BinaryProfile::Phase1)
    }

    /// Every capped-decode rejection on any node, ever — the delivery
    /// assertion's observable (empty in a faithful roll).
    pub(crate) fn cap_rejections(&self) -> Vec<(u64, animus_control::sim_versions::CapRejection)> {
        self.cap_logs
            .iter()
            .flat_map(|(n, l)| l.rejections().into_iter().map(move |r| (*n, r)))
            .collect()
    }

    /// Crash `node`: its tasks stay alive but muted (no sends land, its
    /// inbox is cleared) — `Simulator::crash`'s own contract. Use
    /// [`SimCluster::restart`] instead for a true process restart (a
    /// fresh `RaftNode`/`RaftKvNode` on the same id).
    pub(crate) fn crash(&mut self, node: u64) {
        self.sim.crash(nid(node));
        self.crashed.insert(node);
    }

    /// Test-only: crash `node` `delay` of virtual time from now, via a
    /// spawned task rather than a synchronous call — so the crash can land
    /// **while** a caller's own long-running, multi-`run_for` driver method
    /// (e.g. [`SimCluster::transfer_control_leadership_to`]) is still
    /// executing, not merely between two of the caller's own top-level
    /// calls. `Simulator::run_for` drains every scheduled task across the
    /// whole simulator, not just ones the immediate caller spawned, so a
    /// crash scheduled here before such a call fires at the right moment
    /// inside it. Used by
    /// `sim_cluster_backup_janitor::transfer_survives_the_armed_leader_being_deposed_before_handoff_completes`
    /// to reproduce, deterministically, the exact shape of race that a
    /// naturally-occurring election storm produced live for issue #900:
    /// an armed leadership transfer's own leader is deposed by an
    /// unrelated event before the handoff lands.
    pub(crate) fn schedule_crash_after(&mut self, node: u64, delay: Duration) {
        let sim = self.sim.clone();
        let env = self.shared.env(node);
        env.clone().spawn_task(async move {
            env.sleep(delay).await;
            sim.crash(nid(node));
        });
    }

    /// A true process restart of `node`: every task it owns is dropped
    /// (`Simulator::stop` — its control `RaftNode` driver (a control-bearing
    /// node) or its `ControlHandle::Remote` mirror-sync loop (a `NodeRole::
    /// Data` node), every hosted `RaftKvNode` driver, its reconciler-loop
    /// task, its relay receive loop), then rebuilt fresh on the same id. If
    /// `node` was `crash`ed (not merely alive), it is first un-muted
    /// (`Simulator::restart`, animus-sim's own required un-crash-before-stop
    /// sequencing — see that method's crate's own `CLAUDE.md` gotcha) so the
    /// following `stop` actually removes live tasks rather than muted ones.
    ///
    /// **Since ADR 0061 rung D4 PR 1, a data-capable node's fresh
    /// `Reconciler` reuses the SAME `MemoryTabletEngines` handle this node
    /// was built with** (`self.engines[node]`) — see the module doc's own
    /// restart bullet for why this node's tablet data is no longer wiped by
    /// a restart. **ADR 0061 rung L, C-12 PR 2/3**: this node's own
    /// [`NodeRole`] (`self.roles[node]`) is consulted throughout, so a
    /// `NodeRole::Control` node comes back control-only (no reconciler, no
    /// `ttl_reaper_loop`, no self-heartbeat) and — since PR 3 — a
    /// `NodeRole::Data` node comes back data-only (`ControlHandle::Remote`,
    /// its own mirror-sync loop, no local control `RaftNode`, no
    /// control-plane-leader-only janitor), rather than unconditionally
    /// forcing every restarted node combined.
    ///
    /// **Dispatches on [`SimCluster::control_index_of`], not `node <
    /// self.controls.len()` (ADR 0061 rung N, C-14 PR 2 — see that
    /// method's own doc for why the raw comparison stopped being sound the
    /// instant a control voter can be minted after construction, at any
    /// unused node id)**: `Some(idx)` means `node` is a control-bearing
    /// voter this fixture tracks locally, restarted `Local` (`RaftNode`
    /// handle) and indexed back into `self.controls[idx]`, never
    /// `self.controls[node]`; `None` means `node` is a `NodeRole::Data`
    /// node (constructed or grown, [`SimCluster::grow`]), restarted
    /// `Remote` (`ControlHandle::Remote`, dialing `self.control_node_ids`
    /// — the real control-bearing prefix — as its `WatchMetadata` seeds).
    ///
    /// **A real, latent bug this rung found and fixed**: a restarted
    /// control-bearing node's fresh `RaftNode` now takes `control_ids`
    /// (only the real control voters) as its own membership, not
    /// `0..self.nodes` — the pre-PR-3 `all_ids` binding, harmless only as
    /// long as every node ran the control plane. The instant any
    /// `NodeRole::Data` node exists (at construction, since this PR, or via
    /// a pre-existing [`SimCluster::grow`] call), `self.nodes` no longer
    /// equals the control voter count, so `all_ids` would have silently
    /// listed a non-voter as a Raft member on every restart of an original
    /// node — never previously exercised (no `sim_cluster_growth.rs`
    /// scenario ever combined `grow` with a `restart` of an original node).
    pub(crate) fn restart(&mut self, node: u64) {
        let role = self.roles[node as usize];
        let id = nid(node);
        if self.crashed.remove(&node) {
            self.sim.restart(id.clone());
        }
        self.sim.stop(id.clone());

        // ADR 0061 rung N, C-14 PR 2: the real, CURRENT control-bearing
        // voter set — `self.control_node_ids` (index -> node id), never
        // `0..self.controls.len()` (which assumed node id == index, false
        // the instant a control voter is minted past construction) and
        // never `0..self.nodes` (which the instant this cluster carries
        // any `NodeRole::Data` node no longer names only real control
        // voters — see this method's own doc).
        let control_ids: Vec<NodeId> = self.control_node_ids.iter().copied().map(nid).collect();

        if let Some(idx) = self.control_index_of(node) {
            // ---- control-bearing node (NodeRole::Both / NodeRole::Control) ----
            let fresh_control: RaftNode<SimEnv> = start_control(
                self.backend,
                self.sim.env(id.clone()),
                control_ids.clone(),
                None,
                self.control_syskv[idx].clone(),
            );
            let fresh_relay: SimRelayClient<SimEnv> = SimRelayClient::new(self.sim.env(id.clone()));
            // ADR 0073 Phase 2 (P2-D): a restart rebuilds the `RaftNode` with
            // the Phase 1 defaults; re-apply the node's profile before any
            // simulated time passes (one helper, never half-applied).
            self.apply_profile(node, Some(&fresh_control));

            // A restarted node's own `Simulator::stop` dropped its previous
            // `heartbeat_loop` task along with everything else it owned —
            // see `SimCluster::new`'s own comment on why this is
            // load-bearing, not optional. ADR 0061 rung L, C-12 PR 2:
            // skipped for a `NodeRole::Control` node, mirroring
            // `new_with_roles`'s own construction (see that method's
            // identical gate for why).
            if role.has_data() {
                let heartbeat_env = self.sim.env(id.clone());
                heartbeat_env.spawn_task(animus_control::node::heartbeat_loop(
                    heartbeat_env.clone(),
                    control_ids.clone(),
                ));
            }

            let mut ctx = self.shared.ctx(node);
            // Break the OLD relay's own installed-handler self-cycle (see
            // `SimRelayClient::shutdown`'s own doc for the mechanism) before
            // superseding it below — the closure `SimCluster::new`/a prior
            // `restart` installed on it captured a clone of the ClientCtx
            // this node had *then*, which itself held a clone of this same
            // relay, so nothing outside an explicit clear ever frees that
            // generation: `ctx.relay = fresh_relay.clone()` only drops this
            // ONE reference to it (the field on the ctx local to this
            // call), never the closure's own captured one sitting inside
            // the relay's own handler slot. Without this, every restart in
            // a scenario leaks one more whole node-generation's worth of
            // state (edge/backup/segment handles, the control handle at
            // that point, …) — found investigating the animusd
            // `sim_cluster_*` tier's per-test RSS growth persisting after
            // `Simulator::shutdown` alone (that fix breaks the *separate*
            // Simulator-task-queue cycle a perpetual background loop forms,
            // not this one) — see `docs/engineering-lessons.md`'s matching
            // entry.
            ctx.relay.shutdown();
            ctx.control = GenericControlHandle::Local(fresh_control.clone());
            ctx.relay = fresh_relay.clone();

            // C-06 PR 4 (2026-09-08, issue found investigating
            // `dynamowire_stop_restart`): `SimCluster::new` registers every
            // control-bearing node's own control handle onto
            // `ClusterEdgeState::control` via `edge.register_control(
            // control.clone())`, because `ClientCtx::propose_schema`'s
            // LOCAL-propose fast path reads `ctx.edge`'s registry, not
            // `ctx.control` — the two are different fields with different
            // lifecycles (`animus-node/CLAUDE.md`'s `ControlHandle` entry).
            // This `restart` rebuilds `ctx.control` above but, before this
            // fix, never told the edge about the fresh handle at all — so a
            // restarted node's `ClusterEdgeState::control` entry kept
            // pointing at the OLD, `Simulator::stop`ped (dead) `RaftNode`
            // forever after. Reads still worked (they go through
            // `ctx.control` directly), but any NEW schema proposal issued
            // through this node's own fast path (e.g.
            // `ensure_txn_idempotency_table`'s `CreateTableSchema`, which
            // `TransactWriteItems`'s `ClientRequestToken` bootstrap needs)
            // spun until `SCHEMA_COMMIT_TIMEOUT`, even with a real,
            // reachable, healthy leader elsewhere — reproduced
            // deterministically via `dynamowire_stop_restart_s02` (an
            // ordinary, non-transactional `CreateTable` from the restarted
            // node reproduced the identical failure, proving this was
            // general control-plane-restart infrastructure, not anything
            // transact-specific).
            //
            // **`register_control` itself is the wrong call here — it only
            // APPENDS** (its own doc: "called once per node," true in
            // production, where a restart always gets a brand-new
            // `ClusterEdgeState`; this fixture instead reuses the SAME
            // `Arc<ClusterEdgeState>` across a restart). A first fix that
            // called `register_control` here left `dynamowire_stop_
            // restart_s02` failing identically — the edge's `control` vec
            // now held BOTH the stale, stopped handle and the fresh one,
            // and `leader_handle()`'s `find` could return the stale one
            // first (frozen at whatever leadership belief it held the
            // instant it was stopped), silently reintroducing the exact
            // bug the append was meant to fix. Use
            // [`ClusterEdgeState::replace_control`] instead — it clears
            // the vec before pushing, so this restarted node's edge holds
            // exactly one control handle at all times, the same invariant
            // `SimCluster::new` establishes and every other control-bearing
            // node in the cluster maintains for its own entire lifetime.
            ctx.edge.replace_control(fresh_control.clone());

            // ADR 0061 rung D4 PR 1: every `RaftKvNode` driver task this
            // node owned — for ANY tablet, hand-hosted or wire-provisioned
            // — was just dropped by `Simulator::stop` above, so every one
            // of this node's own edge registrations is now stale (a live
            // handle for a driver task that no longer exists). Purge them
            // all — scanning `ctx.edge.hosted_groups()` directly rather
            // than this fixture's own `tablets_snapshot()` bookkeeping,
            // which (like `TabletInfo` generally) only ever knows about a
            // table `create_table_with_replication` itself provisioned,
            // never a wire-created one — the fresh reconciler built below
            // re-hosts every one of them fresh from `Metadata`.
            for (tablet, _group) in ctx.edge.hosted_groups() {
                ctx.edge.unregister_raftkv(tablet, id.clone());
            }

            // ADR 0061 rung L, C-12 PR 2: skipped for a `NodeRole::Control`
            // node — mirroring `new_with_roles`'s own construction-time
            // gate (see that method's identical comment for why).
            if role.has_data() {
                let mut reconciler = build_reconciler(
                    ctx.env.clone(),
                    self.engines[node as usize].clone(),
                    self.backend,
                    id.clone(),
                    ctx.edge.clone(),
                );
                // Respawned after `Simulator::stop` dropped the old one —
                // re-opt into CP-data quiescence with the SAME threshold
                // this cluster was built with, mirroring
                // `segment_janitor_retention`'s own respawn below. A no-op
                // when this cluster never called `new_with_cp_quiescence`
                // (`self.cp_quiesce_after` is `None`).
                if let Some(after) = self.cp_quiesce_after {
                    reconciler.enable_quiescence(after);
                }
                spawn_reconciler_loop(ctx.clone(), reconciler);
            }

            // ADR 0061 rung L, C-12 PR 3: `backup_janitor_loop`/
            // `segment_janitor_loop`/`index_backfill_loop` are
            // control-plane-leader-only (never data-role-gated, W-10/ADR
            // 0043 §A9) — respawned here only for a `has_control()` node,
            // mirroring `new_with_roles`'s own construction-time gate (see
            // that method's identical comment for the production
            // cross-check). `ctx.backup_store`/`ctx.segment_store` are
            // untouched by this restart (never reassigned above), so each
            // respawned loop still shares the SAME underlying
            // `SimSegmentStore` every other node writes to.
            if role.has_control() {
                let janitor_env = ctx.env.clone();
                janitor_env.spawn_task(backup_janitor::backup_janitor_loop(
                    ctx.clone(),
                    SIM_FALLBACK_TICK,
                ));

                let segment_janitor_env = ctx.env.clone();
                segment_janitor_env.spawn_task(segment_janitor::segment_janitor_loop(
                    ctx.clone(),
                    self.segment_janitor_retention,
                    SIM_FALLBACK_TICK,
                ));

                // ADR 0061 rung J (C-10 PR 4): without this a node's own
                // index-backfill completion aggregator never runs again
                // after a restart, so a `Creating` GSI whose backfill
                // happens to finish only after this node has restarted
                // would never observe the completion this loop is the one
                // thing that flips it to `Active`.
                let index_backfill_env = ctx.env.clone();
                index_backfill_env.spawn_task(index_backfill::index_backfill_loop(
                    ctx.clone(),
                    SIM_FALLBACK_TICK,
                ));
            }

            // ADR 0061 rung I (C-09 PR 2): respawn at the same
            // [`SIM_TTL_SWEEP_INTERVAL`], gated on `has_data()` (ADR 0061
            // rung L, C-12 PR 2) — the identical `new_with_roles`-time
            // gate, see that method's own comment.
            if role.has_data() {
                let ttl_reaper_env = ctx.env.clone();
                ttl_reaper_env.spawn_task(ttl_reaper::ttl_reaper_loop(
                    ctx.clone(),
                    SIM_TTL_SWEEP_INTERVAL,
                ));
            }

            let ctx_for_server = ctx.clone();
            fresh_relay.serve(move |req| {
                let ctx = ctx_for_server.clone();
                async move { forwarding::handle_relayed_request(&ctx, req).await }
            });

            self.controls[idx] = fresh_control;
            spawn_version_loop(&ctx);
            self.shared.set_ctx(node, ctx);
        } else {
            // ---- data-only node (NodeRole::Data), constructed or grown (ADR 0061 rung L, C-12 PR 3) ----
            assert_eq!(
                role,
                NodeRole::Data,
                "SimCluster::restart(node={node}): a node id with no SimCluster::\
                 control_index_of entry must be NodeRole::Data — got {role:?}; this \
                 invariant is established by SimCluster::new_with_roles's own control-prefix \
                 requirement (at construction) and SimCluster::grow's own append-only \
                 NodeRole::Data shape (a NodeRole::Data node is never registered into \
                 self.control_index)"
            );

            let seeds: Vec<String> = control_ids.iter().map(NodeId::to_string).collect();
            let fresh_relay: SimRelayClient<SimEnv> = SimRelayClient::new(self.sim.env(id.clone()));
            let fresh_remote =
                GenericRemoteControlClient::new(seeds.clone(), fresh_relay.clone(), CLIENT_TIMEOUT);

            let mut ctx = self.shared.ctx(node);
            // Identical relay-handler-self-cycle break as the
            // control-bearing branch above — see that branch's own comment
            // for the full mechanism.
            ctx.relay.shutdown();
            ctx.control = GenericControlHandle::Remote(fresh_remote.clone());
            ctx.relay = fresh_relay.clone();

            // A `NodeRole::Data` node's edge never had `register_control`
            // called on it in the first place (only a control-bearing
            // node's `Local` handle is ever registered there — see
            // `SimCluster::new_with_roles`'s own construction-time
            // register_control loop) — so, unlike the control-bearing
            // branch above, there is no stale `Local` registration to
            // `replace_control` here.
            for (tablet, _group) in ctx.edge.hosted_groups() {
                ctx.edge.unregister_raftkv(tablet, id.clone());
            }

            let mut reconciler = build_reconciler(
                ctx.env.clone(),
                self.engines[node as usize].clone(),
                self.backend,
                id.clone(),
                ctx.edge.clone(),
            );
            // Re-opt into CP-data quiescence with the SAME threshold this
            // cluster was built with — mirroring the control-bearing
            // branch's own identical respawn above (`self.cp_quiesce_after`
            // is `None`, a no-op, unless this cluster called
            // `new_with_cp_quiescence`).
            if let Some(after) = self.cp_quiesce_after {
                reconciler.enable_quiescence(after);
            }
            spawn_reconciler_loop(ctx.clone(), reconciler);

            let heartbeat_env = self.sim.env(id.clone());
            heartbeat_env.spawn_task(animus_control::node::heartbeat_loop(
                heartbeat_env.clone(),
                control_ids.clone(),
            ));

            let ttl_reaper_env = ctx.env.clone();
            ttl_reaper_env.spawn_task(ttl_reaper::ttl_reaper_loop(
                ctx.clone(),
                SIM_TTL_SWEEP_INTERVAL,
            ));

            // Deliberately NOT respawned here — control-plane-leader-only,
            // and a `NodeRole::Data` node's `ControlHandle::Remote` can
            // structurally never become control-plane leader (verified
            // against production: `BoundDataNode::start_data_with_growth`
            // never spawns `backup_janitor_loop`/`segment_janitor_loop`/
            // `index_backfill_loop` either, `crates/animusd/src/lib.rs`).

            let ctx_for_server = ctx.clone();
            fresh_relay.serve(move |req| {
                let ctx = ctx_for_server.clone();
                async move { forwarding::handle_relayed_request(&ctx, req).await }
            });

            self.shared.set_ctx(node, ctx.clone());
            spawn_version_loop(&ctx);

            // The one genuinely new mechanism a `NodeRole::Data` node's
            // restart needs — a fresh `SimEnv`-native mirror-sync loop over
            // the fresh `ControlHandle::Remote` above (`SimCluster::grow`'s
            // own established primitive; see that function's own doc for
            // why this can't just call `animusd`'s own
            // `remote_metadata_sync_loop`).
            spawn_remote_mirror_sync_loop(ctx, fresh_remote, seeds);
        }

        // ADR 0061 rung D4 PR 2: `Simulator::stop` above dropped this
        // node's own `auto_split_loop` task along with everything else it
        // owned, exactly like `heartbeat_loop` — respawn it with the SAME
        // configuration if this cluster ever opted in (`self.auto_split`
        // is `None` for every scenario that never called
        // `set_auto_split_thresholds`, so this is a no-op there). Applies
        // uniformly to both branches above (ADR 0061 rung L, C-12 PR 3) —
        // production spawns `auto_split_loop` on a data-only node too
        // (`BoundDataNode::start_data_with_growth`), never control-plane-
        // leader-gated (it self-gates per tablet it leads, not per node).
        if let Some(thresholds) = self.auto_split {
            self.spawn_auto_split(node, thresholds);
        }
    }

    /// A handle onto this cluster's own `Simulator` (a cheap clone) — for
    /// the whole-cluster stop / disk-fault / transcode sequence of the
    /// upgrade corpus (`sim_cluster_upgrade_corpus`), which needs
    /// `Simulator::stop` WITHOUT [`SimCluster::restart`]'s immediate
    /// rebuild, and `set_disk_config_for`.
    pub(crate) fn simulator(&self) -> Simulator {
        self.sim.clone()
    }

    /// Symmetrically partition `a` and `b` (`Simulator::partition_pair`).
    pub(crate) fn partition(&mut self, a: u64, b: u64) {
        self.sim.partition_pair(nid(a), nid(b));
    }

    /// Directed per-link network-fault override (`Simulator::
    /// set_link_net_config`) — unlike [`SimCluster::partition`], this models
    /// a genuinely alive but SLOW peer (e.g. a large `base_delay`/
    /// `max_jitter`, no drop) rather than an unreachable one: `from` stays
    /// fully up, it just takes longer than usual for a message it sends
    /// `to` to arrive. [`SimCluster::heal_all`] resets every link back to
    /// `NetConfig::default()`, this override included.
    pub(crate) fn set_link_net_config(&mut self, from: u64, to: u64, cfg: NetConfig) {
        self.sim.set_link_net_config(nid(from), nid(to), cfg);
    }

    /// Heal every partition this fixture has created and `Simulator::
    /// restart` every `crash`ed node (un-muting it — this does not touch
    /// a node that was `restart`ed via [`SimCluster::restart`], which was
    /// never `crash`ed in the first place). Resets `NetConfig` to default
    /// too, mirroring `raftkv_linearizable.rs`'s own `Group::heal_all` —
    /// a fired ambient network fault must not outlive its intended window.
    pub(crate) fn heal_all(&mut self) {
        for i in 0..self.nodes as u64 {
            for j in (i + 1)..self.nodes as u64 {
                self.sim.heal(nid(i), nid(j));
            }
        }
        let crashed: Vec<u64> = self.crashed.iter().copied().collect();
        for n in crashed {
            self.sim.restart(nid(n));
        }
        self.crashed.clear();
        self.sim.set_net_config(NetConfig::default());
    }

    /// Advance virtual time by `dur` with nothing else scheduled — for a
    /// caller that wants to hold a fault open, wait out an election
    /// window, or drain a background effect between two assertions.
    pub(crate) fn run_for(&mut self, dur: Duration) {
        self.sim.run_for(dur);
    }

    /// Replace every node's simulated disk behavior (ENOSPC injection, issue
    /// #1228's every-replica-full window). Applies to retained engines and WALs
    /// alike; pass `DiskConfig::default()` to return space.
    pub(crate) fn set_disk_config(&mut self, cfg: animus_sim::DiskConfig) {
        self.sim.set_disk_config(cfg);
    }

    /// The seed this cluster was built from — for an assertion message
    /// naming a replayable run (`ANIMUS_SEED=<seed>`, root `CLAUDE.md`'s
    /// convention).
    pub(crate) fn seed(&self) -> u64 {
        self.sim.seed()
    }

    /// A pure, additive, seed-reproducible snapshot of how much executor
    /// work this cluster's underlying `Simulator` has done so far
    /// (`animus_sim::SimStats` — `task_polls`/`timer_fires`, ADR 0061 rung
    /// I C-09 PR 3's follow-on, 2026-09-09). Read once before and once
    /// after a scenario, then subtract, to get a per-scenario executor-cost
    /// delta — the primitive `sim_cluster_dynamo_corpus.rs::run_scenario`
    /// uses to pin each scenario's own cost deterministically, independent
    /// of real wall-clock noise. See that constant's own doc for why this
    /// exists: the cost of every always-on `SimCluster` fallback loop
    /// compounds silently across scenarios unless something measures it.
    pub(crate) fn sim_stats(&self) -> animus_sim::SimStats {
        self.sim.stats()
    }

    /// `node`'s own current wall-clock epoch second (ADR 0061 rung I,
    /// C-09 PR 2) — `animus_env::Clock::wall_now`, a pure function of
    /// virtual time (`animus_sim::SimEnv::wall_now`'s own doc: `UnixMillis(
    /// SIM_WALL_EPOCH_MS + self.now().0 / 1_000_000)`), so this is
    /// deterministic and seed-reproducible like everything else here — no
    /// real clock read anywhere. Every node shares the same simulator, so
    /// this reads identically regardless of which `node` is asked; a test
    /// picks whichever node it already has in hand. Used to mint a TTL
    /// attribute a few virtual seconds in the past/future without ever
    /// touching `SystemTime`.
    pub(crate) fn wall_now_secs(&self, node: u64) -> u64 {
        self.shared.env(node).wall_now().as_secs()
    }

    /// **ADR 0061 rung D4 PR 4: add a node after construction** — the one
    /// piece of ADR 0030/0032 growth/decommission machinery [`SimCluster::
    /// new`] structurally cannot exercise (the module doc's own "the whole
    /// node set is known at construction" note). `role` is `"data"`
    /// (data-only growth, this method's own original scope) or `"combined"`
    /// (ADR 0061 rung N, C-14 PR 4 — a new control-plane voter, via
    /// `change_membership`/`admin_add_control_member`, that ALSO carries a
    /// full data role; dispatches straight to [`SimCluster::grow_combined`],
    /// see that method's own doc for the mechanism — it needed no new
    /// design, only composing [`SimCluster::grow_control`]'s own real
    /// control-voter admission with this method's own data-role assembly
    /// below, since the two are structurally independent axes). Returns the
    /// new node's own `u64` index (always
    /// `self.node_count()` as observed just before this call — indices are
    /// **never reused**, even across a later [`SimCluster::remove`] of a
    /// different node, since this fixture only ever appends).
    ///
    /// Mirrors `animusd::BoundDataNode::start_data_with_growth`'s real
    /// construction (see that method's own doc) as closely as a `SimEnv`
    /// fixture can — same `ControlHandle::Remote(RemoteControlClient::new(
    /// ..))`, same per-node reconciler/heartbeat/TTL-reaper/auto-split
    /// spawns a [`NodeRole::Data`] node built by [`SimCluster::
    /// new_with_roles`] already gets, deliberately excluding the
    /// control-plane-leader-only `backup_janitor_loop`/`segment_janitor_
    /// loop`/`index_backfill_loop` trio (ADR 0061 rung L, C-12 PR 3 — see
    /// this method's own inline comment at its janitor-spawn site) — with
    /// two further deliberate departures, both documented at their own call
    /// site below: **self-registration is the fixture's own `RegisterNode`+
    /// `UpsertMember{Active}` control-plane bypass** (`SimCluster::
    /// seed_members`'s idiom, not `ClientCtx::admin_add_member`'s real
    /// relay+failure-detector-promotion dance), and **the mirror-sync loop
    /// is [`spawn_remote_mirror_sync_loop`]**, a `SimEnv`-native
    /// reimplementation of `remote_metadata_sync_loop` (see that function's
    /// own doc for why the production one can't be called directly).
    ///
    /// **Route tables are patched, not synced** — every existing node's own
    /// `client_route`/`intra_route` gains this node's entry via one direct
    /// mutation of each `Arc<Mutex<..>>` map, and the new node's own routes
    /// are seeded from the (now-patched) union. This is deliberately NOT a
    /// `route_sync_loop`/`intra_route_sync_loop` equivalent — those loops
    /// exist in production because a real node only ever learns of another
    /// one incrementally, over time, from `Metadata`; this fixture already
    /// holds every `ClientCtx` in one process, so a one-shot patch at the
    /// instant of growth is both simpler and sufficient for every scenario
    /// this rung's own module needs. A future rung wanting to prove the real
    /// sync loops themselves would need to build them fresh here, not widen
    /// this one.
    ///
    /// Returns once every node's own view of `Metadata::members` shows the
    /// new node `Active` (converged-or-timeout polled, the same discipline
    /// every other DDL-shaped method on this fixture uses) — so a caller's
    /// very next op issued from the new node, or targeting it, can rely on
    /// that being true.
    pub(crate) fn grow(&mut self, role: &str) -> u64 {
        if role == "combined" {
            return self.grow_combined();
        }
        assert_eq!(
            role, "data",
            "SimCluster::grow supports role=\"data\" (data-only growth) and \
             role=\"combined\" (dispatches to SimCluster::grow_combined) only — \
             see this method's own doc"
        );
        let new_n = self.nodes as u64;
        let id = nid(new_n);
        let addr = animus_node::sim_addr(&id);

        // The CURRENT control quorum's own addresses — this fixture's
        // `SimRelayClient` addressing convention (`NodeId::to_string()`) is
        // identical to `client_route`/`intra_route`'s own entries built in
        // `SimCluster::new`. ADR 0061 rung N, C-14 PR 2: derived from
        // `self.control_node_ids` (index -> node id), never `0..self.
        // controls.len()` (which assumed node id == index — no longer
        // true once `SimCluster::grow_control` can mint a control voter
        // past construction) — this `grow` method itself still only ever
        // supports `role == "data"`, so `self.controls` never grows via
        // this call, but the control quorum it dials may already have
        // grown via a prior `grow_control` call.
        let control_ids: Vec<NodeId> = self.control_node_ids.iter().copied().map(nid).collect();
        let seeds: Vec<String> = control_ids.iter().map(NodeId::to_string).collect();

        // Patch every EXISTING node's own route tables with the new node's
        // entry, then read back the union from node 0's own (now-patched)
        // map as the new node's own initial route tables — see this
        // method's own doc for why a one-shot patch, not a sync loop, is
        // the right shape here.
        for n in 0..self.nodes as u64 {
            let existing = self.shared.ctx(n);
            existing
                .client_route
                .lock()
                .expect("client route poisoned")
                .insert(id.clone(), addr.clone());
            existing
                .intra_route
                .lock()
                .expect("intra route poisoned")
                .insert(id.clone(), addr.clone());
        }
        let route: BTreeMap<NodeId, String> = self
            .shared
            .ctx(0)
            .client_route
            .lock()
            .expect("client route poisoned")
            .clone();

        let env = self.sim.env(id.clone());
        let relay: SimRelayClient<SimEnv> = SimRelayClient::new(env.clone());
        let remote = GenericRemoteControlClient::new(seeds.clone(), relay.clone(), CLIENT_TIMEOUT);
        let control = GenericControlHandle::Remote(remote.clone());
        let edge = ClusterEdgeState::<SimEnv>::new();

        let admin = Arc::new(AdminInfo {
            auto_split_ops_rate_threshold: None,
            throttle_read_units: None,
            throttle_write_units: None,
            pitr_retention: crate::pitr_janitor::DEFAULT_PITR_RETENTION,
            node_id: Some(id.clone()),
            internal_addr: Some(placeholder_addr()),
            client_addr: placeholder_addr(),
            dynamo_addr: None,
            admin_addr: placeholder_addr(),
            role: "data",
            control_ids: control_ids.clone(),
            peers: BTreeMap::new(),
            admin_addrs: vec![placeholder_addr()],
            auto_split_bytes_threshold: None,
            backup_store: None,
            segment_store: None,
            quiesce_after_ms: None,
            auth_enabled: None,
            auth_access_key_ids: None,
            otlp_endpoint: None,
        });

        let ctx: SimNodeCtx = ClientCtx {
            control,
            edge: edge.clone(),
            env: env.clone(),
            // `MetricsHandle::recording()`, not `::noop()` — see the
            // identical fix's own doc comment in `SimCluster::new` above
            // (ADR 0061 rung H, C-08 PR 5): `noop()` is one process-wide
            // shared sink, which corrupts the `is_leader` gauge across
            // every node/tablet/`SimCluster` instance in the same test
            // binary process the moment any `RaftKvNode` transitions role.
            data: Some(DataRole {
                raftkv_metrics: MetricsHandle::recording(),
                base_id: id.clone(),
                stream_seal_knobs: StreamSealKnobs::default(),
                change_rates: ChangeRateTracker::default(),
                request_rates: RequestRateTracker::default(),
                bg: sim_split_permits(&env),
            }),
            // ADR 0061 rung L, C-12 PR 3: the SAME shared `SimSegmentStore`
            // every other node's own `ClientCtx::segment_store` wraps
            // (`SimCluster::segment_store`, ADR 0061 rung G C-07 PR 2) —
            // previously an inert per-node `Fs` placeholder, unlike
            // `backup_store`'s own shared-store treatment immediately
            // below; a grown node's own stream-segment reads/writes
            // (`index_drain::seal_now` via `SimCluster::drive_stream_seal`)
            // now see every other node's writes too, exactly like a real S3
            // bucket would.
            segment_store: SegmentStoreHandle::S3(Arc::new(self.segment_store.clone())),
            backup_store: BackupStoreHandle::S3(Arc::new(self.backup_store.clone())),
            export_store_factory: Arc::new(Mutex::new(default_export_store_factory(
                None,
                env.clone(),
            ))),
            backup_janitor_progress: Arc::new(Mutex::new(
                animus_node::backup_janitor::JanitorProgress::default(),
            )),
            mrec: Arc::new(crate::mrec_peer::MrecConfig::default()),
            ttl_reaper_progress: Arc::new(Mutex::new(
                animus_node::ttl_reaper::TtlReaperProgress::default(),
            )),
            segment_janitor_progress: Arc::new(Mutex::new(
                segment_janitor::SegmentJanitorProgress::default(),
            )),
            client_route: Arc::new(Mutex::new(route.clone())),
            intra_route: Arc::new(Mutex::new(route)),
            admin,
            metrics_history: Arc::new(Mutex::new(VecDeque::new())),
            remote_metadata: Arc::new(Mutex::new(None)),
            control_storage: None,
            dynamo_auth: None,
            tls: None,
            relay: relay.clone(),
            throttle: ThrottleTracker::new(),
            throttle_defaults: Arc::new(ThrottleDefaults::default()),
            any_table_throughput: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            overload: SimOverload::state(),
        };

        // Install the relay server, exactly like `SimCluster::new`/
        // `restart` do for every other node.
        let ctx_for_server = ctx.clone();
        relay.serve(move |req| {
            let ctx = ctx_for_server.clone();
            async move { forwarding::handle_relayed_request(&ctx, req).await }
        });

        self.shared.push_ctx(ctx.clone());
        spawn_version_loop(&ctx);
        self.engines.push(MemoryTabletEngines::new());
        // ADR 0061 rung L, C-12 PR 2: keeps `self.roles` index-aligned with
        // `self.engines`/`self.shared`'s own ctxs — `grow` supports
        // `role == "data"` only (the assert above), so this is always
        // `NodeRole::Data`.
        self.roles.push(NodeRole::Data);
        self.nodes += 1;

        // Self-registration: `RegisterNode` + `UpsertMember{Active}`,
        // proposed directly on the current control leader — the identical
        // control-plane bypass idiom `SimCluster::seed_members` uses for the
        // initial node set, deliberately not `ClientCtx::admin_add_member`'s
        // real relay + `Down`-then-failure-detector-promotion dance (see
        // this method's own doc).
        let leader = self.control_leader_index();
        let addrs = NodeAddrs {
            internal: addr.clone(),
            client: addr.clone(),
            intra: addr.clone(),
            admin: addr,
            role: "data".to_owned(),
        };
        assert!(
            matches!(
                self.controls[leader].propose(MetaCommand::RegisterNode {
                    node: id.clone(),
                    addrs,
                    labels: BTreeMap::new(),
                    capacity: None,
                }),
                ProposeResult::Accepted { .. }
            ),
            "RegisterNode must be accepted by the current control leader (grow node={new_n})"
        );
        assert!(
            matches!(
                self.controls[leader].propose(MetaCommand::UpsertMember {
                    node: id.clone(),
                    labels: BTreeMap::new(),
                    status: NodeStatus::Active,
                }),
                ProposeResult::Accepted { .. }
            ),
            "UpsertMember must be accepted by the current control leader (grow node={new_n})"
        );

        // Heartbeat the (pre-growth) control voter set — load-bearing, the
        // identical `SimCluster::new`/`restart` reasoning: a member with no
        // heartbeat loop running flips back to `Down` within
        // `DETECT_TIMEOUT` of the control group's own failure detector.
        let hb_env = env.clone();
        hb_env.spawn_task(animus_control::node::heartbeat_loop(
            hb_env.clone(),
            control_ids,
        ));

        // The real per-node tablet-host reconciler — identical construction
        // to `SimCluster::new`/`restart`, including the same CP-data
        // quiescence opt-in (`self.cp_quiesce_after`) if this cluster was
        // built with `new_with_cp_quiescence`.
        let mut reconciler = build_reconciler(
            env.clone(),
            self.engines[new_n as usize].clone(),
            self.backend,
            id.clone(),
            edge,
        );
        if let Some(after) = self.cp_quiesce_after {
            reconciler.enable_quiescence(after);
        }
        spawn_reconciler_loop(ctx.clone(), reconciler);

        // The TTL reaper (ADR 0061 rung I, C-09) — data-role-gated, not
        // control-plane-leader-gated, so a data-only grown node needs one
        // exactly like a combined node does (`ClientCtx::data()` is
        // `Some` here). ADR 0061 rung L, C-12 PR 3: this was a real,
        // previously-latent gap — this node never got a TTL reaper at all
        // before this fix, even though production's own `BoundDataNode::
        // start_data_with_growth` spawns one on every data-only node
        // (`crates/animusd/src/lib.rs`).
        let ttl_reaper_env = env.clone();
        ttl_reaper_env.spawn_task(ttl_reaper::ttl_reaper_loop(
            ctx.clone(),
            SIM_TTL_SWEEP_INTERVAL,
        ));

        // Deliberately NOT spawned here — `backup_janitor_loop`/
        // `segment_janitor_loop`/`index_backfill_loop` are control-plane-
        // leader-only (never data-role-gated, W-10/ADR 0043 §A9), and this
        // node's `ControlHandle::Remote` can structurally never become
        // control-plane leader (verified against production:
        // `BoundDataNode::start_data_with_growth` spawns none of the
        // three either). ADR 0061 rung L, C-12 PR 3: a real,
        // previously-latent divergence from production — this method used
        // to spawn `backup_janitor_loop` unconditionally, a permanent,
        // harmless (`control_leader()` answering `None` forever) but
        // production-inaccurate no-op; removed rather than left in place,
        // matching [`SimCluster::new_with_roles_and_segment_janitor_
        // retention`]'s own `has_control()` gate for the identical three
        // loops, and [`SimCluster::restart`]'s matching data-only branch.

        // Auto-split, if this cluster opted in — identical to
        // `SimCluster::restart`'s own respawn.
        if let Some(thresholds) = self.auto_split {
            self.spawn_auto_split(new_n, thresholds);
        }

        // The one genuinely new mechanism this rung adds: a `SimEnv`-native
        // mirror-sync loop driving `ControlHandle::Remote`'s real
        // observe/observe_delta/leader-hint logic — see that function's own
        // doc for why this couldn't just call `animusd`'s own
        // `remote_metadata_sync_loop`.
        spawn_remote_mirror_sync_loop(ctx, remote, seeds);

        // Converge: every node's own view of `Metadata::members` shows the
        // new node `Active` — including the new node's own `Remote` mirror,
        // which only becomes true once `spawn_remote_mirror_sync_loop`'s
        // first round trip lands.
        let target = id;
        let total = self.nodes as u64;
        self.poll_until(Duration::from_secs(10), move |c| {
            (0..total).all(|n| {
                c.metadata(n)
                    .members
                    .get(&target)
                    .is_some_and(|m| m.status == NodeStatus::Active)
            })
        });

        new_n
    }

    /// **ADR 0061 rung N, C-14 PR 2: the real control-plane voter growth
    /// primitive** — the one piece of ADR 0037's runtime control-membership
    /// machinery no `SimCluster` primitive could reach before this PR (see
    /// [`SimCluster::grow`]'s own doc, and `sim_cluster_control_membership_
    /// admin.rs`'s own module doc, "What `SimCluster` can and cannot host
    /// for this rung" — both name this exact gap and defer it here). Mints
    /// a genuinely fresh `RaftNode<SimEnv>` at the next free node id,
    /// starts its life as a quiet non-voter — mirroring `tests/control_
    /// membership_admin.rs::join_control_nonvoter`'s real-socket shape as
    /// closely as this fixture's in-process construction allows — self-
    /// registers it for real over the relayed `ProposeSchema`/
    /// `RegisterNode` path (never a bypass propose), then admits it as a
    /// live voter through the REAL `POST /admin/control/member/add` path
    /// (`ClientCtx::admin_add_control_member`, `SimCluster::admin`), and
    /// converges on every control-bearing node's own live voter belief
    /// (including the new node's own) actually including it before
    /// returning its id.
    ///
    /// **`NodeRole::Control` only** — no `DataRole`, no reconciler, no
    /// data-plane background loop (`ttl_reaper_loop`/`auto_split_loop`), no
    /// self-heartbeat (a control-only node is never registered into
    /// `Metadata::members`, so it has nothing to heartbeat about — mirrors
    /// [`SimCluster::new_with_roles`]'s own identical `NodeRole::Control`
    /// skip, see that method's own doc) — but DOES get the three control-
    /// plane-leader-gated janitors (`backup_janitor_loop`/`segment_
    /// janitor_loop`/`index_backfill_loop`), the identical `has_control()`
    /// gate every other control-bearing node gets, since this node can
    /// genuinely become control-plane leader the moment it's a real voter
    /// and must do a leader's full job when it is one.
    ///
    /// **Mechanism, in order:**
    /// 1. Mint the next free node id (`self.nodes`, never reused —
    ///    `SimCluster` only ever appends); build its own `SimEnv`/relay;
    ///    patch every existing node's `client_route`/`intra_route` with its
    ///    entry, and vice versa — [`SimCluster::grow`]'s own one-shot
    ///    direct patch, not a sync loop (see that method's own doc for why
    ///    that's sufficient here).
    /// 2. Build a fresh `RaftNode<SimEnv>` via `RaftNode::start_with_
    ///    metrics` whose OWN membership is `self.control_node_ids`' CURRENT
    ///    value (the live control-bearing prefix, `self` NOT included) — a
    ///    lone standalone core exactly like `join_control_nonvoter`'s own
    ///    real `bind_control`/`start_control_with` core: its driver
    ///    (`drive`/`reconcile_loop`/`detect_loop`) is spawned onto `env` by
    ///    `start_with_metrics` itself, already listening on the shared
    ///    `SimEnv` network the instant this call returns, so the raw Raft
    ///    plane itself needs no further route-table work. Pushed onto
    ///    `self.controls` and registered into [`SimCluster::
    ///    control_index_of`]'s own id/index map (ADR 0061 rung N, C-14
    ///    PR 1) immediately — before self-registration/admission, mirroring
    ///    where every other node's own bookkeeping push happens in
    ///    [`SimCluster::grow`]/`finish_join`.
    /// 3. Self-register over the relayed `ProposeSchema`/`RegisterNode`
    ///    path ([`register_node_over_wire_via_relay`], the identical
    ///    primitive [`SimCluster::join_via_seed_concurrently`]'s own dial
    ///    uses) — confirms the id is genuinely claimed, on the CURRENT
    ///    leader's own committed `Metadata`, BEFORE step 4 ever tries to
    ///    admit it, mirroring `join_control_nonvoter`'s "confirm it's up
    ///    first" ordering.
    /// 4. Admit via the REAL admin path: `SimCluster::admin(leader, "POST",
    ///    "/admin/control/member/add", ..)` — `ClientCtx::
    ///    admin_add_control_member`, the exact route/method `sim_cluster_
    ///    control_membership_admin.rs`'s own `add_control_member` helper
    ///    drives. `leader` is resolved via [`SimCluster::control_node_id`]
    ///    off [`SimCluster::control_leader_index`]'s own vec-index return —
    ///    **never** the bare `as u64` cast every pre-existing caller in
    ///    this file uses, which is only sound when every control-bearing
    ///    node's id already equals its `self.controls`-vec index (true for
    ///    every construction-time node, no longer guaranteed the moment
    ///    THIS method has grown one — see [`SimCluster::control_node_id`]'s
    ///    own doc).
    /// 5. Converged-or-timeout poll until EVERY control-bearing node's own
    ///    [`SimCluster::control_voters`] includes the new id — never a
    ///    fixed-deadline one-shot assert (root `CLAUDE.md`'s Testing rule).
    ///
    /// Returns the new node's own `u64` index. [`SimCluster::restart`]/
    /// [`SimCluster::crash`] are usable on it immediately — `restart`
    /// already dispatches on [`SimCluster::control_index_of`] (ADR 0061
    /// rung N, C-14 PR 1) and rebuilds a restarted control-bearing node's
    /// own membership from `self.control_node_ids`' then-CURRENT value,
    /// which by construction already includes every node this method has
    /// ever grown.
    pub(crate) fn grow_control(&mut self) -> u64 {
        let new_n = self.nodes as u64;
        let id = nid(new_n);
        let addr = animus_node::sim_addr(&id);

        // The CURRENT live control-bearing voter set — `self` is NOT in it
        // yet. This is both the fresh `RaftNode`'s own starting membership
        // (a lone non-voter, mirroring `join_control_nonvoter`) and the
        // seed list the self-register step below dials.
        let control_ids: Vec<NodeId> = self.control_node_ids.iter().copied().map(nid).collect();
        let seeds: Vec<String> = control_ids.iter().map(NodeId::to_string).collect();

        // Patch every EXISTING node's own route tables with the new node's
        // entry, then read back the union as the new node's own initial
        // route tables — [`SimCluster::grow`]'s own shortcut (a one-shot
        // patch, not a sync loop; see that method's own doc).
        for n in 0..self.nodes as u64 {
            let existing = self.shared.ctx(n);
            existing
                .client_route
                .lock()
                .expect("client route poisoned")
                .insert(id.clone(), addr.clone());
            existing
                .intra_route
                .lock()
                .expect("intra route poisoned")
                .insert(id.clone(), addr.clone());
        }
        let route: BTreeMap<NodeId, String> = self
            .shared
            .ctx(0)
            .client_route
            .lock()
            .expect("client route poisoned")
            .clone();

        let env = self.sim.env(id.clone());
        let relay: SimRelayClient<SimEnv> = SimRelayClient::new(env.clone());

        // The fresh, lone standalone control-plane core — its own
        // membership excludes itself, exactly like `join_control_nonvoter`'s
        // real `bind_control`/`start_control_with` core.
        let fresh_syskv = MemoryEngine::new();
        let fresh_control: RaftNode<SimEnv> = start_control(
            self.backend,
            env.clone(),
            control_ids.clone(),
            Some(MetricsHandle::recording()),
            fresh_syskv.clone(),
        );
        let control = GenericControlHandle::Local(fresh_control.clone());
        let edge = ClusterEdgeState::<SimEnv>::new();
        // ADR 0061 rung D3 PR 2a's own convention — every control-bearing
        // node registers its OWN control handle onto its OWN edge, so
        // `ClientCtx::propose_schema`'s local fast path (and any later
        // scenario proposing schema through this node once it's a real
        // voter) works exactly like every other control-bearing node's own.
        edge.register_control(fresh_control.clone());

        let admin = Arc::new(AdminInfo {
            auto_split_ops_rate_threshold: None,
            throttle_read_units: None,
            throttle_write_units: None,
            pitr_retention: crate::pitr_janitor::DEFAULT_PITR_RETENTION,
            node_id: Some(id.clone()),
            internal_addr: Some(placeholder_addr()),
            client_addr: placeholder_addr(),
            dynamo_addr: None,
            admin_addr: placeholder_addr(),
            role: "control",
            control_ids: control_ids.clone(),
            peers: BTreeMap::new(),
            admin_addrs: vec![placeholder_addr()],
            auto_split_bytes_threshold: None,
            backup_store: None,
            segment_store: None,
            quiesce_after_ms: None,
            auth_enabled: None,
            auth_access_key_ids: None,
            otlp_endpoint: None,
        });

        let ctx: SimNodeCtx = ClientCtx {
            control,
            edge: edge.clone(),
            env: env.clone(),
            // `NodeRole::Control` — mirrors `new_with_roles`'s own
            // identical `data: None` for a control-only node (no CP-data
            // tablet to host, no engine to scan).
            data: None,
            segment_store: SegmentStoreHandle::S3(Arc::new(self.segment_store.clone())),
            backup_store: BackupStoreHandle::S3(Arc::new(self.backup_store.clone())),
            export_store_factory: Arc::new(Mutex::new(default_export_store_factory(
                None,
                env.clone(),
            ))),
            backup_janitor_progress: Arc::new(Mutex::new(
                animus_node::backup_janitor::JanitorProgress::default(),
            )),
            mrec: Arc::new(crate::mrec_peer::MrecConfig::default()),
            ttl_reaper_progress: Arc::new(Mutex::new(
                animus_node::ttl_reaper::TtlReaperProgress::default(),
            )),
            segment_janitor_progress: Arc::new(Mutex::new(
                segment_janitor::SegmentJanitorProgress::default(),
            )),
            client_route: Arc::new(Mutex::new(route.clone())),
            intra_route: Arc::new(Mutex::new(route)),
            admin,
            metrics_history: Arc::new(Mutex::new(VecDeque::new())),
            remote_metadata: Arc::new(Mutex::new(None)),
            control_storage: None,
            dynamo_auth: None,
            tls: None,
            relay: relay.clone(),
            throttle: ThrottleTracker::new(),
            throttle_defaults: Arc::new(ThrottleDefaults::default()),
            any_table_throughput: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            overload: SimOverload::state(),
        };

        let ctx_for_server = ctx.clone();
        relay.serve(move |req| {
            let ctx = ctx_for_server.clone();
            async move { forwarding::handle_relayed_request(&ctx, req).await }
        });

        self.shared.push_ctx(ctx.clone());
        spawn_version_loop(&ctx);
        self.engines.push(MemoryTabletEngines::new());
        self.roles.push(NodeRole::Control);
        self.nodes += 1;

        // Register the fresh core into this fixture's own id/index map and
        // `self.controls` vec — `new_index` is simply the next position
        // pushed (ADR 0061 rung N, C-14 PR 1's own `control_index`/
        // `control_node_ids` doc).
        let new_index = self.controls.len();
        self.control_index.insert(new_n, new_index);
        self.control_node_ids.push(new_n);
        self.controls.push(fresh_control);
        self.control_syskv.push(fresh_syskv);

        // Control-plane-leader-only janitors — mirrors `new_with_roles`'s
        // own `has_control()` gate for every OTHER control-bearing node
        // (this node genuinely can become control-plane leader the moment
        // it's a real voter, so it needs the full leader-gated set).
        let janitor_env = env.clone();
        janitor_env.spawn_task(backup_janitor::backup_janitor_loop(
            ctx.clone(),
            SIM_FALLBACK_TICK,
        ));
        let segment_janitor_env = env.clone();
        segment_janitor_env.spawn_task(segment_janitor::segment_janitor_loop(
            ctx.clone(),
            self.segment_janitor_retention,
            SIM_FALLBACK_TICK,
        ));
        let index_backfill_env = env.clone();
        index_backfill_env.spawn_task(index_backfill::index_backfill_loop(
            ctx.clone(),
            SIM_FALLBACK_TICK,
        ));

        // Step 3: self-register over the relayed ProposeSchema/RegisterNode
        // path — the SAME primitive `join_via_seed_concurrently`'s own dial
        // uses, dialing the CURRENT control voters (never a bypass
        // propose). Confirms the leader's own committed `Metadata` shows
        // this id BEFORE step 4 ever tries to admit it.
        let addrs = NodeAddrs {
            internal: addr.clone(),
            client: addr.clone(),
            intra: addr.clone(),
            admin: addr.clone(),
            role: "control".to_owned(),
        };
        let register_outcome: Arc<Mutex<Option<Result<RegisterOutcome, String>>>> =
            Arc::new(Mutex::new(None));
        {
            let env2 = env.clone();
            let relay2 = relay.clone();
            let seeds2 = seeds.clone();
            let id2 = id.clone();
            let addrs2 = addrs.clone();
            let out = register_outcome.clone();
            env.spawn_task(async move {
                let r = register_node_over_wire_via_relay(
                    &env2,
                    &relay2,
                    &seeds2,
                    &id2,
                    &addrs2,
                    &BTreeMap::new(),
                )
                .await;
                *out.lock().expect("grow_control register slot poisoned") = Some(r);
            });
        }
        self.sim.run_for(JOIN_DIAL_DRIVE_BUDGET);
        let outcome = register_outcome
            .lock()
            .expect("grow_control register slot poisoned")
            .take()
            .unwrap_or_else(|| {
                panic!(
                    "grow_control(id={id}): self-registration did not complete within \
                     {JOIN_DIAL_DRIVE_BUDGET:?} (seed={})",
                    self.sim.seed()
                )
            });
        assert_eq!(
            outcome,
            Ok(RegisterOutcome::Registered),
            "grow_control(id={id}): self-registration failed (seed={})",
            self.sim.seed()
        );

        // Step 4: admit via the REAL admin path — `ClientCtx::
        // admin_add_control_member`, `POST /admin/control/member/add`,
        // exactly as `sim_cluster_control_membership_admin.rs`'s own
        // `add_control_member` helper drives it. `addr` is a placeholder —
        // never dialed (`Env::merge_peer` is a `SimEnv` no-op, and every
        // node's route table is already patched above). `leader` is a real
        // node id, translated from the vec-index `control_leader_index`
        // returns — see this method's own doc, step 4, for why the bare
        // `as u64` cast every other caller in this file uses is NOT safe
        // here.
        let leader_idx = self.control_leader_index();
        let leader = self.control_node_id(leader_idx);
        let body =
            serde_json::json!({"node": id.to_string(), "addr": placeholder_addr().to_string()})
                .to_string();
        let (status, resp) = self.admin(
            leader,
            "POST",
            "/admin/control/member/add",
            "",
            body.as_bytes(),
        );
        assert_eq!(
            status,
            200,
            "grow_control(id={id}): control/member/add failed: {resp} (seed={})",
            self.sim.seed()
        );

        // Step 5: converge on EVERY control-bearing node's own live voter
        // belief actually including the new id — never a fixed-deadline
        // one-shot assert.
        let target = id;
        self.poll_until(Duration::from_secs(20), move |c| {
            c.control_node_ids
                .iter()
                .all(|&n| c.control_voters(n).is_some_and(|v| v.contains(&target)))
        });

        new_n
    }

    /// **ADR 0061 rung N, C-14 PR 4: combined (`NodeRole::Both`) control-
    /// plane voter growth** — a straightforward composition of
    /// [`SimCluster::grow`]'s own data-role assembly (full `ClientCtx`/
    /// `DataRole`/reconciler/heartbeat/TTL-reaper/auto-split, the fixture's
    /// own `RegisterNode`+`UpsertMember{Active}` control-plane-bypass
    /// self-registration) with [`SimCluster::grow_control`]'s own real
    /// control-voter admission (a fresh, lone standalone `RaftNode<SimEnv>`,
    /// the real `POST /admin/control/member/add` route, converged-or-
    /// timeout on `control_voters`). **This needed no new design** — the
    /// two are structurally INDEPENDENT axes in this fixture exactly as they
    /// are in production (ADR 0061's "Rung N (post-C-13)" PR 1 opener §1:
    /// `Metadata::members`/`node_addrs` registration and a node's own local
    /// `RaftCore` becoming a live control-plane VOTER are two unrelated
    /// mechanisms — a data-only node is a registered, `Active` member that
    /// is NEVER a control voter; `grow_control`'s own control-only node is
    /// a real voter that NEVER claims a `members` row), so composing them
    /// is exactly this method's own body, nothing more.
    ///
    /// **Registration reuses [`SimCluster::grow`]'s own bypass verbatim**
    /// (propose `RegisterNode{role: "combined"}` + `UpsertMember{Active}`
    /// directly on the current control leader's own in-process handle)
    /// rather than [`SimCluster::grow_control`]'s real relayed dial — a
    /// combined node needs a `members` row (unlike a control-only one,
    /// which deliberately never claims one), and the fixture already has a
    /// working, tested mechanism for exactly that registration shape.
    /// **Admission reuses `grow_control`'s real admin path verbatim** — a
    /// fresh `RaftNode<SimEnv>` (this node's own live control core,
    /// `ControlHandle::Local`, its own `self.controls`/`control_index`/
    /// `control_node_ids` bookkeeping and its own three control-plane-
    /// leader-gated janitors), then `POST /admin/control/member/add` and a
    /// poll on `control_voters`.
    ///
    /// **Ordering mirrors production's own real sequence** (ADR 0061's PR 1
    /// opener §1: a combined node self-registers at boot; an operator's own
    /// `control-add` admits it as a voter, strictly later, as a separate
    /// action) — registration (and the data-role/reconciler/heartbeat/
    /// TTL-reaper/auto-split assembly that goes with it) happens first,
    /// admission second. Neither ordering choice was actually load-bearing
    /// (the two axes never interact — admission does not require the node
    /// to already host anything, and hosting does not require the node to
    /// already be a voter, since `ControlHandle::Local` on a non-voter core
    /// still answers reads correctly via `effective_metadata()`), but this
    /// order is the one a real deployment would follow.
    ///
    /// `self.roles.push(NodeRole::Both)` — [`SimCluster::restart`] already
    /// handles a control-bearing `NodeRole::Both` node correctly (its
    /// `role.has_data()`/`role.has_control()` gates, unchanged by this PR)
    /// since ADR 0061 rung L, C-12 PR 2/3 built that dispatch generically,
    /// never assuming every control-bearing node is control-only — this
    /// method is the first caller to actually exercise the `Both` half of
    /// that pre-existing support, and it needed no `restart`/`crash` change
    /// at all. Returns the new node's own `u64` index.
    pub(crate) fn grow_combined(&mut self) -> u64 {
        let new_n = self.nodes as u64;
        let id = nid(new_n);
        let addr = animus_node::sim_addr(&id);

        // The CURRENT live control-bearing voter set — `self` is NOT in it
        // yet. Both the fresh `RaftNode`'s own starting membership (a lone
        // non-voter, mirroring `grow_control`) and the heartbeat loop's own
        // target list (mirroring `grow`'s "heartbeat the pre-growth voter
        // set" reasoning below).
        let control_ids: Vec<NodeId> = self.control_node_ids.iter().copied().map(nid).collect();

        // Patch every EXISTING node's own route tables with the new node's
        // entry — `grow`/`grow_control`'s own shared one-shot patch (see
        // either method's own doc for why this suffices here).
        for n in 0..self.nodes as u64 {
            let existing = self.shared.ctx(n);
            existing
                .client_route
                .lock()
                .expect("client route poisoned")
                .insert(id.clone(), addr.clone());
            existing
                .intra_route
                .lock()
                .expect("intra route poisoned")
                .insert(id.clone(), addr.clone());
        }
        let route: BTreeMap<NodeId, String> = self
            .shared
            .ctx(0)
            .client_route
            .lock()
            .expect("client route poisoned")
            .clone();

        let env = self.sim.env(id.clone());
        let relay: SimRelayClient<SimEnv> = SimRelayClient::new(env.clone());

        // The fresh, lone standalone control-plane core — identical
        // construction to `grow_control`'s own.
        let fresh_syskv = MemoryEngine::new();
        let fresh_control: RaftNode<SimEnv> = start_control(
            self.backend,
            env.clone(),
            control_ids.clone(),
            Some(MetricsHandle::recording()),
            fresh_syskv.clone(),
        );
        let control = GenericControlHandle::Local(fresh_control.clone());
        let edge = ClusterEdgeState::<SimEnv>::new();
        // `grow_control`'s own convention — every control-bearing node
        // registers its OWN control handle onto its OWN edge, so
        // `ClientCtx::propose_schema`'s local fast path works.
        edge.register_control(fresh_control.clone());

        let admin = Arc::new(AdminInfo {
            auto_split_ops_rate_threshold: None,
            throttle_read_units: None,
            throttle_write_units: None,
            pitr_retention: crate::pitr_janitor::DEFAULT_PITR_RETENTION,
            node_id: Some(id.clone()),
            internal_addr: Some(placeholder_addr()),
            client_addr: placeholder_addr(),
            dynamo_addr: None,
            admin_addr: placeholder_addr(),
            role: "combined",
            control_ids: control_ids.clone(),
            peers: BTreeMap::new(),
            admin_addrs: vec![placeholder_addr()],
            auto_split_bytes_threshold: None,
            backup_store: None,
            segment_store: None,
            quiesce_after_ms: None,
            auth_enabled: None,
            auth_access_key_ids: None,
            otlp_endpoint: None,
        });

        let ctx: SimNodeCtx = ClientCtx {
            control,
            edge: edge.clone(),
            env: env.clone(),
            // `NodeRole::Both` — the full data role `grow`'s own assembly
            // builds, unlike `grow_control`'s deliberate `data: None`.
            data: Some(DataRole {
                raftkv_metrics: MetricsHandle::recording(),
                base_id: id.clone(),
                stream_seal_knobs: StreamSealKnobs::default(),
                change_rates: ChangeRateTracker::default(),
                request_rates: RequestRateTracker::default(),
                bg: sim_split_permits(&env),
            }),
            segment_store: SegmentStoreHandle::S3(Arc::new(self.segment_store.clone())),
            backup_store: BackupStoreHandle::S3(Arc::new(self.backup_store.clone())),
            export_store_factory: Arc::new(Mutex::new(default_export_store_factory(
                None,
                env.clone(),
            ))),
            backup_janitor_progress: Arc::new(Mutex::new(
                animus_node::backup_janitor::JanitorProgress::default(),
            )),
            mrec: Arc::new(crate::mrec_peer::MrecConfig::default()),
            ttl_reaper_progress: Arc::new(Mutex::new(
                animus_node::ttl_reaper::TtlReaperProgress::default(),
            )),
            segment_janitor_progress: Arc::new(Mutex::new(
                segment_janitor::SegmentJanitorProgress::default(),
            )),
            client_route: Arc::new(Mutex::new(route.clone())),
            intra_route: Arc::new(Mutex::new(route)),
            admin,
            metrics_history: Arc::new(Mutex::new(VecDeque::new())),
            remote_metadata: Arc::new(Mutex::new(None)),
            control_storage: None,
            dynamo_auth: None,
            tls: None,
            relay: relay.clone(),
            throttle: ThrottleTracker::new(),
            throttle_defaults: Arc::new(ThrottleDefaults::default()),
            any_table_throughput: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            overload: SimOverload::state(),
        };

        let ctx_for_server = ctx.clone();
        relay.serve(move |req| {
            let ctx = ctx_for_server.clone();
            async move { forwarding::handle_relayed_request(&ctx, req).await }
        });

        self.shared.push_ctx(ctx.clone());
        spawn_version_loop(&ctx);
        self.engines.push(MemoryTabletEngines::new());
        self.roles.push(NodeRole::Both);
        self.nodes += 1;

        // Register the fresh core into this fixture's own id/index map and
        // `self.controls` vec — `grow_control`'s own step 2, unchanged.
        let new_index = self.controls.len();
        self.control_index.insert(new_n, new_index);
        self.control_node_ids.push(new_n);
        self.controls.push(fresh_control);
        self.control_syskv.push(fresh_syskv);

        // Self-registration: the SAME control-plane bypass `SimCluster::
        // grow`/`seed_members` use — `RegisterNode{role: "combined"}` +
        // `UpsertMember{Active}`, proposed directly on the CURRENT control
        // leader (a vec index; the fresh core pushed above cannot possibly
        // be leader yet — it isn't even a voter — so this scan is safe
        // regardless of push order).
        let leader = self.control_leader_index();
        let addrs = NodeAddrs {
            internal: addr.clone(),
            client: addr.clone(),
            intra: addr.clone(),
            admin: addr,
            role: "combined".to_owned(),
        };
        assert!(
            matches!(
                self.controls[leader].propose(MetaCommand::RegisterNode {
                    node: id.clone(),
                    addrs,
                    labels: BTreeMap::new(),
                    capacity: None,
                }),
                ProposeResult::Accepted { .. }
            ),
            "RegisterNode must be accepted by the current control leader (grow_combined node={new_n})"
        );
        assert!(
            matches!(
                self.controls[leader].propose(MetaCommand::UpsertMember {
                    node: id.clone(),
                    labels: BTreeMap::new(),
                    status: NodeStatus::Active,
                }),
                ProposeResult::Accepted { .. }
            ),
            "UpsertMember must be accepted by the current control leader (grow_combined node={new_n})"
        );

        // Advance virtual time before the admission call below reads back
        // `Metadata` (the propose-then-observe lesson, `docs/engineering-
        // lessons.md` — mirrors `sim_cluster_backup_janitor.rs`'s own
        // propose-then-crash finding and `sim_cluster_growth.rs`'s own
        // scenario (d)): `propose()` above only appends to the leader's own
        // local LOG — it commits (majority replication) and applies (ADR
        // 0038's async apply task) only once the Raft driver actually runs,
        // which needs real virtual time to happen. `admin_add_control_
        // member`'s own read-your-writes barrier bound-waits on `engine_
        // applied_index() >= commit_index()` captured at ITS OWN call
        // start — with zero time advanced between the proposes above and
        // that call, `commit_index()` can be read before these two entries
        // have even committed, so the barrier catches up to a commit index
        // that doesn't yet include them, the node reads as "genuinely
        // unclaimed," and the admission call's own retry-on-collision loop
        // (`MAX_CLAIM_REFRESH_ATTEMPTS`) races this registration to a
        // permanent, wrong "already claimed by a different registration"
        // refusal (found live authoring this method's own test, not by
        // inspection). A short, generous margin — comfortably past one
        // heartbeat/commit round trip — gives both proposes a real chance
        // to reach the surviving majority and apply before anything reads
        // `Metadata` again.
        self.sim.run_for(Duration::from_millis(300));

        // Heartbeat the pre-growth control voter set — load-bearing, the
        // identical `grow`/`grow_control` reasoning: a member with no
        // heartbeat loop running flips back to `Down` within
        // `DETECT_TIMEOUT` of the control group's own failure detector.
        let hb_env = env.clone();
        hb_env.spawn_task(animus_control::node::heartbeat_loop(
            hb_env.clone(),
            control_ids,
        ));

        // The real per-node tablet-host reconciler — `grow`'s own data-role
        // assembly, unchanged.
        let mut reconciler = build_reconciler(
            env.clone(),
            self.engines[new_n as usize].clone(),
            self.backend,
            id.clone(),
            edge,
        );
        if let Some(after) = self.cp_quiesce_after {
            reconciler.enable_quiescence(after);
        }
        spawn_reconciler_loop(ctx.clone(), reconciler);

        // Control-plane-leader-only janitors — `grow_control`'s own gate:
        // this node genuinely can become control-plane leader the moment
        // it's a real voter.
        let janitor_env = env.clone();
        janitor_env.spawn_task(backup_janitor::backup_janitor_loop(
            ctx.clone(),
            SIM_FALLBACK_TICK,
        ));
        let segment_janitor_env = env.clone();
        segment_janitor_env.spawn_task(segment_janitor::segment_janitor_loop(
            ctx.clone(),
            self.segment_janitor_retention,
            SIM_FALLBACK_TICK,
        ));
        let index_backfill_env = env.clone();
        index_backfill_env.spawn_task(index_backfill::index_backfill_loop(
            ctx.clone(),
            SIM_FALLBACK_TICK,
        ));

        // The TTL reaper — `grow`'s own data-role assembly, unchanged.
        let ttl_reaper_env = env.clone();
        ttl_reaper_env.spawn_task(ttl_reaper::ttl_reaper_loop(
            ctx.clone(),
            SIM_TTL_SWEEP_INTERVAL,
        ));

        // Auto-split, if this cluster opted in — identical to `grow`'s own
        // respawn.
        if let Some(thresholds) = self.auto_split {
            self.spawn_auto_split(new_n, thresholds);
        }

        // Admission: the REAL admin path — `grow_control`'s own steps 4-5,
        // unchanged. `leader` is translated to a real node id (never the
        // bare vec index `SimCluster::admin` cannot use directly) since a
        // control-bearing node's id no longer necessarily equals its
        // `self.controls`-vec index the instant a voter has been grown.
        let leader_idx = self.control_leader_index();
        let leader = self.control_node_id(leader_idx);
        let body =
            serde_json::json!({"node": id.to_string(), "addr": placeholder_addr().to_string()})
                .to_string();
        let (status, resp) = self.admin(
            leader,
            "POST",
            "/admin/control/member/add",
            "",
            body.as_bytes(),
        );
        assert_eq!(
            status,
            200,
            "grow_combined(id={id}): control/member/add failed: {resp} (seed={})",
            self.sim.seed()
        );

        // Converge on BOTH axes: every node's own view of `Metadata::
        // members` shows the new node `Active` (`grow`'s own convergence
        // check) AND every control-bearing node's own live voter belief —
        // this node's own included — actually includes it (`grow_control`'s
        // own convergence check).
        let target = id;
        let total = self.nodes as u64;
        self.poll_until(Duration::from_secs(20), move |c| {
            let members_active = (0..total).all(|n| {
                c.metadata(n)
                    .members
                    .get(&target)
                    .is_some_and(|m| m.status == NodeStatus::Active)
            });
            let voters_converged = c
                .control_node_ids
                .iter()
                .all(|&n| c.control_voters(n).is_some_and(|v| v.contains(&target)));
            members_active && voters_converged
        });

        new_n
    }

    /// ADR 0073 Phase 2 (P2-D): one join dial played by a binary of `joiner`'s
    /// range (`None` = a Phase 1 binary: empty handshake `ext`, no range
    /// check), **returning** the outcome instead of panicking, so a refusal can
    /// be asserted. The dial's `ext` is installed on its throwaway pre-bind
    /// identity (what the seed's handshake sees), the joiner applies the
    /// production `check_join_range` at discovery, and on success the claimed
    /// node is given the same `ext` and version profile before `finish_join`
    /// (its heartbeats must pass an era-on cluster's handshake).
    pub(crate) fn try_join_via_seed_as(
        &mut self,
        seed_node: usize,
        role: NodeRole,
        joiner: Option<animus_control::version::VersionRange>,
    ) -> Result<u64, String> {
        let wire_role = match role {
            NodeRole::Both => "combined",
            NodeRole::Data => "data",
            NodeRole::Control => panic!("try_join_via_seed_as: NodeRole::Control is not joinable"),
        };
        let build = version_wiring::BUILD.to_string();
        let mint_id = nid(self.nodes as u64);
        self.sim
            .set_network_ext_for(mint_id.clone(), version_wiring::ext_for(joiner, &build));
        let mint_env = self.sim.env(mint_id);
        let mint_relay: SimRelayClient<SimEnv> = SimRelayClient::new(mint_env.clone());
        let outcome: Arc<Mutex<Option<JoinDialOutcome>>> = Arc::new(Mutex::new(None));
        spawn_self_mint_dial(
            &[nid(seed_node as u64).to_string()],
            wire_role,
            mint_env,
            mint_relay,
            None,
            outcome.clone(),
            joiner,
        );
        self.sim.run_for(JOIN_DIAL_DRIVE_BUDGET);
        let (id, _addrs, discovered) = outcome
            .lock()
            .expect("join dial result slot poisoned")
            .take()
            .ok_or_else(|| {
                format!("the dial did not resolve within {JOIN_DIAL_DRIVE_BUDGET:?}")
            })??;
        self.sim
            .set_network_ext_for(id.clone(), version_wiring::ext_for(joiner, &build));
        let idx = self.finish_join(
            id,
            wire_role,
            discovered.control_ids,
            discovered.client_route,
            discovered.intra_route,
        );
        self.set_node_version(idx, joiner);
        Ok(idx)
    }

    /// **C-13 / ADR 0061 rung M PR 2: the real seed/join dial.** Combined-
    /// mode-only entry point, kept unchanged for every existing caller —
    /// delegates to [`join_via_seed_with_role`](Self::join_via_seed_with_role)
    /// with `role = NodeRole::Both`. See that method's own doc for the full
    /// mechanism (this PR's own scope was combined mode only; C-13 PR 3
    /// added the `role` parameter and the data-only arm without changing
    /// this wrapper's behavior one bit).
    pub(crate) fn join_via_seed(&mut self, seed_node: usize) -> u64 {
        self.join_via_seed_with_role(seed_node, NodeRole::Both)
    }

    /// **C-13 / ADR 0061 rung M PR 2 (combined-only) + PR 3 (`role`,
    /// data-only arm) + PR 5 (now a thin `count = 1` wrapper): the real
    /// seed/join dial, single caller.** Delegates to
    /// [`join_via_seed_concurrently`](Self::join_via_seed_concurrently)`(seed_node,
    /// role, 1)`, taking its `[0]` — a pure "split phase 1 into spawn-then-
    /// drive" refactor, byte-identical behavior for every caller that
    /// predates PR 5 (verified: this method's own single-dial shape and its
    /// panic/timeout wording are the only visible difference, and no
    /// scenario asserts on panic text). See that method's own doc for the
    /// full mechanism this single-caller shape shares — what `role` selects,
    /// the two documented forks PR 2 resolved, `ctx.control`'s `Remote`
    /// choice, the fixture-internal `self.roles` tagging, and what this
    /// never proves.
    pub(crate) fn join_via_seed_with_role(&mut self, seed_node: usize, role: NodeRole) -> u64 {
        self.join_via_seed_concurrently(seed_node, role, 1)
            .into_iter()
            .next()
            .expect("join_via_seed_concurrently(count=1) always returns exactly one index")
    }

    /// **C-13 / ADR 0061 rung M PR 5**: [`join_via_seed_with_role`]'s own
    /// concurrent generalization — `count` independent joiners dial the
    /// SAME `seed_node` at once, racing through discovery+self-mint+claim
    /// before this method drives the simulator, rather than one dial fully
    /// resolving before the next one is even spawned. `join_via_seed_with_
    /// role(seed_node, role)` is now exactly `join_via_seed_concurrently
    /// (seed_node, role, 1)` — see that method's own doc for everything this
    /// one inherits unchanged: what `role` selects (`NodeRole::Both`/`Data`,
    /// `NodeRole::Control` unsupported), the discovery→self-mint→relayed-
    /// `RegisterNode`-claim dial itself (unlike [`grow`](Self::grow), which
    /// bypasses discovery/claim and proposes `RegisterNode`+`UpsertMember{
    /// Active}` directly on the leader's own in-process handle), the two
    /// documented route-table/`ctx.control` forks PR 2 resolved, the
    /// fixture-internal `self.roles` tagging, and the permanent gaps
    /// (`Node::bind`, `heartbeat_loop_live`, a fresh-identity restart).
    ///
    /// **Why splitting Phase 1 (spawn) from Phase 2 (drive) is what makes
    /// concurrency possible at all**: the single-dial method this replaces
    /// used to spawn ONE dial task, then immediately `run_for` — so a
    /// second caller's dial could only ever start after the first had
    /// already resolved (or timed out), never racing it. This method
    /// spawns every one of `count` dials FIRST (via [`spawn_self_mint_
    /// dial`], the shared body factored out of that single-dial method),
    /// THEN runs ONE shared [`Simulator::run_for`] — so all `count` retry
    /// loops actually interleave inside the SAME virtual-time window,
    /// genuinely racing through `register_node_over_wire_via_relay`'s CAS
    /// against the SAME control leader, exactly like `count` real,
    /// independent `animusd join` processes dialing the same seed at once.
    /// `JOIN_DIAL_DRIVE_BUDGET` is unchanged — sized for one dial's own
    /// worst case, and virtual time costs nothing extra to size generously,
    /// so `count` dials racing inside it needs no larger budget.
    ///
    /// **Each dial's own throwaway pre-bind identity is at a DISTINCT mint
    /// node id** (`base_n + i` for the `i`-th spawned dial, `base_n =
    /// self.nodes` at call time — never a shared one): this is what gives
    /// each dial a genuinely independent `SimEnv` `Rng` stream to mint from
    /// (`NodeId::mint`'s own seeded draw, per [`claim_join_identity_via_
    /// relay`]'s doc) — the sim-native analogue of `count` real join
    /// processes each drawing from their own independent `PreBindRng`/OS
    /// entropy, never two processes somehow sharing one entropy source. A
    /// `Vec` indexed by spawn order (never a `BTreeMap`/`HashMap` keyed by
    /// dial index) is deliberate: order is the only thing that matters here
    /// (which throwaway mint id belongs to which outcome slot), and a `Vec`
    /// makes that correspondence positional and unambiguous rather than a
    /// lookup.
    ///
    /// **Phase 2 (`finish_join`) still runs strictly SEQUENTIALLY, in the
    /// SAME order the dials were spawned** — once every dial has resolved,
    /// each claimed `(id, DiscoveredJoinInfo)` is fed through the shared
    /// [`finish_join`](Self::finish_join) tail one at a time. This is safe
    /// (never a source of cross-call interference) because `finish_join`
    /// only ever APPENDS to `self.shared`/`self.engines`/`self.roles` and
    /// PATCHES existing nodes' route tables — a later call in the same
    /// batch iterates `0..self.nodes` at ITS OWN call time (already
    /// incremented by every earlier call in this batch), so the second
    /// joiner's route-table patch correctly reaches the first joiner too,
    /// and each joiner's own real-detector-promotion poll
    /// (`finish_join`'s own tail) runs to convergence before the next
    /// joiner's `finish_join` call even starts — there is no reason this
    /// needs to be concurrent too: the RACE this method exists to prove is
    /// the discovery+self-mint+claim dial (`register_node_over_wire_via_
    /// relay`'s CAS actually discriminating under real contention), not the
    /// bookkeeping assembly that follows it.
    ///
    /// Panics (seed-named) if any dial fails or does not resolve within
    /// [`JOIN_DIAL_DRIVE_BUDGET`], or if `count == 0`. Returns each joiner's
    /// own new `u64` index, in the SAME order the dials were spawned (which
    /// is also ascending index order, `base_n..base_n + count`) — never the
    /// claimed `NodeId` itself (recover that, if needed, from the
    /// before/after `Metadata::members` diff, the same `only_new_member`-
    /// shaped idiom every existing `sim_cluster_seed_join.rs` scenario
    /// already uses for the single-dial case).
    pub(crate) fn join_via_seed_concurrently(
        &mut self,
        seed_node: usize,
        role: NodeRole,
        count: usize,
    ) -> Vec<u64> {
        let wire_role = match role {
            NodeRole::Both => "combined",
            NodeRole::Data => "data",
            NodeRole::Control => panic!(
                "join_via_seed_concurrently(seed_node={seed_node}, count={count}): NodeRole::\
                 Control is not supported — deliberately, not merely deferred (ADR 0061 rung N, \
                 C-14 PR 4): production's own seed/join dial (animusd join --seed, \
                 run_node_join_with_settings) hardcodes role=Both/\"combined\" and has no \
                 --role flag at all — a control-only node is only ever built from a STATIC \
                 config file (animusd control --config FILE --node I, Node::bind_control), never \
                 discovered via --seed, and is admitted as a live voter by a wholly separate, \
                 later operator action (admin control-add/control-grow, ClientCtx::\
                 admin_add_control_member) that this fixture's own SimCluster::grow_control \
                 already covers directly. Implementing this arm would test a path that does not \
                 exist in production; a control-only node here is built at construction time via \
                 SimCluster::new_with_roles, or grown as a live voter via SimCluster::\
                 grow_control (seed={})",
                self.sim.seed()
            ),
        };
        assert!(
            count >= 1,
            "join_via_seed_concurrently(seed_node={seed_node}): count must be at least 1 \
             (seed={})",
            self.sim.seed()
        );

        let base_n = self.nodes as u64;
        let discovery_seeds: Vec<String> = vec![nid(seed_node as u64).to_string()];

        // Phase 1: spawn every dial FIRST — each its own throwaway pre-bind
        // identity/env/relay at a DISTINCT mint node id (see this method's
        // own doc on why `base_n + i`, never a shared one). NONE of these
        // are ever registered as a real node — mirrors the single-dial
        // method's own "never addressed again" note.
        let outcomes: Vec<Arc<Mutex<Option<JoinDialOutcome>>>> =
            (0..count).map(|_| Arc::new(Mutex::new(None))).collect();
        for (i, outcome) in outcomes.iter().enumerate() {
            let mint_id = nid(base_n + i as u64);
            let mint_env = self.sim.env(mint_id);
            let mint_relay: SimRelayClient<SimEnv> = SimRelayClient::new(mint_env.clone());
            spawn_self_mint_dial(
                &discovery_seeds,
                wire_role,
                mint_env,
                mint_relay,
                None,
                outcome.clone(),
                None,
            );
        }

        // ONE shared drive for every spawned dial — see this method's own
        // doc on why this is what makes the dials genuinely race rather
        // than run one after another.
        self.sim.run_for(JOIN_DIAL_DRIVE_BUDGET);

        let claims: Vec<(NodeId, DiscoveredJoinInfo)> = outcomes
            .into_iter()
            .enumerate()
            .map(|(i, outcome)| {
                outcome
                    .lock()
                    .expect("join dial result slot poisoned")
                    .take()
                    .unwrap_or_else(|| {
                        panic!(
                            "join_via_seed_concurrently(seed_node={seed_node}, count={count}): \
                             dial {i} did not complete within {JOIN_DIAL_DRIVE_BUDGET:?} \
                             (seed={})",
                            self.sim.seed()
                        )
                    })
                    .unwrap_or_else(|e| {
                        panic!(
                            "join_via_seed_concurrently(seed_node={seed_node}, count={count}): \
                             dial {i} failed: {e} (seed={})",
                            self.sim.seed()
                        )
                    })
            })
            .map(|(id, _addrs, discovered)| (id, discovered))
            .collect();

        // Phase 2, strictly sequential, in spawn order — see this method's
        // own doc on why that is safe and sufficient.
        claims
            .into_iter()
            .map(|(id, discovered)| {
                self.finish_join(
                    id,
                    wire_role,
                    discovered.control_ids,
                    discovered.client_route,
                    discovered.intra_route,
                )
            })
            .collect()
    }

    /// **C-13 / ADR 0061 rung M PR 5**: the deterministic mint-collision
    /// proof — identical to [`join_via_seed_with_role`] (one dial, `count =
    /// 1`) except this dial's own claim phase FORCES attempt 0 of the
    /// self-mint retry loop to collide with `colliding_with`, an id the
    /// caller already knows is claimed by a DIFFERENT registration.
    /// Reaches [`claim_join_identity_via_relay`]'s own `forced_first_
    /// candidate` knob with `Some(colliding_with)` (via [`spawn_self_mint_
    /// dial`]'s own parameter of the same name) instead of the plain `None`
    /// every other join method passes — proving `MAX_JOIN_MINT_ATTEMPTS`'
    /// retry-on-collision loop actually retries and succeeds, on a genuine
    /// collision this rung can name in advance rather than hoping a real
    /// mint draw happens to land on one (astronomically unlikely, per
    /// `claim_join_identity_via_relay`'s own doc) — the gap the real-socket
    /// `two_concurrent_allocated_joins_get_distinct_ids` could only ever
    /// close by luck, never by construction.
    ///
    /// **Choose `role` so the forced candidate's addrs genuinely DIFFER
    /// from `colliding_with`'s own already-registered addrs** — every
    /// self-mint claim's `NodeAddrs` is `{internal, client, intra, admin} =
    /// candidate.to_string()`, `role = wire_role`, so forcing the candidate
    /// to equal an id already registered under the SAME wire role would
    /// build byte-identical addrs, which `register_node_over_wire_via_
    /// relay`'s CAS accepts as an idempotent no-op re-registration
    /// (`RegisterOutcome::Registered`, ADR 0032) — not the genuine
    /// collision this method exists to force. Every scenario calling this
    /// picks `colliding_with` and `role` to differ in wire-visible role
    /// (e.g. an existing `"combined"` member, joined with `NodeRole::Data`)
    /// specifically to guarantee a real `RegisterOutcome::Collision` on
    /// attempt 0.
    pub(crate) fn join_via_seed_forcing_mint_collision(
        &mut self,
        seed_node: usize,
        role: NodeRole,
        colliding_with: NodeId,
    ) -> u64 {
        let wire_role = match role {
            NodeRole::Both => "combined",
            NodeRole::Data => "data",
            NodeRole::Control => panic!(
                "join_via_seed_forcing_mint_collision(seed_node={seed_node}): NodeRole::Control \
                 is not supported — deliberately, not merely deferred (ADR 0061 rung N, C-14 \
                 PR 4) — see join_via_seed_concurrently's own identical panic message for the \
                 full reasoning: production's own seed/join dial never produces a control voter \
                 at all (seed={})",
                self.sim.seed()
            ),
        };
        let new_n = self.nodes as u64;
        let mint_id = nid(new_n);
        let mint_env = self.sim.env(mint_id);
        let mint_relay: SimRelayClient<SimEnv> = SimRelayClient::new(mint_env.clone());
        let discovery_seeds: Vec<String> = vec![nid(seed_node as u64).to_string()];

        let outcome: Arc<Mutex<Option<JoinDialOutcome>>> = Arc::new(Mutex::new(None));
        spawn_self_mint_dial(
            &discovery_seeds,
            wire_role,
            mint_env,
            mint_relay,
            Some(colliding_with.clone()),
            outcome.clone(),
            None,
        );
        self.sim.run_for(JOIN_DIAL_DRIVE_BUDGET);
        let (id, _addrs, discovered) = outcome
            .lock()
            .expect("join dial result slot poisoned")
            .take()
            .unwrap_or_else(|| {
                panic!(
                    "join_via_seed_forcing_mint_collision(seed_node={seed_node}, \
                     colliding_with={colliding_with}): dial task did not complete within \
                     {JOIN_DIAL_DRIVE_BUDGET:?} (seed={})",
                    self.sim.seed()
                )
            })
            .unwrap_or_else(|e| {
                panic!(
                    "join_via_seed_forcing_mint_collision(seed_node={seed_node}, \
                     colliding_with={colliding_with}): dial failed: {e} (seed={})",
                    self.sim.seed()
                )
            });
        self.finish_join(
            id,
            wire_role,
            discovered.control_ids,
            discovered.client_route,
            discovered.intra_route,
        )
    }

    /// **C-13 / ADR 0061 rung M PR 4: the explicit-`--id` claim branch** —
    /// production's OTHER `claim_join_identity` branch
    /// ([`join_via_seed_with_role`](Self::join_via_seed_with_role) above
    /// builds only the self-mint half, PR 2's own documented scope). Runs
    /// the identical discovery phase, then claims via a SINGLE
    /// [`register_node_over_wire_via_relay`] call for the CALLER-SUPPLIED
    /// `id` (addresses always `id.to_string()`, the same fixed convention
    /// [`claim_join_identity_via_relay`] uses) — no retry-on-collision loop,
    /// mirroring `claim_join_identity`'s own explicit branch exactly
    /// (ground-truth §1a step 2: "An explicit `--id` calls
    /// `register_node_over_wire` once and fails loudly (`AlreadyExists`) on
    /// a genuine collision"). A genuine collision returns `Err` immediately
    /// — no ctx pushed, no background loop spawned, `self.nodes` unchanged,
    /// the cluster left completely unharmed, exactly like a real rejected
    /// `run_node_join` call. On success, finishes identically to
    /// [`join_via_seed_with_role`](Self::join_via_seed_with_role)'s own
    /// phase 2 via the shared [`finish_join`](Self::finish_join) tail (real
    /// detector-driven promotion, discovery-derived route tables for the
    /// new node, `grow`'s own direct-patch shape for every existing node).
    ///
    /// **Choose `id` deliberately** — unlike a self-minted id,
    /// [`SimCluster::restart`]/[`crash`](Self::crash) remain usable on the
    /// returned node's index ONLY if `id == nid(seed_node_returned_index)`
    /// (i.e. the caller passes `animus_env::nid(self.node_count() as u64)`
    /// as `id`, the same index the join is about to occupy) — `restart`'s
    /// own `id = nid(node)` derivation
    /// ([`join_via_seed_concurrently`](Self::join_via_seed_concurrently)'s
    /// own doc) only matches reality when `id`
    /// itself is index-derived; any OTHER explicit `id` (a real operator
    /// picking their own free-form string) hits the identical structural
    /// mismatch the self-mint arm already documents. This mirrors
    /// `tests/seed_join.rs`'s own real-socket scenario, whose explicit
    /// `--id` is always `animusd::config::node_id(join_index)` — the
    /// production analogue of `nid(index)` — for exactly this reason: a
    /// same-directory rejoin after a restart needs the SAME id every time,
    /// which an index-derived scheme gives for free.
    pub(crate) fn join_via_seed_with_explicit_id(
        &mut self,
        seed_node: usize,
        role: NodeRole,
        id: NodeId,
    ) -> Result<u64, String> {
        let wire_role = match role {
            NodeRole::Both => "combined",
            NodeRole::Data => "data",
            NodeRole::Control => panic!(
                "join_via_seed_with_explicit_id(seed_node={seed_node}, id={id}): NodeRole::\
                 Control is not supported — deliberately, not merely deferred (ADR 0061 rung N, \
                 C-14 PR 4) — see join_via_seed_concurrently's own identical panic message for \
                 the full reasoning: production's own seed/join dial never produces a control \
                 voter at all (seed={})",
                self.sim.seed()
            ),
        };
        let addr = animus_node::sim_addr(&id);
        let claim_addrs = NodeAddrs {
            internal: addr.clone(),
            client: addr.clone(),
            intra: addr.clone(),
            admin: addr,
            role: wire_role.to_owned(),
        };

        // A throwaway pre-bind identity/env/relay, exactly like
        // `join_via_seed_with_role`'s own Phase 1 — see that method's own
        // doc for why this is never registered as a real node.
        let mint_id = nid(self.nodes as u64);
        let mint_env = self.sim.env(mint_id);
        let mint_relay: SimRelayClient<SimEnv> = SimRelayClient::new(mint_env.clone());
        let discovery_seeds: Vec<String> = vec![nid(seed_node as u64).to_string()];

        let outcome: Arc<Mutex<Option<ExplicitJoinDialOutcome>>> = Arc::new(Mutex::new(None));
        let out = outcome.clone();
        let dial_env = mint_env.clone();
        let dial_relay = mint_relay.clone();
        let dial_seeds = discovery_seeds.clone();
        let claim_id = id.clone();
        mint_env.spawn_task(async move {
            let result = async {
                let (control_ids, _peers, client_route, intra_route, _admin_addrs) =
                    discover_join_info_via_relay(&dial_env, &dial_relay, &dial_seeds, None).await?;
                let register_outcome = register_node_over_wire_via_relay(
                    &dial_env,
                    &dial_relay,
                    &dial_seeds,
                    &claim_id,
                    &claim_addrs,
                    &BTreeMap::new(),
                )
                .await?;
                Ok((
                    register_outcome,
                    DiscoveredJoinInfo {
                        control_ids,
                        client_route,
                        intra_route,
                    },
                ))
            }
            .await;
            *out.lock()
                .expect("explicit-id join dial result slot poisoned") = Some(result);
        });
        self.sim.run_for(JOIN_DIAL_DRIVE_BUDGET);
        let (register_outcome, discovered) = outcome
            .lock()
            .expect("explicit-id join dial result slot poisoned")
            .take()
            .unwrap_or_else(|| {
                panic!(
                    "join_via_seed_with_explicit_id(seed_node={seed_node}, id={id}): dial task \
                     did not complete within {JOIN_DIAL_DRIVE_BUDGET:?} (seed={})",
                    self.sim.seed()
                )
            })
            .unwrap_or_else(|e| {
                panic!(
                    "join_via_seed_with_explicit_id(seed_node={seed_node}, id={id}): dial \
                     failed: {e} (seed={})",
                    self.sim.seed()
                )
            });
        match register_outcome {
            RegisterOutcome::Collision => {
                return Err(format!(
                    "join_via_seed_with_explicit_id(seed_node={seed_node}, id={id}): explicit \
                     id already claimed by a different registration — a genuine collision, \
                     mirroring claim_join_identity's own loud AlreadyExists failure (no retry, \
                     seed={})",
                    self.sim.seed()
                ));
            }
            RegisterOutcome::Registered => {}
        }

        Ok(self.finish_join(
            id,
            wire_role,
            discovered.control_ids,
            discovered.client_route,
            discovered.intra_route,
        ))
    }

    /// **C-13 / ADR 0061 rung M PR 4**: the shared phase-2 assembly tail
    /// both [`join_via_seed_with_role`](Self::join_via_seed_with_role) (the
    /// self-mint arm) and
    /// [`join_via_seed_with_explicit_id`](Self::join_via_seed_with_explicit_id)
    /// (the explicit-`--id` arm) call once their own claim phase has
    /// resolved an already-registered `(id, control_ids, client_route,
    /// intra_route)` — extracted verbatim from PR 2/3's own single-arm
    /// method (a pure move, no behavior change for any existing caller):
    /// patches every EXISTING node's route tables directly (`grow`'s own
    /// shortcut), builds the new node's OWN route tables from the discovery
    /// reply, assembles its real `ClientCtx`/background loops (`Remote`
    /// control handle, reconciler, heartbeat, TTL reaper, mirror-sync —
    /// see `join_via_seed_with_role`'s own doc for the full "why `Remote`,
    /// not `Local`" reasoning), and converges on the REAL detector's own
    /// promotion — never a bypass propose of any kind.
    fn finish_join(
        &mut self,
        id: NodeId,
        wire_role: &'static str,
        control_ids: Vec<NodeId>,
        discovered_client_route: BTreeMap<NodeId, String>,
        discovered_intra_route: BTreeMap<NodeId, String>,
    ) -> u64 {
        let new_n = self.nodes as u64;
        let addr = animus_node::sim_addr(&id);
        let control_seed_addrs: Vec<String> = control_ids.iter().map(NodeId::to_string).collect();

        // Patch every EXISTING node's own route tables with the new node's
        // entry — `grow`'s own shortcut, unchanged (see
        // `join_via_seed_with_role`'s own doc on the route-table fork).
        for n in 0..self.nodes as u64 {
            let existing = self.shared.ctx(n);
            existing
                .client_route
                .lock()
                .expect("client route poisoned")
                .insert(id.clone(), addr.clone());
            existing
                .intra_route
                .lock()
                .expect("intra route poisoned")
                .insert(id.clone(), addr.clone());
        }
        // The NEW node's own route tables: derived from the discovery
        // reply, merged with its own entry — the real ADR 0032 discovery
        // contract (see `join_via_seed_with_role`'s own doc on the
        // route-table fork).
        let mut client_route = discovered_client_route;
        let mut intra_route = discovered_intra_route;
        client_route.insert(id.clone(), addr.clone());
        intra_route.insert(id.clone(), addr.clone());

        // Phase 2 (sync): build this node's real env/relay/ClientCtx under
        // its own claimed identity and wire up the same background loops
        // `grow` already builds for a `Remote`-controlled node — see
        // `join_via_seed_with_role`'s own doc for why `Remote`, not
        // production's `Local`.
        let env = self.sim.env(id.clone());
        let relay: SimRelayClient<SimEnv> = SimRelayClient::new(env.clone());
        let remote = GenericRemoteControlClient::new(
            control_seed_addrs.clone(),
            relay.clone(),
            CLIENT_TIMEOUT,
        );
        let control = GenericControlHandle::Remote(remote.clone());
        let edge = ClusterEdgeState::<SimEnv>::new();

        let admin = Arc::new(AdminInfo {
            auto_split_ops_rate_threshold: None,
            throttle_read_units: None,
            throttle_write_units: None,
            pitr_retention: crate::pitr_janitor::DEFAULT_PITR_RETENTION,
            node_id: Some(id.clone()),
            internal_addr: Some(placeholder_addr()),
            client_addr: placeholder_addr(),
            dynamo_addr: None,
            admin_addr: placeholder_addr(),
            role: wire_role,
            control_ids: control_ids.clone(),
            peers: BTreeMap::new(),
            admin_addrs: vec![placeholder_addr()],
            auto_split_bytes_threshold: None,
            backup_store: None,
            segment_store: None,
            quiesce_after_ms: None,
            auth_enabled: None,
            auth_access_key_ids: None,
            otlp_endpoint: None,
        });

        let ctx: SimNodeCtx = ClientCtx {
            control,
            edge: edge.clone(),
            env: env.clone(),
            data: Some(DataRole {
                raftkv_metrics: MetricsHandle::recording(),
                base_id: id.clone(),
                stream_seal_knobs: StreamSealKnobs::default(),
                change_rates: ChangeRateTracker::default(),
                request_rates: RequestRateTracker::default(),
                bg: sim_split_permits(&env),
            }),
            segment_store: SegmentStoreHandle::S3(Arc::new(self.segment_store.clone())),
            backup_store: BackupStoreHandle::S3(Arc::new(self.backup_store.clone())),
            export_store_factory: Arc::new(Mutex::new(default_export_store_factory(
                None,
                env.clone(),
            ))),
            backup_janitor_progress: Arc::new(Mutex::new(
                animus_node::backup_janitor::JanitorProgress::default(),
            )),
            mrec: Arc::new(crate::mrec_peer::MrecConfig::default()),
            ttl_reaper_progress: Arc::new(Mutex::new(
                animus_node::ttl_reaper::TtlReaperProgress::default(),
            )),
            segment_janitor_progress: Arc::new(Mutex::new(
                segment_janitor::SegmentJanitorProgress::default(),
            )),
            client_route: Arc::new(Mutex::new(client_route)),
            intra_route: Arc::new(Mutex::new(intra_route)),
            admin,
            metrics_history: Arc::new(Mutex::new(VecDeque::new())),
            remote_metadata: Arc::new(Mutex::new(None)),
            control_storage: None,
            dynamo_auth: None,
            tls: None,
            relay: relay.clone(),
            throttle: ThrottleTracker::new(),
            throttle_defaults: Arc::new(ThrottleDefaults::default()),
            any_table_throughput: Arc::new(std::sync::atomic::AtomicBool::new(false)),
            overload: SimOverload::state(),
        };

        let ctx_for_server = ctx.clone();
        relay.serve(move |req| {
            let ctx = ctx_for_server.clone();
            async move { forwarding::handle_relayed_request(&ctx, req).await }
        });

        self.shared.push_ctx(ctx.clone());
        spawn_version_loop(&ctx);
        self.engines.push(MemoryTabletEngines::new());
        // See this method's own doc on why `NodeRole::Data`, not `Both`.
        self.roles.push(NodeRole::Data);
        self.nodes += 1;

        // NO `RegisterNode`/`UpsertMember` bypass here — `id` is already
        // registered for real (Phase 1's own `claim_join_identity_via_
        // relay`); promotion to `Active` is left entirely to the real
        // control leader's own `detect_loop`, driven by the heartbeat loop
        // spawned below.
        let hb_env = env.clone();
        hb_env.spawn_task(animus_control::node::heartbeat_loop(
            hb_env.clone(),
            control_ids.clone(),
        ));

        let mut reconciler = build_reconciler(
            env.clone(),
            self.engines[new_n as usize].clone(),
            self.backend,
            id.clone(),
            edge,
        );
        if let Some(after) = self.cp_quiesce_after {
            reconciler.enable_quiescence(after);
        }
        spawn_reconciler_loop(ctx.clone(), reconciler);

        let ttl_reaper_env = env.clone();
        ttl_reaper_env.spawn_task(ttl_reaper::ttl_reaper_loop(
            ctx.clone(),
            SIM_TTL_SWEEP_INTERVAL,
        ));

        if let Some(thresholds) = self.auto_split {
            self.spawn_auto_split(new_n, thresholds);
        }

        spawn_remote_mirror_sync_loop(ctx, remote, control_seed_addrs);

        // Converge on the REAL detector's own promotion — never asserted
        // via a bypass propose.
        let target = id;
        let total = self.nodes as u64;
        self.poll_until(Duration::from_secs(20), move |c| {
            (0..total).all(|n| {
                c.metadata(n)
                    .members
                    .get(&target)
                    .is_some_and(|m| m.status == NodeStatus::Active)
            })
        });

        new_n
    }

    /// This cluster's own current virtual time (`Simulator::now`) — a thin
    /// accessor for a sibling `#[cfg(test)] mod` that wants to measure how
    /// much virtual time an operation actually took (e.g. proving
    /// [`join_via_seed`](Self::join_via_seed)'s own promotion wait is
    /// driven by real heartbeat/detector activity, not an instantaneous
    /// bypass — ADR 0061 rung M, C-13 PR 2).
    pub(crate) fn sim_now(&self) -> animus_env::Nanos {
        self.sim.now()
    }

    /// **C-13 / ADR 0061 rung M PR 2**: re-run the relayed `RegisterNode`
    /// CAS for an ALREADY-claimed `(id, addrs)` pair, over a fresh
    /// throwaway bootstrap env/relay exactly like
    /// [`join_via_seed`](Self::join_via_seed)'s own Phase 1 — proving
    /// [`register_node_over_wire_via_relay`]'s own idempotent-on-
    /// identical-re-registration contract (mirroring production's
    /// `register_node_over_wire`, ADR 0032's documented CAS semantics)
    /// over the relay path specifically, the same wire round trip a real
    /// same-identity rejoin drives. Returns `true` for an identical
    /// re-registration (`RegisterOutcome::Registered`, a CAS no-op),
    /// `false` for a genuine collision (a *different* `addrs` already
    /// claiming `id`) — panics on a transport/timeout failure, since a
    /// reachable seed is this method's own precondition.
    pub(crate) fn rejoin_same_identity(
        &mut self,
        seed_node: usize,
        id: NodeId,
        addrs: NodeAddrs,
    ) -> bool {
        let probe_id = nid(self.nodes as u64);
        let probe_env = self.sim.env(probe_id);
        let probe_relay: SimRelayClient<SimEnv> = SimRelayClient::new(probe_env.clone());
        let seeds: Vec<String> = vec![nid(seed_node as u64).to_string()];

        let outcome: Arc<Mutex<Option<Result<RegisterOutcome, String>>>> =
            Arc::new(Mutex::new(None));
        let out = outcome.clone();
        let task_env = probe_env.clone();
        let task_relay = probe_relay.clone();
        let task_seeds = seeds.clone();
        probe_env.spawn_task(async move {
            let result = register_node_over_wire_via_relay(
                &task_env,
                &task_relay,
                &task_seeds,
                &id,
                &addrs,
                &BTreeMap::new(),
            )
            .await;
            *out.lock().expect("rejoin result slot poisoned") = Some(result);
        });
        self.sim.run_for(JOIN_DIAL_DRIVE_BUDGET);
        let result = outcome
            .lock()
            .expect("rejoin result slot poisoned")
            .take()
            .unwrap_or_else(|| {
                panic!(
                    "rejoin_same_identity: dial task did not complete within \
                     {JOIN_DIAL_DRIVE_BUDGET:?} (seed={})",
                    self.sim.seed()
                )
            });
        match result {
            Ok(RegisterOutcome::Registered) => true,
            Ok(RegisterOutcome::Collision) => false,
            Err(e) => panic!(
                "rejoin_same_identity: dial failed: {e} (seed={})",
                self.sim.seed()
            ),
        }
    }

    /// **ADR 0061 rung D4 PR 4: drive the ADR 0032 decommission sequence's
    /// drain half** on `node` — `ClientCtx::admin_drain`, proposed on the
    /// CURRENT control leader's own ctx (mirroring production's own
    /// local-leader-only, not-relayed discipline for this admin action; see
    /// that method's own doc). Marks `node` `Leaving` so the control-plane
    /// leader's own `reconcile_loop` (spawned unconditionally by
    /// `RaftNode::start`, already running on every control voter this
    /// fixture builds — no extra driving needed) excludes it from
    /// `active_candidates` and repairs every tablet policy that named it,
    /// same real production mechanism, not a stand-in.
    ///
    /// Converged-or-timeout polled on [`SimCluster::hosted_tablets`]`(node)`
    /// going empty — the real per-node reconciler's own teardown, not a
    /// bookkeeping flip. A node hosting nothing to begin with converges
    /// immediately (this is a valid, if less interesting, call).
    pub(crate) fn drain(&mut self, node: u64) {
        let leader = self.control_leader_index();
        let ctx = self.shared.ctx(leader as u64);
        ctx.admin_drain(nid(node), false).unwrap_or_else(|e| {
            panic!("admin_drain(node={node}) must be accepted by the control leader: {e}")
        });
        self.poll_until(Duration::from_secs(20), |c| {
            c.shared.hosted_tablets(node).is_empty()
        });
    }

    /// **ADR 0061 rung D4 PR 4: drive the ADR 0032 decommission sequence's
    /// finishing half** on `node` — `ClientCtx::admin_remove_member`,
    /// proposed on the current control leader's own ctx (same not-relayed
    /// discipline as [`SimCluster::drain`]). Panics if the control leader
    /// rejects it — the common cause is calling this before [`SimCluster::
    /// drain`] has converged (the member is still `Active`/`Joining`, or
    /// still referenced by a tablet); the panic message says so.
    ///
    /// Converged-or-timeout polled on every node's own view of
    /// `Metadata::members` no longer naming `node` at all. **`node`'s own
    /// index is never reused by a later [`SimCluster::grow`]** — this
    /// fixture only ever appends (`grow`'s own `new_n = self.node_count()`),
    /// so a removed node's id simply becomes permanently inert bookkeeping,
    /// mirroring production's own "ids are never reused" tablet/node
    /// convention (root `CLAUDE.md`).
    pub(crate) fn remove(&mut self, node: u64) {
        let leader = self.control_leader_index();
        let ctx = self.shared.ctx(leader as u64);
        ctx.admin_remove_member(nid(node)).unwrap_or_else(|e| {
            panic!(
                "admin_remove_member(node={node}) must be accepted by the control \
                 leader — did SimCluster::drain(node) converge first? ({e})"
            )
        });
        let target = nid(node);
        let total = self.nodes as u64;
        self.poll_until(Duration::from_secs(10), move |c| {
            (0..total).all(|n| !c.metadata(n).members.contains_key(&target))
        });
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// Scenario 1: 3 nodes, RF 3. A write through the leader is readable,
    /// eventually, from every node — **including a real linearizable
    /// (`ConsistentRead: true`-equivalent) read from a non-leader**, which
    /// must forward to the actual leader over the real `SimRelayClient`
    /// wire and observe the write.
    /// Issue #1305: `SimCluster::put` used to burn the whole `OP_BUDGET`
    /// (12s of virtual time) per call, retaining ~5 MB of `Simulator` trace
    /// per put at 6 nodes. A successful put must now return as soon as it
    /// resolves: the retained trace and the virtual time both stay a small
    /// per-put constant (deterministic counts, not RSS).
    #[test]
    fn put_retains_bounded_trace_per_call() {
        const PUTS: usize = 40;
        let mut cluster = SimCluster::new(0x1305_0001, 3, 3);
        cluster.create_table("t");
        let tablet = cluster.tablet_of("t").expect("just created");
        let leader = cluster.leader_index_of(tablet).expect("leader elected");
        let sim = cluster.simulator();
        // Warm one put so the first-write route setup is not counted.
        cluster
            .put(leader, "t", "pk", "warm", b"v")
            .expect("warm put");
        let (trace0, t0) = (sim.trace().len(), cluster.sim_now().0);
        for i in 0..PUTS {
            cluster
                .put(leader, "t", "pk", &format!("sk{i}"), b"value")
                .unwrap_or_else(|e| panic!("put {i}: {e}"));
        }
        let (events, virt) = (sim.trace().len() - trace0, cluster.sim_now().0 - t0);
        // Pre-fix each put advanced OP_BUDGET (12s) of virtual time.
        let budget_ns = OP_BUDGET.as_nanos() as u64;
        assert!(
            virt < PUTS as u64 * budget_ns / 10,
            "{PUTS} puts advanced {virt}ns of virtual time; a put must not burn OP_BUDGET"
        );
        let per_put = events / PUTS;
        eprintln!("put trace events per put: {per_put}");
        assert!(per_put < 2_000, "{per_put} retained trace events per put");
    }

    #[test]
    fn write_on_leader_reads_back_consistent_from_every_node() {
        run_write_on_leader_reads_back_consistent_from_every_node(0x51C1_0001);
    }

    #[test]
    fn write_on_leader_reads_back_consistent_from_every_node_seed2() {
        run_write_on_leader_reads_back_consistent_from_every_node(0x51C1_0002);
    }

    #[test]
    fn write_on_leader_reads_back_consistent_from_every_node_seed3() {
        run_write_on_leader_reads_back_consistent_from_every_node(0x51C1_0003);
    }

    /// Replay proof (repo convention): `ANIMUS_SEED=<seed> cargo test -p
    /// animusd --lib replays_scenario_1_from_an_explicit_env_seed`.
    #[test]
    fn replays_scenario_1_from_an_explicit_env_seed() {
        let seed = std::env::var("ANIMUS_SEED")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0x51C1_0004);
        run_write_on_leader_reads_back_consistent_from_every_node(seed);
    }

    fn run_write_on_leader_reads_back_consistent_from_every_node(seed: u64) {
        let mut cluster = SimCluster::new(seed, 3, 3);
        cluster.create_table("orders");
        let tablet = cluster.tablet_of("orders").expect("just created");
        let leader = cluster
            .leader_index_of(tablet)
            .expect("the fresh group elected a leader");

        cluster
            .put(leader, "orders", "cust-1", "order-1", b"first order")
            .unwrap_or_else(|e| panic!("write on the leader must succeed (seed={seed}): {e}"));

        for node in 0..cluster.node_count() as u64 {
            cluster.poll_until_get_eq(
                node,
                "orders",
                "cust-1",
                "order-1",
                true,
                Some(b"first order".to_vec()),
                Duration::from_secs(5),
            );
        }

        // `scan` (the cheap extra read shape beyond point `get`) sees the
        // same write, from the leader itself.
        let scanned = cluster
            .scan(leader, "orders", true)
            .unwrap_or_else(|e| panic!("scan on the leader must succeed (seed={seed}): {e}"));
        assert!(
            scanned.iter().any(|(_, v)| v == b"first order"),
            "a whole-table scan must see the write it just made (seed={seed}): {scanned:?}"
        );

        // `delete` removes it — proven by a subsequent consistent `get`
        // observing a clean absent, never an error (mirroring `cp_get`'s
        // own "unprovisioned/emptied table reads as absent" contract).
        cluster
            .delete(leader, "orders", "cust-1", "order-1")
            .unwrap_or_else(|e| panic!("delete on the leader must succeed (seed={seed}): {e}"));
        cluster.poll_until_get_eq(
            leader,
            "orders",
            "cust-1",
            "order-1",
            true,
            None,
            Duration::from_secs(5),
        );
    }

    /// Scenario 2: RF 2 of 3 nodes. A write issued from the non-hosting
    /// third node succeeds through the relay (a genuine "no local
    /// replica at all" forward, not merely "hosts a non-leader replica")
    /// and is readable everywhere, including that same non-hosting node.
    #[test]
    fn write_from_a_non_hosting_node_forwards_and_is_readable_everywhere() {
        run_write_from_a_non_hosting_node(0x51C2_0001);
    }

    #[test]
    fn write_from_a_non_hosting_node_forwards_and_is_readable_everywhere_seed2() {
        run_write_from_a_non_hosting_node(0x51C2_0002);
    }

    fn run_write_from_a_non_hosting_node(seed: u64) {
        let mut cluster = SimCluster::new(seed, 3, 2);
        cluster.create_table("orders");
        let tablet = cluster.tablet_of("orders").expect("just created");
        assert!(
            cluster.leader_of(tablet).is_some(),
            "the RF-2 group must have elected a leader (seed={seed})"
        );
        // Node 2 hosts no replica at all (replication == 2 hosts nodes 0,1).
        let non_hosting = 2u64;

        cluster
            .put(
                non_hosting,
                "orders",
                "cust-2",
                "order-1",
                b"from the non-hosting node",
            )
            .unwrap_or_else(|e| {
                panic!("write from a non-hosting node must forward and succeed (seed={seed}): {e}")
            });

        for node in 0..cluster.node_count() as u64 {
            cluster.poll_until_get_eq(
                node,
                "orders",
                "cust-2",
                "order-1",
                true,
                Some(b"from the non-hosting node".to_vec()),
                Duration::from_secs(5),
            );
        }
    }

    /// Scenario 3: crash the tablet leader, wait out an election window,
    /// write through a surviving node, restart the crashed node, and
    /// confirm the whole group converges on the write — a
    /// converged-or-timeout poll throughout, never a one-shot assert.
    #[test]
    fn crash_leader_write_through_survivor_then_restart_converges() {
        run_crash_leader_write_through_survivor_then_restart(0x51C3_0001);
    }

    #[test]
    fn crash_leader_write_through_survivor_then_restart_converges_seed2() {
        run_crash_leader_write_through_survivor_then_restart(0x51C3_0002);
    }

    fn run_crash_leader_write_through_survivor_then_restart(seed: u64) {
        let mut cluster = SimCluster::new(seed, 3, 3);
        cluster.create_table("orders");
        let tablet = cluster.tablet_of("orders").expect("just created");
        let leader = cluster.leader_index_of(tablet).expect("elected");

        cluster.crash(leader);
        cluster.run_for(Duration::from_millis(1500)); // election window

        let survivor = (0..cluster.node_count() as u64)
            .find(|&n| n != leader)
            .expect("a 3-node cluster has a survivor");
        cluster
            .put(survivor, "orders", "cust-3", "order-1", b"through a survivor")
            .unwrap_or_else(|e| {
                panic!("a write through a surviving node must succeed after the leader crashes (seed={seed}): {e}")
            });

        cluster.restart(leader);
        cluster.run_for(Duration::from_secs(2));

        for node in 0..cluster.node_count() as u64 {
            cluster.poll_until_get_eq(
                node,
                "orders",
                "cust-3",
                "order-1",
                true,
                Some(b"through a survivor".to_vec()),
                Duration::from_secs(8),
            );
        }
    }

    /// Scenario 4: a partitioned minority node cannot ack a write (its
    /// own attempt must fail — it cannot reach the majority side at
    /// all), the write succeeds when issued on the majority side, and
    /// the minority node catches up once healed.
    #[test]
    fn partitioned_minority_cannot_ack_majority_succeeds_and_heals() {
        run_partitioned_minority(0x51C4_0001);
    }

    #[test]
    fn partitioned_minority_cannot_ack_majority_succeeds_and_heals_seed2() {
        run_partitioned_minority(0x51C4_0002);
    }

    fn run_partitioned_minority(seed: u64) {
        let mut cluster = SimCluster::new(seed, 3, 3);
        cluster.create_table("orders");
        let tablet = cluster.tablet_of("orders").expect("just created");
        let leader = cluster.leader_index_of(tablet).expect("elected");
        // Isolate a non-leader replica as a 1-node minority — the leader
        // and the remaining replica still form a majority of 3.
        let minority = (0..cluster.node_count() as u64)
            .find(|&n| n != leader)
            .expect("a 3-node cluster has a non-leader replica");

        for n in 0..cluster.node_count() as u64 {
            if n != minority {
                cluster.partition(minority, n);
            }
        }
        cluster.run_for(Duration::from_millis(500));

        let minority_result = cluster.put(
            minority,
            "orders",
            "cust-4",
            "order-1",
            b"attempted from the minority",
        );
        assert!(
            minority_result.is_err(),
            "an isolated minority node must not be able to ack a write (seed={seed}): {minority_result:?}"
        );

        cluster
            .put(
                leader,
                "orders",
                "cust-4",
                "order-1",
                b"from the majority side",
            )
            .unwrap_or_else(|e| {
                panic!("a write on the majority side must still succeed (seed={seed}): {e}")
            });

        cluster.heal_all();
        cluster.run_for(Duration::from_secs(1));

        for node in 0..cluster.node_count() as u64 {
            cluster.poll_until_get_eq(
                node,
                "orders",
                "cust-4",
                "order-1",
                true,
                Some(b"from the majority side".to_vec()),
                Duration::from_secs(8),
            );
        }
    }

    /// Scenario 5: a second `create_table` works after the first — DDL
    /// proposed twice against the same live control quorum, with both
    /// tables' schema/tablet visible on every node.
    #[test]
    fn a_second_create_table_works_after_the_first() {
        let seed = 0x51C5_0001;
        let mut cluster = SimCluster::new(seed, 3, 3);
        cluster.create_table("orders");
        cluster.create_table("customers");

        for node in 0..cluster.node_count() as u64 {
            let meta = cluster.metadata(node);
            assert!(
                meta.has_table_tablet("orders"),
                "node {node} must see the first table (seed={seed})"
            );
            assert!(
                meta.has_table_tablet("customers"),
                "node {node} must see the second table (seed={seed})"
            );
        }

        // Both tables are independently writable/readable — proof the two
        // tablets' distinct `stream = tablet.0` Raft addressing (ADR 0026
        // Stage B) never cross-talks, the exact hazard
        // `animus-test/CLAUDE.md`'s stream-corpus entry documents for
        // `RaftKvNode::start_scoped` (this fixture always uses
        // `start_hosted` with the tablet id as the stream for precisely
        // this reason).
        cluster
            .put(0, "orders", "cust-5", "order-1", b"orders row")
            .expect("orders write succeeds");
        cluster
            .put(0, "customers", "cust-5", "profile", b"customers row")
            .expect("customers write succeeds");
        for node in 0..cluster.node_count() as u64 {
            cluster.poll_until_get_eq(
                node,
                "orders",
                "cust-5",
                "order-1",
                true,
                Some(b"orders row".to_vec()),
                Duration::from_secs(5),
            );
            cluster.poll_until_get_eq(
                node,
                "customers",
                "cust-5",
                "profile",
                true,
                Some(b"customers row".to_vec()),
                Duration::from_secs(5),
            );
        }
    }

    /// Regression for the reference-cycle leak `Drop for SimCluster`/
    /// `SimCluster::restart` exist to break — proved with `Weak` handles,
    /// never RSS (root `CLAUDE.md`'s own rule: an RSS assertion is flaky,
    /// and "memory didn't shrink" doesn't by itself distinguish a true
    /// leak from ordinary allocator retention).
    ///
    /// **The mechanism this catches**: `SimRelayClient::serve`'s installed
    /// handler closure (installed in `SimCluster::new`/`restart`/`grow`)
    /// captures a `ClientCtx` clone that itself holds another clone of the
    /// very `SimRelayClient` it's installed on (`ctx.relay`) — a self-cycle
    /// entirely internal to that one `Arc`-backed handler slot, no help
    /// from the simulator's own task queue needed at all. It is a
    /// *separate* cycle from the `Simulator`/`SimEnv` task-queue one
    /// `animus_sim::Simulator::shutdown` breaks (found and fixed first,
    /// same investigation): fixing only that one left this fixture's
    /// per-test RSS growth completely unchanged, because every node's own
    /// `ClientCtx` — and everything it reaches (`edge`'s `control`/
    /// `raftkv` registries, `backup_store`, …) — stayed reachable through
    /// this second cycle regardless. See `SimRelayClient::shutdown`'s own
    /// doc (`animus-node`) for the full mechanism and `docs/engineering-
    /// lessons.md`'s matching entry for the incident.
    ///
    /// Two things are proved here, not just the final state: (1) a
    /// `restart` breaks the OLD relay generation's cycle immediately, not
    /// only at the cluster's own eventual `Drop` — checked right after
    /// restarting node 0, before the cluster itself ever drops; (2) `Drop
    /// for SimCluster` frees every node's *current* generation — checked
    /// after dropping the whole cluster, for the relay handler slot and
    /// both of `ClusterEdgeState`'s own `Arc`-backed registries.
    #[test]
    fn dropping_the_cluster_frees_every_nodes_relay_and_edge_state() {
        let seed = 0xC1EA_5E17u64;
        let mut cluster = SimCluster::new(seed, 2, 2);
        cluster.create_table("orders");
        let tablet = cluster.tablet_of("orders").expect("just created");
        let leader = cluster
            .leader_index_of(tablet)
            .expect("the fresh group elected a leader");
        cluster
            .put(leader, "orders", "cust-1", "order-1", b"v")
            .expect("write succeeds");

        // (1) A restart's own OLD-generation cycle break, checked
        // immediately — not deferred to the cluster's eventual `Drop`.
        let old_relay_weak = cluster.shared.ctx(0).relay.downgrade_handler();
        assert!(
            old_relay_weak.is_alive(),
            "sanity: node 0's pre-restart relay handler must still be alive"
        );
        cluster.restart(0);
        assert!(
            !old_relay_weak.is_alive(),
            "node 0's PRE-restart relay handler slot is still alive right after \
             `SimCluster::restart` — the old generation's cycle was not broken at \
             restart time (see `SimCluster::restart`'s own `ctx.relay.shutdown()` call)"
        );

        cluster.poll_until_get_eq(
            leader,
            "orders",
            "cust-1",
            "order-1",
            true,
            Some(b"v".to_vec()),
            Duration::from_secs(5),
        );

        // (2) `Drop for SimCluster` frees every node's own CURRENT
        // generation. `Weak` handles taken while the cluster is still
        // fully alive, checked only after it drops.
        let mut relay_weaks = Vec::new();
        let mut control_weaks = Vec::new();
        let mut raftkv_weaks = Vec::new();
        for node in 0..cluster.node_count() as u64 {
            let ctx = cluster.shared.ctx(node);
            assert!(
                ctx.relay.downgrade_handler().is_alive(),
                "sanity: node {node}'s relay handler must still be alive before drop"
            );
            relay_weaks.push(ctx.relay.downgrade_handler());
            control_weaks.push(ctx.edge.downgrade_control());
            raftkv_weaks.push(ctx.edge.downgrade_raftkv());
        }

        drop(cluster);

        for (node, w) in relay_weaks.iter().enumerate() {
            assert!(
                !w.is_alive(),
                "node {node}'s relay handler slot is still alive after the cluster \
                 dropped — the SimRelayClient handler-closure cycle is not fully broken"
            );
        }
        for (node, w) in control_weaks.iter().enumerate() {
            assert!(
                w.strong_count() == 0,
                "node {node}'s edge.control registry is still alive after the cluster \
                 dropped"
            );
        }
        for (node, w) in raftkv_weaks.iter().enumerate() {
            assert!(
                w.strong_count() == 0,
                "node {node}'s edge.raftkv registry is still alive after the cluster \
                 dropped"
            );
        }
    }

    /// ADR 0061 rung H (C-08 PR 2) groundwork smoke: `SimCluster::admin`
    /// actually reaches `animus_node::admin::dispatch` against a real
    /// `SimCluster` node and reports live replicated state — the bigger
    /// admin scenario files (pure observers, mutating actions) are PRs
    /// 5-6's own scope, per this rung's plan; this is only proof the new
    /// primitive itself works end to end.
    #[test]
    fn admin_status_is_reachable_from_sim_cluster() {
        let mut cluster = SimCluster::new(0x4841_0001, 3, 3);
        cluster.create_table("orders");

        let (status, body) = cluster.admin(0, "GET", "/admin/status", "", &[]);
        assert_eq!(status, 200, "body: {body}");
        let value: serde_json::Value =
            serde_json::from_str(&body).unwrap_or_else(|e| panic!("malformed JSON: {e}\n{body}"));
        assert!(
            value["schemas"]["tables"].get("orders").is_some(),
            "/admin/status must report the table this scenario just created: {value}"
        );

        // `/admin/live` is the unconditional-200 liveness probe (issue
        // #710) — a second, even-cheaper reachability proof from a
        // different node.
        let (status, body) = cluster.admin(1, "GET", "/admin/live", "", &[]);
        assert_eq!(status, 200, "body: {body}");

        // `/admin/ready` (issue #1274) is the data-plane readiness probe.
        let (status, body) = cluster.admin(1, "GET", "/admin/ready", "", &[]);
        assert_eq!(status, 200, "body: {body}");
    }

    /// ADR 0061 rung H (C-08 PR 2) groundwork smoke: `SimCluster::console`
    /// actually reaches `animus_node::console::route` against a real
    /// `SimCluster` node and its own `TableSnapshotFn`/`ConsoleBackend`
    /// closures built off live replicated state — the bigger console
    /// scenario file (`sim_cluster_console.rs`) is PR 3's own scope; this
    /// is only proof the new primitive itself works end to end.
    #[test]
    fn console_tables_lists_a_created_table() {
        let mut cluster = SimCluster::new(0x434F_0001, 3, 3);
        cluster.create_table("orders");

        let (status, content_type, body) =
            cluster.console(0, "GET", "/console/api/tables", "", &[]);
        assert_eq!(status, 200, "body: {body}");
        assert_eq!(content_type, "application/json");
        let value: serde_json::Value =
            serde_json::from_str(&body).unwrap_or_else(|e| panic!("malformed JSON: {e}\n{body}"));
        let names: Vec<&str> = value["tables"]
            .as_array()
            .unwrap_or_else(|| panic!("`tables` must be an array: {value}"))
            .iter()
            .filter_map(|t| t["name"].as_str())
            .collect();
        assert!(
            names.contains(&"orders"),
            "the console tables list must include the table this scenario just created: {value}"
        );
    }

    impl SimCluster {
        /// Converged-or-timeout `get` assertion, shared by every scenario
        /// above (root `CLAUDE.md`'s Testing rule: an eventual property
        /// gets a converged-or-timeout poll, never a fixed-deadline
        /// one-shot assert): retries `node`'s own `get(table, pk, sk,
        /// consistent)` — each call already carries its own internal
        /// route/confirm retry budget (`OP_BUDGET`) — up to a small fixed
        /// number of independent attempts, advancing virtual time by
        /// `settle` between them, until it equals `expected` or the
        /// attempts are exhausted. Bounded by attempt count rather than a
        /// wall/virtual-time deadline directly, since each attempt is
        /// already a full fresh `CLIENT_TIMEOUT`-bounded client call, not
        /// a cheap poll — a caller wanting a specific total ceiling can
        /// pass a `settle` sized so `attempts * (settle + CLIENT_TIMEOUT)`
        /// stays inside it.
        #[allow(clippy::too_many_arguments)] // a plain (node, table, pk, sk, consistent, expected, settle) test-helper parameter list — splitting it into a struct would just move the same seven pieces of information one level of indirection away
        fn poll_until_get_eq(
            &mut self,
            node: u64,
            table: &str,
            pk: &str,
            sk: &str,
            consistent: bool,
            expected: Option<Vec<u8>>,
            settle: Duration,
        ) {
            const ATTEMPTS: usize = 3;
            let seed = self.seed();
            let mut last: Result<Option<Vec<u8>>, String> = Err("never attempted".to_owned());
            for _ in 0..ATTEMPTS {
                last = self.get(node, table, pk, sk, consistent);
                if last.as_ref().ok() == Some(&expected) {
                    return;
                }
                self.run_for(settle);
            }
            panic!(
                "node {node}'s own {} read of {table}/{pk}/{sk} never converged to \
                 {expected:?} within {ATTEMPTS} attempts (last={last:?}, seed={seed})",
                if consistent { "consistent" } else { "eventual" }
            );
        }
    }
}
