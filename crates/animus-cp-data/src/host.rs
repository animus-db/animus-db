//! Pure planning half of the per-node **tablet-host reconciler** (ADR 0031).
//!
//! `animusd` currently scatters this node's "which tablets do I host, and what
//! should I do about each one" decision across four independent `ProdEnv` loops
//! (`cp_join_host_loop`/`cp_join_host`, `cp_gc_loop`/`cp_gc_release_phase`,
//! `cp_reconfigure_loop`) — each re-deriving its own slice of the same
//! replicated `Metadata` view and its own per-node bookkeeping (`minted`,
//! `pending_release`). This module unifies the *decision* into one pure,
//! synchronous function, [`plan`], over one metadata snapshot plus a small set
//! of caller-gathered facts — mirroring the sync-core/async-driver split used
//! throughout this crate and the control plane: **the decision is pure and
//! testable here; the timing, locking, and actual I/O stay in `animusd`** (a
//! sibling PR wires this in — see ADR 0031).
//!
//! This module is a straight semantic port of `animusd::topology`'s
//! `plan_join_host`/`tablets_to_reclaim`/`tablets_to_release` plus the
//! additional decisions that used to live only inline in `lib.rs`'s loop
//! bodies (scope narrowing, reconfigure, and the release-GC epoch-stability
//! dampener) — see the root `CLAUDE.md` engineering-practices entries on the
//! release-GC sibling-corruption bug and the stale-scope bug this design
//! exists to make structurally impossible by construction (there is exactly
//! one place, [`plan`], that decides "erase bounded by what range" instead of
//! four independent call sites that can each get it slightly wrong).
//!
//! No `Env`/time/RNG/I-O of any kind — [`plan`] takes an owned snapshot
//! ([`MetadataView`]) and a small bundle of already-gathered facts
//! ([`TabletFacts`]) and returns a plain `Vec<`[`HostAction`]`>` plus the
//! successor [`LocalState`]. `BTreeMap`/`BTreeSet` only (root `CLAUDE.md`'s
//! determinism rule applies to every crate, not just the sim-tested ones, and
//! this module has no excuse either way — it's pure logic).

use std::collections::{BTreeMap, BTreeSet};
use std::sync::{Arc, Mutex};
use std::time::Duration;

#[cfg(test)]
use animus_env::nid;
use animus_env::{Env, Metric, Nanos, NodeId};
use animus_storage::{MemoryEngine, StorageEngine, WriteBatch};
use animus_tablet::{Epoch, KeyRange, SplitChild, Tablet, TabletId};

use animus_control::SharedWal;
use animus_control::timing::{self, DEFAULT_MAX_REGION_RTT, TimingProfile};
use animus_control::version::ClusterFeatures;

use crate::campaign_governor::ElectionBackpressure;
use crate::heartbeat_batch::{DEFAULT_HEARTBEAT_BATCH_INTERVAL, HeartbeatBatcher};
use crate::layout;
use crate::trim_marker::trim_marker_key;
use crate::{
    HostedOptions, KvCommand, KvState, RaftKvNode, SHARED_WAL, StorageScope, WAL, wal_file,
};

/// The per-tablet engine seam (ADR 0050, Train B rung 1): every hosted
/// data-plane tablet gets its **own private `StorageEngine`**, opened by the
/// reconciler when it hosts the tablet and whose files are deleted outright
/// when the tablet is released/reclaimed. The reconciler owns engine
/// *lifecycle*; this trait owns engine *identity* — how a tablet id maps to
/// durable files (`animusd` derives a per-tablet filename prefix on the `Env`
/// `Disk` seam, the same naming-is-identity mechanism `raftkv.wal.<tablet>`
/// already uses; sim/test callers use [`MemoryTabletEngines`]' in-memory
/// registry).
///
/// `open` must be idempotent (re-opening recovers the engine's own durable
/// state); `probe` answers "does durable state for this tablet exist on this
/// node" *without* necessarily opening (the restart-upgrade signal
/// [`TabletFacts::has_data`] starts from); `destroy` deletes the engine's
/// files — the caller guarantees the engine is closed (its group driver
/// stopped) first.
#[async_trait::async_trait]
pub trait EngineFactory<S: StorageEngine>: Send + Sync {
    /// Open (or re-open) `tablet`'s own engine, recovering its durable state.
    async fn open(&self, tablet: TabletId) -> Result<S, String>;
    /// Does durable engine state for `tablet` exist on this node?
    async fn probe(&self, tablet: TabletId) -> bool;
    /// Delete every durable file of `tablet`'s engine. The engine must be
    /// closed. Idempotent — destroying an engine that never existed is a
    /// no-op.
    async fn destroy(&self, tablet: TabletId);

    /// **Isolate what was just written into its own durable table** (ADR
    /// 0073 layer 4). The reconciler calls this right after it writes an
    /// engine-global layout marker (a `RESERVED_NAMESPACE` key, sorting above
    /// every kind scope) into an engine's memtable that kind rows are about
    /// to join — after stamping a fresh empty engine, and after a split
    /// child's trim batch. Left in the memtable, the marker would ride into
    /// the first flushed SSTable, whose `[min_key, max_key]` then spans
    /// every kind scope up to the marker and can never be excluded
    /// whole-file by `clone_to_filtered` from a later split child. A
    /// backend with a memtable flush (`LsmEngine::flush_now`) overrides this
    /// to flush; the default no-op is correct for a backend with no
    /// SSTables ([`MemoryTabletEngines`]). Failure is only ever a missed
    /// optimization (the marker is already durable via the WAL), never a
    /// correctness issue, so the reconciler logs and continues.
    async fn flush_engine(&self, _engine: &S) -> Result<(), String> {
        Ok(())
    }

    /// **In-place split materialization** (ADR 0058 Train 2 rung 3, Stage
    /// 3): clone `source`'s CURRENT durable state into a NEW, independent
    /// engine at `target` — the engine-commit half of the group-mint-at-
    /// apply G4 crash-idempotency contract (see `host.rs`'s
    /// `materialize_split_child`'s own doc for the full sequencing). Backed
    /// by `LsmEngine::clone_to_filtered`/`MemoryEngine::clone_to` (ADR 0058
    /// rung 2, whole-file assignment closed the fork's own rung-2 deferral —
    /// see `LsmEngine::clone_to_filtered`'s own doc): `keep` is `target`'s
    /// own physical keep-set (BASE/LSI/FOOTPRINT scoped to the child's own
    /// range — nothing of CHANGE/CURSOR, which a child is always born
    /// empty of), the same set [`materialize_split_child`] derives once and
    /// passes down. An implementor is free to ignore `keep` and clone the
    /// whole engine (`MemoryTabletEngines` does — there is no per-file dead
    /// space to save for an in-memory engine, and the caller's own
    /// `trim_split_child` still runs immediately after and makes the result
    /// correct either way); `keep` is an optimization hint, never a
    /// correctness requirement of this trait.
    ///
    /// **`source` is the caller's own ALREADY-OPEN handle, never a bare
    /// [`TabletId`] this method re-opens itself** — deliberately: the parent
    /// is a currently-hosted tablet, so the reconciler already holds its one
    /// live `LsmEngine`/`MemoryEngine` instance in
    /// [`Reconciler`](crate::host::Reconciler)'s own engine cache; a second
    /// independent `open()` of the same on-disk prefix would construct a
    /// SECOND, uncoordinated in-process engine over files the first
    /// instance's own WAL/manifest/compaction state is still managing
    /// (`animus-storage`'s single-writer-per-engine assumption) — silent
    /// corruption, not merely wasted work. `target` must NOT already exist
    /// (this method does not itself check `probe(target)` — the caller
    /// consults it first, per the G4 contract, to skip re-cloning after a
    /// crash between the engine commit and the group commit).
    async fn clone_engine(
        &self,
        source: &S,
        target: TabletId,
        keep: &[(Vec<u8>, Option<Vec<u8>>)],
    ) -> Result<S, String>;

    /// **The reconciler's second fact source (issue #722).** Enumerate every
    /// tablet id this node currently has DURABLE, local engine state for —
    /// independent of, and not derived from, replicated `Metadata`.
    ///
    /// `gather_facts`/[`plan`] otherwise derive every fact exclusively from
    /// `MetadataView` plus this reconciler's own in-process [`LocalState`]
    /// (never persisted — see that type's own doc). A node that crashes
    /// while hosting a tablet, then restarts only after that tablet's whole
    /// table has been dropped and the drop has already converged everywhere
    /// else, comes back with a brand-new, EMPTY `LocalState` and a
    /// `Metadata` mirror that, by the time this node's first tick ever
    /// runs, already never names the dropped tablet at all — `gather_facts`
    /// then produces NO fact whatsoever for that tablet id, `plan` never
    /// places it in `next.hosted`, and [`HostAction::Reclaim`] (which only
    /// ever fires for a tablet [`LocalState::hosted`] itself currently
    /// claims) can never target it: the engine — real data, written before
    /// the crash — leaks permanently. This method is what lets the
    /// reconciler notice it at all: [`Reconciler::tick`] calls it exactly
    /// ONCE, on its very first tick after construction (see that method's
    /// own doc for why once is enough), and folds the result into `plan`'s
    /// own decision alongside `MetadataView` — see `plan`'s own doc for the
    /// safety argument that makes reclaiming off this fact source sound.
    ///
    /// Default implementation returns empty — a pure no-op for this fact
    /// source — so a third-party implementor of this trait, newly widened
    /// by this method, still compiles unmodified; only
    /// [`MemoryTabletEngines`] and the production `LsmTabletFactory`
    /// (`animusd`) override it. A transient enumeration failure (e.g. a
    /// real disk `list()` error) is expected to resolve the identical way
    /// [`probe`](Self::probe)/[`destroy`](Self::destroy) already do —
    /// silently as empty/no-op — rather than propagate an error this
    /// trait's other methods have no channel for either.
    async fn local_tablets(&self) -> BTreeSet<TabletId> {
        BTreeSet::new()
    }
}

/// The [`MemoryEngine`] implementation of [`EngineFactory`]: an in-memory
/// registry keyed by tablet id. Production caller: `animusd`'s
/// `StorageBackend::Memory` (ephemeral runs); every sim/reconciler test uses
/// it too. Cloning shares the registry — a test models "a durable engine
/// surviving a process crash" by keeping one clone of this factory alive
/// across the restart (the same modeling `tests/reconciler_corpus.rs` used
/// to do with one shared `MemoryEngine`).
#[derive(Clone, Default)]
pub struct MemoryTabletEngines {
    engines: Arc<Mutex<BTreeMap<u64, MemoryEngine>>>,
}

impl MemoryTabletEngines {
    /// An empty registry.
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Get-or-create `tablet`'s engine — the harness/test accessor for
    /// seeding data before a host and asserting on it after (clones share
    /// state, so this is the same engine the reconciler hosts with).
    #[must_use]
    pub fn engine(&self, tablet: TabletId) -> MemoryEngine {
        self.engines
            .lock()
            .expect("engine registry poisoned")
            .entry(tablet.0)
            .or_default()
            .clone()
    }
}

#[async_trait::async_trait]
impl EngineFactory<MemoryEngine> for MemoryTabletEngines {
    async fn open(&self, tablet: TabletId) -> Result<MemoryEngine, String> {
        Ok(self.engine(tablet))
    }

    async fn probe(&self, tablet: TabletId) -> bool {
        self.engines
            .lock()
            .expect("engine registry poisoned")
            .contains_key(&tablet.0)
    }

    async fn destroy(&self, tablet: TabletId) {
        self.engines
            .lock()
            .expect("engine registry poisoned")
            .remove(&tablet.0);
    }

    async fn clone_engine(
        &self,
        source: &MemoryEngine,
        target: TabletId,
        _keep: &[(Vec<u8>, Option<Vec<u8>>)],
    ) -> Result<MemoryEngine, String> {
        // No per-file dead space to save for an in-memory engine (see the
        // trait's own doc) — `trim_split_child` makes the result correct
        // either way, so this clones the whole thing unconditionally.
        let cloned = source.clone_to();
        self.engines
            .lock()
            .expect("engine registry poisoned")
            .insert(target.0, cloned.clone());
        Ok(cloned)
    }

    async fn local_tablets(&self) -> BTreeSet<TabletId> {
        self.engines
            .lock()
            .expect("engine registry poisoned")
            .keys()
            .map(|&id| TabletId(id))
            .collect()
    }
}

/// How many consecutive [`plan`] calls the release condition (this node
/// dropped from a still-existing tablet's replica set, **and** its own durable
/// Raft config already excludes it — see [`TabletFacts::config_excludes_me`])
/// must hold *at an unchanged tablet epoch* before [`HostAction::Release`] is
/// actually planned (ADR 0029). Mirrors `animusd::RELEASE_CONFIRM_TICKS`
/// exactly (kept in lockstep by hand — this module has no dependency on
/// `animusd` to share the constant the other way). A small dampener so a
/// restarting control replica's replay transients (which pass the tablet map
/// through historical states) can't trigger a spurious release, and a
/// metadata re-add (which bumps the tablet's epoch via the placement CAS)
/// cancels a release part-way confirmed.
pub const RELEASE_CONFIRM_TICKS: u8 = 3;

/// Whether a hosted replica's own Raft state says this node is **out of the
/// group** and its files may be released — the one predicate behind both
/// [`TabletFacts::config_excludes_me`] (the `plan`-time fact) and
/// [`Reconciler`]'s destructive-step recheck immediately before it erases
/// a released tablet's files.
///
/// `true` iff the leader's explicit removal notice arrived
/// (`removed_by_leader`, issue #1061 — cleared by any later config entry that
/// re-adds this node), **or** this node is in neither the group's voter set
/// nor its learner set. A **learner is a member**, not an excluded node:
/// `RaftCore::config()` is voters only, so testing it alone made every
/// mid-catch-up learner (or a node the leader is about to promote) look
/// removed, released it, and erased the very replica the leader was about to
/// promote (the release-vs-promote race; see ADR 0031's amendment).
#[must_use]
pub fn replica_excluded(
    me: &NodeId,
    voters: &BTreeSet<NodeId>,
    learners: &BTreeSet<NodeId>,
    removed_by_leader: bool,
) -> bool {
    removed_by_leader || (!voters.contains(me) && !learners.contains(me))
}

/// A shared, immutable handle on the cluster's tablet map (issue #1190).
///
/// Built from the control plane's published `Arc<Metadata>` with
/// [`TabletMap::from_metadata`], it costs one `Arc` clone however many
/// tablets there are, so a reconciler wake no longer copies the map. It
/// derefs to the `BTreeMap` (deterministic iteration), so readers use it
/// exactly as they used the owned map. Tests build one from a plain map via
/// `From<BTreeMap<..>>`.
#[derive(Debug, Clone, Default)]
pub struct TabletMap(Arc<animus_control::Metadata>);

impl TabletMap {
    /// Share `meta`'s tablet map without copying it.
    #[must_use]
    pub fn from_metadata(meta: Arc<animus_control::Metadata>) -> Self {
        Self(meta)
    }

    /// Whether `self` and `other` share the very same underlying `Metadata`
    /// allocation (no copy happened between them).
    #[must_use]
    pub fn ptr_eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0)
    }
}

impl From<BTreeMap<TabletId, Tablet>> for TabletMap {
    fn from(tablets: BTreeMap<TabletId, Tablet>) -> Self {
        Self(Arc::new(animus_control::Metadata {
            tablets,
            ..animus_control::Metadata::default()
        }))
    }
}

impl std::ops::Deref for TabletMap {
    type Target = BTreeMap<TabletId, Tablet>;
    fn deref(&self) -> &Self::Target {
        &self.0.tablets
    }
}

/// Copy-on-write mutable access (tests and fixtures): clones the shared
/// `Metadata` first if another handle still holds it.
impl std::ops::DerefMut for TabletMap {
    fn deref_mut(&mut self) -> &mut Self::Target {
        &mut Arc::make_mut(&mut self.0).tablets
    }
}

impl FromIterator<(TabletId, Tablet)> for TabletMap {
    fn from_iter<I: IntoIterator<Item = (TabletId, Tablet)>>(iter: I) -> Self {
        iter.into_iter().collect::<BTreeMap<_, _>>().into()
    }
}

impl<'a> IntoIterator for &'a TabletMap {
    type Item = (&'a TabletId, &'a Tablet);
    type IntoIter = std::collections::btree_map::Iter<'a, TabletId, Tablet>;
    fn into_iter(self) -> Self::IntoIter {
        self.0.tablets.iter()
    }
}

impl PartialEq for TabletMap {
    fn eq(&self, other: &Self) -> bool {
        Arc::ptr_eq(&self.0, &other.0) || self.0.tablets == other.0.tablets
    }
}
impl Eq for TabletMap {}

/// A minimal projection of replicated `Metadata` — *not* the whole
/// `animus_control::Metadata` (this crate stays decoupled from the control
/// plane's full state shape; only what a host-reconcile decision needs).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct MetadataView {
    /// Every tablet in the cluster's tablet map, keyed by id.
    pub tablets: TabletMap,
    /// Base node ids the control plane's failure detector currently considers
    /// `Down` — the priority input [`HostAction::Reconfigure`] carries so the
    /// executing `reconfigure_step` can tell a failure repair from a healthy
    /// rebalance move (ADR 0029).
    pub down: BTreeSet<NodeId>,
    /// Member id -> that member's `topology.kubernetes.io/region` label value
    /// (`animus_control::timing::REGION_LABEL`), for the members that carry one
    /// (build with [`animus_control::timing::region_map`]). Drives the per-group
    /// Raft timing profile (ADR 0075 section 3.4): a hosted tablet whose
    /// replicas span more than one distinct region runs the WAN profile.
    /// Empty (the `Default`) means "no region labels anywhere" and every group
    /// keeps the LAN timing — exactly the behaviour before this field existed.
    pub regions: BTreeMap<NodeId, String>,
    /// Tablet -> the leader preference of the global (MRSC) table it belongs
    /// to (ADR 0075 section 3.3), derived by the caller from
    /// `TableSchema.global` x `Tablet.table`. Drives
    /// [`Reconciler`]'s preferred-leader step. Empty (the `Default`) means
    /// "no global table anywhere": the step is a no-op, exactly the behaviour
    /// before this field existed.
    pub preferred_leader: BTreeMap<TabletId, LeaderPreference>,
}

/// Where a global table's tablet leaders should live (ADR 0075 section 3.3,
/// 3.6): the table's preferred-leader Region, plus its witness Region (if
/// any), which must never keep a leader.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct LeaderPreference {
    /// The Region the leader is steered to.
    pub region: String,
    /// The witness Region (a full voter that is never a leader target and
    /// whose leadership is always transferred away), if the table has one.
    pub witness: Option<String>,
}

/// Per-tablet bookkeeping of the preferred-leader step (see
/// [`Reconciler::preferred_leader_step`]).
#[derive(Debug, Clone, Copy, Default)]
struct PreferenceState {
    /// `env.now()` when this node was first seen leading the tablet from a
    /// disallowed Region in an unbroken run of ticks; `None` while the leader
    /// placement is fine (or this node is not the leader).
    violating_since: Option<Nanos>,
    /// `env.now()` of the last armed transfer, for the per-group minimum
    /// interval.
    last_transfer: Option<Nanos>,
}

/// A leader outside the preferred Region must stay that way this many election
/// timeouts before the step acts (a failover, a healing partition or a flapping
/// link must settle first).
pub const PREFERRED_LEADER_STABILITY_TIMEOUTS: u32 = 2;
/// Minimum number of election timeouts between two armed transfers of one
/// group (anti-flap).
pub const PREFERRED_LEADER_MIN_INTERVAL_TIMEOUTS: u32 = 10;

/// Per-tablet facts the caller gathers from live, impure state (a registered
/// group handle, an async engine read, this node's own Raft accessors) before
/// calling [`plan`]. A tablet with no entry in the facts map is treated as
/// "not currently hosted" (every field's default: `false`/`None`) — the same
/// outcome as an explicit all-`false`/`None` entry, so a caller may omit facts
/// entirely for a tablet it has no local handle for at all.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TabletFacts {
    /// This node currently has a registered local replica/group handle for
    /// this tablet. Independent of [`LocalState::hosted`] (the per-node claim
    /// set `plan` itself maintains): a tablet can be claimed (about to be
    /// hosted) slightly ahead of its async stand-up actually registering a
    /// handle, or a handle can still be registered while its teardown is
    /// in-flight. Every other fact below is meaningless (and must be left at
    /// its default) when this is `false`.
    pub hosted: bool,
    /// This node's local replica is the tablet's current Raft leader — drives
    /// [`HostAction::Reconfigure`]. Only consulted when `hosted` is `true`.
    pub is_leader: bool,
    /// This node's own **durable Raft log** voter config for this tablet's
    /// group already excludes this node — the release-gate anchor (ADR
    /// 0029): the replay-independent signal a removed node reliably adopts,
    /// unlike replicated `Metadata.tablets`, which a restarting control
    /// replica replays through historical states. **Issue #1061: also
    /// `true` when the leader's explicit removal notice
    /// (`RaftKvNode::removed_by_leader`) has told this replica it was
    /// removed** — for a replica the log can no longer reach. Must be `false` whenever
    /// `hosted` is `false` ("stand-up in flight" reads the same as "still a
    /// voter" — never treated as excluded).
    pub config_excludes_me: bool,
    /// This group's own declared range, if hosted — `None` when `hosted` is
    /// `false`. Immutable for the group's lifetime (ADR 0050 rung 2);
    /// retained as a fact for diagnostics/idempotence checks only.
    pub scope_range: Option<KeyRange>,
    /// Whether this tablet's scoped range already holds data in the shared
    /// engine (an async presence check, `StorageScope::has_data`) — gathered
    /// by the caller only for a *candidate* tablet (a fresh
    /// [`plan_join_host`] match not yet in [`LocalState::hosted`]); upgrades
    /// a restart of a tablet this node already held data for to full-voter
    /// re-formation (WAL recovery alone does not restore voter status from a
    /// non-voter start). Ignored once a tablet is already in
    /// [`LocalState::hosted`] — narrow-only from then on.
    pub has_data: bool,
    /// This node's own view of a pending (or already-applied) in-place
    /// split fork on this hosted tablet (`RaftKvNode::pending_split`, ADR
    /// 0058 Train 2 Stage 3) — `None` for every ordinary tablet and for one
    /// this replica has not yet forked locally.
    pub pending_split: Option<crate::PendingSplit>,
}

/// This node's persistent-for-the-life-of-the-process bookkeeping that
/// [`plan`] threads through calls — the pure-state mirror of `animusd`'s
/// `minted` claim set and `pending_release` epoch-stability dampener. Not
/// meant to be durable: a restarted node starts from [`LocalState::default`]
/// and re-discovers every tablet it should host from replicated `Metadata`
/// fresh (exactly as `minted`/`pending_release` do today — see
/// `animusd::CpHostCtx`'s doc).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LocalState {
    /// The per-node claim set of tablets this node has decided to host (or is
    /// hosting) — mirrors `minted`. A tablet enters when [`plan`] emits a
    /// [`HostAction::Host`] for it. **`plan` never removes a tablet from this
    /// set on its own** when emitting [`HostAction::Reclaim`] /
    /// [`HostAction::Release`] — those teardowns are async and can fail/time
    /// out (mirroring `cp_gc_tablet`'s conditional `minted.remove`, which only
    /// fires once shutdown + erase + WAL removal actually succeed). The
    /// caller removes the tablet from its own `LocalState` (see
    /// [`LocalState::confirm_torn_down`]) only once it has confirmed the
    /// corresponding teardown fully completed; until then, the next `plan`
    /// call keeps re-planning the same `Reclaim`/`Release` action, exactly
    /// like the real loop retrying on a later tick. The same discipline runs
    /// in reverse for a just-emitted `Host`: `plan` inserts the tablet here
    /// optimistically, before the executor has actually stood up a live
    /// handle, so a `host()` that skips the action (an `EngineFactory::open`
    /// failure, or the tablet vanishing from `Metadata` before execution)
    /// must call [`LocalState::release_unconfirmed_host`] to undo that insert
    /// — otherwise the claim is permanent and `plan` never re-emits `Host`
    /// for a tablet this node in fact never hosted.
    pub hosted: BTreeSet<TabletId>,
    /// The release-GC epoch-stability dampener (ADR 0029): `tablet -> (epoch
    /// observed, consecutive confirming ticks)`. Mirrors `pending_release`.
    pub pending_release: BTreeMap<TabletId, (Epoch, u8)>,
    /// **In-place split children materialized locally but not yet visible
    /// in replicated `Metadata`** (ADR 0058 Train 2 rung 3, Stages 3-4): a
    /// child id enters this set the instant [`plan`] emits a
    /// [`HostAction::MaterializeSplitChild`] for it (the SAME id is also
    /// inserted into [`hosted`](Self::hosted), reusing the ordinary claim
    /// discipline) and is pruned the instant that id appears in `Metadata`
    /// (`CutoverSplit` has run — the tablet is now an ordinary `Active`
    /// entry, [`plan`]'s own first line each call). **The one thing this
    /// set exists for**: exempting a pre-cutover child from phase 3's
    /// reclaim check, which would otherwise immediately tear down a group
    /// this same tick's phase just stood up (a child is, by construction,
    /// `hosted` but absent from `view.tablets` until cutover — exactly
    /// [`tablets_to_reclaim`]'s trigger condition for every OTHER tablet).
    pub split_forming: BTreeSet<TabletId>,
    /// **A `plan` output, not an input** (ADR 0078 section 3): how many
    /// fresh-hosting [`HostAction::Host`] actions the last [`plan`] call held
    /// back because its `host_budget` ran out. The held-back tablets are
    /// simply not in [`hosted`](Self::hosted), so the next call re-derives
    /// and re-emits them; this count only drives the reconciler's short
    /// re-tick wake and its `hosting_ramp` readings. Overwritten on every
    /// call (so it reads `0` whenever nothing was deferred).
    pub deferred_hosts: usize,
    /// **Negative-control hook, never set in production** (ADR 0078 control
    /// (f)): when `Some(seed)`, [`plan`] orders fresh hosting by a per-seed hash
    /// of the `TabletId` instead of ascending `TabletId`, which is what a
    /// node-local (non-metadata-derived) hosting order would look like. Used by
    /// the election-backpressure corpus to prove the ascending order is
    /// load-bearing on a whole-cluster restart. `None` (the default) is the
    /// ADR's ascending order.
    pub host_order_seed: Option<u64>,
}

impl LocalState {
    /// Record that `tablet`'s teardown (the action side of a planned
    /// [`HostAction::Reclaim`] or [`HostAction::Release`]) has fully
    /// completed — removes it from [`hosted`](Self::hosted) and drops any
    /// leftover [`pending_release`](Self::pending_release) entry. Call this
    /// only once the caller's own teardown (unregister the handle, stop the
    /// driver, erase the scope, delete the WAL — `animusd::cp_gc_tablet`'s
    /// shape) has actually succeeded; a timed-out teardown must **not** call
    /// this, so the next [`plan`] call re-plans the same action.
    pub fn confirm_torn_down(&mut self, tablet: TabletId) {
        self.hosted.remove(&tablet);
        self.pending_release.remove(&tablet);
    }

    /// Record that a planned [`HostAction::Host`] for `tablet` did **not**
    /// actually establish a live handle (the executor's `host()` skipped it —
    /// today, `EngineFactory::open` failing, or the tablet having vanished
    /// from `Metadata` between `plan` and execution). [`plan`] itself already
    /// added `tablet` to [`hosted`](Self::hosted) the instant it decided to
    /// emit the action (it has no way to know execution will fail); this
    /// undoes exactly that insert so the phase-1 gate
    /// (`!next.hosted.contains(&tablet)`) stops treating the tablet as
    /// already hosted and the next `plan` call re-emits `Host` for it. Mirrors
    /// [`confirm_torn_down`](Self::confirm_torn_down)'s "the executor
    /// confirms completion" discipline, applied to the other end of the
    /// lifecycle: a claim in [`hosted`](Self::hosted) isn't real until a live
    /// handle actually backs it, exactly as a `Reclaim`/`Release` claim isn't
    /// cleared until its teardown actually completes.
    pub fn release_unconfirmed_host(&mut self, tablet: TabletId) {
        self.hosted.remove(&tablet);
    }
}

/// `host_budget` value meaning "no staggering": [`plan`] emits every
/// pending [`HostAction::Host`] (the pre-ADR-0078 behaviour, and what
/// `host_unsettled_max = 0` selects).
pub const UNLIMITED_HOST_BUDGET: usize = usize::MAX;

/// Default `host_unsettled_max` (ADR 0078 section 3, `H`): how many freshly
/// hosted groups may be unsettled at once before further fresh hosting waits.
pub const DEFAULT_HOST_UNSETTLED_MAX: usize = 100;

/// Default `host_settle_timeout` (ADR 0078 section 3): `4 * election_base`
/// (600 ms on the LAN profile) — the liveness backstop after which a hosted
/// group stops holding a ramp slot even if it never heard a leader.
pub const DEFAULT_HOST_SETTLE_TIMEOUT: Duration =
    Duration::from_millis(4 * timing::LAN_ELECTION_BASE.as_millis() as u64);

/// Upper bound on the reconciler's own re-tick cadence while a hosting ramp
/// has deferred work (same cadence as `animusd`'s
/// `INPLACE_SPLIT_RECONCILE_INTERVAL`).
pub const HOST_RAMP_WAKE_MAX: Duration = Duration::from_millis(50);

/// A reading of the staggered-hosting ramp (ADR 0078 section 3): advisory
/// operational facts for `/admin/health`, never a health verdict.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub struct HostingRamp {
    /// Groups this node currently hosts.
    pub hosted: usize,
    /// Groups the planner is holding back from hosting for now.
    pub deferred: usize,
    /// Freshly hosted groups still waiting on a leader (or the settle
    /// timeout).
    pub unsettled: usize,
}

impl HostingRamp {
    /// `true` while the node is still ramping up: some group is waiting to be
    /// hosted. Advisory only.
    #[must_use]
    pub fn active(&self) -> bool {
        self.deferred > 0
    }
}

/// Shared, cheap-to-clone handle over the latest [`HostingRamp`] reading, so
/// an observer (`animusd`'s `/admin/health`) can read what the reconciler
/// task owns. Plain relaxed atomics: a pure observation, no ordering role.
#[derive(Debug, Clone, Default)]
pub struct HostingRampGauge(Arc<[std::sync::atomic::AtomicUsize; 3]>);

impl HostingRampGauge {
    /// Publish a reading (the reconciler does this at the end of every tick;
    /// public so an assembly or test can seed one).
    pub fn store(&self, r: HostingRamp) {
        use std::sync::atomic::Ordering::Relaxed;
        self.0[0].store(r.hosted, Relaxed);
        self.0[1].store(r.deferred, Relaxed);
        self.0[2].store(r.unsettled, Relaxed);
    }

    /// The latest reading.
    #[must_use]
    pub fn get(&self) -> HostingRamp {
        use std::sync::atomic::Ordering::Relaxed;
        HostingRamp {
            hosted: self.0[0].load(Relaxed),
            deferred: self.0[1].load(Relaxed),
            unsettled: self.0[2].load(Relaxed),
        }
    }
}

/// This node's plan for join-hosting a tablet whose replica set currently
/// includes it (the pure decision behind [`plan_join_host`]).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct JoinHostPlan {
    /// `true` — a fresh tablet forming for the first time (whole-keyspace or a
    /// split child — both start from data already present in the shared
    /// engine, if any): start with the **full** voting config so a replica can
    /// campaign with no live leader. `false` — this node is *joining* an
    /// existing, already-led group (the reconciler placed it as a spare):
    /// start as a quiet **non-voter** until the leader adds it.
    pub initial_formation: bool,
}

/// This node's plan for join-hosting `tablet` given its base id and the
/// tablet's current replica set / epoch — a direct port of
/// `animusd::topology::plan_join_host`. `None` means "not this node's concern
/// right now" (its base id is not in `replicas` at all).
///
/// Since a single-command (control-plane-only) split moves no data — a split
/// child's range is confined by its own `StorageScope` against the *same*
/// already-populated shared engine, not seeded from a handoff — a fresh split
/// child is formed exactly like a fresh whole-keyspace tablet: both get
/// `initial_formation: true`.
///
/// This does **not** perform the per-node dedup claim (stateful — [`plan`]
/// layers that on top via [`LocalState::hosted`]), nor the
/// `StorageScope::has_data` restart-upgrade (an async engine read, impure by
/// construction — the caller gathers it as [`TabletFacts::has_data`]).
#[must_use]
pub fn plan_join_host(base_id: NodeId, replicas: &[NodeId], epoch: Epoch) -> Option<JoinHostPlan> {
    if !replicas.contains(&base_id) {
        return None;
    }
    Some(JoinHostPlan {
        initial_formation: epoch <= Epoch::INITIAL,
    })
}

/// Which of this node's `hosted` tablets have been dropped from the
/// replicated tablet map and should be reclaimed (a direct port of
/// `animusd::topology::tablets_to_reclaim`, ADR 0024). A tablet is reclaimed
/// iff it is in `hosted` but absent from `tablets`. The caller is responsible
/// for the `last_applied == 0` recovery guard (skip entirely before
/// replicated `Metadata` has recovered) — that gate reads a live `RaftNode`
/// the pure function has no business taking, so it stays in the caller.
#[must_use]
pub fn tablets_to_reclaim(
    hosted: &BTreeSet<TabletId>,
    tablets: &BTreeMap<TabletId, Tablet>,
) -> Vec<TabletId> {
    hosted
        .iter()
        .copied()
        .filter(|t| !tablets.contains_key(t))
        .collect()
}

/// Which of this node's `hosted` tablets have had **this node** dropped from
/// their replica set while the tablet itself **still exists** — a direct port
/// of `animusd::topology::tablets_to_release` (ADR 0029). The dual of
/// [`tablets_to_reclaim`]: reclaim fires on the tablet being **absent**;
/// release fires on the tablet being **present** but no longer placing a
/// replica on `base_id`. The two predicates are **mutually exclusive** on the
/// same input.
#[must_use]
pub fn tablets_to_release(
    hosted: &BTreeSet<TabletId>,
    tablets: &BTreeMap<TabletId, Tablet>,
    base_id: NodeId,
) -> Vec<TabletId> {
    hosted
        .iter()
        .copied()
        .filter(|t| {
            tablets
                .get(t)
                .is_some_and(|tab| !tab.replicas.contains(&base_id))
        })
        .collect()
}

/// One reconciling action [`plan`] can emit for a single tablet. A caller
/// (`animusd`, PR4) executes these against its own live `ProdEnv` state;
/// `plan` itself performs no I/O.
///
/// Emitted in a fixed overall order — every [`Host`](Self::Host), then every
/// [`Reconfigure`](Self::Reconfigure), then every
/// [`Release`](Self::Release)/[`Reclaim`](Self::Reclaim)
/// — mirroring the existing loops' relative priority (stand up a
/// newly-placed tablet before reconfiguring anyone; reconcile membership
/// before tearing anything down). Within each group, tablets are emitted in
/// `TabletId` order (a `BTreeMap` iteration is deterministic on every node).
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HostAction {
    /// Stand up this node's member of `tablet`'s group for the first time —
    /// a fresh whole-keyspace tablet, a split child, or a reconciler-placed
    /// spare all reach this the same way.
    Host {
        /// The tablet to host.
        tablet: TabletId,
        /// The range to scope the new group's `StorageScope` to.
        range: KeyRange,
        /// `true` — start with the full voter config (this node forms fresh,
        /// or is re-forming after a restart with data already on disk).
        /// `false` — start as a quiet non-voter joining an already-led group.
        initial_formation: bool,
    },
    /// Take one single-server `reconfigure_step` toward `desired`, given the
    /// currently-`Down` node set — planned every tick this node leads
    /// `tablet`'s group, converged or not (a steady group's `reconfigure_step`
    /// is itself a no-op, so this carries no churn on its own).
    Reconfigure {
        /// The tablet whose group this node leads.
        tablet: TabletId,
        /// The tablet's desired replica set per replicated `Metadata`.
        desired: BTreeSet<NodeId>,
        /// Base node ids the failure detector currently considers `Down`.
        down: BTreeSet<NodeId>,
    },
    /// Stop and tear down this node's now-idle group for a tablet whose
    /// replica set moved **off** this node while the tablet **still exists**
    /// (a drain, a failure-repair swap, or a rebalance move) — the release
    /// dual of [`Reclaim`](Self::Reclaim). Only planned once the release
    /// condition has held for [`RELEASE_CONFIRM_TICKS`] consecutive calls at
    /// an unchanged tablet epoch.
    ///
    /// Teardown of a tablet moved off this node (ADR 0050: a private
    /// engine's teardown deletes the tablet's own files whole — the
    /// stale-wide-scope erase hazard this variant used to document died
    /// with the shared engine).
    Release {
        /// The tablet to release.
        tablet: TabletId,
    },
    /// Reclaim this node's local artifacts of a tablet whose whole table was
    /// dropped (absent from the tablet map entirely, ADR 0024) — the reclaim
    /// dual of [`Release`](Self::Release). No current range exists to narrow
    /// to (every same-prefix sibling still resident is dying in the same
    /// pass too), so the caller erases the group's full existing scope.
    /// Three causes reach this action identically: a dropped table, a
    /// cutover-retired split parent, and — since issue #722 — a locally
    /// present engine this node's own `LocalState` only just discovered via
    /// [`EngineFactory::local_tablets`] (a restart that missed the whole
    /// drop window while offline); no disambiguation is needed since all
    /// three demand the identical teardown.
    Reclaim {
        /// The tablet to reclaim.
        tablet: TabletId,
    },
    /// **In-place split fork** (ADR 0058 Train 2 rung 3; ADR 0062 rung 5):
    /// the parent's leader proposes the single-entry atomic fork
    /// (`RaftKvNode::propose_split_tablet`) as soon as the intent is
    /// observed and no fork is already pending — no learner-catch-up gate
    /// (ADR 0062: every replica named in the intent's children already
    /// hosts the parent as an ordinary voter, so there is nothing left to
    /// recruit or wait on before forking). Leader-only, idempotent — see
    /// `KvCommand::SplitTablet`'s own doc.
    ProposeSplitFork {
        /// The parent tablet to fork.
        tablet: TabletId,
        /// The key the parent's range splits at.
        split_key: Vec<u8>,
        /// Exactly two children, left half first.
        children: [SplitChild; 2],
    },
    /// **In-place split, Stage 3 materialization** (ADR 0058 Train 2 rung
    /// 3): this replica has locally applied `parent`'s `SplitTablet` fork
    /// (`RaftKvNode::pending_split` answered `Some`) and `child` is not yet
    /// hosted here — clone+trim `parent`'s engine into `child`'s own
    /// namespace and bootstrap `child`'s local `RaftKvNode`. Emitted on
    /// EVERY fork participant for BOTH children (not filtered by `child`'s
    /// own final `replicas` — see `materialize_split_child`'s doc for why
    /// every fork participant hosts both children initially, trimmed to
    /// final placement by the ordinary post-cutover `Reconfigure`).
    ///
    /// **Independent of whether this tick's `view` still shows `parent`'s
    /// `inplace_split` intent, or even `parent` itself (issue #987
    /// follow-up)** — decided purely from this replica's own durable
    /// `pending_split()` fact (`plan`'s phase 0.5). The control plane may
    /// have already retired `parent` and published both children as
    /// ordinary `Active` entries by the time this fires; a local fork is a
    /// permanent fact about this replica regardless of what the CURRENT
    /// view says, and a materialization must never be skipped just because
    /// this tick's view arrived after cutover instead of during it — see
    /// `plan`'s phase 0.5 doc for the full incident this closes.
    MaterializeSplitChild {
        /// The parent tablet — still locally hosted by this replica at the
        /// moment this action is planned (its own engine is what gets
        /// cloned), though the control plane's own `view.tablets` may
        /// already show it retired if this tick landed after cutover.
        parent: TabletId,
        /// The child to materialize.
        child: SplitChild,
        /// The child's own declared range (`parent`'s range split at the
        /// fork's own `split_key`).
        range: KeyRange,
        /// The SIBLING's own declared range — what a fresh clone of the
        /// parent's full data must drop from this child's own copy (ADR
        /// 0050's copy-kinds rule: BASE/LSI/FOOTPRINT keep only `range`;
        /// CHANGE/CURSOR are dropped whole regardless, see
        /// `trim_split_child`).
        drop_range: KeyRange,
        /// The initial voter config both children bootstrap with — the
        /// parent's own current voter set captured at the fork
        /// (`PendingSplit::bootstrap_voters`), independently of
        /// `child.replicas` even though the two coincide in the common case
        /// (see `split.rs`'s module doc for why they're still distinct
        /// fields).
        bootstrap_voters: BTreeSet<NodeId>,
        /// **ADR 0058 Train 2 rung 4**: whether this replica should
        /// campaign for the child's leadership immediately instead of
        /// waiting out a randomized election timeout — set by `plan` from
        /// that same tick's `TabletFacts::is_leader` for the PARENT, i.e.
        /// true only for the replica that was the parent's own Raft leader
        /// at the moment it observed the fork. A purely local decision (no
        /// new coordination): in the common case exactly one replica
        /// campaigns per child; if the parent's leader crashed exactly at
        /// the fork, every replica passes `false` and the child elects the
        /// same way it always did (the untouched randomized-timeout
        /// fallback). See `RaftKvNode::start_hosted_campaigning`'s doc for
        /// why this is safe by construction (the self-nominating replica is
        /// always a voter of the child).
        campaign: bool,
    },
}

/// The single pure decision behind every per-node tablet-host reconcile tick
/// (ADR 0031): given one snapshot of replicated state (`view`), this node's
/// base `raftkv` id, the caller-gathered per-tablet facts, this node's own
/// locally-present engine ids (`local_tablets`, issue #722 — see below), and
/// this node's own prior [`LocalState`], decide every action to take and the
/// successor `LocalState` to carry into the next call.
///
/// Pure and synchronous — no `Env`, no clock, no RNG, no I/O of any kind. The
/// caller (`animusd`, PR4) gathers `facts` from its own live registry/engine,
/// calls `plan` on a fixed tick, executes the returned actions, and threads
/// the returned `LocalState` into the next call (removing a tablet from
/// [`LocalState::hosted`] only once its own async teardown for a planned
/// `Reclaim`/`Release` has actually completed — see
/// [`LocalState::confirm_torn_down`]).
///
/// **`local_tablets` (issue #722) — the second fact source, alongside
/// `view`.** `Metadata`/`LocalState` alone can't discover a tablet whose
/// whole table was dropped while this node was offline: `LocalState` is
/// never persisted (a restart starts from [`LocalState::default`]), and the
/// dropped tablet is, by construction, absent from `view.tablets` — so
/// without this second source `plan` would never place it in `next.hosted`
/// and [`HostAction::Reclaim`] (which only ever fires for a tablet
/// `LocalState` itself currently claims, in Phase 3 below) could never
/// target it. `local_tablets` is expected to be the ids
/// [`EngineFactory::local_tablets`] reports **once**, on this reconciler's
/// very first tick after construction, and empty on every tick after that
/// (see that method's own doc for why once is enough) — `plan` itself does
/// not care which tick supplied it, only that a nonempty set here means "an
/// engine exists locally for this id, right now."
///
/// **Safety argument (why folding it in is sound, not merely convenient)**:
/// an engine only ever exists locally for a tablet id this exact node has
/// itself, at some prior tick, observed as real — [`HostAction::Host`] and
/// [`HostAction::MaterializeSplitChild`] are the only two actions that ever
/// create one. `Host` fires only in reaction to observing the tablet as an
/// ordinary `view.tablets` entry. `MaterializeSplitChild` fires in reaction
/// to this replica's OWN durable local fork fact
/// (`TabletFacts::pending_split`, checked independently of whatever this
/// tick's `view` says about the parent — see the fix note on `plan`'s own
/// materialize pass below) — but every child it can ever name is still
/// provably a member of `known`: either the parent's own `inplace_split`
/// intent still names it (the pre-cutover window, before the child has any
/// `view.tablets` entry of its own — `known` chains in a live intent's
/// `children` for exactly this reason) or the child has ALREADY been
/// published as its own ordinary `Active` `view.tablets` entry (the
/// post-cutover window this fix closes — `known`'s plain `view.tablets.
/// keys()` half already covers it, no separate chaining needed). Tablet ids
/// are never reused (ADR 0022/0050), so a locally-present id absent from
/// `known` is either a dropped table's leftover engine (reclaim it) or —
/// structurally impossible by the argument above — nothing else: it can
/// never be "a tablet that merely hasn't appeared in `Metadata` yet," since
/// nothing on this node ever creates an engine before first observing the
/// tablet itself (directly, or via its parent's own intent).
///
/// **`host_budget` (ADR 0078 section 3, staggered hosting).** The most fresh
/// [`HostAction::Host`] actions this call may emit — the caller's
/// `host_unsettled_max` minus its count of still-unsettled groups
/// ([`UNLIMITED_HOST_BUDGET`] when staggering is off). They go out in
/// ascending `TabletId` order; the rest are deferred (counted in
/// [`LocalState::deferred_hosts`]) and, never being claimed into
/// [`LocalState::hosted`], stay "to host" for the next call. Split-child
/// materialization, `Reconfigure`, `Release` and `Reclaim` are exempt.
#[must_use]
pub fn plan(
    view: &MetadataView,
    facts: &BTreeMap<TabletId, TabletFacts>,
    local_tablets: &BTreeSet<TabletId>,
    state: &LocalState,
    base_id: NodeId,
    host_budget: usize,
) -> (Vec<HostAction>, LocalState) {
    let mut next = state.clone();
    let mut actions = Vec::new();

    // ADR 0058 Train 2 rung 3: a `split_forming` child is exempt from phase
    // 3's reclaim check only until `CutoverSplit` makes it a real,
    // `view.tablets`-visible entry — prune it the instant that happens, so
    // a LATER genuine drop of that same child still reclaims normally
    // rather than being permanently exempted.
    next.split_forming
        .retain(|child| !view.tablets.contains_key(child));

    // --- Phase 0.5: materialize any in-place split child THIS REPLICA has
    // already forked locally (ADR 0058 Train 2 rung 3, Stage 3; ADR 0062
    // rung 5) — independent of whether this tick's `view` still shows the
    // parent's `inplace_split` intent at all, and run BEFORE phase 1.
    //
    // **The defect this closes (issue #987 follow-up)**: the fork→cutover
    // window is sub-second (ADR 0062 rung 5), and the per-node reconciler
    // coalesces metadata-watch wakes into one tick — a replica whose own
    // tick doesn't land inside that window can be handed a view that has
    // ALREADY retired the parent and published both children as ordinary
    // `Active` entries, having never itself observed the intermediate
    // `Splitting` view at all. `TabletFacts::pending_split` is this node's
    // own durable fact (`RaftKvNode::pending_split`, gathered for EVERY
    // hosted tablet regardless of what `view` shows — see `gather_facts`)
    // and is exactly as true post-cutover as it was during the split: a
    // tablet forks at most once, the marker never expires, and it says
    // nothing about the CURRENT view. Deciding "materialize the two
    // children" from this fact, not from having *observed* the transient
    // `Splitting` view, is what makes this phase run unconditionally: if it
    // ran ONLY when `view` still showed the intent (the pre-fix gate,
    // mirrored in `gather_facts` too), a replica that skipped the window
    // would fall straight through to phase 1's ordinary `Host` for both
    // children — a fresh, EMPTY engine via `EngineFactory::open`, silently
    // diverging from every replica that materialized correctly, and — since
    // the deterministic-first-leader `campaign` flag only exists on THIS
    // path — if the skipped replica was the parent's own leader, no replica
    // campaigns for either child and both sit leaderless ("stuck forming").
    //
    // Runs before phase 1 so `next.hosted`, updated below, is already
    // current by the time phase 1's own `!next.hosted.contains` gate sees
    // either child id — phase 1 must never independently host one of these.
    for (&tablet, fact) in facts {
        let Some(pending) = fact.pending_split.as_ref().filter(|_| fact.hosted) else {
            continue;
        };
        let [left, right] = &pending.children;

        // Each child's own range, and its sibling's drop range (what a
        // fresh clone of the parent's full data must drop from this
        // child's own copy). Two sources, tried in order:
        // - The parent's own still-live declared range, when the parent is
        //   still a `view.tablets` entry (the ordinary in-flight-split
        //   window this used to be the ONLY source for).
        // - Each child's own already-published `Active` range, once the
        //   parent has been retired by `CutoverSplit` (the post-cutover
        //   window this fix adds). The two sources are bit-identical by
        //   construction — `CutoverSplit` publishes each child's `range` as
        //   exactly `parent.range.split_at(split_key)` — so whichever is
        //   available yields the same answer.
        let ranges = if let Some(parent_t) = view.tablets.get(&tablet) {
            parent_t.range.split_at(&pending.split_key)
        } else {
            match (view.tablets.get(&left.id), view.tablets.get(&right.id)) {
                (Some(l), Some(r)) => Some((l.range.clone(), r.range.clone())),
                // Neither the parent nor both children are visible in THIS
                // tick's view yet — a genuinely stale/lagging metadata pull
                // on this replica (cutover has committed control-plane-side
                // but hasn't reached this replica's own view). Nothing to
                // do this tick; the next tick, once a fresher view names
                // one side or the other, retries. This is "today's
                // behaviour" for a parent-absent tick: before this fix,
                // this phase never ran at all when the parent was absent.
                _ => None,
            }
        };
        let Some((left_range, right_range)) = ranges else {
            continue;
        };

        for (child, range, drop_range) in [
            (left, left_range.clone(), right_range.clone()),
            (right, right_range, left_range),
        ] {
            if next.hosted.contains(&child.id) {
                continue;
            }
            actions.push(HostAction::MaterializeSplitChild {
                parent: tablet,
                child: child.clone(),
                range,
                drop_range,
                bootstrap_voters: pending.bootstrap_voters.clone(),
                // ADR 0058 Train 2 rung 4: purely local — `fact.is_leader`
                // is this same tick's already-gathered fact for the
                // PARENT tablet (`tablet`, not `child.id`), so this is
                // "was I the parent's leader just now," never a fact
                // about either child (which doesn't exist yet).
                campaign: fact.is_leader,
            });
            next.hosted.insert(child.id);
            next.split_forming.insert(child.id);
        }
    }

    // --- Phase 1: host a newly-placed tablet (a tablet's declared range is
    // immutable, ADR 0050 rung 2 — there is no scope to adjust on an
    // already-hosted one). Phase 0.5 above has already claimed both of any
    // locally-forked split's children into `next.hosted`, so this loop can
    // never independently (re)host one of them fresh.
    let mut to_host = Vec::new();
    for (&tablet, t) in &view.tablets {
        if next.hosted.contains(&tablet) {
            continue;
        }
        if let Some(join_plan) = plan_join_host(base_id.clone(), &t.replicas, t.epoch) {
            to_host.push((tablet, t, join_plan.initial_formation));
        }
    }
    // ADR 0078 section 3 (staggered hosting): emit at most `host_budget`
    // fresh `Host` actions, lowest `TabletId` first (`view.tablets` iterates
    // ascending, so `to_host` already is). Every node derives the same order
    // from replicated metadata, which is what puts the early tablets' replicas
    // in the first waves on all their nodes together. A deferred tablet is
    // simply not claimed into `next.hosted`, so it stays "to host" and the next
    // call re-derives it. Only this fresh-hosting path is capped: split-child
    // materialization (phase 0.5), `Reconfigure`, `Release` and `Reclaim` are
    // exempt.
    if let Some(seed) = state.host_order_seed {
        // Control (f) only: a deterministic per-seed shuffle (splitmix64 of
        // the id), so each node that is given its own seed hosts in its own
        // order.
        to_host.sort_by_key(|(tablet, _, _)| {
            let mut z = tablet
                .0
                .wrapping_add(seed)
                .wrapping_add(0x9E37_79B9_7F4A_7C15);
            z = (z ^ (z >> 30)).wrapping_mul(0xBF58_476D_1CE4_E5B9);
            z = (z ^ (z >> 27)).wrapping_mul(0x94D0_49BB_1331_11EB);
            z ^ (z >> 31)
        });
    }
    next.deferred_hosts = to_host.len().saturating_sub(host_budget);
    to_host.truncate(host_budget);
    for (tablet, t, initial_formation) in to_host {
        let has_data = facts.get(&tablet).is_some_and(|f| f.has_data);
        actions.push(HostAction::Host {
            tablet,
            range: t.range.clone(),
            initial_formation: initial_formation || has_data,
        });
        next.hosted.insert(tablet);
    }

    // --- Phase 1.5: propose an in-place split fork for an intent this node
    // is hosting the parent of but has not yet forked locally (ADR 0058
    // Train 2 rung 3, Stage 1; ADR 0062 rung 5) — mirroring phase 2's own
    // `Reconfigure` "planned every tick this node leads the group"
    // convention. A tablet with `inplace_split.is_some()` takes THIS branch
    // instead of phase 2's ordinary `Reconfigure` for the duration of the
    // split. Materializing an ALREADY-forked intent is phase 0.5's job,
    // above — this loop only ever proposes the fork itself.
    for (&tablet, t) in &view.tablets {
        let Some(intent) = &t.inplace_split else {
            continue;
        };
        let Some(fact) = facts.get(&tablet).filter(|f| f.hosted) else {
            continue;
        };
        if fact.pending_split.is_some() {
            // Already forked here — phase 0.5 already planned (or already
            // completed) this tablet's materialization. Nothing left for
            // this loop.
            continue;
        }

        // Not forked here yet — propose immediately (ADR 0062 rung 5: no
        // learner-catch-up gate; every replica named in the intent's
        // children already hosts the parent as an ordinary voter, so there
        // is nothing to recruit or wait on). Leader-only (a non-leader's
        // `propose_split_tablet` call would harmlessly no-op anyway, but
        // emitting only on the leader keeps this phase's actions as
        // churn-free as `Reconfigure`'s).
        if fact.is_leader {
            actions.push(HostAction::ProposeSplitFork {
                tablet,
                split_key: intent.split_key.clone(),
                children: intent.children.clone(),
            });
        }
    }

    // --- Phase 2: reconfigure every tablet this node currently leads (skips
    // a tablet mid in-place-split — phase 1.5 owns it instead, see above).
    for (&tablet, t) in &view.tablets {
        if t.inplace_split.is_some() {
            continue;
        }
        let is_leader = facts.get(&tablet).is_some_and(|f| f.hosted && f.is_leader);
        if is_leader {
            actions.push(HostAction::Reconfigure {
                tablet,
                desired: t.replicas.iter().cloned().collect(),
                down: view.down.clone(),
            });
        }
    }

    // --- Phase 2.7 (issue #722): fold in any locally-present engine this
    // reconciler's own `LocalState` doesn't yet know about, so Phase 3's
    // ordinary reclaim logic below picks it up exactly like any other
    // hosted-but-now-absent tablet — see `plan`'s own doc for the full
    // safety argument. `known` is every id `view` can currently account
    // for: an ordinary tablet map entry, or a split child named on its
    // parent's still-live `inplace_split` intent (a pre-cutover child has
    // no entry of its own yet, but is never a stranger to `view`).
    let known: BTreeSet<TabletId> = view
        .tablets
        .keys()
        .copied()
        .chain(
            view.tablets
                .values()
                .filter_map(|t| t.inplace_split.as_ref())
                .flat_map(|intent| intent.children.iter().map(|c| c.id)),
        )
        .collect();
    for &tablet in local_tablets {
        if !next.hosted.contains(&tablet) && !known.contains(&tablet) {
            next.hosted.insert(tablet);
        }
    }

    // --- Phase 3: reclaim (absent) / release (present, moved off) — mutually
    // exclusive on the same `mine` input.
    let mine: BTreeSet<TabletId> = next.hosted.clone();

    // ADR 0058 Train 2 rung 3: a `split_forming` child is `hosted` but,
    // pre-cutover, structurally absent from `view.tablets` by design — never
    // a reclaim candidate (see `LocalState::split_forming`'s own doc).
    let reclaim_candidates: BTreeSet<TabletId> =
        mine.difference(&next.split_forming).copied().collect();
    for tablet in tablets_to_reclaim_set(&reclaim_candidates, &view.tablets) {
        actions.push(HostAction::Reclaim { tablet });
        next.pending_release.remove(&tablet);
    }

    // ADR 0062 rung 5: no node is ever recruited to host a splitting parent
    // solely via a child's own `replicas` any more (deleted with phase 1's
    // matching branch) — `SplitChild::replicas` IS the parent's own
    // `replicas` at `BeginSplitInPlace` propose time, and a `Splitting`
    // parent's `replicas` cannot change for the intent's whole lifetime
    // (`reconcile_placement`/`rebalance_placement` both skip non-`Active`
    // tablets), so a release candidate here is never a member of any
    // in-flight split intent's children either. No exclusion needed.
    let release_candidates: BTreeSet<TabletId> =
        tablets_to_release_set(&mine, &view.tablets, base_id);
    // Drop confirm state for anything no longer a candidate (condition
    // flipped — re-added to the replica set, or reclaimed): its counter must
    // restart from scratch if it becomes a candidate again later.
    next.pending_release
        .retain(|t, _| release_candidates.contains(t));

    for tablet in release_candidates {
        // Safety anchor: only trust the metadata-based signal once this
        // node's own durable Raft log independently confirms it's no longer a
        // voter. "Not hosted at all" reads the same as "still a voter" —
        // never treated as excluded (stand-up in flight, or teardown already
        // completed elsewhere).
        let excluded = facts
            .get(&tablet)
            .is_some_and(|f| f.hosted && f.config_excludes_me);
        if !excluded {
            next.pending_release.remove(&tablet);
            continue;
        }

        // `tablets_to_release` only returns present tablets.
        let Some(t) = view.tablets.get(&tablet) else {
            continue;
        };
        let epoch = t.epoch;
        let confirmed = match next.pending_release.get_mut(&tablet) {
            // Same epoch, still confirming: advance the tick count.
            Some((seen, ticks)) if *seen == epoch => {
                *ticks = ticks.saturating_add(1);
                *ticks >= RELEASE_CONFIRM_TICKS
            }
            // First observation, or the epoch changed (a re-add's CAS bumped
            // it): (re)start the counter at this epoch.
            _ => {
                next.pending_release.insert(tablet, (epoch, 1));
                RELEASE_CONFIRM_TICKS <= 1
            }
        };
        if confirmed {
            next.pending_release.remove(&tablet);
            actions.push(HostAction::Release { tablet });
        }
    }

    (actions, next)
}

/// [`tablets_to_reclaim`] over a `BTreeSet` input (phase 3 of [`plan`] already
/// has one on hand — avoids a `Vec` round trip).
fn tablets_to_reclaim_set(
    hosted: &BTreeSet<TabletId>,
    tablets: &BTreeMap<TabletId, Tablet>,
) -> BTreeSet<TabletId> {
    hosted
        .iter()
        .copied()
        .filter(|t| !tablets.contains_key(t))
        .collect()
}

/// [`tablets_to_release`] over a `BTreeSet` input, see
/// [`tablets_to_reclaim_set`].
fn tablets_to_release_set(
    hosted: &BTreeSet<TabletId>,
    tablets: &BTreeMap<TabletId, Tablet>,
    base_id: NodeId,
) -> BTreeSet<TabletId> {
    hosted
        .iter()
        .copied()
        .filter(|t| {
            tablets
                .get(t)
                .is_some_and(|tab| !tab.replicas.contains(&base_id))
        })
        .collect()
}

// === The execute half (ADR 0031 PR4) ========================================

/// How long a **parked** teardown (see [`Reconciler::stopping`]) may sit
/// waiting for a group's driver to actually stop before
/// [`Reconciler::sweep_stopping`] logs the "did not stop in time" warning and
/// bumps [`Metric::CpReconcilerStopTimeout`] — mirrors `animusd`'s old
/// `CP_GC_STOP_TIMEOUT`.
///
/// **This is no longer how long any single `tick()` call blocks** (that was
/// the bug: see [`teardown`](Reconciler::teardown)'s doc for the full
/// before/after). It is now purely an observability threshold — "a teardown
/// has been parked for longer than this is worth a human noticing" — checked
/// once per tick against [`StoppingNode::halted_at`], never awaited inline.
pub const RECLAIM_STOP_TIMEOUT: Duration = Duration::from_secs(10);

/// How long [`Reconciler::teardown`] itself waits **inline**, polling
/// [`RaftKvNode::is_stopped`], before giving up and parking the tablet in
/// [`Reconciler::stopping`] instead of continuing to block this `tick()`
/// call. Deliberately short: the common case — a group with a short apply
/// backlog and no in-flight snapshot transfer — stops within one persist
/// round plus one apply pass, both normally sub-millisecond under
/// `SimEnv` and low-single-digit milliseconds against a real disk, so a few
/// hundred milliseconds of inline grace absorbs that common case without
/// making a *rare* slow stop (the case this constant no longer needs to
/// bound) stall every other tablet this node hosts — see
/// [`teardown`](Reconciler::teardown)'s own doc for why blocking longer than
/// this here would reintroduce the exact starvation this fixes.
pub const RECLAIM_STOP_GRACE: Duration = Duration::from_millis(500);

/// How often [`Reconciler::teardown`] polls [`RaftKvNode::is_stopped`] while
/// waiting out [`RECLAIM_STOP_GRACE`], and how often
/// [`Reconciler::sweep_stopping`] re-checks each parked teardown.
const RECLAIM_STOP_POLL: Duration = Duration::from_millis(50);

/// The execute half of the per-node tablet-host reconciler (ADR 0031 PR4):
/// owns every [`RaftKvNode`] this node hosts and drives it through [`plan`] on
/// each [`tick`](Self::tick) — the sync-core/async-driver split this crate
/// already uses elsewhere (`plan` decides, `Reconciler` does the I/O), applied
/// one level up to the whole tablet lifecycle instead of one Raft group.
/// Generic over `E`/`S` like the rest of this crate: no tokio-only primitive,
/// no wall clock beyond `env.now()`/`env.sleep()`, no `HashMap`/`HashSet` — ADR
/// 0003's determinism rules apply here exactly as everywhere else, even though
/// this is real per-node lifecycle logic rather than a `SimEnv`-only helper
/// (it is `SimEnv`-testable for exactly that reason, see this module's tests).
///
/// `Reconciler` is the **single writer** of "does this node host tablet T" —
/// `animusd` mirrors every hosting change into its own routing registry
/// (`ClusterEdgeState`) purely as a read-only reaction, via the
/// `on_host`/`on_teardown` hooks passed to [`new`](Self::new).
pub struct Reconciler<E: Env, S: StorageEngine> {
    env: E,
    /// The per-tablet engine seam (ADR 0050 rung 1): how this node maps a
    /// tablet id to its own private engine — see [`EngineFactory`].
    factory: Box<dyn EngineFactory<S>>,
    /// Every open per-tablet engine handle, kept in lockstep with
    /// [`hosted`](Self::hosted) (plus, transiently within one tick, a probed
    /// join candidate's — pruned back to the hosted set at each tick's end).
    engines: BTreeMap<TabletId, S>,
    base_id: NodeId,
    /// Every tablet this node currently hosts a live `RaftKvNode` for — the
    /// authoritative hosting state (kept in lockstep with
    /// [`LocalState::hosted`], but holding the live handle, not just the id).
    hosted: BTreeMap<TabletId, RaftKvNode<E, S>>,
    state: LocalState,
    /// Mirror a fresh (or re-registered-after-a-timed-out-teardown) hosting
    /// into the caller's own routing registry. Called once per successful
    /// [`HostAction::Host`], and again if a `Release`/`Reclaim` teardown times
    /// out waiting for the driver to stop (the handle must stay reachable for
    /// routing while a later tick retries the teardown).
    on_host: OnHostFn<E, S>,
    /// Unregister a tablet from the caller's routing registry — called
    /// **before** shutting the group's driver down, mirroring
    /// `animusd::cp_gc_tablet`'s unregister-then-shutdown order (routing must
    /// stop seeing a group before its driver starts winding down).
    on_teardown: OnTeardownFn,
    /// ADR 0044 phase-1 PR4 production wiring: opt every group this
    /// reconciler hosts *from now on* into quiescence with this idle
    /// threshold — see [`enable_quiescence`](Self::enable_quiescence).
    /// `None` (the default) is exactly today's behavior: every existing
    /// caller of [`new`](Self::new) is unaffected.
    quiesce_after: Option<Duration>,
    /// ADR 0044 phase 2 (C-02 PR 2) production wiring: opt every group this
    /// reconciler hosts *from now on* into the per-node heartbeat batcher —
    /// see [`enable_heartbeat_batching`](Self::enable_heartbeat_batching).
    /// `None` (the default) is exactly today's behavior: every existing
    /// caller of [`new`](Self::new) is unaffected, and every group this
    /// reconciler hosts ships its own bare heartbeats immediately,
    /// unbatched, exactly as before this mechanism existed.
    heartbeat_batcher: Option<HeartbeatBatcher<E>>,
    /// C-05 PR 2 (ADR 0028) production wiring: opt every group this
    /// reconciler hosts *from now on* into the per-node shared WAL — see
    /// [`enable_shared_wal`](Self::enable_shared_wal). `None` (the default)
    /// is exactly today's behavior: every existing caller of
    /// [`new`](Self::new) is unaffected, and every group this reconciler
    /// hosts persists into its own private `wal_file(tablet)`, unchanged.
    shared_wal: Option<Arc<SharedWal<KvCommand, KvState>>>,
    /// ADR 0073 Phase 2 (P2-B): the node's feature-gate handle, given to
    /// every group this reconciler hosts from now on (and to its heartbeat
    /// batcher). A floor handle (`ClusterFeatures::new()`) by default; see
    /// [`set_cluster_features`](Self::set_cluster_features).
    features: ClusterFeatures,
    /// ADR 0078: the node's election-backpressure handles (campaign governor,
    /// lag monitor), given to every group hosted from now on. Default: off.
    backpressure: ElectionBackpressure,
    /// Issue #722: has this reconciler already consulted
    /// [`EngineFactory::local_tablets`] once? `false` from [`new`](Self::new)
    /// until the first [`tick`](Self::tick) call, then permanently `true` —
    /// see `EngineFactory::local_tablets`'s own doc for why exactly one
    /// check, ever, is both sufficient and correct (a local engine created
    /// after the first tick can only be this SAME reconciler's own
    /// [`host`](Self::host)/[`materialize_split_child`]
    /// (Self::materialize_split_child), already tracked in `LocalState`
    /// without needing to ask the factory again) — this is what keeps the
    /// fix from adding a per-tick directory-listing cost to every tick for
    /// the rest of this reconciler's life.
    local_engines_checked: bool,
    /// Reconciler group-driver-stop-timing fix: a tablet whose teardown
    /// (`Release`/`Reclaim`) outlasted [`RECLAIM_STOP_GRACE`] — its driver
    /// is halted but not yet confirmed `is_stopped()`, so it is parked here
    /// rather than either re-registered as live (it can never serve again)
    /// or torn down (its engine/WAL files must not be erased while it might
    /// still be flushing). [`tick`](Self::tick) sweeps this once, at the
    /// very start, before [`plan`] runs — see [`sweep_stopping`]
    /// (Self::sweep_stopping)'s own doc. A tablet id in here is, by
    /// construction, still in [`LocalState::hosted`] (never confirmed torn
    /// down) and absent from [`hosted`](Self::hosted) (its live handle
    /// moved here) — [`plan`]'s own claim-gating on `LocalState::hosted`
    /// keeps it from being re-`Host`ed for exactly this reason (see
    /// `plan`'s own doc).
    stopping: BTreeMap<TabletId, StoppingNode<E, S>>,
    /// ADR 0075 section 3.4: the configured upper bound on the round trip
    /// between any two regions — input to a WAN group's timing profile. See
    /// [`set_max_region_rtt`](Self::set_max_region_rtt).
    max_region_rtt: Duration,
    /// The latest tick's [`MetadataView::regions`], kept so a group hosted or
    /// materialized mid-tick starts on the right timing profile.
    regions: BTreeMap<NodeId, String>,
    /// Per-tablet state of the preferred-leader step (ADR 0075 section 3.3).
    /// Pruned to the hosted set every tick.
    preference: BTreeMap<TabletId, PreferenceState>,
    /// ADR 0078 section 3 (staggered hosting): `H`, the most freshly hosted
    /// groups allowed to be unsettled at once. `0` disables staggering.
    /// See [`set_host_stagger`](Self::set_host_stagger).
    host_unsettled_max: usize,
    /// ADR 0078 section 3: how long after hosting a group stops counting as
    /// unsettled even if it never heard a leader (the liveness backstop).
    host_settle_timeout: Duration,
    /// Groups this reconciler hosted that have not yet settled: tablet ->
    /// `env.now()` at the moment it was hosted. A group leaves this map when
    /// it has a leader it has heard from, when `host_settle_timeout` has
    /// elapsed, or when it is no longer hosted. Rebuilt from nothing on a
    /// restart (every group starts unsettled when freshly hosted).
    unsettled: BTreeMap<TabletId, Nanos>,
    /// The latest [`HostingRamp`] reading, published for `/admin/health`.
    ramp: HostingRampGauge,
}

/// A request to force-new-configuration recover one tablet group on this
/// node (ADR 0077 phase 2, issue #1273). Sent by the admin action to the
/// node's reconciler loop, which is the only task allowed to stop and
/// re-host a group, so the recovery cannot interleave with a `tick`.
pub struct TabletRecoveryRequest {
    /// What to recover and whether the operator acknowledged the data loss.
    pub args: TabletRecoveryRequestArgs,
    /// Where the outcome goes.
    pub reply: futures::channel::oneshot::Sender<Result<TabletRecoveryReport, String>>,
}

/// Sender half of the node's tablet-recovery mailbox.
pub type TabletRecoveryTx = futures::channel::mpsc::Sender<TabletRecoveryRequest>;
/// Receiver half, owned by the reconciler loop.
pub type TabletRecoveryRx = futures::channel::mpsc::Receiver<TabletRecoveryRequest>;

/// Capacity of the tablet-recovery mailbox (D-6, `docs/resource-bounds.md`):
/// an operator action, one at a time in practice, so a small bound. A full
/// mailbox refuses the request (the admin call fails, nothing queues).
pub const TABLET_RECOVERY_MAILBOX: usize = 4;

/// What a tablet recovery planned or did.
#[derive(Debug, Clone)]
pub struct TabletRecoveryReport {
    /// The plan (from the live WAL state for a plan-only request, from the
    /// stopped group's WAL for an applied one).
    pub plan: animus_control::recover::ForceNewConfigPlan,
    /// `true` once the WAL was rewritten (or was already a single-voter
    /// configuration); `false` for a plan-only request.
    pub applied: bool,
    /// The pre-rewrite copy of the WAL file, if one was taken.
    pub backup_file: Option<String>,
    /// The live group's commit index when the request arrived (the figure to
    /// compare across candidate survivors), if the group was hosted.
    pub commit_index: Option<u64>,
    /// Transactions with a still-undecided record or intent on the survivor
    /// when the group was stopped (ADR 0077 section 12). The background
    /// resolver and on-demand intent resolution decide each by asking the
    /// coordinator; the operator reconciles any that aborts.
    pub in_doubt_txns: Vec<crate::txn::TxnId>,
}

/// The node's tablet-recovery mailbox (one sender for the admin edge, one
/// receiver for the reconciler loop).
#[must_use]
pub fn tablet_recovery_channel() -> (TabletRecoveryTx, TabletRecoveryRx) {
    futures::channel::mpsc::channel(TABLET_RECOVERY_MAILBOX)
}

/// One tablet parked mid-teardown — see [`Reconciler::stopping`]'s doc.
struct StoppingNode<E: Env, S: StorageEngine> {
    /// The halted driver handle, kept only so [`Reconciler::sweep_stopping`]
    /// can poll [`RaftKvNode::is_stopped`] and, once true, finish the
    /// teardown (erase files, confirm to [`LocalState`]) — never reused for
    /// routing or actions (`shutdown()`'s own doc: "a halted node must not
    /// be used again").
    node: RaftKvNode<E, S>,
    /// `env.now()` at the moment this tablet was parked (i.e. when
    /// [`Reconciler::teardown`]'s own inline [`RECLAIM_STOP_GRACE`] wait
    /// gave up) — what [`Reconciler::sweep_stopping`] compares against
    /// [`RECLAIM_STOP_TIMEOUT`] to decide whether this has been stopping
    /// for long enough to warn about.
    halted_at: Nanos,
    /// Whether the parked teardown is a [`HostAction::Release`] (`true`) or a
    /// [`HostAction::Reclaim`]: a release re-checks live membership before
    /// erasing (see [`Reconciler::finish_teardown`]); a reclaim (dropped
    /// table) erases unconditionally.
    release: bool,
    /// ADR 0077 phase 2: this teardown is a force-new-configuration
    /// recovery's stop, not an erase. When the driver finally stops, the
    /// claim is cleared **without** touching any file, so the next `plan`
    /// re-hosts the group from its (rewritten or untouched) WAL.
    keep_files: bool,
    /// Whether [`Reconciler::sweep_stopping`] has already logged the "did
    /// not stop in time" warning and bumped [`Metric::
    /// CpReconcilerStopTimeout`] for this stopping episode — bumped **at
    /// most once per episode**, not once per tick past the timeout, so the
    /// metric counts distinct slow-stop episodes rather than growing
    /// without bound the longer one stays parked.
    warned: bool,
}

/// Fresh/re-registered-hosting mirror hook — see [`Reconciler`]'s `on_host`
/// field doc.
type OnHostFn<E, S> = Box<dyn Fn(TabletId, &RaftKvNode<E, S>) + Send + Sync>;
/// Teardown-unregister mirror hook — see [`Reconciler`]'s `on_teardown` field
/// doc.
type OnTeardownFn = Box<dyn Fn(TabletId) + Send + Sync>;

/// Where `materialize_split_child`'s engine comes from: an already-cloned and
/// trimmed engine to resume, a first-time fresh clone, or a fresh clone
/// replacing a lost/corrupt earlier one (counts the `CpEngineRebuilt` metric).
enum SplitChildSource<S> {
    Resume(S),
    Fresh,
    Rebuild,
}

impl<E: Env, S: StorageEngine + 'static> Reconciler<E, S> {
    /// A fresh reconciler for one node. `env` is this node's `raftkv` env —
    /// every tablet's `RaftKvNode` this reconciler ever hosts runs on
    /// `env.clone()` (stream-addressed by the tablet id, ADR 0026 Stage B) —
    /// and `factory` is the per-tablet engine seam (ADR 0050 rung 1): each
    /// hosted tablet gets its **own private engine**, opened via
    /// `factory.open(tablet)` at host time and destroyed (files deleted) at
    /// release/reclaim. `base_id` is this node's identity in a tablet's
    /// replica set. (F2b: physical keys carry no table prefix, so the old
    /// `prefix_for` table-escaping seam is gone.) `on_host`/`on_teardown`
    /// mirror hosting changes into the caller's own routing registry, letting
    /// `Reconciler` stay the single writer of hosting state while the
    /// caller's registry becomes a read-only mirror.
    pub fn new(
        env: E,
        factory: impl EngineFactory<S> + 'static,
        base_id: NodeId,
        on_host: impl Fn(TabletId, &RaftKvNode<E, S>) + Send + Sync + 'static,
        on_teardown: impl Fn(TabletId) + Send + Sync + 'static,
    ) -> Self {
        Self {
            env,
            factory: Box::new(factory),
            engines: BTreeMap::new(),
            base_id,
            hosted: BTreeMap::new(),
            state: LocalState::default(),
            on_host: Box::new(on_host),
            on_teardown: Box::new(on_teardown),
            quiesce_after: None,
            heartbeat_batcher: None,
            shared_wal: None,
            features: ClusterFeatures::new(),
            backpressure: ElectionBackpressure::default(),
            local_engines_checked: false,
            stopping: BTreeMap::new(),
            max_region_rtt: DEFAULT_MAX_REGION_RTT,
            regions: BTreeMap::new(),
            preference: BTreeMap::new(),
            host_unsettled_max: DEFAULT_HOST_UNSETTLED_MAX,
            host_settle_timeout: DEFAULT_HOST_SETTLE_TIMEOUT,
            unsettled: BTreeMap::new(),
            ramp: HostingRampGauge::default(),
        }
    }

    /// Configure staggered hosting (ADR 0078 section 3; `animusd`'s
    /// `host_unsettled_max` / `host_settle_timeout_ms` settings). At most
    /// `unsettled_max` freshly hosted groups may be waiting on a leader at
    /// once; further fresh hosting waits for the next tick. `0` disables
    /// staggering entirely (every pending tablet is hosted in one tick, the
    /// pre-ADR-0078 behaviour). `settle_timeout` is how long a group may
    /// hold a slot without ever hearing a leader.
    pub fn set_host_stagger(&mut self, unsettled_max: usize, settle_timeout: Duration) {
        self.host_unsettled_max = unsettled_max;
        self.host_settle_timeout = settle_timeout;
    }

    /// **Negative-control hook** (ADR 0078 control (f); never called in
    /// production): host fresh tablets in a per-`seed` shuffled order instead
    /// of ascending `TabletId`. See [`LocalState::host_order_seed`].
    pub fn set_host_order_fault(&mut self, seed: Option<u64>) {
        self.state.host_order_seed = seed;
    }

    /// Replace the gauge this reconciler publishes to with `gauge` (so the
    /// assembly can hand it a gauge it already shared with its observer).
    pub fn set_ramp_gauge(&mut self, gauge: HostingRampGauge) {
        self.ramp = gauge;
    }

    /// The latest [`HostingRamp`] reading.
    #[must_use]
    pub fn hosting_ramp(&self) -> HostingRamp {
        self.ramp.get()
    }

    /// How soon the caller should re-[`tick`](Self::tick) on its own, ahead of
    /// its ordinary fallback cadence: `Some(min(settle poll, 50 ms))` while the
    /// last tick deferred fresh hosting (the ramp needs re-evaluating as groups
    /// settle, and nothing else will wake the loop for that), `None` otherwise.
    /// The settle poll is a quarter of the settle timeout. A caller races
    /// `sleep(next_wake)` against its other tick triggers.
    #[must_use]
    pub fn next_wake(&self) -> Option<Duration> {
        (self.ramp.get().deferred > 0).then(|| {
            (self.host_settle_timeout / 4)
                .min(HOST_RAMP_WAKE_MAX)
                .max(Duration::from_millis(1))
        })
    }

    /// Drop every group from the unsettled set that has settled: it has a
    /// leader it has heard from (it is the leader, or its `leader_id` is set —
    /// `RaftCore` clears that belief the instant its election timer lapses, so
    /// a set value is a fresh one), or `host_settle_timeout` has elapsed since
    /// it was hosted. A group no longer hosted is dropped too.
    fn refresh_settled(&mut self) {
        let now = self.env.now();
        let timeout = self.host_settle_timeout;
        let hosted = &self.hosted;
        self.unsettled.retain(|tablet, hosted_at| {
            let Some(node) = hosted.get(tablet) else {
                return false;
            };
            let has_leader = node.is_leader() || node.leader().is_some();
            !has_leader && now.duration_since(*hosted_at) < timeout
        });
    }

    /// Set the cluster's `max_region_rtt` (ADR 0075 section 3.4;
    /// `animusd`'s `max_region_rtt_ms` config) — the input to a stretch
    /// group's WAN timing profile. Defaults to
    /// [`DEFAULT_MAX_REGION_RTT`] (150 ms). Only matters for a group whose
    /// replicas span more than one region label; an unlabelled cluster never
    /// leaves the LAN profile regardless of this value.
    pub fn set_max_region_rtt(&mut self, rtt: Duration) {
        self.max_region_rtt = rtt;
    }

    /// The timing profile for a group whose replica set (voters + learners) is
    /// `replicas`, under the regions of the latest tick.
    fn timing_profile_for(&self, replicas: &[NodeId]) -> TimingProfile {
        timing::profile_for_replicas(replicas.iter(), &self.regions, self.max_region_rtt)
    }

    /// [`EngineFactory::flush_engine`], logging (never propagating) a failure
    /// — see that method's doc.
    async fn flush_isolated(&self, tablet: TabletId, engine: &S) {
        if let Err(e) = self.factory.flush_engine(engine).await {
            tracing::warn!(
                tablet = tablet.0,
                %e,
                "reconciler: flushing an engine's layout marker into its own table failed \
                 (the marker is durable via the WAL; only the split dead-space isolation is \
                 lost until compaction)"
            );
        }
    }

    /// Get-or-open `tablet`'s own engine, caching the handle.
    ///
    /// **Engine-loss recovery (issue #554).** A first `factory.open` failure
    /// is treated as a lost/corrupt local engine, never a reason to keep
    /// retrying the same open forever: this node's own **Raft WAL/hard-state**
    /// (`raftkv.wal.<tablet>`, `wal_file`) is a namespace entirely disjoint
    /// from the engine's own durable files (`EngineFactory::destroy`'s own
    /// doc — an `animusd::LsmTabletFactory` never touches anything but its
    /// `db-t{tablet}-` prefix), so destroying the engine and reopening fresh
    /// forfeits no vote and cannot double-vote. Raft then rebuilds this
    /// tablet's state the same way it always rebuilds a caught-up-on-restart
    /// replica: this node's own recovered log tail replays into the fresh
    /// engine, and — for a replica whose log had already been compacted past
    /// what it now needs — the leader's on-demand `InstallSnapshot` covers
    /// the rest. This is exactly the recovery the fault-injection corpus's
    /// `MemoryEngine` tier already gets on **every** restart (`mem_engine()`
    /// returns a fresh `MemoryEngine::new()` unconditionally) and already
    /// passes every `stop_restart`/`fsync_lie_stop_restart` cell over — see
    /// `docs/engineering-lessons.md`'s issue #554 entry for the full
    /// evidence, including a residual this destroy-and-reopen recovery does
    /// **not** independently prove safe (the corpus's own workload sizes stay
    /// well under the Raft log's own compaction threshold, so they never
    /// exercise a replica whose own log was already compacted before its
    /// engine was lost).
    ///
    /// **Bounded to one destroy-and-reopen attempt per call** (never a
    /// destroy/open loop): a first `open` error destroys and reopens once;
    /// if the fresh open also fails, this falls back to the pre-existing
    /// warn-and-skip behavior unchanged — a disk that fails every open
    /// (not just this one tablet's files) must not spin destroying and
    /// recreating tablet after tablet. Either way `None` means the caller
    /// skips the action and `plan` re-emits it next tick.
    async fn ensure_engine(&mut self, tablet: TabletId) -> Option<S> {
        if let Some(engine) = self.engines.get(&tablet) {
            return Some(engine.clone());
        }
        match self.factory.open(tablet).await {
            Ok(engine) => {
                // ADR 0073 Phase 0 layer 4: check (or, on a fresh empty
                // engine, stamp) the layout marker BEFORE anything else can
                // write to this engine. A refusal is deliberately NOT routed
                // into the destroy-and-rebuild branch below — that would
                // erase a pre-baseline or newer-version engine's data.
                match layout::check_or_stamp(&engine, tablet.0).await {
                    Ok(true) => self.flush_isolated(tablet, &engine).await,
                    Ok(false) => {}
                    Err(e) => {
                        tracing::error!(
                            tablet = tablet.0,
                            %e,
                            "reconciler: refusing to host a tablet whose engine layout marker \
                             is missing/unsupported/unreadable — engine left untouched (never \
                             destroyed), will retry next tick"
                        );
                        return None;
                    }
                }
                self.engines.insert(tablet, engine.clone());
                Some(engine)
            }
            Err(e) => {
                tracing::warn!(
                    tablet = tablet.0,
                    %e,
                    "reconciler: opening tablet engine failed — treating as lost, \
                     destroying and reopening fresh (issue #554)"
                );
                self.env.metrics().incr(Metric::CpEngineOpenFailed);
                self.factory.destroy(tablet).await;
                match self.factory.open(tablet).await {
                    Ok(engine) => {
                        // A rebuilt engine is empty: stamp it (first write).
                        match layout::check_or_stamp(&engine, tablet.0).await {
                            Ok(true) => self.flush_isolated(tablet, &engine).await,
                            Ok(false) => {}
                            Err(e) => {
                                tracing::error!(
                                    tablet = tablet.0,
                                    %e,
                                    "reconciler: stamping a rebuilt tablet engine's layout \
                                     marker failed"
                                );
                                self.env.metrics().incr(Metric::CpEngineRebuildFailed);
                                return None;
                            }
                        }
                        tracing::warn!(
                            tablet = tablet.0,
                            "reconciler: rebuilt tablet engine from nothing after an open \
                             failure — Raft will repopulate it from the group"
                        );
                        self.env.metrics().incr(Metric::CpEngineRebuilt);
                        self.engines.insert(tablet, engine.clone());
                        Some(engine)
                    }
                    Err(e2) => {
                        tracing::warn!(
                            tablet = tablet.0,
                            %e2,
                            "reconciler: reopening tablet engine after destroy also failed"
                        );
                        self.env.metrics().incr(Metric::CpEngineRebuildFailed);
                        None
                    }
                }
            }
        }
    }

    /// This node's current [`LocalState`] — read-only, for a caller (or a
    /// test) that wants to observe convergence without reaching into the
    /// private `hosted` map.
    pub fn local_state(&self) -> &LocalState {
        &self.state
    }

    /// Opt every group this reconciler hosts **from now on** into quiescence
    /// (ADR 0044 phase-1 PR4 production wiring — data-plane groups only,
    /// fork G; the control plane's own `RaftNode` never calls the
    /// equivalent). Call once, right after construction and before the first
    /// [`tick`](Self::tick) — a tablet already in [`hosted`](Self::hosted_node)
    /// at the time this is called is unaffected (there is no production
    /// caller that hosts before opting in, so this is a non-issue in
    /// practice; tests that need it can enable quiescence per-node directly
    /// via [`RaftKvNode::enable_quiescence`] instead).
    pub fn enable_quiescence(&mut self, after: Duration) {
        self.quiesce_after = Some(after);
    }

    /// Opt every group this reconciler hosts **from now on** into the
    /// per-node heartbeat batcher (ADR 0044 phase 2, C-02 PR 2) — mints
    /// **one** [`HeartbeatBatcher`] for this reconciler's own `env` (so its
    /// two background tasks are spawned exactly once, shared by every
    /// group this reconciler hosts, mirroring
    /// [`enable_quiescence`](Self::enable_quiescence)'s own "opt in once,
    /// applies from here on" shape) at
    /// [`DEFAULT_HEARTBEAT_BATCH_INTERVAL`] (the fixed cadence matching
    /// every group's own `RaftCore::heartbeat_interval`, which nothing in
    /// this codebase overrides — see that constant's own doc). Call once,
    /// right after construction and before the first
    /// [`tick`](Self::tick) — a tablet already in
    /// [`hosted`](Self::hosted_node) at the time this is called is
    /// unaffected (no production caller hosts before opting in, so this is
    /// a non-issue in practice, exactly like `enable_quiescence`'s own
    /// doc). `animusd`'s `--heartbeat-batch` CLI flag calls this once at
    /// node start.
    pub fn enable_heartbeat_batching(&mut self) {
        self.heartbeat_batcher = Some(HeartbeatBatcher::new_with_features(
            self.env.clone(),
            DEFAULT_HEARTBEAT_BATCH_INTERVAL,
            self.env.metrics(),
            self.features.clone(),
        ));
    }

    /// Inject the node's control-fed feature-gate handle (ADR 0073 Phase 2,
    /// P2-B): every group this reconciler hosts **from now on** (and its
    /// heartbeat batcher, if one exists) gates its wire frames, snapshot
    /// images and proposals on `features`. Defaults to a floor handle, which
    /// behaves exactly as before. P2-C passes `RaftNode::features()` here
    /// (or the data-only node's mirror-fed handle) at node start, before the
    /// first [`tick`](Self::tick); already-hosted groups keep the handle
    /// they started with.
    pub fn set_cluster_features(&mut self, features: ClusterFeatures) {
        if let Some(b) = &self.heartbeat_batcher {
            b.set_features(features.clone());
        }
        self.features = features;
    }

    /// Opt every group this reconciler hosts **from now on** into the
    /// per-node shared WAL (C-05 PR 2, ADR 0028) — every subsequent
    /// [`host`](Self::host)/[`materialize_split_child`]
    /// (Self::materialize_split_child) call routes that group's own Raft
    /// log persistence through `shared` (tagged by tablet id) instead of
    /// `wal_file(tablet)`, and [`erase_tablet_files`]
    /// (Self::erase_tablet_files) forgets a torn-down tablet from `shared`
    /// instead of deleting a private file. Call once, right after
    /// construction and before the first [`tick`](Self::tick) — mirrors
    /// [`enable_heartbeat_batching`](Self::enable_heartbeat_batching)'s own
    /// "opt in once, applies from here on" shape exactly. The caller is
    /// responsible for having already `SharedWal::open`ed `shared` against
    /// the SAME file every subsequently-hosted group will persist into —
    /// this method only wires the already-open handle in, since opening it
    /// is an `async` node-start step this pure setter can't do.
    /// `animusd`'s `--shared-wal` CLI/`cluster_settings.shared_wal` config
    /// flag calls this once at node start.
    pub fn enable_shared_wal(&mut self, shared: Arc<SharedWal<KvCommand, KvState>>) {
        self.shared_wal = Some(shared);
    }

    /// Install the node's election-backpressure handles (ADR 0078): every
    /// group hosted from now on asks `backpressure`'s governor before a
    /// timer-driven campaign. Like [`enable_quiescence`](Self::enable_quiescence),
    /// call once at node start, before the first tick.
    pub fn set_election_backpressure(&mut self, backpressure: ElectionBackpressure) {
        self.backpressure = backpressure;
    }

    /// The start options every hosted group gets: this reconciler's batcher,
    /// shared WAL and feature-gate handle, plus the two per-call flags.
    fn hosted_options(
        &self,
        campaign_immediately: bool,
        skip_cluster_check: bool,
    ) -> HostedOptions<E> {
        HostedOptions {
            campaign_immediately,
            skip_cluster_check,
            heartbeat_batcher: self.heartbeat_batcher.clone(),
            shared_wal: self.shared_wal.clone(),
            features: self.features.clone(),
            backpressure: self.backpressure.clone(),
        }
    }

    /// The live `RaftKvNode` this reconciler hosts for `tablet`, if any.
    pub fn hosted_node(&self, tablet: TabletId) -> Option<&RaftKvNode<E, S>> {
        self.hosted.get(&tablet)
    }

    /// Whether `tablet`'s teardown is currently parked (see
    /// [`stopping`](Self::stopping)'s own doc) — its driver has been asked
    /// to shut down and hasn't yet confirmed [`RaftKvNode::is_stopped`], but
    /// this reconciler is no longer waiting inline on it. Read-only,
    /// primarily for tests; production code never branches on this (`plan`
    /// deriving its own gating from `LocalState::hosted` is what actually
    /// matters for correctness — see that field's doc).
    #[must_use]
    pub fn is_stopping(&self, tablet: TabletId) -> bool {
        self.stopping.contains_key(&tablet)
    }

    /// A future that resolves as soon as ANY currently-hosted tablet's own
    /// apply task observes a local `SplitTablet` fork (ADR 0058 Train 2 rung
    /// 4 layer 1) — the caller's own tick-trigger `select` (`animusd::
    /// tablet_host_reconciler_loop`) races this alongside its `metadata_watch`
    /// and periodic-fallback arms so a fork's every participant, not only its
    /// campaigning leader, materializes both children as soon as its OWN
    /// apply task observes the fork, instead of waiting out its own next
    /// scheduled tick.
    ///
    /// Cheap to rebuild every call (each hosted node's own signal is a plain
    /// `Arc`-backed atomic + waker — see [`RaftKvNode::fork_wake`]), so a
    /// caller reconstructs it fresh every loop iteration rather than caching
    /// it, which is what makes it automatically track this node's *current*
    /// hosted set (a tablet gained or lost between calls is simply included
    /// or excluded from the next race). Never resolves on its own while
    /// `hosted` is empty — the caller's `select!` always has its other arms
    /// (the metadata watch, the fallback sleep) to fall back on.
    ///
    /// A raised-but-unconsumed signal from a tablet reclaimed before this was
    /// next polled is simply dropped with the handle — harmless: the fact it
    /// would have announced (`pending_split()`) is durable and re-checked by
    /// every subsequent `plan` call regardless of whether this particular
    /// wake ever fired.
    pub async fn fork_wake(&self) {
        if self.hosted.is_empty() {
            // No hosted tablet can ever raise this signal right now — never
            // resolve on our own; the caller's other `select!` arms cover
            // this node.
            std::future::pending::<()>().await;
        } else {
            let waits: Vec<_> = self.hosted.values().map(RaftKvNode::fork_wake).collect();
            futures::future::select_all(waits).await;
        }
    }

    /// One reconcile tick (ADR 0031): snapshot the impure facts this node's
    /// own hosted groups + engine can answer, call [`plan`] exactly once, then
    /// execute the returned actions **in the fixed order `plan` emits them**
    /// (`Host` → `Reconfigure` → `Release`/`Reclaim`).
    ///
    /// The caller is responsible for the `last_applied() == 0` pre-recovery
    /// guard (a live control-plane `RaftNode` read this crate has no business
    /// taking, per [`plan`]'s own doc) — skip calling `tick` at all before
    /// replicated `Metadata` has recovered. **On THIS reconciler's very
    /// first tick only** (issue #722), also consults
    /// [`EngineFactory::local_tablets`] and folds the result into `plan`'s
    /// second fact source — see that method's and `plan`'s own docs for the
    /// full mechanism and why exactly one check is enough for this
    /// reconciler's whole lifetime.
    pub async fn tick(&mut self, view: &MetadataView) {
        // Reconciler group-driver-stop-timing fix: finish any parked
        // teardown whose driver has since stopped, and surface a
        // genuinely-stuck one — BEFORE `plan` runs, so a teardown that
        // completes here is already reflected in `state` this same tick
        // (see `sweep_stopping`'s own doc).
        self.sweep_stopping().await;

        // ADR 0075 section 3.4: remember this tick's region map so every group
        // hosted below (and the per-tick re-apply at the end) agrees on it.
        // Only cloned when it actually changed (it is empty on every
        // unlabelled cluster).
        if self.regions != view.regions {
            self.regions = view.regions.clone();
        }

        // ADR 0044 phase-1 PR4, fork H: proactively wake any hosted group
        // whose replica set intersects the failure detector's `down` set —
        // the TiKV-hibernate-regions lesson (a quiesced leader that dies
        // while dormant would otherwise stay cold until some client happens
        // to touch its tablet, a worse availability story than today).
        // `RaftKvNode::wake_bulk()` is a cheap, idempotent notify, safe to call
        // unconditionally on every hosted group, quiesced or not. It is the
        // one wake ADR 0079's awake-group admission may defer (a mass wake is
        // what the awake cap paces; a client write or peer message is not).
        for (&tablet, node) in &self.hosted {
            if let Some(t) = view.tablets.get(&tablet)
                && t.replicas.iter().any(|r| view.down.contains(r))
            {
                // ADR 0079 step 4 follow-up: a group whose known leader is
                // the Down node is leaderless and bypasses the awake cap; a
                // group with only a Down follower stays deferrable.
                if node.leader().is_some_and(|l| view.down.contains(&l)) {
                    node.wake_bulk_leader_lost();
                } else {
                    node.wake_bulk();
                }
            }
        }

        let facts = self.gather_facts(view).await;
        // Issue #722: the second fact source, gathered ONCE (see this
        // method's own doc) — every later tick passes an empty set, since a
        // local engine created after the first tick is always this
        // reconciler's own doing already, tracked in `LocalState`.
        let local_tablets = if self.local_engines_checked {
            BTreeSet::new()
        } else {
            self.local_engines_checked = true;
            self.factory.local_tablets().await
        };
        // ADR 0078 section 3: the remaining fresh-hosting budget this tick.
        self.refresh_settled();
        let host_budget = if self.host_unsettled_max == 0 {
            UNLIMITED_HOST_BUDGET
        } else {
            self.host_unsettled_max.saturating_sub(self.unsettled.len())
        };
        let (actions, next) = plan(
            view,
            &facts,
            &local_tablets,
            &self.state,
            self.base_id.clone(),
            host_budget,
        );
        let deferred = next.deferred_hosts;
        self.state = next;
        if deferred > 0 {
            self.env
                .metrics()
                .incr_by(Metric::CpHostWaveDeferred, deferred as u64);
        }

        for action in actions {
            match action {
                HostAction::Host {
                    tablet,
                    range,
                    initial_formation,
                } => {
                    self.host(view, tablet, range, initial_formation).await;
                    if self.hosted.contains_key(&tablet) {
                        // A freshly hosted group holds a ramp slot until it
                        // hears a leader or the settle timeout passes.
                        self.unsettled.insert(tablet, self.env.now());
                    }
                }
                HostAction::Reconfigure {
                    tablet,
                    desired,
                    down,
                } => {
                    if let Some(node) = self.hosted.get(&tablet) {
                        node.reconfigure_step(&desired, &down);
                    }
                }
                HostAction::Release { tablet } => {
                    self.teardown(tablet, true).await;
                }
                HostAction::Reclaim { tablet } => {
                    self.teardown(tablet, false).await;
                }
                HostAction::ProposeSplitFork {
                    tablet,
                    split_key,
                    children,
                } => {
                    if let Some(node) = self.hosted.get(&tablet) {
                        node.propose_split_tablet(split_key, children);
                    }
                }
                HostAction::MaterializeSplitChild {
                    parent,
                    child,
                    range,
                    drop_range,
                    bootstrap_voters,
                    campaign,
                } => {
                    self.materialize_split_child(
                        parent,
                        child,
                        range,
                        drop_range,
                        bootstrap_voters,
                        campaign,
                    )
                    .await;
                }
            }
        }

        // ADR 0050 rung 1: prune engine handles back to the hosted set — a
        // join candidate probed by `gather_facts` whose `Host` never fired
        // this tick (a gate deferred it) must not keep an open handle
        // parked here; the next tick that actually hosts it just re-opens.
        let hosted: BTreeSet<TabletId> = self.hosted.keys().copied().collect();
        self.engines.retain(|t, _| hosted.contains(t));

        // ADR 0075 section 3.4: (re-)apply the per-group timing profile to every
        // hosted group the view knows — a reconfigure that makes a group span a
        // second region (or leave one) flips its profile. Idempotent and free
        // when nothing changed (`RaftKvNode::set_timing_profile` compares first,
        // no RNG draw), and a no-op for every group on an unlabelled cluster.
        for (tablet, node) in &self.hosted {
            if let Some(t) = view.tablets.get(tablet) {
                node.set_timing_profile(self.timing_profile_for(&t.replicas));
            }
        }

        self.preferred_leader_step(view);

        self.ramp.store(HostingRamp {
            hosted: self.hosted.len(),
            deferred,
            unsettled: self.unsettled.len(),
        });
    }

    /// ADR 0075 section 3.3 / 3.6, the **preferred-leader step**: for every
    /// hosted tablet of a global table that **this node currently leads from a
    /// Region it must not lead from** (not the table's preferred Region, or the
    /// witness Region), hand the leadership to a non-`Down` voter of the
    /// preferred Region via the existing [`RaftKvNode::transfer_leadership`].
    ///
    /// Safety and anti-flap, in order:
    /// - **Only a real violation acts.** A leader already in the preferred
    ///   Region, an unlabelled node, a follower, and a tablet with no
    ///   preference all do nothing — in particular an idle correct group is
    ///   never poked, so this does not fight quiescence (ADR 0048): the only
    ///   thing that un-quiesces a group here is the one transfer that fixes a
    ///   violation (arming clears `quiesced`, which is local leader activity).
    /// - **Stability window**: the violation must hold continuously for
    ///   [`PREFERRED_LEADER_STABILITY_TIMEOUTS`] election timeouts (a leader
    ///   just elected during a failover or a healing partition is left alone
    ///   until it has proved stable).
    /// - **Per-group minimum interval**: at least
    ///   [`PREFERRED_LEADER_MIN_INTERVAL_TIMEOUTS`] election timeouts between
    ///   two armed transfers.
    /// - **Target**: a current *voter* in the preferred Region, not `Down`,
    ///   with the highest `peer_match` that is `>= commit_index` (the exact
    ///   threshold `RaftCore::transfer_leadership` arms at — the selector and
    ///   the actuator agree, so an arm refusal is a real race, not a systematic
    ///   disagreement; see the two-layer-gate lesson). The returned `bool` is
    ///   checked: a refusal bumps
    ///   [`Metric::CpPreferredLeaderTransferRejected`] and is retried next tick
    ///   *without* resetting the stability window.
    /// - **A witness-region leader is always transferred away.** If the
    ///   preferred Region has no eligible voter the fallback is the best
    ///   caught-up non-witness voter of any other Region.
    ///
    /// Idempotent and cheap when nothing is violated (a map lookup per hosted
    /// tablet), and a complete no-op when `view.preferred_leader` is empty.
    ///
    /// The same pass marks each hosted replica that sits in its table's witness
    /// Region ([`RaftKvNode::set_witness`]), which makes its replica-local
    /// eventual read decline (ADR 0075 section 3.6).
    fn preferred_leader_step(&mut self, view: &MetadataView) {
        let now = self.env.now();
        let me_region = self.regions.get(&self.base_id).cloned();
        let hosted: BTreeSet<TabletId> = self.hosted.keys().copied().collect();
        self.preference.retain(|t, _| hosted.contains(t));
        for (&tablet, node) in &self.hosted {
            let Some(pref) = view.preferred_leader.get(&tablet) else {
                self.preference.remove(&tablet);
                // Free when already false (a relaxed atomic compare).
                if node.is_witness() {
                    node.set_witness(false);
                }
                continue;
            };
            // ADR 0075 section 3.6: a replica in the witness Region never
            // serves a replica-local eventual read.
            let witness_here =
                me_region.as_deref().is_some() && pref.witness.as_deref() == me_region.as_deref();
            if node.is_witness() != witness_here {
                node.set_witness(witness_here);
            }
            let violated = node.is_leader()
                && me_region.as_ref().is_some_and(|r| {
                    *r != pref.region || pref.witness.as_deref() == Some(r.as_str())
                });
            let st = self.preference.entry(tablet).or_default();
            if !violated {
                st.violating_since = None;
                continue;
            }
            let timeout = node.election_timeout();
            let since = *st.violating_since.get_or_insert(now);
            let stable_for = Duration::from_nanos(now.0.saturating_sub(since.0));
            if stable_for < timeout * PREFERRED_LEADER_STABILITY_TIMEOUTS {
                continue;
            }
            if let Some(last) = st.last_transfer
                && Duration::from_nanos(now.0.saturating_sub(last.0))
                    < timeout * PREFERRED_LEADER_MIN_INTERVAL_TIMEOUTS
            {
                continue;
            }
            let commit = node.commit_index();
            let down = &view.down;
            let regions = &self.regions;
            // Best caught-up voter among those `in_region` admits.
            let pick = |admit: &dyn Fn(&str) -> bool| -> Option<NodeId> {
                node.config()
                    .into_iter()
                    .filter(|n| *n != self.base_id && !down.contains(n))
                    .filter(|n| {
                        regions.get(n).is_some_and(|r| {
                            admit(r) && pref.witness.as_deref() != Some(r.as_str())
                        })
                    })
                    .map(|n| (node.peer_match(&n), n))
                    .filter(|(m, _)| *m >= commit)
                    // Highest match first, then lowest id.
                    .min_by(|a, b| b.0.cmp(&a.0).then_with(|| a.1.cmp(&b.1)))
                    .map(|(_, n)| n)
            };
            let target = pick(&|r| r == pref.region).or_else(|| {
                (pref.witness.as_deref() == me_region.as_deref())
                    .then(|| pick(&|_| true))
                    .flatten()
            });
            let Some(target) = target else { continue };
            if node.transfer_leadership(target) {
                self.env.metrics().incr(Metric::CpPreferredLeaderTransfers);
                st.last_transfer = Some(now);
                st.violating_since = None;
            } else {
                self.env
                    .metrics()
                    .incr(Metric::CpPreferredLeaderTransferRejected);
            }
        }
    }

    /// Gather the [`TabletFacts`] [`plan`] needs: every currently-hosted
    /// tablet's live state (`is_leader`/`config_excludes_me`/`scope_range`),
    /// plus a `has_data` presence check for every not-yet-hosted candidate
    /// [`plan_join_host`] would place on this node — the one input `plan`
    /// can't gather itself (an async engine read).
    async fn gather_facts(&mut self, view: &MetadataView) -> BTreeMap<TabletId, TabletFacts> {
        let mut facts = BTreeMap::new();
        for (&tablet, node) in &self.hosted {
            let scope_range = node.scope_range();
            // Issue #1061: "this replica knows it was removed" is either its
            // own log-derived voter config no longer listing it, OR an
            // explicit removal notice from the leader
            // (`RaftKvNode::removed_by_leader`) — the only signal a replica
            // that fell behind the leader's compacted prefix, or sat out a
            // leadership change partitioned, can ever get. `plan` still
            // requires replicated `Metadata` to exclude this node too, and
            // still debounces over `RELEASE_CONFIRM_TICKS`.
            let config_excludes_me = Self::node_excludes_me(node, &self.base_id);
            // Issue #987 follow-up: consulted for EVERY hosted tablet,
            // never gated on whether THIS tick's `view` still shows an
            // `inplace_split` intent. The old gate (only call
            // `pending_split()` when the view names an in-flight split)
            // assumed the view and this replica's own local fork state
            // stay in lockstep — false the instant this replica's
            // reconciler tick lands outside the sub-second fork→cutover
            // window (ADR 0062 rung 5) and is handed a view that has
            // ALREADY retired the parent and published both children as
            // ordinary `Active` entries: the gate then never asked, so
            // `plan`'s phase 0.5 never saw this replica's own already-
            // durable fork and phase 1 hosted both children fresh with an
            // empty engine instead of materializing them from the parent's
            // — see `plan`'s own phase 0.5 doc for the full incident.
            // `pending_split()`'s own doc already states this point read is
            // "cheap (no scan ...) and safe to call every reconciler tick
            // on every hosted tablet, forked or not" — this fixes
            // `gather_facts` to actually match that documented contract
            // instead of second-guessing it with a view-shaped gate.
            let pending_split = node.pending_split().await;
            facts.insert(
                tablet,
                TabletFacts {
                    hosted: true,
                    is_leader: node.is_leader(),
                    config_excludes_me,
                    scope_range: Some(scope_range),
                    has_data: false,
                    pending_split,
                },
            );
        }
        let candidates: Vec<(TabletId, Tablet)> = view
            .tablets
            .iter()
            .filter(|(tablet, t)| {
                !self.state.hosted.contains(tablet)
                    && plan_join_host(self.base_id.clone(), &t.replicas, t.epoch).is_some()
            })
            .map(|(&tablet, t)| (tablet, t.clone()))
            .collect();
        for (tablet, t) in candidates {
            // ADR 0050 rung 1: the restart-upgrade signal is now two-step —
            // does this tablet's own engine exist on this node at all
            // (`probe`, cheap, no open), and if so, does it hold base rows
            // (the pre-existing `has_data` check, run against the tablet's
            // own private engine).
            let has_data = if self.factory.probe(tablet).await {
                match self.ensure_engine(tablet).await {
                    Some(engine) => {
                        let scope = StorageScope::new(t.range.clone());
                        // ADR 0041 §3: ask the **base**-kind scope. Base rows
                        // are the right signal for the reforming-vs-fresh-join
                        // question this answers: the other kinds only ever
                        // exist alongside base rows.
                        scope.with_kind(crate::KIND_BASE).has_data(&engine).await
                    }
                    None => false,
                }
            } else {
                false
            };
            facts.insert(
                tablet,
                TabletFacts {
                    has_data,
                    ..Default::default()
                },
            );
        }
        facts
    }

    /// Execute a [`HostAction::Host`]: stand up this node's member of
    /// `tablet`'s group, choosing the full voter config (`initial_formation`
    /// — a fresh tablet, or a restart with data already on disk) vs. a quiet
    /// non-voter joining an existing, already-led group (the others) —
    /// exactly `animusd::cp_join_host`'s decision. Synchronous within one
    /// tick (`start_hosted` only spawns the driver task and returns), so
    /// there is no in-flight "claimed but not yet registered" window to dedup
    /// against — unlike the old `minted`-claim-set loop, `self.hosted` is
    /// authoritative the instant this returns.
    ///
    /// Either early-return below leaves this tablet **not** in `self.hosted`
    /// (no live handle was ever created), so both call
    /// [`LocalState::release_unconfirmed_host`] to undo `plan`'s optimistic
    /// claim insert — otherwise the phase-1 gate
    /// (`!next.hosted.contains(&tablet)`) would treat the tablet as already
    /// hosted forever and `plan` would never re-emit `Host` for it.
    async fn host(
        &mut self,
        view: &MetadataView,
        tablet: TabletId,
        range: KeyRange,
        initial_formation: bool,
    ) {
        // Defense in depth (reconciler group-driver-stop-timing fix):
        // `plan`'s own claim-gating on `LocalState::hosted` already keeps a
        // parked-teardown tablet id from producing a `Host` action at all
        // (see `Reconciler::stopping`'s own doc), so this should be
        // unreachable in practice — but re-hosting a tablet whose old
        // driver is still winding down would race a live `RaftKvNode`
        // against `sweep_stopping`'s own eventual file erase for the exact
        // same tablet id, so this is a hard backstop, not an optimization:
        // skip and let the next tick retry once the old driver's teardown
        // has actually finished.
        if self.stopping.contains_key(&tablet) {
            tracing::warn!(
                tablet = tablet.0,
                "reconciler: refusing to host a tablet whose old driver is still \
                 stopping — retrying next tick"
            );
            // Deliberately leave `state` untouched (unlike the two ordinary
            // skip paths below): this tablet's claim is still legitimately
            // "mine, mid-teardown" (see `Reconciler::stopping`'s own doc) —
            // `release_unconfirmed_host` would wrongly say the opposite,
            // that this node never hosted it at all.
            return;
        }
        let Some(t) = view.tablets.get(&tablet) else {
            self.state.release_unconfirmed_host(tablet);
            return;
        };
        // ADR 0050 rung 1: open (or re-open) this tablet's own private
        // engine. A factory failure skips the host and releases the claim
        // (above); `plan` re-emits it next tick.
        let Some(engine) = self.ensure_engine(tablet).await else {
            self.state.release_unconfirmed_host(tablet);
            return;
        };
        let scope = StorageScope::new(range);
        let full: Vec<NodeId> = t.replicas.clone();
        let others: Vec<NodeId> = full
            .iter()
            .filter(|id| **id != self.base_id)
            .cloned()
            .collect();
        let config = if initial_formation { full } else { others };
        // ADR 0018 §2 amendment: cross-group MVCC ordering no longer needs a
        // version-floor seed here — `RaftKvNode::start_hosted` already
        // witnesses this group's HLC off its engine's own `latest_version()`
        // at construction (the tablet's private engine since ADR 0050 rung 1
        // — its own data is the only history a fresh group must out-version).
        let node = RaftKvNode::start_hosted_with_options(
            self.env.clone(),
            config,
            engine,
            scope,
            tablet.0,
            self.hosted_options(false, false),
        );
        // ADR 0044 phase-1 PR4 production wiring: opt every freshly-hosted
        // data-plane group into quiescence if this reconciler has been
        // configured to (see `enable_quiescence`'s doc).
        if let Some(after) = self.quiesce_after {
            node.enable_quiescence(after);
        }
        // ADR 0075 section 3.4: start the group on its region-derived timing
        // profile (`t.replicas` is the full voter+learner target set).
        node.set_timing_profile(self.timing_profile_for(&t.replicas));
        (self.on_host)(tablet, &node);
        self.hosted.insert(tablet, node);
    }

    /// Execute a [`HostAction::MaterializeSplitChild`] (ADR 0058 Train 2
    /// rung 3, Stage 3): clone+trim `parent`'s engine into `child`'s own
    /// namespace and bootstrap `child`'s local `RaftKvNode` with
    /// `bootstrap_voters` as its initial voter config.
    ///
    /// **Every fork participant materializes BOTH children, unconditionally
    /// — not just the one(s) it belongs to.** `bootstrap_voters` (the
    /// parent's own current voter set at the fork, captured once in
    /// `KvCommand::SplitTablet`'s apply — see `split.rs`'s module doc) is
    /// what each child's local group actually bootstraps with. Since ADR
    /// 0062 rung 4 this is no longer a superset of either child's own
    /// `replicas` — `SplitChild::replicas` IS the parent's own current
    /// replicas (never a disjoint, placement-chosen home), so
    /// `bootstrap_voters` and both children's target replica set coincide
    /// in the common case and there is nothing left to trim at fork time
    /// (see `split.rs`'s "No more learner union" doc for the accepted
    /// fork-D residual this leaves — an unrelated in-flight rebalance's own
    /// learner on the parent, self-healed by an ordinary post-cutover
    /// `Reconfigure` exactly like any other placement drift).
    ///
    /// **G4 crash-idempotency contract** (ADR 0058 Train 2 rung 3's own
    /// load-bearing detail): **three** commit points, checked and skipped
    /// independently on a re-run after a crash (or a genuine step failure)
    /// between any of them —
    /// 1. **The engine commit**: `EngineFactory::clone_engine`'s target
    ///    manifest replace (ADR 0058 rung 2's own commit-point contract —
    ///    "absent or complete, never torn"). Checked via
    ///    `EngineFactory::probe(child.id)` **before** ever calling
    ///    `clone_engine`: if the engine already exists, this replica already
    ///    committed the clone (with an earlier crash landing after it but
    ///    before the group started) — skip straight to re-opening it via
    ///    `ensure_engine`, never re-clone (a second clone against a
    ///    since-written-to target would be a correctness bug, not merely
    ///    wasted work).
    /// 2. **The trim commit**: `trim_split_child` dropping the sibling's own
    ///    BASE/LSI/FOOTPRINT range and the whole CHANGE/CURSOR scopes, and
    ///    writing its own durable completion marker
    ///    (`trim_marker::trim_marker_key`) as its last step. **`probe` alone
    ///    cannot distinguish "cloned and trimmed" from "cloned but trim
    ///    crashed or failed partway"** — those are different engine states,
    ///    and treating them as one used to leak the sibling's rows and the
    ///    parent's whole change log/cursors into the child permanently (a
    ///    fixed bug, see `trim_marker.rs`'s module doc for the full
    ///    account). The `already_cloned` branch below checks the trim
    ///    marker specifically, not `probe`, and re-runs `trim_split_child`
    ///    (safe: idempotent, and provably pre-group-start — see step 3)
    ///    whenever it is absent.
    /// 3. **The group commit**: successfully calling `RaftKvNode::
    ///    start_hosted` and registering the result in
    ///    [`hosted`](Self::hosted) — the SAME optimistic-claim-then-execute
    ///    discipline [`host`](Self::host) already uses for an ordinary
    ///    tablet (`plan` claims `child.id` into `LocalState::hosted`
    ///    BEFORE this method ever runs; a failure here calls
    ///    [`LocalState::release_unconfirmed_host`] to undo that claim, so
    ///    the NEXT tick's `plan` re-emits the identical action). No
    ///    separate "child group state" artifact needs writing: a brand-new
    ///    Raft group bootstraps fresh from its `all_nodes` config every
    ///    time regardless (empty log, first election) — the group's own
    ///    identity IS `self.hosted.contains(&child.id)`. **This step is
    ///    only ever reached after step 2's marker write succeeds**, which is
    ///    exactly what makes step 2's own re-run always safe: an absent
    ///    marker proves this replica's child group has never started and
    ///    therefore holds no committed state of its own that a re-trim could
    ///    clobber.
    ///
    /// A crash between steps 2 and 3 therefore re-runs exactly step 3 on
    /// retry; a crash between steps 1 and 2 re-runs exactly step 2 (which is
    /// itself idempotent, so re-running it from scratch or resuming it
    /// partway both converge to the same trimmed state); a crash before step
    /// 1 re-runs all three, deterministically, from the same
    /// `parent`/`child`/`range`/`bootstrap_voters` inputs every replica
    /// computes identically from the fork entry itself.
    ///
    /// **`campaign` (ADR 0058 Train 2 rung 4)**: `true` only for the replica
    /// that was the PARENT's own Raft leader at the moment it observed the
    /// fork (see [`HostAction::MaterializeSplitChild::campaign`]'s doc) —
    /// threaded straight to [`RaftKvNode::start_hosted_campaigning`] instead
    /// of the plain [`RaftKvNode::start_hosted`] every other replica (and
    /// every ordinary, non-split [`host`](Self::host) call) uses. Applies
    /// identically on both the fresh-clone and the G4 re-open branches
    /// below — the flag governs the group's own first election, not the
    /// engine materialization step it's independent of.
    async fn materialize_split_child(
        &mut self,
        parent: TabletId,
        child: SplitChild,
        range: KeyRange,
        drop_range: KeyRange,
        bootstrap_voters: BTreeSet<NodeId>,
        campaign: bool,
    ) {
        let Some(engine) = self
            .split_child_engine(parent, child.id, &range, &drop_range)
            .await
        else {
            // Every failure exit of `split_child_engine` undoes `plan`'s
            // optimistic claim identically.
            self.state.release_unconfirmed_host(child.id);
            self.state.split_forming.remove(&child.id);
            return;
        };
        self.engines.insert(child.id, engine.clone());
        let scope = StorageScope::new(range);
        let voters: Vec<NodeId> = bootstrap_voters.into_iter().collect();
        let profile = self.timing_profile_for(&voters);
        // ADR 0058 Train 2 rung 4: the parent-leader-at-fork replica
        // (`campaign`) campaigns for this child's leadership immediately
        // instead of waiting out a cold randomized election timeout — see
        // `start_hosted_campaigning`'s own doc for why this is safe.
        //
        // Issue #945: every split replica, campaigning or not, skips the
        // issue #900/#667 boot-time cluster check (see `DriveState::
        // skip_cluster_check`'s doc). They are all equally fresh by
        // construction: they come from this same `materialize_split_child`
        // call, for a brand new `TabletId` minted once, at the fork, from the
        // parent's own committed entry. Gating the skip on `campaign` alone
        // left every non-campaigning split replica's own `handle_request_vote`
        // refusing a real vote to the campaigning sibling until its own
        // cluster check resolved, silently degrading rung 4's "no added
        // latency" deterministic-first-leader optimization on every split.
        let node = RaftKvNode::start_hosted_with_options(
            self.env.clone(),
            voters,
            engine,
            scope,
            child.id.0,
            self.hosted_options(campaign, true),
        );
        if let Some(after) = self.quiesce_after {
            node.enable_quiescence(after);
        }
        // ADR 0075 section 3.4: a fork child inherits the parent's replicas
        // (`bootstrap_voters`), so it starts on the same profile; the per-tick
        // re-apply corrects it once the child's own row exists.
        node.set_timing_profile(profile);
        (self.on_host)(child.id, &node);
        self.hosted.insert(child.id, node);
    }

    /// The fallible half of [`materialize_split_child`](Self::materialize_split_child):
    /// steps 1 and 2 of its G4 sequencing (probe/resume or fresh clone, trim,
    /// flush, layout verify), returning the ready-to-host engine. Every
    /// failure returns `None` after its own log/metric; the caller does the
    /// one shared cleanup (`release_unconfirmed_host` + `split_forming`
    /// removal), so no exit here may touch that state.
    async fn split_child_engine(
        &mut self,
        parent: TabletId,
        child: TabletId,
        range: &KeyRange,
        drop_range: &KeyRange,
    ) -> Option<S> {
        // Issue #554, same shape as `ensure_engine`'s own doc: a `probe`
        // hit whose `open` then fails is treated as a lost/corrupt engine,
        // not a reason to keep retrying the same open forever. Unlike an
        // ordinary hosted tablet, this recovery is unconditionally simple
        // here — the child's own Raft group has never started (no WAL/
        // committed state of its own to lose), so destroying the corrupt
        // clone and falling through to an ordinary fresh re-clone from the
        // parent (below) is always correct: the parent's CURRENT engine
        // state is authoritative regardless of which attempt produced the
        // target, exactly like the G4 contract's own "crash before step 1"
        // case this re-enters.
        let source = if self.factory.probe(child).await {
            // G4 step 1 already committed on an earlier attempt (a crash
            // landed after the clone but before the group started) — never
            // re-clone. Recover the handle, then check the SEPARATE trim
            // completion marker (`trim_marker_present`) rather than trusting
            // `probe` alone as "fully trimmed": `probe` only proves the
            // engine-commit half of G4 (the clone), not the trim step that
            // must still run on top of it — see `trim_marker.rs`'s module
            // doc for the bug this closes.
            match self.factory.open(child).await {
                Ok(engine) => match trim_marker_present(&engine, child).await {
                    Ok(true) => SplitChildSource::Resume(engine),
                    Ok(false) => {
                        // Cloned, but trim never fully completed (a prior
                        // attempt either crashed between the clone and the
                        // trim, or the trim itself failed partway). Safe to
                        // just re-run trim here: the child's own Raft group
                        // can only ever start AFTER `trim_split_child`
                        // returns `Ok` (including its own marker write), so
                        // an absent marker proves this group has never run
                        // and holds no committed state of its own yet — see
                        // `trim_split_child`'s doc for why re-running its
                        // (idempotent) deletes is always safe.
                        if let Err(e) = trim_split_child(&engine, drop_range, child).await {
                            tracing::warn!(
                                child = child.0,
                                parent = parent.0,
                                %e,
                                "reconciler: re-trimming a split child resumed from an \
                                 already-cloned-but-untrimmed engine"
                            );
                            return None;
                        }
                        self.flush_isolated(child, &engine).await;
                        SplitChildSource::Resume(engine)
                    }
                    Err(e) => {
                        tracing::warn!(
                            child = child.0,
                            parent = parent.0,
                            %e,
                            "reconciler: reading a split child's trim-completion marker failed \
                             — treating the engine as lost, destroying and re-cloning fresh \
                             (issue #554's own recovery shape)"
                        );
                        self.env.metrics().incr(Metric::CpEngineOpenFailed);
                        self.factory.destroy(child).await;
                        SplitChildSource::Rebuild
                    }
                },
                Err(e) => {
                    tracing::warn!(
                        child = child.0,
                        parent = parent.0,
                        %e,
                        "reconciler: reopening a split child's already-cloned engine failed \
                         — treating as lost, destroying and re-cloning fresh (issue #554)"
                    );
                    self.env.metrics().incr(Metric::CpEngineOpenFailed);
                    self.factory.destroy(child).await;
                    SplitChildSource::Rebuild
                }
            }
        } else {
            SplitChildSource::Fresh
        };
        let engine = match source {
            SplitChildSource::Resume(engine) => engine,
            source @ (SplitChildSource::Fresh | SplitChildSource::Rebuild) => {
                // The parent is a currently-hosted tablet — reuse its own
                // already-open engine handle rather than asking the factory to
                // re-open the same on-disk prefix a second time (see
                // `EngineFactory::clone_engine`'s own doc for why that would be
                // unsafe for `LsmEngine`).
                // If `parent`'s own engine is already gone by the time this
                // runs (its `Reclaim` teardown — planned in the SAME `plan`
                // call, per phase 0.5's own doc — somehow already executed
                // first, or a genuinely corrupt/unopenable parent engine),
                // there is nothing left to clone from. `release_unconfirmed_
                // host`/`split_forming.remove` below undo `plan`'s optimistic
                // claim, so the NEXT `plan` call sees `child` neither in
                // `next.hosted` nor named by a still-hosted parent's
                // `pending_split` fact (the parent, if truly torn down, no
                // longer produces a fact at all) — it therefore falls through
                // to phase 1's ORDINARY `Host`, which hosts the child fresh
                // with an empty engine and lets it catch up via `InstallSnapshot`
                // from a peer that materialized correctly. This is the correct
                // fallback, not a data-loss path: `Host`'s own `initial_
                // formation`/needs-snapshot machinery is exactly what recovers
                // a legitimately-behind replica in every other case. Retrying
                // the same failing clone forever would be strictly worse.
                let Some(parent_engine) = self.ensure_engine(parent).await else {
                    tracing::warn!(
                        child = child.0,
                        parent = parent.0,
                        "reconciler: parent engine unavailable while materializing a split child — \
                         falling back to an ordinary fresh Host next tick rather than retrying"
                    );
                    return None;
                };
                // The child's own keep-set: its declared range within
                // BASE/LSI/FOOTPRINT (the sibling's own half of each is what
                // `clone_engine`'s whole-file assignment gets to skip linking
                // entirely — see that method's own doc), nothing of
                // CHANGE/CURSOR (a child is always born with an empty change
                // log — `trim_split_child`, below, still deletes those two
                // scopes unconditionally as a correctness backstop, not because
                // this keep-set could ever be wrong about them).
                let keep: Vec<(Vec<u8>, Option<Vec<u8>>)> =
                    [crate::KIND_BASE, crate::KIND_LSI, crate::KIND_FOOTPRINT]
                        .into_iter()
                        .map(|kind| {
                            StorageScope::new(range.clone())
                                .with_kind(kind)
                                .physical_bounds()
                        })
                        .collect();
                let engine = match self
                    .factory
                    .clone_engine(&parent_engine, child, &keep)
                    .await
                {
                    Ok(engine) => engine,
                    Err(e) => {
                        tracing::warn!(
                            child = child.0,
                            parent = parent.0,
                            %e,
                            "reconciler: cloning a split child's engine"
                        );
                        return None;
                    }
                };
                if let Err(e) = trim_split_child(&engine, drop_range, child).await {
                    tracing::warn!(
                        child = child.0,
                        parent = parent.0,
                        %e,
                        "reconciler: trimming a freshly cloned split child"
                    );
                    return None;
                }
                self.flush_isolated(child, &engine).await;
                if matches!(source, SplitChildSource::Rebuild) {
                    tracing::warn!(
                        child = child.0,
                        parent = parent.0,
                        "reconciler: rebuilt a split child's engine from a fresh clone after its \
                         earlier clone was found lost"
                    );
                    self.env.metrics().incr(Metric::CpEngineRebuilt);
                }
                engine
            }
        };
        // ADR 0073 Phase 0 layer 4: by here trim completed (marker batch, or
        // the resume branch's marker check), and the trim batch carries this
        // child's own layout marker — verify (never stamp, never destroy) so
        // an engine trimmed by a build that did not write one is refused
        // rather than hosted unstamped.
        if let Err(e) = layout::verify(&engine, child.0).await {
            tracing::error!(
                child = child.0,
                parent = parent.0,
                %e,
                "reconciler: refusing to host a split child whose engine layout marker is \
                 missing/unsupported — engine left untouched"
            );
            return None;
        }
        Some(engine)
    }

    /// Execute a [`HostAction::Release`]/[`HostAction::Reclaim`]: unregister
    /// from the caller's routing registry first, shut the driver down and
    /// wait **briefly** (at most [`RECLAIM_STOP_GRACE`], the common case —
    /// see that constant's own doc) for it to actually stop (never touch
    /// data under a live driver), then **delete the tablet's own engine
    /// files** (ADR 0050 rung 1 — both actions reduce to the identical
    /// deletion since the engine is private, so whole-engine deletion is the
    /// erase either way — there is no behavioral fork left to take a `kind`
    /// parameter for) and its WAL file, and only then confirm the teardown
    /// to [`LocalState`] and drop the local handle.
    ///
    /// **The reconciler group-driver-stop-timing fix.** Before this, a
    /// driver that took longer than `RECLAIM_STOP_TIMEOUT` (10s) to stop
    /// made THIS method itself block inline for up to that whole 10s —
    /// **once per `tick()` call**, because on timeout the old code
    /// re-registered the handle via `on_host` and left `state`/`hosted`
    /// untouched, so `plan` re-emitted the identical `Reclaim`/`Release`
    /// action on the very next tick and this method paid the same 10s wait
    /// all over again. `Reconciler::tick` runs every planned action
    /// serially in one `.await` chain (ADR 0031's own "the decision is
    /// pure, the execution is sequential" shape), so one slow-to-stop
    /// tablet's driver starved every OTHER action that tick — hosting a
    /// split child, a `Reconfigure`, a `ProposeSplitFork` — and, since the
    /// next tick just re-planned and re-blocked on the SAME tablet, kept
    /// starving them indefinitely. See `docs/lessons/code-patterns/` for the
    /// general lesson this shipped with.
    ///
    /// The fix: wait only the short [`RECLAIM_STOP_GRACE`], and if the
    /// driver still hasn't stopped by then, **park** it in
    /// [`stopping`](Self::stopping) and return — never re-register it via
    /// `on_host` (a halted driver can never serve again; the tablet is
    /// either gone from `Metadata` entirely or this node is no longer a
    /// replica, so there is nothing to route to it for). `state`/`hosted`
    /// stay exactly as before (the claim in `LocalState::hosted` is neither
    /// cleared nor re-confirmed), so `plan` keeps re-emitting the identical
    /// action every tick — but THIS method now recognizes that and turns
    /// into a fast no-op for an already-parked tablet (see the early check
    /// below) instead of re-running the zombie-claim path against a still-
    /// live (if halted) driver, which would erase its files out from under
    /// it. [`sweep_stopping`](Self::sweep_stopping), called once at the top
    /// of every [`tick`](Self::tick) before [`plan`] runs, is what actually
    /// finishes a parked teardown once its driver's `is_stopped()` goes
    /// true, and what surfaces a genuinely-stuck one via the
    /// `RECLAIM_STOP_TIMEOUT` warning/metric.
    ///
    /// `self.hosted.remove(&tablet)` returning `None` (and `tablet` not
    /// already in [`stopping`](Self::stopping)) means a **zombie claim**:
    /// [`LocalState::hosted`] (or a caller's stale `plan` input) names a
    /// tablet with no live handle here, and nothing else ever populates
    /// `self.hosted` — so there is no driver to shut down and nothing to
    /// wait on. Best-effort cleanup still runs (a previous `host()` attempt
    /// may have left partial engine/WAL files on disk before failing to
    /// establish a handle) and the claim is confirmed torn down
    /// immediately, so `plan` stops re-emitting a teardown action that could
    /// otherwise never make progress.
    async fn teardown(&mut self, tablet: TabletId, release: bool) {
        // Already parked from an earlier tick's timed-out wait: `plan` will
        // keep re-emitting the identical `Reclaim`/`Release` for this
        // tablet every tick until `sweep_stopping` confirms it torn down
        // (see this method's own doc) — a no-op here, not a re-run of
        // either path below, is exactly what that re-emission needs. Firing
        // the zombie-claim path here would erase files out from under a
        // driver that may still be flushing; firing the normal path would
        // double-call `on_teardown`/`shutdown` on state already moved into
        // `self.stopping`.
        if self.stopping.contains_key(&tablet) {
            return;
        }
        // A planned `Release` was decided from facts gathered at the start of
        // this tick. Re-check the live replica before touching anything: if
        // it is a member again (re-added as voter or learner since), the
        // release is stale — keep it hosted and forget the confirmation
        // count (destructive-step recheck; see `finish_teardown`).
        if release
            && self
                .hosted
                .get(&tablet)
                .is_some_and(|node| !Self::node_excludes_me(node, &self.base_id))
        {
            tracing::info!(
                tablet = tablet.0,
                "reconciler: skipping a planned release — this node is a member of the \
                 group again (voter or learner)"
            );
            self.state.pending_release.remove(&tablet);
            return;
        }
        let Some(node) = self.hosted.remove(&tablet) else {
            tracing::warn!(
                tablet = tablet.0,
                "reconciler: tearing down a tablet with no live handle (zombie claim)"
            );
            (self.on_teardown)(tablet);
            // No live driver ever existed for this claim, so there is
            // nothing that could still be polling `recv_stream(tablet.0)` —
            // safe to close immediately (ADR 0026, 2026-09-28 amendment).
            // See this method's own doc for the general close-only-after-
            // confirmed-stopped rule this still satisfies (vacuously here).
            self.env.close_stream(tablet.0);
            self.erase_tablet_files(tablet).await;
            self.state.confirm_torn_down(tablet);
            return;
        };
        (self.on_teardown)(tablet);
        node.shutdown();
        let deadline = self.env.now().saturating_add(RECLAIM_STOP_GRACE);
        while !node.is_stopped() {
            if self.env.now() >= deadline {
                // Park it — never re-register via `on_host` (see this
                // method's own doc: a halted driver must never serve
                // again), and leave `state`/`hosted` untouched so `plan`
                // keeps re-emitting this same action (which the check at
                // the top of this method turns into a no-op) until
                // `sweep_stopping` confirms the teardown complete. The
                // stream stays OPEN while parked — see `sweep_stopping`'s
                // own close-on-confirm site, and this method's own doc's
                // "close only after `is_stopped()`" rule (the driver is not
                // yet confirmed stopped here, so it may still be polling).
                self.stopping.insert(
                    tablet,
                    StoppingNode {
                        node,
                        halted_at: self.env.now(),
                        release,
                        keep_files: false,
                        warned: false,
                    },
                );
                return;
            }
            self.env.sleep(RECLAIM_STOP_POLL).await;
        }

        // `is_stopped()` just returned true: the driver has genuinely
        // stopped polling `recv_stream(tablet.0)`, so it is now safe to
        // retire that stream (ADR 0026, 2026-09-28 amendment) — a peer that
        // keeps addressing this tablet during the teardown grace window (a
        // stale routing entry, an in-flight reconfigure) has its frames
        // dropped-and-counted instead of queuing forever. Closing any
        // earlier — while the driver might still be polling — would race
        // `recv_stream`'s own unconditional reopen (see `Network::
        // close_stream`'s doc) and silently undo the close.
        self.env.close_stream(tablet.0);
        self.finish_teardown(tablet, node, release).await;
    }

    /// Whether `node`'s own live Raft state says this node is out of the
    /// group — [`replica_excluded`] over its accessors.
    fn node_excludes_me(node: &RaftKvNode<E, S>, me: &NodeId) -> bool {
        replica_excluded(
            me,
            &node.config(),
            &node.learners(),
            node.removed_by_leader(),
        )
    }

    /// The erase tail shared by [`teardown`](Self::teardown) and
    /// [`sweep_stopping`](Self::sweep_stopping), run once the driver has
    /// stopped. **For a `Release`, the destructive step re-checks live
    /// state first**: the planned release was decided from facts gathered
    /// at tick start, and the tablet leader — whose own view can still list
    /// this node — may have added or promoted it since (the release-vs-
    /// promote race: erasing a replica the leader has just made a voter
    /// re-hosts it empty, and the issue #900 boot check then refuses it
    /// forever, leaving the group a voter short). A replica that is a
    /// member (voter or learner) again keeps its files: the claim is
    /// cleared with no erase, so the next tick's `Host` re-adopts the
    /// intact disk (its WAL replays non-empty, so no boot-time cluster
    /// check runs). A `Reclaim` (dropped table) erases unconditionally.
    async fn finish_teardown(&mut self, tablet: TabletId, node: RaftKvNode<E, S>, release: bool) {
        if release && !Self::node_excludes_me(&node, &self.base_id) {
            tracing::warn!(
                tablet = tablet.0,
                "reconciler: a planned release found this node a member of the group again \
                 after its driver stopped — keeping the files and re-adopting the replica"
            );
            drop(node);
            self.engines.remove(&tablet);
            self.state.confirm_torn_down(tablet);
            return;
        }
        // ADR 0050 rung 1: a tablet's engine is private, so teardown reduces
        // to deleting its files whole — instant, real space reclaim, no
        // `merge_tombstone` sweep (the shared-engine sibling-sparing bound
        // this used to need died with the shared engine, Train B rung 7).
        drop(node);
        self.erase_tablet_files(tablet).await;
        self.state.confirm_torn_down(tablet);
    }

    /// Sweep [`stopping`](Self::stopping): finish any parked teardown whose
    /// driver has since actually stopped, and surface (once) any that has
    /// now sat parked past [`RECLAIM_STOP_TIMEOUT`]. Called once, at the
    /// very start of every [`tick`](Self::tick), **before** [`plan`] runs —
    /// so a teardown that finishes here is already reflected in `state`
    /// (via [`LocalState::confirm_torn_down`]) by the time `plan` reads it
    /// this same tick, exactly as if it had finished inline the old way.
    ///
    /// This is a plain poll, not a wait: each parked tablet is checked once
    /// and this returns immediately either way — the whole point of parking
    /// is that nothing here ever blocks `tick()` on a slow driver again.
    async fn sweep_stopping(&mut self) {
        let due: Vec<TabletId> = self.stopping.keys().copied().collect();
        for tablet in due {
            let stopped = self
                .stopping
                .get(&tablet)
                .is_some_and(|s| s.node.is_stopped());
            if stopped {
                let stopping = self
                    .stopping
                    .remove(&tablet)
                    .expect("just observed in the map above");
                // Mirrors `teardown`'s own stopped-driver tail exactly (ADR
                // 0050 rung 1: whole-engine deletion; ADR 0026's 2026-09-28
                // amendment for the stream close — `is_stopped()` just
                // confirmed true, so nothing can still be polling
                // `recv_stream(tablet.0)`).
                self.env.close_stream(tablet.0);
                if stopping.keep_files {
                    drop(stopping.node);
                    self.engines.remove(&tablet);
                    self.state.confirm_torn_down(tablet);
                    continue;
                }
                self.finish_teardown(tablet, stopping.node, stopping.release)
                    .await;
                continue;
            }
            let now = self.env.now();
            let should_warn = self.stopping.get(&tablet).is_some_and(|s| {
                !s.warned
                    && now.0.saturating_sub(s.halted_at.0) >= RECLAIM_STOP_TIMEOUT.as_nanos() as u64
            });
            if should_warn {
                tracing::warn!(
                    tablet = tablet.0,
                    "reconciler: group driver did not stop in time"
                );
                self.env.metrics().incr(Metric::CpReconcilerStopTimeout);
                if let Some(s) = self.stopping.get_mut(&tablet) {
                    s.warned = true;
                }
            }
        }
    }

    /// Delete `tablet`'s own engine files (ADR 0050 rung 1 — the engine is
    /// private, so whole-engine deletion is the erase) and its WAL file.
    /// Shared by both [`teardown`](Self::teardown) paths: the normal
    /// stopped-driver path and the zombie-claim path, which has no driver to
    /// wait on but may still need to clean up files a failed `host()` left
    /// behind. Both `factory.destroy`/`env.remove` are documented
    /// idempotent/tolerant of nothing existing, so this is safe to call even
    /// when no files were ever written.
    async fn erase_tablet_files(&mut self, tablet: TabletId) {
        self.engines.remove(&tablet);
        self.factory.destroy(tablet).await;
        // C-05 PR 2 (ADR 0028): a shared-WAL tablet has no private WAL file
        // to remove — `forget` drops its bytes from the coordinator's cache
        // and rewrites the shared file without them at once, so this
        // tablet's own bytes are reclaimed immediately rather than waiting
        // on some other still-hosted tablet's next ordinary compaction.
        if let Some(shared) = &self.shared_wal {
            if let Err(e) = shared.forget(&self.env, SHARED_WAL, tablet).await {
                tracing::warn!(
                    ?e,
                    tablet = tablet.0,
                    "reconciler: forgetting the tablet from the shared WAL"
                );
            }
        } else if let Err(e) = self.env.remove(&wal_file(tablet.0)).await {
            tracing::warn!(
                ?e,
                tablet = tablet.0,
                "reconciler: removing the tablet's WAL"
            );
        }
    }
}

impl<E: Env, S: StorageEngine + 'static> Reconciler<E, S> {
    /// ADR 0077 phase 2 (issue #1273): force-new-configuration recovery of one
    /// tablet group on this node. See the ADR amendment for the design; in
    /// short:
    ///
    /// 1. **Plan** (always; read-only): the survivor's recorded configuration,
    ///    term and log extent, from the live WAL state.
    /// 2. With `req.acknowledged`: refuse unless the control plane's failure
    ///    detector already shows a **majority of the tablet's replicas down**
    ///    (a healthy group must never be rewritten), **stop only this group**
    ///    (the stop half of `teardown`: unregister, `shutdown`, wait for
    ///    `is_stopped`, close the stream; never an erase), rewrite its WAL
    ///    through [`animus_control::recover`] (per-group file or the shared
    ///    WAL's tagged append), then clear the claim so the next `tick`
    ///    re-hosts it from the rewritten WAL like any restart.
    ///
    /// Runs on the reconciler's own loop task, so no `tick` interleaves: the
    /// ADR's "recovering mark" is the loop's own serialization. A crash at any
    /// point leaves either the original WAL or the finished rewrite (the
    /// rewrite is idempotent), so no mark needs to survive a restart.
    ///
    /// The control plane's replica set is corrected by the caller **after**
    /// this returns (ADR section 9: WAL first, then `CasTabletReplicas`).
    ///
    /// # Errors
    /// A human-readable refusal; nothing was written unless the message says
    /// otherwise.
    pub async fn force_new_configuration(
        &mut self,
        view: &MetadataView,
        req: &TabletRecoveryRequestArgs,
    ) -> Result<TabletRecoveryReport, String> {
        use animus_control::recover::{self, DataLossAcknowledged};

        let tablet = req.tablet;
        let Some(t) = view.tablets.get(&tablet) else {
            return Err(format!("tablet {} is not in the tablet map", tablet.0));
        };
        if !t.replicas.contains(&self.base_id) {
            return Err(format!(
                "this node ({}) is not a replica of tablet {} (replicas {:?}); \
                 run the recovery on the surviving replica's node",
                self.base_id, tablet.0, t.replicas
            ));
        }
        if self.stopping.contains_key(&tablet) {
            return Err(format!(
                "tablet {}'s group is still stopping; retry shortly",
                tablet.0
            ));
        }
        let replicas = t.replicas.clone();
        let wal_name = wal_file(tablet.0);
        let shared = self.shared_wal.clone();
        let target = |wal: &Option<Arc<SharedWal<KvCommand, KvState>>>| match wal {
            Some(w) => TargetOwned::Shared(Arc::clone(w)),
            None => TargetOwned::File(wal_name.clone()),
        };
        let owned = target(&shared);
        let wal_target = owned.as_target(tablet);

        let live_node = self.hosted.get(&tablet);
        let commit_index = live_node.map(RaftKvNode::commit_index);
        let in_doubt_txns: Vec<crate::txn::TxnId> = live_node
            .map(|n| n.pending_txns().into_keys().collect())
            .unwrap_or_default();

        let plan = recover::plan_target::<E, KvCommand, KvState>(&self.env, &wal_target, &replicas)
            .await
            .map_err(|e| e.to_string())?;
        if !req.acknowledged {
            return Ok(TabletRecoveryReport {
                plan,
                applied: false,
                backup_file: None,
                commit_index,
                in_doubt_txns,
            });
        }
        if plan.already_single_voter {
            // A re-run after an interrupted recovery: the WAL step is done,
            // so there is nothing to stop or write (the caller's control
            // plane step still runs).
            return Ok(TabletRecoveryReport {
                plan,
                applied: true,
                backup_file: None,
                commit_index,
                in_doubt_txns,
            });
        }
        // The guard reads the group's own recorded voters (the survivor's
        // WAL), not `Metadata`'s replica list: the control plane's repair pass
        // may already have swapped the dead replicas for live ones, which
        // says nothing about whether the *Raft group* can still commit.
        let voters = &plan.old_voters;
        let live = voters.iter().filter(|r| !view.down.contains(*r)).count();
        let majority = voters.len() / 2 + 1;
        if live >= majority {
            return Err(format!(
                "tablet {} still has a live majority of its voters per the failure \
                 detector ({live} of {} voters up, majority {majority}); recovery refused \
                 because it would discard writes a healthy group can commit",
                tablet.0,
                voters.len()
            ));
        }
        if let Some(expected) = req.expect_last_log_index
            && plan.last_log_index != expected
        {
            return Err(format!(
                "the survivor's log now ends at {} but the plan you reviewed ended at {expected}; \
                 re-plan before acknowledging",
                plan.last_log_index
            ));
        }

        // Stop only this group (no erase). A group that is not hosted (its
        // host failed, or it was never started on this boot) has nothing to
        // stop.
        if let Some(node) = self.hosted.remove(&tablet) {
            (self.on_teardown)(tablet);
            node.shutdown();
            let deadline = self.env.now().saturating_add(RECLAIM_STOP_TIMEOUT);
            while !node.is_stopped() {
                if self.env.now() >= deadline {
                    // Park it so a later sweep clears the claim without an
                    // erase; nothing has been written.
                    self.stopping.insert(
                        tablet,
                        StoppingNode {
                            node,
                            halted_at: self.env.now(),
                            release: false,
                            keep_files: true,
                            warned: false,
                        },
                    );
                    return Err(format!(
                        "tablet {}'s group did not stop within {RECLAIM_STOP_TIMEOUT:?}; \
                         nothing was written, retry",
                        tablet.0
                    ));
                }
                self.env.sleep(RECLAIM_STOP_POLL).await;
            }
            self.env.close_stream(tablet.0);
            drop(node);
            self.engines.remove(&tablet);
        }

        // The group is stopped: re-plan from its final WAL state and apply.
        let ack = DataLossAcknowledged::acknowledging_that_unseen_writes_are_lost_and_other_voters_must_be_wiped();
        let result = async {
            let fresh =
                recover::plan_target::<E, KvCommand, KvState>(&self.env, &wal_target, &replicas)
                    .await?;
            if let Some(expected) = req.expect_last_log_index
                && fresh.last_log_index != expected
            {
                return Err(recover::ForceConfigError::PlanChanged);
            }
            recover::apply_target::<E, KvCommand, KvState>(
                &self.env,
                &wal_target,
                &replicas,
                &fresh,
                ack,
            )
            .await
        }
        .await;
        // Whatever happened, the claim is cleared so the next tick re-hosts
        // the group from its WAL (rewritten, or untouched on a failure).
        self.state.confirm_torn_down(tablet);
        match result {
            Ok(outcome) => Ok(TabletRecoveryReport {
                plan: outcome.plan,
                applied: true,
                backup_file: outcome.backup_file,
                commit_index,
                in_doubt_txns,
            }),
            Err(e) => Err(format!(
                "tablet {} recovery failed after stopping the group ({e}); the group \
                 re-hosts from its unchanged WAL",
                tablet.0
            )),
        }
    }
}

/// The arguments of [`Reconciler::force_new_configuration`] (a
/// [`TabletRecoveryRequest`] without its reply channel).
#[derive(Debug, Clone)]
pub struct TabletRecoveryRequestArgs {
    /// The tablet group to recover.
    pub tablet: TabletId,
    /// See [`TabletRecoveryRequest::acknowledged`].
    pub acknowledged: bool,
    /// See [`TabletRecoveryRequest::expect_last_log_index`].
    pub expect_last_log_index: Option<u64>,
}

/// An owned handle on the WAL a recovery addresses, so a borrowed
/// [`animus_control::recover::WalTarget`] can be built from it.
enum TargetOwned {
    File(String),
    Shared(Arc<SharedWal<KvCommand, KvState>>),
}

impl TargetOwned {
    fn as_target(
        &self,
        tablet: TabletId,
    ) -> animus_control::recover::WalTarget<'_, KvCommand, KvState> {
        match self {
            Self::File(f) => animus_control::recover::WalTarget::File(f),
            Self::Shared(wal) => animus_control::recover::WalTarget::Shared {
                wal,
                file: SHARED_WAL,
                tablet,
            },
        }
    }
}

/// Refuses to start if this node's own data directory already holds a WAL
/// layout other than the one `shared_wal` selects (ADR 0028's
/// layout-mismatch amendment, C-05 PR 2 follow-up) — a directory LISTING
/// only (`Env::list`), no file opened, called once from `animusd`'s
/// node-start path **before** `SharedWal::open` and before any tablet's own
/// `RaftKvNode::start_*`/`drive()` recovery runs.
///
/// The shared file ([`crate::SHARED_WAL`]) and the per-tablet files
/// (`{WAL}.{stream}`, [`crate::wal_file`]) live at disjoint names on the same
/// data directory (`animus_control::shared_wal`'s module doc, "Layout-
/// mismatch (flag-flip) safety") — nothing on disk is corrupted by a flag
/// flip. What a *silent* flip would do is worse than a corrupted file: the
/// layout not selected is simply never read, so a node started with the
/// flag flipped against an existing data dir would recover every hosted
/// tablet's `RaftCore` as if it had never persisted anything — a genuine
/// **data-loss and Raft-safety hazard** (a durably-empty recovered WAL is
/// indistinguishable, to everything downstream, from a legitimate first
/// boot), not merely a "start from empty" convenience. Refused here,
/// loudly, before that recovery can happen at all.
///
/// A node whose data directory holds NEITHER layout yet (a genuinely fresh
/// `--dir`) always passes — there is nothing to conflict with.
///
/// **Since C-05 PR 3 (the default-flip cutover), `shared_wal: true` is what
/// every caller gets with no flag/config field at all** — the practical
/// effect is that a pre-cutover data directory (written under the
/// per-group layout, before this cutover shipped) now hits the first
/// branch below on a plain upgrade with no other change, and its error
/// message says so explicitly: pass `--no-shared-wal` to keep starting
/// against that directory's existing layout. The reverse branch's own
/// message symmetrically says to *omit* `--no-shared-wal` (never to pass
/// `--shared-wal`, which is a no-op restating the now-default value, not a
/// fix for anything).
pub async fn check_wal_layout<E: Env>(env: &E, shared_wal: bool) -> std::io::Result<()> {
    let files = env.list().await?;
    let has_shared = files.iter().any(|f| f == SHARED_WAL);
    let has_per_group = files.iter().any(|f| is_per_group_wal_file(f));
    if shared_wal && has_per_group {
        return Err(std::io::Error::other(format!(
            "--shared-wal is set (the default since ADR 0028's C-05 PR 3 \
             cutover), but this node's data directory already holds \
             per-group WAL file(s) ({WAL}.<stream>) written under the \
             per-group layout (--shared-wal off). Refusing to start: \
             switching WAL layouts on an existing data directory would \
             silently discard this node's persisted Raft state for every \
             hosted tablet. Start against a fresh data directory, or pass \
             --no-shared-wal to keep using the existing per-group layout."
        )));
    }
    if !shared_wal && has_shared {
        return Err(std::io::Error::other(format!(
            "--no-shared-wal is set, but this node's data directory already \
             holds the shared WAL file ({SHARED_WAL}) written under the \
             shared layout (--shared-wal on, the default since ADR 0028's \
             C-05 PR 3 cutover). Refusing to start: switching WAL layouts \
             on an existing data directory would silently discard this \
             node's persisted Raft state for every hosted tablet. Start \
             against a fresh data directory, or omit --no-shared-wal to \
             keep using the existing shared layout."
        )));
    }
    Ok(())
}

/// A per-tablet WAL filename (`{WAL}.<stream>`, [`wal_file`]) under the
/// per-group layout — distinguished from [`SHARED_WAL`] (`{WAL}.shared`,
/// not all-digits) by its suffix being non-empty and entirely ASCII digits.
fn is_per_group_wal_file(name: &str) -> bool {
    name.strip_prefix(&format!("{WAL}."))
        .is_some_and(|suffix| !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()))
}

#[cfg(test)]
mod wal_layout_tests {
    use animus_env::{Disk, nid};
    use animus_sim::{SimEnv, Simulator};
    use futures::executor::block_on;

    use super::check_wal_layout;
    use crate::{SHARED_WAL, wal_file};

    fn env(seed: u64) -> SimEnv {
        Simulator::new(seed).env(nid(0))
    }

    #[test]
    fn a_fresh_data_dir_passes_either_way() {
        let e = env(0x5741_4c00);
        block_on(async {
            assert!(check_wal_layout(&e, false).await.is_ok());
            assert!(check_wal_layout(&e, true).await.is_ok());
        });
    }

    #[test]
    fn per_group_files_present_and_shared_wal_requested_is_refused() {
        // Post-cutover (C-05 PR 3), `shared_wal: true` is the DEFAULT an
        // operator gets with no flag at all — this is the case an existing,
        // pre-cutover per-group data directory hits on a plain upgrade, so
        // the message must tell the operator to pass `--no-shared-wal`
        // (there is no longer an "omit the flag" fix, since omitting it now
        // means the opposite of what it used to).
        let e = env(0x5741_4c01);
        block_on(async {
            e.append(&wal_file(1), b"x").await.unwrap();
            e.sync(&wal_file(1)).await.unwrap();
            assert!(check_wal_layout(&e, false).await.is_ok());
            let err = check_wal_layout(&e, true).await.unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("--shared-wal"));
            assert!(msg.contains("per-group WAL file"));
            assert!(msg.contains("Refusing to start"));
            assert!(msg.contains("persisted Raft state"));
            assert!(
                msg.contains("--no-shared-wal"),
                "post-cutover message must tell the operator to pass \
                 --no-shared-wal, not to omit a flag that's now on by \
                 default: {msg}"
            );
        });
    }

    #[test]
    fn shared_wal_file_present_and_per_group_requested_is_refused() {
        // The reverse direction: `--no-shared-wal` explicitly passed against
        // a data directory already written under the shared layout. The fix
        // here is to OMIT `--no-shared-wal` (shared is already the default),
        // not to pass `--shared-wal` (that flag still exists as a no-op
        // restating the default, but naming it as "the fix" would suggest
        // it does something `--no-shared-wal`'s mere absence doesn't).
        let e = env(0x5741_4c02);
        block_on(async {
            e.append(SHARED_WAL, b"x").await.unwrap();
            e.sync(SHARED_WAL).await.unwrap();
            assert!(check_wal_layout(&e, true).await.is_ok());
            let err = check_wal_layout(&e, false).await.unwrap_err();
            let msg = err.to_string();
            assert!(msg.contains("--shared-wal"));
            assert!(msg.contains("shared WAL file"));
            assert!(msg.contains("Refusing to start"));
            assert!(msg.contains("persisted Raft state"));
            assert!(
                msg.contains("omit --no-shared-wal"),
                "post-cutover message must tell the operator to omit \
                 --no-shared-wal (shared is already the default), not to \
                 pass --shared-wal: {msg}"
            );
        });
    }

    #[test]
    fn several_per_group_files_still_refuse_shared_wal() {
        let e = env(0x5741_4c03);
        block_on(async {
            for stream in [1_u64, 2, 42] {
                e.append(&wal_file(stream), b"x").await.unwrap();
                e.sync(&wal_file(stream)).await.unwrap();
            }
            assert!(check_wal_layout(&e, true).await.is_err());
        });
    }
}

/// **In-place split materialization's trim step** (ADR 0058 Train 2 rung 3,
/// Stage 3): given `engine` — a fresh, untrimmed clone of the parent's full
/// data (via [`EngineFactory::clone_engine`]) — delete exactly what ADR
/// 0050's own copy-kinds rule says a split child must NOT inherit:
///
/// - `drop_range` (the SIBLING's own declared range) out of the
///   BASE/LSI/FOOTPRINT scopes — leaving exactly this child's own range in
///   each, the "full clone then trim" shape the design's G2 fork resolves
///   to (rejecting a range-filtered clone).
/// - The WHOLE CHANGE and CURSOR scopes, unconditionally, regardless of
///   range — children are born with EMPTY change logs (ADR 0046 principle
///   3, "no consumer offset ever crosses a split"), the identical rule the
///   copy-based workflow's own `SeedBatch`/copy-kinds filter enforces,
///   reused here verbatim at a different mechanism (a local delete instead
///   of a filtered ship).
///
/// Each `delete_range` call needs its own strictly-increasing version (the
/// engine's `put`-like monotonic contract, not `merge`'s per-key LWW) —
/// `version` starts one above the clone's own inherited `latest_version()`
/// and is bumped before every subsequent call.
///
/// **Idempotent, and writes a durable completion marker as its own LAST
/// step** (`trim_marker::trim_marker_key(child.0)`, issue's own G4 fixup —
/// see `trim_marker.rs`'s module doc for the full account of the bug this
/// closes). Every `delete_range` call above is itself idempotent (deleting
/// an already-deleted range is a no-op tombstone re-write at a fresh,
/// strictly-greater version), so re-running this whole function against an
/// engine some earlier attempt already partially or fully trimmed is always
/// safe — which is exactly what `materialize_split_child`'s `already_cloned`
/// resume branch now does whenever it finds the marker absent, instead of
/// trusting a bare `EngineFactory::probe` hit as "fully trimmed."
async fn trim_split_child<S: StorageEngine>(
    engine: &S,
    drop_range: &KeyRange,
    child: TabletId,
) -> Result<(), String> {
    let mut version = engine.latest_version().wrapping_add(1);
    for &kind in &[crate::KIND_BASE, crate::KIND_LSI, crate::KIND_FOOTPRINT] {
        let scope = StorageScope::new(drop_range.clone()).with_kind(kind);
        let (start, end) = scope.physical_bounds();
        let end = end.expect(
            "a kind scope's own physical upper bound is always finite (F2b) — see \
             StorageScope::physical_bounds' doc",
        );
        if start < end {
            engine
                .delete_range(&start, &end, version)
                .await
                .map_err(|e| e.to_string())?;
            version = version.wrapping_add(1);
        }
    }
    for &kind in &[crate::KIND_CHANGE, crate::KIND_CURSOR] {
        let scope = StorageScope::new(KeyRange::whole()).with_kind(kind);
        let (start, end) = scope.physical_bounds();
        let end = end.expect(
            "a kind scope's own physical upper bound is always finite (F2b) — see \
             StorageScope::physical_bounds' doc",
        );
        engine
            .delete_range(&start, &end, version)
            .await
            .map_err(|e| e.to_string())?;
        version = version.wrapping_add(1);
    }
    // The completion marker itself — written last, and only once every
    // delete_range above has already succeeded. `materialize_split_child`'s
    // resume branch treats its absence as proof that no attempt has ever
    // reached this point, so re-running the whole function is always safe
    // (see this function's own doc and `trim_marker.rs`'s module doc).
    //
    // ADR 0073 Phase 0 layer 4: the child's OWN layout marker rides in the
    // same write batch (one WAL record, atomic), so trim completion implies a
    // layout marker. The cloned engine may or may not carry the parent's
    // marker (`clone_engine` links only SSTables overlapping
    // BASE/LSI/FOOTPRINT ranges) and if it does it names the parent's tablet
    // id, so it is never relied on.
    let batch = layout::add_stamp(
        WriteBatch::new(version).put(trim_marker_key(child.0), Vec::new()),
        child.0,
    );
    engine.write_batch(batch).await.map_err(|e| e.to_string())
}

/// Has `child`'s own [`trim_split_child`] fully completed on `engine`
/// (including its own durable completion marker)? See `trim_split_child`'s
/// and `trim_marker.rs`'s docs for why this — not a bare
/// [`EngineFactory::probe`] hit — is the resume signal
/// `materialize_split_child` needs.
async fn trim_marker_present<S: StorageEngine>(
    engine: &S,
    child: TabletId,
) -> Result<bool, String> {
    engine
        .get(&trim_marker_key(child.0))
        .await
        .map(|v| v.is_some())
        .map_err(|e| e.to_string())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn base() -> NodeId {
        nid(300)
    }

    fn tablet(id: u64, start: &[u8], end: Option<&[u8]>, replicas: Vec<NodeId>) -> Tablet {
        Tablet::new(
            TabletId(id),
            KeyRange::new(start.to_vec(), end.map(<[u8]>::to_vec)),
            replicas,
        )
    }

    fn tablet_for_table(
        id: u64,
        table: &str,
        start: &[u8],
        end: Option<&[u8]>,
        replicas: Vec<NodeId>,
    ) -> Tablet {
        Tablet::new_for_table(
            TabletId(id),
            table,
            KeyRange::new(start.to_vec(), end.map(<[u8]>::to_vec)),
            replicas,
        )
    }

    fn view(tablets: impl IntoIterator<Item = (u64, Tablet)>) -> MetadataView {
        MetadataView {
            tablets: tablets
                .into_iter()
                .map(|(id, t)| (TabletId(id), t))
                .collect(),
            ..Default::default()
        }
    }

    /// Issue #1190: a view built from a shared `Metadata` copies nothing,
    /// and clones of the view keep sharing it; mutation is copy-on-write.
    #[test]
    fn tablet_map_shares_the_metadata_arc() {
        let mut meta = animus_control::Metadata::default();
        meta.tablets
            .insert(TabletId(1), tablet(1, b"", None, vec![base()]));
        let meta = Arc::new(meta);
        let a = TabletMap::from_metadata(Arc::clone(&meta));
        let mut b = a.clone();
        assert!(a.ptr_eq(&b), "a clone shares the allocation");
        assert_eq!(Arc::strong_count(&meta), 3);
        assert_eq!(a.len(), 1);
        b.clear();
        assert!(!a.ptr_eq(&b), "mutation un-shares (copy-on-write)");
        assert_eq!(a.len(), 1, "the original is untouched");
    }

    // === Parity ports of animusd::topology's tests =========================

    #[test]
    fn join_host_skips_a_non_replica() {
        assert_eq!(
            plan_join_host(base(), &[nid(301), nid(302)], Epoch::INITIAL),
            None
        );
    }

    #[test]
    fn join_host_forms_a_fresh_tablet_whole_or_split_child_the_same_way() {
        assert_eq!(
            plan_join_host(base(), &[base()], Epoch::INITIAL),
            Some(JoinHostPlan {
                initial_formation: true
            })
        );
    }

    #[test]
    fn join_host_joins_an_existing_group_as_non_voter() {
        assert_eq!(
            plan_join_host(base(), &[base()], Epoch::INITIAL.next()),
            Some(JoinHostPlan {
                initial_formation: false
            })
        );
    }

    #[test]
    fn reclaims_a_hosted_tablet_absent_from_the_map() {
        let tablets: BTreeMap<TabletId, Tablet> =
            [(TabletId(1), tablet(1, b"", None, vec![base()]))]
                .into_iter()
                .collect();
        let hosted: BTreeSet<TabletId> = [TabletId(1), TabletId(2)].into_iter().collect();
        assert_eq!(tablets_to_reclaim(&hosted, &tablets), vec![TabletId(2)]);
    }

    #[test]
    fn does_not_reclaim_a_still_present_tablet() {
        let tablets: BTreeMap<TabletId, Tablet> = [
            (TabletId(1), tablet(1, b"", None, vec![base()])),
            (TabletId(2), tablet(2, b"", None, vec![base()])),
        ]
        .into_iter()
        .collect();
        let hosted: BTreeSet<TabletId> = [TabletId(1), TabletId(2)].into_iter().collect();
        assert_eq!(
            tablets_to_reclaim(&hosted, &tablets),
            Vec::<TabletId>::new()
        );
    }

    #[test]
    fn reclaim_over_empty_hosted_set_is_empty() {
        let tablets: BTreeMap<TabletId, Tablet> = BTreeMap::new();
        assert_eq!(
            tablets_to_reclaim(&BTreeSet::new(), &tablets),
            Vec::<TabletId>::new()
        );
    }

    #[test]
    fn release_over_empty_hosted_set_is_empty() {
        let tablets: BTreeMap<TabletId, Tablet> =
            [(TabletId(1), tablet(1, b"", None, vec![base()]))]
                .into_iter()
                .collect();
        assert_eq!(
            tablets_to_release(&BTreeSet::new(), &tablets, base()),
            Vec::<TabletId>::new()
        );
    }

    #[test]
    fn does_not_release_a_tablet_this_node_is_still_a_replica_of() {
        let tablets: BTreeMap<TabletId, Tablet> = [(
            TabletId(1),
            tablet(1, b"", None, vec![base(), nid(301), nid(302)]),
        )]
        .into_iter()
        .collect();
        let hosted: BTreeSet<TabletId> = [TabletId(1)].into_iter().collect();
        assert_eq!(
            tablets_to_release(&hosted, &tablets, base()),
            Vec::<TabletId>::new()
        );
    }

    #[test]
    fn releases_a_hosted_present_tablet_this_node_is_no_longer_a_replica_of() {
        let tablets: BTreeMap<TabletId, Tablet> = [(
            TabletId(1),
            tablet(1, b"", None, vec![nid(301), nid(302), nid(303)]),
        )]
        .into_iter()
        .collect();
        let hosted: BTreeSet<TabletId> = [TabletId(1)].into_iter().collect();
        assert_eq!(
            tablets_to_release(&hosted, &tablets, base()),
            vec![TabletId(1)]
        );
    }

    #[test]
    fn does_not_release_a_hosted_tablet_that_is_absent() {
        let tablets: BTreeMap<TabletId, Tablet> = BTreeMap::new();
        let hosted: BTreeSet<TabletId> = [TabletId(1)].into_iter().collect();
        assert_eq!(
            tablets_to_release(&hosted, &tablets, base()),
            Vec::<TabletId>::new()
        );
    }

    #[test]
    fn reclaim_and_release_are_mutually_exclusive_port() {
        let tablets: BTreeMap<TabletId, Tablet> = [
            (TabletId(1), tablet(1, b"", None, vec![base(), nid(301)])),
            (TabletId(2), tablet(2, b"", None, vec![nid(301), nid(302)])),
        ]
        .into_iter()
        .collect();
        let hosted: BTreeSet<TabletId> = [TabletId(1), TabletId(2), TabletId(3)]
            .into_iter()
            .collect();

        let reclaim = tablets_to_reclaim(&hosted, &tablets);
        let release = tablets_to_release(&hosted, &tablets, base());

        assert_eq!(reclaim, vec![TabletId(3)]);
        assert_eq!(release, vec![TabletId(2)]);
        assert!(reclaim.iter().all(|t| !release.contains(t)));
    }

    // === plan(): reclaim/release mutual exclusion on arbitrary input =======

    #[test]
    fn plan_reclaim_and_release_are_mutually_exclusive_on_any_input() {
        let v = view([
            (1, tablet(1, b"", None, vec![base(), nid(301)])), // still a replica -> neither
            (2, tablet(2, b"", None, vec![nid(301), nid(302)])), // present, moved off -> release
                                                               // tablet 3 absent entirely -> reclaim
        ]);
        let state = LocalState {
            hosted: [TabletId(1), TabletId(2), TabletId(3)]
                .into_iter()
                .collect(),
            ..Default::default()
        };
        let facts: BTreeMap<TabletId, TabletFacts> = [(
            TabletId(2),
            TabletFacts {
                hosted: true,
                config_excludes_me: true,
                ..Default::default()
            },
        )]
        .into_iter()
        .collect();

        // Drive to RELEASE_CONFIRM_TICKS to force the release action too.
        let mut last = (Vec::new(), state);
        for _ in 0..RELEASE_CONFIRM_TICKS {
            last = plan(
                &v,
                &facts,
                &BTreeSet::new(),
                &last.1,
                base(),
                UNLIMITED_HOST_BUDGET,
            );
        }
        let (actions, _next) = last;

        let reclaimed: Vec<TabletId> = actions
            .iter()
            .filter_map(|a| match a {
                HostAction::Reclaim { tablet } => Some(*tablet),
                _ => None,
            })
            .collect();
        let released: Vec<TabletId> = actions
            .iter()
            .filter_map(|a| match a {
                HostAction::Release { tablet, .. } => Some(*tablet),
                _ => None,
            })
            .collect();
        assert_eq!(reclaimed, vec![TabletId(3)]);
        assert_eq!(released, vec![TabletId(2)]);
        assert!(reclaimed.iter().all(|t| !released.contains(t)));
    }

    // === plan(): idempotence on a fully converged state =====================

    #[test]
    fn plan_on_a_converged_state_emits_no_actions_and_state_is_unchanged() {
        let v = view([(
            1,
            tablet_for_table(1, "t", b"", None, vec![base(), nid(301), nid(302)]),
        )]);
        let mut state = LocalState::default();
        state.hosted.insert(TabletId(1));
        let facts: BTreeMap<TabletId, TabletFacts> = [(
            TabletId(1),
            TabletFacts {
                hosted: true,
                is_leader: false, // exclude Reconfigure noise: see its own test below.
                config_excludes_me: false,
                scope_range: Some(KeyRange::new(b"".to_vec(), None)),
                has_data: false,
                ..Default::default()
            },
        )]
        .into_iter()
        .collect();

        let (actions, next) = plan(
            &v,
            &facts,
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(actions, Vec::new());
        assert_eq!(next, state);
    }

    // DELETED (ADR 0050 Train B rung 7): the NarrowScope/ProposeSeal planner
    // semantics tests died with the variants (ranges are immutable; the
    // copy-based split hosts children fresh and retires parents whole).

    #[test]
    fn plan_does_not_narrow_when_ranges_already_match() {
        let v = view([(1, tablet_for_table(1, "t", b"a", Some(b"m"), vec![base()]))]);
        let mut state = LocalState::default();
        state.hosted.insert(TabletId(1));
        let facts: BTreeMap<TabletId, TabletFacts> = [(
            TabletId(1),
            TabletFacts {
                hosted: true,
                scope_range: Some(KeyRange::new(b"a".to_vec(), Some(b"m".to_vec()))),
                ..Default::default()
            },
        )]
        .into_iter()
        .collect();

        let (actions, _next) = plan(
            &v,
            &facts,
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(actions, Vec::new());
    }

    // === plan(): Host semantics ==============================================

    #[test]
    fn plan_hosts_a_fresh_replica_tablet_at_most_once() {
        let v = view([(1, tablet_for_table(1, "t", b"", None, vec![base()]))]);
        let state = LocalState::default();

        let (actions, next) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            actions,
            vec![HostAction::Host {
                tablet: TabletId(1),
                range: KeyRange::whole(),
                initial_formation: true,
            }]
        );
        assert!(next.hosted.contains(&TabletId(1)));

        // A second call with the tablet now in `hosted` (and no facts,
        // meaning not-yet-actually-registered) must not re-plan a Host.
        let (actions2, _next2) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &next,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(actions2, Vec::new());
    }

    #[test]
    fn plan_joins_an_existing_group_as_non_voter() {
        let mut t = tablet_for_table(1, "t", b"", None, vec![base()]);
        t.epoch = Epoch::INITIAL.next();
        let v = view([(1, t)]);
        let state = LocalState::default();
        let (actions, _next) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            actions,
            vec![HostAction::Host {
                tablet: TabletId(1),
                range: KeyRange::whole(),
                initial_formation: false,
            }]
        );
    }

    #[test]
    fn plan_upgrades_a_restart_to_initial_formation_via_has_data() {
        // Bumped epoch (looks like "join as spare"), but this node already
        // has data on disk for the tablet — the restart case.
        let mut t = tablet_for_table(1, "t", b"", None, vec![base()]);
        t.epoch = Epoch::INITIAL.next();
        let v = view([(1, t)]);
        let state = LocalState::default();
        let facts: BTreeMap<TabletId, TabletFacts> = [(
            TabletId(1),
            TabletFacts {
                has_data: true,
                ..Default::default()
            },
        )]
        .into_iter()
        .collect();

        let (actions, _next) = plan(
            &v,
            &facts,
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            actions,
            vec![HostAction::Host {
                tablet: TabletId(1),
                range: KeyRange::whole(),
                initial_formation: true,
            }]
        );
    }

    #[test]
    fn plan_does_not_host_a_non_replica_tablet() {
        let v = view([(1, tablet(1, b"", None, vec![nid(301), nid(302)]))]);
        let state = LocalState::default();
        let (actions, next) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(actions, Vec::new());
        assert!(next.hosted.is_empty());
    }

    // === plan(): Reconfigure semantics =======================================

    #[test]
    fn plan_reconfigures_only_tablets_this_node_leads_carrying_the_down_set() {
        let mut v = view([
            (1, tablet(1, b"", None, vec![base(), nid(301)])),
            (2, tablet(2, b"", None, vec![base(), nid(302)])),
        ]);
        v.down.insert(nid(302));
        let state = LocalState {
            hosted: [TabletId(1), TabletId(2)].into_iter().collect(),
            ..Default::default()
        };
        let facts: BTreeMap<TabletId, TabletFacts> = [
            (
                TabletId(1),
                TabletFacts {
                    hosted: true,
                    is_leader: true,
                    ..Default::default()
                },
            ),
            (
                TabletId(2),
                TabletFacts {
                    hosted: true,
                    is_leader: false,
                    ..Default::default()
                },
            ),
        ]
        .into_iter()
        .collect();

        let (actions, _next) = plan(
            &v,
            &facts,
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            actions,
            vec![HostAction::Reconfigure {
                tablet: TabletId(1),
                desired: [base(), nid(301)].into_iter().collect(),
                down: [302].into_iter().map(nid).collect(),
            }]
        );
    }

    #[test]
    fn plan_does_not_reconfigure_when_not_hosted_even_if_is_leader_is_set() {
        // Defensive: a facts entry claiming leadership without `hosted` must
        // never drive a Reconfigure (an impossible-but-guarded input shape).
        let v = view([(1, tablet(1, b"", None, vec![base()]))]);
        let state = LocalState::default();
        let facts: BTreeMap<TabletId, TabletFacts> = [(
            TabletId(1),
            TabletFacts {
                hosted: false,
                is_leader: true,
                ..Default::default()
            },
        )]
        .into_iter()
        .collect();
        let (actions, _next) = plan(
            &v,
            &facts,
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert!(
            !actions
                .iter()
                .any(|a| matches!(a, HostAction::Reconfigure { .. }))
        );
    }

    // === plan(): Release dampener semantics ==================================

    fn released_tablet_setup() -> (MetadataView, LocalState, BTreeMap<TabletId, TabletFacts>) {
        let v = view([(1, tablet(1, b"", None, vec![nid(301), nid(302)]))]); // base() moved off
        let mut state = LocalState::default();
        state.hosted.insert(TabletId(1));
        let facts: BTreeMap<TabletId, TabletFacts> = [(
            TabletId(1),
            TabletFacts {
                hosted: true,
                config_excludes_me: true,
                ..Default::default()
            },
        )]
        .into_iter()
        .collect();
        (v, state, facts)
    }

    #[test]
    fn release_requires_exactly_release_confirm_ticks_consecutive_qualifying_plans() {
        let (v, state, facts) = released_tablet_setup();

        let mut cur = state;
        for tick in 1..RELEASE_CONFIRM_TICKS {
            let (actions, next) = plan(
                &v,
                &facts,
                &BTreeSet::new(),
                &cur,
                base(),
                UNLIMITED_HOST_BUDGET,
            );
            assert_eq!(
                actions,
                Vec::new(),
                "tick {tick} of {RELEASE_CONFIRM_TICKS} must not release yet"
            );
            // Still hosted (release action never fired) and still tracked.
            assert!(next.hosted.contains(&TabletId(1)));
            assert_eq!(
                next.pending_release.get(&TabletId(1)).map(|(_, t)| *t),
                Some(tick)
            );
            cur = next;
        }

        let (actions, next) = plan(
            &v,
            &facts,
            &BTreeSet::new(),
            &cur,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            actions,
            vec![HostAction::Release {
                tablet: TabletId(1),
            }]
        );
        // The dampener entry is cleared once confirmed (mirrors the real
        // loop's `pending.remove` right before teardown); `hosted` is left
        // untouched until the caller confirms the teardown succeeded.
        assert!(!next.pending_release.contains_key(&TabletId(1)));
        assert!(next.hosted.contains(&TabletId(1)));
    }

    #[test]
    fn an_epoch_bump_mid_count_resets_the_release_dampener() {
        let (v, state, facts) = released_tablet_setup();

        let (_actions, next1) = plan(
            &v,
            &facts,
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            next1.pending_release.get(&TabletId(1)).map(|(_, t)| *t),
            Some(1)
        );

        // Epoch bumps (e.g. a re-add elsewhere then dropped again) between
        // ticks — same replica set, different epoch.
        let mut bumped = v.clone();
        let t = bumped.tablets.get_mut(&TabletId(1)).expect("tablet");
        t.epoch = t.epoch.next();

        let (_actions, next2) = plan(
            &bumped,
            &facts,
            &BTreeSet::new(),
            &next1,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            next2.pending_release.get(&TabletId(1)).map(|(_, t)| *t),
            Some(1),
            "an epoch change must restart the confirm count, not advance it"
        );
    }

    #[test]
    fn a_re_add_cancels_a_pending_release() {
        let (v, state, facts) = released_tablet_setup();

        let (_actions, next1) = plan(
            &v,
            &facts,
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert!(next1.pending_release.contains_key(&TabletId(1)));

        // The tablet's replica set gains base() back (a re-add).
        let mut readded = v;
        readded
            .tablets
            .get_mut(&TabletId(1))
            .expect("tablet")
            .replicas = vec![base(), nid(301), nid(302)];

        let (actions, next2) = plan(
            &readded,
            &facts,
            &BTreeSet::new(),
            &next1,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert!(
            !next2.pending_release.contains_key(&TabletId(1)),
            "a re-add must cancel the pending release"
        );
        assert!(
            actions.is_empty()
                || !actions
                    .iter()
                    .any(|a| matches!(a, HostAction::Release { .. }))
        );
    }

    #[test]
    fn release_condition_resets_when_not_yet_excluded_by_own_durable_config() {
        // Present, moved off in Metadata — but this node's own durable Raft
        // config has not caught up yet (still lists itself), or there is no
        // local handle at all. Must never advance the confirm counter.
        let v = view([(1, tablet(1, b"", None, vec![nid(301), nid(302)]))]);
        let mut state = LocalState::default();
        state.hosted.insert(TabletId(1));

        // No facts entry at all: `hosted` fact is false -> "not excluded".
        let (actions, next) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(actions, Vec::new());
        assert!(!next.pending_release.contains_key(&TabletId(1)));

        // A handle exists, but its own config still lists this node.
        let facts: BTreeMap<TabletId, TabletFacts> = [(
            TabletId(1),
            TabletFacts {
                hosted: true,
                config_excludes_me: false,
                ..Default::default()
            },
        )]
        .into_iter()
        .collect();
        let (actions, next) = plan(
            &v,
            &facts,
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(actions, Vec::new());
        assert!(!next.pending_release.contains_key(&TabletId(1)));
    }

    // === LocalState::confirm_torn_down =======================================

    #[test]
    fn confirm_torn_down_removes_hosted_and_pending_release_entries() {
        let mut state = LocalState::default();
        state.hosted.insert(TabletId(1));
        state
            .pending_release
            .insert(TabletId(1), (Epoch::INITIAL, 2));

        state.confirm_torn_down(TabletId(1));

        assert!(!state.hosted.contains(&TabletId(1)));
        assert!(!state.pending_release.contains_key(&TabletId(1)));
    }

    // === replica_excluded (the release predicate) ===========================

    fn ids(v: &[u64]) -> BTreeSet<NodeId> {
        v.iter().copied().map(animus_env::nid).collect()
    }

    /// A voter is never excluded, and neither is a **learner** (`config()` is
    /// voters only, so testing it alone used to release every mid-catch-up
    /// learner — the release-vs-promote race).
    #[test]
    fn a_learner_or_a_voter_is_not_planned_for_release() {
        let me = animus_env::nid(7);
        assert!(
            !replica_excluded(&me, &ids(&[7, 8]), &ids(&[]), false),
            "voter"
        );
        assert!(
            !replica_excluded(&me, &ids(&[8, 9]), &ids(&[7]), false),
            "learner: not in config(), but a member"
        );
        // And through `plan`: a hosted learner's fact is `config_excludes_me:
        // false`, so even at an unchanged epoch for many ticks it is never
        // released.
        let facts: BTreeMap<TabletId, TabletFacts> = [(
            TabletId(1),
            TabletFacts {
                hosted: true,
                config_excludes_me: replica_excluded(&me, &ids(&[8, 9]), &ids(&[7]), false),
                ..Default::default()
            },
        )]
        .into_iter()
        .collect();
        let mut state = LocalState::default();
        state.hosted.insert(TabletId(1));
        let mut tablet = Tablet::new_for_table(
            TabletId(1),
            "t",
            KeyRange::whole(),
            vec![animus_env::nid(8), animus_env::nid(9)],
        );
        tablet.epoch = Epoch(5);
        let v = MetadataView {
            tablets: [(TabletId(1), tablet)].into_iter().collect(),
            ..Default::default()
        };
        for tick in 0..(RELEASE_CONFIRM_TICKS as usize * 3) {
            let (actions, next) = plan(
                &v,
                &facts,
                &BTreeSet::new(),
                &state,
                me.clone(),
                UNLIMITED_HOST_BUDGET,
            );
            assert!(
                !actions
                    .iter()
                    .any(|a| matches!(a, HostAction::Release { .. })),
                "tick {tick}: a learner must never be released"
            );
            state = next;
        }
    }

    /// A voter re-added after the plan (the live recheck's input) flips the
    /// predicate back to "member"; only an actually-removed node — or an
    /// explicit removal notice — is excluded.
    #[test]
    fn replica_excluded_only_when_out_of_the_group_or_notified() {
        let me = animus_env::nid(7);
        assert!(
            replica_excluded(&me, &ids(&[8, 9]), &ids(&[]), false),
            "removed"
        );
        assert!(
            !replica_excluded(&me, &ids(&[7, 8, 9]), &ids(&[]), false),
            "re-added as a voter after the plan"
        );
        assert!(
            replica_excluded(&me, &ids(&[7, 8]), &ids(&[]), true),
            "the leader's removal notice wins"
        );
    }

    // === LocalState::release_unconfirmed_host ===============================

    #[test]
    fn release_unconfirmed_host_drops_the_claim_so_plan_re_emits_host() {
        // Mirrors `plan`'s own phase-1 insert: a fresh tablet is claimed
        // optimistically, before any executor has actually stood it up.
        let v = view([(1, tablet(1, b"", None, vec![base()]))]);
        let (actions, next) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &LocalState::default(),
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert!(matches!(actions[0], HostAction::Host { tablet, .. } if tablet == TabletId(1)));
        assert!(next.hosted.contains(&TabletId(1)));

        // The executor's `host()` failed to establish a live handle (an
        // `EngineFactory::open` I/O error) and releases the claim.
        let mut released = next;
        released.release_unconfirmed_host(TabletId(1));
        assert!(!released.hosted.contains(&TabletId(1)));

        // The next `plan` call must genuinely re-emit `Host` — the whole
        // point of releasing the claim — not silently swallow it forever
        // (the bug this method exists to close).
        let (actions2, _next2) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &released,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            actions2,
            vec![HostAction::Host {
                tablet: TabletId(1),
                range: KeyRange::whole(),
                initial_formation: true,
            }],
            "plan must re-emit Host once the failed claim is released"
        );
    }

    // === Reconciler::teardown: the zombie-claim backstop =====================
    //
    // `LocalState::hosted` naming a tablet with no live handle in
    // `Reconciler::hosted` is, by construction, otherwise unreachable through
    // the public `tick()` API today (`host()` itself now releases an
    // unconfirmed claim on failure via `release_unconfirmed_host` above) — so
    // this exercises the defensive backstop directly via crate-private field
    // access, the same way `lib.rs`'s `pr5_orphan_and_resurrection_tests`
    // builds a scenario the public API cannot express.

    #[test]
    fn teardown_clears_a_zombie_claim_with_no_live_handle() {
        let sim = animus_sim::Simulator::new(0x2A11_0C0D_u64);
        let env = sim.env(base());
        let mut reconciler: Reconciler<animus_sim::SimEnv, MemoryEngine> = Reconciler::new(
            env,
            MemoryTabletEngines::new(),
            base(),
            |_t, _n| {},
            |_t| {},
        );
        // Simulate the only way this shape can arise: a claim recorded with
        // no corresponding entry in `self.hosted` (the live-handle map).
        reconciler.state.hosted.insert(TabletId(1));
        reconciler
            .state
            .pending_release
            .insert(TabletId(1), (Epoch::INITIAL, 2));

        futures::executor::block_on(reconciler.teardown(TabletId(1), false));

        assert!(
            !reconciler.local_state().hosted.contains(&TabletId(1)),
            "a zombie claim must be confirmed torn down, not re-planned forever"
        );
        assert!(
            !reconciler
                .local_state()
                .pending_release
                .contains_key(&TabletId(1)),
            "confirm_torn_down must also clear any leftover pending_release entry"
        );
        // ADR 0026, 2026-09-28 amendment: even the zombie-claim backstop
        // (no live driver to poll `is_stopped()` on at all) must still
        // close the tablet's stream — vacuously safe here since no driver
        // ever existed to still be polling it.
        assert!(
            sim.stream_is_closed(base(), TabletId(1).0),
            "teardown's zombie-claim path must close the tablet's stream"
        );
    }

    // === Reconciler::finish_teardown: the destructive-step recheck ===========
    //
    // A `Release` planned from tick-start facts must re-check live
    // membership before erasing (the release-vs-promote race). `tick()`
    // gathers fresh facts, so a stale plan cannot be expressed through the
    // public API; drive `finish_teardown` directly on a hosted replica.

    /// Host tablet 1 on `base()` with `replicas` at `epoch` (a single-voter
    /// formation when `replicas == [base()]` at `Epoch::INITIAL`), then hand
    /// back the reconciler, its engine registry, and the live node taken out
    /// of the hosted map as `teardown` would have.
    fn hosted_for_teardown(
        replicas: Vec<NodeId>,
        epoch: Epoch,
    ) -> (
        animus_sim::Simulator,
        Reconciler<animus_sim::SimEnv, MemoryEngine>,
        MemoryTabletEngines,
        crate::RaftKvNode<animus_sim::SimEnv, MemoryEngine>,
    ) {
        let sim = animus_sim::Simulator::new(0x2E1E_A5E5_u64);
        let engines = MemoryTabletEngines::new();
        let mut rec: Reconciler<animus_sim::SimEnv, MemoryEngine> = Reconciler::new(
            sim.env(base()),
            engines.clone(),
            base(),
            |_t, _n| {},
            |_t| {},
        );
        let mut t = tablet(1, b"", None, replicas);
        t.epoch = epoch;
        futures::executor::block_on(rec.tick(&view([(1, t)])));
        let node = rec
            .hosted
            .remove(&TabletId(1))
            .expect("tablet 1 hosted by the tick");
        (sim, rec, engines, node)
    }

    /// The bug: a planned `Release` whose replica is a member again by the
    /// time the driver has stopped must keep its files and clear the claim
    /// (so the next tick's `Host` re-adopts the intact disk), not erase.
    #[test]
    fn a_planned_release_of_a_replica_that_is_a_member_again_keeps_its_files() {
        // A single-voter formation: this node is in its own `config()`.
        let (_sim, mut rec, engines, node) = hosted_for_teardown(vec![base()], Epoch::INITIAL);
        assert!(!Reconciler::<animus_sim::SimEnv, MemoryEngine>::node_excludes_me(&node, &base()));
        futures::executor::block_on(rec.finish_teardown(TabletId(1), node, true));
        assert!(
            futures::executor::block_on(engines.probe(TabletId(1))),
            "a member replica's files must survive a stale release"
        );
        assert!(
            !rec.local_state().hosted.contains(&TabletId(1)),
            "the claim is cleared so the next `Host` recovers from the intact disk"
        );
    }

    /// The same live member is erased by a `Reclaim` (dropped table): the
    /// recheck is release-only.
    #[test]
    fn a_reclaim_erases_regardless_of_membership() {
        let (_sim, mut rec, engines, node) = hosted_for_teardown(vec![base()], Epoch::INITIAL);
        futures::executor::block_on(rec.finish_teardown(TabletId(1), node, false));
        assert!(!futures::executor::block_on(engines.probe(TabletId(1))));
    }

    /// A genuinely removed replica (not a voter, not a learner) is still
    /// erased by a release — the legitimate path must not regress.
    #[test]
    fn a_planned_release_of_a_removed_replica_still_erases() {
        // Hosted as a joiner (this node in the replica set at a bumped epoch:
        // a quiet non-voter whose own Raft config lacks it, no learner entry).
        let (_sim, mut rec, engines, node) = hosted_for_teardown(vec![base(), nid(301)], Epoch(3));
        assert!(
            Reconciler::<animus_sim::SimEnv, MemoryEngine>::node_excludes_me(&node, &base()),
            "a quiet joiner is neither voter nor learner yet"
        );
        futures::executor::block_on(rec.finish_teardown(TabletId(1), node, true));
        assert!(!futures::executor::block_on(engines.probe(TabletId(1))));
    }

    #[test]
    fn a_pending_reclaim_is_replanned_until_confirmed_torn_down() {
        // The tablet is dropped from the map entirely (whole table gone).
        let v = view([]);
        let mut state = LocalState::default();
        state.hosted.insert(TabletId(1));

        let (actions1, next1) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            actions1,
            vec![HostAction::Reclaim {
                tablet: TabletId(1)
            }]
        );
        // Not removed automatically — the caller's teardown may still fail.
        assert!(next1.hosted.contains(&TabletId(1)));

        // Retried identically on a second call before confirmation.
        let (actions2, next2) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &next1,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            actions2,
            vec![HostAction::Reclaim {
                tablet: TabletId(1)
            }]
        );

        // Once the caller confirms the teardown, it stops being replanned.
        let mut confirmed = next2;
        confirmed.confirm_torn_down(TabletId(1));
        let (actions3, _next3) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &confirmed,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(actions3, Vec::new());
    }

    // === plan(): Reclaim on drop =============================================

    #[test]
    fn a_dropped_tablet_is_reclaimed() {
        // The tablet vanished from the map entirely (its whole table was
        // dropped) — this is the only way a hosted-but-absent tablet is
        // reconciled now that tablets are split-only (there is no merge to
        // distinguish it from).
        let v = view([]);
        let mut state = LocalState::default();
        state.hosted.insert(TabletId(2));

        let (actions, _next) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            actions,
            vec![HostAction::Reclaim {
                tablet: TabletId(2)
            }]
        );
    }

    // === plan(): local_tablets, the second fact source (issue #722) ========

    #[test]
    fn a_locally_present_tablet_absent_from_the_map_is_reclaimed_even_with_empty_state() {
        // The exact restart shape issue #722 is about: `state` is a FRESH
        // `LocalState::default()` (nothing survives a real process
        // restart), so nothing in it names `TabletId(2)` — the only reason
        // this reconciler can discover the leftover engine at all is the
        // new `local_tablets` fact source.
        let v = view([]);
        let state = LocalState::default();
        let local_tablets: BTreeSet<TabletId> = [TabletId(2)].into_iter().collect();

        let (actions, next) = plan(
            &v,
            &BTreeMap::new(),
            &local_tablets,
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert_eq!(
            actions,
            vec![HostAction::Reclaim {
                tablet: TabletId(2)
            }],
            "a local engine with no Metadata entry at all must be reclaimed"
        );
        // Mirrors the ordinary Reclaim discipline exactly: `plan` claims it
        // into `hosted` optimistically, the caller's own teardown confirms
        // it later via `LocalState::confirm_torn_down`.
        assert!(next.hosted.contains(&TabletId(2)));
    }

    #[test]
    fn a_locally_present_tablet_still_in_the_map_is_not_reclaimed() {
        // The ordinary "this node is about to host it" case — `local_tablets`
        // naming an id that's a perfectly live, present tablet must never be
        // treated as an orphan.
        let v = view([(2, tablet(2, b"", None, vec![base()]))]);
        let state = LocalState::default();
        let local_tablets: BTreeSet<TabletId> = [TabletId(2)].into_iter().collect();

        let (actions, _next) = plan(
            &v,
            &BTreeMap::new(),
            &local_tablets,
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert!(
            !actions
                .iter()
                .any(|a| matches!(a, HostAction::Reclaim { tablet } if *tablet == TabletId(2))),
            "a tablet local_tablets names that is still in the map must never be reclaimed: \
             {actions:?}"
        );
    }

    #[test]
    fn a_pre_cutover_split_childs_engine_is_not_reclaimed_even_with_empty_state() {
        // The safety exemption this fix's whole argument rests on: a split
        // child's engine is materialized (`MaterializeSplitChild`) BEFORE
        // the child ever gets its own `view.tablets` entry — only the
        // PARENT's `inplace_split` intent names it. A restart mid-split
        // (fresh, empty `state`, exactly like the dropped-table case above)
        // must not treat that child's already-materialized engine as an
        // orphan.
        let child_a = SplitChild {
            id: TabletId(10),
            replicas: vec![base()],
        };
        let child_b = SplitChild {
            id: TabletId(11),
            replicas: vec![base()],
        };
        let mut parent = tablet(1, b"", None, vec![base()]);
        parent.inplace_split = Some(animus_tablet::InPlaceSplitIntent {
            split_key: b"m".to_vec(),
            children: [child_a, child_b],
        });
        let v = view([(1, parent)]);
        let state = LocalState::default();
        // Both children already have a local engine (an earlier
        // `MaterializeSplitChild` ran on this exact node before the crash)
        // — neither is in the map yet, only referenced via the parent's
        // own intent.
        let local_tablets: BTreeSet<TabletId> = [TabletId(10), TabletId(11)].into_iter().collect();

        let (actions, next) = plan(
            &v,
            &BTreeMap::new(),
            &local_tablets,
            &state,
            base(),
            UNLIMITED_HOST_BUDGET,
        );
        assert!(
            !actions.iter().any(|a| matches!(
                a,
                HostAction::Reclaim { tablet } if *tablet == TabletId(10) || *tablet == TabletId(11)
            )),
            "a pre-cutover split child named only on its parent's own inplace_split \
             intent must never be reclaimed as an orphan: {actions:?}"
        );
        assert!(!next.hosted.contains(&TabletId(10)));
        assert!(!next.hosted.contains(&TabletId(11)));
    }

    // === plan(): staggered hosting (ADR 0078 section 3) ======================

    /// A view of fresh single-replica tablets `ids` (this node is the only
    /// replica, so each is a fresh `Host` candidate).
    fn fresh_view(ids: &BTreeSet<u64>) -> MetadataView {
        view(
            ids.iter()
                .map(|&id| (id, tablet_for_table(id, "t", b"", None, vec![base()]))),
        )
    }

    fn host_ids(actions: &[HostAction]) -> Vec<TabletId> {
        actions
            .iter()
            .filter_map(|a| match a {
                HostAction::Host { tablet, .. } => Some(*tablet),
                _ => None,
            })
            .collect()
    }

    proptest::proptest! {
        /// Whatever the tablet map, the already-hosted set and the budget: Host
        /// actions come out ascending, never exceed the budget, are exactly the
        /// lowest-id pending tablets, and the rest stay unclaimed ("to host").
        #[test]
        fn staggered_plan_emits_the_lowest_ids_within_budget_and_defers_the_rest(
            ids in proptest::collection::btree_set(1u64..400, 0..80),
            hosted_mask in proptest::collection::vec(proptest::bool::ANY, 80),
            budget in 0usize..40,
        ) {
            let v = fresh_view(&ids);
            let mut state = LocalState::default();
            for (t, &h) in ids.iter().zip(hosted_mask.iter()) {
                if h {
                    state.hosted.insert(TabletId(*t));
                }
            }
            let pending: Vec<TabletId> = ids
                .iter()
                .map(|&t| TabletId(t))
                .filter(|t| !state.hosted.contains(t))
                .collect();
            let (actions, next) =
                plan(&v, &BTreeMap::new(), &BTreeSet::new(), &state, base(), budget);
            let emitted = host_ids(&actions);
            proptest::prop_assert!(emitted.windows(2).all(|w| w[0] < w[1]), "ascending");
            proptest::prop_assert!(emitted.len() <= budget);
            let take = pending.len().min(budget);
            proptest::prop_assert_eq!(&emitted[..], &pending[..take]);
            proptest::prop_assert_eq!(next.deferred_hosts, pending.len() - take);
            for t in &pending[take..] {
                proptest::prop_assert!(!next.hosted.contains(t), "deferred stays to-host");
            }
            for t in &emitted {
                proptest::prop_assert!(next.hosted.contains(t));
            }
        }

        /// Repeated plans at any positive budget emit every tablet exactly
        /// once, in ascending order overall, within ceil(n / budget) calls.
        #[test]
        fn every_deferred_tablet_is_eventually_emitted_exactly_once(
            ids in proptest::collection::btree_set(1u64..400, 0..80),
            budget in 1usize..30,
        ) {
            let v = fresh_view(&ids);
            let mut state = LocalState::default();
            let mut all = Vec::new();
            let mut calls = 0usize;
            loop {
                let (actions, next) =
                    plan(&v, &BTreeMap::new(), &BTreeSet::new(), &state, base(), budget);
                let emitted = host_ids(&actions);
                state = next;
                calls += 1;
                if emitted.is_empty() {
                    proptest::prop_assert_eq!(state.deferred_hosts, 0);
                    break;
                }
                all.extend(emitted);
                proptest::prop_assert!(calls <= ids.len() / budget + 2, "no progress");
            }
            let want: Vec<TabletId> = ids.iter().map(|&t| TabletId(t)).collect();
            proptest::prop_assert_eq!(all, want);
        }

        /// An unlimited budget is the pre-ADR-0078 planner: it matches any
        /// budget at least as large as the pending set, in actions and state.
        #[test]
        fn an_unlimited_budget_is_the_unstaggered_plan(
            ids in proptest::collection::btree_set(1u64..400, 0..80),
        ) {
            let v = fresh_view(&ids);
            let state = LocalState::default();
            let (a, na) = plan(
                &v, &BTreeMap::new(), &BTreeSet::new(), &state, base(), UNLIMITED_HOST_BUDGET,
            );
            let (b, nb) = plan(
                &v, &BTreeMap::new(), &BTreeSet::new(), &state, base(), ids.len(),
            );
            proptest::prop_assert_eq!(&a, &b);
            proptest::prop_assert_eq!(&na, &nb);
            proptest::prop_assert_eq!(na.deferred_hosts, 0);
            proptest::prop_assert_eq!(host_ids(&a).len(), ids.len());
        }
    }

    #[test]
    fn a_zero_budget_hosts_nothing_but_defers_every_pending_tablet() {
        let ids: BTreeSet<u64> = (1..=5).collect();
        let v = fresh_view(&ids);
        let (actions, next) = plan(
            &v,
            &BTreeMap::new(),
            &BTreeSet::new(),
            &LocalState::default(),
            base(),
            0,
        );
        assert!(actions.is_empty());
        assert!(next.hosted.is_empty());
        assert_eq!(next.deferred_hosts, 5);
    }

    #[test]
    fn split_child_materialization_and_the_other_actions_are_never_deferred() {
        // Tablet 1: hosted, led here, with a local fork recorded -> two
        // MaterializeSplitChild actions. Tablet 2: hosted, led here ->
        // Reconfigure. Tablet 3 is absent from the map but hosted ->
        // Reclaim. Tablets 4..=6 are fresh -> would be Host. With a zero
        // budget only the Host actions are held back.
        let parent = tablet_for_table(1, "t", b"", None, vec![base()]);
        let (left, right) = (TabletId(10), TabletId(11));
        let mk_child = |id| SplitChild {
            id,
            replicas: vec![base()],
        };
        let pending = crate::PendingSplit {
            split_key: b"m".to_vec(),
            children: [mk_child(left), mk_child(right)],
            bootstrap_voters: [base()].into_iter().collect(),
            ts: crate::hlc::HlcTimestamp::zero(),
        };
        let mut v = view([
            (1, parent),
            (2, tablet_for_table(2, "u", b"", None, vec![base()])),
            (4, tablet_for_table(4, "w", b"", None, vec![base()])),
            (5, tablet_for_table(5, "x", b"", None, vec![base()])),
            (6, tablet_for_table(6, "y", b"", None, vec![base()])),
        ]);
        // Give the parent's view entry a live intent-free shape; the fork is
        // the local fact below.
        v.tablets.get_mut(&TabletId(1)).unwrap().epoch = Epoch(1);
        let mut state = LocalState::default();
        state.hosted.insert(TabletId(1));
        state.hosted.insert(TabletId(2));
        state.hosted.insert(TabletId(3));
        let facts: BTreeMap<TabletId, TabletFacts> = [
            (
                TabletId(1),
                TabletFacts {
                    hosted: true,
                    is_leader: true,
                    pending_split: Some(pending),
                    ..Default::default()
                },
            ),
            (
                TabletId(2),
                TabletFacts {
                    hosted: true,
                    is_leader: true,
                    ..Default::default()
                },
            ),
            (
                TabletId(3),
                TabletFacts {
                    hosted: true,
                    ..Default::default()
                },
            ),
        ]
        .into_iter()
        .collect();
        let (actions, next) = plan(&v, &facts, &BTreeSet::new(), &state, base(), 0);
        let count = |f: fn(&HostAction) -> bool| actions.iter().filter(|a| f(a)).count();
        assert_eq!(
            count(|a| matches!(a, HostAction::MaterializeSplitChild { .. })),
            2,
            "{actions:?}"
        );
        assert_eq!(
            count(|a| matches!(a, HostAction::Reconfigure { .. })),
            2,
            "tablets 1 and 2 are led here: {actions:?}"
        );
        assert_eq!(
            count(|a| matches!(a, HostAction::Reclaim { tablet } if *tablet == TabletId(3))),
            1,
            "{actions:?}"
        );
        assert_eq!(count(|a| matches!(a, HostAction::Host { .. })), 0);
        assert_eq!(next.deferred_hosts, 3);
        assert!(next.hosted.contains(&left) && next.hosted.contains(&right));
    }
}
