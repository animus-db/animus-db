//! Leaderful per-tablet Raft **data plane** (ADR 0016 / ADR 0017): each tablet is
//! its own Raft group with a single leader serving linearizable single-tablet
//! reads and writes, durable on a real [`StorageEngine`].
//!
//! This is the CP counterpart to the leaderless AP `animus-data` plane, built
//! additively. It reuses the control plane's generic, sync, I/O-free
//! [`RaftCore`](animus_control::RaftCore) (ADR 0009) — instantiated here with a
//! key-value command and a `DRIVER_APPLIED` state machine, so committed commands
//! are applied by **this** async driver to the engine rather than in-core.
//!
//! Stage status (ADR 0017): **B.1 (writes) + B.2 (ReadIndex reads)**. The driver
//! recovers from its WAL, replicates `KvCommand`s through Raft, fsyncs the WAL
//! before acting (durable-before-visible), and applies committed-and-durable
//! commands to the engine in commit order (the Raft index is the MVCC version, so
//! per-key LWW reproduces the agreed total order). Linearizable reads use
//! **ReadIndex** ([`RaftKvNode::linearizable_get`]): a read-barrier quorum probe
//! confirms current leadership (no log entry, no wall clock) before the leader
//! serves from its local engine. A **linearizable compare-and-swap**
//! ([`RaftKvNode::cas`] / [`RaftKvNode::compare_and_swap`], `KvCommand::Cas`) is
//! decided at *apply* time in commit order against the committed engine state, so
//! every replica makes the identical accept/reject choice and concurrent CAS from
//! the same `expected` have exactly one winner; the outcome is recorded keyed by
//! the entry's log index for the proposer to read. **A.2** adds compaction +
//! streaming snapshots:
//! the leader snapshots its engine image, truncates the Raft log prefix, and
//! catches a lagging follower up via the chunked `InstallSnapshot` (engine bytes),
//! which the follower writes into its own engine. **C** adds single-server
//! **membership change** ([`RaftKvNode::change_membership`]) — config-in-log in the
//! shared `RaftCore` — so the group can grow or reconfigure a replica off a failed
//! node. **A single-command, control-plane-driven split** (ADR 0028) replaces
//! the original two-phase split D (a data-plane `Split` command + in-band
//! `Coresident` sibling minting): a tablet's range only ever changes via the
//! control plane's replicated `Metadata` (its own `MetaCommand::SplitTablet`),
//! and every tablet's data lives in a caller-provided, possibly **shared**
//! `StorageEngine` confined by [`StorageScope`] — so a split moves no bytes at
//! all, and forming the new tablet's group is just [`RaftKvNode::start_hosted`]
//! against the already-populated shared engine, scoped to its own range.

use std::collections::{BTreeMap, BTreeSet};
use std::future::Future;
use std::pin::Pin;
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::{Arc, Mutex};
use std::task::{Context, Poll, Waker};
use std::time::Duration;

use animus_control::SharedWal;
use animus_control::fair_lock::FairMutex;
use animus_control::persist_round::{
    self, GatedOuts, PersistArm, PersistFut, PersistProgress, PersistWake,
};
use animus_control::raft::{Out, RaftCore, RaftMsg, StateMachine};
use animus_control::version::{ClusterFeatures, Gate};
use animus_control::{PersistedState, ProposeResult};
use animus_env::{Env, EnvExt, Metric, MetricsHandle, Nanos, NodeId, PRIMARY_STREAM};
// ADR 0054 step 2: the pure item model/evaluation crate below the wire
// adapter — see `KvCommand::KindEval`'s own doc for how these are used.
use animus_item::{AttributeValue, ConditionExpression, Item, UpdateAction, WriteSchema};
use animus_storage::{MergeOp, StorageEngine, Version};
use animus_tablet::{KeyRange, SplitChild, TabletId};
use futures::future::{Either, select};
use futures::task::AtomicWaker;
use serde::{Deserialize, Serialize};

pub mod admission;
mod applied;
mod apply_stall;
pub mod awake_admission;
pub mod background_budget;
pub mod backup;
pub mod campaign_governor;
mod ceiling;
pub mod cluster_segment_store;
mod codec;
pub mod compaction_io;
pub mod cursor;
#[cfg(test)]
mod format_fixture_tests;
#[cfg(feature = "fuzzing")]
#[doc(hidden)]
pub mod fuzzing;
mod gates;
pub mod heartbeat_batch;
pub mod hlc;
pub mod host;
mod hwm;
pub mod layout;
pub mod load_monitor;
#[cfg(test)]
mod mrec_props;
mod seal;
pub mod segment;
mod split;
pub mod tablet_files;
mod trim_marker;
mod ts_cache;
mod txn;

use awake_admission::{AwakeAdmission, WakeAdmission};
use campaign_governor::{
    Admission, CampaignGovernor, CampaignPermit, CampaignWake, ElectionBackpressure,
};
use heartbeat_batch::{HeartbeatBatcher, HeartbeatPending};
use hlc::{Hlc, HlcTimestamp, bump_strictly_above};
use ts_cache::TsCache;
/// The upgrade-restart harness's `txn-envelope` row-value transcode (ADR 0073
/// P1-D, `animus-test`'s `upgrade::transcode`): the v1 down-conversion of one
/// stored engine row value — `Some(v1 bytes)` iff `value` is exactly one
/// well-formed v2 intent envelope, `None` (leave the row alone) otherwise.
#[cfg(any(test, feature = "legacy-encoders"))]
#[must_use]
pub fn downgrade_txn_envelope_to_v1(value: &[u8]) -> Option<Vec<u8>> {
    txn::legacy::v1::downgrade_intent_to_v1(value)
}
/// The upgrade-restart harness's `txn-record` row-value transcode (ADR 0073,
/// `animus-test`'s `upgrade::transcode`): the v1 down-conversion of one stored
/// engine row value — `Some(v1 bytes)` iff `value` is exactly one well-formed
/// v2 Settled record, `None` (leave the row alone) otherwise.
#[cfg(any(test, feature = "legacy-encoders"))]
#[must_use]
pub fn downgrade_txn_record_to_v1(value: &[u8]) -> Option<Vec<u8>> {
    txn::downgrade_record_to_v1(value)
}
pub use txn::{
    PendingTxnWrite, ResolveOutcome, StageOutcome, TxnDecisionStatus, TxnId, TxnOutcome, TxnWrite,
};

/// The assumed maximum clock-offset bound across the cluster (ADR 0018 §2),
/// threaded into every [`Hlc::new`] this crate constructs. Not yet consumed
/// for uncertainty-interval read restarts (that lands with the read path in
/// a later PR) — `Hlc::uncertainty_upper` is unused until then.
const HLC_MAX_OFFSET: std::time::Duration = std::time::Duration::from_millis(500);

/// The **wake-on-propose** signal (ADR 0017 single-write-latency fix): a shared
/// flag + executor-agnostic waker that lets a proposer (`put`/`delete`/`cas`/
/// `change_membership`) nudge the consensus loop to replicate the
/// freshly appended entry *immediately*, instead of leaving it parked in its
/// `select(recv, timer)` until the next ~50ms heartbeat tick.
///
/// [`AtomicWaker`] is deliberately executor-agnostic: it works under both
/// `SimEnv`'s custom `ArcWake`-based executor (where the wake, running
/// synchronously on the single thread, marks the driver task ready for the next
/// run-loop poll — fully deterministic) and tokio's multi-threaded `ProdEnv`
/// (where it resolves the register/wake race). No tokio-only primitive is used, so
/// determinism under `SimEnv` is preserved.
#[derive(Default)]
struct ProposeSignal {
    /// Set by a proposer, consumed (swapped false) by the consensus loop.
    pending: AtomicBool,
    /// The consensus loop's waker, registered each time it parks.
    waker: AtomicWaker,
}

impl ProposeSignal {
    /// A proposer nudges the consensus loop: raise the flag, then wake it. Order
    /// matters — the flag is visible before the wake, so the loop's poll (which
    /// registers *then* checks the flag) can never miss it.
    fn notify(&self) {
        self.pending.store(true, Ordering::Release);
        self.waker.wake();
    }
}

/// A future that resolves once a propose is pending, for the consensus loop's
/// `select`. Registers the loop's waker *before* checking the flag (the
/// [`AtomicWaker`] discipline that avoids a lost wakeup), and consumes the flag on
/// resolve so the next park doesn't spuriously fire.
struct ProposePending<'a> {
    signal: &'a ProposeSignal,
}

impl Future for ProposePending<'_> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.signal.waker.register(cx.waker());
        if self.signal.pending.swap(false, Ordering::AcqRel) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// The **wake-on-commit** signal (ADR 0044 phase-1 PR1): the same shape as
/// [`ProposeSignal`], but for the **apply task** rather than the consensus
/// loop. `apply_loop`'s idle back-off used to be an unconditional
/// `env.sleep(APPLY_IDLE_POLL)` (5ms) every time there was nothing to merge —
/// ~200 wakeups/s per hosted group at complete idle, independent of whether
/// anything ever changed. The consensus loop now raises this signal at every
/// point that can transition "no apply work" to "apply work exists" —
/// `persist_wal`'s `mark_durable_through` call, a commit-index advance
/// observed after stepping the core (covers a follower's in-line apply on
/// `AppendEntries` and a snapshot install's `commit_index` jump alike), a
/// proposer's own commit-advancing propose (the single-node/majority-1 fast
/// path), and [`RaftKvNode::shutdown`](RaftKvNode::shutdown) (so a parked
/// apply task always notices the halt instead of waiting out the now much
/// longer [`APPLY_SAFETY_POLL`]) — so `apply_loop` races this against a long
/// safety poll instead of spinning on a short one. See the "What's
/// non-obvious" section of this crate's `CLAUDE.md` for the enumerated
/// raise points and why a signal-less path (e.g. the lazy on-demand
/// snapshot-image build `take_snapshot_needed` triggers, which is set purely
/// off the leader's own heartbeat/replicate cycle with no commit advance)
/// must still converge off the safety poll alone.
#[derive(Default)]
struct ApplySignal {
    /// Set by the consensus loop (or `shutdown`), consumed by the apply task.
    pending: AtomicBool,
    /// The apply task's waker, registered each time it parks.
    waker: AtomicWaker,
}

impl ApplySignal {
    /// Raise the flag, then wake the parked apply task. Order matters — the
    /// flag is visible before the wake, so the apply task's poll (which
    /// registers *then* checks the flag) can never miss it, mirroring
    /// [`ProposeSignal::notify`].
    fn notify(&self) {
        self.pending.store(true, Ordering::Release);
        self.waker.wake();
    }
}

/// A future that resolves once the apply task has new work to check for, for
/// `apply_loop`'s idle-backoff `select` — the [`ApplySignal`] counterpart to
/// [`ProposePending`].
struct ApplyPending<'a> {
    signal: &'a ApplySignal,
}

impl Future for ApplyPending<'_> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.signal.waker.register(cx.waker());
        if self.signal.pending.swap(false, Ordering::AcqRel) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// The **driver-level wake** signal (ADR 0044 phase-1 PR2): the same shape as
/// [`ProposeSignal`]/[`ApplySignal`], but for the **consensus loop's own park**
/// rather than a proposer or the apply task. Today the consensus loop always
/// re-wakes well within one heartbeat/election interval regardless (continual
/// Raft traffic even at rest), so this signal is inert in practice — it exists
/// now, ahead of need, because phase-1 PR3's quiescence makes
/// [`RaftCore::next_deadline`] return `None` for real: a quiesced leader's
/// consensus loop then has **no timer at all**, parked purely on inbound
/// traffic, [`ProposePending`], and this signal — so [`shutdown`](RaftKvNode::shutdown)
/// must raise it (finding 4's hazard 1: without this, a quiesced group's
/// `shutdown()` could sit unnoticed forever instead of within one wake) and
/// [`RaftKvNode::wake`] exists as the same hook a later PR's edge/reconciler
/// proactive-wake caller (PR4) and quiescence's own un-quiesce triggers (PR3)
/// reuse. Kept distinct from `ProposeSignal` (proposer-specific: replicates a
/// freshly appended entry immediately) and `ApplySignal` (apply-task-specific)
/// rather than overloading either, since a generic "please re-evaluate, nothing
/// specific happened" wake is a different concept from either of those.
#[derive(Default)]
struct WakeSignal {
    /// Set by `shutdown`/`wake`, consumed by the consensus loop.
    pending: AtomicBool,
    /// Set (with `pending`) by [`RaftKvNode::wake_bulk`] only: the reconciler's
    /// proactive wake, which ADR 0079's awake-group admission may defer.
    /// Consumed by the consensus loop's wake arm.
    bulk: AtomicBool,
    /// Set (with `bulk`) by [`RaftKvNode::wake_bulk_leader_lost`]: the group's
    /// locally known leader is on a `Down` node, so the wake is exempt from
    /// the awake cap (ADR 0079 step 4 follow-up).
    leader_lost: AtomicBool,
    /// Set (with `pending`) by [`RaftKvNode::wake`]: a client-driven wake that
    /// wins over a coalesced `bulk` one (the cap is soft, ADR 0079).
    direct: AtomicBool,
    /// The consensus loop's waker, registered each time it parks.
    waker: AtomicWaker,
}

impl WakeSignal {
    /// Raise the flag, then wake the parked consensus loop — same
    /// register-before-check discipline as [`ProposeSignal::notify`].
    fn notify(&self) {
        self.pending.store(true, Ordering::Release);
        self.waker.wake();
    }
}

/// A future that resolves once a driver-level wake is pending, for the
/// consensus loop's `select` — the [`WakeSignal`] counterpart to
/// [`ProposePending`]/[`ApplyPending`].
struct WakePending<'a> {
    signal: &'a WakeSignal,
}

impl Future for WakePending<'_> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.signal.waker.register(cx.waker());
        if self.signal.pending.swap(false, Ordering::AcqRel) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// The **fork-observed** signal (ADR 0058 Train 2 rung 4 layer 1): the same
/// executor-agnostic shape as [`ProposeSignal`]/[`ApplySignal`]/[`WakeSignal`],
/// but for a caller **outside this crate** who wants to react the instant
/// this replica's own apply task durably applies `KvCommand::SplitTablet` —
/// the host reconciler's own tick trigger (`animusd::
/// tablet_host_reconciler_loop`). Before this signal existed, every replica
/// other than the parent's own campaigning leader only discovered a local
/// fork on its next scheduled reconciler tick (the `INPLACE_SPLIT_
/// RECONCILE_INTERVAL` 50ms fast-poll, ADR 0058 rung 3) — the residual the
/// rung-4 measurement addendum found: a freshly-forked child's first
/// election needs a SECOND voter's own `materialize_split_child` to run
/// before it can win a quorum, and that voter's own materialization was
/// riding its next poll rather than the fork itself. Raised exactly once per
/// fork, by the apply task, right after the durable split marker
/// (`split::split_marker_key`) commits — see `apply_and_compact`'s
/// `KvCommand::SplitTablet` arm. Never raised for any other command: a
/// caller reacting to it always finds `pending_split()` answers `Some`
/// (idempotent to check twice, exactly like every other durable fact this
/// crate publishes), so a missed or coalesced wake is never a correctness
/// gap, only a slower discovery — the periodic fallback this signal
/// shortcuts still runs unconditionally on its own schedule (see
/// `docs/engineering-lessons.md`'s "move the trigger, not the mechanism"
/// entry for the general discipline this follows).
#[derive(Default)]
struct ForkSignal {
    /// Set by the apply task, consumed by whichever external caller polls
    /// [`ForkPending`] next (typically `host::Reconciler::fork_wake`'s
    /// fan-in over every hosted tablet).
    pending: AtomicBool,
    waker: AtomicWaker,
}

impl ForkSignal {
    /// Raise the flag, then wake any parked waiter — same register-before-
    /// check discipline as [`ProposeSignal::notify`].
    fn notify(&self) {
        self.pending.store(true, Ordering::Release);
        self.waker.wake();
    }
}

/// A future that resolves once a local fork has been observed, for
/// `host::Reconciler::fork_wake`'s fan-in `select_all` — the [`ForkSignal`]
/// counterpart to [`ProposePending`]/[`ApplyPending`]/[`WakePending`].
/// Deliberately a plain, `Unpin` struct (no `Send + 'static` boxing) so
/// several of these — one per currently-hosted tablet — can be raced
/// together with zero heap allocation.
struct ForkPending<'a> {
    signal: &'a ForkSignal,
}

impl Future for ForkPending<'_> {
    type Output = ();
    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<()> {
        self.signal.waker.register(cx.waker());
        if self.signal.pending.swap(false, Ordering::AcqRel) {
            Poll::Ready(())
        } else {
            Poll::Pending
        }
    }
}

/// A definite propose-bound refusal (ADR 0080): nothing was appended to the
/// log; the numbers are the backlog the leader saw.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ProposeBusy {
    /// Entries past the engine-applied index when refused.
    pub backlog_entries: u64,
    /// Tracked bytes in that backlog.
    pub backlog_bytes: u64,
}

/// Executor-agnostic "engine-applied index advanced" notification — the
/// per-tablet-group counterpart to `animus-control`'s `MetadataWatch` (ADR
/// 0031), same shape and same reason: let a caller waiting on a specific
/// index (a write confirming its own accepted entry, `animusd::write_path`)
/// react the instant [`RaftKvNode::engine_applied_index`] passes it, instead
/// of polling on a fixed/backed-off timer. A cloneable handle — every clone
/// observes the same underlying watermark.
///
/// **Multi-waiter, by design from the start** — never built on a lone
/// `AtomicWaker`. A single-tablet leader routinely has many concurrent
/// single-item writes each confirming its own distinct index at once, so a
/// single-slot waker (which silently evicts whatever was previously
/// registered — see `docs/engineering-lessons.md` on issue #276, the
/// `MetadataWatch` lost-wakeup this exact mistake produced the first time a
/// second concurrent consumer showed up) would drop all but the most
/// recently registered writer's wake. Any number of concurrent
/// [`changed`](AppliedWatch::changed) callers — across any number of clones
/// of this handle — park independently: each returned [`AppliedChanged`]
/// future owns its own slot in a small registry, so registering one
/// waiter's waker can never evict another's, and
/// [`bump`](AppliedWatch::bump) wakes every currently-registered waiter, not
/// just the most recent.
///
/// No tokio-only primitive is used (plain `Waker`/atomics/`std::sync::
/// Mutex`, never `tokio::sync::Notify`/`watch`), so this is fully
/// `SimEnv`-deterministic and works identically over a real tokio `ProdEnv`.
/// Registration/removal use a short, `.await`-free `std::sync::Mutex`
/// critical section (never held across a poll).
#[derive(Clone, Default)]
pub struct AppliedWatch(Arc<AppliedWatchInner>);

#[derive(Default)]
struct AppliedWatchInner {
    /// The highest engine-applied index this watch has observed — the same
    /// value [`RaftKvNode::engine_applied_index`] reads, mirrored here so a
    /// waiter can both check and park on one handle. Monotonic: only ever
    /// raised.
    applied: AtomicU64,
    /// Every currently-parked waiter's waker, keyed by the per-future slot
    /// id [`AppliedWatch::changed`] mints for it. `bump` drains and wakes
    /// the whole map; an [`AppliedChanged`] removes its own entry on `Drop`
    /// so an abandoned confirm-wait (a write whose caller timed out or
    /// disconnected) never leaks a slot.
    wakers: Mutex<BTreeMap<u64, Waker>>,
    /// Monotonic source of the slot ids handed out by
    /// [`AppliedWatch::changed`]. Only ever incremented.
    next_slot: AtomicU64,
    /// The leader's propose-backlog byte ring (ADR 0080 decision 1), trimmed
    /// here at the one place every apply-watermark advance already funnels
    /// through. A leaf lock: `gated_propose` takes it while holding `core`,
    /// `bump` takes it alone.
    backlog: Mutex<admission::ProposeBacklog>,
}

impl AppliedWatch {
    /// The latest applied index this watch has observed, without waiting.
    #[must_use]
    pub fn latest(&self) -> u64 {
        self.0.applied.load(Ordering::Acquire)
    }

    /// Resolves once the applied index exceeds `last_seen`, yielding the new
    /// value.
    ///
    /// Unlike a one-shot flag, this is a plain watermark re-checked fresh on
    /// every poll — so there is no wake-before-park race to lose: if the
    /// index already advanced past `last_seen` before this future is even
    /// created, the very first poll resolves immediately.
    pub fn changed(&self, last_seen: u64) -> AppliedChanged<'_> {
        let slot = self.0.next_slot.fetch_add(1, Ordering::Relaxed);
        AppliedChanged {
            watch: self,
            last_seen,
            slot,
        }
    }

    /// Raise the watermark to `index` (a no-op if `index` is not an advance)
    /// and wake **every** currently-parked waiter, only when it actually
    /// moved. Called at every site where the apply task's own
    /// `engine_applied` watermark advances — see that field's doc for the
    /// enumerated raise points.
    pub fn bump(&self, index: u64) {
        let prev = self.0.applied.fetch_max(index, Ordering::AcqRel);
        if index > prev {
            // ADR 0080: release the propose-backlog bytes the apply watermark
            // just passed (and their `QueuedBytes` charge), on every advance
            // including a quiesced group's last one.
            self.0
                .backlog
                .lock()
                .expect("AppliedWatch backlog poisoned")
                .trim(index);
            // Drain the registry before waking: a woken waiter re-registers
            // its own fresh slot on its next poll (if still pending), so
            // there is no need to retain entries here, and waking happens
            // outside the lock to keep the critical section short.
            let woken =
                std::mem::take(&mut *self.0.wakers.lock().expect("AppliedWatch wakers poisoned"));
            for (_, waker) in woken {
                waker.wake();
            }
        }
    }

    /// Run `f` on this group's propose-backlog ring (ADR 0080).
    fn with_backlog<R>(&self, f: impl FnOnce(&mut admission::ProposeBacklog) -> R) -> R {
        f(&mut self
            .0
            .backlog
            .lock()
            .expect("AppliedWatch backlog poisoned"))
    }

    /// The tracked propose-backlog bytes (test and diagnostics visibility).
    #[must_use]
    pub fn backlog_bytes(&self) -> u64 {
        self.with_backlog(|b| b.bytes())
    }

    /// Number of waiters currently parked on this watch. Test-only: used to
    /// prove a dropped [`AppliedChanged`] doesn't leak its registry slot.
    #[cfg(test)]
    fn registered_waiters(&self) -> usize {
        self.0
            .wakers
            .lock()
            .expect("AppliedWatch wakers poisoned")
            .len()
    }
}

/// The future returned by [`AppliedWatch::changed`]. Owns one slot in its
/// watch's waker registry for its whole lifetime — minted in `changed`,
/// removed on `Drop` (whether it resolved, was cancelled, or was simply
/// abandoned mid-poll) — so it never leaks and never collides with any
/// other concurrent waiter's slot.
pub struct AppliedChanged<'a> {
    watch: &'a AppliedWatch,
    last_seen: u64,
    slot: u64,
}

impl Future for AppliedChanged<'_> {
    type Output = u64;

    fn poll(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<u64> {
        // Register this waiter's own slot before checking — if `bump` races
        // in right after our check but before we park, the freshly
        // registered waker still catches it, and registering here can never
        // evict any *other* waiter's slot.
        self.watch
            .0
            .wakers
            .lock()
            .expect("AppliedWatch wakers poisoned")
            .insert(self.slot, cx.waker().clone());
        let current = self.watch.0.applied.load(Ordering::Acquire);
        if current > self.last_seen {
            // Deregister immediately: a resolved future has nothing left to
            // be woken for, so leaving its slot behind would only cost
            // `bump` a wasted `wake()` on every future advance until `Drop`
            // eventually cleans it up anyway.
            self.watch
                .0
                .wakers
                .lock()
                .expect("AppliedWatch wakers poisoned")
                .remove(&self.slot);
            Poll::Ready(current)
        } else {
            Poll::Pending
        }
    }
}

impl Drop for AppliedChanged<'_> {
    fn drop(&mut self) {
        self.watch
            .0
            .wakers
            .lock()
            .expect("AppliedWatch wakers poisoned")
            .remove(&self.slot);
    }
}

/// The physical key-space a `RaftKvNode`'s group is confined to within a
/// this tablet's own **private** `StorageEngine` (ADR 0050 Train B): every
/// physical key this group ever writes is `[kind] || logical_key` (F2b) — no
/// table prefix, no tablet identity in the bytes, because a private engine
/// holds exactly one tablet of exactly one table (identity lives in the
/// engine's file namespace, `host::EngineFactory`). What survives here is
/// **kind scoping** (ADR 0041 §3): a group owns one scope per row kind, and a
/// kind scope's `prefix` is its single kind byte.
///
/// `range` is the tablet's **declared** [`KeyRange`] — **immutable from
/// birth** (ADR 0050: a tablet's range never changes; a split builds new
/// tablets rather than narrowing this one). It no longer bounds any physical
/// access — the engine itself is the boundary — and is retained only as the
/// group's own copy of its `Metadata`-declared range for the pre-propose
/// routing check ([`RaftKvNode::scope_range`]) and the fence stamped on
/// proposals (both scheduled for the Train B deletion sweep once the
/// route-time `Active` filter replaces them).
///
/// Engine-global marker keys (`seal.rs`/`ceiling.rs`/the syskv namespace)
/// stay structurally disjoint from every kind scope: they lead with
/// `escape(RESERVED_NAMESPACE)`'s first byte (`b'_'` = `0x5F`), while a kind
/// scope's keys lead with a kind byte (`0x00..=0x04`) — see
/// `seal.rs`'s disjointness tests.
#[derive(Clone, Debug)]
pub struct StorageScope {
    prefix: Vec<u8>,
    range: KeyRange,
}

/// Row-kind scope selector: base item rows — the ADR 0022 keyspace.
pub const KIND_BASE: u8 = 0x00;
/// Row-kind scope selector: local-secondary-index rows (ADR 0041 §2).
pub const KIND_LSI: u8 = 0x01;
/// Row-kind scope selector: change-log records (ADR 0041 §4/§4a).
pub const KIND_CHANGE: u8 = 0x02;
/// Row-kind scope selector: GSI footprints (ADR 0041 §4).
pub const KIND_FOOTPRINT: u8 = 0x03;
/// Row-kind scope selector: per-consumer cursor rows (ADR 0042/0043 — see
/// [`cursor`]'s module doc). Lives on a **base** tablet (a streamed/GSI'd
/// table's own tablets), one row per `(consumer tag, this tablet's own
/// lineage)`, holding a packed-HLC watermark.
pub const KIND_CURSOR: u8 = 0x04;

/// Snapshot-image-only row kind (issue #1251, ADR 0073 `txn-resolved-marker`
/// amendment): the **resolved-marker** base-scope row, shipped under a kind no
/// [`ALL_KINDS`] scope owns while `Gate::GlobalTables` is closed. A
/// previous-release receiver drops an unknown kind in `install_engine_image`
/// (so it never sees the marker as a client item), a current receiver files
/// it as the base-scope marker row. Never a storage scope and never in
/// [`ALL_KINDS`]; reserved in the high half so a future real kind cannot
/// collide with it.
pub(crate) const KIND_WIRE_RESOLVED_MARKER: u8 = 0x80;

/// Every row-kind scope a tablet group owns, in selector order (ADR 0041 §3,
/// extended ADR 0042/0043).
///
/// The single place the set is enumerated: a group derives one sibling
/// [`StorageScope`] per entry at start, the snapshot image iterates it, and
/// drop-table GC erases each in turn. Adding a kind here is what makes it
/// exist everywhere at once.
pub const ALL_KINDS: [u8; 5] = [
    KIND_BASE,
    KIND_LSI,
    KIND_CHANGE,
    KIND_FOOTPRINT,
    KIND_CURSOR,
];

/// A single derived `(row kind, logical key, value)` write — `None` value
/// means a tombstone. The element `KvCommand::KindBatch::writes` and (ADR
/// 0046 A1) `txn::TxnWrite::kind_writes` share; named once here so every
/// function that handles this shape (`materialize_derived`, the codec, the
/// apply-time token check) names it the same way instead of repeating the
/// tuple.
pub type KindWrite = (u8, Vec<u8>, Option<Vec<u8>>);

/// ADR 0054 step 4a: one [`txn::TxnWrite`]'s evaluated-at-apply payload —
/// `(base value, kind-scope writes excluding the base row, change-log
/// record)` — substituted for that write's own (empty, at propose time)
/// `value`/`kind_writes`/`change_log` fields when a [`KvCommand::TxnStage`]
/// entry stages a [`txn::TxnWrite::pending`] write. `None` in the enclosing
/// `Vec` means "use the write's own pre-set fields unchanged" (a non-
/// `pending` write).
type EvaluatedPendingWrite = (Option<Vec<u8>>, Vec<KindWrite>, Option<(Vec<u8>, Vec<u8>)>);

/// The write operation a [`KvCommand::KindEval`] entry evaluates at apply
/// (ADR 0054 step 2) — the self-contained mirror of `animus-node`'s
/// wire-level `KindWriteOp`, minus its wire-decode concerns: by the time
/// this command exists, an `UpdateExpression`'s text has already been
/// parsed into a `Vec<UpdateAction>` at the edge (parsing needs
/// `ExpressionAttributeNames`/`Values`, genuine wire-decode work that stays
/// above this crate — see `animus-item`'s own module doc for the same
/// parser/evaluator boundary).
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KindEvalOp {
    /// Unconditionally replace the item (a `PutItem`, or a transactional
    /// `Put`).
    Put(Item),
    /// Delete the item (a `DeleteItem`, or a transactional `Delete`).
    Delete,
    /// `UpdateItem`'s read-modify-write: `key_item` seeds a brand-new
    /// item's key attributes when none exists yet, then `actions` folds via
    /// [`animus_item::apply_update`].
    Update {
        key_item: Item,
        actions: Vec<UpdateAction>,
    },
    /// **Apply a replicated MREC write** (ADR 0075 section 4, G-01 stage
    /// G-d): another Region's already-resolved result for this item, shipped
    /// as the resulting image (never the expression). `item: None` is a
    /// tombstone. `ver` is the originating Region's stamp; apply (M2) writes
    /// the row only when `ver` beats the stored stamp, otherwise it reports
    /// the leader-local `Superseded` result. Unconditional: the entry's
    /// `condition` is ignored by construction (the shipper never sets one).
    ///
    /// **Class G, gated by `Gate::MrecReplication`** (cluster version 3):
    /// [`KvCommand::required_gate`](crate::gates) is content-dependent, so a
    /// `KindEval`/`KindEvalBatch`/`TxnStage` carrying this op is refused at
    /// the propose site until the gate opens. **Apply (M2)**: applied only if
    /// `ver` is strictly greater than the stored stamp (an unversioned row
    /// compares as zero), through the ordinary `derive_kind_writes` path (LSI
    /// rows, change record with images) with `ver` written verbatim;
    /// otherwise the leader-local `Superseded` result and no writes. A key
    /// holding a foreign transaction intent yields the entry's
    /// `ConditionFailed` outcome (the shipper's `Retry`). Rejected
    /// deterministically when the entry's `WriteSchema::mrec` is `None`.
    Replicate {
        item: Option<Item>,
        ver: animus_item::MrecVersion,
    },
}

/// One item's evaluate-at-apply write inside a [`KvCommand::KindEvalBatch`]
/// entry (ADR 0049's amendment for batched `BatchWriteItem` images, issue
/// #996) — exactly [`KvCommand::KindEval`]'s own per-item fields, minus
/// `ts` (shared by the whole entry, exactly like [`KvCommand::KindBatch`]'s
/// `writes`/`change_log` share one `ts`). See `KindEvalBatch`'s own doc for
/// what apply does with a `Vec` of these.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct KindEvalEntry {
    pub schema: WriteSchema,
    pub pk: AttributeValue,
    pub sk: Option<AttributeValue>,
    pub op: KindEvalOp,
    pub condition: Option<ConditionExpression>,
    pub ttl_expired: bool,
}

/// The sibling scope set a tablet group owns, derived from its **parent**
/// scope (this tablet's immutable declared range; F2b — no table prefix),
/// indexed by kind selector. Each entry's physical prefix is its one kind
/// byte ([`StorageScope::with_kind`]).
fn kind_scopes(parent: &StorageScope) -> [StorageScope; ALL_KINDS.len()] {
    ALL_KINDS.map(|kind| parent.with_kind(kind))
}

impl StorageScope {
    /// The whole keyspace — the default for every plain constructor and for
    /// tests that don't model a declared range. (Post-F2b this is **not** an
    /// identity transform: the group's kind scopes still prefix their kind
    /// byte.)
    #[must_use]
    pub fn whole() -> Self {
        Self::new(KeyRange::whole())
    }

    /// The parent scope of one tablet's private engine, carrying its
    /// **immutable** declared `range`. Kind scopes derive from it via
    /// [`with_kind`](Self::with_kind); the parent itself has no prefix and is
    /// never used for physical access directly.
    #[must_use]
    pub fn new(range: KeyRange) -> Self {
        Self {
            prefix: Vec::new(),
            range,
        }
    }

    /// A **sibling scope of the same tablet group**, holding a different row
    /// kind (ADR 0041 §3): the prefix extended by `kind`, over a clone of the
    /// same immutable declared range.
    ///
    /// Every kind of one tablet is `[kind] || logical`, so two kinds differ
    /// in their lead byte and neither prefixes the other. The kind byte is
    /// what lets the kinds share one engine without a discriminator inside
    /// the logical key — which they must, because [`RaftKvNode::txn_stage`]
    /// asserts a logical key leads with the ADR 0022 partition token and
    /// derives every transaction intent span from it.
    #[must_use]
    pub fn with_kind(&self, kind: u8) -> Self {
        let mut prefix = self.prefix.clone();
        prefix.push(kind);
        Self {
            prefix,
            range: self.range.clone(),
        }
    }

    /// This tablet's declared range — immutable from construction (ADR 0050;
    /// the live-narrowable range died with the zero-copy split). Read by the
    /// pre-propose routing check ([`RaftKvNode::scope_range`]) and stamped as
    /// the fence on proposals; both are inert-but-present until the Train B
    /// deletion sweep.
    #[must_use]
    pub fn range(&self) -> KeyRange {
        self.range.clone()
    }

    /// The physical storage key for logical `key`: `prefix || key` — post-F2b
    /// the prefix is exactly this scope's kind byte.
    fn physical(&self, key: &[u8]) -> Vec<u8> {
        let mut out = self.prefix.clone();
        out.extend_from_slice(key);
        out
    }

    /// If `physical_key` belongs to this kind scope — starts with its kind
    /// byte — the stripped logical key, else `None`. The read-side
    /// counterpart of [`physical`](Self::physical). (The pre-F2b range check
    /// is gone: a private engine physically cannot hold another tablet's
    /// rows, and the declared range is immutable, so prefix membership alone
    /// decides. Engine-global marker keys lead `0x5F` and never match a kind
    /// byte.)
    fn strip_in_range<'a>(&self, physical_key: &'a [u8]) -> Option<&'a [u8]> {
        physical_key.strip_prefix(self.prefix.as_slice())
    }

    /// Whether `storage` currently holds any live data in this kind scope.
    ///
    /// "Does this tablet already have data" is what distinguishes a node
    /// **reforming** a group it already hosted before a restart (start with
    /// the full voter config — it may need to elect immediately) from one
    /// **joining fresh** as a reconciler-placed spare (start as a quiet
    /// non-voter). Post-F2b the engine is private and the kind prefix's
    /// physical bounds are always finite (`[kind] .. [kind + 1]`), so this is
    /// one bounded scan — the pre-B2 whole-engine `entries()` fallback for an
    /// unbounded range is gone.
    #[must_use]
    pub async fn has_data<S: StorageEngine>(&self, storage: &S) -> bool {
        // ADR 0018 §2/PR3: a txn-record marker key (`txn::is_record_key`)
        // is internal bookkeeping, not user data — a tablet holding only a
        // record (an in-flight transaction, no other writes ever landed)
        // must still read as "no data" for the reforming-vs-fresh-join
        // decision this presence check exists for.
        let (start, end) = self.physical_bounds();
        let is_user_row = |k: &[u8]| {
            self.strip_in_range(k)
                .is_some_and(|logical| !txn::is_internal_key(logical))
        };
        match end {
            // One bounded sub-range at a time, stopping at the first user row
            // (the common case answers from the first non-empty chunk): the
            // whole range is never materialised at once (see
            // [`scan_chunk_ranges`]).
            Some(end) => {
                let mut found = false;
                for_each_scan_chunk(storage, &start, &end, |rows| {
                    found = rows.iter().any(|(k, _)| is_user_row(k));
                    !found
                })
                .await;
                found
            }
            // Only `StorageScope::whole()`'s parent scope (no prefix at all)
            // has no finite bound; a kind scope's never hits this.
            None => storage
                .entries()
                .await
                .map(|rows| rows.iter().any(|(k, _)| is_user_row(k)))
                .unwrap_or(false),
        }
    }

    /// This kind scope's own physical `(start, end)` bounds, for every
    /// caller that needs a **bounded** physical range even when the declared
    /// logical range is unbounded above (the common "one big not-yet-split
    /// tablet" case).
    ///
    /// `start` is always `physical(range.start)`. `end` is `physical(end)`
    /// when the logical range has one; when it doesn't, it is the **prefix
    /// upper bound** — post-F2b simply `[kind + 1]`, always finite for a
    /// kind scope (kind bytes top out at `0x04`). Only the un-prefixed
    /// parent scope yields `end: None`.
    #[must_use]
    pub(crate) fn physical_bounds(&self) -> (Vec<u8>, Option<Vec<u8>>) {
        let range = self.range();
        let start = self.physical(&range.start);
        let end = match range.end {
            Some(e) => Some(self.physical(&e)),
            None => prefix_upper_bound(&self.prefix),
        };
        (start, end)
    }
}

/// The smallest byte string strictly greater than every string with this
/// `prefix` — `None` if `prefix` is empty or entirely `0xFF` bytes (no finite
/// upper bound exists). See [`StorageScope::physical_bounds`]'s doc.
fn prefix_upper_bound(prefix: &[u8]) -> Option<Vec<u8>> {
    let mut out = prefix.to_vec();
    while let Some(&last) = out.last() {
        if last == 0xFF {
            out.pop();
        } else {
            *out.last_mut().expect("just checked non-empty") = last + 1;
            return Some(out);
        }
    }
    None
}

/// How many sub-ranges [`scan_chunk_ranges`] yields at least, for any range
/// that is not itself nearly empty of distinct byte values (the unit tests
/// pin this).
#[cfg(test)]
const SCAN_CHUNKS_MIN: usize = 32;

/// Partition `[start, end)` into ordered, contiguous, disjoint sub-ranges
/// that together cover it exactly, cut on the key bytes: at every
/// `p ++ [b]` strictly inside the range, for `p` the common prefix of
/// `start` and `end`, `start` through one byte past it, and `end` through
/// one byte past it. A tablet's keys lead with a Murmur3 token (ADR 0022),
/// so equal-width byte ranges hold about equal row counts; the one-byte-past
/// cuts matter because the usual range is a whole kind, `[kind]..[kind+1]`,
/// which has no byte strictly between its bounds and is cut at `[kind, b]`.
///
/// **Why this exists (soak finding, `docs/soak.md`):** the group-start scans
/// — [`StorageScope::has_data`] and [`rebuild_txn_tracker`] — used to
/// `storage.scan(start, end)` the *whole* range in one call, which
/// materialises every row at once (the LSM builds a merged map and then a
/// result `Vec`, about 1.3 KB per transaction of history). It is freed right
/// after, but the allocator keeps the high-water mark as RSS, so a node that
/// is restarted over and over ends up holding memory proportional to the
/// total history, not to what it keeps alive. Visiting one sub-range at a
/// time bounds the transient to roughly 1/256 of the data.
fn scan_chunk_ranges(start: &[u8], end: &[u8]) -> Vec<(Vec<u8>, Vec<u8>)> {
    if start >= end {
        return Vec::new();
    }
    let lcp = start.iter().zip(end).take_while(|(a, b)| a == b).count();
    let mut prefixes: Vec<&[u8]> = vec![&start[..lcp]];
    if start.len() > lcp {
        prefixes.push(&start[..=lcp]);
    }
    if end.len() > lcp {
        prefixes.push(&end[..=lcp]);
    }
    let mut cuts: Vec<Vec<u8>> = Vec::new();
    for prefix in prefixes {
        for b in 0..=u8::MAX {
            let mut cut = prefix.to_vec();
            cut.push(b);
            if cut.as_slice() > start && cut.as_slice() < end {
                cuts.push(cut);
            }
        }
    }
    cuts.sort();
    cuts.dedup();
    let mut bounds = Vec::with_capacity(cuts.len() + 2);
    bounds.push(start.to_vec());
    bounds.extend(cuts);
    bounds.push(end.to_vec());
    bounds
        .windows(2)
        .map(|w| (w[0].clone(), w[1].clone()))
        .collect()
}

/// Scan `[start, end)` one [`scan_chunk_ranges`] sub-range at a time, in key
/// order, handing each chunk's rows to `visit` (which owns them and drops
/// them before the next chunk is read). `visit` returns whether to continue.
/// A failed chunk read ends the walk, exactly as the single whole-range scan
/// this replaces treated an error: the rows seen so far are all there is.
async fn for_each_scan_chunk<S: StorageEngine>(
    storage: &S,
    start: &[u8],
    end: &[u8],
    mut visit: impl FnMut(Vec<(Vec<u8>, animus_storage::VersionedValue)>) -> bool,
) {
    for (a, b) in scan_chunk_ranges(start, end) {
        let Ok(rows) = storage.scan(&a, &b).await else {
            return;
        };
        if !visit(rows) {
            return;
        }
    }
}

/// Target size of one engine read window of a byte-capped scan (issue D-6,
/// `docs/resource-bounds.md` finding 4.3): a range whose engine estimate
/// exceeds this is split by [`scan_chunk_ranges`] (recursively) before it is
/// read, so one `StorageEngine::scan` call never materializes much more than
/// this, whatever the size of the tablet or of one hot partition.
const SCAN_WINDOW_BYTES: u64 = 1 << 20;

/// A lazy, ordered walk of `[start, end)` (physical keys) in engine read
/// windows of about [`SCAN_WINDOW_BYTES`] each. `StorageEngine::scan` takes no
/// limit, so a scan that wants only a prefix of a large range (a `Query`
/// page, the first rows of a `Scan`) would otherwise read all of it. The
/// walker splits by key bytes (`scan_chunk_ranges`), using the engine's cheap
/// `approx_bytes_in_range` to decide whether a range needs splitting; the
/// caller stops pulling windows once it has enough.
struct ScanWindows {
    /// A stack: the next window to read is the last element.
    pending: Vec<(Vec<u8>, Vec<u8>)>,
    reverse: bool,
}

impl ScanWindows {
    fn new(start: Vec<u8>, end: Vec<u8>, reverse: bool) -> Self {
        let pending = if start < end {
            vec![(start, end)]
        } else {
            Vec::new()
        };
        Self { pending, reverse }
    }

    /// The next window's rows in walk order (descending for a reverse walk),
    /// or `None` when the range is exhausted. A window may be empty.
    async fn next<S: StorageEngine>(
        &mut self,
        storage: &S,
    ) -> Result<Option<Vec<(Vec<u8>, animus_storage::VersionedValue)>>, animus_storage::StorageError>
    {
        while let Some((a, b)) = self.pending.pop() {
            if storage.approx_bytes_in_range(&a, Some(&b)).await? > SCAN_WINDOW_BYTES {
                let mut pieces = scan_chunk_ranges(&a, &b);
                if pieces.len() > 1 {
                    // The first piece to read must end up last on the stack.
                    if !self.reverse {
                        pieces.reverse();
                    }
                    self.pending.extend(pieces);
                    continue;
                }
            }
            let mut rows = storage.scan(&a, &b).await?;
            if self.reverse {
                rows.reverse();
            }
            return Ok(Some(rows));
        }
        Ok(None)
    }
}

/// Which row flavour a byte-capped scan resolves (see
/// [`RaftKvNode::scan_capped`]).
#[derive(Clone, Copy)]
enum CappedScanMode {
    /// Base scope, intents resolved as a linearizable read does.
    Base,
    /// Base scope, intents resolved as an ADR 0055 eventual read does.
    BaseStale,
    /// A non-base kind scope (committed values only).
    Kind(u8),
}

impl Default for StorageScope {
    fn default() -> Self {
        Self::whole()
    }
}

/// The data plane's Raft log command: a key-value mutation (or the election
/// no-op). Keys/values are opaque bytes; ordering + durability come from Raft.
///
/// **`fence`** (every mutating variant except `Seal`) is the leader's own
/// belief, stamped in **at propose time**, of this tablet's current key range.
/// It rides inside the command like `Cas`'s `expected` — opaque to `RaftCore`,
/// interpreted only by `apply_and_compact` — so every replica makes the
/// *identical* accept/reject decision for a given log entry, regardless of how
/// far each replica has independently progressed through learning the tablet's
/// range has changed (e.g. a metadata-driven split, ADR 0028). This is
/// deliberately **not** a locally-polled check: two replicas polling their own
/// view of "the current range" could disagree about the very same entry (one
/// has observed a split, one hasn't) and silently apply it differently — a
/// real safety violation, not just staleness. A command whose key(s) fall
/// outside its own embedded `fence` is a deterministic no-op at apply time
/// (see each apply arm's doc for the exact per-variant behavior). Every
/// existing proposer stamps `KeyRange::whole()` (unconstrained, i.e. today's
/// behavior is unchanged); a narrower fence is set only by a `*_fenced`
/// proposer, not yet used by any real caller (that lands with the
/// single-command-split integration).
///
/// **`ts`** (every mutating variant, ADR 0018 §2/PR2) is the proposing
/// leader's HLC commit timestamp, minted from its own per-group [`Hlc`] at
/// *propose* time and packed ([`hlc::pack`]) as the engine's MVCC version at
/// apply — replacing the retired `version_floor`-scaled Raft index. Riding
/// inside the log entry (like `fence`) makes apply deterministic and
/// idempotent: replay always computes the same version for the same command.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub enum KvCommand {
    /// Set `key` to `value`, iff `key` falls inside `fence` (see the type-level
    /// doc below for what `fence` means and why every replica checks it at
    /// *apply* time rather than the proposer checking it once).
    Put {
        key: Vec<u8>,
        value: Vec<u8>,
        ts: HlcTimestamp,
    },
    /// **Batch put**: set every `(key, value)` in one Raft log entry — one propose,
    /// one commit round, one apply. All keys are merged at the entry's shared HLC
    /// commit timestamp (the shared MVCC version): the keys are distinct, so
    /// per-key LWW is well-defined, and re-applying on recovery is idempotent
    /// exactly as a single `Put` is. The throughput win over N individual `Put`s is
    /// one consensus round for the whole batch instead of one per key (ADR 0017 —
    /// bulk-write batching). Within one tablet the batch is atomic (it either
    /// commits whole or not at all); a cross-tablet batch is split into one `Batch`
    /// per tablet by the caller and is not atomic across tablets (matching
    /// DynamoDB `BatchWriteItem` semantics). `fence` gates the *whole* batch: if
    /// any key falls outside it, none of the batch applies (preserves the batch's
    /// atomicity — see the type-level doc).
    Batch {
        puts: Vec<(Vec<u8>, Vec<u8>)>,
        ts: HlcTimestamp,
    },
    /// **Multi-kind atomic batch** (ADR 0041 §3/§4): like [`Batch`](Self::Batch),
    /// but every write names the **row kind** whose scope it lands in, and may
    /// be a tombstone (`None`) as well as a put.
    ///
    /// This is the primitive secondary-index maintenance rests on. A single
    /// entry writes the base row, its LSI rows, the partition's GSI footprint
    /// and a change-log record — and, critically, *deletes the stale LSI rows
    /// the overwrite invalidated* — as one Raft log entry: one propose, one
    /// commit round, one apply. An LSI is strongly consistent precisely because
    /// its rows commit in the same entry as the base row they derive from, and
    /// a change record can never be lost relative to the write it describes.
    ///
    /// Every kind of one tablet shares that tablet's single `KeyRange`, so one
    /// `fence` gates them all; as with `Batch` it gates the **whole** entry, or
    /// partial application would break exactly the atomicity this exists for.
    /// Keys are logical (token-leading, ADR 0022) — the kind selects the scope,
    /// it is never part of the key.
    ///
    /// **The ADR 0046 "evaluate at leader" apply-time OCC seatbelt this
    /// variant used to carry (`conditions: Vec<(Vec<u8>, Option<Vec<u8>>)>`)
    /// is deleted (ADR 0054 step 4b).** It existed to guard the window
    /// between `animusd`'s leader-side write evaluator reading an item and
    /// its own propose call — a window that no longer exists once every
    /// producer evaluates inside apply instead (`KvCommand::KindEval` for
    /// single-item writes since step 3, `KvCommand::TxnStage::pending` for
    /// transactional ones since step 4a). Every remaining `KindBatch`
    /// producer (the restore driver, index backfill, the TTL/backup-cursor
    /// bookkeeping writers) commits precomputed bytes with no condition of
    /// its own, so there is nothing left to guard. See ADR 0054's own
    /// closing amendment for the full account.
    KindBatch {
        /// `(row kind, logical key, value)` — `None` writes a tombstone.
        writes: Vec<KindWrite>,
        /// **Change-log records** to append in the same entry, each a
        /// `(key prefix, encoded record)` pair (empty = none).
        ///
        /// Each key is completed at **apply** as `prefix || hlc::pack(ts) ||
        /// ordinal` (issue #852), using this entry's own commit timestamp,
        /// and it lands in the [`KIND_CHANGE`] scope. The proposer
        /// deliberately cannot supply the `ts` half of that suffix: `ts` is
        /// minted inside `propose_ordered` and is the only timestamp that
        /// agrees with the entry's commit order, so letting an edge guess it
        /// would silently break the ordering the log exists to provide (ADR
        /// 0041 §4a — DynamoDB Streams reads these in commit order). Making
        /// it structural also means the record can never be keyed
        /// inconsistently across replicas. **A `Vec`, not an `Option`, since
        /// ADR 0049's Train A rung-1 fixup**: a marker-table
        /// `BatchWriteItem` commits one entry per tablet carrying every
        /// item's base row *and* every item's marker record — the
        /// entry-granularity throughput contract the plain `Batch` path had
        /// (one entry per tablet, one WAL record, one apply), which per-item
        /// `KindBatch` proposals were measured to break (the
        /// `backfill_seeder` populate-then-backfill regression). Records in
        /// one entry share the entry's `ts`, and their per-item prefixes
        /// (`token || escape(pk)`) are **not** guaranteed distinct either —
        /// two items sharing a partition key (differing only by sort key)
        /// share the identical prefix too, a collision issue #852 also
        /// found and fixed by the same mechanism: `ordinal`
        /// (`materialize_derived`'s own zero-based index into this list) is
        /// what keeps every completed key unique, regardless of whether the
        /// tie is only in `ts` or in the whole prefix as well.
        change_log: Vec<(Vec<u8>, Vec<u8>)>,
        ts: HlcTimestamp,
    },
    /// **Self-contained evaluated write** (ADR 0054 step 2). Unlike
    /// [`KindBatch`](Self::KindBatch), which carries the LEADER's
    /// precomputed result bytes plus an apply-time OCC seatbelt against the
    /// item having gone stale in the propose→apply window, this variant
    /// carries the *operation* — apply reads the tablet's own current
    /// committed item at this item's base key **in commit order** (the
    /// position this entry's own log index fixes), evaluates `condition`
    /// and `op` against exactly that state, derives the LSI rows and
    /// change-log record (`animus_item::derive_kind_writes`), and writes —
    /// all at one point in a total order, where no stale before-image can
    /// exist. See ADR 0054's Decision section (mechanisms 1-3) for the full
    /// design this variant implements.
    ///
    /// **`schema` is this write's frozen schema slice** (ADR 0054
    /// mechanism 1) — built from the leader's own read of replicated
    /// `Metadata` at PROPOSE time (`animusd::dynamo::write_schema_for`,
    /// mirroring `schema_for`'s own read), never re-read at apply: apply
    /// has no catalog access at all — see [`WriteSchema`]'s own doc for why
    /// that is a structural boundary, not an omission (a live read here
    /// would let two replicas of the same entry derive different index
    /// rows against different catalog versions and diverge).
    ///
    /// `pk`/`sk` identify the item; apply derives its own base key and ADR
    /// 0022 partition token from them (this crate depends on
    /// `animus-tablet`, so there is no reason to also carry a
    /// leader-computed token the way `KindBatch.writes`' keys do — deriving
    /// it fresh on every replica costs nothing and removes a
    /// leader-computed value that could disagree with `pk` in principle).
    /// `condition` is the client's own richer `ConditionExpression`
    /// (unlike `KindBatch.conditions`' byte-level OCC pairs — this variant
    /// needs no seatbelt at all, since apply's own read already IS the
    /// current state, not a leader's stale echo of it). `ttl_expired`
    /// stamps the derived change record's own flag exactly like
    /// `kind_writes_for_item`'s trailing parameter (ADR 0051 §7).
    ///
    /// **The apply-time outcome** (`KindBatchOutcome`, recorded in the same
    /// bounded, replicated `KindBatchOutcomes` map every `KindBatch` uses —
    /// see that type's own doc): `Applied` on success; `ConditionFailed`
    /// when `condition` evaluates to `Ok(false)` (a routine
    /// `ConditionalCheckFailedException`-shaped no-op) OR when the base key
    /// currently holds an unresolved intent from a concurrent transaction
    /// (ambiguous — never guess at "the current committed value", mirroring
    /// `KindBatch.conditions`' and `Cas`'s identical discipline for a
    /// foreign intent; the proposer's cue is the same as any other no-op:
    /// retry); `Sealed` when the base key falls in a frozen split parent's
    /// closed range, exactly like `KindBatch`; and the new
    /// [`KindBatchOutcome::Rejected`] when `condition.evaluate` returns
    /// `Err` (a domain-violation `ValidationException`, e.g. `size()` on
    /// the wrong type — distinct from a false condition) or `op`'s own
    /// `Update` folds via `animus_item::apply_update` and that returns
    /// `Err` (a malformed update, a type mismatch, or the post-update item
    /// exceeding the size cap — also `ValidationException`-shaped today).
    /// Every replica computes the identical decision (no clock/RNG beyond
    /// this entry's own `ts`, minted once at propose and carried in the
    /// log like every other mutating variant's).
    ///
    /// **The result payload** (old/new image) is deliberately NOT part of
    /// the outcome above — see [`RaftKvNode::propose_kind_eval`]'s own doc
    /// for why it lives in a separate, leader-local, never-replicated slot
    /// map instead (ADR 0054 mechanism 3: a follower never needs it, and
    /// attaching it to the replicated outcome would grow every follower's
    /// memory for a value nobody there reads).
    ///
    /// **Live since ADR 0054 step 3 — this is now the production
    /// single-item write path.** (An earlier revision of this doc called
    /// the variant "UNWIRED as of this PR"/"no production caller yet",
    /// true only for the PR that first introduced it, ADR 0054's
    /// Sequencing step 2; that PR landed the apply-time evaluation, the
    /// outcome mapping, and the leader-local result-slot plumbing ahead of
    /// its own cutover so each was `SimEnv`-tested in isolation first,
    /// each independently revertible. Step 3 then cut `kind_write_item_at_
    /// leader` (`animusd::dynamo`) over to `cp_kind_eval_local`
    /// (`animusd::write_path`), which is the sole production caller of
    /// [`RaftKvNode::propose_kind_eval`] today.)
    KindEval {
        schema: WriteSchema,
        pk: AttributeValue,
        sk: Option<AttributeValue>,
        op: KindEvalOp,
        condition: Option<ConditionExpression>,
        ttl_expired: bool,
        ts: HlcTimestamp,
    },
    /// **Batched sibling of [`KindEval`](Self::KindEval)** (ADR 0049's
    /// batched-`BatchWriteItem`-images amendment, issue #996 layer 1): ONE
    /// Raft entry carrying `N` independent evaluate-at-apply item writes
    /// for the SAME tablet, all sharing this entry's own `ts` — exactly
    /// the entry-granularity throughput contract [`KindBatch`](Self::
    /// KindBatch)'s own multi-item `change_log` already established (one
    /// entry per tablet per `BatchWriteItem` call, never one per item).
    /// Every [`KindEvalEntry`] is independent: apply evaluates each one in
    /// order (see the apply arm's own doc for the exact sequence) against
    /// the tablet's current committed state, and one item's
    /// `ConditionFailed`/`Rejected` outcome never aborts its siblings —
    /// only a whole-entry seal (below) vetoes every item at once.
    ///
    /// **Two outcome channels, one per grain, mirroring [`KindEval`](Self::
    /// KindEval)'s own split**: the replicated [`KindBatchOutcome`] records
    /// exactly ONE `Applied`/`Sealed{key}` for the WHOLE entry (never a
    /// per-item breakdown — every item shares one tablet, so a `Freeze`
    /// either sealed all of them or none, and `classify_kind_batch_
    /// outcome`/`kind_batch_confirm_superseded` (`animusd`) only ever need
    /// "did this entry commit and apply," reused verbatim); the per-item
    /// `Applied { old, new } | ConditionFailed | Rejected { code, message }`
    /// breakdown ([`KindEvalItemResult`], in order) lives in a SEPARATE,
    /// leader-local, never-replicated [`KindEvalBatchResults`] slot map —
    /// putting it in the replicated outcome would grow every follower's
    /// bounded retention map with full item images for entries only the
    /// proposer ever reads back, the identical argument [`KindEvalResults`]'
    /// own doc already makes for the singular variant.
    ///
    /// **Same-key duplicates within one entry (a plain `BatchWriteItem`
    /// call has no duplicate-key validation today — see `animus-dynamo`'s
    /// `decode_batch_write`) are resolved two ways at once, neither of
    /// which re-flushes per item.** This is genuinely NEW apply logic — no
    /// existing command needed it before: `TxnResolve`'s own multi-key
    /// commit loop is guaranteed distinct keys by `TransactWriteItems`'s
    /// own wire-level validation, so it never had to consult its own
    /// in-flight writes mid-loop.
    /// 1. **The READ side**: an in-apply overlay (`BTreeMap<base_key,
    ///    Option<Item>>`) consulted before `storage.get`, so a later item
    ///    sharing an earlier item's key evaluates against that earlier
    ///    item's own `new` image, never a stale/absent read.
    /// 2. **The WRITE side**: every item in one entry shares this entry's
    ///    single `ts`, so two writes to the SAME physical key both carry
    ///    the identical MVCC version — and [`StorageEngine::merge`]'s
    ///    per-key LWW takes effect only when its version is STRICTLY
    ///    greater than the key's current latest, so without a fix the
    ///    engine would silently keep the FIRST push and drop the second,
    ///    the opposite of last-write-wins. The apply arm collapses this
    ///    entry's own accumulated writes to at most one op per physical
    ///    key, keeping the LAST one, right before they are queued for the
    ///    engine (see the arm's own doc for why this is sound — `pending`
    ///    holds exactly this entry's own writes at that point).
    ///
    /// Together these preserve today's (undocumented, previously
    /// accidental) last-write-wins-by-submission-order behavior for a
    /// duplicate key — before this variant existed, each item of a
    /// `BatchWriteItem` call was its own Raft entry at its own,
    /// strictly-increasing `ts`, so a later duplicate naturally overwrote
    /// an earlier one at the storage layer with no special-casing needed.
    ///
    /// **No production caller as of this PR** — `animusd`'s
    /// `BatchWriteItem` images-carrying arm adopts it in the stacked
    /// follow-up (layer 2).
    KindEvalBatch {
        entries: Vec<KindEvalEntry>,
        ts: HlcTimestamp,
    },
    /// **Split-build seed batch** (ADR 0050 Train B rung 4, fork F3): a chunk
    /// of the parent tablet's rows proposed into a **child** group's own log
    /// by the split-build driver, applied as **version-carrying merges** —
    /// the `install_engine_image` semantics as a proposable command. Each row
    /// is `(kind index, logical key, stored bytes or tombstone, MVCC
    /// version)`; the stored bytes are the parent engine's value **verbatim**
    /// (envelope tag included — a staged intent copies as an intent, fork
    /// F7), and apply merges at the **carried** version, never this entry's
    /// own `ts`, so re-proposing a chunk is an idempotent no-op and a row
    /// updated on the parent mid-build wins by per-key LWW on the child too.
    ///
    /// Deliberately emits **nothing** into the child's change log — this is
    /// history transfer, not new mutation (a stream consumer already saw
    /// these records in the parent's own shards; re-emitting them is the
    /// #220 duplication class by construction). `fence` follows the standard
    /// whole-batch convention (`Batch`'s all-or-nothing): every logical key
    /// must fall inside the child's immutable declared range — the driver
    /// filters by construction, so a violation is a driver bug surfacing as
    /// a loud no-op, never a partial install. Apply additionally
    /// **witnesses** the batch's highest carried version into the group's
    /// HLC (the snapshot-install discipline) so a child leader's own future
    /// mints strictly exceed every copied row.
    SeedBatch {
        /// Raw engine rows, opaque to this command — see [`SeedRow`].
        rows: Vec<SeedRow>,
        ts: HlcTimestamp,
    },
    /// Remove `key` (a tombstone in the engine), iff `key` falls inside `fence`.
    Delete { key: Vec<u8>, ts: HlcTimestamp },
    /// **Linearizable compare-and-swap**: set `key` to `value` iff the key's
    /// current committed value equals `expected` (`None` == "only if absent")
    /// *and* `key` falls inside `fence`. Evaluated at *apply* time against the
    /// engine's committed state, in commit order, so every replica makes the
    /// identical accept/reject decision (no clock/RNG) — and two CAS racing
    /// from the same `expected` have exactly one winner (whichever Raft
    /// ordered first). The outcome is recorded in driver state keyed by the
    /// entry's log index for the proposer to read; a fenced-out CAS records
    /// `false` (see the apply-time fence check's doc for why).
    Cas {
        key: Vec<u8>,
        expected: Option<Vec<u8>>,
        value: Vec<u8>,
        ts: HlcTimestamp,
    },
    /// **Split-cutover freeze** (ADR 0050 Train B rung 5, stage 3): the
    /// terminal whole-range close of a split parent, proposed
    /// into the **parent's** own log by the split-build driver once the
    /// build has converged. After this entry applies, the parent group
    /// rejects every later-ordered mutating command — its apply pushes
    /// `(KeyRange::whole(), ts)` into the same in-memory sealed set every
    /// fence+seal apply gate already consults (zero new per-command gating
    /// code), persists the identical durable seal marker (`seal.rs`) so a
    /// restarted/compacted group stays frozen, and latches the driver-level
    /// `frozen` flag the propose-side refusals read
    /// ([`RaftKvNode::is_frozen`]). Linearizable reads keep serving — the
    /// frozen state IS current, since nothing anywhere accepts writes for
    /// the range until cutover activates the children. The freeze's own log
    /// position defines the final state the build's final tail pass ships.
    /// Idempotent: a duplicate `Freeze` on an already-frozen group applies
    /// as a no-op (no second marker write, no second sealed-set entry). No
    /// `fence`, exactly like `Seal` — it never touches user data and is
    /// itself the authority tightening what future entries may do.
    ///
    /// **What stays proposable on a frozen group**: `ReadCeiling` (the read
    /// path's own liveness — reads keep serving), `Seal` (no production
    /// caller), `NoOp`, and `Freeze` itself. `TxnCommit`/`TxnAbort` are
    /// refused at propose time but an entry already appended in the
    /// freeze's own append-to-apply sliver applies normally (harmless: the
    /// decision's resolves carry the outcome explicitly, and the child's
    /// copied record is decided post-cutover by the coordinator's own
    /// retry — see rung 5's e2e).
    Freeze { ts: HlcTimestamp },
    /// **In-place split fork** (ADR 0058 Train 2 rung 3, Stage 3): the
    /// single-entry atomic mint that forks this parent group into two
    /// children, proposed into the **parent's own log** by the parent's
    /// leader once every learner added for the split (the union of both
    /// children's placement-chosen homes, added by the host reconciler once
    /// the control plane records the in-place split intent — see
    /// `animus_tablet::InPlaceSplitIntent`) has caught up.
    ///
    /// At apply, on **every** replica (voter and learner alike — this is
    /// why Stage 2 catches every learner up before this is ever proposed),
    /// this entry is simultaneously:
    ///
    /// - **The ordering fence**: it pushes `(KeyRange::whole(), ts)` into
    ///   the SAME sealed-range set + `frozen` latch [`KvCommand::Freeze`]'s
    ///   apply arm uses (this crate's existing apply-time seal discipline,
    ///   reused verbatim, not reimplemented) — no subsequent entry in the
    ///   parent's own log describes state either child inherits. A
    ///   later-ordered user mutation is rejected exactly like a frozen
    ///   copy-based parent's would be (`RaftKvNode::is_frozen`); the two
    ///   workflows never coexist on one tablet (selected by the operator's
    ///   split-mode flag), so sharing the flag is safe.
    /// - **The durable fork marker** (`split.rs`, mirroring `seal.rs`'s
    ///   marker discipline): `split_key` and both `children` are merged
    ///   into an engine-global key so a restart — even after log
    ///   compaction — can rediscover the fork (`RaftKvNode::pending_split`).
    ///   Idempotent: a duplicate apply over an already-forked group (a
    ///   WAL-replay re-application) writes nothing a second time, mirroring
    ///   `Freeze`'s own idempotent-if-already-frozen check.
    ///
    /// **What this entry's apply does NOT do**: materialize the two
    /// children's engines, or bootstrap their Raft groups. That
    /// higher-level work — the SSTable-level clone-then-trim and the
    /// group-mint-at-apply proper — happens **outside** this sync,
    /// I/O-free apply path, in the per-node host reconciler
    /// (`host::Reconciler`, ADR 0031), which discovers a pending fork via
    /// [`RaftKvNode::pending_split`] the same way it discovers every other
    /// hosted-tablet fact. This mirrors this crate's existing
    /// sync-core/async-driver split (the core agrees order; a driver does
    /// the I/O) one level up, applied to the whole tablet lifecycle instead
    /// of one Raft group — see `host.rs`'s own doc.
    SplitTablet {
        /// The key the parent's range splits at (left half first).
        split_key: Vec<u8>,
        /// Exactly two children, left half first — the SAME
        /// `(id, replicas)` pairs the control plane's
        /// `MetaCommand::BeginSplitInPlace` recorded, so every replica
        /// derives identical child configs from identical inputs (this
        /// entry's own `children` field plus the parent's own Raft
        /// membership at this log position needs no further coordination).
        children: [SplitChild; 2],
        ts: HlcTimestamp,
    },
    /// **Logged read ceiling** (ADR 0018 §2/PR2b — see `ceiling.rs`'s module
    /// doc): proposed by a group's own leader, through its **own** Raft log,
    /// when it wants to serve a read at or above the highest ceiling
    /// currently committed for this group. Apply is a no-op against the
    /// engine's *scoped* data (no fence, like `Seal` — a ceiling carries no
    /// keys to gate): it only advances the driver's `committed_ceiling`
    /// watermark and (durability across compaction, see `ceiling.rs`)
    /// merges a marker value at this tablet's ceiling key. **Internal
    /// only** — proposed exclusively by a group's own leader in its own
    /// read path (`RaftKvNode::ensure_ceiling_above`), never forwarded from
    /// a client, so no `animusd` command-relay allowlist needs updating
    /// (grepped: `animusd` never matches on individual `KvCommand`
    /// variants — every client-facing propose goes through `RaftKvNode`'s
    /// own `put`/`get`/`cas`/`scan` methods, not a raw command).
    ReadCeiling { ts: HlcTimestamp },
    /// **Transaction stage** (ADR 0018 §2, PR3/PR4 — see `txn.rs`'s module
    /// doc): merge every entry of `writes` as an `Envelope::Intent`
    /// (carrying `record_table` alongside `record_key`, ADR 0018 §2/PR4, so
    /// a reader that can't resolve the intent locally knows which table's
    /// tablet to route a status query to) and, **iff `is_anchor`**,
    /// additionally create/refresh `txn_id`'s `Pending` record at
    /// `record_key` itself. `fence` gates the **whole** stage — every write
    /// key, plus `record_key` when `is_anchor` — atomically: any single key
    /// falling outside it (or an already-sealed range) makes the entire
    /// entry a no-op, matching `Batch`'s all-or-nothing semantics (a
    /// partial stage would let a reader observe some of a transaction's
    /// intents but not others).
    ///
    /// **A target key already holding an unresolved intent from a
    /// *different* transaction also makes the whole entry a no-op (ADR
    /// 0018 §2/PR6, task #16's fix)** — writers **push** intents (CRDB's
    /// term for this), never silently overwrite one. This closes a real
    /// durability hole a corpus depth run found: overwriting a
    /// still-undecided-at-the-time intent doesn't erase it (MVCC keeps it
    /// as an older version), and if the *overwriting* transaction later
    /// aborts, its restore does a **one-hop-back** `get_at` that can land
    /// on that stale intent instead of a genuinely committed value or true
    /// absence — a chain a later correct resolve can never repair (its
    /// commit's own ts is lower than the wrong restore's, so LWW loses).
    /// Chasing the version chain back multiple hops to fix this on the
    /// *read* side was considered and rejected: an intermediate hop
    /// skipped over could belong to a transaction that *later* commits,
    /// and that transaction's own eventual resolve-rewrite would then lose
    /// to the restore's higher ts the same unrepairable way — the
    /// corruption moves, it doesn't go away. Rejecting the overwrite at
    /// **apply time** instead makes the corrupt chain structurally
    /// unrepresentable: a target key can only ever hold at most one txn's
    /// unresolved intent at a time, so an abort-restore's one-hop lookback
    /// is now *always* sound (genuinely committed, or genuinely absent —
    /// never another live intent). A plain `Put`/`Batch`/`Cas` over a
    /// foreign intent is **not** rejected (analyzed safe — see `txn.rs`'s
    /// module doc for the argument: it's a genuine overwrite serialized
    /// strictly after the intent's own transaction, so that transaction's
    /// eventual resolve-rewrite correctly loses to it via ordinary LWW,
    /// and a snapshot read below the overwrite's ts still correctly
    /// resolves the buried intent). Same-txn re-staging (a WAL-replay
    /// re-application, or an ordinary duplicate stage) is not blocked —
    /// matched by `txn_id` equality, never by mere presence of *an*
    /// intent. The rejected caller (the coordinator, or a recovery pusher)
    /// must push the blocking transaction (`txn_record_view`/`txn_recover`
    /// on it, using the blocker's own `txn_id` this no-op makes newly
    /// visible — the routing info is already carried by
    /// `IntentInfo`/`FastRead::Foreign` for exactly this purpose) and
    /// retry, bounded, before giving up — mirroring what a *read* already
    /// does against a foreign pending intent.
    ///
    /// **`is_anchor: false`** (ADR 0018 §2/PR4 — a non-anchor participant's
    /// own stage in a multi-participant 2PC) merges intents only:
    /// `record_key`/`record_table` name the **anchor's** record, which
    /// lives in a different tablet's (indeed possibly a different table's)
    /// keyspace entirely and is never checked against this group's own
    /// `fence` or written here — only `writes`' own keys are. `spans` is
    /// unused in this case (it only ever feeds a locally-created
    /// `TxnRecord`, which a non-anchor stage never creates).
    ///
    /// **`is_anchor: true`** (the single-participant degenerate case, PR3,
    /// and a multi-participant transaction's anchor tablet, PR4) is
    /// byte-for-byte PR3's original behavior: `record_key` must itself
    /// fall inside `fence` (it is this tablet's own reserved key), and a
    /// fresh `Pending` `TxnRecord` is created there alongside the intents.
    ///
    /// **`spans` (ADR 0018 §2/PR5)**: `(table, span)` pairs for **every**
    /// key this transaction stages anywhere — every participant's writes,
    /// the anchor's own included — not just this stage's own `writes`. Only
    /// meaningful (and only ever stored, into the freshly-created
    /// `TxnRecord::intent_spans`) when `is_anchor`; a non-anchor stage
    /// passes an empty `Vec` (it never creates a record). This is what lets
    /// PR5's recovery push learn which *other* tablets/tables a
    /// transaction touched from the anchor's record alone — closing a real
    /// gap PR3/PR4 left open (see `txn::TxnRecord::intent_spans`'s doc for
    /// the full account).
    ///
    /// **`conditions` (ADR 0018 §2 apply-time write-key conditions
    /// amendment)**: `(key, expected)` pairs — `expected: Some(bytes)` means
    /// `key`'s current *committed* value (envelope-unwrapped, the same
    /// read discipline `Cas` uses) must equal `bytes` exactly; `None` means
    /// it must be absent. Deliberately **byte-level OCC, not a rich
    /// expression** — this crate speaks bytes; a caller (the Dynamo edge)
    /// evaluates its own richer `ConditionExpression` against a pre-read and
    /// compiles the result to "the value must still be exactly what I read"
    /// before it ever reaches here. Every `key` here is expected to also be
    /// one of `writes`' own keys (an **own-key** condition on a value this
    /// same stage is about to write) — a condition on a key this
    /// transaction does *not* write has no self-referential-stall problem
    /// to solve and belongs in the ordinary cross-key `cp_txn` precondition
    /// mechanism instead (re-read once before staging, once before the
    /// commit decision — see `animusd::ClientCtx::cp_txn`'s doc). **Any**
    /// condition failing no-ops the *whole* stage, composing with the
    /// existing fence/seal/foreign-intent whole-or-nothing behavior — see
    /// this variant's apply arm and [`StageOutcome`] for how a caller learns
    /// *which* reason a stage no-op'd for.
    ///
    /// **ADR 0046 A1 ("materialize-at-resolve")**: each `writes` entry is a
    /// [`txn::TxnWrite`], carrying not just `key`/`value` but also an
    /// optional derived kind-scope payload (`kind_writes`/`change_log`) —
    /// evaluated at THIS participant's own leader at stage time (ADR 0046
    /// Decision 1, U3). The payload rides inside the write's own
    /// [`txn::Envelope::Intent`], opaque until `TxnResolve`'s commit branch
    /// materializes it at its own resolve ts via the shared
    /// `materialize_derived` helper — see `TxnWrite`'s doc for the full
    /// argument (and why intent-staging a kind scope directly, ADR 0046
    /// Decision 2, is rejected). Apply validates every `kind_writes` key
    /// leads with its own write's `key`'s partition token (ADR 0022) —
    /// a validated rejection (folded into this stage's structural `Fenced`
    /// outcome), never an `assert!`, since this payload is wire-reachable
    /// (via `ClientRequest::TxnPrepare`).
    ///
    /// **ADR 0054 step 4a — `TxnWrite::pending` moves evaluation from the
    /// leader (pre-propose) to right here (at apply, in commit order).**
    /// A write whose `pending` field is `Some` carries no `value`/
    /// `kind_writes`/`change_log` of its own at propose time; this arm
    /// evaluates `condition`/`op` fresh against the key's current
    /// committed value (drained from the pending run first, same as the
    /// byte-OCC `conditions` check just above) and derives them via the
    /// same `evaluate_kind_eval` core `KvCommand::KindEval` uses — closing
    /// the propose→apply staleness window for a transactional write the
    /// identical way this ADR already closed it for the ordinary write
    /// path. A rejection folds into [`StageOutcome::ConditionFailed`] or
    /// the new [`StageOutcome::Rejected`]; either way the WHOLE stage
    /// no-ops, matching this variant's existing whole-or-nothing
    /// discipline. See [`txn::TxnWrite::pending`]'s own doc for the full
    /// design, including the same-txn-replay discipline this needs.
    TxnStage {
        txn_id: TxnId,
        record_key: Vec<u8>,
        record_table: String,
        is_anchor: bool,
        writes: Vec<txn::TxnWrite>,
        spans: Vec<(String, KeyRange)>,
        conditions: Vec<(Vec<u8>, Option<Vec<u8>>)>,
        ts: HlcTimestamp,
    },
    /// **Transaction commit**: flip `txn_id`'s record at `record_key` to
    /// `Committed { commit_ts: ts }` iff currently `Pending` (a re-apply at
    /// the identical `ts` is an idempotent no-op; a *different* `ts` on an
    /// already-committed record, or committing an already-aborted one, is
    /// a protocol-bug hard assert — see `apply_and_compact`'s arm). No
    /// `fence`, deliberately, like `Seal`/`ReadCeiling`: a 2PC decision
    /// must be durable and final regardless of any later range change, and
    /// this only ever touches the record key itself, never user data. A
    /// missing record (the stage never landed — fenced/sealed out) is a
    /// silent no-op, matching this crate's fence-miss doctrine.
    ///
    /// **Seal-blind, by design and forever**: this legacy variant applies on an
    /// already-sealed range exactly as every pre-R-01 binary did. The
    /// seal-checked behaviour lives in [`TxnCommitSealChecked`](Self::
    /// TxnCommitSealChecked), which proposers emit once `Gate::TxnSealChecked`
    /// is open (ADR 0018's 2026-10-09 amendment).
    TxnCommit {
        txn_id: TxnId,
        record_key: Vec<u8>,
        ts: HlcTimestamp,
    },
    /// **Transaction abort**: the `Aborted` dual of `TxnCommit` — see its
    /// doc for the fence/idempotency/protocol-bug-assert argument, which
    /// applies identically here.
    ///
    /// **`orphan_created_ts` (ADR 0018 §2/PR5's orphan-record fix)**: `None`
    /// is the ordinary case above (a missing record is a silent fence-miss
    /// no-op). `Some(created_ts)` is a **recovery pusher that found no
    /// record at all** — a real, already-acknowledged possibility (the
    /// anchor's own `TxnStage` can silently no-op at apply on a fence/seal
    /// miss, exactly like a participant's stage already could, PR4, even
    /// though the coordinator went on to stage participants successfully).
    /// In that case apply **synthesizes** a fresh `TxnRecord` directly in
    /// the `Aborted` state (a CRDB-style "abort tombstone") using
    /// `created_ts` as its `created_ts` field (the pusher's only
    /// trustworthy substitute — see `IntentInfo::version`'s doc) and empty
    /// `intent_spans` (unknown — a documented residual, see
    /// `apply_and_compact`'s arm). This is always safe: it can never
    /// resurrect or clobber a record that already exists (that path is
    /// unchanged, `Some`/`None` alike), and a late-arriving genuine anchor
    /// `TxnStage` for the same `txn_id` finds this tombstone and no-ops
    /// instead of overwriting it back to `Pending` (`KvCommand::TxnStage`'s
    /// own resurrection guard).
    TxnAbort {
        txn_id: TxnId,
        record_key: Vec<u8>,
        ts: HlcTimestamp,
        orphan_created_ts: Option<HlcTimestamp>,
    },
    /// **Seal-checked transaction commit** (ADR 0018's 2026-10-09 amendment,
    /// R-01; `Gate::TxnSealChecked`, cluster version 4). Identical to
    /// [`TxnCommit`](Self::TxnCommit) **except** that apply treats a record
    /// key inside a range this group has already sealed (the whole-range seal
    /// a `Freeze` or the in-place `SplitTablet` fork applies) as a
    /// deterministic no-op, like every other mutating arm: the children of a
    /// fork are cloned from the parent's CURRENT engine, asynchronously and
    /// per replica, so a decision ordered after the fork entry used to land
    /// in the clone of the replicas that cloned late and not in the others
    /// (replica-divergent children, and an acked commit the record's real
    /// owner never saw). The proposer re-routes the same decision to the
    /// child that now owns the record (`txn_decide_anchor_retrying`).
    ///
    /// **Why a separate variant, not a change to `TxnCommit`**: apply never
    /// branches on a gate (ADR 0073 decision 4) and an old voter applying the
    /// identical entry must reproduce the old outcome, so the behaviour
    /// travels in the entry. The legacy variants keep their original
    /// seal-blind apply forever (an entry an older binary committed must
    /// replay identically); proposers emit these only once the gate is open
    /// ([`gates`]), i.e. once every voter can decode and apply them.
    TxnCommitSealChecked {
        txn_id: TxnId,
        record_key: Vec<u8>,
        ts: HlcTimestamp,
    },
    /// **Seal-checked transaction abort**: the `Aborted` dual of
    /// [`TxnCommitSealChecked`](Self::TxnCommitSealChecked) (including the
    /// `orphan_created_ts` tombstone case, which is also a no-op on a sealed
    /// range: the synthesized record would otherwise land in a parent that no
    /// longer owns it).
    TxnAbortSealChecked {
        txn_id: TxnId,
        record_key: Vec<u8>,
        ts: HlcTimestamp,
        orphan_created_ts: Option<HlcTimestamp>,
    },
    /// **Transaction resolve**: for each key in `keys` still holding
    /// `txn_id`'s intent, rewrite it to its final form per `outcome` —
    /// committed: the staged value (or a tombstone, for a staged delete)
    /// at `ts`; aborted: the value this key held immediately before the
    /// intent, restored forward at `ts` (never a tombstone, which would
    /// incorrectly shadow that older value — see `txn.rs`'s module doc). A
    /// key whose stored value is no longer that exact intent (already
    /// resolved, or overwritten by something newer) is left untouched —
    /// idempotent on WAL replay.
    ///
    /// **`fence` (ADR 0018 §2 write-loss amendment — Bug 3).** Originally
    /// this variant carried none, on the theory that "every key here was
    /// already fence-checked at `TxnStage` time." That reasoning has a
    /// gap: it assumes `keys` can only ever be a set this exact tablet
    /// already staged — true for every *in-crate* caller, but not
    /// something this type enforces, and `animusd`'s own coordinator
    /// found the counterexample. `ClientCtx::recovery_resolve` used to
    /// group a transaction's participants by table name alone (no tablet
    /// dimension), so a split table's two different tablets' keys could
    /// end up bundled into one `TxnResolve` proposed against whichever
    /// tablet the *first* key in the bundle belonged to. With no fence
    /// here, that tablet applied the resolve for a key it doesn't own —
    /// onto the *same physical key* another tablet of the same table
    /// separately maintains (ADR 0028: a table's tablets share one
    /// `StorageScope` prefix) — stamped with the wrong tablet's own clock.
    /// The owning tablet's own clock never learns of that foreign version
    /// and can never mint above it again: every future write to that key
    /// silently loses the per-key LWW race in `StorageEngine::merge`,
    /// forever (the acked-write-loss symptom this amendment fixes). The
    /// coordinator-side grouping bug is fixed at the source, but `fence`
    /// here is the structural seatbelt: **identical semantics to
    /// `TxnStage`'s own fence** (stamped from the proposing group's live
    /// `scope_range()`, checked whole-or-nothing against every key in
    /// `keys` at apply, rejecting the whole entry rather than partially
    /// applying it) — so a caller that makes the identical mistake again,
    /// today or in the future, is rejected here instead of silently
    /// corrupting a foreign key.
    ///
    /// **`outcome` is carried explicitly (ADR 0018 §2/PR4), not
    /// re-derived by reading `record_key` locally** (PR3's original
    /// shape): a non-anchor participant's own `keys` never share this
    /// tablet's scope with the record (see `KvCommand::TxnStage`'s
    /// `is_anchor` doc) — the record lives on the anchor's tablet only, so
    /// this group has no local copy to read at all. The coordinator (or,
    /// for the single-participant degenerate case, this same group acting
    /// as its own coordinator) already knows the decision by the time it
    /// proposes a resolve — it just committed/aborted the record itself,
    /// or learned the outcome from whoever did — so threading it through
    /// here removes the local-record dependency entirely, uniformly for
    /// every participant including the anchor.
    TxnResolve {
        txn_id: TxnId,
        record_key: Vec<u8>,
        keys: Vec<Vec<u8>>,
        outcome: txn::TxnOutcome,
        ts: HlcTimestamp,
    },
    /// **Settle decided records** (ADR 0018's 2026-10-27 amendment, issue
    /// #1380; `Gate::TxnSettled`, cluster version 10). For each
    /// `(txn_id, record_key)` whose record on this group is decided
    /// (`Committed`/`Aborted`), rewrite it as a **Settled stub**
    /// ([`txn::TxnStatus::Settled`]: the decided outcome kept, `intent_spans`
    /// dropped, `ts` stamped as `settled_ts`) and retire it from this
    /// replica's tracker. The proposer (`animusd`'s decided pass) emits an
    /// entry only after `txn_verify_staged` showed that no participant holds
    /// an intent for the transaction any more, so nothing is left to resolve
    /// and a restart never re-resolves it. Apply never branches on that
    /// premise (it cannot see other tablets); per entry it is a deterministic
    /// no-op when the record is absent, `Pending`, already `Settled`, belongs
    /// to another transaction, or its key lies in a range this group has
    /// sealed. Applying on every replica is what drains a follower's tracker.
    TxnSettle {
        entries: Vec<(TxnId, Vec<u8>)>,
        ts: HlcTimestamp,
    },
    /// **Reap Settled stubs** (ADR 0018's 2026-10-27 amendment, issue #1380;
    /// `Gate::TxnSettled`): delete the record of each `(txn_id, record_key)`
    /// whose record is `Settled` and was settled at least
    /// [`TXN_SETTLED_REAP_AGE`] (in HLC wall time) before this entry's `ts`.
    /// The age test is part of apply, not the proposer's say-so, so a buggy or
    /// stale proposer can never delete a young stub: any other entry (absent,
    /// not `Settled`, too young, sealed range, other transaction) is a
    /// deterministic no-op.
    TxnReap {
        entries: Vec<(TxnId, Vec<u8>)>,
        ts: HlcTimestamp,
    },
    /// The leader's no-op-on-election (Raft); applies nothing.
    NoOp,
}

/// The data-plane state machine is `DRIVER_APPLIED`: the real applied state lives
/// in the [`StorageEngine`], written by the async driver, so the in-core image is
/// a unit placeholder and the core never applies it in-core (ADR 0017).
#[derive(Clone, Debug, Default, PartialEq, Eq, Serialize, Deserialize)]
pub struct KvState;

impl StateMachine<KvCommand> for KvState {
    const DRIVER_APPLIED: bool = true;
    fn apply(&mut self, _command: &KvCommand) {
        unreachable!("KvState is DRIVER_APPLIED; the driver applies to the engine");
    }
    fn noop() -> KvCommand {
        KvCommand::NoOp
    }
}

/// The per-tablet Raft core, specialized to the KV command + driver-applied state.
type KvCore = RaftCore<KvCommand, KvState>;

/// The data-plane wire: Raft consensus traffic plus the **ReadIndex** read-barrier
/// probes (ADR 0017). The probes are *not* consensus traffic — they never touch
/// `RaftCore`; the driver handles them — so ReadIndex lives entirely in this crate
/// and the shared `RaftCore`/`RaftMsg` are untouched. Framed with the crate's
/// compact **binary codec** ([`codec`], audit P2) — not serde_json, whose
/// decimal-array rendering of `Vec<u8>` payloads cost ~3–4x on the wire.
#[derive(Clone, Debug)]
pub(crate) enum KvWire {
    /// A control-plane-shaped Raft message for this group.
    Raft(RaftMsg<KvCommand>),
    /// Leader → peers: "are you still in term `term`?" (a ReadIndex barrier,
    /// tagged with the leader's read `epoch`).
    ReadProbe { term: u64, epoch: u64 },
    /// Peer → leader: "yes, I am still in term `term`" for read `epoch`. A quorum
    /// of these confirms the prober is still leader as of now (a newer leader would
    /// require a quorum to have moved to a higher term, which would *not* ack).
    ReadProbeAck { term: u64, epoch: u64 },
    /// One physical **batched-heartbeat frame** (ADR 0044 phase 2,
    /// [`heartbeat_batch`]): every entry is `(destination-local group
    /// stream id, that group's own already-built bare `RaftMsg::
    /// AppendEntries`)`. Sent only on the reserved
    /// [`heartbeat_batch::HEARTBEAT_BATCH_STREAM`], never on any group's
    /// own stream, and only by [`heartbeat_batch::HeartbeatBatcher`]'s own
    /// flush task — see that module's doc for the full sender/receiver
    /// design.
    HeartbeatBatch(Vec<(u64, RaftMsg<KvCommand>)>),
}

/// How long a [`linearizable_get`](RaftKvNode::linearizable_get) waits for a quorum
/// read-barrier confirmation before giving up.
const READ_TIMEOUT: Duration = Duration::from_secs(5);
/// Poll granularity while a linearizable read waits for confirmation.
const READ_POLL: Duration = Duration::from_millis(20);

/// How long [`compare_and_swap`](RaftKvNode::compare_and_swap) waits for its
/// proposed entry to commit + apply (so its outcome is recorded) before giving up.
const CAS_TIMEOUT: Duration = Duration::from_secs(5);
/// Poll granularity while a CAS waits for its committed outcome.
const CAS_POLL: Duration = Duration::from_millis(20);

/// How long a point read ([`RaftKvNode::read_resolved`]) retries a still-
/// `Pending` intent before giving up and reporting "not served" (ADR 0018
/// §2/PR3). Full push/wait scheduling for an in-flight transaction is PR4;
/// this bounded poll is the interim contract.
const INTENT_WAIT_TIMEOUT: Duration = Duration::from_secs(5);
/// Poll granularity while a read waits for a `Pending` intent to resolve.
const INTENT_WAIT_POLL: Duration = Duration::from_millis(20);

/// **Recovery grace period** (ADR 0018 §2/PR5): how long a transaction
/// record may sit `Pending` before any actor holding a foreign-or-local
/// pending intent may push it to a decision — the CockroachDB "no blocking
/// on a dead coordinator" property the Decision section's Recovery bullet
/// promises. Compared against the record's own `created_ts.wall_ms` (an
/// HLC, ADR 0003 — never a raw wall-clock `Instant`), since the pusher may
/// be a different node than the one that minted the record.
///
/// **Liveness-only tuning — correctness never depends on this value** (ADR
/// 0017 §3's discipline, restated for recovery in the decision-semantics
/// amendment): a push may fire sooner or later than this and the outcome is
/// still safe, because a recovery decision is never trusted merely for
/// having been proposed — the anchor's own Raft log position is the sole
/// arbiter of which decision (if more than one is ever proposed) actually
/// wins (see `apply_and_compact`'s `TxnCommit`/`TxnAbort` arms). Grace only
/// affects *when* recovery may act, never *what* it decides.
pub const RECOVERY_GRACE: Duration = Duration::from_secs(5);

/// How long a **Settled** txn-record stub (`txn-record` v2, issue #1380) must
/// have existed (HLC wall time, `TxnReap`'s `ts` minus the stub's
/// `settled_ts`) before `KvCommand::TxnReap` may delete it. Deleting a stub
/// turns later lookups of the txn into "no record", which a recovery pusher
/// reads as "abort" (ADR 0018 §2/PR5): safe only once nothing can still ask.
/// Twenty minutes is twice the Dynamo `ClientRequestToken` idempotency TTL
/// (`TXN_IDEMPOTENCY_TTL_SECS`, 600 s: a retry within it is answered from the
/// idempotency table, never by re-driving the txn) plus a margin far past the
/// longest an in-flight stage/decision can be delayed (a client round trip is
/// bounded by `CLIENT_TIMEOUT`, 10 s; a stage by the 5 s propose timeout);
/// `animusd` asserts the inequality at compile time. ADR 0018's 2026-10-27
/// amendment has the safety argument.
pub const TXN_SETTLED_REAP_AGE: Duration = Duration::from_secs(20 * 60);

/// Compact (snapshot the engine + truncate the Raft log prefix) once this many
/// entries have been applied past the current snapshot base, bounding the WAL.
const COMPACT_THRESHOLD: u64 = 64;

/// Issues #532/#537's second finding: `RaftCore::snapshot_upto` unconditionally
/// invalidates every peer's in-flight chunked `InstallSnapshot` transfer the
/// moment the base moves again (required for correctness — see that method's
/// own doc). Under a sustained write stream, ordinary `COMPACT_THRESHOLD`
/// pressure can re-cross before a lagging peer's own transfer (network round
/// trips, `SNAPSHOT_CHUNK_BYTES`-sized chunks) finishes, restarting it from
/// chunk 0 against a newer, larger image forever — confirmed live (a
/// learner's own `match_index` pinned for an entire run while the leader's
/// log kept growing).
///
/// **This is a last-resort, WAL-bounding emergency cap — NOT the primary
/// signal for "has this transfer stalled."** It used to be exactly that (an
/// `OR` alternative to [`COMPACT_DEFER_IDLE_CEILING`]'s own idle check,
/// firing on `behind` alone regardless of whether the transfer was making
/// real progress), and at its original value (`COMPACT_THRESHOLD * 8` =
/// 512) that was itself the live flood: under sustained writes (a write
/// roughly every millisecond is enough) a lagging-but-genuinely-advancing
/// peer's `behind` count crossed 512 in under half a second — far faster
/// than a real multi-chunk transfer to a slow/contended peer can land — so
/// `snapshot_upto` restarted it from chunk 0 on a tight, self-sustaining
/// cycle: tens of thousands of chunk ships per node over a couple of
/// minutes, zero completed installs, a learner's `match_index` pinned
/// forever (PR #1047). A budget that resets to zero every time the
/// state it is bounding changes is not a bound on THAT state; it is a bound
/// on how far the state can move BETWEEN resets — see
/// `docs/lessons/testing/2026-09-27-a-defer-budget-that-resets-on-state-
/// change-is-not-a-bound-on-that-state.md`.
///
/// The fix: a genuinely advancing transfer (`compact_defer_progress`
/// changing pass over pass) is never forced out by `behind` alone any
/// more — only [`COMPACT_DEFER_IDLE_CEILING`]'s idle-since-last-progress
/// check may force a still-in-flight transfer out early. This constant is
/// now purely the emergency floor under THAT: even a transfer that keeps
/// inching forward just often enough to keep resetting the idle clock
/// (never idle long enough to trip it, but too slow to ever land) must
/// still not retain the WAL/log unboundedly, so once `behind` reaches this
/// much higher ceiling compaction proceeds regardless of progress. Raised
/// from the original `* 8` to `* 64` (4096) — eight times the headroom —
/// so a real multi-chunk transfer to a slow/contended peer under sustained
/// write load gets a realistic chance to land before this floor, not the
/// half-second window the old value gave it; still a small, fixed multiple
/// of `COMPACT_THRESHOLD`, so worst-case WAL retention stays bounded even
/// if a peer's transfer never completes at all (dead, partitioned, or
/// hopelessly outpaced).
///
/// **Issue #1064 amendment: this ceiling no longer overrides a transfer in
/// flight to a LEARNER.** Sized in log entries, it bounds worst-case WAL
/// retention, but it is not itself a bound on — or even correlated with —
/// how close a given transfer is to actually landing: under a continuous
/// writer, `behind` grows at the write rate regardless of transfer progress,
/// so a joining learner's genuinely advancing (never-idle) transfer can be
/// forced out and restarted from chunk 0 against a still-larger image,
/// forever, even at a write rate the learner's own disk can sustain in
/// steady state. A learner's catch-up contract (ADR 0058 Train 1) is already
/// "one `InstallSnapshot`, then promote" — `idle_ceiling_hit` (whether the
/// transfer has made zero progress for `COMPACT_DEFER_IDLE_CEILING`) is the
/// only question worth asking about it, and this constant adds nothing but
/// a false deadline for that case. A VOTER's in-flight transfer is
/// unaffected: this ceiling still applies to it exactly as tuned for PR
/// #1047's flood. See `apply_and_compact`'s own `emergency_ceiling_hit`
/// computation and `docs/lessons/testing/`'s matching entry for the full
/// account.
const COMPACT_DEFER_EMERGENCY_CEILING: u64 = COMPACT_THRESHOLD * 64;

/// Issue #1064 part-2 regression-test seam: a test-only override of
/// [`COMPACT_THRESHOLD`]/[`COMPACT_DEFER_EMERGENCY_CEILING`], mirroring
/// [`RaftCore::enable_quiescence`]'s own "`Option`-shaped field, `None`
/// default, plain public setter" shape (`animus-control::raft`) rather than
/// inventing a new pattern. Both compaction constants are sized for
/// production log volumes (64 / 4096 entries) — reaching either one under a
/// `SimEnv` test's own write rate within a real-time-affordable step budget
/// needs tens of thousands of proposes, which is why the pre-existing
/// `tests/learner_snapshot_livelock_under_continuous_writer.rs` could only
/// ever "brush" the emergency ceiling, never cross it by an unambiguous
/// margin. `0` (the sentinel both `AtomicU64` fields default to) means
/// "use the compiled-in constant" — every existing production caller
/// (nothing sets this) is byte-for-byte unaffected.
#[derive(Debug, Default)]
struct CompactTuning {
    /// `0` = use [`COMPACT_THRESHOLD`].
    threshold: AtomicU64,
    /// `0` = use [`COMPACT_DEFER_EMERGENCY_CEILING`].
    emergency_ceiling: AtomicU64,
}

impl CompactTuning {
    fn threshold(&self) -> u64 {
        match self.threshold.load(Ordering::Relaxed) {
            0 => COMPACT_THRESHOLD,
            v => v,
        }
    }

    fn emergency_ceiling(&self) -> u64 {
        match self.emergency_ceiling.load(Ordering::Relaxed) {
            0 => COMPACT_DEFER_EMERGENCY_CEILING,
            v => v,
        }
    }
}

/// Follower-aware compaction retention (etcd-style log retention, found live
/// alongside the flood PR #1047 fixed): the hard cap, in log entries, a
/// peer may be behind `last_log_index()` and still be counted toward
/// `RaftCore::compaction_floor` — see that method's own doc for the full
/// mechanism. With 25-80 tablet groups sharing one node's scheduler/fsync
/// path (the exact shape that produced the field flood: 18,816 installs /
/// 4.27M chunks / 1,029 restarts over 31 minutes), a follower only briefly
/// slow on fsync or scheduling was falling off the compacted log every
/// `COMPACT_THRESHOLD` (64) applies — a few seconds of real lag was enough
/// to force a full `InstallSnapshot`, every time. This cap gives a merely-
/// slow follower **room to catch up via ordinary `AppendEntries` instead**,
/// while still bounding worst-case retained-log memory for a follower that
/// is actually down or partitioned (excluded once it falls this far behind,
/// same as today).
///
/// Chosen as `COMPACT_THRESHOLD * 64` — the same value as
/// [`COMPACT_DEFER_EMERGENCY_CEILING`] (4096), deliberately: that constant
/// is this crate's own existing judgment call for "how much extra log a
/// single tablet's WAL may retain, worst case, to give one already-in-flight
/// snapshot transfer a real chance to land" (see its own doc). A retention
/// floor is the same shape of bound applied earlier — before a transfer
/// ever starts at all — so reusing the number keeps one worst-case-log-size
/// budget per group instead of two independently-tuned ones. At a few
/// hundred bytes per typical KV command entry, 4096 retained entries is
/// low-single-digit megabytes per group; with dozens of groups per node
/// that's a bounded, acceptable multiple of the RSS a healthy node already
/// carries — nowhere near the unbounded snapshot-flood growth this whole
/// change exists to stop. Entries, not bytes: this crate's log entries do
/// not carry a cached serialized size, and a per-entry byte cap would cost
/// a scan (or added bookkeeping) to enforce; an entry-count cap needs
/// neither and, since KV command entries here are consistently small, is a
/// close enough proxy for the byte budget it's meant to approximate.
const COMPACT_RETENTION_CAP_ENTRIES: u64 = COMPACT_THRESHOLD * 64;

/// Issue #898 follow-up (`animus-control`'s own `SNAPSHOT_COMPACT_DEFER_
/// IDLE_CEILING` — see that constant's own doc for the full incident,
/// rationale, and the two rejected earlier designs, mirrored here exactly):
/// an **idle-progress-gated** companion to
/// [`COMPACT_DEFER_EMERGENCY_CEILING`]'s `behind`-sized one — and, since
/// PR #1047, the PRIMARY signal deciding whether to force a still-in-
/// flight transfer out early; the emergency ceiling now only bounds worst-
/// case WAL retention, never ordinary "is this transfer stalled" policy —
/// tracked entirely in this driver loop (`apply_and_compact`'s own
/// `compact_defer_since`/`compact_defer_progress` locals, owned by
/// `apply_loop` across iterations) rather than in `RaftCore` — a pure,
/// `now`-unaware core cannot itself distinguish "a peer's transfer is
/// genuinely progressing, just slowly" from "this peer will never ack
/// again."
///
/// **Found regression-testing issue #898's own `animus-control` fix**: that
/// fix widened the shared `RaftCore::snapshot_transfer_in_flight()` (issue
/// #898, "true the moment a chunk has been SENT, not only once it has been
/// ACKED") to close a real gap for a slow-but-live peer — but the identical
/// accessor is read by *this* plane's own gate too, and a chunk SENT to a
/// peer that is down, partitioned, or crashed (never acking, ever) now holds
/// this accessor `true` forever, wedging this replica's own local compaction
/// indefinitely once `behind` stops growing — exactly `COMPACT_DEFER_
/// CEILING`'s own escape hatch requires *more writes* to ever cross, and a
/// crashed peer's phantom in-flight chunk never lets that happen on its own.
/// `crates/animus-cp-data/tests/hlc_differential_skew.rs::receiver_installs_
/// the_durable_high_water_mark_not_just_the_rows` caught this: a crashed,
/// partitioned replica's own never-to-be-acked `InstallSnapshot` chunk
/// (queued the moment the leader's first compaction made it eligible) froze
/// the leader's OWN subsequent compaction of a failed-CAS burst — the exact
/// non-row-writing-entry watermark advance that test exists to prove.
///
/// **Bounds idle time since the LAST observed forward progress, not total
/// elapsed time since the defer streak began** — a flat "time since streak
/// start" ceiling (the first shape tried here) conflates "has this transfer
/// been running a while" (irrelevant; a large multi-chunk snapshot
/// legitimately takes many round trips) with "has it made ANY progress
/// recently" (the actual question), and this same test's own crashed-peer
/// scenario needs an answer within a few virtual seconds — far tighter than
/// any margin safe for a genuinely slow-but-live transfer's TOTAL duration.
/// `compact_defer_progress` tracks the sum of `RaftCore::
/// snapshot_chunk_advances` (a genuine forward-progress counter — the exact
/// metric `snapshot_resend_bound.rs` already uses for the identical reason)
/// across every peer `RaftCore::snapshot_transfer_peers` names;
/// `compact_defer_since` resets to `now` every time that sum changes.
/// `2s`, matching `animus-control`'s own value exactly — comfortably above
/// any single real chunk round trip either crate's own tests or `ProdEnv`
/// contention have exhibited, comfortably below this test's own
/// few-virtual-second budget.
const COMPACT_DEFER_IDLE_CEILING: Duration = Duration::from_secs(2);

/// [`RaftKvNode::reconfigure_step`]'s promotion-readiness threshold (ADR 0058
/// Train 1's reconciler adoption): a learner within this many log entries of
/// the leader's own `last_log_index()` (see
/// [`RaftKvNode::learner_caught_up`]) is judged safe to promote — closing the
/// remaining gap costs one more `AppendEntries` round, not a meaningfully
/// long unsafe window. Same order of magnitude as the fixed thresholds the
/// Train 1 test corpora already use (`animus-control/tests/learner_corpus.rs`,
/// this crate's `tests/learner_membership.rs`) — not derived from either, since
/// this one gates a *production* decision rather than a test assertion.
const RECONFIGURE_LEARNER_CATCH_UP_THRESHOLD: u64 = 4;

/// Leader-side ReadIndex state: per in-flight read `epoch`, the term it was issued
/// under and the set of peers (including self) that have confirmed leadership.
#[derive(Default)]
struct ReadState {
    next_epoch: u64,
    /// `epoch -> (term, acking nodes)`.
    pending: BTreeMap<u64, (u64, BTreeSet<NodeId>)>,
    /// Bumped (to a fresh, strictly increasing value) every time a
    /// `ReadProbeAck` is recorded, so a [`RaftKvNode::read_barrier`] parked on
    /// "has my quorum confirmed yet?" wakes the instant the ack lands instead
    /// of at its next poll tick (issue #1197). A multi-waiter [`AppliedWatch`]
    /// used as a generation counter, since any number of reads can be in
    /// flight on one leader.
    ack_events: AppliedWatch,
    /// Source of the strictly increasing values `ack_events` is bumped to.
    ack_generation: u64,
}

/// The apply-time outcome registry every outcome-introspection primitive
/// shares ([`CasResults`], [`StageOutcomes`], [`ResolveOutcomes`],
/// [`KindBatchOutcomes`]): `Raft log index -> (term, outcome)`, filled by the
/// apply loop on **every** replica (the decision is deterministic in commit
/// order against the same committed engine state) and read back only by the
/// proposer that appended the entry.
///
/// **The term is load-bearing, not incidental.** An entry a proposer
/// appended but never committed (a leadership change truncated it) can have
/// its log position reoccupied by a *different* command, which then applies
/// and records an outcome at the identical index — index alone cannot tell
/// that apart from the proposer's own entry having applied. [`get`](Self::get)
/// therefore returns a record only when the caller's own accepted term
/// matches (Raft's log-matching property makes `(index, term)` a sound proof
/// of entry identity).
///
/// **Bounded (issue #1383).** Every `Cas`/`TxnStage`/`TxnResolve`/`KindBatch`
/// apply records here, so an unpruned map grows without limit on a
/// long-lived node. A record is only useful to a proposer polling within
/// `CAS_TIMEOUT`/`CLIENT_TIMEOUT` of its own propose, so [`record`](Self::record)
/// drops everything more than [`RETAIN`](Self::RETAIN) indices behind the
/// newest. Dropping is safe because a missing record already means
/// *unconfirmed* to every reader — the same `None` a not-yet-applied index, a
/// term mismatch, or a snapshot install that skipped the index (the engine
/// image globs the entry's effect in without a per-entry outcome) already
/// produces: `compare_and_swap`/`wait_stage_outcome`/`wait_resolve_outcome`
/// give up and the caller retries or treats the write as ambiguous, never as
/// definitively failed, and a `KindBatch` proposer falls back to the value
/// probe. No reader consults an index long after its apply, and the maps are
/// in-memory only (empty at restart).
struct TermOutcomes<T> {
    outcomes: BTreeMap<u64, (u64, T)>,
}

impl<T> Default for TermOutcomes<T> {
    fn default() -> Self {
        Self {
            outcomes: BTreeMap::new(),
        }
    }
}

impl<T> TermOutcomes<T> {
    /// Indices retained behind the newest. Generous next to the poll window
    /// (`CLIENT_TIMEOUT`) while keeping the map small enough to be free.
    const RETAIN: u64 = 8192;

    fn record(&mut self, index: u64, term: u64, outcome: T) {
        self.outcomes.insert(index, (term, outcome));
        // Prune in batches rather than on every insert: `split_off` allocates,
        // and doing it once per 8192 writes is not worth measuring.
        if self.outcomes.len() > (Self::RETAIN as usize) * 2 {
            let cutoff = index.saturating_sub(Self::RETAIN);
            self.outcomes = self.outcomes.split_off(&cutoff);
        }
    }

    /// The outcome recorded at `index`, only if it was recorded under `term`.
    fn get(&self, index: u64, term: u64) -> Option<&T> {
        match self.outcomes.get(&index) {
            Some((recorded_term, outcome)) if *recorded_term == term => Some(outcome),
            _ => None,
        }
    }

    /// The `(term, outcome)` recorded at `index`, whatever its term — for the
    /// caller that compares the term itself (see `kind_batch_outcome`).
    fn get_with_term(&self, index: u64) -> Option<&(u64, T)> {
        self.outcomes.get(&index)
    }
}

/// Per-CAS outcomes recorded at apply time, keyed by the entry's **Raft log
/// index** (the value [`ProposeResult::Accepted`] hands the proposer) and
/// paired with the entry's own **term** — `true` if the swap happened,
/// `false` if `expected` did not match. Every replica records the identical
/// value because the CAS is decided deterministically in commit order
/// against the same committed engine state. The proposer polls until the
/// entry is applied, then reads its index here (see
/// [`RaftKvNode::cas_result`] / [`RaftKvNode::compare_and_swap`]).
///
/// **The term is load-bearing, not incidental** (see [`TermOutcomes`]):
/// `cas_result` requires the caller's own accepted term to match before ever
/// returning the recorded outcome as this proposer's own. Bounded like every
/// [`TermOutcomes`] registry (issue #1383): a pruned record reads as `None`,
/// i.e. unconfirmed.
type CasResults = TermOutcomes<bool>;

/// What a `KindBatch` entry actually did at apply time — the introspection
/// channel `TxnStage` has via [`StageOutcome`] and `Cas` via
/// [`RaftKvNode::cas_result`], which `KindBatch` lacked.
///
/// Without it a proposer could only confirm a write by reading the key back and
/// comparing values, which cannot distinguish **"my entry no-op'd"** from
/// **"my entry applied and a concurrent write then overwrote it"**. The second
/// is a success, and reporting it as a failure is not harmless: measured, ten
/// concurrent `PutItem`s to one key produced six spurious "superseded" errors.
/// For an idempotent write the caller's retry hides that; for a non-idempotent
/// one (a numeric `ADD`) retrying is precisely what corrupts the value.
///
/// Every replica records the identical outcome — the decision is deterministic
/// in commit order against the same committed engine state — exactly as
/// [`CasResults`] and [`StageOutcomes`] already are.
///
/// **`Applied` says "this Raft index applied," never "my content landed"
/// (ADR 0018 §2's `TxnStage`/`StageOutcome` doctrine, and the incident that
/// made `KindBatchOutcome` follow it too).** An entry this proposer appended
/// but never committed (a leadership change truncated it) can have its log
/// position reoccupied by a *different* command, which then applies and
/// records `Applied` at the identical index — index alone cannot tell that
/// apart from the proposer's own entry having applied. [`KindBatchOutcomes`]
/// additionally keys every record on the entry's own Raft **term**
/// (mirroring [`ProposeResult::Accepted`]'s `term`), so a caller can check
/// index **and** term together — Raft's log-matching property makes that
/// pair a sound proof of entry identity — before ever trusting `Applied` as a
/// confirm. See [`RaftKvNode::kind_batch_outcome`]'s doc for the accessor
/// that exposes the recorded term.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KindBatchOutcome {
    /// The batch's writes materialized.
    Applied,
    /// A key in `conditions` did not hold the expected committed value (or
    /// expected absence) — the whole batch no-op'd. `key` is the first
    /// condition that failed, in `conditions`' own order. The caller's cue to
    /// re-read and re-evaluate: an ordinary OCC round, **not** an ambiguous
    /// outcome. (No term check is needed to trust this variant: a no-op
    /// writes nothing regardless of whose entry occupies the index, so it is
    /// always a sound "nothing landed here" signal.)
    ConditionFailed { key: Vec<u8> },
    /// The batch carried user data into a **sealed** range (ADR 0050's split
    /// freeze) and was vetoed whole. The caller's cue to re-route to the
    /// child, not to retry here. Same term-independent soundness as
    /// `ConditionFailed`.
    Sealed { key: Vec<u8> },
    /// **`KvCommand::KindEval`-only** (ADR 0054 step 2): the write was
    /// rejected by the evaluator itself, distinct from an ordinary false
    /// `ConditionExpression` — either the client's own condition evaluated
    /// to `Err` (a domain violation, e.g. `size()` on the wrong type) or
    /// `op`'s `Update` folded via `animus_item::apply_update` and that
    /// returned `Err` (a malformed update, a type mismatch, or the
    /// post-update item exceeding the size cap). `code`/`message` carry
    /// `ConditionError`'s/`UpdateError`'s own fields verbatim — `code` is
    /// always `"ValidationException"` today (both error types currently
    /// only ever construct that one code), kept as an owned `String`
    /// rather than assuming that stays true forever. The wire-level
    /// mapping to a `WireError`/HTTP response is a later step's job (ADR
    /// 0054 step 3) — this crate is protocol-agnostic and knows nothing of
    /// DynamoDB exception names beyond copying them through verbatim.
    /// Same term-independent soundness as `ConditionFailed`/`Sealed`: a
    /// no-op is a no-op regardless of whose entry occupies the index.
    Rejected {
        key: Vec<u8>,
        code: String,
        message: String,
    },
    /// **`KvCommand::KindEval`-only** (issue #1203): a client `Put`/`Delete`/
    /// `Update` found another transaction's unresolved **write intent** on
    /// its key and no-op'd. Distinct from `ConditionFailed` so the wire edge
    /// can answer `TransactionConflictException` (AWS's answer for a write
    /// racing an in-flight `TransactWriteItems`) instead of a misleading
    /// `ConditionalCheckFailedException` for a write that carried no
    /// condition. A leader-local result label only: the apply-time decision
    /// (write nothing) is byte-identical to the `ConditionFailed` it
    /// replaces, so replicas of different versions never diverge. A
    /// `KindEvalOp::Replicate` still records `ConditionFailed` (the MREC
    /// shipper's retry cue). Same term-independent soundness as the other
    /// no-op variants.
    IntentBlocked { key: Vec<u8> },
}

/// Per-`KindBatch` outcomes recorded at apply time, keyed by the entry's Raft
/// log index, each paired with the entry's own **term** — mirroring
/// [`CasResults`]/[`StageOutcomes`] plus the term identity check
/// [`KindBatchOutcome`]'s doc explains.
///
/// Bounded like every [`TermOutcomes`] registry (issue #1383), and the
/// bound matters most here: a `KindBatch` is proposed for *every* indexed or
/// streamed write, not just for a CAS or a transaction. A proposer that
/// finds no record (or a term mismatch) falls back to the value probe, which
/// is exactly today's behaviour.
type KindBatchOutcomes = TermOutcomes<KindBatchOutcome>;

/// The **leader-local** result payload of one `KvCommand::KindEval` entry
/// (ADR 0054 mechanism 3): the item immediately before and after the write
/// applied. Never replicated, never part of a snapshot image, never read by
/// a follower — see [`RaftKvNode::propose_kind_eval`]'s own doc for the
/// registration mechanism that fills this, and why it is a *separate*
/// structure from the replicated [`KindBatchOutcome`] rather than a field
/// added to it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KindEvalResult {
    /// The item immediately before this entry applied — `None` if it did
    /// not exist.
    pub old: Option<Item>,
    /// The item immediately after this entry applied — `None` for a
    /// delete.
    pub new: Option<Item>,
    /// ADR 0075 G-d M2: the entry was a [`KindEvalOp::Replicate`] that lost
    /// last-writer-wins (`ver <= stored`) and wrote nothing; `old == new` is
    /// then the item as stored. Always `false` for every other op.
    pub superseded: bool,
}

/// The leader-local slot map [`KvCommand::KindEval`]'s apply arm fills
/// (ADR 0054 mechanism 3) — deliberately **not** the same map as
/// [`KindBatchOutcomes`], for a reason that is memory, not correctness: a
/// `KindEval` entry applies on every replica of a group, and every replica
/// derives the identical `old`/`new` images as a normal part of evaluating
/// the write — but only the ONE node that proposed a given entry (if any;
/// a `txn_resolver_loop`-style recovery push registers nothing) ever wants
/// to read them back. Folding the payload into `KindBatchOutcomes` would
/// make every follower's bounded-but-nonzero retention map carry full item
/// images for entries it never asked about, for no reader — the exact
/// "why the payload is not in the outcome map" the ADR names.
///
/// `interested` and `results` are deliberately two separate structures
/// rather than one map with an `Option<KindEvalResult>` placeholder value:
/// `register` (propose time) only ever needs to record "this index",
/// `fill` (apply time) only ever needs to check membership and, on a hit,
/// promote to a real entry — collapsing them would still work but would
/// make `fill`'s "was this even registered" check indistinguishable from
/// "registered but not yet filled" without an extra tri-state, which
/// this shape never needs.
#[derive(Default)]
struct KindEvalResults {
    /// Indices this node has asked to see the leader-local payload for.
    /// Populated by [`register`](Self::register) at PROPOSE time — before
    /// the entry is even visible to the apply task, see
    /// [`RaftKvNode::propose_kind_eval`]'s own doc for why that ordering is
    /// guaranteed rather than merely likely — consumed (removed) by
    /// [`fill`](Self::fill) at APPLY time whether or not the index turns
    /// out to actually be a `KindEval` entry when apply reaches it (a
    /// leadership change can truncate and reoccupy an index with a
    /// different command; nothing would ever call `fill` for it, so a
    /// registration that never gets consumed is bounded by the same
    /// `RETAIN` pruning `results` uses, below).
    interested: BTreeSet<u64>,
    /// The payload recorded for an index this node was interested in when
    /// it applied, paired with the entry's own Raft term (the identical
    /// index+term identity discipline [`KindBatchOutcomes`] uses) —
    /// removed the moment [`take`](Self::take) reads it, so this map's
    /// steady-state size tracks in-flight local proposals, never a fixed
    /// retention window the way `KindBatchOutcomes` is bounded.
    results: BTreeMap<u64, (u64, KindEvalResult)>,
}

impl KindEvalResults {
    /// Same generous bound as [`TermOutcomes::RETAIN`], for the
    /// identical reason: a slot nobody ever reads back (a confirm loop that
    /// gave up, or this node losing leadership before polling) must not
    /// grow either map without bound.
    const RETAIN: u64 = 8192;

    fn register(&mut self, index: u64) {
        self.interested.insert(index);
        if self.interested.len() > (Self::RETAIN as usize) * 2 {
            let cutoff = index.saturating_sub(Self::RETAIN);
            self.interested = self.interested.split_off(&cutoff);
        }
    }

    fn fill(&mut self, index: u64, term: u64, result: KindEvalResult) {
        if self.interested.remove(&index) {
            self.results.insert(index, (term, result));
            if self.results.len() > (Self::RETAIN as usize) * 2 {
                let cutoff = index.saturating_sub(Self::RETAIN);
                self.results = self.results.split_off(&cutoff);
            }
        }
    }

    fn take(&mut self, index: u64, term: u64) -> Option<KindEvalResult> {
        match self.results.get(&index) {
            Some((recorded_term, _)) if *recorded_term == term => {
                self.results.remove(&index).map(|(_, result)| result)
            }
            _ => None,
        }
    }
}

/// One item's own outcome inside one [`KvCommand::KindEvalBatch`] entry's
/// leader-local [`KindEvalBatchResult`] (issue #996 layer 1) — the per-item
/// sibling of the whole-entry [`KindBatchOutcome`], in the SAME order as
/// the entry's own `entries: Vec<KindEvalEntry>`.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum KindEvalItemResult {
    /// This item's write evaluated cleanly and materialized.
    Applied {
        old: Option<Item>,
        new: Option<Item>,
    },
    /// This item's own `condition` evaluated to `Ok(false)` — an ordinary
    /// `ConditionalCheckFailedException`-shaped no-op for THIS item only;
    /// every sibling item still applies on its own merits.
    ConditionFailed,
    /// This item's own `condition`/`op` evaluation returned `Err` — see
    /// [`KindBatchOutcome::Rejected`]'s doc for the two cases this covers.
    /// Like `ConditionFailed`, scoped to this one item.
    Rejected { code: String, message: String },
    /// ADR 0075 G-d M2: a [`KindEvalOp::Replicate`] that lost last-writer-wins
    /// (`ver <= stored`): nothing was written for this item; `current` is the
    /// item as stored. Scoped to this one item like `ConditionFailed`.
    Superseded { current: Option<Item> },
}

/// The leader-local result payload of one `KvCommand::KindEvalBatch` entry
/// (issue #996 layer 1) — the batched sibling of [`KindEvalResult`]: one
/// [`KindEvalItemResult`] per entry in the same order as the proposer's own
/// `entries: Vec<KindEvalEntry>`. See [`KindEvalBatchResults`]'s doc for why
/// this rides a separate slot map from the singular variant's.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct KindEvalBatchResult {
    pub items: Vec<KindEvalItemResult>,
}

/// The leader-local slot map [`KvCommand::KindEvalBatch`]'s apply arm fills
/// — a structural clone of [`KindEvalResults`] at the batch grain (issue
/// #996 layer 1), for the identical memory reasoning: only the ONE node
/// that proposed a given entry (if any) ever wants its per-item payload
/// back, so folding it into the replicated [`KindBatchOutcomes`] would make
/// every follower's bounded-but-nonzero retention map carry full item
/// images for entries it never asked about. Kept as its own type rather
/// than reusing [`KindEvalResults`] with a `Vec`-shaped value, so a
/// `KindEval`/`KindEvalBatch` type mismatch is a compile error at every
/// call site instead of a runtime "wrong shape" surprise.
#[derive(Default)]
struct KindEvalBatchResults {
    /// See [`KindEvalResults::interested`]'s identical doc.
    interested: BTreeSet<u64>,
    /// See [`KindEvalResults::results`]'s identical doc — same index+term
    /// identity discipline, same non-fixed steady-state size.
    results: BTreeMap<u64, (u64, KindEvalBatchResult)>,
}

impl KindEvalBatchResults {
    /// Same bound and reasoning as [`KindEvalResults::RETAIN`].
    const RETAIN: u64 = 8192;

    fn register(&mut self, index: u64) {
        self.interested.insert(index);
        if self.interested.len() > (Self::RETAIN as usize) * 2 {
            let cutoff = index.saturating_sub(Self::RETAIN);
            self.interested = self.interested.split_off(&cutoff);
        }
    }

    fn fill(&mut self, index: u64, term: u64, result: KindEvalBatchResult) {
        if self.interested.remove(&index) {
            self.results.insert(index, (term, result));
            if self.results.len() > (Self::RETAIN as usize) * 2 {
                let cutoff = index.saturating_sub(Self::RETAIN);
                self.results = self.results.split_off(&cutoff);
            }
        }
    }

    fn take(&mut self, index: u64, term: u64) -> Option<KindEvalBatchResult> {
        match self.results.get(&index) {
            Some((recorded_term, _)) if *recorded_term == term => {
                self.results.remove(&index).map(|(_, result)| result)
            }
            _ => None,
        }
    }
}

/// Per-`TxnStage` outcomes recorded at apply time, keyed by the entry's
/// **Raft log index** and paired with the entry's own **term** — the
/// [`StageOutcome`] introspection primitive (ADR 0018 §2 apply-time
/// write-key conditions amendment), mirroring [`CasResults`]/
/// [`KindBatchOutcomes`] exactly: every replica records the identical value
/// (the stage is decided deterministically in commit order against the same
/// committed engine state), and a proposer polls until its entry applies,
/// then reads its index here (see
/// [`RaftKvNode::stage_outcome`]/[`RaftKvNode::txn_stage_anchor`]/
/// [`RaftKvNode::txn_stage_participant`]).
///
/// **The term is load-bearing, not incidental** — same reasoning as
/// [`CasResults`]/[`KindBatchOutcomes`]: a truncated, never-committed
/// `TxnStage` entry's log position can be reoccupied by a different command
/// after a leadership change, which then applies and records an outcome at
/// the identical index. `stage_outcome`/`wait_stage_outcome` require the
/// caller's own accepted term to match before ever returning the recorded
/// outcome as this proposer's own.
type StageOutcomes = TermOutcomes<StageOutcome>;

/// Per-`TxnResolve` outcomes recorded at apply time, keyed by the entry's
/// **Raft log index** and paired with the entry's own **term** — the
/// [`ResolveOutcome`] introspection primitive (ADR 0018 §2 write-loss
/// amendment §3/§6), mirroring [`StageOutcomes`] exactly: every replica
/// records the identical value (the resolve's fence/mismatch gates are
/// decided deterministically in commit order against the same committed
/// engine state), and a proposer polls until its entry applies, then reads
/// its index here (see [`RaftKvNode::resolve_outcome`]/
/// [`RaftKvNode::txn_resolve`]).
///
/// **The term is load-bearing, not incidental** — identical reasoning to
/// [`CasResults`]/[`StageOutcomes`]: a truncated, never-committed
/// `TxnResolve` entry's log position can be reoccupied by a different
/// command after a leadership change, which then applies and records an
/// outcome at the identical index. `resolve_outcome`/`wait_resolve_outcome`
/// require the caller's own accepted term to match before ever returning
/// the recorded outcome as this proposer's own.
type ResolveOutcomes = TermOutcomes<ResolveOutcome>;

/// Entry counts of a group's txn tracker ([`RaftKvNode::txn_tracker_counts`]).
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct TxnTrackerCounts {
    /// Records held `Pending`.
    pub pending: usize,
    /// Decided records with no local `TxnResolve` applied yet.
    pub unresolved_decided: usize,
    /// Decided records not yet settled (`Gate::TxnSettled`).
    pub unsettled: usize,
    /// Settled stubs awaiting the reaper.
    pub settled: usize,
}

/// Up to `limit` entries of `map` with a key strictly after `after`, cloned.
fn batch_after(
    map: &BTreeMap<TxnId, (Vec<u8>, txn::TxnOutcome)>,
    after: Option<&TxnId>,
    limit: usize,
) -> Vec<(TxnId, (Vec<u8>, txn::TxnOutcome))> {
    use std::ops::Bound::{Excluded, Unbounded};
    let lower = after.map_or(Unbounded, Excluded);
    map.range::<TxnId, _>((lower, Unbounded))
        .take(limit)
        .map(|(k, v)| (k.clone(), v.clone()))
        .collect()
}

/// This group's own in-memory index of the transaction records it holds
/// (ADR 0018 §2/PR5) — populated **only** on a group that anchors at least
/// one transaction (a non-anchor `TxnStage` never creates a record, so a
/// pure-participant group's tracker stays empty). Drives `animusd`'s
/// `txn_resolver_loop`: which records to push past their grace period, and
/// which decided records still owe a resolve fan-out.
///
/// **Rebuilt at group start** (`rebuild_txn_tracker`) via one bounded scope
/// scan for `txn::is_record_key` markers — deliberately not derived from
/// log replay (the same reasoning `sealed`/`committed_ceiling` already
/// document: compaction can truncate the `TxnStage`/`TxnCommit` entries out
/// of the log long before the record's own lifecycle is done, so only the
/// engine-durable record itself is a complete source across a restart) —
/// then kept current by `apply_and_compact` as it processes the live log
/// tail.
#[derive(Default)]
struct TxnTracker {
    /// `txn_id -> (record_key, created_ts)` for every record this group
    /// currently holds `Pending`. Inserted when a `TxnStage` with
    /// `is_anchor: true` (first) creates the record; removed the moment
    /// this group's own apply flips it `Pending -> Committed`/`Aborted` (a
    /// losing, conflicting decision that arrives afterward is a logged
    /// no-op — see `apply_and_compact`'s `TxnCommit`/`TxnAbort` arms — and
    /// touches neither map, since the winning decision already did).
    pending: BTreeMap<TxnId, (Vec<u8>, HlcTimestamp)>,
    /// `txn_id -> (record_key, outcome)` for every record this group has
    /// decided but has not yet seen **any** matching `TxnResolve` apply
    /// here. Inserted on the `Pending -> Committed`/`Aborted` transition;
    /// removed as soon as a `TxnResolve` for this `txn_id` applies on this
    /// same group.
    ///
    /// **Deliberately approximate, documented, and still safe**: this
    /// group can only observe resolves that apply on *itself* — for a
    /// multi-participant transaction, every other participant's own
    /// `TxnResolve` applies on a *different* tablet's group entirely, with
    /// no ack back to the anchor. So this entry tracks "has the anchor
    /// group's own local resolve happened" (which fires whenever *any*
    /// resolve for this `txn_id` lands here — its own keys' resolve, or a
    /// resolver-loop retry that happens to hit this group first), not "have
    /// every participant's intents actually been rewritten." A resolver
    /// that stops tracking a transaction slightly early never loses
    /// correctness — a straggling unresolved remote intent is still
    /// resolved on demand the moment any reader hits it (the foreign-intent
    /// read-path push, ADR 0018 §2/PR5 §3) — only background promptness is
    /// (very slightly) weaker in that residual case.
    unresolved_decided: BTreeMap<TxnId, (Vec<u8>, txn::TxnOutcome)>,
    /// `txn_id -> (record_key, outcome)` for every record this group has
    /// decided and that is **not yet `Settled`** (issue #1380; `Gate::
    /// TxnSettled`). Unlike [`unresolved_decided`](Self::unresolved_decided)
    /// a local `TxnResolve` apply does **not** retire an entry: only the
    /// `TxnSettle` apply does (on every replica, so a follower drains too), and
    /// `rebuild_txn_tracker` never inserts a `Settled` record. It is the
    /// work-list of `animusd`'s decided pass once the gate is open: verify
    /// that no participant holds an intent, then settle. It vetoes quiescence
    /// only while the gate is open (a closed gate means nothing can ever
    /// retire an entry).
    unsettled: BTreeMap<TxnId, (Vec<u8>, txn::TxnOutcome)>,
    /// `txn_id -> (record_key, settled_ts)` for every `Settled` stub this
    /// group holds: the reaper's work-list (`KvCommand::TxnReap`), filled by
    /// the `TxnSettle` apply and the rebuild, drained by the `TxnReap` apply.
    /// Never a quiesce veto: a stub is inert, and reaping it can wait for the
    /// group's next wake.
    settled: BTreeMap<TxnId, (Vec<u8>, HlcTimestamp)>,
    /// Test-only model of the previous release (`f6709564`, "R-1"): decide a
    /// stale `TxnStage` from the in-memory `recently_resolved` map below
    /// instead of the durable resolved marker, write no marker and have no
    /// engine-ahead fence (issue #1315). Off unless a test arms the node
    /// through [`legacy_r1_model`].
    #[cfg(feature = "legacy-r1-model")]
    legacy_r1: bool,
    #[cfg(feature = "legacy-r1-model")]
    recently_resolved: BTreeMap<Vec<u8>, TxnId>,
}

#[cfg(feature = "legacy-r1-model")]
impl TxnTracker {
    /// The state a rebuilt tracker keeps from `old`: only the model switch
    /// (the pre-#1243 map is process memory, a rebuild empties it).
    fn carry_model(&mut self, old: &TxnTracker) {
        self.legacy_r1 = old.legacy_r1;
    }
}

/// Test-only model of the previous release's `TxnStage` guard (issue #1315,
/// feature `legacy-r1-model`, never built into a release).
///
/// A node is armed by id, per test thread (a `SimEnv` runs on the thread that
/// drives it), before `RaftKvNode::start*`; the flag is read once when the
/// group starts. An armed node applies exactly what `f6709564` applied: the
/// stale-restage guard is the in-memory `recently_resolved` map (filled by its
/// own `TxnResolve` applies, emptied by a restart or an `InstallSnapshot`),
/// no resolved marker is written or read, and a `TxnStage` replayed over an
/// engine already ahead of it is not fenced.
#[cfg(feature = "legacy-r1-model")]
pub mod legacy_r1_model {
    use animus_env::NodeId;
    use std::cell::RefCell;
    use std::collections::BTreeSet;

    thread_local! {
        static ARMED: RefCell<BTreeSet<NodeId>> = const { RefCell::new(BTreeSet::new()) };
    }

    /// Arm (or disarm) the previous-release model for `node`'s next start.
    pub fn set(node: NodeId, on: bool) {
        ARMED.with(|a| {
            if on {
                a.borrow_mut().insert(node);
            } else {
                a.borrow_mut().remove(&node);
            }
        });
    }

    pub(crate) fn armed(node: NodeId) -> bool {
        ARMED.with(|a| a.borrow().contains(&node))
    }
}

#[cfg(feature = "legacy-r1-model")]
impl TxnTracker {
    /// R-1's `record_resolution` (bounded FIFO dropped: the model's runs stay
    /// far below its 4096 cap).
    fn record_resolution(&mut self, physical_key: Vec<u8>, txn_id: TxnId) {
        self.recently_resolved.insert(physical_key, txn_id);
    }
}

/// The committed value `physical_key` holds right now, as the `prior` a
/// freshly staged intent of `txn_id` must carry (ADR 0018 §2's 2026-10-04
/// amendment; see [`txn::IntentPrior`]). Called by `TxnStage`'s apply right
/// before it writes the intent, after flushing the pending run, so "right
/// now" is exactly the state immediately below the intent's own version on
/// every replica (every replica applies the same log prefix to the same
/// latest-record state; neither compaction GC nor snapshot install ever
/// changes a key's latest record).
///
/// - a committed value → that value; absent/tombstoned → `None`;
/// - **this same transaction's own intent** (a WAL-replay re-application, or
///   a second write to one key within a stage) → that intent's own prior, so
///   re-staging never captures the transaction's own provisional value; a
///   legacy v1 own intent (no carried prior) falls back to the old
///   one-MVCC-version lookback below it;
/// - another transaction's intent is unreachable here (`blocked_by` rejects
///   the whole stage first); it is treated like a v1 own intent rather than
///   asserted, never capturing raw envelope bytes as a value.
async fn stage_intent_prior<S: StorageEngine>(
    storage: &S,
    physical_key: &[u8],
    txn_id: &TxnId,
) -> Option<Vec<u8>> {
    let vv = storage
        .get(physical_key)
        .await
        .expect("raftkv txn stage prior read")?;
    match txn::decode_envelope(&vv.value) {
        txn::Envelope::Committed(v) => Some(v),
        txn::Envelope::Intent {
            txn_id: owner,
            prior: txn::IntentPrior::Known(prior),
            ..
        } if &owner == txn_id => prior,
        txn::Envelope::Intent { .. } => storage
            .get_at(physical_key, vv.version.saturating_sub(1))
            .await
            .expect("raftkv txn stage prior lookback read")
            .and_then(|pvv| match txn::decode_envelope(&pvv.value) {
                txn::Envelope::Committed(v) => Some(v),
                txn::Envelope::Intent { .. } => None,
            }),
    }
}

/// Rebuild a [`TxnTracker`] from `storage`'s own durable records within
/// `scope` (ADR 0018 §2/PR5) — see the type's doc for why this, not log
/// replay, is the recovery source. Mirrors `StorageScope::has_data`'s
/// scoped-scan-with-unbounded-fallback shape (a bounded scan when the live
/// range has a finite end, else the same whole-engine-then-filter fallback
/// `engine_image`/`has_data` already use for an unbounded range).
async fn rebuild_txn_tracker<S: StorageEngine>(storage: &S, scope: &StorageScope) -> TxnTracker {
    let mut tracker = TxnTracker::default();
    let mut absorb = |rows: Vec<(Vec<u8>, animus_storage::VersionedValue)>| {
        for (physical_key, vv) in rows {
            let Some(logical) = scope.strip_in_range(&physical_key) else {
                continue;
            };
            if !txn::is_record_key(logical) {
                continue;
            }
            let Some(record) = txn::decode_record(&vv.value) else {
                continue;
            };
            match record.status {
                txn::TxnStatus::Pending => {
                    tracker
                        .pending
                        .insert(record.txn_id, (logical.to_vec(), record.created_ts));
                }
                txn::TxnStatus::Committed { commit_ts } => {
                    let entry = (logical.to_vec(), txn::TxnOutcome::Committed { commit_ts });
                    tracker
                        .unresolved_decided
                        .insert(record.txn_id.clone(), entry.clone());
                    tracker.unsettled.insert(record.txn_id, entry);
                }
                txn::TxnStatus::Aborted => {
                    let entry = (logical.to_vec(), txn::TxnOutcome::Aborted);
                    tracker
                        .unresolved_decided
                        .insert(record.txn_id.clone(), entry.clone());
                    tracker.unsettled.insert(record.txn_id, entry);
                }
                // Issue #1380: a settled stub owes nothing -- it must NOT
                // re-enter the resolver's backlog (the whole point), only the
                // reaper's list.
                txn::TxnStatus::Settled { settled_ts, .. } => {
                    tracker
                        .settled
                        .insert(record.txn_id, (logical.to_vec(), settled_ts));
                }
            }
        }
    };
    // One bounded sub-range at a time (see [`scan_chunk_ranges`]): this scan
    // used to materialise every row of the tablet at once, which at a few
    // hundred thousand transactions of history was tens of MB of transient
    // allocation per group start that the allocator then kept as RSS.
    match scope.physical_bounds() {
        (start, Some(end)) => {
            for_each_scan_chunk(storage, &start, &end, |rows| {
                absorb(rows);
                true
            })
            .await;
        }
        // Only `StorageScope::whole()`'s parent scope (no prefix at all).
        (_, None) => absorb(storage.entries().await.unwrap_or_default()),
    }
    tracker
}

/// The outcome of resolving one raw, envelope-tagged stored value against a
/// read (ADR 0018 §2/PR3, extended PR4, unified PR2 of the
/// torn-pair-fix stack): either a value has been determined (`Value`,
/// `Some` present / `None` absent); the covering transaction's **local**
/// record is `Pending` (this same tablet holds the record — the
/// single-participant/anchor case — but it hasn't decided yet); or the
/// record could not be found in this tablet's own scope at all (`Foreign`
/// — either it genuinely lives on another tablet, ADR 0018 §2/PR4's
/// multi-participant case, or the anchor's own stage just hasn't applied
/// here yet) — see `RaftKvNode::resolve_once_step`'s doc for the exact
/// per-status rules.
///
/// **`Pending` and `Foreign` carry the identical [`IntentInfo`] payload**
/// (the torn-pair-fix stack's ADR 0018 §2 amendment) — a caller with no
/// cross-tablet resolver treats them identically (both are "can't resolve
/// locally, retry"), but a caller that *can* chase an intent down (a status
/// query + push, ADR 0018 §2/PR4 §3) now runs the exact same recipe for
/// either outcome: `record_table`/`record_key` route to the record's actual
/// owner transparently, whether that happens to be this same tablet (the
/// `Pending` case) or a different one (`Foreign`). See
/// [`linearizable_get_served_fast`](RaftKvNode::linearizable_get_served_fast)'s
/// doc and `animusd::ClientCtx::cp_get_local_resolving`/
/// `cp_get_local_snapshot`, the two callers that act on this.
/// The outcome of [`RaftKvNode::local_get_for_ship`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ShipGet {
    /// A committed value, or `None` for no such row.
    Value(Option<Vec<u8>>),
    /// A pending intent covers the key; the shipper must retry later.
    Pending,
}

enum ResolveStep {
    Value(Option<Vec<u8>>),
    Pending(IntentInfo),
    Foreign(IntentInfo),
}

/// Everything a caller needs to chase down an intent's covering transaction
/// (ADR 0018 §2/PR4, generalized to the local case by the torn-pair-fix
/// stack's ADR 0018 §2 amendment): the transaction's identity, its record's
/// logical key, and the **table** whose tablet ring owns that key (a record
/// key alone doesn't identify a table — see `txn::Envelope::Intent`'s doc).
/// **Not always "another tablet"** despite the historical name of the
/// `Foreign` variant that first introduced this struct — [`ResolveStep::
/// Pending`] carries the identical shape for a record this *same* tablet
/// already holds (the single-participant/anchor case), so a caller can
/// route `record_table`/`record_key` through its ordinary cross-tablet
/// lookup (e.g. `animusd`'s `ClientCtx::cp_route`) uniformly either way —
/// it transparently resolves back to this tablet when the record happens to
/// be local. Consumed by a coordinator (`animusd`) that routes a
/// `ClientRequest::TxnStatus` to `record_table`/`record_key`'s owning
/// tablet, then calls
/// [`RaftKvNode::resolve_intent_given_status`](RaftKvNode::resolve_intent_given_status)
/// with the reply.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct IntentInfo {
    pub txn_id: TxnId,
    pub record_key: Vec<u8>,
    pub record_table: String,
    pub staged_value: Option<Vec<u8>>,
    /// **ADR 0018 §2/PR5**: the intent's own applied HLC timestamp
    /// (unpacked from its engine version — `assert_ts_monotonic`'s own
    /// invariant guarantees this is a real, meaningful point in this
    /// group's causal history). A recovery pusher whose `TxnStatus`/
    /// `TxnRecordView` query finds **no record at all** (a real,
    /// already-acknowledged possibility — the anchor's own stage can
    /// silently no-op at apply time on a fence/seal miss, exactly like a
    /// participant's stage already could, PR4) has no `created_ts` to
    /// grace-gate against; this is the documented substitute, since it's
    /// the only trustworthy timestamp anyone still holds for this
    /// transaction in that case. See `ClientCtx::txn_recover`'s doc.
    pub version: HlcTimestamp,
}

/// A recovery pusher's view of a transaction record (ADR 0018 §2/PR5) — the
/// public mirror of `txn::TxnRecord` a cross-tablet caller reads back via
/// [`RaftKvNode::txn_record_view`], carrying everything
/// `animusd::ClientCtx::txn_recover` needs to drive the push protocol
/// without this crate exposing its internal record representation.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct TxnRecordView {
    pub status: TxnDecisionStatus,
    /// Every key this transaction staged anywhere, as `(table, span)` pairs
    /// — see `txn::TxnRecord::intent_spans`'s doc.
    pub intent_spans: Vec<(String, KeyRange)>,
    pub created_ts: HlcTimestamp,
}

/// The outcome of a **non-blocking, single-attempt** linearizable read (ADR
/// 0018 §2/PR4) — see [`RaftKvNode::linearizable_get_served_fast`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum FastRead {
    /// The value is already resolved (present, or genuinely absent).
    Value(Option<Vec<u8>>),
    /// A **local** record covers this key and is still `Pending` — the
    /// caller may fall back to the bounded local wait
    /// ([`RaftKvNode::linearizable_get_served`], correct for a genuinely
    /// single-key read), or — since the torn-pair-fix stack's ADR 0018 §2
    /// amendment gave this variant the same [`IntentInfo`] payload
    /// `Foreign` carries — treat it identically to `Foreign` via a status
    /// query + push + resolve, never blocking (the design a
    /// `TransactGetItems` quiescent round needs: see
    /// `animusd::ClientCtx::cp_get_local_snapshot`).
    Pending(IntentInfo),
    /// The intent's record could not be found in this tablet's own scope —
    /// see [`IntentInfo`]'s doc for how a caller resolves it. Carries the
    /// same payload shape as `Pending` above, by design.
    Foreign(IntentInfo),
}

/// WAL filename stem for a tablet group's Raft log (distinct from the control
/// plane's `raft.wal`, so a node can host both without collision).
const WAL: &str = "raftkv.wal";

/// The **per-tablet** WAL filename on a node's `raftkv` env: `raftkv.wal.{stream}`.
/// Since ADR 0026 Stage B every tablet a node hosts shares one env/port
/// (stream-addressed) and, since ADR 0028, one shared `StorageEngine` too — but
/// `Disk` files are keyed by name, not by stream, so each tablet's consensus
/// **log** still needs its own file on that shared env. Physically consolidating
/// every tablet's log into one multiplexed file per node
/// (`animus_control::SharedWal`, tagged by tablet — built but not yet wired in,
/// see the root `CLAUDE.md`) is a further, separately-tested step; this keeps
/// the write path simple and correct in the meantime. Public so a teardown path
/// (drop-table GC, ADR 0024) can delete a stopped group's exact WAL file.
pub fn wal_file(stream: u64) -> String {
    format!("{WAL}.{stream}")
}

/// The **per-node** shared WAL filename (C-05 PR 2, ADR 0028): every hosted
/// tablet's `RaftCore` log persists into this ONE file, tagged by tablet
/// (`animus_control::PersistedState::encode_tagged_record`, one `SWL1`
/// line per record), when a node is started with `--shared-wal`/`cluster_settings.shared_wal`. A distinct
/// name from [`WAL`]/[`wal_file`] on purpose — the two layouts live at
/// disjoint filenames on the same data directory, so flipping the flag
/// against an existing data dir never mixes them (see
/// [`animus_control::shared_wal`]'s module doc, "Layout-mismatch (flag-flip)
/// safety"). Public for the same reason [`wal_file`] is: a teardown path
/// needs the name without owning a `SharedWal` handle (unused here — see
/// `host::Reconciler::erase_tablet_files`, which forgets a tablet from an
/// already-held `SharedWal` instead of deleting a file).
pub const SHARED_WAL: &str = "raftkv.wal.shared";

/// A running data-plane Raft node for one tablet group. Cheap to clone; clones
/// share the one [`RaftCore`] + engine. The driver loop runs on `env`.
#[derive(Clone)]
pub struct RaftKvNode<E: Env, S: StorageEngine> {
    env: E,
    core: Arc<Mutex<KvCore>>,
    storage: S,
    reads: Arc<Mutex<ReadState>>,
    cas: Arc<Mutex<CasResults>>,
    /// Per-`TxnStage` apply-time outcomes (ADR 0018 §2 apply-time write-key
    /// conditions amendment) — see [`StageOutcomes`]'s doc.
    stage: Arc<Mutex<StageOutcomes>>,
    /// Per-`TxnResolve` apply-time outcomes (ADR 0018 §2 write-loss
    /// amendment §3/§6) — see [`ResolveOutcomes`]'s doc.
    resolve: Arc<Mutex<ResolveOutcomes>>,
    /// Per-`KindBatch` apply-time outcomes — see [`KindBatchOutcomes`]'s doc.
    kind_outcomes: Arc<Mutex<KindBatchOutcomes>>,
    /// Leader-local `KvCommand::KindEval` result payloads (ADR 0054
    /// mechanism 3) — see [`KindEvalResults`]'s doc.
    kind_eval_results: Arc<Mutex<KindEvalResults>>,
    /// Leader-local `KvCommand::KindEvalBatch` per-item result payloads
    /// (issue #996 layer 1) — see [`KindEvalBatchResults`]'s doc.
    kind_eval_batch_results: Arc<Mutex<KindEvalBatchResults>>,
    /// Highest Raft log index the **apply task** has merged into the engine. The
    /// consensus loop advances the core's `last_applied` (its buffer cursor) as soon
    /// as entries are committed+durable, but the async apply task lags behind
    /// merging them into the engine — so linearizable reads gate on *this* (engine
    /// progress), never `last_applied`, or they could read past the engine's state.
    engine_applied: Arc<AtomicU64>,
    /// Wake-on-apply companion to [`engine_applied`](Self::engine_applied):
    /// bumped at every site `engine_applied` advances, so a caller confirming
    /// a specific accepted index (`animusd::write_path`) can park on
    /// [`AppliedWatch::changed`] instead of polling on a timer. See
    /// [`applied_watch`](Self::applied_watch).
    applied_watch: AppliedWatch,
    /// Set by [`shutdown`](Self::shutdown); both the consensus loop and the apply
    /// task observe it and exit.
    halted: Arc<AtomicBool>,
    /// Set by the **consensus loop** just before it returns.
    stopped: Arc<AtomicBool>,
    /// Set by the **apply task** just before it returns. The group's durable
    /// artifacts are quiescent only once *both* tasks have stopped
    /// ([`is_stopped`](Self::is_stopped)) — the teardown path (drop-table GC) waits
    /// on that before deleting the engine/WAL.
    apply_stopped: Arc<AtomicBool>,
    /// True while the apply task is **paused on ENOSPC** (R-01 (d) residual,
    /// issue #1218; see `apply_stall`). Reported by
    /// [`is_storage_full`](Self::is_storage_full) alongside the suspect WAL.
    apply_stalled: Arc<AtomicBool>,
    /// **Wake-on-propose** signal: a proposer raises it to make the consensus loop
    /// replicate a freshly appended entry immediately, cutting single-write latency
    /// (ADR 0017) — no waiting on the next heartbeat tick.
    propose_signal: Arc<ProposeSignal>,
    /// **Wake-on-commit** signal (ADR 0044 phase-1 PR1): raised by the consensus
    /// loop and by [`shutdown`](Self::shutdown) so the apply task's idle back-off
    /// races this against [`APPLY_SAFETY_POLL`] instead of spinning on
    /// `APPLY_IDLE_POLL`. See [`ApplySignal`]'s doc for the enumerated raise points.
    apply_signal: Arc<ApplySignal>,
    /// **Driver-level wake** signal (ADR 0044 phase-1 PR2): raised by
    /// [`shutdown`](Self::shutdown) and [`wake`](Self::wake) so the consensus
    /// loop's park races this alongside `propose_signal`/inbound traffic/the
    /// timer arm — the hook phase-1 PR3's quiescence (a timerless park) and
    /// PR4's proactive external wake both need. See [`WakeSignal`]'s doc.
    wake_signal: Arc<WakeSignal>,
    /// **Fork-observed** signal (ADR 0058 Train 2 rung 4 layer 1): raised by
    /// the apply task the instant it durably applies `KvCommand::
    /// SplitTablet`, so `host::Reconciler::fork_wake` can wake the moment a
    /// LOCAL fork happens instead of on this replica's next scheduled tick.
    /// See [`ForkSignal`]'s doc.
    fork_signal: Arc<ForkSignal>,
    /// Observability sink (ADR 0015). The public propose API records the real
    /// accept/reject outcome into it, and the consensus loop + apply task each hold
    /// a clone for the commit/apply/read-barrier/snapshot recording sites. Cheap to
    /// clone; defaults to `env.metrics()` (a per-node recording sink under `SimEnv`, a real sink under
    /// `ProdEnv`) — see [`start_with_metrics`](Self::start_with_metrics) to observe
    /// it under simulation.
    metrics: MetricsHandle,
    /// This group's confinement within `storage` — see [`StorageScope`]'s doc.
    /// `StorageScope::whole()` (the default for every existing constructor)
    /// makes every physical-key operation an identity transform.
    ///
    /// Bound to the **base row kind** (ADR 0041 §3), so every read, write,
    /// fence, txn record and byte estimate that has always used `scope` still
    /// addresses exactly the base data. Other kinds go through
    /// [`kind_scopes`](Self::kind_scopes).
    scope: StorageScope,
    /// Every row kind's scope, indexed by selector (ADR 0041 §3) — the base
    /// entry is the same scope as [`scope`](Self::scope). All share one live
    /// `KeyRange`, so a split narrows every kind together. Iterated wherever an
    /// operation is about the *whole tablet* rather than one kind: the snapshot
    /// image and drop-table GC's erase.
    kind_scopes: [StorageScope; ALL_KINDS.len()],
    /// This group's network multiplexing key (ADR 0026 Stage B): every send/recv
    /// goes out on `(peer, stream)`/`(self, stream)` instead of a peer's default
    /// inbox. `PRIMARY_STREAM` (the default for every existing constructor) is
    /// byte-for-byte today's behavior (`Env::send`/`recv` already forward to
    /// `send_stream`/`recv_stream` with `PRIMARY_STREAM`). The seam a later PR
    /// uses so several tablet groups can share one node's inbox (stream =
    /// tablet id) instead of each minting a distinct `Coresident` sibling id.
    stream: u64,
    /// This group's per-node Hybrid Logical Clock (ADR 0018 §2/PR2), which
    /// every mutating propose method mints a fresh `ts` from
    /// (`hlc::HlcTimestamp`, packed as the engine MVCC version at apply —
    /// see `apply_and_compact`). Replaces the retired `version_floor`
    /// cross-group-LWW fix: rather than a structural version-space
    /// separation, cross-group ordering now comes from **witnessing**
    /// (`Hlc::witness`, at WAL recovery, on every received entry, on
    /// snapshot install, and — the one witness this field's own
    /// construction performs — at group start, off this tablet's own
    /// engine's `latest_version()`) plus, for the residual in-flight-write
    /// race witnessing alone can't close, the **range seal** (`seal.rs`).
    /// **Issue #804 amendment**: `latest_version()` alone only reflects the
    /// highest MVCC version some entry actually WROTE, which a committed
    /// entry whose apply wrote no row (a failed `Cas`, an aborted txn, ...)
    /// never advances — a durable per-tablet marker (`hwm.rs`) now backs
    /// both `latest_version()`-reading witness points once compaction would
    /// otherwise drop such an entry from WAL replay, and `InstallSnapshot`'s
    /// own image additionally carries the sender's own high-water mark in
    /// its header, folded in at install alongside `latest_version()` (see
    /// `engine_image`/`install_engine_image`'s docs).
    hlc: Arc<Hlc>,
    /// The per-tablet **read-timestamp cache** (ADR 0018 §2/PR2b,
    /// `ts_cache.rs`): leader-local, in-memory, best-effort write-conflict
    /// push. Bumped by every served read (`linearizable_get`/`_scan`,
    /// `read_at`/`scan_at`); consulted at propose time by every mutating
    /// method to push a write's `ts` above any read it would otherwise land
    /// at or below. Losing it (a crash/restart) is always safe — see the
    /// module doc.
    ts_cache: Arc<Mutex<TsCache>>,
    /// This group's **committed read ceiling** (ADR 0018 §2/PR2b,
    /// `ceiling.rs`): the highest `KvCommand::ReadCeiling` timestamp this
    /// group has *applied* so far, packed via [`hlc::pack`] for lock-free
    /// access. A read may only be served at a `ts` strictly below this.
    /// Updated by the apply task (`apply_and_compact`'s `ReadCeiling` arm);
    /// read by this handle's own `ensure_ceiling_above`/`read_at`/`scan_at`.
    committed_ceiling: Arc<AtomicU64>,
    /// ADR 0050 rung 5: whether this group has applied its split-cutover
    /// [`KvCommand::Freeze`] — set by the apply arm, re-latched at group
    /// start from the whole-range seal marker, read by
    /// [`is_frozen`](Self::is_frozen) (the pre-propose refusal `animusd`'s
    /// write/txn helpers consult). Never cleared: a frozen parent's only
    /// future is retirement at cutover.
    frozen: Arc<AtomicBool>,
    /// Persist-round accounting shared with the consensus loop and the apply
    /// task's compaction rewrite — here only so [`is_storage_full`](Self::is_storage_full)
    /// can read the group's WAL-suspect (ENOSPC) state.
    persist: Arc<PersistProgress>,
    /// The highest `ReadCeiling` **candidate** this leader has ever
    /// proposed (whether committed yet or not), packed via [`hlc::pack`] —
    /// disambiguates two `ensure_ceiling_above` calls that independently
    /// compute the same [`Hlc::uncertainty_upper`] margin (millisecond-
    /// granular, so this collides more easily than an ordinary mint).
    /// **Deliberately separate from `hlc`**: unlike `Hlc::witness`, bumping
    /// this ratchet never feeds back into what `hlc.mint` produces for an
    /// ordinary read/write, so proposing a ceiling never drags this
    /// group's own future timestamps toward the (deliberately
    /// future-shifted) margin — see `next_ceiling_candidate`'s doc for the
    /// cascade that mistake caused.
    last_ceiling_candidate: Arc<AtomicU64>,
    /// The `ts` of the **last command this leader has itself proposed**
    /// (appended to its own Raft log), packed via [`hlc::pack`] — **not**
    /// `committed_ceiling`, which only reflects what has been *applied*.
    /// Every ts-producing path (`mint_pushed`, `next_ceiling_candidate`, and
    /// [`propose_freeze`](Self::propose_freeze)'s bare mint) must additionally
    /// exceed this floor, and [`propose_ordered`](Self::propose_ordered)
    /// advances it, all inside the same held `core` lock — the fix for a
    /// real regression: a write's own `mint_pushed` floor check only
    /// consulted `ts_cache`/`committed_ceiling` (both applied-time state),
    /// so it could still mint below a `ReadCeiling` that had *already been
    /// appended to the log* (its artificially-`HLC_MAX_OFFSET`-ahead `ts`,
    /// via `Hlc::uncertainty_upper`) but not yet applied — the apply task
    /// lags the consensus loop by design (ADR 0017's driver-liveness
    /// split), so "already logged" and "already applied" are never the same
    /// instant. See `propose_ordered`'s doc and `docs/engineering-lessons.md`.
    last_proposed_ts: Arc<AtomicU64>,
    /// The Raft **term** at which [`mint_pushed`](Self::mint_pushed) last
    /// absorbed `committed_ceiling()` into [`ts_cache`](Self::ts_cache)'s
    /// `low_water` (ADR 0018 §2 amendment — the `mint_pushed`
    /// clock-witnessing-runaway fix's per-term absorption). Initialized to
    /// `u64::MAX`, a sentinel no real Raft term ever reaches, so the very
    /// first mint on a fresh group (term 0 or otherwise) always absorbs.
    /// Read-then-written only from inside `mint_pushed`, which itself only
    /// ever runs while `propose_ordered`/`propose_ordered_aux` hold the
    /// `core` lock — so despite the plain (non-CAS) swap, there is never a
    /// concurrent writer to race. See `mint_pushed`'s doc for the safety
    /// argument this absorb-once-per-term schedule rests on.
    last_absorbed_term: Arc<AtomicU64>,
    /// This group's transaction-record tracker (ADR 0018 §2/PR5) —
    /// `animusd`'s `txn_resolver_loop` reads it via
    /// [`pending_txns`](Self::pending_txns)/
    /// [`unresolved_decided`](Self::unresolved_decided). See [`TxnTracker`]'s
    /// doc for the exact insert/remove rules and the rebuild-at-start
    /// source.
    txn_tracker: Arc<Mutex<TxnTracker>>,
    /// ADR 0044 phase-1 PR5, fork D: an **external** quiesce veto any
    /// subsystem outside this crate may hold — `animusd`'s
    /// `change_consumer_loop` sets this for a group whose change log was
    /// non-empty on its last sweep (see
    /// [`set_quiesce_veto`](Self::set_quiesce_veto)). ORed with this
    /// group's own in-crate `txn_tracker`-derived veto (a non-empty
    /// [`TxnTracker`] always vetoes on its own, no external input needed)
    /// before being fed to [`RaftCore::set_quiesce_veto`] once per
    /// consensus-loop iteration, alongside `quiesce_engine_caught_up`.
    /// Defaults `false` — zero behavior change for every caller that never
    /// touches it.
    external_quiesce_veto: Arc<AtomicBool>,
    /// Node-local: this replica sits in its table's **witness** Region (ADR
    /// 0075 section 3.6) and so must never serve a replica-local eventual
    /// read. Set by the tablet-host reconciler from the replicated global-table
    /// spec ([`set_witness`](Self::set_witness)); [`stale_read_ready`]
    /// (Self::stale_read_ready) then declines, so every eventual read falls
    /// back to (or forwards to) a full replica. Defaults `false`.
    witness: Arc<AtomicBool>,
    /// Freshness stamp for `external_quiesce_veto` (issue #302 fix): the
    /// value of [`engine_applied_index`](Self::engine_applied_index) the
    /// external caller's own observation is valid through — see
    /// [`set_quiesce_veto`](Self::set_quiesce_veto)'s doc for the contract.
    /// Fed to [`RaftCore::set_quiesce_veto`] alongside the bool, once per
    /// consensus-loop iteration, so `quiesce_entry_ok` can reject a `false`
    /// veto that describes engine content older than what's since
    /// committed. Defaults `u64::MAX` — matches `RaftCore`'s own
    /// never-engaged sentinel, so a caller that never calls
    /// `set_quiesce_veto` for this group imposes no freshness requirement
    /// at all (identical to pre-fix behavior).
    external_quiesce_veto_fresh_through: Arc<AtomicU64>,
    /// Every distinct voter configuration this group has adopted, in
    /// adoption order (issue #596) — see [`VoterHistory`]'s doc for why this
    /// exists and [`voter_history`](Self::voter_history) for the read side.
    voter_history: Arc<Mutex<VoterHistory>>,
    /// The `(commit ts, ordinal)` of the **most recently materialized**
    /// `KIND_CHANGE` record this group has applied (issue #859) — an
    /// incrementally-maintained cache of the same maximum a full
    /// decode-and-sort of [`pending_changes`](Self::pending_changes) would
    /// find, kept cheap to read on every `GetShardIterator{LATEST}` call
    /// instead of re-scanning the whole hot tail for it.
    ///
    /// **Why this is always the true max, not just the latest write's own
    /// value**: every applied entry's `ts` is strictly greater than every
    /// `ts` applied before it ([`assert_ts_monotonic`]), and within one
    /// entry `ordinal` only ever increases (`materialize_derived`'s own
    /// doc) — so the sequence of `(ts, ordinal)` pairs this field is ever
    /// set to is itself non-decreasing. Updated in-memory, synchronously,
    /// at every one of `apply_and_compact`'s `materialize_derived` call
    /// sites whose `change_log` was non-empty — never written durably (no
    /// new marker key, unlike `ceiling.rs`/`hwm.rs`'s precedent): a restart
    /// re-seeds it from one bounded engine scan at group start
    /// (`start_inner`'s caller, `drive`), the same one-time cost `sealed`/
    /// `committed_ceiling`/`txn_tracker` already pay there, so every
    /// `GetShardIterator{LATEST}` call while the process is up stays O(1).
    /// `None` means "no `KIND_CHANGE` record has ever been observed for
    /// this tablet" — the caller's own fallback (the stream's sealed
    /// watermark) mirrors `hot_read`'s own `unwrap_or` exactly.
    ///
    /// **Every path that replaces this group's engine content wholesale
    /// must re-seed this field, not just `start_inner`'s fresh boot.**
    /// `InstallSnapshot` is the one that does, on an ALREADY-RUNNING
    /// replica: `apply_and_compact`'s install branch re-seeds it with a
    /// fresh `scan_hot_change_max`, `max()`-folded via
    /// `note_hot_change_write` (the identical re-seed `txn_tracker` gets
    /// right beside it, and for the same reason — see that call site's own
    /// doc). Checked and found **not** a gap: `KvCommand::SeedBatch` (the
    /// restore driver's row-merge command) never carries a `KIND_CHANGE`
    /// row — backup capture's own `CAPTURE_KINDS` is `[KIND_BASE, KIND_LSI,
    /// KIND_FOOTPRINT]` only, and `backup_restore.rs`'s own doc is explicit
    /// that "`KIND_CHANGE` is deliberately never reproduced" (a restored
    /// table's change log starts fresh); an in-place split's child groups
    /// and a wiped-then-rehosted tablet are both a **brand-new**
    /// `RaftKvNode` (a fresh `start_inner`/`drive` call), so they get this
    /// field's normal boot-time seed like any other fresh group — there is
    /// no already-running node whose cache needs folding in.
    hot_change_max: Arc<Mutex<Option<(HlcTimestamp, u32)>>>,
    /// Issue #1064 part-2 test seam — see [`CompactTuning`]'s own doc.
    /// `Arc` (not owned inline) because both the consensus-loop-adjacent
    /// public setter below and the apply task (which reads it every pass)
    /// need their own handle, mirroring every other cross-task field here.
    compact_tuning: Arc<CompactTuning>,
    /// ADR 0073 Phase 2 (P2-B): this group's feature-gate handle. A floor
    /// handle (`ClusterFeatures::new()`) unless the caller injected the
    /// node's control-fed one (`start_hosted_with_options`); read by every
    /// wire-send, snapshot-image and propose site (see `gates.rs`).
    features: ClusterFeatures,
    /// ADR 0080 decision 1: the node's propose admission (the per-group
    /// backlog bound and the `QueuedBytes` budget); `None` = unbounded, the
    /// pre-ADR behaviour. The group's byte ring lives on `applied_watch`.
    admission: Option<admission::NodeAdmission>,
    /// ADR 0080 (quiesced groups): the node's awake admission and this
    /// group's stream, read by `gated_propose` for the cold-wake refusal.
    awake_cold: Option<(AwakeAdmission, u64)>,
}

/// A bounded, in-process ring of every distinct value of `T` a
/// [`RaftKvNode`] has observed for some per-tick recomputed fact, in
/// observation order. Exists because a transient intermediate's own
/// DURATION is an implementation timing artifact, never a property this
/// crate promises — an external poller sampling the live voter set on a
/// fixed interval can race that window shut — see
/// `crates/animusd/tests/split_placing_two_replica_diff_e2e.rs` and
/// `docs/engineering-lessons.md`'s matching entry for the incident this
/// closes. Recording the sequence here, inside the same consensus-loop
/// iteration that already re-derives every other "recompute live, once per
/// tick" fact (`state_machine_behind`, the quiesce veto), makes the
/// intermediate provable from a durable-for-this-uptime record instead of
/// from how fast an external caller happens to poll.
///
/// **This same once-per-tick sampling cadence is not fine-grained enough
/// for the LEARNER set** (issue #944): unlike a voter-set change (which
/// only ever changes via network-replicated log entries, so this
/// consensus-loop's own per-message processing bounds how much can happen
/// between two samples), a leader's own `add_learner`/`promote_learner`
/// calls (`RaftKvNode::reconfigure_step`) mutate the shared `RaftCore`
/// SYNCHRONOUSLY, from whichever task calls them (the host reconciler's own
/// tick, not this drive loop) — and a follower's own per-entry `log_append`
/// can likewise apply several batched config-changing entries before this
/// loop ever gets scheduled to sample in between. Sampling from here can
/// therefore coalesce the whole add-then-promote sequence into one record,
/// silently skipping the transient learner state entirely — see
/// `crates/animusd/tests/learner_reconfigure.rs`'s
/// `spare_replacement_passes_through_an_observable_learner_state_and_keeps_serving`
/// for the flake this caused. The learner/voter JOINT history that closes
/// it (`RaftCore::config_history`, recorded synchronously at the one real
/// mutation site, `apply_config`, in `animus-control`) therefore lives
/// **inside the core**, not here — see that method's own doc.
///
/// Deliberately **not** rebuilt at group start/recovery — unlike
/// `sealed`/`committed_ceiling`/`txn_tracker`, "what voter sets has this
/// process observed" is a pure observability question about the CURRENT
/// uptime, not a durable fact any correctness path depends on; a restart
/// legitimately starts a fresh history (seeded with the just-recovered
/// config, same as a fresh group's initial config).
#[derive(Debug, Default)]
struct VoterHistory {
    entries: std::collections::VecDeque<(Nanos, BTreeSet<NodeId>)>,
}

impl VoterHistory {
    /// Oldest-dropped ring capacity — generous next to any single
    /// reconfigure sequence this crate's own `reconfigure_step` can produce
    /// (a two-of-three-replica-diff swap is at most five distinct
    /// configurations: 3→4→5→4→3, see `tests/reconfigure_multi_replica_
    /// diff.rs`), while keeping the ring's memory bounded across a tablet
    /// group's whole uptime.
    const CAPACITY: usize = 64;

    /// Append `voters` if it differs from the most recently recorded entry
    /// (or the ring is empty so far) — a no-op call on an unchanged config
    /// (the overwhelming majority of consensus-loop iterations) costs one
    /// `BTreeSet` comparison, no further clone or allocation.
    fn record(&mut self, now: Nanos, voters: BTreeSet<NodeId>) {
        if self.entries.back().is_some_and(|(_, last)| last == &voters) {
            return;
        }
        if self.entries.len() >= Self::CAPACITY {
            self.entries.pop_front();
        }
        self.entries.push_back((now, voters));
    }

    fn snapshot(&self) -> Vec<(Nanos, BTreeSet<NodeId>)> {
        self.entries.iter().cloned().collect()
    }
}

/// Every knob of [`RaftKvNode::start_hosted_with_options`]. `Default` is
/// today's plain [`start_hosted`](RaftKvNode::start_hosted): no campaign, a
/// boot-time cluster check, no batcher, private WAL, floor features.
pub struct HostedOptions<E: Env> {
    /// Campaign immediately (see `start_hosted_campaigning`'s doc).
    pub campaign_immediately: bool,
    /// Skip the issue #900/#667 boot-time cluster check (a split child's
    /// replicas; see `DriveState::skip_cluster_check`).
    pub skip_cluster_check: bool,
    /// Coalesce bare heartbeats through this per-node batcher.
    pub heartbeat_batcher: Option<HeartbeatBatcher<E>>,
    /// Route the group's Raft log through the per-node shared WAL.
    pub shared_wal: Option<Arc<SharedWal<KvCommand, KvState>>>,
    /// The node's feature-gate handle.
    pub features: ClusterFeatures,
    /// The node's election-backpressure handles (ADR 0078): the campaign
    /// governor (and, once installed, the lag monitor). `Default` is all off.
    pub backpressure: ElectionBackpressure,
}

impl<E: Env> Default for HostedOptions<E> {
    fn default() -> Self {
        Self {
            campaign_immediately: false,
            skip_cluster_check: false,
            heartbeat_batcher: None,
            shared_wal: None,
            features: ClusterFeatures::new(),
            backpressure: ElectionBackpressure::default(),
        }
    }
}

impl<E: Env, S: StorageEngine + 'static> RaftKvNode<E, S> {
    /// Start a tablet group node over `env`, backed by `storage`. `all_nodes` is
    /// the group's full replica set (including this node). Spawns the driver loop.
    ///
    /// Metrics (ADR 0015) are recorded into the env's own sink (`env.metrics()`) —
    /// for `ProdEnv` a real recording handle, so an assembled production node
    /// accumulates CP-plane counters with no extra wiring. To observe the counters
    /// under deterministic simulation (where `SimEnv::metrics()` is the no-op
    /// default), construct with [`start_with_metrics`](Self::start_with_metrics)
    /// and pass a recording [`MetricsHandle`] the test keeps.
    pub fn start(env: E, all_nodes: Vec<NodeId>, storage: S) -> Self {
        let metrics = env.metrics();
        Self::start_inner(
            env,
            all_nodes,
            storage,
            metrics,
            StorageScope::whole(),
            PRIMARY_STREAM,
            false,
            false,
            None,
            None,
            ClusterFeatures::new(),
            ElectionBackpressure::default(),
        )
    }

    /// Like [`start`](Self::start), but with an explicit `scope` (see
    /// [`StorageScope`]'s doc). Since ADR 0050 rung 1 `storage` is this
    /// tablet's own **private** engine; `scope` carries the tablet's
    /// immutable declared range and derives the per-kind key prefixes.
    pub fn start_scoped(env: E, all_nodes: Vec<NodeId>, storage: S, scope: StorageScope) -> Self {
        let metrics = env.metrics();
        Self::start_inner(
            env,
            all_nodes,
            storage,
            metrics,
            scope,
            PRIMARY_STREAM,
            false,
            false,
            None,
            None,
            ClusterFeatures::new(),
            ElectionBackpressure::default(),
        )
    }

    /// Like [`start_scoped`](Self::start_scoped), but the group also sends/recvs
    /// on `stream` (ADR 0026 Stage B) instead of `PRIMARY_STREAM` — the mechanism
    /// that lets several tablet groups share one **node id**'s inbox (multiplexed
    /// by stream, typically the tablet id) instead of each minting a distinct
    /// `Coresident` sibling id. Combined with a shared `storage` + distinct
    /// `scope`s, this is the full "several tablets co-resident on one node" shape
    /// `animusd`'s real hosting path (`cp_join_host`) uses — `stream` doubles as
    /// this group's tablet id for the range-seal marker's key (`seal.rs`),
    /// mirroring the reconciler's own `stream = tablet.0` convention.
    pub fn start_hosted(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        scope: StorageScope,
        stream: u64,
    ) -> Self {
        let metrics = env.metrics();
        Self::start_inner(
            env,
            all_nodes,
            storage,
            metrics,
            scope,
            stream,
            false,
            false,
            None,
            None,
            ClusterFeatures::new(),
            ElectionBackpressure::default(),
        )
    }

    /// Like [`start_hosted`](Self::start_hosted), but every bare (no-entries)
    /// heartbeat this group's own `tick()` would otherwise ship immediately
    /// is instead handed to `batcher` (ADR 0044 phase 2) — coalesced with
    /// every other group `batcher` also serves, into one physical wire
    /// frame per destination per flush, rather than one frame per group.
    /// `None` is byte-for-byte [`start_hosted`](Self::start_hosted) (the
    /// production default for PR 2 — off unless a caller opts in);
    /// `host::Reconciler::enable_heartbeat_batching` is the production
    /// call site that passes `Some`. See [`heartbeat_batch`]'s module doc
    /// for the full design.
    pub fn start_hosted_with_batcher(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        scope: StorageScope,
        stream: u64,
        batcher: Option<HeartbeatBatcher<E>>,
    ) -> Self {
        Self::start_hosted_with_batcher_and_shared_wal(
            env, all_nodes, storage, scope, stream, batcher, None,
        )
    }

    /// Like [`start_hosted_with_batcher`](Self::start_hosted_with_batcher),
    /// with the additional `shared_wal` opt-in (C-05 PR 2, ADR 0028): `Some`
    /// routes this group's own Raft log persistence through the given
    /// per-node [`SharedWal`] (tagged by `TabletId(stream)`) instead of this
    /// group's own private `wal_file(stream)`. `None` (every pre-C-05-PR-2
    /// caller) is byte-for-byte today's per-group-file behavior — the
    /// production default until PR 3's cutover; `host::Reconciler::
    /// enable_shared_wal` is the production opt-in.
    pub fn start_hosted_with_batcher_and_shared_wal(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        scope: StorageScope,
        stream: u64,
        batcher: Option<HeartbeatBatcher<E>>,
        shared_wal: Option<Arc<SharedWal<KvCommand, KvState>>>,
    ) -> Self {
        let metrics = env.metrics();
        Self::start_inner(
            env,
            all_nodes,
            storage,
            metrics,
            scope,
            stream,
            false,
            false,
            batcher,
            shared_wal,
            ClusterFeatures::new(),
            ElectionBackpressure::default(),
        )
    }

    /// Like [`start_hosted_with_batcher_and_shared_wal`]
    /// (Self::start_hosted_with_batcher_and_shared_wal), but for a replica
    /// the caller already knows, by construction, is a split child's
    /// non-campaigning sibling — every replica
    /// [`host::Reconciler::materialize_split_child`](crate::host) hosts
    /// OTHER than the one it also passes `campaign: true` for (see
    /// `start_hosted_campaigning_with_batcher_and_shared_wal`'s doc for
    /// that one). Skips the issue #900/#667 boot-time cluster check (see
    /// `DriveState::skip_cluster_check`'s doc for why this is safe here but
    /// not for [`start_hosted_with_batcher_and_shared_wal`]
    /// (Self::start_hosted_with_batcher_and_shared_wal)'s own ordinary
    /// fresh-hosting callers) without campaigning immediately — this
    /// replica still waits out the group's own randomized election timer
    /// (or a `RequestVote` from whichever sibling DID campaign), exactly
    /// like any other follower.
    pub fn start_hosted_split_follower_with_batcher_and_shared_wal(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        scope: StorageScope,
        stream: u64,
        batcher: Option<HeartbeatBatcher<E>>,
        shared_wal: Option<Arc<SharedWal<KvCommand, KvState>>>,
    ) -> Self {
        let metrics = env.metrics();
        Self::start_inner(
            env,
            all_nodes,
            storage,
            metrics,
            scope,
            stream,
            false,
            true,
            batcher,
            shared_wal,
            ClusterFeatures::new(),
            ElectionBackpressure::default(),
        )
    }

    /// Like [`start_hosted_split_follower_with_batcher_and_shared_wal`]
    /// (Self::start_hosted_split_follower_with_batcher_and_shared_wal),
    /// without the `shared_wal` opt-in — mirrors
    /// [`start_hosted_with_batcher`](Self::start_hosted_with_batcher)'s own
    /// relationship to
    /// [`start_hosted_with_batcher_and_shared_wal`](Self::
    /// start_hosted_with_batcher_and_shared_wal). A sim test that hand-hosts
    /// a group outside `host::Reconciler` (never going through
    /// `materialize_split_child` itself) uses this to accurately model a
    /// split child's non-campaigning replica alongside
    /// [`start_hosted_campaigning_with_batcher`](Self::
    /// start_hosted_campaigning_with_batcher)'s own campaigning one — see
    /// `heartbeat_batch_corpus.rs`'s `hosted_group_fixed_leader`.
    pub fn start_hosted_split_follower_with_batcher(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        scope: StorageScope,
        stream: u64,
        batcher: Option<HeartbeatBatcher<E>>,
    ) -> Self {
        Self::start_hosted_split_follower_with_batcher_and_shared_wal(
            env, all_nodes, storage, scope, stream, batcher, None,
        )
    }

    /// Like [`start_hosted`](Self::start_hosted), but this replica
    /// **campaigns for leadership immediately** instead of waiting out the
    /// freshly-bootstrapped group's own cold, randomized election timeout
    /// (ADR 0058 Train 2 rung 4 — the fix for the in-place split's measured
    /// write-blip regression: a forked child group with no leader parks a
    /// write behind `cp_route`'s election-wait branch until *some* timeout
    /// fires; this makes the fast path deterministic instead of waiting on
    /// one).
    ///
    /// **Only ever pass `true` for the replica that observed itself as the
    /// PARENT's current Raft leader at the moment it materializes this
    /// child** (`animus-cp-data::host`'s `materialize_split_child`, driven
    /// by `HostAction::MaterializeSplitChild.campaign` — set once, in
    /// `plan`, from that tick's already-gathered `TabletFacts::is_leader`,
    /// a purely local decision every replica makes independently). This is
    /// safe by construction, not merely by convention: the parent's current
    /// leader is necessarily a **voter** of the parent (`start_election`/
    /// `become_leader` are gated on `is_voter()`), and every child's
    /// `bootstrap_voters` is the parent's own full voter-**and**-learner
    /// union at the fork — a strict superset of the parent's voter set — so
    /// the self-nominating replica is always a voter of the child too. A
    /// learner can never satisfy `TabletFacts::is_leader` in the first
    /// place (a learner never campaigns, ADR 0058 Train 1), so this flag can
    /// never even be considered for one; `drive` additionally asserts
    /// `config().contains(&self_id)` right before calling
    /// `RaftCore::campaign_now` as a second, structural line of defense —
    /// see that assertion's own comment.
    ///
    /// In the common case exactly one replica passes `true` per child (the
    /// parent's own leader, materializing both children at once) — this
    /// is what gives each freshly-forked child a leader within roughly one
    /// pre-vote+vote round trip instead of a randomized cold-start wait. If
    /// the parent's leader crashed exactly at the fork (nobody's tick
    /// observes `is_leader` for the parent that round), every replica calls
    /// this with `false` and the child elects exactly the way it always did
    /// before this rung — the ordinary randomized-timeout path is the
    /// untouched fallback, never a second mechanism to keep in sync.
    pub fn start_hosted_campaigning(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        scope: StorageScope,
        stream: u64,
    ) -> Self {
        let metrics = env.metrics();
        Self::start_inner(
            env,
            all_nodes,
            storage,
            metrics,
            scope,
            stream,
            true,
            true,
            None,
            None,
            ClusterFeatures::new(),
            ElectionBackpressure::default(),
        )
    }

    /// Like [`start_hosted_campaigning`](Self::start_hosted_campaigning),
    /// with the identical `batcher` opt-in
    /// [`start_hosted_with_batcher`](Self::start_hosted_with_batcher)
    /// documents — the `host::Reconciler`'s own materialize-split-child
    /// path uses this one when both heartbeat batching and the
    /// deterministic-first-leader campaign are enabled together.
    pub fn start_hosted_campaigning_with_batcher(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        scope: StorageScope,
        stream: u64,
        batcher: Option<HeartbeatBatcher<E>>,
    ) -> Self {
        Self::start_hosted_campaigning_with_batcher_and_shared_wal(
            env, all_nodes, storage, scope, stream, batcher, None,
        )
    }

    /// Like [`start_hosted_campaigning_with_batcher`]
    /// (Self::start_hosted_campaigning_with_batcher), with the identical
    /// `shared_wal` opt-in
    /// [`start_hosted_with_batcher_and_shared_wal`](Self::
    /// start_hosted_with_batcher_and_shared_wal) documents — the
    /// `host::Reconciler`'s own materialize-split-child path uses this one
    /// when heartbeat batching, the deterministic-first-leader campaign, and
    /// the shared WAL are all enabled together.
    pub fn start_hosted_campaigning_with_batcher_and_shared_wal(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        scope: StorageScope,
        stream: u64,
        batcher: Option<HeartbeatBatcher<E>>,
        shared_wal: Option<Arc<SharedWal<KvCommand, KvState>>>,
    ) -> Self {
        let metrics = env.metrics();
        Self::start_inner(
            env,
            all_nodes,
            storage,
            metrics,
            scope,
            stream,
            true,
            true,
            batcher,
            shared_wal,
            ClusterFeatures::new(),
            ElectionBackpressure::default(),
        )
    }

    /// The general hosted constructor: every knob the specialised
    /// `start_hosted*` wrappers set, as [`HostedOptions`] — including the
    /// control-fed [`ClusterFeatures`] handle (ADR 0073 Phase 2, P2-B), which
    /// no wrapper takes (they all start at the floor). `host::Reconciler`
    /// uses this once its handle is set; P2-C wires `RaftNode::features()`
    /// into it.
    pub fn start_hosted_with_options(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        scope: StorageScope,
        stream: u64,
        options: HostedOptions<E>,
    ) -> Self {
        let metrics = env.metrics();
        Self::start_inner(
            env,
            all_nodes,
            storage,
            metrics,
            scope,
            stream,
            options.campaign_immediately,
            options.skip_cluster_check,
            options.heartbeat_batcher,
            options.shared_wal,
            options.features,
            options.backpressure,
        )
    }

    /// Like [`start`](Self::start), but records into the supplied `metrics` handle
    /// instead of `env.metrics()`. Additive (existing callers use `start`); a sim
    /// test threads a recording handle in here to read counters back without
    /// editing `animus-sim`.
    pub fn start_with_metrics(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        metrics: MetricsHandle,
    ) -> Self {
        Self::start_inner(
            env,
            all_nodes,
            storage,
            metrics,
            StorageScope::whole(),
            PRIMARY_STREAM,
            false,
            false,
            None,
            None,
            ClusterFeatures::new(),
            ElectionBackpressure::default(),
        )
    }

    #[allow(clippy::too_many_arguments)]
    fn start_inner(
        env: E,
        all_nodes: Vec<NodeId>,
        storage: S,
        metrics: MetricsHandle,
        scope: StorageScope,
        stream: u64,
        campaign_immediately: bool,
        skip_cluster_check: bool,
        heartbeat_batcher: Option<HeartbeatBatcher<E>>,
        shared_wal: Option<Arc<SharedWal<KvCommand, KvState>>>,
        features: ClusterFeatures,
        backpressure: ElectionBackpressure,
    ) -> Self {
        // ADR 0041 §3: callers hand in the tablet's **parent** scope
        // (`escape(table)` + this tablet's range); the group owns one sibling
        // per row kind beneath it, all sharing the parent's single live
        // `KeyRange`. `self.scope` is deliberately bound to the *base* kind, so
        // every pre-existing call site — reads, writes, fences, txn records,
        // `approx_bytes` — keeps operating on exactly the data it always did,
        // with no edit. Binding `approx_bytes` to the base scope this way is
        // also the ADR 0034 fix: auto-split stops measuring change-log churn.
        let kind_scopes = kind_scopes(&scope);
        let scope = kind_scopes[KIND_BASE as usize].clone();
        let mut raw_core = RaftCore::new(env.node_id(), &all_nodes, env.now(), env.next_u64());
        // By the `stream = tablet.0` convention a hosted group's stream is its
        // tablet id: label the core so a boot-check refusal names the tablet.
        if stream != PRIMARY_STREAM {
            raw_core.set_group_label(format!("tablet {stream}"));
        }
        let core = Arc::new(Mutex::new(raw_core));
        let reads = Arc::new(Mutex::new(ReadState::default()));
        let cas = Arc::new(Mutex::new(CasResults::default()));
        let stage = Arc::new(Mutex::new(StageOutcomes::default()));
        let resolve = Arc::new(Mutex::new(ResolveOutcomes::default()));
        let kind_outcomes = Arc::new(Mutex::new(KindBatchOutcomes::default()));
        let kind_eval_results = Arc::new(Mutex::new(KindEvalResults::default()));
        let kind_eval_batch_results = Arc::new(Mutex::new(KindEvalBatchResults::default()));
        let halted = Arc::new(AtomicBool::new(false));
        let stopped = Arc::new(AtomicBool::new(false));
        let apply_stopped = Arc::new(AtomicBool::new(false));
        let apply_stalled = Arc::new(AtomicBool::new(false));
        let engine_applied = Arc::new(AtomicU64::new(0));
        let applied_watch = AppliedWatch::default();
        let wal_lock = Arc::new(FairMutex::new());
        let propose_signal = Arc::new(ProposeSignal::default());
        let apply_signal = Arc::new(ApplySignal::default());
        let wake_signal = Arc::new(WakeSignal::default());
        let fork_signal = Arc::new(ForkSignal::default());
        let persist = Arc::new(PersistProgress::default());
        // Group-start witnessing (ADR 0018 §2 amendment): fold in whatever
        // this (possibly shared, ADR 0026/0028) engine's highest MVCC
        // version already reflects, so this group's own future mints never
        // undercut a version any group ever stamped on it — subsuming the
        // retired `version_floor` seeding for the steady-state case (a
        // restart, a co-hosted sibling already present). `latest_version()`
        // is engine-global and cheap/synchronous (`animus-storage`'s trait
        // doc), so this needs no async step here.
        //
        // **Issue #804 fix**: this read alone used to structurally
        // undercount — a committed, applied entry whose outcome wrote no
        // row (a failed `Cas`, a condition-failed write, an aborted txn)
        // never advanced `latest_version()`, so once compaction dropped
        // such an entry out of the WAL, a restart's `latest_version()` read
        // silently forgot its `ts`. This call itself is unchanged; what
        // changed is that `latest_version()` can no longer lag that far
        // behind, because `apply_and_compact`'s compaction path now durably
        // `merge`s a dedicated per-tablet high-water-mark marker
        // (`hwm.rs`) at `hlc::pack(max_applied_ts)` whenever it truncates
        // the WAL — so this read picks that mark up automatically, with no
        // further change needed here. See `hwm.rs`'s module doc for the
        // full account.
        let hlc = Arc::new(Hlc::new(env.node_id(), HLC_MAX_OFFSET));
        hlc.witness(hlc::unpack(storage.latest_version()), env.now());
        let ts_cache = Arc::new(Mutex::new(TsCache::new()));
        let committed_ceiling = Arc::new(AtomicU64::new(0));
        let frozen = Arc::new(AtomicBool::new(false));
        let last_ceiling_candidate = Arc::new(AtomicU64::new(0));
        let last_proposed_ts = Arc::new(AtomicU64::new(0));
        // Sentinel (never a real term) so the very first mint on this group
        // always absorbs the committed ceiling — see the field's own doc.
        let last_absorbed_term = Arc::new(AtomicU64::new(u64::MAX));
        // Rebuilt asynchronously inside `drive` (a scoped engine scan needs
        // `.await`, unlike every other piece of group-start state here) —
        // starts empty and is populated before the apply task's first pass,
        // mirroring `sealed`/`committed_ceiling`'s own rebuild-then-spawn
        // ordering.
        #[allow(unused_mut, reason = "mutated only under feature legacy-r1-model")]
        let mut initial_tracker = TxnTracker::default();
        #[cfg(feature = "legacy-r1-model")]
        {
            initial_tracker.legacy_r1 = legacy_r1_model::armed(env.node_id());
        }
        let txn_tracker = Arc::new(Mutex::new(initial_tracker));
        let external_quiesce_veto = Arc::new(AtomicBool::new(false));
        let witness = Arc::new(AtomicBool::new(false));
        // See the field's own doc: `u64::MAX` is the "never engaged" sentinel,
        // not `0` — a caller that never calls `set_quiesce_veto` for this
        // group must impose no freshness requirement at all.
        let external_quiesce_veto_fresh_through = Arc::new(AtomicU64::new(u64::MAX));
        // Issue #596: no initial entry is seeded here — `drive()` records the
        // real starting configuration (a fresh group's own initial config, or
        // whatever WAL recovery restores) as its very first entry, so a
        // restart's history never starts from a config this node never
        // actually held.
        let voter_history = Arc::new(Mutex::new(VoterHistory::default()));
        // Issue #859: rebuilt asynchronously inside `drive` from one bounded
        // engine scan (needs `.await`), exactly like `txn_tracker` just
        // above — starts empty and is populated before the apply task's
        // first pass.
        let hot_change_max = Arc::new(Mutex::new(None));
        let compact_tuning = Arc::new(CompactTuning::default());
        let node = Self {
            env: env.clone(),
            core: Arc::clone(&core),
            storage: storage.clone(),
            reads: Arc::clone(&reads),
            cas: Arc::clone(&cas),
            stage: Arc::clone(&stage),
            resolve: Arc::clone(&resolve),
            kind_outcomes: Arc::clone(&kind_outcomes),
            kind_eval_results: Arc::clone(&kind_eval_results),
            kind_eval_batch_results: Arc::clone(&kind_eval_batch_results),
            engine_applied: Arc::clone(&engine_applied),
            applied_watch: applied_watch.clone(),
            halted: Arc::clone(&halted),
            stopped: Arc::clone(&stopped),
            apply_stopped: Arc::clone(&apply_stopped),
            apply_stalled: Arc::clone(&apply_stalled),
            propose_signal: Arc::clone(&propose_signal),
            apply_signal: Arc::clone(&apply_signal),
            wake_signal: Arc::clone(&wake_signal),
            fork_signal: Arc::clone(&fork_signal),
            metrics: metrics.clone(),
            scope: scope.clone(),
            kind_scopes: kind_scopes.clone(),
            stream,
            hlc: Arc::clone(&hlc),
            ts_cache: Arc::clone(&ts_cache),
            committed_ceiling: Arc::clone(&committed_ceiling),
            frozen: Arc::clone(&frozen),
            persist: Arc::clone(&persist),
            last_ceiling_candidate,
            last_proposed_ts,
            last_absorbed_term,
            txn_tracker: Arc::clone(&txn_tracker),
            external_quiesce_veto: Arc::clone(&external_quiesce_veto),
            witness: Arc::clone(&witness),
            external_quiesce_veto_fresh_through: Arc::clone(&external_quiesce_veto_fresh_through),
            voter_history: Arc::clone(&voter_history),
            hot_change_max: Arc::clone(&hot_change_max),
            compact_tuning: Arc::clone(&compact_tuning),
            features: features.clone(),
            admission: backpressure.admission.clone(),
            awake_cold: backpressure.awake.clone().map(|a| (a, stream)),
        };
        // The consensus loop recovers from the WAL, then spawns the apply task
        // (so the apply task sees the recovered core + the correct
        // `engine_applied` base before it merges anything), then runs.
        env.spawn_critical_task(drive(DriveState {
            env: env.clone(),
            core,
            all_nodes,
            storage,
            reads,
            cas,
            stage,
            resolve,
            kind_outcomes,
            kind_eval_results,
            kind_eval_batch_results,
            engine_applied,
            applied_watch,
            wal_lock,
            halted,
            stopped,
            apply_stopped,
            apply_stalled,
            propose_signal,
            apply_signal,
            wake_signal,
            fork_signal,
            persist,
            metrics,
            scope,
            kind_scopes,
            stream,
            hlc,
            committed_ceiling,
            frozen,
            txn_tracker,
            external_quiesce_veto,
            external_quiesce_veto_fresh_through,
            campaign_immediately,
            skip_cluster_check,
            voter_history,
            heartbeat_batcher,
            shared_wal,
            hot_change_max,
            compact_tuning,
            features,
            backpressure,
        }));
        node
    }

    /// This group's feature-gate handle (ADR 0073 Phase 2, P2-B). A floor
    /// handle unless one was injected with
    /// [`start_hosted_with_options`](Self::start_hosted_with_options); every
    /// wire-send, snapshot-image and propose site consults it.
    #[must_use]
    pub fn features(&self) -> ClusterFeatures {
        self.features.clone()
    }

    /// Ask the driver loop to exit: the node stops participating in its group
    /// (no more persists, applies, ticks, or outbound traffic) as of its next
    /// wake — a message arrival or the pending timer deadline, so within one
    /// election-timeout tick. The teardown seam a tablet GC needs (a dropped
    /// table's group must quiesce before its on-disk artifacts are deleted);
    /// poll [`is_stopped`](Self::is_stopped) for the actual exit. Idempotent.
    /// A halted node must not be used again — restarting the tablet means a
    /// fresh `start`.
    pub fn shutdown(&self) {
        self.halted.store(true, Ordering::SeqCst);
        // Wake a parked apply task (ADR 0044 phase-1 PR1): its idle back-off now
        // races `ApplySignal` against a much longer `APPLY_SAFETY_POLL` (was a bare
        // 5ms poll), so without this a shutdown request could sit unnoticed by the
        // apply task for up to that whole interval instead of within one wake.
        self.apply_signal.notify();
        // Wake a parked consensus loop too (ADR 0044 phase-1 PR2, finding 4's
        // hazard 1): today the consensus loop always re-wakes well within one
        // heartbeat/election interval on its own (continual Raft traffic even at
        // rest), so this is a no-op in effect — but once phase-1 PR3's
        // quiescence makes `next_deadline()` return `None` for a quiesced
        // leader, its consensus loop parks with **no timer at all**, and without
        // this notify a `shutdown()` on such a group could sit unnoticed
        // forever (never observed, so `is_stopped()` never flips, so
        // `Reconciler::teardown`'s `RECLAIM_STOP_TIMEOUT` would expire and
        // drop-table GC would never converge) instead of within one wake.
        self.wake_signal.notify();
    }

    /// Explicitly wake this group's consensus loop for one extra pass. As of
    /// ADR 0044 phase-1 PR3 this is what a locally-woken **quiesced follower**
    /// uses to check "are you still there?" with its recorded leader
    /// ([`RaftCore::on_local_wake`]'s doc — the consensus loop calls it on
    /// this signal) instead of blindly waiting out a stale election timer.
    /// PR4's proactive wake (the edge's `resolve_cp_route` before routing to a
    /// local group, and the reconciler waking a group whose replica set
    /// intersects a newly-`Down` node) will call this same method rather than
    /// duplicating [`WakeSignal`]'s plumbing. Idempotent and always safe on
    /// every other state (not quiesced, or this node is the leader): it then
    /// only causes one extra, inert loop iteration (re-checking `halted` and
    /// re-evaluating `next_deadline`), never an unwanted state change.
    pub fn wake(&self) {
        self.wake_signal.direct.store(true, Ordering::Release);
        self.wake_signal.notify();
    }

    /// A **bulk** wake: [`wake`](Self::wake) that ADR 0079's awake-group
    /// admission may defer. The host reconciler's proactive wake of every
    /// group whose replica set touches a newly `Down` node (ADR 0048 fork H)
    /// is the mass un-quiesce the awake cap exists to pace; it goes through
    /// here. A deferred group stays quiesced (it keeps its leader belief and
    /// lease state) and is woken from the FIFO queue when a slot frees. With
    /// no awake admission on the node this is exactly `wake`. Client-driven
    /// wakes (`wake`, a propose, a peer message) are never deferred.
    pub fn wake_bulk(&self) {
        self.wake_signal.bulk.store(true, Ordering::Release);
        self.wake_signal.notify();
    }

    /// A [`wake_bulk`](Self::wake_bulk) for a group whose **leader** (this
    /// replica's own `leader()` belief) is on a `Down` node. Such a group has
    /// no one serving it and only an election (ADR 0078's lost-leader bound)
    /// and repair can fix that, so it is admitted **over** the awake cap
    /// (counted in `CpWakeOvercap` when it lands past `A_eff`); its election
    /// stays paced by the campaign governor `K`. Without this a leaderless
    /// quiesced group would wait for a client touch indefinitely, since the
    /// groups that did get slots cannot quiesce while a voter is dead.
    pub fn wake_bulk_leader_lost(&self) {
        self.wake_signal.leader_lost.store(true, Ordering::Release);
        self.wake_bulk();
    }

    /// A future that resolves once this replica's own apply task has
    /// observed a local `KvCommand::SplitTablet` fork (ADR 0058 Train 2
    /// rung 4 layer 1) — see [`ForkSignal`]'s doc. Exposed `pub(crate)`
    /// purely for [`host::Reconciler::fork_wake`]'s fan-in wait; an ordinary
    /// caller checks the durable fact itself via
    /// [`pending_split`](Self::pending_split) rather than awaiting this.
    pub(crate) fn fork_wake(&self) -> ForkPending<'_> {
        ForkPending {
            signal: &self.fork_signal,
        }
    }

    /// Install `profile`'s `(election_base, heartbeat_interval)` on this group
    /// (ADR 0075 section 3.4, G-01 stage G-c groundwork) — see
    /// [`RaftCore::set_timing`]. Idempotent (no RNG draw, no deadline touched
    /// when the group already runs `profile`); on a real change the driver is
    /// woken so it re-evaluates `next_deadline` at once. Returns whether the
    /// timing changed. Called by the tablet-host reconciler
    /// ([`host::Reconciler`]) with a profile derived from the tablet's replica
    /// regions; a node-local, non-replicated decision.
    pub fn set_timing_profile(&self, profile: animus_control::timing::TimingProfile) -> bool {
        let want = profile.durations();
        if self.lock().timing() == want {
            return false;
        }
        let now = self.env.now();
        let entropy = self.env.next_u64();
        let changed = self.lock().set_timing(want.0, want.1, now, entropy);
        if changed {
            self.wake();
        }
        changed
    }

    /// Mark (or unmark) this replica as sitting in its table's witness Region
    /// (ADR 0075 section 3.6). Node-local and idempotent; called by the
    /// tablet-host reconciler every tick from replicated `Metadata`. A witness
    /// still votes and replicates normally — only the replica-local eventual
    /// read ([`stale_read_ready`](Self::stale_read_ready)) is refused.
    pub fn set_witness(&self, witness: bool) {
        self.witness.store(witness, Ordering::Relaxed);
    }

    /// Whether this replica is currently marked as a witness (see
    /// [`set_witness`](Self::set_witness)).
    #[must_use]
    pub fn is_witness(&self) -> bool {
        self.witness.load(Ordering::Relaxed)
    }

    /// Opt this group into quiescence (ADR 0044 phase-1 PR3): once its leader
    /// has had no local activity for `after` and every other entry-predicate
    /// clause holds (see [`RaftCore::enable_quiescence`]'s doc), it stops
    /// ticking until some event wakes it. Data-plane only — nothing in
    /// `animus-control`'s own `RaftNode` calls the equivalent (fork G), so the
    /// control plane's `next_deadline` never returns `None`.
    pub fn enable_quiescence(&self, after: Duration) {
        self.lock().enable_quiescence(after);
    }

    /// Issue #1064 part-2 regression-test seam: override this group's own
    /// [`COMPACT_THRESHOLD`]/[`COMPACT_DEFER_EMERGENCY_CEILING`] — see
    /// [`CompactTuning`]'s own doc for why this exists and why it mirrors
    /// [`enable_quiescence`](Self::enable_quiescence)'s shape rather than a
    /// new one. `None` for either argument leaves that constant at its
    /// compiled-in production value; calling this at all has **no**
    /// production caller — every existing group's compaction behavior is
    /// unaffected unless a test calls this explicitly, exactly like
    /// `enable_quiescence`'s own additive-default contract. Safe to call at
    /// any point in this group's lifetime (a plain relaxed store the apply
    /// task's next pass picks up — no lock, no propose, no wake needed).
    pub fn set_compact_tuning_for_test(
        &self,
        threshold: Option<u64>,
        emergency_ceiling: Option<u64>,
    ) {
        self.compact_tuning
            .threshold
            .store(threshold.unwrap_or(0), Ordering::Relaxed);
        self.compact_tuning
            .emergency_ceiling
            .store(emergency_ceiling.unwrap_or(0), Ordering::Relaxed);
    }

    /// Whether this group's local replica currently considers itself
    /// quiesced (surfaced for tests and, in a later PR, the admin/dashboard
    /// view — reading it never itself wakes the group, fork F).
    #[must_use]
    pub fn is_quiesced(&self) -> bool {
        self.lock().is_quiesced()
    }

    /// ADR 0044 phase-1 PR5 (fork D): let an external subsystem (`animusd`'s
    /// `change_consumer_loop`) hold or release the quiesce veto for this
    /// group — set for a group whose change log was non-empty on its last
    /// sweep, cleared once it drains. ORed with this group's own in-crate
    /// `TxnTracker`-derived veto (always vetoing on a pending 2PC intent or
    /// an unresolved decided record, no external input needed for that
    /// part) inside the consensus loop, once per iteration — see that
    /// loop's own doc. Idempotent, safe to call every tick regardless of
    /// current state.
    ///
    /// **`fresh_through` (issue #302 fix) is a freshness contract, not an
    /// optional annotation.** It must be [`engine_applied_index`](Self::
    /// engine_applied_index) read by the caller **before** whatever
    /// observation decided `held` (e.g. before scanning
    /// [`pending_changes_key_order`](Self::pending_changes_key_order)) — never after, and never
    /// the result of the scan itself. Reading it first gives a valid
    /// *lower* bound: a concurrent apply between the read and the scan can
    /// only make the true state fresher than what's recorded, never make a
    /// stale observation look fresher than it was. Reading it *after* the
    /// scan is unsound — a write that commits and applies in that window
    /// would be silently missing from the scan yet still counted as
    /// "observed," reopening exactly the staleness race this parameter
    /// exists to close (see `RaftCore::quiesce_veto_fresh_through`'s own
    /// doc for the full invariant). A caller with no natural index to
    /// report may pass [`engine_applied_index`](Self::engine_applied_index)
    /// itself (i.e. "as of right now") if it has just performed a
    /// synchronous, uninterrupted check with no `.await` in between.
    pub fn set_quiesce_veto(&self, held: bool, fresh_through: u64) {
        self.external_quiesce_veto.store(held, Ordering::SeqCst);
        self.external_quiesce_veto_fresh_through
            .store(fresh_through, Ordering::SeqCst);
    }

    /// Whether [`shutdown`](Self::shutdown) has been requested.
    #[must_use]
    pub fn is_halted(&self) -> bool {
        self.halted.load(Ordering::SeqCst)
    }

    /// Whether **both** driver tasks (the consensus loop and the apply task) have
    /// actually exited after a [`shutdown`](Self::shutdown) — once true, no further
    /// WAL append/fsync or engine apply is in flight, so the group's durable
    /// artifacts are safe to delete.
    #[must_use]
    pub fn is_stopped(&self) -> bool {
        self.stopped.load(Ordering::SeqCst) && self.apply_stopped.load(Ordering::SeqCst)
    }

    /// A majority of the group's **current** Raft voter config — not
    /// `all_nodes` (the peer set this node happened to be hosted/started with,
    /// frozen at that moment). `all_nodes` predates ADR 0029: every prior use of
    /// membership change was a same-size, pre-known swap (a failure-repair spare
    /// was already listed in every replica's `all_nodes` from the start), so it
    /// never actually diverged from the live config. A healthy rebalance move
    /// can add a node that was never in any existing replica's `all_nodes` at
    /// all — using the stale set here would make [`read_barrier`](Self::read_barrier)'s
    /// quorum-of-acks requirement permanently unreachable (probing peers that
    /// are no longer voters, never reaching the new ones that are), timing out
    /// every linearizable read on that tablet forever after such a move.
    fn majority(&self) -> usize {
        self.config().len() / 2 + 1
    }

    /// Propose a command **built while holding the core lock**, so computing its
    /// `ts` (via [`mint_pushed`](Self::mint_pushed), [`next_ceiling_candidate`]
    /// (Self::next_ceiling_candidate), or a bare [`Hlc::mint`]) and appending it
    /// to the Raft log happen as one atomic step relative to every other
    /// proposer on this group.
    ///
    /// **Why this is load-bearing, not defensive:** every ts-minting path here
    /// only guarantees monotonicity *relative to whatever it observes at the
    /// moment it mints* — the log order that decides *apply* order (and hence
    /// what `assert_ts_monotonic` checks) was, before this method existed, a
    /// completely separate race: `ts = self.mint_pushed(..)` then, *as a second,
    /// unsynchronized step*, `self.propose_and_wake(command)` (the method this
    /// replaced). Two concurrent proposers on the same leader could mint ts=A
    /// then ts=B (A < B, correctly monotonic *as mints*) but race to actually
    /// call `core.propose(..)` in the *opposite* order — B's entry landing at
    /// a lower log index than A's — so apply would process ts=B then ts=A, a
    /// real decrease. This is exactly what tripped `assert_ts_monotonic` under
    /// `animusd`'s concurrent-client-load smoke test (`self_heal.rs`) once
    /// enough real parallelism (`ProdEnv`'s multi-threaded tokio runtime)
    /// widened the window between "mint" and "propose" enough to hit it. Since
    /// every proposal to one group already funnels through this same `core`
    /// mutex to get ordered *at all*, holding it across ts computation too adds
    /// no new bottleneck — it just closes the gap between the two steps that
    /// already needed to agree. See `docs/engineering-lessons.md`.
    ///
    /// Also advances [`last_proposed_ts`](Self::last_proposed_ts) to `command`'s
    /// own `ts` **iff the propose actually lands** (`Accepted`, still inside
    /// this same held lock) — the floor every ts-producing path
    /// (`mint_pushed`/`next_ceiling_candidate`/[`propose_freeze`](Self::
    /// propose_freeze)'s bare mint) must additionally exceed, closing the
    /// residual gap serializing propose order alone doesn't: an
    /// already-*proposed* (logged) entry's `ts` can still exceed
    /// `committed_ceiling`/`ts_cache` (both only reflect *applied* state —
    /// the apply task lags the consensus loop by design), so without this a
    /// later write could still mint below an as-yet-unapplied `ReadCeiling`
    /// this same leader just logged.
    ///
    /// Wakes the consensus loop on acceptance (wake-on-propose, ADR 0017), same
    /// as before. `build` must not itself try to lock `core` (deadlock — it is
    /// already held) — every current caller only touches `hlc`/`ts_cache`/
    /// `last_ceiling_candidate`/`last_proposed_ts`, none of which anything else
    /// locks `core` while holding. `build` is handed this group's current Raft
    /// `term`, read off the already-held `core` — the seam [`mint_pushed`]
    /// (Self::mint_pushed)'s per-term ceiling absorption uses, since
    /// `mint_pushed` itself cannot call [`term`](Self::term) (it would try to
    /// lock `core` a second time from inside this same held lock).
    /// The single `KvCore::propose` choke point of this node (ADR 0073 Phase 2,
    /// P2-B): a command whose `GatedCommand::required_gate`
    /// is closed is **refused, never appended** (`NotLeader { leader: None }`,
    /// the existing not-accepted shape; counted in
    /// [`ClusterFeatures::violations`] and `debug_assert!`ed in debug builds).
    /// Every `KvCommand` is `Gate::Base` today, so this never refuses yet.
    fn gated_propose(&self, core: &mut KvCore, command: KvCommand) -> ProposeResult {
        if !gates::check_propose(&self.features, &command) {
            return ProposeResult::NotLeader { leader: None };
        }
        // ADR 0080 decision 1: the leader propose bound. Checked here, under the
        // caller's `core` lock, so the check and the append are atomic (a
        // pre-propose check would let N concurrent proposers each pass and
        // overshoot by N). A non-leader falls through to `core.propose`'s own
        // `NotLeader`: a node that is not leading has no backlog to protect.
        let Some(adm) = self.admission.as_ref().filter(|_| core.is_leader()) else {
            return core.propose(command);
        };
        let class = command.admission_class();
        let new_bytes = command.approx_bytes();
        let applied = self.backlog_applied(core);
        let entries = core.last_log_index().saturating_sub(applied);
        // Quiesced groups (ADR 0080 / 0079): in the severe-lag regime with the
        // awake population at `A_eff`, a client write that would wake a
        // quiesced group is refused so the working set keeps being served.
        if class == admission::AdmissionClass::Client
            && core.is_quiesced()
            && self
                .awake_cold
                .as_ref()
                .is_some_and(|(a, stream)| a.cold_wake_refuses(*stream))
        {
            self.metrics.incr(Metric::OverloadShedColdWake);
            return ProposeResult::Busy {
                backlog_entries: entries,
                backlog_bytes: self.applied_watch.backlog_bytes(),
            };
        }
        // Issue #1331: a StorageFull leader cannot persist or apply anything,
        // so a client write accepted now only grows its in-memory log (and the
        // encodings derived from it) until space returns. Refuse it here, as
        // the wire edge's 503 `StorageFull` does for a request that reaches
        // it; Raft's own entries (no-ops, ceilings, resolves) are not Client
        // class and still flow.
        if class == admission::AdmissionClass::Client && self.is_storage_full() {
            self.metrics.incr(Metric::OverloadStorageFull);
            return ProposeResult::Busy {
                backlog_entries: entries,
                backlog_bytes: self.applied_watch.backlog_bytes(),
            };
        }
        self.applied_watch.with_backlog(|ring| {
            ring.trim(applied);
            let bytes = ring.bytes();
            let (e_hwm, b_hwm) = ring.note_hwm(entries, bytes);
            self.metrics
                .set_max(Metric::CpProposeBacklogEntriesHwm, e_hwm);
            self.metrics
                .set_max(Metric::CpProposeBacklogBytesHwm, b_hwm);
            let refused = |reason: admission::BusyReason| {
                self.metrics.incr(match reason {
                    admission::BusyReason::Backlog => Metric::OverloadShedBusy,
                    admission::BusyReason::Budget => Metric::OverloadShedBudget,
                });
                ProposeResult::Busy {
                    backlog_entries: entries,
                    backlog_bytes: bytes,
                }
            };
            if let Err(reason) = adm.verdict(class, entries, bytes, new_bytes) {
                return refused(reason);
            }
            let charge = match adm.reserve(class, new_bytes) {
                Ok(c) => c,
                Err(reason) => return refused(reason),
            };
            let result = core.propose(command);
            if let ProposeResult::Accepted { index, .. } = result {
                ring.record(index, new_bytes, charge);
                adm.budget().publish(&self.metrics);
            }
            result
        })
    }

    /// The leader's current propose backlog `(entries, bytes)`: entries past
    /// the engine-applied index and the tracked bytes among them (ADR 0080).
    /// Diagnostics and corpus sampling; takes the core lock briefly.
    #[must_use]
    pub fn propose_backlog(&self) -> (u64, u64) {
        let core = self.lock();
        let applied = self.backlog_applied(&core);
        let entries = core.last_log_index().saturating_sub(applied);
        (entries, self.applied_watch.backlog_bytes())
    }

    /// The engine-applied index `peer` last reported to this node while it
    /// led (`AppendEntriesResp::applied_index`, `Gate::FollowerAppliedIndex`),
    /// or `None` if it never has this leadership stint. Diagnostics and
    /// corpus oracles.
    #[must_use]
    pub fn peer_applied_index(&self, peer: &NodeId) -> Option<u64> {
        self.lock().peer_applied(peer).map(|(a, _)| a)
    }

    /// The index the propose backlog is measured from (ADR 0080, issue #1330).
    /// This leader's own engine-applied index, lowered to the **quorum-th
    /// highest applied index among the voters** ([`RaftCore::quorum_applied`])
    /// once `Gate::FollowerAppliedIndex` is open: a quorum of replicas whose
    /// apply lags then bounds client admission exactly as the leader's own lag
    /// does, while one slow or silent follower outside the quorum does not
    /// move it. Gate closed (an older replica may exist, no peer reports):
    /// exactly the leader's own applied index, as before.
    fn backlog_applied(&self, core: &KvCore) -> u64 {
        let own = self.engine_applied.load(Ordering::SeqCst);
        if !self.features.is_open(Gate::FollowerAppliedIndex) || !core.is_leader() {
            return own;
        }
        core.quorum_applied(own, self.env.now(), 2 * core.election_timeout())
    }

    fn propose_ordered<F: FnOnce(u64) -> KvCommand>(&self, build: F) -> ProposeResult {
        let mut core = self.lock();
        let term = core.term();
        let command = build(term);
        let ts = command_ts(&command);
        let result = record_propose(&self.metrics, self.gated_propose(&mut core, command));
        if matches!(result, ProposeResult::Accepted { .. }) {
            if let Some(ts) = ts {
                self.last_proposed_ts.store(hlc::pack(ts), Ordering::SeqCst);
            }
            // ADR 0044 phase-1 PR3, un-quiesce trigger (b): a local propose
            // that actually lands is real leader activity — `propose` itself
            // has no `now` to work with (see `RaftCore::note_local_activity`'s
            // doc), so the driver supplies it here, inside the same held lock.
            core.note_local_activity(self.env.now());
        }
        drop(core);
        if matches!(result, ProposeResult::Accepted { .. }) {
            self.propose_signal.notify();
            // A single-node (majority-1) group's `core.propose` above can advance
            // commit + apply inline (ADR 0044 phase-1 PR1) — nudge the apply task
            // too in case that just created work for it.
            self.apply_signal.notify();
        }
        result
    }

    /// As [`propose_ordered`](Self::propose_ordered), but `build` also hands
    /// back an arbitrary `aux` value computed in the same call (still
    /// inside the held `core` lock) — used by the txn propose methods
    /// (ADR 0018 §2/PR3), which need the `TxnId`/record key/ts they just
    /// minted for the *next* step of the flow (stage -> commit/abort ->
    /// resolve), not just the bare [`ProposeResult`]. `aux` is returned
    /// regardless of whether the propose was accepted — every caller here
    /// only trusts it once it has confirmed `Accepted`. As
    /// [`propose_ordered`](Self::propose_ordered), `build` is handed this
    /// group's current Raft `term`.
    fn propose_ordered_aux<T, F: FnOnce(u64) -> (KvCommand, T)>(
        &self,
        build: F,
    ) -> (ProposeResult, T) {
        let mut core = self.lock();
        let term = core.term();
        let (command, aux) = build(term);
        let ts = command_ts(&command);
        let result = record_propose(&self.metrics, self.gated_propose(&mut core, command));
        if matches!(result, ProposeResult::Accepted { .. }) {
            if let Some(ts) = ts {
                self.last_proposed_ts.store(hlc::pack(ts), Ordering::SeqCst);
            }
            // See `propose_ordered`'s identical note.
            core.note_local_activity(self.env.now());
        }
        drop(core);
        if matches!(result, ProposeResult::Accepted { .. }) {
            self.propose_signal.notify();
            // See `propose_ordered`'s identical note: a single-node group's
            // `core.propose` can advance commit + apply inline.
            self.apply_signal.notify();
        }
        (result, aux)
    }

    /// This group's currently **committed read ceiling** (ADR 0018 §2/PR2b,
    /// `ceiling.rs`): the highest `ReadCeiling` timestamp this group has
    /// *applied* so far. A read may only be served at a `ts` strictly below
    /// this — see `ensure_ceiling_above`/`read_at`/`scan_at`. Public as an
    /// admin/debug accessor (ADR 0020), alongside `term`/`commit_index`/etc.
    pub fn committed_ceiling(&self) -> HlcTimestamp {
        hlc::unpack(self.committed_ceiling.load(Ordering::SeqCst))
    }

    /// Disambiguate a `ReadCeiling` candidate against every candidate this
    /// leader has ever proposed (`last_ceiling_candidate`, a lock-free CAS
    /// ratchet): if `margin` (already strictly above the read it covers,
    /// from [`Hlc::uncertainty_upper`]) exceeds the highest candidate seen
    /// so far, it wins outright; otherwise the highest-seen candidate's
    /// `logical` component is bumped by one — cheap, since a genuine
    /// collision (two calls computing the identical millisecond-granular
    /// margin) is the rare case, not the common one.
    ///
    /// **Never uses `Hlc::witness` for this.** Witnessing a margin that
    /// sits `HLC_MAX_OFFSET` in the *future* would drag this leader's own
    /// `hlc` forward to match it — poisoning every ordinary `mint` right
    /// after with an inflated baseline, so the *next* read's serve ts lands
    /// close to (and soon exceeds) the ceiling just committed, forcing
    /// another proposal almost immediately. That turns the intended O(1)
    /// amortized proposal rate into O(N) — a real regression a seed-driven
    /// test caught. This ratchet is a separate piece of state precisely so
    /// disambiguating a ceiling candidate never touches the clock every
    /// read/write proposer shares.
    ///
    /// Also floored by [`last_proposed_ts`](Self::last_proposed_ts) — this
    /// leader's own last-*logged* `ts`, not just `committed_ceiling`'s
    /// applied one (see `propose_ordered`'s doc) — so a ceiling proposed
    /// right after a regular write this same leader just logged (but the
    /// apply task hasn't caught up to yet) still lands strictly above it.
    /// Folding it in here, rather than via `Hlc::witness`, keeps the
    /// no-witness invariant above intact: `last_proposed_ts` is a plain
    /// floor read, not a clock advance.
    fn next_ceiling_candidate(&self, margin: HlcTimestamp) -> HlcTimestamp {
        loop {
            let last_packed = self.last_ceiling_candidate.load(Ordering::SeqCst);
            // The candidate must strictly exceed **both** this ratchet's own
            // history (`last_ceiling_candidate` — the original regression
            // this loop already guarded against) **and** `last_proposed_ts`
            // (this leader's last-*logged* ts, `propose_ordered`'s doc) — not
            // merely equal either. Folding them into one `last` and reusing
            // the exact same bump-on-not-exceeding branch below for both is
            // deliberate: an earlier version of this fix took
            // `margin.max(last_proposed_ts)` as a `floor` and returned it
            // **unmodified** whenever it beat `last_ceiling_candidate` — but
            // unlike `margin` (always freshly `HLC_MAX_OFFSET` in the
            // future, so using it as-is was safe), `last_proposed_ts` is a
            // value some *other* command just used, so returning it
            // unmodified reproposed the exact same ts — a real regression a
            // `ProdEnv` concurrent-load test caught (see `docs/engineering-
            // lessons.md`). Only the ratchet's own bump branch is safe to
            // hand back verbatim; `margin` and `last_proposed_ts` both only
            // ever act as a floor to strictly exceed.
            let last = hlc::unpack(last_packed)
                .max(hlc::unpack(self.last_proposed_ts.load(Ordering::SeqCst)));
            // This is a monotonic ratchet, not a wraparound — the
            // (astronomically unlikely) overflow carries into `wall_ms` via
            // `bump_strictly_above`'s own rule (shared with `mint_pushed`'s
            // identical-shape no-witness push, see that function's doc).
            let candidate = if margin > last {
                margin
            } else {
                bump_strictly_above(last)
            };
            if self
                .last_ceiling_candidate
                .compare_exchange(
                    last_packed,
                    hlc::pack(candidate),
                    Ordering::SeqCst,
                    Ordering::SeqCst,
                )
                .is_ok()
            {
                return candidate;
            }
        }
    }

    /// The `node` half of a [`TxnId`] this group mints. `ts` comes from the
    /// **group's own** `Hlc`, so two groups led by one node (routine: a node
    /// leads many tablets) can mint the identical `(ts, node)` for two
    /// different transactions at the same instant, and a resolve for one then
    /// acts on the other's intent (R-01 F-2). A non-primary group therefore
    /// qualifies the node with its stream (`n0#100`), making the id unique per
    /// group; the primary stream keeps the bare node id, so every previously
    /// written id and fixture is unchanged. `TxnId.node` is an opaque
    /// tiebreak (decoded unchecked), never matched against a real node id.
    fn txn_id_node(&self) -> NodeId {
        let node = self.env.node_id();
        if self.stream == PRIMARY_STREAM {
            node
        } else {
            NodeId::new_unchecked(format!("{node}#{}", self.stream))
        }
    }

    /// The txn commit decision this group proposes: the seal-checked variant
    /// once `Gate::TxnSealChecked` is open (every voter can decode and apply
    /// it), else the legacy seal-blind `TxnCommit` (ADR 0018's 2026-10-09
    /// amendment; apply never branches on a gate, so the behaviour is chosen
    /// here, at the proposer).
    fn txn_commit_cmd(&self, txn_id: TxnId, record_key: Vec<u8>, ts: HlcTimestamp) -> KvCommand {
        if self.features.is_open(Gate::TxnSealChecked) {
            KvCommand::TxnCommitSealChecked {
                txn_id,
                record_key,
                ts,
            }
        } else {
            KvCommand::TxnCommit {
                txn_id,
                record_key,
                ts,
            }
        }
    }

    /// The abort dual of [`txn_commit_cmd`](Self::txn_commit_cmd).
    fn txn_abort_cmd(
        &self,
        txn_id: TxnId,
        record_key: Vec<u8>,
        ts: HlcTimestamp,
        orphan_created_ts: Option<HlcTimestamp>,
    ) -> KvCommand {
        if self.features.is_open(Gate::TxnSealChecked) {
            KvCommand::TxnAbortSealChecked {
                txn_id,
                record_key,
                ts,
                orphan_created_ts,
            }
        } else {
            KvCommand::TxnAbort {
                txn_id,
                record_key,
                ts,
                orphan_created_ts,
            }
        }
    }

    /// Mint a write's `ts`, **pushed** above any read this group's
    /// [`ts_cache`](Self::ts_cache) or committed read ceiling has already
    /// served for `keys` (ADR 0018 §2/PR2b, amended by the `mint_pushed`
    /// clock-witnessing-runaway fix below — the write-conflict-push half of
    /// serializability): a write must never land at or below a timestamp
    /// `keys` were already read at. `term` is this group's current Raft
    /// term, handed down by [`propose_ordered`](Self::propose_ordered)/
    /// [`propose_ordered_aux`](Self::propose_ordered_aux) off the `core`
    /// lock they already hold — `mint_pushed` cannot read it itself via
    /// [`term`](Self::term) without deadlocking on that same lock.
    ///
    /// **Per-term ceiling absorption (the safety invariant this rests on).**
    /// The committed ceiling is folded into [`ts_cache`](Self::ts_cache)'s
    /// `low_water` **at most once per term**, the first time this leader
    /// mints in a given term — never on every mint. This is strictly
    /// sufficient: during one stable leadership stint, every read this
    /// leader itself serves already bumps `ts_cache` at its own real serve
    /// `ts` (never a future-shifted value), so the per-key cache alone
    /// floors every subsequent write above every read *this* leader served.
    /// The ceiling's write-floor role is only needed to additionally cover
    /// a **predecessor's** reads — its own per-key `ts_cache` entries died
    /// with it — and a predecessor's ceiling is fixed as of this leader's
    /// own takeover: absorbing it once, at the first mint of the new term,
    /// covers every read the predecessor could ever have served (Raft
    /// leader completeness — the new leader already witnessed the prior
    /// ceiling's `ts` via ordinary `AppendEntries` receipt before it could
    /// ever campaign, and a deposed leader cannot commit a fresher one
    /// after being deposed: its own `ReadCeiling`/write proposals fail once
    /// it loses the leadership its `ensure_ceiling_above`/`propose_ordered`
    /// calls require). Absorbing it again on every later mint in the same
    /// term added nothing to safety — every read since takeover is already
    /// covered by the per-key cache — while feeding a live feedback loop:
    /// the ceiling is deliberately minted `HLC_MAX_OFFSET` in the future
    /// (`ensure_ceiling_above`'s `Hlc::uncertainty_upper`), so an ordinary
    /// mint almost always fell short of it, triggering the no-witness push
    /// below on *every* write, which (before this fix, see next) advanced
    /// this leader's own clock toward that future value, which made the
    /// *next* read's serve `ts` approach and exceed the ceiling almost
    /// immediately, forcing `ensure_ceiling_above` to propose a fresh one
    /// — a k×`HLC_MAX_OFFSET` runaway lattice roughly 10x faster than real
    /// time, probe-verified, that also starved genuine log entries behind
    /// the manufactured `ReadCeiling` churn on the propose path. The
    /// sentinel initial value of [`last_absorbed_term`](Self::last_absorbed_term)
    /// (`u64::MAX`, never a real term) ensures the very first mint on a
    /// fresh group still absorbs.
    ///
    /// **No-witness push (defense in depth).** When the honest mint falls
    /// at or below the floor, the pushed replacement is computed as pure
    /// arithmetic strictly above the floor
    /// ([`bump_strictly_above`]) — **never** via [`Hlc::witness`], unlike
    /// this function's pre-fix behavior. `next_ceiling_candidate`'s own doc
    /// already named this exact hazard (witnessing a deliberately
    /// future-shifted value poisons every later ordinary mint) and avoided
    /// it with a separate CAS ratchet; this was the second, independent
    /// route to the same `Hlc::witness` sink that fix never covered.
    /// Monotonicity across proposes still holds without witnessing: the
    /// floor already includes [`last_proposed_ts`](Self::last_proposed_ts)
    /// (this leader's own last-*logged* ts), so each pushed write's ts
    /// strictly exceeds every ts this leader has minted or proposed so far
    /// — the same property `Hlc::witness` would have provided, without any
    /// of its side effect on `self.hlc`'s own persistent state. See
    /// `docs/engineering-lessons.md` and this crate's ADR 0018 §2 amendment
    /// for the full incident.
    fn mint_pushed<K: AsRef<[u8]>>(&self, term: u64, keys: &[K]) -> HlcTimestamp {
        let ts = self.hlc.mint(self.env.now());
        let cache_floor = {
            let mut cache = self.ts_cache.lock().expect("ts cache poisoned");
            // Absorb the committed ceiling into `low_water` only on this
            // leader's first mint of `term` (see the doc above) — `swap`
            // both reads the previously-absorbed term and records `term` in
            // one step; no CAS is needed since every `mint_pushed` call is
            // already serialized by the `core` lock its caller holds.
            if self.last_absorbed_term.swap(term, Ordering::SeqCst) != term {
                cache.raise_low_water(self.committed_ceiling());
            }
            cache.max_overlapping(keys)
        };
        // Also floored by this leader's own last-*logged* ts (`propose_
        // ordered`'s doc) — `committed_ceiling`/the cache above only reflect
        // *applied* state, which the apply task can lag the consensus loop
        // on by design, so a write proposed right after a `ReadCeiling` this
        // same leader already logged (but hasn't applied yet) must still
        // check against it here, not just the applied ceiling.
        let floor = cache_floor.max(hlc::unpack(self.last_proposed_ts.load(Ordering::SeqCst)));
        if ts > floor {
            return ts;
        }
        let pushed = bump_strictly_above(floor);
        assert!(
            pushed > floor,
            "raftkv write-push: the no-witness bump must strictly exceed the floor \
             (floor={floor:?}, got={pushed:?}) — bump_strictly_above's own contract is broken"
        );
        pushed
    }

    /// Propose a write to this group. Honored only on the leader (otherwise
    /// returns the leader hint); the value is durable + applied once committed.
    pub fn put(&self, key: Vec<u8>, value: Vec<u8>) -> ProposeResult {
        self.propose_ordered(|term| {
            let ts = self.mint_pushed(term, std::slice::from_ref(&key));
            KvCommand::Put { key, value, ts }
        })
    }

    /// Propose a **batch put**: commit every `(key, value)` as **one** Raft log
    /// entry (one propose → one commit round → one apply), for a bulk-write
    /// throughput win over N individual [`put`](Self::put)s. Honored only on the
    /// leader (else a leader hint). All keys share the entry's Raft index as their
    /// MVCC version — the keys are distinct so per-key LWW is well-defined, and the
    /// batch is atomic within this tablet (it commits whole or not at all). To learn
    /// it committed + applied, take the [`ProposeResult::Accepted`] `index` and wait
    /// until `last_applied >= index` (the whole batch has merged by then).
    pub fn put_batch(&self, puts: Vec<(Vec<u8>, Vec<u8>)>) -> ProposeResult {
        self.propose_ordered(|term| {
            let keys: Vec<&[u8]> = puts.iter().map(|(k, _)| k.as_slice()).collect();
            let ts = self.mint_pushed(term, &keys);
            KvCommand::Batch { puts, ts }
        })
    }

    /// Propose a **multi-kind atomic batch** (ADR 0041 §3/§4): commit writes
    /// spanning several of this tablet's row-kind scopes as **one** Raft log
    /// entry. A `None` value writes a tombstone, so one entry can add the new
    /// index rows *and* remove the stale ones an overwrite invalidated.
    ///
    /// The primitive secondary-index maintenance rests on: an LSI is strongly
    /// consistent because its rows commit in the same entry as the base row
    /// they derive from, and a change-log record can never be lost relative to
    /// the write it describes. Keys are **logical** and token-leading
    /// (ADR 0022); the kind selects the scope and is never part of the key.
    ///
    /// **`put_kind_batch_conditioned`'s own-key OCC `conditions` parameter
    /// was deleted along with `KvCommand::KindBatch.conditions` (ADR 0054
    /// step 4b)** — see that field's own doc. This is now the only
    /// `KindBatch` proposer.
    pub fn put_kind_batch(
        &self,
        writes: Vec<KindWrite>,
        change_log: Vec<(Vec<u8>, Vec<u8>)>,
    ) -> ProposeResult {
        self.propose_ordered(|term| {
            let keys: Vec<&[u8]> = writes.iter().map(|(_, k, _)| k.as_slice()).collect();
            let ts = self.mint_pushed(term, &keys);
            KvCommand::KindBatch {
                writes,
                change_log,
                ts,
            }
        })
    }

    /// Propose a **self-contained evaluated write** (ADR 0054 step 2 — see
    /// [`KvCommand::KindEval`]'s own doc for what apply evaluates and why).
    /// Leader-only (else a leader hint), like every other propose method
    /// here.
    ///
    /// **Registers this node's interest in the entry's leader-local result
    /// payload** (ADR 0054 mechanism 3, [`KindEvalResults`]) the instant
    /// the propose is accepted — under the SAME `core` lock the apply task
    /// needs to hold before it can ever see this entry at all
    /// (`apply_and_compact`'s own `core.lock().drain_apply()` call). That
    /// shared lock is what makes the registration a guarantee rather than a
    /// race: this method does not release `core` until *after* it has
    /// recorded interest, so the apply task — on any executor, including a
    /// genuine second OS thread under `ProdEnv` — cannot possibly have
    /// already applied (and so already looked up) this index by the time
    /// interest is registered. A caller that never asks for the payload
    /// (a `txn_resolver_loop`-style recovery push would be one, though
    /// none exists yet) simply never calls [`take_kind_eval_result`]
    /// (Self::take_kind_eval_result) — the registered interest then ages
    /// out with [`KindEvalResults::RETAIN`], exactly like an unread
    /// `KindBatchOutcome`.
    ///
    /// **Live since ADR 0054 step 3** — `animusd::write_path::
    /// cp_kind_eval_local` is the sole production caller (see
    /// [`KvCommand::KindEval`]'s own doc for the full cutover history; an
    /// earlier revision of this doc said "no production caller as of this
    /// PR," true only of the PR that first introduced this method).
    pub fn propose_kind_eval(
        &self,
        schema: WriteSchema,
        pk: AttributeValue,
        sk: Option<AttributeValue>,
        op: KindEvalOp,
        condition: Option<ConditionExpression>,
        ttl_expired: bool,
    ) -> ProposeResult {
        let mut core = self.lock();
        let term = core.term();
        let key = kind_eval_base_key(&pk, sk.as_ref());
        let ts = self.mint_pushed(term, std::slice::from_ref(&key));
        let command = KvCommand::KindEval {
            schema,
            pk,
            sk,
            op,
            condition,
            ttl_expired,
            ts,
        };
        let result = record_propose(&self.metrics, self.gated_propose(&mut core, command));
        if let ProposeResult::Accepted { index, .. } = result {
            self.last_proposed_ts.store(hlc::pack(ts), Ordering::SeqCst);
            // See `propose_ordered`'s identical note.
            core.note_local_activity(self.env.now());
            // Register interest BEFORE dropping `core` — see this method's
            // own doc for why that ordering is what makes the registration
            // race-free rather than merely usually-fine.
            self.kind_eval_results
                .lock()
                .expect("kind eval results poisoned")
                .register(index);
        }
        drop(core);
        if matches!(result, ProposeResult::Accepted { .. }) {
            self.propose_signal.notify();
            // See `propose_ordered`'s identical note: a single-node group's
            // `core.propose` can advance commit + apply inline.
            self.apply_signal.notify();
        }
        result
    }

    /// Take back the leader-local result payload of the `KvCommand::
    /// KindEval` entry committed at Raft log `index` (ADR 0054 mechanism
    /// 3) — `Some` only if THIS node called [`propose_kind_eval`]
    /// (Self::propose_kind_eval) for that exact entry (registering
    /// interest) and apply has since reached it. `term` must be the term
    /// the caller's own [`ProposeResult::Accepted`] returned — mirrors
    /// [`kind_batch_outcome`](Self::kind_batch_outcome)'s identical
    /// index-and-term identity discipline, for the identical reason (an
    /// uncommitted entry's index can be reoccupied by a different command
    /// after a leadership change). **Removes the slot on a hit** — a
    /// confirm poll's own retry loop must call this at most once per
    /// entry it actually intends to consume, never speculatively.
    #[must_use]
    pub fn take_kind_eval_result(&self, index: u64, term: u64) -> Option<KindEvalResult> {
        self.kind_eval_results
            .lock()
            .expect("kind eval results poisoned")
            .take(index, term)
    }

    /// Propose a **batch of self-contained evaluated writes** as ONE Raft
    /// entry (issue #996 layer 1 — see [`KvCommand::KindEvalBatch`]'s own
    /// doc for what apply does with them). Mirrors [`propose_kind_eval`]
    /// (Self::propose_kind_eval) exactly, at the batch grain: `ts` is
    /// minted once, pushed above every item's own base key (mirroring
    /// [`put_kind_batch`](Self::put_kind_batch)'s identical multi-key
    /// `mint_pushed` call), and this node's interest in the entry's
    /// leader-local per-item payload is registered — under the SAME `core`
    /// lock the apply task needs — before `core` is ever dropped, for the
    /// identical race-freedom reason `propose_kind_eval`'s own doc gives.
    ///
    /// **No production caller as of this PR** — `animusd`'s
    /// `BatchWriteItem` images-carrying arm adopts it in the stacked
    /// follow-up (layer 2).
    pub fn propose_kind_eval_batch(&self, entries: Vec<KindEvalEntry>) -> ProposeResult {
        let mut core = self.lock();
        let term = core.term();
        let keys: Vec<Vec<u8>> = entries
            .iter()
            .map(|e| kind_eval_base_key(&e.pk, e.sk.as_ref()))
            .collect();
        let ts = self.mint_pushed(term, &keys);
        let command = KvCommand::KindEvalBatch { entries, ts };
        let result = record_propose(&self.metrics, self.gated_propose(&mut core, command));
        if let ProposeResult::Accepted { index, .. } = result {
            self.last_proposed_ts.store(hlc::pack(ts), Ordering::SeqCst);
            core.note_local_activity(self.env.now());
            // Register interest BEFORE dropping `core` — see
            // `propose_kind_eval`'s own doc for why that ordering is what
            // makes the registration race-free rather than merely
            // usually-fine.
            self.kind_eval_batch_results
                .lock()
                .expect("kind eval batch results poisoned")
                .register(index);
        }
        drop(core);
        if matches!(result, ProposeResult::Accepted { .. }) {
            self.propose_signal.notify();
            // See `propose_ordered`'s identical note: a single-node group's
            // `core.propose` can advance commit + apply inline.
            self.apply_signal.notify();
        }
        result
    }

    /// Take back the leader-local per-item result payload of the
    /// `KvCommand::KindEvalBatch` entry committed at Raft log `index`
    /// (issue #996 layer 1) — the batched sibling of
    /// [`take_kind_eval_result`](Self::take_kind_eval_result), same
    /// index-and-term identity discipline, same "removes the slot on a
    /// hit" contract.
    #[must_use]
    pub fn take_kind_eval_batch_result(
        &self,
        index: u64,
        term: u64,
    ) -> Option<KindEvalBatchResult> {
        self.kind_eval_batch_results
            .lock()
            .expect("kind eval batch results poisoned")
            .take(index, term)
    }

    /// Propose a **split-build seed chunk** into this (child) group's log
    /// (ADR 0050 Train B rung 4 — see [`KvCommand::SeedBatch`]'s own doc for the
    /// full semantics: version-carrying merges, envelope bytes verbatim, no
    /// change-log emission). The entry's own `ts` is minted normally
    /// (`propose_ordered`), keeping the apply-time monotonicity assert
    /// honest, while every row merges at its **carried** version.
    pub fn propose_seed_batch(&self, rows: Vec<SeedRow>) -> ProposeResult {
        self.propose_ordered(|term| {
            let ts = self.mint_pushed::<&[u8]>(term, &[]);
            KvCommand::SeedBatch { rows, ts }
        })
    }

    /// Propose a delete (tombstone) to this group.
    pub fn delete(&self, key: Vec<u8>) -> ProposeResult {
        self.propose_ordered(|term| {
            let ts = self.mint_pushed(term, std::slice::from_ref(&key));
            KvCommand::Delete { key, ts }
        })
    }

    /// Propose a **linearizable compare-and-swap**: set `key` to `value` iff the
    /// key's current committed value equals `expected` (`None` == "only if the
    /// key is absent"). Leader-only (else a leader hint). The accept/reject
    /// decision is made deterministically at *apply* time in commit order, so two
    /// CAS racing from the same `expected` have exactly one winner. To learn the
    /// outcome, take the [`ProposeResult::Accepted`] `index` and read
    /// [`cas_result`](Self::cas_result) once that index applies — or use the
    /// all-in-one [`compare_and_swap`](Self::compare_and_swap).
    pub fn cas(&self, key: Vec<u8>, expected: Option<Vec<u8>>, value: Vec<u8>) -> ProposeResult {
        self.propose_ordered(|term| {
            let ts = self.mint_pushed(term, std::slice::from_ref(&key));
            KvCommand::Cas {
                key,
                expected,
                value,
                ts,
            }
        })
    }

    /// Whether this group has applied its split-cutover
    /// [`KvCommand::Freeze`] (ADR 0050 rung 5) — a pure frozen-flag read,
    /// never itself a wake or a propose. `animusd`'s local write/txn
    /// helpers consult this **before proposing** and refuse retryably
    /// (`"...; retry"`), so a stale-routed client re-resolves and lands on
    /// a split child; the apply-time whole-range seal remains the
    /// correctness backstop for the propose-vs-apply sliver (such an entry
    /// no-ops and its proposer's own probe/outcome confirm times out —
    /// degraded latency, never a false ack).
    pub fn is_frozen(&self) -> bool {
        self.frozen.load(Ordering::SeqCst)
    }

    /// Whether this group is out of disk (R-01 (d), ADR 0074 §2): its WAL is
    /// suspect after an ENOSPC, **or** its apply task is paused on an engine
    /// ENOSPC (a `merge_batch`/marker/flush/compaction write that hit a full
    /// volume, retried until space returns — issue #1218, `apply_stall`) — the
    /// **`StorageFull`** state. A pure flag read, never a wake or a
    /// propose. While true the group cannot make anything durable: it acks no
    /// write, and `animusd`'s write/txn helpers refuse mutating requests
    /// **before proposing** with a named `StorageFull` error (503
    /// `ServiceUnavailable`), counting `Metric::OverloadStorageFull`. Reads
    /// keep being served. It clears itself — no restart — once the consensus
    /// loop has rewritten the WAL from the in-memory log onto a fresh file, and
    /// once the paused apply call finally succeeds.
    pub fn is_storage_full(&self) -> bool {
        self.persist.is_suspect() || self.apply_stalled.load(Ordering::SeqCst)
    }

    /// Record one `StorageFull` refusal on this group's metrics handle
    /// (`overload_storage_full`); the caller returns the refusal itself.
    pub fn record_storage_full_refusal(&self) {
        self.metrics.incr(Metric::OverloadStorageFull);
        // Issue #1219: the refused write never reaches the log, so nothing else
        // would wake a parked (quiesced) storage-full leader to hand off
        // leadership -- this wake makes its consensus loop re-evaluate.
        self.wake_signal.notify();
    }

    /// Propose the **split-cutover freeze** (ADR 0050 rung 5, stage 3 — see
    /// [`KvCommand::Freeze`]'s doc): terminally close this whole group to
    /// further mutation, ordered at this entry's own log position. Called
    /// only by the split-build driver once the build has converged;
    /// leader-only, idempotent (a duplicate applies as a no-op — the driver
    /// may re-propose after a crash/re-lead without checking first).
    pub fn propose_freeze(&self) -> ProposeResult {
        self.propose_ordered(|_term| {
            let ts = self.hlc.mint(self.env.now());
            // Same `last_proposed_ts` floor discipline as `mint_pushed`
            // (see that method's inline comment).
            let floor = hlc::unpack(self.last_proposed_ts.load(Ordering::SeqCst));
            let ts = if ts > floor {
                ts
            } else {
                let pushed = self.hlc.witness(floor, self.env.now());
                assert!(
                    pushed > floor,
                    "raftkv propose_freeze: witnessing the last-proposed floor must strictly \
                     exceed it (floor={floor:?}, got={pushed:?}) — Hlc::witness's own contract \
                     is broken"
                );
                pushed
            };
            KvCommand::Freeze { ts }
        })
    }

    /// Propose the **in-place split fork** (ADR 0058 Train 2 rung 3, Stage
    /// 3 — see [`KvCommand::SplitTablet`]'s doc): the single-entry atomic
    /// mint that forks this group into `children`. Called only by the
    /// parent's own leader, only once every learner added for the split
    /// has caught up (the host reconciler's job to determine — see
    /// `host.rs`); leader-only, idempotent (a duplicate applies as a no-op
    /// exactly like [`propose_freeze`](Self::propose_freeze) — the
    /// reconciler may re-propose after a crash/re-lead without checking
    /// first).
    pub fn propose_split_tablet(
        &self,
        split_key: Vec<u8>,
        children: [SplitChild; 2],
    ) -> ProposeResult {
        self.propose_ordered(|_term| {
            let ts = self.hlc.mint(self.env.now());
            // Same `last_proposed_ts` floor discipline as `propose_freeze`.
            let floor = hlc::unpack(self.last_proposed_ts.load(Ordering::SeqCst));
            let ts = if ts > floor {
                ts
            } else {
                let pushed = self.hlc.witness(floor, self.env.now());
                assert!(
                    pushed > floor,
                    "raftkv propose_split_tablet: witnessing the last-proposed floor must \
                     strictly exceed it (floor={floor:?}, got={pushed:?}) — Hlc::witness's own \
                     contract is broken"
                );
                pushed
            };
            KvCommand::SplitTablet {
                split_key: split_key.clone(),
                children: children.clone(),
                ts,
            }
        })
    }

    /// This group's pending (or already-applied) in-place split fork, if
    /// any — the one accessor the per-node host reconciler
    /// (`host::Reconciler`) polls to discover "this hosted tablet forked
    /// locally, here are its two children" (ADR 0058 Train 2 Stage 3). A
    /// point read of the durable fork marker (`split.rs`) — cheap (no scan,
    /// unlike `seal.rs`'s marker, since a tablet forks at most once) and
    /// safe to call every reconciler tick on every hosted tablet, forked or
    /// not. Present the instant this **replica's own** apply has processed
    /// the `SplitTablet` entry — which, for a learner, only happens after
    /// Stage 2's catch-up is complete and Stage 3's entry has replicated to
    /// it, exactly the ordering the design depends on.
    pub async fn pending_split(&self) -> Option<PendingSplit> {
        let key = split::split_marker_key(self.stream);
        let vv = self.storage.get(&key).await.ok().flatten()?;
        let decoded = split::decode_split_value(&vv.value)?;
        Some(PendingSplit {
            split_key: decoded.split_key,
            children: decoded.children,
            bootstrap_voters: decoded.bootstrap_voters,
            ts: decoded.ts,
        })
    }

    /// **Anchor stage** phase of a 2PC (ADR 0018 §2/PR3, generalized to
    /// multi-participant in PR4 — see `txn.rs`'s module doc): mint a fresh
    /// [`TxnId`], compute its record key from `writes`' first (anchor)
    /// key's own partition token, and propose `KvCommand::TxnStage` (with
    /// `is_anchor: true`) for the whole batch as one atomic Raft entry.
    /// Leader-only (`None` otherwise, like every other propose-and-wait
    /// method here). Returns the `TxnId` + record key once the stage has
    /// committed *and applied* on this leader — feed both into
    /// [`txn_decide`](Self::txn_decide) for the single-participant case, or
    /// into [`txn_stage_participant`](Self::txn_stage_participant)/
    /// [`txn_commit_at_least`](Self::txn_commit_at_least)/
    /// [`txn_resolve`](Self::txn_resolve) for a multi-participant
    /// coordinator (`animusd`'s `cp_txn`), or use the one-shot
    /// [`txn_write`](Self::txn_write) for the single-tablet commit-only
    /// path.
    ///
    /// `table` is this tablet's own table name, embedded into every intent
    /// merged here (`record_table`) so any reader — on this tablet or
    /// another — always knows which table's tablet ring owns the record
    /// (ADR 0018 §2/PR4; a bare token doesn't identify a table, since two
    /// tables' rings can assign the same token to different rows).
    ///
    /// # Panics
    /// If `writes` is empty, or its anchor key is shorter than
    /// `animus_tablet::TOKEN_BYTES` — every real data-plane key
    /// unconditionally leads with the partition token (ADR 0022); this is
    /// a caller invariant, not a recoverable condition.
    pub async fn txn_stage(
        &self,
        table: &str,
        writes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Option<(TxnId, Vec<u8>, StageOutcome)> {
        let writes = writes
            .into_iter()
            .map(|(k, v)| txn::TxnWrite::plain(k, v))
            .collect();
        self.txn_stage_anchor(table, writes, Vec::new(), Vec::new())
            .await
    }

    /// As [`txn_stage`](Self::txn_stage), but for a genuine multi-participant
    /// coordinator (ADR 0018 §2/PR5): `participant_spans` names **every
    /// other** participant's `(table, span)` pairs (the coordinator already
    /// knows the full write set, grouped by tablet, before staging
    /// anything — see `animusd::ClientCtx::cp_txn`), merged with this
    /// stage's own anchor spans into the freshly-created record's
    /// `intent_spans` — the structural fix that lets recovery learn which
    /// other tablets/tables a transaction touched (see
    /// `txn::TxnRecord::intent_spans`'s doc). `txn_stage` itself is the
    /// single-participant convenience (`participant_spans: Vec::new()`,
    /// `conditions: Vec::new()`).
    ///
    /// **`conditions`** (ADR 0018 §2 apply-time write-key conditions
    /// amendment): own-key byte-level OCC preconditions checked at apply —
    /// see `KvCommand::TxnStage`'s doc. The returned [`StageOutcome`] is
    /// what tells the caller whether the stage actually landed, and if not,
    /// why (a final `ConditionFailed`, a retryable `IntentBlocked`, or a
    /// structural `Fenced`) — the `TxnId`/record key are always returned
    /// once the entry *applies* at all (mirroring the pre-existing contract:
    /// `None` here still means "not leader, or the entry never applied",
    /// never "the stage was rejected").
    ///
    /// # Panics
    /// If `writes` is empty, or its anchor key is shorter than
    /// `animus_tablet::TOKEN_BYTES` — every real data-plane key
    /// unconditionally leads with the partition token (ADR 0022); this is
    /// a caller invariant, not a recoverable condition.
    pub async fn txn_stage_anchor(
        &self,
        table: &str,
        writes: Vec<txn::TxnWrite>,
        participant_spans: Vec<(String, KeyRange)>,
        conditions: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Option<(TxnId, Vec<u8>, StageOutcome)> {
        self.txn_stage_anchor_checked(table, writes, participant_spans, conditions)
            .await
            .ok()
            .flatten()
    }

    /// [`txn_stage_anchor`](Self::txn_stage_anchor) that tells a **definite
    /// propose-bound refusal** (ADR 0080: `Err(ProposeBusy)`, nothing was
    /// appended) apart from "not leader / never applied" (`Ok(None)`).
    ///
    /// # Panics
    /// As [`txn_stage_anchor`](Self::txn_stage_anchor).
    pub async fn txn_stage_anchor_checked(
        &self,
        table: &str,
        writes: Vec<txn::TxnWrite>,
        participant_spans: Vec<(String, KeyRange)>,
        conditions: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<Option<(TxnId, Vec<u8>, StageOutcome)>, ProposeBusy> {
        assert!(
            !writes.is_empty(),
            "raftkv txn_stage: writes must be non-empty"
        );
        let anchor = &writes[0].key;
        assert!(
            anchor.len() >= animus_tablet::TOKEN_BYTES,
            "raftkv txn_stage: anchor key must lead with the {}-byte partition token \
             (ADR 0022) — got {} bytes",
            animus_tablet::TOKEN_BYTES,
            anchor.len()
        );
        let token = anchor[..animus_tablet::TOKEN_BYTES].to_vec();
        let keys: Vec<Vec<u8>> = writes.iter().map(|w| w.key.clone()).collect();
        let record_table = table.to_owned();
        let (result, (txn_id, record_key)) = self.propose_ordered_aux(|term| {
            let ts = self.mint_pushed(term, &keys);
            let txn_id = TxnId {
                ts,
                node: self.txn_id_node(),
            };
            let record_key = txn::record_key(&token, &txn_id);
            let mut spans: Vec<(String, KeyRange)> = keys
                .iter()
                .map(|k| {
                    (
                        record_table.clone(),
                        KeyRange::new(k.clone(), Some(txn::immediate_successor(k))),
                    )
                })
                .collect();
            spans.extend(participant_spans.clone());
            let cmd = KvCommand::TxnStage {
                txn_id: txn_id.clone(),
                record_key: record_key.clone(),
                record_table,
                is_anchor: true,
                writes: writes.clone(),
                spans,
                conditions,
                ts,
            };
            (cmd, (txn_id, record_key))
        });
        let (index, term) = match result {
            ProposeResult::Accepted { index, term } => (index, term),
            ProposeResult::NotLeader { .. } => return Ok(None),
            ProposeResult::Busy {
                backlog_entries,
                backlog_bytes,
            } => {
                return Err(ProposeBusy {
                    backlog_entries,
                    backlog_bytes,
                });
            }
        };
        let Some(outcome) = self.wait_stage_outcome(index, term).await else {
            return Ok(None);
        };
        Ok(Some((txn_id, record_key, outcome)))
    }

    /// **Participant stage** phase of a multi-participant 2PC (ADR 0018
    /// §2/PR4): stage `writes` as intents referencing an **already-known**
    /// anchor record (`txn_id`/`record_key`/`record_table`, as returned by
    /// the anchor's own [`txn_stage`](Self::txn_stage)) — proposes
    /// `KvCommand::TxnStage` with `is_anchor: false`, so no record is
    /// created or touched on *this* group; only `writes`' own keys are
    /// fenced/merged. Returns this participant's own stage timestamp (the
    /// coordinator witnesses it toward the eventual commit timestamp) once
    /// committed *and applied*; `None` if this node is not the leader or
    /// the stage times out.
    ///
    /// **`conditions`** (ADR 0018 §2 apply-time write-key conditions
    /// amendment): as [`txn_stage_anchor`](Self::txn_stage_anchor)'s own
    /// `conditions` — see `KvCommand::TxnStage`'s doc. The returned
    /// [`StageOutcome`] tells the caller whether this participant's stage
    /// actually landed, and if not, why.
    pub async fn txn_stage_participant(
        &self,
        txn_id: TxnId,
        record_key: Vec<u8>,
        record_table: String,
        writes: Vec<txn::TxnWrite>,
        conditions: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Option<(HlcTimestamp, StageOutcome)> {
        self.txn_stage_participant_checked(txn_id, record_key, record_table, writes, conditions)
            .await
            .ok()
            .flatten()
    }

    /// [`txn_stage_participant`](Self::txn_stage_participant) that reports a
    /// definite propose-bound refusal (ADR 0080) as `Err(ProposeBusy)`.
    ///
    /// # Panics
    /// If `writes` is empty.
    pub async fn txn_stage_participant_checked(
        &self,
        txn_id: TxnId,
        record_key: Vec<u8>,
        record_table: String,
        writes: Vec<txn::TxnWrite>,
        conditions: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Result<Option<(HlcTimestamp, StageOutcome)>, ProposeBusy> {
        assert!(
            !writes.is_empty(),
            "raftkv txn_stage_participant: writes must be non-empty"
        );
        let keys: Vec<Vec<u8>> = writes.iter().map(|w| w.key.clone()).collect();
        let (result, ts) = self.propose_ordered_aux(|term| {
            let ts = self.mint_pushed(term, &keys);
            let cmd = KvCommand::TxnStage {
                txn_id: txn_id.clone(),
                record_key: record_key.clone(),
                record_table: record_table.clone(),
                is_anchor: false,
                writes: writes.clone(),
                spans: Vec::new(), // unused: no local record is ever created here.
                conditions,
                ts,
            };
            (cmd, ts)
        });
        let (index, term) = match result {
            ProposeResult::Accepted { index, term } => (index, term),
            ProposeResult::NotLeader { .. } => return Ok(None),
            ProposeResult::Busy {
                backlog_entries,
                backlog_bytes,
            } => {
                return Err(ProposeBusy {
                    backlog_entries,
                    backlog_bytes,
                });
            }
        };
        let Some(outcome) = self.wait_stage_outcome(index, term).await else {
            return Ok(None);
        };
        Ok(Some((ts, outcome)))
    }

    /// Mint a ts that strictly exceeds `min_ts` **and** this group's own
    /// `last_proposed_ts` floor (mirrors [`mint_pushed`](Self::mint_pushed)/
    /// [`propose_freeze`](Self::propose_freeze)'s identical witness-and-floor
    /// shape) — the primitive [`txn_commit_at_least`](Self::txn_commit_at_least)
    /// uses to honor a coordinator-supplied commit timestamp candidate
    /// while still respecting this group's own log-order monotonicity
    /// invariant (ADR 0018 §2/PR4).
    fn mint_at_least(&self, min_ts: HlcTimestamp) -> HlcTimestamp {
        let ts = self.hlc.mint(self.env.now());
        let floor = min_ts.max(hlc::unpack(self.last_proposed_ts.load(Ordering::SeqCst)));
        if ts > floor {
            return ts;
        }
        let pushed = bump_strictly_above(floor);
        assert!(
            pushed > floor,
            "raftkv mint_at_least: the no-witness bump must strictly exceed the floor \
             (floor={floor:?}, got={pushed:?}) — bump_strictly_above's own contract is broken"
        );
        pushed
    }

    /// **Attempt to commit** the anchor's record at (at least) `min_ts`
    /// (ADR 0018 §2/PR4 — the multi-participant coordinator's atomic commit
    /// point): proposes `KvCommand::TxnCommit` at a ts that strictly
    /// exceeds both `min_ts` (the coordinator's candidate — the max of
    /// every participant's acked stage ts, "pushed above" per the
    /// protocol) and this group's own log floor, via
    /// [`mint_at_least`](Self::mint_at_least). `None` if this node is not
    /// the leader or the proposal times out.
    ///
    /// # `Some(ts)` does **not** mean this call's own commit decided the
    /// record — only that its `TxnCommit` *entry applied*
    ///
    /// This is the single most important caveat on this method (ADR 0018
    /// §2/PR6, found live by the multi-tablet transaction corpus's
    /// `anchor_leader_kill_mid` scenario, where a coordinator's own
    /// `Some(ts)` was mistaken for "committed" and falsely ack'd a
    /// transaction a racing recovery push had already, correctly,
    /// aborted): since recovery makes a **second, independent decider**
    /// legal (ADR 0018 §2/PR5's decision-semantics amendment) and a
    /// same-outcome-different-ts duplicate commit is now a legal no-op
    /// rather than an assert (ADR 0018 §2/PR6), this call's own entry can
    /// apply as a **no-op** against a record some other decider already
    /// flipped — to `Committed` at a *different* ts, or to `Aborted`
    /// entirely — and `wait_applied` still reports success, because the
    /// *entry* genuinely applied; the *decision* just wasn't this call's.
    /// **Every caller must re-read the record's actual status
    /// ([`txn_status_local`](Self::txn_status_local)/
    /// [`txn_record_view`](Self::txn_record_view)) after this call,
    /// `Some` or `None`, and act on *that* — never treat a `Some(ts)`
    /// return as "committed," and never resolve any key using this
    /// method's own returned `ts` as the outcome's `commit_ts` (source it
    /// from the post-call status read instead, e.g.
    /// `TxnDecisionStatus::Committed { commit_ts }`) — see `animusd::
    /// ClientCtx::txn_decide_anchor` for the reference implementation of
    /// this discipline.**
    ///
    /// Unlike [`txn_decide`](Self::txn_decide), this does **not** also
    /// resolve any keys — a multi-participant coordinator resolves the
    /// anchor's own keys via a separate [`txn_resolve`](Self::txn_resolve)
    /// call, exactly like every other participant, once the actual
    /// decision (from the re-read, not this call's return value) is known.
    pub async fn txn_commit_at_least(
        &self,
        txn_id: TxnId,
        record_key: Vec<u8>,
        min_ts: HlcTimestamp,
    ) -> Option<HlcTimestamp> {
        let (result, ts) = self.propose_ordered_aux(|_term| {
            let ts = self.mint_at_least(min_ts);
            let cmd = self.txn_commit_cmd(txn_id.clone(), record_key.clone(), ts);
            (cmd, ts)
        });
        let index = match result {
            ProposeResult::Accepted { index, .. } => index,
            ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => return None,
        };
        self.wait_applied(index).await.then_some(ts)
    }

    /// **Abort** the anchor's record at `record_key` (ADR 0018 §2/PR5) — the
    /// `Abort`-only dual of [`txn_commit_at_least`](Self::txn_commit_at_least):
    /// proposes `KvCommand::TxnAbort` alone, **without** also resolving any
    /// keys (unlike [`txn_decide`](Self::txn_decide), which bundles
    /// abort+resolve for the single-participant convenience). A
    /// multi-participant caller (`animusd`'s `cp_txn`, or a recovery push)
    /// resolves every participant separately via
    /// [`txn_resolve`](Self::txn_resolve), exactly like the commit path
    /// already does. Returns the proposed abort ts once applied — **not**
    /// necessarily the record's actual final status: a concurrent decision
    /// (an in-flight coordinator, or a duelling recoverer) may have already
    /// committed the record first, in which case this abort applies as a
    /// logged no-op (see `apply_and_compact`'s `TxnAbort` arm and the
    /// decision-semantics amendment) — the caller must re-read the actual
    /// status (e.g. [`txn_status_local`](Self::txn_status_local)) to report
    /// honestly, never assume its own proposal won.
    pub async fn txn_abort(&self, txn_id: TxnId, record_key: Vec<u8>) -> Option<HlcTimestamp> {
        let (result, ts) = self.propose_ordered_aux(|term| {
            let ts = self.mint_pushed(term, std::slice::from_ref(&record_key));
            let cmd = self.txn_abort_cmd(txn_id.clone(), record_key.clone(), ts, None);
            (cmd, ts)
        });
        let index = match result {
            ProposeResult::Accepted { index, .. } => index,
            ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => return None,
        };
        self.wait_applied(index).await.then_some(ts)
    }

    /// **Abort an orphan intent with no record at all** (ADR 0018 §2/PR5,
    /// the corner PR5's own review found: PR4's prepare phase is
    /// concurrent, so a participant's own stage can succeed and be
    /// discovered by a reader while the *anchor's* `TxnStage` — which
    /// would have created this transaction's record — never lands here at
    /// all, e.g. a fence/seal miss the coordinator's propose outcome alone
    /// can't distinguish from a genuine stage, PR4's own documented gap,
    /// now applied to the anchor's own stage too). A recovery pusher whose
    /// `txn_record_view` query finds nothing calls this instead of
    /// [`txn_abort`](Self::txn_abort): proposes `KvCommand::TxnAbort` with
    /// `orphan_created_ts: Some(created_ts)`, which **synthesizes** a fresh
    /// `Aborted` record if (and only if) none exists yet — see
    /// `KvCommand::TxnAbort`'s doc for the full safety argument (it can
    /// never resurrect/clobber an existing record; that path is
    /// unconditionally unchanged). `created_ts` should be the pusher's
    /// best available substitute for a real `created_ts` — typically the
    /// orphaned intent's own applied timestamp
    /// ([`IntentInfo::version`](IntentInfo)), since no genuine record ever
    /// existed to read one from. Returns the proposed ts once applied
    /// (same "not necessarily the actual final status" caveat as
    /// [`txn_abort`](Self::txn_abort) — a concurrent decision, e.g. the
    /// coordinator's own late-but-successful commit, can still win; the
    /// caller must re-read).
    pub async fn txn_abort_orphan(
        &self,
        txn_id: TxnId,
        record_key: Vec<u8>,
        created_ts: HlcTimestamp,
    ) -> Option<HlcTimestamp> {
        let (result, ts) = self.propose_ordered_aux(|term| {
            let ts = self.mint_pushed(term, std::slice::from_ref(&record_key));
            let cmd = self.txn_abort_cmd(txn_id.clone(), record_key.clone(), ts, Some(created_ts));
            (cmd, ts)
        });
        let index = match result {
            ProposeResult::Accepted { index, .. } => index,
            ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => return None,
        };
        self.wait_applied(index).await.then_some(ts)
    }

    /// **Resolve** `keys` still holding `txn_id`'s intent on **this**
    /// group, per the already-decided `outcome` (ADR 0018 §2/PR4): the one
    /// low-level primitive both [`txn_decide`](Self::txn_decide) (the
    /// single-participant/anchor-local path) and a multi-participant
    /// coordinator (every participant, including the anchor's own keys)
    /// use — see `KvCommand::TxnResolve`'s doc for why `outcome` travels
    /// explicitly instead of being re-derived from a local record. Returns
    /// this group's own resolve ts (the MVCC version stamped on every
    /// resolved key here — **not** necessarily `outcome`'s `commit_ts`,
    /// which is only a comparison value, see the type's doc) paired with
    /// the [`ResolveOutcome`](txn::ResolveOutcome) this entry actually
    /// produced, once committed and applied; `None` if this node is not
    /// the leader or the resolve times out (never a definitive answer
    /// either way — the caller must retry).
    ///
    /// **The returned `ts` alone was the ADR 0018 §2 write-loss amendment's
    /// §3/§6 gap** (closed here): `Some(ts)` used to mean only "this entry
    /// applied," which a whole-or-nothing fence-miss no-op (a concurrent
    /// split moved a target key's range out from under the caller's
    /// routing decision between `cp_route` and this entry's actual apply)
    /// satisfies exactly as well as a genuine resolve. **A caller must
    /// check the returned [`ResolveOutcome`](txn::ResolveOutcome)** —
    /// `Resolved` is the only case that actually touched the stored
    /// intent(s); `Fenced`/`OutcomeMismatch` mean nothing here resolved at
    /// all, and the caller must re-route with fresh metadata and retry
    /// against whichever tablet(s) now actually own these keys, never
    /// treat either as done. A resolve that never even applies (`None`)
    /// does **not** undo the already-durable commit/abort decision — it
    /// just leaves the intent(s) unresolved for a later resolver to pick
    /// up (PR5's in-doubt recovery), or for a reader hitting the intent to
    /// resolve on demand (see
    /// [`resolve_intent_given_status`](Self::resolve_intent_given_status)).
    pub async fn txn_resolve(
        &self,
        txn_id: TxnId,
        record_key: Vec<u8>,
        keys: Vec<Vec<u8>>,
        outcome: txn::TxnOutcome,
    ) -> Option<(HlcTimestamp, txn::ResolveOutcome)> {
        // ADR 0018 §2 write-loss amendment: stamped from this group's own
        // live scope, exactly like `TxnStage`'s `fence` above — see
        // `KvCommand::TxnResolve`'s doc for why this is no longer safe to
        // omit.
        let (result, ts) = self.propose_ordered_aux(|term| {
            let ts = self.mint_pushed(term, &keys);
            let cmd = KvCommand::TxnResolve {
                txn_id: txn_id.clone(),
                record_key: record_key.clone(),
                keys: keys.clone(),
                outcome: outcome.clone(),
                ts,
            };
            (cmd, ts)
        });
        let (index, term) = match result {
            ProposeResult::Accepted { index, term } => (index, term),
            ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => return None,
        };
        let outcome = self.wait_resolve_outcome(index, term).await?;
        Some((ts, outcome))
    }

    /// **Commit or abort** a previously-[staged](Self::txn_stage)
    /// single-participant transaction, then **resolve** its intents (ADR
    /// 0018 §2/PR3) — deliberately **three** separate log entries (stage
    /// was the first), fully synchronous end to end. `keys` must be the
    /// same keys `txn_stage` was called with. Returns the decision
    /// timestamp once every phase has committed and applied; `None` if
    /// this node stopped being the leader at any point.
    ///
    /// A resolve failure (not leader / timed out) does **not** undo the
    /// commit/abort decision itself, which is already durable — it just
    /// leaves the intent(s) unresolved for a later resolver to pick up
    /// (PR5's in-doubt recovery).
    ///
    /// **PR4 note**: this remains the single-participant convenience
    /// (`keys` must all be local to this same anchor group); a
    /// multi-participant coordinator instead drives
    /// [`txn_commit_at_least`](Self::txn_commit_at_least) (the anchor) and
    /// [`txn_resolve`](Self::txn_resolve) (every participant, anchor
    /// included) directly.
    pub async fn txn_decide(
        &self,
        txn_id: TxnId,
        record_key: Vec<u8>,
        keys: Vec<Vec<u8>>,
        commit: bool,
    ) -> Option<HlcTimestamp> {
        let (decide_result, decision_ts) = self.propose_ordered_aux(|term| {
            let ts = self.mint_pushed(term, std::slice::from_ref(&record_key));
            let cmd = if commit {
                self.txn_commit_cmd(txn_id.clone(), record_key.clone(), ts)
            } else {
                self.txn_abort_cmd(txn_id.clone(), record_key.clone(), ts, None)
            };
            (cmd, ts)
        });
        let decide_index = match decide_result {
            ProposeResult::Accepted { index, .. } => index,
            ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => return None,
        };
        if !self.wait_applied(decide_index).await {
            return None;
        }

        let outcome = if commit {
            txn::TxnOutcome::Committed {
                commit_ts: decision_ts,
            }
        } else {
            txn::TxnOutcome::Aborted
        };
        // This single-tablet convenience has no routing/metadata layer of
        // its own to re-route through on a `Fenced` outcome (that's
        // `animusd`'s job, see `ClientCtx::txn_resolve_participant_
        // retrying`) — the background resolver loop and the on-demand
        // foreign-intent push remain the safety net for this call site,
        // exactly as they already are for a resolve that never applies at
        // all (`None`).
        self.txn_resolve(txn_id, record_key, keys, outcome).await;

        Some(decision_ts)
    }

    /// One-shot **single-participant transaction**: [stage](Self::txn_stage)
    /// every `(key, Option<value>)` in `writes` as intents, commit, then
    /// [resolve](Self::txn_decide) — the degenerate 2PC through this
    /// **one** Raft group (ADR 0018 §2/PR3, Follow-up step 2). `writes`'
    /// first entry is the *anchor*: its partition token anchors the txn
    /// record (see `txn.rs`). `table` is this tablet's own table name (see
    /// [`txn_stage`](Self::txn_stage)'s doc). Returns the commit timestamp
    /// once every phase has committed and applied; `None` if this node
    /// stopped being the leader at any point.
    pub async fn txn_write(
        &self,
        table: &str,
        writes: Vec<(Vec<u8>, Option<Vec<u8>>)>,
    ) -> Option<HlcTimestamp> {
        let keys: Vec<Vec<u8>> = writes.iter().map(|(k, _)| k.clone()).collect();
        let (txn_id, record_key, outcome) = self.txn_stage(table, writes).await?;
        // ADR 0018 §2 apply-time write-key conditions amendment: a stage
        // that applied but didn't land (blocked by a foreign intent, or a
        // fence/seal miss) must not be followed by a commit — this used to
        // be a latent gap here (the same one `animusd::ClientCtx::
        // txn_prepare_pushing` was built to close on the coordinator path,
        // see `KvCommand::TxnStage`'s doc): `txn_stage`'s old `Option<(TxnId,
        // Vec<u8>)>` return only ever meant "the entry applied," never "my
        // writes actually staged."
        if outcome != StageOutcome::Staged {
            return None;
        }
        self.txn_decide(txn_id, record_key, keys, true).await
    }

    /// **Status query** for `txn_id`'s record at `record_key`, served
    /// straight off this replica's own scoped storage (ADR 0018 §2/PR4) —
    /// used both by a cross-tablet `ClientRequest::TxnStatus` handler
    /// (`animusd`) and directly by a caller that already knows it is
    /// talking to the record's own anchor tablet. Runs the same ReadIndex
    /// barrier as [`linearizable_get`](Self::linearizable_get) (only the
    /// confirmed leader serves this), so `None` covers both "not served"
    /// (barrier failed) and "no record found yet" (the stage hasn't
    /// committed/applied here yet — the caller retries).
    pub async fn txn_status_local(&self, record_key: &[u8]) -> Option<txn::TxnDecisionStatus> {
        if !self.read_barrier().await {
            return None;
        }
        let physical = self.scope.physical(record_key);
        let vv = self.storage.get(&physical).await.ok().flatten()?;
        let record = txn::decode_record(&vv.value)?;
        Some(record.status.to_public())
    }

    /// **Recovery view** of `txn_id`'s record at `record_key` (ADR 0018
    /// §2/PR5): like [`txn_status_local`](Self::txn_status_local), but also
    /// returns `intent_spans`/`created_ts` — everything a recovery pusher
    /// needs to verify every participant and, once decided, resolve every
    /// one of them (see [`TxnRecordView`]'s doc).
    ///
    /// **`Option<Option<..>>`, the `stale_get_served`/`linearizable_get_
    /// served` "served" discipline (ADR 0018 §2, issue #298 shape B fix)** —
    /// unlike [`txn_status_local`](Self::txn_status_local)'s plain `Option`,
    /// which conflated "not served" (barrier failed) with "genuinely no
    /// record" into the same bare `None` until this fix, this method's
    /// caller (`ClientCtx::txn_recover`'s orphan-record branch) makes a
    /// **decision** (whether to synthesize an abort tombstone) directly off
    /// "no record exists" — an outcome that must never be confused with "I
    /// couldn't tell right now" (e.g. this replica losing its own read
    /// barrier mid-fork/cutover, exactly what a high split cadence
    /// produces routinely). Outer `None` = **not served**, caller must
    /// decline/retry, never decide anything from it; `Some(None)` =
    /// definitively no record at this key; `Some(Some(view))` = found.
    pub async fn txn_record_view(&self, record_key: &[u8]) -> Option<Option<TxnRecordView>> {
        if !self.read_barrier().await {
            return None;
        }
        let physical = self.scope.physical(record_key);
        let Ok(found) = self.storage.get(&physical).await else {
            return None;
        };
        let Some(vv) = found else {
            return Some(None);
        };
        let Some(record) = txn::decode_record(&vv.value) else {
            return Some(None);
        };
        Some(Some(TxnRecordView {
            status: record.status.to_public(),
            intent_spans: record.intent_spans,
            created_ts: record.created_ts,
        }))
    }

    /// **Recovery primitive** (ADR 0018 §2/PR5): does this tablet currently
    /// hold a **live intent** for `txn_id` anywhere in `span`? A recovery
    /// pusher calls this on every participant named in a record's
    /// `intent_spans` (routed by `span.start`) before deciding whether to
    /// push the anchor's record to `Committed` (every span staged) or
    /// `Aborted` (any missing). Same ReadIndex barrier as
    /// [`linearizable_get`](Self::linearizable_get) — `None` = not served
    /// (barrier failed or this node isn't the leader), `Some(bool)` = this
    /// participant's own live answer.
    ///
    /// Deliberately reads the **raw** envelope via a direct scoped scan,
    /// not [`local_scan`](Self::local_scan)/`resolve_scan_rows` — those
    /// silently omit a still-`Pending` row (the right behavior for an
    /// ordinary client-facing scan, the wrong one here: we need to see
    /// "still staged" as a positive signal, not have it vanish). `span` is
    /// expected to be a tight, single-key point-span in practice (the shape
    /// `txn::immediate_successor` builds), so this is a small bounded scan,
    /// never a whole-tablet one — a bounded scoped scan over the span is an
    /// accepted cost here (ADR 0018 §2/PR5's own design note).
    pub async fn txn_verify_staged(&self, span: &KeyRange, txn_id: &TxnId) -> Option<bool> {
        if !self.read_barrier().await {
            return None;
        }
        let start = self.scope.physical(&span.start);
        let end = match &span.end {
            Some(e) => self.scope.physical(e),
            None => return Some(false), // an unbounded span can't be a point-span this crate ever built
        };
        let rows = self
            .storage
            .scan(&start, &end)
            .await
            .ok()
            .unwrap_or_default();
        Some(rows.iter().any(|(_, vv)| {
            matches!(
                txn::decode_envelope(&vv.value),
                txn::Envelope::Intent { txn_id: found, .. } if &found == txn_id
            )
        }))
    }

    /// This group's currently-tracked `Pending` records (ADR 0018 §2/PR5):
    /// `txn_id -> (record_key, created_ts)` — empty on a pure-participant
    /// group (only an anchor stage ever creates a record). `animusd`'s
    /// `txn_resolver_loop` walks this on every locally-led group to find
    /// records past [`RECOVERY_GRACE`] and push them via `txn_recover`. A
    /// cheap in-memory snapshot (no barrier, no I/O) — see [`TxnTracker`]'s
    /// doc for the insert/remove rules and the rebuild-at-start source.
    #[must_use]
    pub fn pending_txns(&self) -> BTreeMap<TxnId, (Vec<u8>, HlcTimestamp)> {
        self.txn_tracker
            .lock()
            .expect("txn tracker poisoned")
            .pending
            .clone()
    }

    /// This group's currently-tracked decided-but-not-yet-locally-resolved
    /// records (ADR 0018 §2/PR5): `txn_id -> (record_key, outcome)`.
    /// `animusd`'s `txn_resolver_loop` walks this on every locally-led
    /// (anchor) group and fans a `TxnResolve` out to every table named in
    /// the record's own `intent_spans`. See [`TxnTracker`]'s doc for why
    /// this is a deliberately approximate (but still safe) signal.
    #[must_use]
    pub fn unresolved_decided(&self) -> BTreeMap<TxnId, (Vec<u8>, txn::TxnOutcome)> {
        self.txn_tracker
            .lock()
            .expect("txn tracker poisoned")
            .unresolved_decided
            .clone()
    }

    /// Up to `limit` of this group's decided-but-not-locally-resolved records
    /// ([`unresolved_decided`](Self::unresolved_decided)) with a `TxnId`
    /// strictly after `after` (`None` = from the start), in `TxnId` order. The
    /// resolver pages through the map with this instead of cloning all of it
    /// every tick (issue #1380: that map was the whole decided history after a
    /// restart).
    #[must_use]
    pub fn unresolved_decided_batch(
        &self,
        after: Option<&TxnId>,
        limit: usize,
    ) -> Vec<(TxnId, (Vec<u8>, txn::TxnOutcome))> {
        let t = self.txn_tracker.lock().expect("txn tracker poisoned");
        batch_after(&t.unresolved_decided, after, limit)
    }

    /// As [`unresolved_decided_batch`](Self::unresolved_decided_batch) for the
    /// decided-but-not-yet-**settled** records (issue #1380, `Gate::
    /// TxnSettled`): the decided pass's work-list once the gate is open.
    #[must_use]
    pub fn unsettled_batch(
        &self,
        after: Option<&TxnId>,
        limit: usize,
    ) -> Vec<(TxnId, (Vec<u8>, txn::TxnOutcome))> {
        let t = self.txn_tracker.lock().expect("txn tracker poisoned");
        batch_after(&t.unsettled, after, limit)
    }

    /// Up to `limit` Settled stubs whose `settled_ts` is at least
    /// [`TXN_SETTLED_REAP_AGE`] older than `now_wall_ms` (HLC wall
    /// milliseconds), as `(txn_id, record_key)` ready for [`txn_reap`]
    /// (Self::txn_reap). Apply re-checks the age against the entry's own `ts`.
    #[must_use]
    pub fn settled_reapable(&self, now_wall_ms: u64, limit: usize) -> Vec<(TxnId, Vec<u8>)> {
        let age = TXN_SETTLED_REAP_AGE.as_millis() as u64;
        self.txn_tracker
            .lock()
            .expect("txn tracker poisoned")
            .settled
            .iter()
            .filter(|(_, (_, settled_ts))| now_wall_ms.saturating_sub(settled_ts.wall_ms) >= age)
            .take(limit)
            .map(|(id, (key, _))| (id.clone(), key.clone()))
            .collect()
    }

    /// How many entries each of this group's txn-tracker maps holds (for
    /// `/admin/txns` and the tests), without cloning any of them.
    #[must_use]
    pub fn txn_tracker_counts(&self) -> TxnTrackerCounts {
        let t = self.txn_tracker.lock().expect("txn tracker poisoned");
        TxnTrackerCounts {
            pending: t.pending.len(),
            unresolved_decided: t.unresolved_decided.len(),
            unsettled: t.unsettled.len(),
            settled: t.settled.len(),
        }
    }

    /// **Settle** the decided records `entries` (`(txn_id, record_key)`) in one
    /// `KvCommand::TxnSettle` entry (issue #1380). The caller must have just
    /// verified that no participant holds an intent for any of them. `false`
    /// when `Gate::TxnSettled` is closed (nothing is proposed: a mixed-version
    /// cluster never sees the entry before finalize), this node is not the
    /// leader, or the entry does not apply in time. Per-entry apply no-ops
    /// (absent / pending / sealed) still return `true`; a caller re-reads the
    /// tracker, not this return value, to learn what settled.
    pub async fn txn_settle(&self, entries: Vec<(TxnId, Vec<u8>)>) -> bool {
        if entries.is_empty() || !self.features.is_open(Gate::TxnSettled) {
            return false;
        }
        let (result, _ts) = self.propose_ordered_aux(|_term| {
            let ts = self.mint_at_least(HlcTimestamp::zero());
            (
                KvCommand::TxnSettle {
                    entries: entries.clone(),
                    ts,
                },
                ts,
            )
        });
        match result {
            ProposeResult::Accepted { index, .. } => self.wait_applied(index).await,
            ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => false,
        }
    }

    /// **Reap** the Settled stubs `entries` in one `KvCommand::TxnReap` entry
    /// (issue #1380); apply deletes only the ones at least
    /// [`TXN_SETTLED_REAP_AGE`] old. Same return contract as
    /// [`txn_settle`](Self::txn_settle).
    pub async fn txn_reap(&self, entries: Vec<(TxnId, Vec<u8>)>) -> bool {
        if entries.is_empty() || !self.features.is_open(Gate::TxnSettled) {
            return false;
        }
        let (result, _ts) = self.propose_ordered_aux(|_term| {
            let ts = self.mint_at_least(HlcTimestamp::zero());
            (
                KvCommand::TxnReap {
                    entries: entries.clone(),
                    ts,
                },
                ts,
            )
        });
        match result {
            ProposeResult::Accepted { index, .. } => self.wait_applied(index).await,
            ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => false,
        }
    }

    /// Poll [`engine_applied_index`](Self::engine_applied_index) until it
    /// reaches `index` (the proposed entry has committed *and applied* on
    /// this leader), bounded by [`CAS_TIMEOUT`]/[`CAS_POLL`] — the same
    /// confirm-by-index shape [`compare_and_swap`](Self::compare_and_swap)
    /// uses. `false` if this node stops being the leader or the deadline
    /// passes first.
    async fn wait_applied(&self, index: u64) -> bool {
        let deadline = self.env.now().0 + CAS_TIMEOUT.as_nanos() as u64;
        loop {
            if self.engine_applied_index() >= index {
                return true;
            }
            if !self.is_leader() || self.env.now().0 >= deadline {
                return false;
            }
            self.env.sleep(CAS_POLL).await;
        }
    }

    /// Poll [`stage_outcome`](Self::stage_outcome) for `(index, term)`
    /// directly, bounded by [`CAS_TIMEOUT`]/[`CAS_POLL`] — mirrors
    /// [`compare_and_swap`](Self::compare_and_swap)'s own outcome-polling
    /// loop, **not** [`wait_applied`](Self::wait_applied) followed by a
    /// separate fetch.
    ///
    /// **This distinction is load-bearing, found by the ADR 0018 §4 corpus
    /// at depth (`ANIMUS_TXN_SEEDS=5`)**: `wait_applied`'s contract is
    /// "`engine_applied_index() >= index`," which a **snapshot install**
    /// can satisfy by jumping straight past `index` (a follower catching up
    /// after losing leadership, `apply_and_compact`'s `install_engine_image`
    /// branch) without this replica ever having individually processed —
    /// hence recorded a [`StageOutcome`] for — the entry at that exact
    /// index (an install/compaction globs many commands' effects into one
    /// engine image, discarding any way to report a per-entry outcome for
    /// anything the image already covers). So for every other command here,
    /// "applied" and "has a recorded outcome" coincide, but for `TxnStage`
    /// they do not: `wait_applied(index).await == true` does **not**
    /// guarantee `stage_outcome(index, term)` is `Some`. Polling the outcome
    /// directly (like CAS always has) makes this method's own `None` mean
    /// exactly what every other propose-and-wait method's `None` means —
    /// "give up, caller retries" — instead of ever hard-`expect`ing a fact
    /// that isn't actually guaranteed.
    ///
    /// **`term` must be the term [`ProposeResult::Accepted`] handed the
    /// caller for this exact entry** (see [`StageOutcomes`]'s doc): an
    /// uncommitted entry's index can be reoccupied by a different command
    /// after a leadership change, so a `None` here can mean either "not
    /// applied here yet" or "a different entry now occupies this index" —
    /// either way the caller cannot trust its own stage landed and must
    /// treat it as unconfirmed (retry/propose again), never as a definitive
    /// success or failure.
    async fn wait_stage_outcome(&self, index: u64, term: u64) -> Option<StageOutcome> {
        let deadline = self.env.now().0 + CAS_TIMEOUT.as_nanos() as u64;
        loop {
            if let Some(outcome) = self.stage_outcome(index, term) {
                return Some(outcome);
            }
            if !self.is_leader() || self.env.now().0 >= deadline {
                return None;
            }
            self.env.sleep(CAS_POLL).await;
        }
    }

    /// The recorded outcome of the `TxnStage` committed at Raft log `index`
    /// (ADR 0018 §2 apply-time write-key conditions amendment) — `None` if
    /// that index has not applied on this replica yet, **or if the entry
    /// recorded there was accepted under a different term than `term`**
    /// (see [`StageOutcomes`]'s doc): an uncommitted entry's index can be
    /// reoccupied by a different command after a leadership change, so
    /// index alone never proves the recorded outcome is this caller's own.
    /// `term` must be the term the caller's own [`ProposeResult::Accepted`]
    /// returned for this entry. Mirrors [`cas_result`](Self::cas_result)
    /// exactly; see [`StageOutcome`]'s doc for what each variant means to a
    /// caller once confirmed.
    pub fn stage_outcome(&self, index: u64, term: u64) -> Option<StageOutcome> {
        self.stage
            .lock()
            .expect("stage outcomes poisoned")
            .get(index, term)
            .cloned()
    }

    /// Poll [`resolve_outcome`](Self::resolve_outcome) for `(index, term)`
    /// directly, bounded by [`CAS_TIMEOUT`]/[`CAS_POLL`] — mirrors
    /// [`wait_stage_outcome`](Self::wait_stage_outcome) exactly, for the
    /// identical reason: `wait_applied(index).await == true` does **not**
    /// guarantee `resolve_outcome(index, term)` is `Some` (a snapshot
    /// install can advance `engine_applied` past `index` without this
    /// replica individually applying — hence recording an outcome for —
    /// that exact entry), so `txn_resolve` polls the outcome directly
    /// rather than ever hard-`expect`ing a fact that isn't guaranteed.
    async fn wait_resolve_outcome(&self, index: u64, term: u64) -> Option<txn::ResolveOutcome> {
        let deadline = self.env.now().0 + CAS_TIMEOUT.as_nanos() as u64;
        loop {
            if let Some(outcome) = self.resolve_outcome(index, term) {
                return Some(outcome);
            }
            if !self.is_leader() || self.env.now().0 >= deadline {
                return None;
            }
            self.env.sleep(CAS_POLL).await;
        }
    }

    /// The recorded outcome of the `TxnResolve` committed at Raft log
    /// `index` (ADR 0018 §2 write-loss amendment §3/§6) — `None` if that
    /// index has not applied on this replica yet, **or if the entry
    /// recorded there was accepted under a different term than `term`**
    /// (see [`ResolveOutcomes`]'s doc): an uncommitted entry's index can be
    /// reoccupied by a different command after a leadership change, so
    /// index alone never proves the recorded outcome is this caller's own.
    /// `term` must be the term the caller's own [`ProposeResult::Accepted`]
    /// returned for this entry. Mirrors [`stage_outcome`](Self::stage_outcome)
    /// exactly; see [`ResolveOutcome`](txn::ResolveOutcome)'s doc for what
    /// each variant means to a caller once confirmed.
    pub fn resolve_outcome(&self, index: u64, term: u64) -> Option<txn::ResolveOutcome> {
        self.resolve
            .lock()
            .expect("resolve outcomes poisoned")
            .get(index, term)
            .cloned()
    }

    /// What the `KindBatch` committed at Raft log `index` actually did, paired
    /// with the entry's own **term** — `None` if that index has not applied
    /// on this replica **or** has aged out of the bounded map (see
    /// [`KindBatchOutcomes`]). Mirrors
    /// [`stage_outcome`](Self::stage_outcome)/[`cas_result`](Self::cas_result);
    /// every replica records the identical outcome.
    ///
    /// This is what lets a proposer tell "my entry no-op'd" from "my entry
    /// applied and was then overwritten" — a distinction reading the value
    /// back cannot make, and the reason a contended key used to report
    /// spurious write failures. **The returned `term` is load-bearing, not
    /// incidental**: `Applied` recorded here only proves *some* entry applied
    /// at `index`, and after a leadership change that can be a *different*
    /// entry than the one this proposer's own `ProposeResult::Accepted`
    /// named — see [`KindBatchOutcome`]'s doc. A caller must compare this
    /// `term` against its own accepted `term` before treating `Applied` as a
    /// confirm; `ConditionFailed`/`Sealed` need no such check (see their own
    /// variant docs).
    #[must_use]
    pub fn kind_batch_outcome(&self, index: u64) -> Option<(u64, KindBatchOutcome)> {
        self.kind_outcomes
            .lock()
            .expect("kind batch outcomes poisoned")
            .get_with_term(index)
            .cloned()
    }

    /// The recorded outcome of the CAS committed at Raft log `index` — `Some(true)`
    /// if the swap happened, `Some(false)` if `expected` did not match the
    /// committed value, or `None` if that index has not applied on this
    /// replica yet, **or if the entry recorded there was accepted under a
    /// different term than `term`** (see [`CasResults`]'s doc): an
    /// uncommitted entry's index can be reoccupied by a different `Cas`
    /// after a leadership change, so index alone never proves the recorded
    /// outcome is this caller's own. `term` must be the term the caller's
    /// own [`ProposeResult::Accepted`] returned for this entry. Every
    /// replica records the identical outcome (the decision is deterministic
    /// in commit order).
    pub fn cas_result(&self, index: u64, term: u64) -> Option<bool> {
        self.cas
            .lock()
            .expect("cas results poisoned")
            .get(index, term)
            .copied()
    }

    /// Propose a CAS on the leader and **wait for its committed outcome**: returns
    /// `Some(true)` if the swap happened, `Some(false)` if `expected` did not
    /// match the committed value, or `None` if this node is not the leader or the
    /// outcome does not become available within [`CAS_TIMEOUT`]. Correct under
    /// contention: of two CAS racing from the same `expected`, exactly one returns
    /// `true`. Uses only the `Env` clock/sleep (no wall clock), so it stays a pure
    /// function of the seed under `SimEnv`.
    pub async fn compare_and_swap(
        &self,
        key: Vec<u8>,
        expected: Option<Vec<u8>>,
        value: Vec<u8>,
    ) -> Option<bool> {
        let (index, term) = match self.cas(key, expected, value) {
            ProposeResult::Accepted { index, term } => (index, term),
            ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => return None,
        };
        let deadline = self.env.now().0 + CAS_TIMEOUT.as_nanos() as u64;
        loop {
            if let Some(outcome) = self.cas_result(index, term) {
                return Some(outcome);
            }
            // A step-down before this entry applies (or commits under a
            // different term, e.g. a truncation-and-reoccupation) means it
            // may never apply as *this* proposer's own entry — give up
            // rather than wait out the full timeout uselessly, mirroring
            // `wait_applied`/`wait_stage_outcome`'s identical guard.
            if !self.is_leader() || self.env.now().0 >= deadline {
                return None;
            }
            self.env.sleep(CAS_POLL).await;
        }
    }

    /// Propose a **single-server** membership change (ADR 0017 C): `voters` becomes
    /// this group's Raft configuration. Leader-only; rejected for a multi-server
    /// delta, an in-flight change, or removing the leader. This is the primitive
    /// the control plane drives to move a replica off a failed node onto a spare,
    /// or to grow the group as the cluster grows.
    pub fn change_membership(&self, voters: BTreeSet<NodeId>) -> ProposeResult {
        let mut core = self.lock();
        let result = record_reconfigure(&self.metrics, core.change_membership(voters));
        if matches!(result, ProposeResult::Accepted { .. }) {
            // ADR 0044 phase-1 PR3, un-quiesce trigger (b): see
            // `propose_ordered`'s identical note.
            core.note_local_activity(self.env.now());
        }
        drop(core);
        if matches!(result, ProposeResult::Accepted { .. }) {
            self.propose_signal.notify();
            // A single-node group's config-change no-op can commit + apply inline
            // (ADR 0044 phase-1 PR1), same as `propose_ordered`.
            self.apply_signal.notify();
        }
        result
    }

    /// The group's active Raft voter configuration.
    pub fn config(&self) -> BTreeSet<NodeId> {
        self.lock().config()
    }

    /// The group's active **learner** configuration (ADR 0058 Train 1) —
    /// non-voting members that receive replication but never count toward
    /// quorum. Mirrors [`config`](Self::config).
    pub fn learners(&self) -> BTreeSet<NodeId> {
        self.lock().learners()
    }

    /// Whether an explicit removal notice (issue #1061,
    /// [`RaftMsg::Removed`]) has told this replica a committed config entry
    /// removed it and nothing has re-added it since — the signal the host
    /// reconciler's release decision consults beside its own log-derived
    /// [`config`](Self::config), for a replica the leader can no longer
    /// reach through the log (it fell behind the compacted prefix, or was
    /// partitioned across a leadership change). Volatile; a pure accessor.
    pub fn removed_by_leader(&self) -> bool {
        self.lock().removed_by_leader()
    }

    /// The peers this replica, while leading, still owes a removal
    /// notification (issue #1061) — empty on a non-leader. A pure accessor;
    /// mostly for tests and diagnostics.
    pub fn departing_peers(&self) -> BTreeSet<NodeId> {
        self.lock().departing_peers()
    }

    /// The peers this replica, while leading, currently has a chunked
    /// `InstallSnapshot` transfer in flight to — see
    /// [`RaftCore::snapshot_transfer_peers`]. Empty on a non-leader and on
    /// an idle group. A pure accessor (never wakes a quiesced group): the
    /// `/admin/raftkv` view surfaces it so a group that can never finish a
    /// transfer (a re-offered image that is declined every couple of
    /// seconds) is attributable to a peer without a debugger.
    pub fn snapshot_transfer_peers(&self) -> BTreeSet<NodeId> {
        self.lock().snapshot_transfer_peers()
    }

    /// Whether learner `id` is caught up closely enough to the leader's own
    /// log to be a promotion candidate — see
    /// [`RaftCore::learner_caught_up`]. A pure predicate; it does not itself
    /// trigger a promotion.
    pub fn learner_caught_up(&self, id: &NodeId, threshold: u64) -> bool {
        self.lock().learner_caught_up(id, threshold)
    }

    /// Every distinct voter configuration this group has adopted since it
    /// started (or last recovered), in adoption order — issue #596. See
    /// [`VoterHistory`]'s doc for why this exists: a transient
    /// over-replicated intermediate's own duration is an implementation
    /// timing artifact, so proving it was reached needs a record the node
    /// itself keeps, not an external poll racing a reconciler tick. A pure
    /// accessor — reading it never blocks, proposes, or wakes a quiesced
    /// group, mirroring [`is_quiesced`](Self::is_quiesced)'s own contract.
    pub fn voter_history(&self) -> Vec<(Nanos, BTreeSet<NodeId>)> {
        self.voter_history
            .lock()
            .expect("voter history poisoned")
            .snapshot()
    }

    /// Every distinct **(voters, learners)** pair this group has adopted
    /// since it started (or last recovered), in adoption order — issue
    /// #944. Unlike [`voter_history`](Self::voter_history) and
    /// [`learners`](Self::learners) read independently, this pairs each
    /// recorded voter set with the learner set it changed alongside, so a
    /// caller can tell whether a member was ever a voter without having
    /// first appeared as a learner in an earlier entry — the ADR 0058
    /// Train 1 add-learner-then-promote ordering. A thin passthrough to
    /// [`RaftCore::config_history`] (`animus-control`), recorded
    /// synchronously at the one real mutation site rather than sampled
    /// once per consensus-loop tick like `voter_history` above — see that
    /// method's own doc for why the learner set specifically needs the
    /// finer-grained mechanism, and
    /// `crates/animusd/tests/learner_reconfigure.rs` for the flake this
    /// closes. A pure accessor — reading it never blocks, proposes, or
    /// wakes a quiesced group, mirroring [`voter_history`](Self::
    /// voter_history)'s own contract.
    pub fn membership_history(&self) -> Vec<(BTreeSet<NodeId>, BTreeSet<NodeId>)> {
        self.lock().config_history()
    }

    /// The byte offset `peer` has acked so far in an in-flight chunked
    /// `InstallSnapshot` transfer this node is leading — see
    /// [`RaftCore::snapshot_chunk_progress`].
    pub fn snapshot_chunk_progress(&self, peer: &NodeId) -> Option<u64> {
        self.lock().snapshot_chunk_progress(peer)
    }

    /// Lifetime count of genuine `InstallSnapshot` chunk advances this node
    /// (while leading) has shipped to `peer` — see
    /// [`RaftCore::snapshot_chunk_advances`].
    pub fn snapshot_chunk_advances(&self, peer: &NodeId) -> u64 {
        self.lock().snapshot_chunk_advances(peer)
    }

    /// Add `id` as a **learner** of this tablet group (ADR 0058 Train 1): a
    /// new, non-voting member that catches up via the ordinary
    /// `AppendEntries`/`InstallSnapshot` path before ever being promoted —
    /// see [`RaftCore::add_learner`], which this is a thin wrapper over,
    /// mirroring [`change_membership`](Self::change_membership)'s
    /// lock/record/wake shape.
    pub fn add_learner(&self, id: NodeId) -> ProposeResult {
        let mut core = self.lock();
        let result = record_reconfigure(&self.metrics, core.add_learner(id));
        if matches!(result, ProposeResult::Accepted { .. }) {
            core.note_local_activity(self.env.now());
        }
        drop(core);
        if matches!(result, ProposeResult::Accepted { .. }) {
            self.propose_signal.notify();
            self.apply_signal.notify();
        }
        result
    }

    /// Promote learner `id` to **voter** (ADR 0058 Train 1) — see
    /// [`RaftCore::promote_learner`]. The *decision* of when a learner is
    /// ready (the promotion criterion, [`learner_caught_up`](Self::learner_caught_up))
    /// is a caller concern; this only performs the transition once asked.
    pub fn promote_learner(&self, id: NodeId) -> ProposeResult {
        let mut core = self.lock();
        let result = record_reconfigure(&self.metrics, core.promote_learner(id));
        if matches!(result, ProposeResult::Accepted { .. }) {
            core.note_local_activity(self.env.now());
        }
        drop(core);
        if matches!(result, ProposeResult::Accepted { .. }) {
            self.propose_signal.notify();
            self.apply_signal.notify();
        }
        result
    }

    /// Remove learner `id` without promoting it (ADR 0058 Train 1) — see
    /// [`RaftCore::remove_learner`].
    pub fn remove_learner(&self, id: NodeId) -> ProposeResult {
        let mut core = self.lock();
        let result = record_reconfigure(&self.metrics, core.remove_learner(id));
        if matches!(result, ProposeResult::Accepted { .. }) {
            core.note_local_activity(self.env.now());
        }
        drop(core);
        if matches!(result, ProposeResult::Accepted { .. }) {
            self.propose_signal.notify();
            self.apply_signal.notify();
        }
        result
    }

    /// The leader's last-known replicated log index for `node` (0 if unknown).
    /// The caught-up primitive a healthy reconfigure step gates on — see
    /// [`RaftCore::peer_match`].
    pub fn peer_match(&self, node: &NodeId) -> u64 {
        self.lock().peer_match(node)
    }

    /// The leader's view of a peer's health (issue #1228): the last
    /// `check_pending` it reported on an `AppendEntriesResp` (`Some(true)` for
    /// a storage-full follower's frozen ack), and how long ago, **on this
    /// node's own clock**, that ack arrived (a caller's clock may be skewed
    /// from this node's in the sim). Both `None` until the peer has acked this
    /// leadership stint. Diagnostic: the corpus uses it to prove a full
    /// follower keeps acking.
    #[must_use]
    pub fn peer_health(&self, node: &NodeId) -> (Option<bool>, Option<std::time::Duration>) {
        let c = self.lock();
        let now = self.env.now();
        (
            c.peer_check_pending(node),
            c.peer_last_contact(node.clone())
                .map(|at| std::time::Duration::from_nanos(now.0.saturating_sub(at.0))),
        )
    }

    /// Arm a leadership transfer to `target` (see
    /// [`RaftCore::transfer_leadership`]) and, if armed, wake the driver loop so
    /// the resulting `TimeoutNow` ships at once instead of waiting for the next
    /// heartbeat — mirrors `change_membership`'s wake-on-propose. Returns
    /// whether the transfer was armed.
    pub fn transfer_leadership(&self, target: NodeId) -> bool {
        let armed = self.lock().transfer_leadership(target, self.env.now());
        if armed {
            self.propose_signal.notify();
        }
        armed
    }

    /// Take **one** single-server step moving this group's Raft configuration
    /// toward `desired` — the control plane's placement decision for this tablet
    /// (ADR 0017 Stage C: the automatic reconfigure trigger; ADR 0029 extends it
    /// to a *healthy* rebalance move, not just failure repair). `down` is this
    /// tablet's currently-`Down` members (per the control plane's failure
    /// detector) — a node can be in `desired` and simultaneously `down` (e.g. a
    /// flapping replica the reconciler hasn't yet replaced), so this always
    /// treats "extra and down" specially rather than assuming `down` and
    /// `desired` are disjoint.
    ///
    /// The shared [`RaftCore::change_membership`] only accepts a single-server
    /// delta, with no in-flight change and no leader self-removal, so this picks
    /// one add/remove that makes progress and lets the next tick take the
    /// following step — a multi-server move converges one server per call.
    /// Returns the proposed **voter** config if a step changed it; `None` if
    /// already converged, not the leader, a change is in flight, or a step was
    /// taken that doesn't itself change the voter set (a learner add/remove,
    /// or the leadership-transfer case below).
    ///
    /// **ADR 0058 Train 1's reconciler adoption**: adding a replica no longer
    /// puts it straight into the voter set. Every path that would have added a
    /// voter directly now goes through a **learner phase** first — add as a
    /// non-voting learner, wait for it to catch up
    /// ([`learner_caught_up`](Self::learner_caught_up),
    /// [`RECONFIGURE_LEARNER_CATCH_UP_THRESHOLD`]), promote — so the old
    /// quorum's own margin is never diluted by a newcomer that hasn't proven
    /// it can actually ack anything yet (the hazard the learner class exists
    /// to close; see ADR 0058's Train 1 section). A remove-only delta (no
    /// missing member) is unaffected — the old failure-repair/healthy-move
    /// priority order applies unchanged, straight on the voter set.
    ///
    /// Priority order, most urgent first:
    /// 1. **Drop a learner no longer wanted.** `desired` can change out from
    ///    under a learner still mid-catch-up (its node crashed or was
    ///    decommissioned, or a rebalance simply picked someone else) — any
    ///    current learner absent from `desired` is stale by construction (a
    ///    learner in `desired` would still be "missing" from the voter set, so
    ///    `current == desired` together with a non-empty learner set can only
    ///    mean every remaining learner is stale) and is removed directly,
    ///    regardless of its liveness or catch-up progress. Without this, a
    ///    replaced learner would wedge every later step forever.
    /// 2. **Promote a learner that is both still desired and caught up** —
    ///    advances an in-flight move before starting a new one.
    /// 3. **Add a `desired` member that is neither a voter nor a learner, as a
    ///    LEARNER** — never straight to voter. The old voter quorum keeps its
    ///    pre-move margin (and majority size) untouched while the newcomer
    ///    catches up via ordinary log replication/`InstallSnapshot`, instead of
    ///    briefly counting an uncaught-up node toward quorum.
    ///
    ///    While any `desired` member is still a learner mid-catch-up (steps
    ///    1/2 didn't apply this tick), no later step fires — in particular
    ///    **neither** an extra `Down` voter (step 4) **nor** a healthy extra
    ///    (step 5) is removed while a replacement is still proving it can
    ///    keep up.
    /// 4. **Remove an extra `Down` voter** (never self) — but, since issue
    ///    #920's fix, only once every `desired` member is already a voter
    ///    (steps 1–3 above have had their turn, so no replacement is still
    ///    mid-catch-up as a learner). **Before this fix, a down extra was
    ///    removed immediately, ahead of steps 1–3** — "restores quorum
    ///    margin immediately, and the removed node isn't going to ack
    ///    anything anyway, so there is nothing to wait for." That reasoning
    ///    holds for a *permanently* dead voter, but a `Down` mark is a
    ///    500ms-liveness-timeout inference (ADR 0012's `DETECT_TIMEOUT`),
    ///    not a proof of permanent loss — a routine pod recreation trips it
    ///    just as readily as a real failure. Removing the old voter before
    ///    its replacement is safely a voter shrinks the live quorum
    ///    requirement for the whole in-flight window (e.g. 3 voters → 2,
    ///    instead of 3 → 4 → 3 via the learner phase); if the rolling
    ///    operation causing the `Down` mark then goes on to touch a
    ///    *second* voter (an ordinary next step of the very same rolling
    ///    restart), the group can permanently lose majority with no
    ///    recovery path, since the evicted voter's own tablet-host
    ///    reconciler has already released it and Metadata no longer names
    ///    it a replica (issue #920's reproduction — see
    ///    `animusd::sim_cluster_quiesced_rolling_restart`'s ignored
    ///    investigation probe and ADR 0048's as-built amendment). Ordering
    ///    the down-extra removal after the add-a-replacement-first
    ///    discipline steps 1–3 already use closes this: the group never
    ///    dips below its pre-move voter count when a replacement is
    ///    already in flight, exactly the ADD-before-REMOVE safety margin
    ///    the learner phase was built to give every other reconfigure path.
    ///    A down extra with **no** replacement pending (`desired` simply
    ///    excludes it, e.g. a policy-driven RF reduction) still gets
    ///    removed the moment this step is reached — steps 1–3 are no-ops
    ///    when nothing is missing/mid-catch-up, so this fires the same
    ///    tick exactly as before.
    /// 5. **Remove an extra *healthy* voter** (never self) — but only once every
    ///    member of `desired` has caught up to this leader's `commit_index`.
    ///    Skipping this gate would let a healthy move (e.g. a rebalance) drop
    ///    quorum to a still-catching-up newcomer, an availability regression
    ///    relative to just leaving the extra replica in place a little longer.
    ///    By the time this step can fire, every `desired` member is already a
    ///    voter (steps 1–3 handle the learner phase first), so this is exactly
    ///    the pre-Train-1 step 3, unchanged.
    /// 6. **The only remaining delta is removing the leader's own replica** —
    ///    `change_membership` always rejects that, so instead transfer
    ///    leadership (see [`transfer_leadership`](Self::transfer_leadership)) to
    ///    the lowest-id caught-up member of `desired`. The new leader's own next
    ///    tick then removes the old leader, an ordinary (non-self) removal.
    pub fn reconfigure_step(
        &self,
        desired: &BTreeSet<NodeId>,
        down: &BTreeSet<NodeId>,
    ) -> Option<BTreeSet<NodeId>> {
        let current = self.config();
        let current_learners = self.learners();
        if !self.is_leader() {
            return None;
        }
        // Converged: the voter set already matches `desired` AND no learner is
        // left dangling. Must NOT return early on `current == desired` alone —
        // a stray learner at that point is stale by construction (see step 2's
        // doc above) and step 2 needs the chance to clean it up.
        if current == *desired && current_learners.is_empty() {
            return None;
        }
        let me = self.env.node_id();
        // Any extra (non-self) voter, regardless of liveness — used by step 5
        // (a *healthy* extra) and step 4 (a *down* extra, issue #920's fix:
        // no longer checked first — see that step's own doc above for why).
        // `extra().filter(down.contains)` would only ever look at the
        // lowest-id extra (bug fixed under ADR 0029's follow-up — see the root
        // CLAUDE.md engineering-practices entry), silently skipping a Down extra
        // that happens to sort after a healthy one, so `down_extra` below still
        // searches independently.
        let extra = || current.difference(desired).find(|&n| n != &me).cloned();
        let down_extra = || {
            current
                .difference(desired)
                .find(|&n| n != &me && down.contains(n))
                .cloned()
        };

        // Step 1: drop a stale learner (ADR 0058 Train 1's stuck-learner
        // cleanup — see the doc above).
        if let Some(stale) = current_learners.iter().find(|n| !desired.contains(*n)) {
            if !matches!(
                self.remove_learner(stale.clone()),
                ProposeResult::Accepted { .. }
            ) {
                tracing::debug!(
                    node = %stale,
                    "reconfigure_step: rejected removing a stale learner (retried next tick)"
                );
            }
            return None;
        }

        // Step 2: promote a learner that is both still desired and caught up.
        if let Some(id) = current_learners.iter().find(|n| {
            desired.contains(*n)
                && self.learner_caught_up(n, RECONFIGURE_LEARNER_CATCH_UP_THRESHOLD)
        }) {
            let mut c = current.clone();
            c.insert(id.clone());
            return match self.promote_learner(id.clone()) {
                ProposeResult::Accepted { .. } => Some(c),
                ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => None,
            };
        }

        // A `desired` member is still mid-catch-up as a learner: nothing else
        // to do this tick — in particular, never fall through to step 4/5 and
        // remove a down or healthy extra voter while a replacement hasn't yet
        // proven it can keep up (the whole point of the learner phase, and,
        // since issue #920's fix, of the down-extra step too).
        if desired.iter().any(|n| current_learners.contains(n)) {
            return None;
        }

        // Step 3: a `desired` member genuinely missing from both the voter set
        // and the learner set — add it as a LEARNER, never straight to voter.
        if let Some(missing) = desired
            .iter()
            .find(|n| !current.contains(*n) && !current_learners.contains(*n))
        {
            if !matches!(
                self.add_learner(missing.clone()),
                ProposeResult::Accepted { .. }
            ) {
                tracing::debug!(
                    node = %missing,
                    "reconfigure_step: rejected adding a learner (retried next tick)"
                );
            }
            return None;
        }

        // From here on every `desired` member is already a voter (no earlier
        // step found a stale/mid-catch-up/missing learner) — safe ground for
        // step 4: remove an extra `Down` voter (issue #920's fix reordered
        // this after, not before, steps 1–3 — see this method's own doc for
        // the full reasoning). A down extra with no replacement pending
        // reaches this exact tick with nothing having fired above, so it is
        // removed immediately, matching the pre-fix behavior for that case;
        // a down extra WITH a replacement in flight only reaches here once
        // that replacement is already promoted, never before.
        if let Some(target) = down_extra() {
            let mut c = current.clone();
            c.remove(&target);
            return self.propose_config(c);
        }

        // Step 5: remove an extra *healthy* voter, once every `desired`
        // member has caught up — the pre-Train-1 step 3/4, unchanged.
        if let Some(healthy_extra) = extra() {
            let commit = self.commit_index();
            let caught_up = desired
                .iter()
                .filter(|&n| n != &me)
                .all(|n| self.peer_match(n) >= commit);
            if !caught_up {
                return None;
            }
            let mut c = current.clone();
            c.remove(&healthy_extra);
            return self.propose_config(c);
        }
        // The only delta left is removing the leader itself. Select the
        // lexicographically-least (ADR 0040 PR3: ids are strings now, so this
        // is no longer numeric — still a deterministic total order, so every
        // replica picks the same target) member of `desired` reasonably close
        // to caught up (`>= commit_index`, matching
        // `RaftCore::transfer_leadership`'s arm gate) and try to arm a
        // transfer to it — idempotent, and retried every tick via
        // `spawn_reconfigure_loop` as long as this delta persists, so a
        // one-time arming failure (e.g. every candidate momentarily fell behind
        // `commit_index`) self-heals on the next tick rather than needing a
        // caller-visible retry. Log (don't silently drop) both outcomes: a
        // stalled rebalance move that never finds an eligible target is
        // otherwise invisible until an operator notices a tablet's leader never
        // migrates off a node it should have left.
        let commit = self.commit_index();
        match desired
            .iter()
            .filter(|&n| n != &me && self.peer_match(n) >= commit)
            .min()
        {
            Some(target) => {
                let armed = self.transfer_leadership(target.clone());
                // NOTE: the field is named `xfer_target`, not `target` —
                // `tracing`'s macros reserve the bare `target` identifier for
                // overriding the event's own target module path.
                if armed {
                    tracing::debug!(
                        xfer_target = %target,
                        commit,
                        "reconfigure_step: armed leadership transfer to remove self"
                    );
                } else {
                    tracing::warn!(
                        xfer_target = %target,
                        commit,
                        "reconfigure_step: transfer_leadership rejected an apparently-eligible target"
                    );
                }
            }
            None => {
                tracing::warn!(
                    ?desired,
                    commit,
                    "reconfigure_step: must remove self but no member of `desired` is caught up to commit_index yet"
                );
            }
        }
        None
    }

    fn propose_config(&self, next: BTreeSet<NodeId>) -> Option<BTreeSet<NodeId>> {
        match self.change_membership(next.clone()) {
            ProposeResult::Accepted { .. } => Some(next),
            ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => None,
        }
    }

    /// Spawn the **automatic Stage-C reconfigure loop** (ADR 0017, extended by
    /// ADR 0029): on each `interval` tick, poll `desired` (and `down`) for this
    /// tablet's target voter set and take one
    /// [`reconfigure_step`](Self::reconfigure_step) toward it. Idempotent and
    /// leader-gated — a non-leader or a converged group proposes nothing, so a
    /// steady cluster produces no churn; a multi-server move converges one server
    /// per tick. `desired`/`down` are the **seam to the control plane**: in
    /// production `desired` reads `Metadata.tablets[tablet].replicas` (the
    /// placement reconciler's epoch-CAS decision) and `down` reads the
    /// `Down`-status members, each returned as a closure so this crate takes no
    /// dependency on the control-plane driver type. Mirrors the control plane's
    /// `reconcile_loop` (decision elsewhere, timing here).
    pub fn spawn_reconfigure_loop<F, D>(&self, interval: Duration, desired: F, down: D)
    where
        F: Fn() -> Option<BTreeSet<NodeId>> + Send + 'static,
        D: Fn() -> BTreeSet<NodeId> + Send + 'static,
    {
        let node = self.clone();
        let env = self.env.clone();
        env.clone().spawn_task(async move {
            loop {
                env.sleep(interval).await;
                if node.is_halted() {
                    return;
                }
                if let Some(target) = desired() {
                    node.reconfigure_step(&target, &down());
                }
            }
        });
    }

    /// This group's **immutable** declared [`StorageScope`] range (ADR 0050:
    /// a tablet's range never changes; `narrow_scope`/`widen_scope` died with
    /// the zero-copy split). Still read by `animusd`'s pre-propose routing
    /// checks and stamped as proposals' `fence` — both inert-but-present
    /// (ranges no longer mutate, so check and fence always agree) until the
    /// Train B deletion sweep replaces them with the route-time `Active`
    /// filter.
    #[must_use]
    pub fn scope_range(&self) -> KeyRange {
        self.scope.range()
    }

    /// Resolve an intent whose covering transaction's **decided status is
    /// already known** (ADR 0018 §2/PR4) — the decision logic shared by
    /// [`resolve_once_step`](Self::resolve_once_step) (the local-record
    /// path) and [`resolve_intent_given_status`](Self::resolve_intent_given_status)
    /// (the cross-tablet, externally-supplied-status path): `Pending`
    /// can't resolve yet (returns [`ResolveStep::Pending`] carrying
    /// `pending`, the caller-supplied [`IntentInfo`] for *this* intent — see
    /// that variant's doc for why callers need it even in the local case);
    /// `Committed` at or before `read_ts` (`None` = "latest") serves
    /// `staged_value`; `Committed` strictly after `read_ts`, or `Aborted`,
    /// serves whatever `physical_key` held immediately before this intent
    /// (the intent's carried `prior`, see
    /// [`prior_committed`](Self::prior_committed) — never a tombstone, which
    /// would incorrectly shadow an older, still-live committed value — see
    /// `txn.rs`'s module doc). The staged value served on commit is
    /// `pending.staged_value`.
    async fn resolve_decided(
        &self,
        physical_key: &[u8],
        vv_version: u64,
        prior: &txn::IntentPrior,
        read_ts: Option<HlcTimestamp>,
        status: &txn::TxnDecisionStatus,
        pending: IntentInfo,
    ) -> ResolveStep {
        match status {
            txn::TxnDecisionStatus::Committed { commit_ts }
                if read_ts.is_none_or(|rt| *commit_ts <= rt) =>
            {
                ResolveStep::Value(pending.staged_value)
            }
            txn::TxnDecisionStatus::Committed { .. } | txn::TxnDecisionStatus::Aborted => {
                ResolveStep::Value(self.prior_committed(physical_key, vv_version, prior).await)
            }
            txn::TxnDecisionStatus::Pending => ResolveStep::Pending(pending),
        }
    }

    /// The key's **last committed value** before an intent at engine
    /// `version` — the value shared by [`resolve_decided`](Self::resolve_decided)'s
    /// aborted/too-late branch and the ADR 0055 eventually-consistent read
    /// path.
    ///
    /// A current (`txn-envelope` v2) intent carries it
    /// ([`txn::IntentPrior::Known`]), captured when the intent was staged, so
    /// this never depends on the engine still holding MVCC history below the
    /// intent — `LsmEngine` compaction GC and a latest-only `InstallSnapshot`
    /// image both discard it (ADR 0018 §2's 2026-10-04 amendment: reading it
    /// back made an aborted transaction tombstone, and an eventual read
    /// report as absent, a key with an acknowledged committed value).
    ///
    /// Only a legacy v1 intent ([`txn::IntentPrior::Unknown`]) still reads
    /// one MVCC version below `version`. A *prior intent* one hop back is
    /// unreachable since ADR 0018 §2/PR6 (task #16) — `KvCommand::TxnStage`'s
    /// apply-time writer-push-intents guard rejects a stage over any key still
    /// holding another transaction's unresolved intent — but is still treated
    /// as absent rather than asserted (never leaking raw envelope bytes to a
    /// caller).
    async fn prior_committed(
        &self,
        physical_key: &[u8],
        version: u64,
        prior: &txn::IntentPrior,
    ) -> Option<Vec<u8>> {
        match prior {
            txn::IntentPrior::Known(prior) => prior.clone(),
            txn::IntentPrior::Unknown => self
                .storage
                .get_at(physical_key, version.saturating_sub(1))
                .await
                .ok()
                .flatten()
                .and_then(|pvv| match txn::decode_envelope(&pvv.value) {
                    txn::Envelope::Committed(v) => Some(v),
                    txn::Envelope::Intent { .. } => None,
                }),
        }
    }

    /// The outcome of resolving one raw, envelope-tagged stored value
    /// against a read (ADR 0018 §2/PR3, extended PR4) — see
    /// [`resolve_once`](Self::resolve_once).
    async fn resolve_once_step(
        &self,
        physical_key: &[u8],
        vv: animus_storage::VersionedValue,
        read_ts: Option<HlcTimestamp>,
    ) -> ResolveStep {
        match txn::decode_envelope(&vv.value) {
            txn::Envelope::Committed(v) => ResolveStep::Value(Some(v)),
            txn::Envelope::Intent {
                txn_id,
                record_key,
                record_table,
                staged_value,
                prior,
                ..
            } => {
                // The record lives in the **anchor's** tablet, which is
                // this same tablet's scope for a single-participant
                // transaction (PR3) or the anchor's own stage (PR4), but a
                // *different* tablet's scope entirely for a non-anchor
                // participant's own read (ADR 0018 §2/PR4) — a plain
                // scoped `get` only ever finds a *local* record, so a miss
                // here is reported as `Foreign` (carrying enough routing
                // info — `record_table`/`record_key` — for a caller that
                // can reach other tablets, e.g. `animusd`'s
                // `linearizable_get_served_fast`, to chase it down) rather
                // than assumed to be a structural impossibility as PR3 did.
                let record = self
                    .storage
                    .get(&self.scope.physical(&record_key))
                    .await
                    .ok()
                    .flatten()
                    .and_then(|r| txn::decode_record(&r.value));
                match record {
                    Some(r) if r.txn_id == txn_id => {
                        // Built up front (not just inside the `Pending`
                        // branch `resolve_decided` might take) since the
                        // fields below are about to be moved into that
                        // call — cheap relative to the storage round trip
                        // just above, and keeps `Pending` symmetric with
                        // `Foreign`'s own `IntentInfo` (torn-pair-fix
                        // stack's ADR 0018 §2 amendment).
                        let pending = IntentInfo {
                            txn_id: txn_id.clone(),
                            record_key: record_key.clone(),
                            record_table: record_table.clone(),
                            staged_value,
                            version: hlc::unpack(vv.version),
                        };
                        self.resolve_decided(
                            physical_key,
                            vv.version,
                            &prior,
                            read_ts,
                            &r.status.to_public(),
                            pending,
                        )
                        .await
                    }
                    // Record missing locally (foreign, or the anchor's own
                    // stage genuinely hasn't applied here yet) or a mismatched
                    // txn_id (shouldn't happen structurally, see `txn.rs`'s
                    // doc) — a caller with no cross-tablet resolver treats
                    // this identically to `Pending` (see `read_resolved`'s
                    // doc); a caller that can chase it down
                    // (`linearizable_get_served_fast`) gets the routing info.
                    _ => ResolveStep::Foreign(IntentInfo {
                        txn_id,
                        record_key,
                        record_table,
                        staged_value,
                        version: hlc::unpack(vv.version),
                    }),
                }
            }
        }
    }

    /// Fetch `physical_key` (`version_ceiling: Some(v)` = as of engine
    /// version `v`, i.e. `read_at`/`scan_at`'s snapshot bound; `None` =
    /// latest) and resolve any intent found against `read_ts` (see
    /// [`resolve_once_step`](Self::resolve_once_step)), **retrying** while
    /// the covering transaction is still `Pending`, bounded by
    /// [`INTENT_WAIT_TIMEOUT`] — full push/wait scheduling is PR4. Outer
    /// `None` = gave up waiting; `Some(None)` = genuinely absent.
    async fn read_resolved(
        &self,
        physical_key: &[u8],
        read_ts: Option<HlcTimestamp>,
        version_ceiling: Option<u64>,
    ) -> Option<Option<Vec<u8>>> {
        let deadline = self.env.now().0 + INTENT_WAIT_TIMEOUT.as_nanos() as u64;
        loop {
            let vv = match version_ceiling {
                Some(v) => self.storage.get_at(physical_key, v).await.ok().flatten(),
                None => self.storage.get(physical_key).await.ok().flatten(),
            };
            let Some(vv) = vv else {
                return Some(None);
            };
            match self.resolve_once_step(physical_key, vv, read_ts).await {
                ResolveStep::Value(v) => return Some(v),
                // `Foreign` (no cross-tablet resolver available here) is
                // treated identically to `Pending` — see `ResolveStep`'s
                // doc; a caller that *can* chase a foreign record down uses
                // `linearizable_get_served_fast` instead of this bounded
                // internal retry.
                ResolveStep::Pending(_) | ResolveStep::Foreign(_) => {
                    if self.env.now().0 >= deadline {
                        return None;
                    }
                    self.env.sleep(INTENT_WAIT_POLL).await;
                }
            }
        }
    }

    /// Drop the crate's internal txn-record marker keys
    /// (`txn::is_record_key`) from a raw, scope-stripped `(logical_key,
    /// VersionedValue)` row set and resolve every remaining row's value
    /// envelope against `read_ts` (`None` = latest) — the shared scan
    /// post-processing step for [`local_scan`](Self::local_scan)/
    /// [`scan_at`](Self::scan_at) (ADR 0018 §2/PR3).
    ///
    /// **Best-effort, non-blocking** — unlike the point-read path
    /// ([`read_resolved`](Self::read_resolved)): a still-`Pending` intent
    /// is silently omitted from the result rather than retried. Full
    /// push/wait for a scan is deferred to PR4.
    async fn resolve_scan_rows(
        &self,
        rows: Vec<(Vec<u8>, animus_storage::VersionedValue)>,
        read_ts: Option<HlcTimestamp>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::with_capacity(rows.len());
        for (key, vv) in rows {
            if txn::is_internal_key(&key) {
                continue;
            }
            let physical = self.scope.physical(&key);
            if let ResolveStep::Value(Some(v)) =
                self.resolve_once_step(&physical, vv, read_ts).await
            {
                out.push((key, v));
            }
        }
        out
    }

    /// Read `key` from this replica's **local engine**. NOTE: this is a local read
    /// — it is *not* yet linearizable (that is ReadIndex, Stage B.2). It is used by
    /// tests to observe a replica's applied state and to confirm convergence.
    ///
    /// A key currently covered by a **`Pending`** intent (ADR 0018 §2/PR3)
    /// reads as absent here (`None`) — this is a raw, non-blocking peek, not
    /// the retry-then-serve contract [`linearizable_get`](Self::linearizable_get)
    /// gives a resolved/committed value.
    pub async fn local_get(&self, key: &[u8]) -> Option<Vec<u8>> {
        let physical = self.scope.physical(key);
        let vv = self.storage.get(&physical).await.ok().flatten()?;
        match self.resolve_once_step(&physical, vv, None).await {
            ResolveStep::Value(v) => v,
            ResolveStep::Pending(_) | ResolveStep::Foreign(_) => None,
        }
    }

    /// One base key's **committed** value for the MREC shipper (ADR 0075 G-d M4):
    /// [`ShipGet::Value`] a committed value (or none), and [`ShipGet::Pending`] the key is covered by a still-`Pending` (or foreign) intent,
    /// which [`local_get`](Self::local_get) would have silently read as absent
    /// — the shipper must hold its cursor rather than skip the key.
    pub async fn local_get_for_ship(&self, key: &[u8]) -> ShipGet {
        let physical = self.scope.physical(key);
        let Some(vv) = self.storage.get(&physical).await.ok().flatten() else {
            return ShipGet::Value(None);
        };
        match self.resolve_once_step(&physical, vv, None).await {
            ResolveStep::Value(v) => ShipGet::Value(v),
            ResolveStep::Pending(_) | ResolveStep::Foreign(_) => ShipGet::Pending,
        }
    }

    /// A key-ordered window of at most `limit` committed base rows from
    /// `start` (inclusive), for the MREC shipper's scan mode: unlike
    /// [`local_scan`](Self::local_scan) it **stops at the first row covered by
    /// a pending intent** instead of silently omitting it, returning that
    /// row's key as the second element so the shipper can hold its cursor in
    /// front of it (an aborted transaction leaves no later change record, so
    /// an omitted row would otherwise never be shipped).
    pub async fn local_scan_for_ship(
        &self,
        start: &[u8],
        limit: usize,
    ) -> (Vec<(Vec<u8>, Vec<u8>)>, Option<Vec<u8>>) {
        let raw = self.raw_base_rows(start, None).await.unwrap_or_default();
        let mut out = Vec::new();
        for (key, vv) in raw {
            if out.len() >= limit {
                break;
            }
            if txn::is_internal_key(&key) {
                continue;
            }
            let physical = self.scope.physical(&key);
            match self.resolve_once_step(&physical, vv, None).await {
                ResolveStep::Value(Some(v)) => out.push((key, v)),
                ResolveStep::Value(None) => {}
                ResolveStep::Pending(_) | ResolveStep::Foreign(_) => return (out, Some(key)),
            }
        }
        (out, None)
    }

    // ---- eventually-consistent reads (ADR 0055) --------------------------
    //
    // The `ConsistentRead: false` half of the DynamoDB read contract, served
    // from *this* replica's own applied engine state: no ReadIndex barrier,
    // no ceiling proposal, no read-timestamp-cache bump, no leadership
    // requirement, and — deliberately — no network hop and no wait of any
    // kind. That budget is the whole point of the path: anything added here
    // that can block or round-trip silently turns the cheap read back into
    // an expensive one, and no test would notice. Keep it local.

    /// Whether this replica may serve an **eventually-consistent** read (ADR
    /// 0055) — the cheap, purely local freshness gate every stale read is
    /// taken behind.
    ///
    /// True when both hold:
    ///
    /// - the replica knows a **current leader** (its Raft `leader_id` is
    ///   set). A replica that has never heard an `AppendEntries` — a freshly
    ///   added voter (ADR 0029 rebalance), a node between start and its
    ///   first heartbeat — holds an engine that is not yet *any* state this
    ///   tablet ever had, so serving it would report **false absence**.
    ///   That is categorically worse than staleness: an eventual read may
    ///   return an older committed state, never a state that never existed
    ///   (the ADR 0033 read-path lesson, in its read-your-replica form).
    /// - its **engine** holds every entry it knows to be committed
    ///   (`engine_applied_index() >= commit_index()`). This excludes one
    ///   carrying a committed-but-not-yet-merged log tail, and — the case
    ///   that actually matters — one **mid-`InstallSnapshot`**: `RaftCore`
    ///   sets `commit_index = snapshot.last_index` the moment the last chunk
    ///   arrives, while `engine_applied` only advances after the apply task
    ///   has merged the whole image (`install_engine_image` →
    ///   `fetch_max(last_index)`). The gate is therefore closed for exactly
    ///   the window in which this engine holds a half-written image — the
    ///   one state a replica can be in that is not a prefix of the log at
    ///   all, and so the one an eventual read must never touch.
    ///
    /// Deliberately **not** a staleness *bound*. A replica partitioned away
    /// from its leader passes this gate and answers from an arbitrarily old
    /// state — one that is still genuinely committed and still a genuine
    /// prefix of this tablet's log, which is exactly what DynamoDB's
    /// eventually-consistent read promises and all it promises. A caller
    /// that needs a bound asks for `ConsistentRead: true`.
    ///
    /// Never wakes a quiesced group (ADR 0048): an eventual read needs no
    /// Raft activity at all, and a quiesced group is idle by construction —
    /// hence fully applied, hence current.
    #[must_use]
    pub fn stale_read_ready(&self) -> bool {
        // ADR 0075 section 3.6: a witness replica never serves an eventual read.
        if self.witness.load(Ordering::Relaxed) {
            return false;
        }
        // One lock acquisition for both core facts. `engine_applied` is read
        // *after* releasing it and only ever grows, so a concurrent apply can
        // make this false-negative (a read that falls back to the strong
        // path, which is always correct) but never false-positive.
        let (has_leader, had_contact, commit, snapshot_index) = {
            let core = self.lock();
            (
                core.leader().is_some(),
                core.has_had_leader_contact(),
                core.commit_index(),
                core.snapshot_index(),
            )
        };
        // Issue #1228: a storage-full replica never campaigns and its apply task
        // may be paused on ENOSPC, so neither "knows a current leader" nor
        // "applied everything committed" can be restored until space returns --
        // yet its engine still holds a genuine, in-order prefix of the log
        // (a paused apply stops between entries), which is exactly what an
        // eventual read promises. So a full replica that has had a leader in
        // this process's life serves unless it is mid-`InstallSnapshot`
        // (`engine_applied < snapshot_index`: a half-written image, the one
        // state that is not a prefix of the log). A process that has never
        // heard a leader still serves nothing.
        if self.is_storage_full() {
            return had_contact && self.engine_applied_index() >= snapshot_index;
        }
        Self::stale_read_ready_decision(has_leader, self.engine_applied_index(), commit)
    }

    /// The pure decision behind [`stale_read_ready`](Self::stale_read_ready),
    /// extracted so its truth table is directly unit-testable without
    /// constructing a `RaftKvNode`/`RaftCore` at all. See that method's doc
    /// for what each input means and why both must hold. Takes no `&self` —
    /// a plain associated function over exactly the three facts the gate
    /// reads: whether the replica currently knows a leader, how far its own
    /// engine has applied, and the core's committed index.
    fn stale_read_ready_decision(
        has_leader: bool,
        engine_applied_index: u64,
        commit_index: u64,
    ) -> bool {
        has_leader && engine_applied_index >= commit_index
    }

    /// An **eventually-consistent** read of `key` from this replica's own
    /// engine (ADR 0055): no ReadIndex barrier, no leadership requirement,
    /// no wait. The caller gates it on
    /// [`stale_read_ready`](Self::stale_read_ready) first.
    ///
    /// The two `None`s are disambiguated exactly as
    /// [`linearizable_get_served`](Self::linearizable_get_served) does, and
    /// for the identical reason (the ADR 0033 read-path fix): the **outer**
    /// `Option` is "was this read served at all" — `None` means the engine
    /// refused the read, which a caller must never report to a client as
    /// absence — and the **inner** one is the served answer (`Some(None)` =
    /// the key is genuinely absent).
    ///
    /// A key covered by an **unresolved intent** (ADR 0018 §2) reads as its
    /// **last committed value** (the MVCC version one below the intent's own),
    /// rather than as absent the way [`local_get`](Self::local_get)'s raw
    /// peek reports it, and without the anchor-tablet round trip a
    /// linearizable read pays to decide the intent. That value is a state
    /// this tablet genuinely had, and the covering transaction has not
    /// committed as far as this replica knows — so returning it is staleness
    /// and nothing more. Reporting the key as absent would instead fabricate
    /// a deletion that never happened, which the eventual contract does not
    /// license.
    pub async fn stale_get_served(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
        let physical = self.scope.physical(key);
        let Ok(found) = self.storage.get(&physical).await else {
            return None;
        };
        match found {
            Some(vv) => Some(self.stale_value(&physical, vv).await),
            None => Some(None),
        }
    }

    /// An **eventually-consistent** range scan of the base scope over
    /// `[start, end)` (ADR 0055) — [`local_scan`](Self::local_scan)'s range,
    /// bounds and ordering contract exactly (`end == None` is unbounded
    /// above but still bounded to *this* scope), resolving each row the way
    /// [`stale_get_served`](Self::stale_get_served) resolves a point read.
    ///
    /// The one difference from `local_scan` that matters: a row under an
    /// unresolved intent contributes its **last committed value** instead of
    /// being dropped. Dropping it is right for `local_scan`'s admin/debug
    /// callers and wrong here — a client-visible scan that silently omits an
    /// item which exists is a fabricated deletion, not staleness.
    ///
    /// # Errors
    ///
    /// The engine's scan error, **propagated, never an empty page** (issue
    /// #1419): to a client an empty page is a fabricated deletion, so the
    /// serving edge must refuse or fail the read instead.
    pub async fn stale_scan(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        self.stale_scan_ordered(start, end, limit, false, None)
            .await
    }

    /// [`stale_scan`](Self::stale_scan)'s **descending** dual — the eventual
    /// counterpart of [`local_scan_rev`](Self::local_scan_rev), serving a
    /// `ConsistentRead: false` `Query` with `ScanIndexForward: false`.
    ///
    /// # Errors
    ///
    /// As [`stale_scan`](Self::stale_scan).
    pub async fn stale_scan_rev(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        self.stale_scan_ordered(start, end, limit, true, None).await
    }

    /// Shared body of the two above — the eventual twin of
    /// [`local_scan_ordered`](Self::local_scan_ordered): same rows
    /// ([`raw_base_rows`](Self::raw_base_rows)), same `reverse`/`limit` tail
    /// ([`order_and_limit`](Self::order_and_limit)), different envelope
    /// resolution.
    async fn stale_scan_ordered(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        if let Some(m) = max_bytes
            && let Some(rows) = self
                .scan_capped(CappedScanMode::BaseStale, start, end, limit, reverse, m)
                .await?
        {
            return Ok(rows);
        }
        let raw = self.raw_base_rows(start, end).await?;
        let pairs = self.stale_scan_rows(raw).await;
        Ok(Self::order_and_limit(pairs, limit, reverse))
    }

    /// [`resolve_scan_rows`](Self::resolve_scan_rows)'s eventual counterpart
    /// (ADR 0055): drop this crate's internal txn-record marker keys exactly
    /// as that one does, then resolve each remaining row with
    /// [`stale_value`](Self::stale_value) — so an intent-covered row keeps
    /// its last committed value instead of vanishing from the page.
    /// Resolution runs **before** the caller's `limit`, mirroring
    /// `local_scan_ordered`'s own ordering, so an internal marker key never
    /// consumes one of the caller's requested slots.
    async fn stale_scan_rows(
        &self,
        rows: Vec<(Vec<u8>, animus_storage::VersionedValue)>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        let mut out = Vec::with_capacity(rows.len());
        for (key, vv) in rows {
            if txn::is_internal_key(&key) {
                continue;
            }
            let physical = self.scope.physical(&key);
            if let Some(v) = self.stale_value(&physical, vv).await {
                out.push((key, v));
            }
        }
        out
    }

    /// Resolve one stored envelope for an eventually-consistent read (ADR
    /// 0055) — the shared body of [`stale_get_served`](Self::stale_get_served)
    /// and [`stale_scan_rows`](Self::stale_scan_rows). Pure local engine
    /// work: a committed envelope *is* the value; an unresolved intent falls
    /// back one MVCC version to the key's last committed value (see
    /// [`prior_committed`](Self::prior_committed)).
    async fn stale_value(
        &self,
        physical_key: &[u8],
        vv: animus_storage::VersionedValue,
    ) -> Option<Vec<u8>> {
        match txn::decode_envelope(&vv.value) {
            txn::Envelope::Committed(v) => Some(v),
            txn::Envelope::Intent { prior, .. } => {
                self.prior_committed(physical_key, vv.version, &prior).await
            }
        }
    }

    /// Read one key of a **non-base row-kind scope** (ADR 0041 §3) — an LSI
    /// row, a footprint, or a change-log record.
    ///
    /// Deliberately simpler than [`local_get`](Self::local_get): those scopes
    /// only ever hold **committed** values, so there is no intent to resolve.
    /// Only [`KvCommand::KindBatch`] writes them, and it always commits
    /// outright; `TxnStage` stages intents solely on keys a client named, which
    /// are base-kind keys by construction. A non-committed envelope here would
    /// mean that invariant had broken, so it reads as absent rather than being
    /// silently unwrapped.
    ///
    /// An unknown `kind` reads as absent.
    pub async fn local_get_kind(&self, kind: u8, key: &[u8]) -> Option<Vec<u8>> {
        let scope = self.kind_scopes.get(kind as usize)?;
        let vv = self
            .storage
            .get(&scope.physical(key))
            .await
            .ok()
            .flatten()?;
        match txn::decode_envelope(&vv.value) {
            txn::Envelope::Committed(v) => Some(v),
            txn::Envelope::Intent { .. } => None,
        }
    }

    /// Scan a **non-base row-kind scope** (ADR 0041 §3) over `[start, end)`,
    /// in key order, returning committed values only.
    ///
    /// The read primitive behind an LSI `Query`/`Scan` (the `KIND_LSI`
    /// scope) and the GSI drain's sweep of pending change records
    /// (`KIND_CHANGE`, whose keys are HLC-suffixed, so key order *is* commit
    /// order). `end == None` is **unbounded above** — scan to the end of
    /// this scope's own keyspace — mirroring
    /// [`local_scan`](Self::local_scan)'s identical unbounded-above handling
    /// for the base scope: a table-wide LSI `Scan`'s tail tablet has no
    /// finite byte string that could bound it in general (an LSI row's
    /// trailing base-sort-key segment has no length limit), so the bound is
    /// derived internally from this kind scope's own physical prefix
    /// (`StorageScope::physical_bounds`) rather than trusted to a caller.
    ///
    /// An unknown `kind` scans as empty.
    ///
    /// `limit` is a **per-tablet cap, not pushdown** — `StorageEngine::scan`
    /// has no limit parameter of its own, so this still reads the whole
    /// `[start, end)` sub-range off the engine; the win is a smaller wire
    /// payload and less coordinator-side memory for a caller that only
    /// wants a bounded prefix (`ClientCtx::cp_scan_kind_table`'s per-tablet
    /// fan-out, ADR 0041 §5), never reduced engine I/O. Applied **after**
    /// the intent filter below (mirroring [`local_scan`](Self::local_scan)'s
    /// identical ordering), so a still-`Pending` row interleaved in the
    /// requested range never silently consumes one of the caller's
    /// requested slots.
    ///
    /// **Degraded on a scan error:** an engine error reads as an empty
    /// range (tests, the TTL reaper's per-tick scan, where "nothing this
    /// tick" is the right degraded answer). A client-visible read uses
    /// [`try_local_scan_kind`](Self::try_local_scan_kind) (issue #1419).
    pub async fn local_scan_kind(
        &self,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.try_local_scan_kind(kind, start, end, limit)
            .await
            .unwrap_or_default()
    }

    /// [`local_scan_kind`](Self::local_scan_kind) with the engine's scan
    /// error **propagated**, never read as an empty range (issue #1419).
    ///
    /// # Errors
    ///
    /// The engine's own scan error.
    pub async fn try_local_scan_kind(
        &self,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        self.local_scan_kind_ordered(kind, start, end, limit, false, None)
            .await
    }

    /// [`local_scan_kind`](Self::local_scan_kind)'s **descending** dual — the
    /// kind-scoped counterpart of [`local_scan_rev`](Self::local_scan_rev),
    /// serving an LSI `Query` with `ScanIndexForward: false`.
    pub async fn local_scan_kind_rev(
        &self,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.try_local_scan_kind_rev(kind, start, end, limit)
            .await
            .unwrap_or_default()
    }

    /// [`local_scan_kind_rev`](Self::local_scan_kind_rev) with the engine's
    /// scan error propagated (issue #1419).
    ///
    /// # Errors
    ///
    /// The engine's own scan error.
    pub async fn try_local_scan_kind_rev(
        &self,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        self.local_scan_kind_ordered(kind, start, end, limit, true, None)
            .await
    }

    /// Shared body of the two above; `reverse` picks which end of the ordered
    /// range `limit` keeps and the order rows are returned in.
    async fn local_scan_kind_ordered(
        &self,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        let Some(scope) = self.kind_scopes.get(kind as usize) else {
            return Ok(Vec::new());
        };
        if let Some(m) = max_bytes
            && let Some(rows) = self
                .scan_capped(CappedScanMode::Kind(kind), start, end, limit, reverse, m)
                .await?
        {
            return Ok(rows);
        }
        let raw: Vec<(Vec<u8>, animus_storage::VersionedValue)> = match end {
            Some(e) => {
                self.storage
                    .scan(&scope.physical(start), &scope.physical(e))
                    .await?
            }
            None => match scope.physical_bounds().1 {
                Some(physical_end) => {
                    self.storage
                        .scan(&scope.physical(start), &physical_end)
                        .await?
                }
                // Only `StorageScope::whole()` (no real prefix) — not a real
                // tablet's kind scope, which always has a non-`0xFF`-ending
                // prefix (the scope selector byte itself) and so always
                // yields a finite `physical_bounds` upper bound. Mirrors
                // `pending_changes_key_order`'s identical fallback.
                None => Vec::new(),
            },
        };
        let mut pairs: Vec<(Vec<u8>, Vec<u8>)> = raw
            .into_iter()
            .filter_map(|(k, vv)| {
                let logical = scope.strip_in_range(&k)?.to_vec();
                // Internal rows (txn records, resolved markers) are never
                // user data, and a marker's value is not an envelope: this
                // scan feeds backup/export capture of `KIND_BASE`.
                if kind == KIND_BASE && txn::is_internal_key(&logical) {
                    return None;
                }
                match txn::decode_envelope(&vv.value) {
                    txn::Envelope::Committed(v) => Some((logical, v)),
                    txn::Envelope::Intent { .. } => None,
                }
            })
            .collect();
        if reverse {
            if let Some(n) = limit
                && pairs.len() > n
            {
                pairs.drain(..pairs.len() - n);
            }
            pairs.reverse();
        } else if let Some(n) = limit {
            pairs.truncate(n);
        }
        Ok(pairs)
    }

    /// This tablet's own current engine watermark — the highest committed
    /// MVCC version this replica's engine holds, or `0` if empty
    /// (`StorageEngine::latest_version`). A cheap, synchronous, purely local
    /// read: no barrier, no leadership requirement.
    ///
    /// The on-demand backup capture driver's own snapshot-pin primitive
    /// (`animusd`, ADR 0059 §4): pinned **once**, at a tablet's own capture
    /// start, and never re-derived on a later tick or across a leader
    /// change — every subsequent
    /// [`local_scan_kind_snapshot`](Self::local_scan_kind_snapshot) call for
    /// that capture replays the identical `version_ceiling`, which is what
    /// makes a retried chunk (a crash between a store `put` and its own
    /// cursor-advance commit) re-derive byte-identical content rather than a
    /// fresh, wider slice a re-pinned watermark would produce.
    #[must_use]
    pub fn engine_latest_version(&self) -> u64 {
        self.storage.latest_version()
    }

    /// Pin `version` on this replica's own engine against compaction GC until
    /// the returned guard drops ([`StorageEngine::hold_version`]; issue #1206).
    /// Every reader of history older than the engine's time-based grace
    /// (`read_at`/`scan_at` below, and the backup capture driver, which keeps
    /// one across all of a tablet's ticks) takes this at its read/cut version.
    pub fn hold_version(&self, version: u64) -> animus_storage::VersionHold {
        self.storage.hold_version(version)
    }

    /// A **snapshot-pinned**, intent-resolved sweep of a kind scope, chunked
    /// via a caller-supplied resumable cursor (ADR 0059 §4/§5) — the
    /// on-demand backup capture driver's core read primitive (`animusd`, a
    /// later PR).
    ///
    /// Unlike [`local_scan_kind`](Self::local_scan_kind) (always "latest"),
    /// every row is read **as of `version_ceiling`**
    /// (`StorageEngine::scan_at`, the same snapshot primitive
    /// [`scan_at`](Self::scan_at) reads a live transaction against) — a
    /// fixed watermark the caller pins once at capture start
    /// ([`engine_latest_version`](Self::engine_latest_version)) and replays
    /// on every later tick, so a capture spanning many ticks — and, across a
    /// leader change, many different replicas — always resolves the
    /// identical row set (every correctly-caught-up replica applies the
    /// same Raft log in the same order, so "state as of version V" is the
    /// same logical snapshot everywhere). Unlike the whole-tablet
    /// snapshot-transfer primitive this crate builds for split-build
    /// (ADR 0050's `engine_image`), every value is resolved through the
    /// ordinary intent-resolution discipline
    /// ([`resolve_once_step`](Self::resolve_once_step) — the same
    /// non-blocking, silently-omit-a-still-`Pending`-row behavior
    /// [`resolve_scan_rows`](Self::resolve_scan_rows) already gives every
    /// ordinary scan) rather than copied as a raw envelope-tagged byte
    /// string: ADR 0059 §5's "a backup holds only committed values, never a
    /// raw intent envelope" rule, satisfied by construction here rather than
    /// by a caller-side filter.
    ///
    /// Returns up to `limit` `(logical_key, value, version)` triples
    /// starting at `start` (inclusive), plus a resumable cursor:
    /// `Some(next_start)` when more rows remain past what was returned (pass
    /// it back as the next call's own `start`), `None` once this kind
    /// scope's own physical end is reached. An unknown `kind` scans as
    /// empty, mirroring `local_scan_kind`.
    ///
    /// **Cost model, matching [`local_scan_kind`](Self::local_scan_kind)/
    /// `animusd`'s TTL-reaper `local_scan_kind_capped` (the identical
    /// trade-off, `animusd/CLAUDE.md`'s `ttl_reaper.rs` entry)**: `limit`
    /// bounds the *returned* rows, not engine I/O — this still reads the
    /// whole `[start, end)` sub-range at `version_ceiling` off the engine
    /// per call, so a caller sweeping a large scope to completion in small
    /// chunks pays a re-scan of the remaining range on every chunk. A known,
    /// documented follow-up optimization (the split-build driver's own
    /// "three full engine scans... the named next win" precedent,
    /// `animusd/CLAUDE.md`), not a correctness gap.
    pub async fn local_scan_kind_snapshot(
        &self,
        kind: u8,
        start: &[u8],
        version_ceiling: u64,
        limit: usize,
    ) -> (Vec<(Vec<u8>, Vec<u8>, u64)>, Option<Vec<u8>>) {
        let Some(scope) = self.kind_scopes.get(kind as usize) else {
            return (Vec::new(), None);
        };
        let Some(physical_end) = scope.physical_bounds().1 else {
            return (Vec::new(), None);
        };
        // Per-call pin; the capture driver additionally holds `version_ceiling`
        // across ticks (issue #1206), this covers any other caller.
        let _hold = self.storage.hold_version(version_ceiling);
        let raw: Vec<(Vec<u8>, animus_storage::VersionedValue)> = self
            .storage
            .scan_at(&scope.physical(start), &physical_end, version_ceiling)
            .await
            .ok()
            .into_iter()
            .flatten()
            .collect();
        let mut out = Vec::new();
        let mut next = None;
        for (physical_key, vv) in raw {
            let Some(logical) = scope.strip_in_range(&physical_key) else {
                continue;
            };
            // A transaction-record marker key (`txn::is_record_key`) is
            // this crate's own internal bookkeeping, never user data —
            // `resolve_scan_rows` drops it for the identical reason on
            // every ordinary scan. Checked here, before the `limit` gate,
            // so a marker interleaved in the range never silently consumes
            // one of the caller's requested chunk slots.
            if txn::is_internal_key(logical) {
                continue;
            }
            if out.len() >= limit {
                next = Some(logical.to_vec());
                break;
            }
            let logical = logical.to_vec();
            let version = vv.version;
            if let ResolveStep::Value(Some(v)) =
                self.resolve_once_step(&physical_key, vv, None).await
            {
                out.push((logical, v, version));
            }
        }
        (out, next)
    }

    /// This tablet's own consumer-cursor watermark for `consumer` (ADR
    /// 0042/0043, `KIND_CURSOR` — see [`cursor`]'s module doc), keyed by this
    /// group's own *current* [`scope_range`](Self::scope_range) start. A
    /// **local**, non-linearizable read: the change-consumer loop that reads
    /// this is leader-gated and best-effort, like every other in-process
    /// cursor/reconciler read in this crate. `None` means either "no row for
    /// this tag on this exact tablet lineage" or "the stored bytes failed to
    /// decode" (a defensive read — this crate never writes anything else
    /// there); the ADR 0042 §7 "expected tag with no row ⇒ `W = 0`, no trim"
    /// convention is the caller's to apply.
    pub async fn cursor_watermark(&self, consumer: &str) -> Option<HlcTimestamp> {
        let key = cursor::cursor_key(&self.scope_range().start, consumer);
        let raw = self.local_get_kind(KIND_CURSOR, &key).await?;
        cursor::decode_watermark(&raw)
    }

    /// Every cursor row currently visible in this tablet's own `KIND_CURSOR`
    /// scope, as `(tag, watermark)` pairs. `cursor_min_watermark`'s
    /// min-over-rows rule (ADR 0042 §7) tolerates more than one row per tag
    /// showing up here — historically the shape a merge survivor's widened
    /// scope could produce (one row per absorbed tablet's own lineage, still
    /// physically present on the shared engine, since `StorageScope::
    /// with_kind` shares one live `KeyRange` across every kind, so widening
    /// exposed rows a sibling wrote while it was its own tablet). Tablet
    /// merge no longer exists (ADR 0044, tablets are split-only), so a
    /// tablet's own scope only ever narrows now — the scenario that produced
    /// more than one row per tag doesn't structurally arise under split
    /// alone. `cursor_min_watermark`'s multi-row tolerance is kept anyway
    /// (defensive, unproven-unreachable rather than proven-dead); see
    /// [`cursor_min_watermark`](Self::cursor_min_watermark). A row whose raw
    /// bytes fail to decode is dropped rather than surfaced, mirroring
    /// [`cursor_watermark`](Self::cursor_watermark)'s own defensive read.
    pub async fn cursor_rows(&self) -> Vec<(String, HlcTimestamp)> {
        self.cursor_rows_with_token()
            .await
            .into_iter()
            .map(|(_, tag, ts)| (tag, ts))
            .collect()
    }

    /// As [`cursor_rows`](Self::cursor_rows), but keeping the **range-start**
    /// each row's own key names alongside its tag (issue #355: a cursor
    /// key's leading bytes are now the writing tablet's own live
    /// `range.start`, embedded verbatim rather than truncated to a fixed
    /// token — see [`cursor::cursor_key`]'s own doc). `cursor_rows` drops it
    /// (none of its own callers need it). Its original caller — the ADR
    /// 0042 §7 trim janitor's merge-residue cleanup (`animusd::index_drain`),
    /// which told "this tablet's own row" from "a still-physically-present
    /// absorbed sibling's row" — no longer exists: tablet merge was removed
    /// entirely (ADR 0044). This method currently has **no production
    /// caller**; kept in case a future consumer needs the same
    /// row-provenance disambiguation.
    pub async fn cursor_rows_with_token(&self) -> Vec<(Vec<u8>, String, HlcTimestamp)> {
        let scope = &self.kind_scopes[KIND_CURSOR as usize];
        let (start, end) = scope.physical_bounds();
        let Some(end) = end else {
            return Vec::new(); // only `StorageScope::whole()`; no real tablet
        };
        self.storage
            .scan(&start, &end)
            .await
            .ok()
            .into_iter()
            .flatten()
            .filter_map(|(k, vv)| {
                let logical = scope.strip_in_range(&k)?;
                let (range_start, tag) = cursor::parse_cursor_key(logical)?;
                let ts = match txn::decode_envelope(&vv.value) {
                    txn::Envelope::Committed(v) => cursor::decode_watermark(&v)?,
                    txn::Envelope::Intent { .. } => return None,
                };
                Some((range_start.to_vec(), tag.to_string(), ts))
            })
            .collect()
    }

    /// The ADR 0042 §7 **min-over-rows** watermark for `consumer`: the
    /// minimum watermark among every `KIND_CURSOR` row tagged `consumer` in
    /// this tablet's own scope (historically, possibly a merge survivor's
    /// widened scope — tablets are split-only now, ADR 0044), or `None` if
    /// no such row exists at all — the "expected tag with no row ⇒ `W = 0`,
    /// no trim"
    /// case, deliberately returned as `None` rather than a zero timestamp so
    /// a caller conflating "never copied anything" with "copied everything
    /// up to the epoch" is a compile-time-visible `Option`, not a silent
    /// wrong answer.
    pub async fn cursor_min_watermark(&self, consumer: &str) -> Option<HlcTimestamp> {
        self.cursor_rows()
            .await
            .into_iter()
            .filter(|(tag, _)| tag == consumer)
            .map(|(_, ts)| ts)
            .min()
    }

    /// A **linearizable** range scan of a non-base row-kind scope (ADR 0041
    /// §3) via ReadIndex — the read-barrier dual of
    /// [`local_scan_kind`](Self::local_scan_kind), and the read primitive
    /// behind an LSI `Query`/`Scan` (the `KIND_LSI` scope). Same barrier +
    /// ceiling drive as [`linearizable_scan`](Self::linearizable_scan): only
    /// the confirmed leader serves it, so a deposed leader returns `None`
    /// rather than a stale/partial range. `end == None` is unbounded above —
    /// see [`local_scan_kind`](Self::local_scan_kind)'s doc.
    ///
    /// A non-base scope only ever holds **committed** values (see
    /// [`local_scan_kind`](Self::local_scan_kind)'s doc — only
    /// [`KvCommand::KindBatch`] writes them, and it always commits outright),
    /// so there is no intent to resolve here, unlike
    /// [`linearizable_scan`](Self::linearizable_scan)'s base-scope reads.
    ///
    /// `limit` is threaded straight to [`local_scan_kind`](Self::local_scan_kind)
    /// — see that method's doc for why this is a **per-tablet cap, not
    /// pushdown**.
    /// [`linearizable_scan_kind`](Self::linearizable_scan_kind)'s **descending**
    /// dual: same barrier, same whole-span `ts_cache` bump, highest rows first.
    pub async fn linearizable_scan_kind_rev(
        &self,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        if !self.read_barrier().await {
            return None;
        }
        let ts = self.read_serve_ts().await?;
        let rows = self
            .try_local_scan_kind_rev(kind, start, end, limit)
            .await
            .ok()?;
        self.ts_cache.lock().expect("ts cache poisoned").bump(
            start.to_vec(),
            end.map(<[u8]>::to_vec),
            ts,
        );
        Some(rows)
    }

    pub async fn linearizable_scan_kind(
        &self,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        if !self.read_barrier().await {
            return None;
        }
        let ts = self.read_serve_ts().await?;
        let rows = self
            .try_local_scan_kind(kind, start, end, limit)
            .await
            .ok()?;
        // Bump the *whole requested span*, mirroring `linearizable_scan`'s
        // identical reasoning — a future write anywhere in `[start, end)` is
        // pushed above this read regardless of how many rows it returned.
        self.ts_cache.lock().expect("ts cache poisoned").bump(
            start.to_vec(),
            end.map(<[u8]>::to_vec),
            ts,
        );
        Some(rows)
    }

    /// Every pending change-log record this tablet holds, in **physical key
    /// order** — `(record key, encoded record)`.
    ///
    /// A whole-`KIND_CHANGE`-scope sweep, bounded by this tablet's own scope
    /// (`physical_bounds`, never `entries()` — a node's tablets share one
    /// engine, so a whole-engine scan would read every co-resident tablet's
    /// data too). Deliberately a named, purpose-built method rather than an
    /// unbounded variant of [`local_scan_kind`](Self::local_scan_kind): this is
    /// the one caller that legitimately wants the whole scope, and keeping the
    /// general API bounded stops an accidental full-tablet read being a typo
    /// away.
    ///
    /// **This is NOT commit order.** A record's physical key is `token ||
    /// escape(pk) || packed_hlc || ordinal` (see [`KvCommand::KindBatch`]'s
    /// `change_log`, and `materialize_derived`'s own doc for the trailing
    /// `hlc`/`ordinal` pair) — the token leads, so this scan is grouped by
    /// partition first and by commit HLC only within one partition. Across
    /// partitions the order is whatever the hash ring put them in, not commit
    /// order (ADR 0043 §A3 step 1 says this explicitly: "key order is
    /// token-then-pk-then-HLC, not global commit order"). A caller that needs
    /// HLC/commit order — a seal, a hot read, anything feeding a
    /// `GetRecords`-shaped consumer — must sort explicitly by the trailing
    /// `(packed_hlc, ordinal)` pair, exactly as `seal_now`/`hot_read`
    /// (`animusd::index_drain`) already do; don't rely on this method's own
    /// return order for that.
    ///
    /// # Errors
    ///
    /// The engine's own scan error, **propagated, never read as "no
    /// records"** (issue #1419). An empty `Ok` means the log is genuinely
    /// empty; every consumer that seals, trims, disables or advances a
    /// watermark from this view must treat an `Err` as "unknown" and skip or
    /// retry its tick, or a transient read failure would let it act on a
    /// false empty log and lose or skip acked change records.
    pub async fn pending_changes_key_order(
        &self,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        let scope = &self.kind_scopes[KIND_CHANGE as usize];
        let (start, end) = scope.physical_bounds();
        let Some(end) = end else {
            return Ok(Vec::new()); // only `StorageScope::whole()`; no real tablet
        };
        Ok(self
            .storage
            .scan(&start, &end)
            .await?
            .into_iter()
            .filter_map(|(k, vv)| {
                let logical = scope.strip_in_range(&k)?.to_vec();
                match txn::decode_envelope(&vv.value) {
                    txn::Envelope::Committed(v) => Some((logical, v)),
                    txn::Envelope::Intent { .. } => None,
                }
            })
            .collect())
    }

    /// The `(commit ts, ordinal)` of this group's own highest-committed
    /// `KIND_CHANGE` record (issue #859) — the cheap, O(1) replacement for
    /// decoding-and-sorting the whole [`pending_changes`](Self::pending_changes)
    /// tail just to find its own maximum. See
    /// [`hot_change_max`](Self::hot_change_max)'s field doc for why this is
    /// always exactly the value a full scan-and-sort would find, and never
    /// stale while this process is up. `None` means this tablet has never
    /// materialized a single `KIND_CHANGE` record.
    pub async fn hot_change_max(&self) -> Option<(HlcTimestamp, u32)> {
        *self.hot_change_max.lock().expect("hot change max poisoned")
    }

    /// A **linearizable** read of `key` via **ReadIndex** (ADR 0017): only the
    /// leader can serve it. Records `read_index = commit_index`, confirms it is
    /// still leader by a quorum of peers acking its current term (a read-barrier
    /// probe — no log entry, no wall clock), waits until its applied state reaches
    /// `read_index`, then reads the local engine. Returns `None` if this node is
    /// not (or stops being) the leader, or if confirmation times out — never a
    /// stale value: a deposed leader cannot collect a quorum ack (a newer leader
    /// requires a quorum at a higher term, which would reject the probe).
    pub async fn linearizable_get(&self, key: &[u8]) -> Option<Vec<u8>> {
        self.linearizable_get_served(key).await.flatten()
    }

    /// [`linearizable_get`](Self::linearizable_get) with the two `None` causes
    /// **disambiguated**: the outer `Option` is "was this read actually served"
    /// (`None` = the read barrier failed — not/no-longer the leader, or the
    /// quorum probe timed out — so nothing can be concluded about the key at
    /// all); the inner `Option` is the served answer (`Some(None)` = the key is
    /// genuinely absent). A caller that reports "absent" to a client **must**
    /// use this variant and treat the outer `None` as a retryable
    /// routing/leadership error, never as absence — collapsing the two (as the
    /// plain `linearizable_get` does for callers that only ever poll for a
    /// known-written value) turns a transient barrier failure into a false
    /// "key absent," indistinguishable from data loss from the outside (ADR
    /// 0033 read-path fix; the exact failure shape the root `CLAUDE.md`'s ADR
    /// 0029 read-barrier entry describes).
    pub async fn linearizable_get_served(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
        if !self.read_barrier().await {
            return None;
        }
        // ADR 0018 §2/PR2b: serve at the leader's current mint, ensure the
        // group's committed ceiling covers it (proposing/waiting for a fresh
        // one if not — see `ensure_ceiling_above`'s doc), then bump the
        // read-timestamp cache with the *actual* ts served, so a concurrent
        // or later write to this key is pushed above it.
        let ts = self.read_serve_ts().await?;
        // ADR 0018 §2/PR3: unlike `local_get`'s raw peek, a linearizable
        // read retries (bounded) a still-`Pending` intent rather than
        // reporting a false absence — see `read_resolved`'s doc.
        let physical = self.scope.physical(key);
        let value = self.read_resolved(&physical, None, None).await?;
        let (start, end) = ts_cache::point_span(key);
        self.ts_cache
            .lock()
            .expect("ts cache poisoned")
            .bump(start, end, ts);
        Some(value)
    }

    /// A **non-blocking, single-attempt** linearizable read of `key` (ADR
    /// 0018 §2/PR4) — same ReadIndex barrier + ceiling-drive as
    /// [`linearizable_get_served`](Self::linearizable_get_served), but
    /// makes exactly **one** resolution attempt instead of retrying a
    /// still-undecided intent for up to [`INTENT_WAIT_TIMEOUT`]. Lets a
    /// caller that can act on an unresolved intent itself (e.g. `animusd`'s
    /// `cp_get_local`, which can chase a foreign record down via a
    /// cross-tablet `TxnStatus` query) react immediately instead of paying
    /// the bounded internal wait first. `None` means the read barrier
    /// itself failed (not/no-longer the leader, or the probe timed out) —
    /// the same "not served" contract as
    /// [`linearizable_get_served`](Self::linearizable_get_served).
    pub async fn linearizable_get_served_fast(&self, key: &[u8]) -> Option<FastRead> {
        if !self.read_barrier().await {
            return None;
        }
        let ts = self.read_serve_ts().await?;
        let physical = self.scope.physical(key);
        let Some(vv) = self.storage.get(&physical).await.ok().flatten() else {
            let (start, end) = ts_cache::point_span(key);
            self.ts_cache
                .lock()
                .expect("ts cache poisoned")
                .bump(start, end, ts);
            return Some(FastRead::Value(None));
        };
        let step = self.resolve_once_step(&physical, vv, None).await;
        if let ResolveStep::Value(_) = &step {
            let (start, end) = ts_cache::point_span(key);
            self.ts_cache
                .lock()
                .expect("ts cache poisoned")
                .bump(start, end, ts);
        }
        Some(match step {
            ResolveStep::Value(v) => FastRead::Value(v),
            ResolveStep::Pending(info) => FastRead::Pending(info),
            ResolveStep::Foreign(info) => FastRead::Foreign(info),
        })
    }

    /// Resolve `key`'s currently-stored intent given an **externally
    /// determined** decision `status` (ADR 0018 §2/PR4) — the counterpart
    /// to [`linearizable_get_served_fast`](Self::linearizable_get_served_fast)'s
    /// `Foreign` outcome: a caller that routed a cross-tablet
    /// `ClientRequest::TxnStatus` query to the intent's actual record owner
    /// and got back a decided (or still-`Pending`) status feeds it back
    /// here to finish the read, without this tablet ever needing a local
    /// copy of the record. Re-reads the current value at `key` (in case it
    /// changed since the caller last observed it) and, only if it is
    /// **still** the identical intent (`txn_id` matches), applies
    /// [`resolve_decided`](Self::resolve_decided)'s logic; otherwise (already
    /// resolved locally, or overwritten by something newer) falls through to
    /// an ordinary [`resolve_once_step`](Self::resolve_once_step) so the
    /// caller still gets a correct answer for whatever is there *now*.
    ///
    /// `None` means "no key at all right now" is impossible to distinguish
    /// from "still can't resolve" in a single non-blocking shape here, so
    /// this mirrors [`ResolveStep`]'s own contract instead: returns
    /// `Some(None)` for a genuinely absent value, `Some(Some(v))` for a
    /// resolved value, and `None` if the status was `Pending` or the key
    /// vanished entirely underneath (caller retries).
    pub async fn resolve_intent_given_status(
        &self,
        key: &[u8],
        read_ts: Option<HlcTimestamp>,
        txn_id: &TxnId,
        status: txn::TxnDecisionStatus,
    ) -> Option<Option<Vec<u8>>> {
        let physical = self.scope.physical(key);
        let vv = self.storage.get(&physical).await.ok().flatten()?;
        match txn::decode_envelope(&vv.value) {
            txn::Envelope::Committed(v) => Some(Some(v)),
            txn::Envelope::Intent {
                txn_id: found,
                record_key,
                record_table,
                staged_value,
                prior,
                ..
            } if &found == txn_id => {
                // Built for parity with `resolve_once_step`'s own call —
                // unused here whenever `status` isn't `Pending` (the only
                // caller, `animusd`, only ever supplies an
                // already-decided status), but `resolve_decided` needs one
                // value of this shape regardless of which branch it takes.
                let pending = IntentInfo {
                    txn_id: found.clone(),
                    record_key,
                    record_table,
                    staged_value,
                    version: hlc::unpack(vv.version),
                };
                match self
                    .resolve_decided(&physical, vv.version, &prior, read_ts, &status, pending)
                    .await
                {
                    ResolveStep::Value(v) => Some(v),
                    ResolveStep::Pending(_) | ResolveStep::Foreign(_) => None,
                }
            }
            // No longer our intent (already resolved, or superseded) —
            // resolve whatever is actually there now instead.
            _ => match self.resolve_once_step(&physical, vv, read_ts).await {
                ResolveStep::Value(v) => Some(v),
                ResolveStep::Pending(_) | ResolveStep::Foreign(_) => None,
            },
        }
    }

    /// A **linearizable range scan** via ReadIndex (ADR 0017 / v1): the live
    /// `(key, value)` pairs with `start <= key < end`, sorted by key, up to
    /// `limit`. `end == None` is **unbounded above** — scan to the end of the
    /// keyspace (ADR 0023: a per-table tablet's engine holds the whole table, so a
    /// full-table scan has no finite upper bound). Same barrier as
    /// [`linearizable_get`](Self::linearizable_get) — only the confirmed leader
    /// serves it, so a deposed leader returns `None` rather than a stale/partial
    /// range. This is the CP read primitive the DynamoDB `Query`/`Scan`
    /// edge uses in place of the AP quorum scan.
    pub async fn linearizable_scan(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        if !self.read_barrier().await {
            return None;
        }
        let ts = self.read_serve_ts().await?;
        let rows = self.try_local_scan(start, end, limit).await.ok()?;
        // Bump the *whole requested span* (not just the rows a `limit`
        // happened to return): over-conservative, never wrong — a future
        // write anywhere in `[start, end)` is still pushed above this read,
        // exactly like a rotated-away `ts_cache` generation (see that
        // module's doc).
        self.ts_cache.lock().expect("ts cache poisoned").bump(
            start.to_vec(),
            end.map(<[u8]>::to_vec),
            ts,
        );
        Some(rows)
    }

    /// [`linearizable_scan`](Self::linearizable_scan)'s **descending** dual —
    /// the same ReadIndex barrier and the same read-timestamp-cache bump over
    /// the whole requested span, but `limit` keeps the *highest* rows and they
    /// come back highest-key-first. The CP read primitive behind a DynamoDB
    /// `Query` with `ScanIndexForward: false`.
    ///
    /// The `ts_cache` bump is deliberately identical to the ascending form's:
    /// it covers `[start, end)` entire, not the rows returned, so which end of
    /// the range a `limit` happened to keep cannot change what a later write
    /// has to be ordered above.
    pub async fn linearizable_scan_rev(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        if !self.read_barrier().await {
            return None;
        }
        let ts = self.read_serve_ts().await?;
        let rows = self.try_local_scan_rev(start, end, limit).await.ok()?;
        self.ts_cache.lock().expect("ts cache poisoned").bump(
            start.to_vec(),
            end.map(<[u8]>::to_vec),
            ts,
        );
        Some(rows)
    }

    /// This replica's live `(key, value)` pairs with `start <= key < end`, sorted
    /// by key, up to `limit`, from the **local engine** — *not* linearizable (no
    /// ReadIndex barrier), the scan counterpart of [`local_get`](Self::local_get).
    /// `end == None` is unbounded above, but still bounded to *this scope*'s own
    /// physical range via [`StorageScope::physical_bounds`] — see the body's
    /// comment for why an actual whole-engine scan there would be a real cost
    /// bug on a node hosting several tablets (ADR 0028). Used for admin/debug
    /// introspection and the auto-split key-materialization path, which only
    /// ever run on a replica inspecting its own state.
    ///
    /// **Degraded on a scan error:** an engine error reads as an empty
    /// range here (admin/debug and tests only). Anything a client or a
    /// destructive decision depends on uses
    /// [`try_local_scan`](Self::try_local_scan) (issue #1419).
    pub async fn local_scan(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.try_local_scan(start, end, limit)
            .await
            .unwrap_or_default()
    }

    /// [`local_scan`](Self::local_scan) with the engine's scan error
    /// **propagated**, never read as an empty range (issue #1419). The
    /// linearizable scans serve through this.
    ///
    /// # Errors
    ///
    /// The engine's own scan error.
    pub async fn try_local_scan(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        self.local_scan_ordered(start, end, limit, false, None)
            .await
    }

    /// [`local_scan`](Self::local_scan)'s **descending** dual: the same range,
    /// but `limit` keeps the *last* rows rather than the first, and the result
    /// is returned highest-key-first. Serves a DynamoDB `Query` with
    /// `ScanIndexForward: false`.
    ///
    /// This costs no more than the ascending form: `local_scan_ordered` pushes
    /// the *range* into the engine and the engine returns the whole of it
    /// key-ordered (`StorageEngine::scan` takes no limit) — `limit` has always
    /// been a post-read take. Taking from the tail is therefore the same work
    /// as taking from the head, and — the point of doing it here rather than in
    /// the edge — it is what keeps a descending page's *network* payload
    /// bounded by `limit` when the read is forwarded to another node.
    ///
    /// Degraded on a scan error exactly like [`local_scan`](Self::local_scan);
    /// [`try_local_scan_rev`](Self::try_local_scan_rev) propagates it.
    pub async fn local_scan_rev(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        self.try_local_scan_rev(start, end, limit)
            .await
            .unwrap_or_default()
    }

    /// [`local_scan_rev`](Self::local_scan_rev) with the engine's scan error
    /// propagated (issue #1419).
    ///
    /// # Errors
    ///
    /// The engine's own scan error.
    pub async fn try_local_scan_rev(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        self.local_scan_ordered(start, end, limit, true, None).await
    }

    /// The shared body of [`local_scan`](Self::local_scan) and
    /// [`local_scan_rev`](Self::local_scan_rev); `reverse` picks which end of
    /// the ordered range `limit` keeps and which order rows come back in.
    async fn local_scan_ordered(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: Option<usize>,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        if let Some(m) = max_bytes
            && let Some(rows) = self
                .scan_capped(CappedScanMode::Base, start, end, limit, reverse, m)
                .await?
        {
            return Ok(rows);
        }
        let raw = self.raw_base_rows(start, end).await?;
        // ADR 0018 §2/PR3: filter out this crate's internal txn-record
        // marker keys and resolve every remaining row's value envelope
        // (`resolve_scan_rows`'s doc) — applied *before* `limit` so an
        // internal marker key or a still-`Pending` row interleaved in the
        // requested range never silently consumes one of the caller's
        // requested slots.
        let pairs = self.resolve_scan_rows(raw, None).await;
        Ok(Self::order_and_limit(pairs, limit, reverse))
    }

    /// **Byte-capped scan** (D-6, `docs/resource-bounds.md` finding 4.3): the
    /// rows of `[start, end)` of the base scope (or of kind scope `kind`) in
    /// walk order (descending when `reverse`), reading the engine in windows
    /// ([`ScanWindows`]) and **stopping once `limit` rows are collected or the
    /// collected key+value bytes exceed `max_bytes`** (the row that crosses the
    /// cap is included, so a scan always makes progress). A scan that stopped
    /// on the byte cap is recognisable by its total: key+value bytes
    /// `> max_bytes`; a caller that sees that must treat the range as **not
    /// exhausted** and resume after the last returned key. Peak memory is the
    /// result (`max_bytes` plus one row) plus one engine window.
    ///
    /// `Ok(None)` means the scope has no finite physical upper bound to walk
    /// (only the un-prefixed `StorageScope::whole()`); the caller falls back
    /// to the uncapped path.
    async fn scan_capped(
        &self,
        mode: CappedScanMode,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: usize,
    ) -> Result<Option<Vec<(Vec<u8>, Vec<u8>)>>, animus_storage::StorageError> {
        let scope = match mode {
            CappedScanMode::Base | CappedScanMode::BaseStale => &self.scope,
            CappedScanMode::Kind(kind) => match self.kind_scopes.get(kind as usize) {
                Some(s) => s,
                None => return Ok(Some(Vec::new())),
            },
        };
        let physical_end = match end {
            Some(e) => Some(scope.physical(e)),
            None => scope.physical_bounds().1,
        };
        let Some(physical_end) = physical_end else {
            return Ok(None);
        };
        let mut out: Vec<(Vec<u8>, Vec<u8>)> = Vec::new();
        if limit == Some(0) {
            return Ok(Some(out));
        }
        let mut bytes = 0usize;
        let mut windows = ScanWindows::new(scope.physical(start), physical_end, reverse);
        while let Some(raw) = windows.next(&self.storage).await? {
            let rows: Vec<(Vec<u8>, animus_storage::VersionedValue)> = raw
                .into_iter()
                .filter_map(|(k, vv)| Some((scope.strip_in_range(&k)?.to_vec(), vv)))
                .collect();
            let pairs: Vec<(Vec<u8>, Vec<u8>)> = match mode {
                CappedScanMode::Base => self.resolve_scan_rows(rows, None).await,
                CappedScanMode::BaseStale => self.stale_scan_rows(rows).await,
                CappedScanMode::Kind(kind) => rows
                    .into_iter()
                    .filter_map(|(logical, vv)| {
                        if kind == KIND_BASE && txn::is_internal_key(&logical) {
                            return None;
                        }
                        match txn::decode_envelope(&vv.value) {
                            txn::Envelope::Committed(v) => Some((logical, v)),
                            txn::Envelope::Intent { .. } => None,
                        }
                    })
                    .collect(),
            };
            // `resolve_scan_rows` keeps the window's own order, which for a
            // reverse walk is already descending (`ScanWindows::next`).
            for (k, v) in pairs {
                bytes = bytes.saturating_add(k.len() + v.len());
                out.push((k, v));
                if limit.is_some_and(|n| out.len() >= n) || bytes > max_bytes {
                    return Ok(Some(out));
                }
            }
        }
        Ok(Some(out))
    }

    /// [`linearizable_scan`](Self::linearizable_scan) /
    /// [`linearizable_scan_rev`](Self::linearizable_scan_rev) with the
    /// serving-side byte cap of [`scan_capped`](Self::scan_capped): the
    /// replica never reads or ships more than about `max_bytes` of rows.
    /// Same ReadIndex barrier and whole-span read-timestamp bump.
    pub async fn linearizable_scan_capped(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: usize,
    ) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        if !self.read_barrier().await {
            return None;
        }
        let ts = self.read_serve_ts().await?;
        let rows = self
            .local_scan_ordered(start, end, limit, reverse, Some(max_bytes))
            .await
            .ok()?;
        self.ts_cache.lock().expect("ts cache poisoned").bump(
            start.to_vec(),
            end.map(<[u8]>::to_vec),
            ts,
        );
        Some(rows)
    }

    /// [`stale_scan`](Self::stale_scan) / [`stale_scan_rev`](Self::stale_scan_rev)
    /// with the byte cap of [`scan_capped`](Self::scan_capped).
    ///
    /// # Errors
    ///
    /// As [`stale_scan`](Self::stale_scan).
    pub async fn stale_scan_capped(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        self.stale_scan_ordered(start, end, limit, reverse, Some(max_bytes))
            .await
    }

    /// [`linearizable_scan_kind`](Self::linearizable_scan_kind) /
    /// [`linearizable_scan_kind_rev`](Self::linearizable_scan_kind_rev) with
    /// the byte cap of [`scan_capped`](Self::scan_capped).
    pub async fn linearizable_scan_kind_capped(
        &self,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: usize,
    ) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        if !self.read_barrier().await {
            return None;
        }
        let ts = self.read_serve_ts().await?;
        let rows = self
            .local_scan_kind_ordered(kind, start, end, limit, reverse, Some(max_bytes))
            .await
            .ok()?;
        self.ts_cache.lock().expect("ts cache poisoned").bump(
            start.to_vec(),
            end.map(<[u8]>::to_vec),
            ts,
        );
        Some(rows)
    }

    /// The eventual (no-barrier) kind scan with the byte cap of
    /// [`scan_capped`](Self::scan_capped): plain
    /// [`try_local_scan_kind`](Self::try_local_scan_kind) semantics.
    ///
    /// # Errors
    ///
    /// The engine's own scan error.
    pub async fn try_local_scan_kind_capped(
        &self,
        kind: u8,
        start: &[u8],
        end: Option<&[u8]>,
        limit: Option<usize>,
        reverse: bool,
        max_bytes: usize,
    ) -> Result<Vec<(Vec<u8>, Vec<u8>)>, animus_storage::StorageError> {
        self.local_scan_kind_ordered(kind, start, end, limit, reverse, Some(max_bytes))
            .await
    }

    /// The raw, still-enveloped `(logical key, versioned value)` rows of this
    /// group's **base** scope over `[start, end)`, in key order — the shared
    /// engine half of [`local_scan_ordered`](Self::local_scan_ordered) and
    /// its ADR 0055 eventually-consistent twin
    /// [`stale_scan_ordered`](Self::stale_scan_ordered). The two differ only
    /// in how they resolve a row's envelope, never in which rows they read,
    /// so the range/bounds reasoning below lives here once.
    ///
    /// # Errors
    ///
    /// The engine's own scan error, propagated (issue #1419): an empty `Ok`
    /// means the range is genuinely empty.
    async fn raw_base_rows(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
    ) -> Result<Vec<(Vec<u8>, animus_storage::VersionedValue)>, animus_storage::StorageError> {
        // Push the range down into the engine (audit P4): a bounded scan reads
        // only `[start, end)` instead of materializing the whole tablet and
        // filtering; both `scan` and `entries` return key-ordered results by the
        // `StorageEngine` contract, so the old re-sort was redundant — drop it
        // and apply the limit to the already-ordered rows. An unbounded-above
        // scan (`end == None`, e.g. a full-table `Scan`) uses
        // `StorageScope::physical_bounds()` (ADR 0034) to derive a genuinely
        // bounded physical upper bound for *this scope* — the tablet's own
        // `range.end` if set, else the prefix-upper-bound trick for a
        // not-yet-split tablet — and falls back to `entries()` (a whole-engine
        // scan) only for the one case that has no finite bound at all,
        // `StorageScope::whole()` (no prefix). This matters because a node's
        // tablets share one `StorageEngine` (ADR 0028): `entries()` scans every
        // co-resident tablet's data, not just this one's, so on a node hosting
        // several tablets `local_scan`/`local_pairs`'s unbounded path used to
        // cost O(hosted tablets × whole node engine) — every `/admin/raftkv`
        // request and every `erase_scope()` teardown (rebalance `Release`,
        // drop-table `Reclaim`) paid a full-engine scan just to find this one
        // tablet's own handful of keys.
        // Both branches bound/filter to `self.scope`'s kind prefix — the
        // engine is this tablet's own (ADR 0050), so the filter's remaining
        // job is separating this kind's rows from sibling kinds' and from
        // the engine-global reserved-namespace markers.
        Ok(match end {
            Some(e) => self
                .storage
                .scan(&self.scope.physical(start), &self.scope.physical(e))
                .await?
                .into_iter()
                .filter_map(|(k, vv)| {
                    let logical = self.scope.strip_in_range(&k)?;
                    Some((logical.to_vec(), vv))
                })
                .collect(),
            None => match self.scope.physical_bounds().1 {
                Some(physical_end) => self
                    .storage
                    .scan(&self.scope.physical(start), &physical_end)
                    .await?
                    .into_iter()
                    .filter_map(|(k, vv)| {
                        let logical = self.scope.strip_in_range(&k)?;
                        Some((logical.to_vec(), vv))
                    })
                    .collect(),
                None => self
                    .storage
                    .entries()
                    .await?
                    .into_iter()
                    .filter_map(|(k, vv)| {
                        let logical = self.scope.strip_in_range(&k)?;
                        (logical >= start).then(|| (logical.to_vec(), vv))
                    })
                    .collect(),
            },
        })
    }

    /// Apply a scan's `reverse`/`limit` tail to already-key-ordered,
    /// already-resolved rows — the shared post-step of every base-scope scan
    /// flavor (linearizable, local, and the ADR 0055 eventual one).
    fn order_and_limit(
        mut pairs: Vec<(Vec<u8>, Vec<u8>)>,
        limit: Option<usize>,
        reverse: bool,
    ) -> Vec<(Vec<u8>, Vec<u8>)> {
        if reverse {
            // Keep the *highest* `n` of the range, then hand them back
            // highest-first. Draining the head (rather than truncating the
            // tail) is what makes this the descending page rather than the
            // ascending one.
            if let Some(n) = limit
                && pairs.len() > n
            {
                pairs.drain(..pairs.len() - n);
            }
            pairs.reverse();
        } else if let Some(n) = limit {
            pairs.truncate(n);
        }
        pairs
    }

    /// A **linearizable-anchored MVCC snapshot read** of `key` **as of**
    /// `ts` (ADR 0018 §2/PR2b): runs the same ReadIndex barrier as
    /// [`linearizable_get`](Self::linearizable_get) — this must still be
    /// the confirmed leader, current on `engine_applied` — then reads the
    /// value with version `≤ hlc::pack(ts)` instead of the latest.
    ///
    /// **Semantics, precisely**: the result reflects every write with
    /// commit `ts' ≤ ts` that was already committed *and applied* on this
    /// leader before the barrier confirmed. A write with `ts' ≤ ts` still
    /// **in flight** (proposed, not yet committed/applied) at barrier time
    /// is *not* guaranteed to be reflected — closing that gap across
    /// multiple keys/tablets is the cross-tablet transaction protocol's job
    /// (intents, PR3+), not this primitive's. This is the single-tablet
    /// MVCC snapshot-read building block, not a transaction's read.
    ///
    /// Same `Option<Option<_>>` shape as
    /// [`linearizable_get_served`](Self::linearizable_get_served): outer
    /// `None` means **not served** — either the read barrier failed, *or*
    /// `ts` is not yet strictly below this group's committed read ceiling
    /// (`ceiling.rs`) and this call, unlike `linearizable_get`/`_scan`
    /// (which mint their own serve `ts` and so can always drive the
    /// ceiling forward themselves), does not drive the ceiling forward for
    /// a caller-supplied `ts` — a `read_at` refusal is a signal to retry
    /// after something else has advanced the ceiling past `ts` (e.g. a
    /// `linearizable_get`/`_scan` on this group), or later. Inner
    /// `Some(None)` is a genuine "absent as of `ts`".
    ///
    /// **Uncertainty-interval restart** (ADR 0018 §2, PR4): serializable
    /// (not externally-consistent) ordering across independently-clocked
    /// tablet groups means a version *committed* just after `ts`, within
    /// this leader's clock uncertainty, could actually be causally
    /// concurrent with (or even causally prior to) whatever minted `ts` —
    /// serving a bare "absent" in that case risks a torn snapshot. So when
    /// this read finds **no value at `ts`** but a version exists in
    /// `(ts, uncertainty_upper(ts)]`, it restarts **once** at that higher
    /// timestamp (`Hlc::uncertainty_upper`, the same margin the read-
    /// ceiling design already uses) and serves at the restarted point
    /// instead — a bounded *liveness* cost (one extra round, counted via
    /// `Metric::CpUncertaintyRestarts`), never a correctness one: the
    /// restart only ever moves the serve timestamp **later**, so it can
    /// only pick up more committed data, never lose any. Bounded to one
    /// restart, matching the ADR's "bounded restarts, then serve at the
    /// restarted ts" contract.
    pub async fn read_at(&self, key: &[u8], ts: HlcTimestamp) -> Option<Option<Vec<u8>>> {
        self.read_at_inner(key, ts, true).await
    }

    /// The shared implementation behind [`read_at`](Self::read_at);
    /// `allow_restart: false` on the one recursive call the uncertainty
    /// check makes, so a restart can never itself trigger a second restart.
    async fn read_at_inner(
        &self,
        key: &[u8],
        ts: HlcTimestamp,
        allow_restart: bool,
    ) -> Option<Option<Vec<u8>>> {
        if !self.read_barrier().await {
            return None;
        }
        if self.committed_ceiling() <= ts {
            return None;
        }
        let physical = self.scope.physical(key);
        // Pin the read version for the whole read (issue #1206): a compaction
        // between the intent lookup and the value read must not GC it.
        let _hold = self.storage.hold_version(hlc::pack(ts));
        let value = self
            .read_resolved(&physical, Some(ts), Some(hlc::pack(ts)))
            .await?;
        if allow_restart && value.is_none() {
            let upper = self.hlc.uncertainty_upper(ts);
            // A version strictly above `ts` but at or below `upper` means
            // something could have committed within the uncertainty
            // window — restart there instead of serving a possibly-torn
            // "absent". A miss (no such version, or the ceiling doesn't
            // yet cover `upper` so the restart itself would just refuse)
            // falls through to serving the original observation as-is.
            if let Some(latest) = self.storage.get(&physical).await.ok().flatten() {
                let ts_version = hlc::pack(ts);
                let upper_version = hlc::pack(upper);
                if latest.version > ts_version && latest.version <= upper_version {
                    self.metrics.incr(Metric::CpUncertaintyRestarts);
                    return Box::pin(self.read_at_inner(key, upper, false)).await;
                }
            }
        }
        let (start, end) = ts_cache::point_span(key);
        self.ts_cache
            .lock()
            .expect("ts cache poisoned")
            .bump(start, end, ts);
        Some(value)
    }

    /// The range counterpart of [`read_at`](Self::read_at): the live
    /// `(key, value)` pairs with `start <= key < end` **as of `ts`**,
    /// sorted by key — same barrier + ceiling-refusal contract as
    /// `read_at`, and the same scope-bounding shape as
    /// [`local_scan`](Self::local_scan) (bounded via `end`, or
    /// `StorageScope::physical_bounds` when unbounded above, falling back
    /// to a whole-engine [`StorageEngine::entries_at`] only for
    /// `StorageScope::whole()`).
    pub async fn scan_at(
        &self,
        start: &[u8],
        end: Option<&[u8]>,
        ts: HlcTimestamp,
    ) -> Option<Vec<(Vec<u8>, Vec<u8>)>> {
        if !self.read_barrier().await {
            return None;
        }
        if self.committed_ceiling() <= ts {
            return None;
        }
        let version = hlc::pack(ts);
        // Pin the snapshot version for the whole scan, including the intent
        // resolution of its rows (issue #1206).
        let _hold = self.storage.hold_version(version);
        let raw: Vec<(Vec<u8>, animus_storage::VersionedValue)> = match end {
            Some(e) => self
                .storage
                .scan_at(
                    &self.scope.physical(start),
                    &self.scope.physical(e),
                    version,
                )
                .await
                .ok()
                .into_iter()
                .flatten()
                .filter_map(|(k, vv)| {
                    let logical = self.scope.strip_in_range(&k)?;
                    Some((logical.to_vec(), vv))
                })
                .collect(),
            None => match self.scope.physical_bounds().1 {
                Some(physical_end) => self
                    .storage
                    .scan_at(&self.scope.physical(start), &physical_end, version)
                    .await
                    .ok()
                    .into_iter()
                    .flatten()
                    .filter_map(|(k, vv)| {
                        let logical = self.scope.strip_in_range(&k)?;
                        Some((logical.to_vec(), vv))
                    })
                    .collect(),
                None => self
                    .storage
                    .entries_at(version)
                    .await
                    .ok()
                    .into_iter()
                    .flatten()
                    .filter_map(|(k, vv)| {
                        let logical = self.scope.strip_in_range(&k)?;
                        (logical >= start).then(|| (logical.to_vec(), vv))
                    })
                    .collect(),
            },
        };
        // See `local_scan`'s identical comment: filter + resolve before
        // any caller-side limit is applied (`scan_at` itself takes no
        // limit, but keeps the same shared post-processing shape).
        let rows = self.resolve_scan_rows(raw, Some(ts)).await;
        self.ts_cache.lock().expect("ts cache poisoned").bump(
            start.to_vec(),
            end.map(<[u8]>::to_vec),
            ts,
        );
        Some(rows)
    }

    /// A **cheap, range-scoped byte estimate** for this tablet (ADR 0034: the
    /// auto-split trigger is byte-based, not key-count-based). Delegates to
    /// [`StorageEngine::approx_bytes_in_range`] over this group's own live
    /// [`StorageScope::physical_bounds`] — `LsmEngine` answers from its own
    /// in-memory SSTable/memtable metadata (no disk read, no materialization,
    /// matching `animusd`'s LSM-only `approx_key_count`'s cost — but, unlike
    /// that key-count sibling, this stays **scoped** to this tablet even for
    /// a not-yet-split, unbounded-above tablet, via `physical_bounds`'s
    /// prefix-upper-bound trick); any other backend (e.g. `MemoryEngine`)
    /// answers exactly via the trait's default. A storage
    /// error reads as `0` — the same "never block the periodic gate on an
    /// estimate" spirit as `approx_key_count`'s `Option`-returning LSM-only
    /// accessors — since the auto-split loop's materializing confirm step
    /// (`local_pairs`) is the authoritative check regardless of what this
    /// estimate says.
    pub async fn approx_bytes(&self) -> u64 {
        let (start, end) = self.scope.physical_bounds();
        self.storage
            .approx_bytes_in_range(&start, end.as_deref())
            .await
            .unwrap_or(0)
    }

    /// [`approx_bytes`](Self::approx_bytes)'s **kind-scoped** sibling (ADR
    /// 0042/0043's round-3 sealer PR): the identical cheap estimate, but
    /// over one row-kind's own `StorageScope` (`self.kind_scopes[kind]`)
    /// instead of the base scope `approx_bytes` is deliberately pinned to.
    /// The seal arm's size trigger needs exactly this — `KIND_CHANGE`'s own
    /// bytes, not the base row bytes `approx_bytes` measures (ADR 0034's
    /// own fix made `approx_bytes` base-only *specifically* so auto-split
    /// stops reacting to change-log churn; the seal arm is the one caller
    /// that genuinely wants the change log's own size, so it needs its own
    /// accessor rather than reusing that one). `0` for an unknown kind
    /// index (defensive; every caller here passes a real [`KIND_CHANGE`]
    /// constant) or a storage error, matching `approx_bytes`'s own "never
    /// block the periodic gate on an estimate" contract.
    pub async fn approx_bytes_kind(&self, kind: u8) -> u64 {
        let Some(scope) = self.kind_scopes.get(kind as usize) else {
            return 0;
        };
        let (start, end) = scope.physical_bounds();
        self.storage
            .approx_bytes_in_range(&start, end.as_deref())
            .await
            .unwrap_or(0)
    }

    /// Erase every key in this group's own `StorageScope` from the (possibly
    /// node-shared, ADR 0026/0028) engine, without touching any other tablet's
    /// data on it. For **drop-table GC** (ADR 0024) only — call after the group's
    /// driver has been shut down and confirmed [`is_stopped`](Self::is_stopped),
    /// since no live Raft group should still be proposing for a tablet while its
    /// data is being erased.
    ///
    /// Tombstones each key via [`StorageEngine::merge_tombstone`] (never
    /// [`StorageEngine::delete_range`], which enforces an engine-wide monotonic
    /// version floor a *shared* engine's independent per-tablet Raft groups don't
    /// share) at a **fresh HLC timestamp minted from this group's own clock**
    /// (ADR 0018 §2 amendment) — strictly greater than every version this
    /// group ever wrote for these keys, since every merge it ever performed
    /// packed a timestamp this same `Hlc` had already minted or witnessed.
    /// `Hlc::mint` needs no live driver (it is a pure, I/O-free clock), so
    /// this is safe to call after the group has halted. Actual space
    /// reclaim happens later via the engine's normal tombstone-GC compaction.
    pub async fn erase_scope(&self) {
        // ADR 0018 §2 amendment: the engine version is now the packed HLC
        // commit timestamp, not the Raft log index — so the tombstone must
        // be stamped from this group's own `Hlc::mint`, which is guaranteed
        // to strictly exceed every timestamp this group has ever minted (and
        // so every version this group ever wrote for these keys), the exact
        // property the old `last_applied() + 1` scheme provided for the
        // retired index-based version.
        let version = hlc::pack(self.hlc.mint(self.env.now()));
        // Deliberately **not** `local_scan` (ADR 0018 §2/PR3): that now
        // filters out this crate's internal txn-record marker keys and
        // resolves intents to what a *client* would see — exactly the
        // wrong thing here, which must physically erase everything this
        // scope ever wrote (ordinary values, still-pending intents, and
        // txn records alike), not just what a read would ever serve.
        // ADR 0041 §3: erase **every** row kind, not just the base scope this
        // group's `self.scope` addresses — a dropped table's LSI rows, change
        // log and footprints are just as much its data, and leaving them
        // behind would strand bytes no later reader can even name.
        for scope in &self.kind_scopes {
            for key in raw_scoped_keys(&self.storage, scope).await {
                let _ = self
                    .storage
                    .merge_tombstone(&scope.physical(&key), version)
                    .await;
            }
        }
    }

    /// The wake sources a read-side wait parks on, sampled **before** the
    /// state they guard is inspected: `(engine-applied index, probe-ack
    /// generation)`. See [`wait_read_progress`](Self::wait_read_progress).
    fn read_wake_marks(&self) -> (u64, u64) {
        let acks = self
            .reads
            .lock()
            .expect("read state poisoned")
            .ack_events
            .latest();
        (self.applied_watch.latest(), acks)
    }

    /// Park a read-side wait (the ReadIndex barrier's gate / confirmation /
    /// applied wait, and the read-ceiling wait) until something it is waiting
    /// on may have changed: the engine-applied index advanced past
    /// `seen.0`, a `ReadProbeAck` landed after `seen.1`, or [`READ_POLL`]
    /// elapsed.
    ///
    /// **Issue #1197:** these waits used to be a bare `env.sleep(READ_POLL)`
    /// (20 ms), so a `ConsistentRead: true` read whose probe acks arrived in
    /// ~1 ms still returned only at the next poll boundary -- a ~21 ms floor
    /// on every linearizable read, independent of the network. The wakes make
    /// the common case cost the round trip; `READ_POLL` stays as a safety net
    /// for the transitions that raise no wake (a step-down or term change
    /// observed only by re-reading the core, the deadline).
    ///
    /// `seen` must be taken with [`read_wake_marks`](Self::read_wake_marks)
    /// *before* the caller evaluates its condition: both watches resolve at
    /// once if they already moved past the mark, so a wake between the check
    /// and this park cannot be lost.
    async fn wait_read_progress(&self, seen: (u64, u64)) {
        let ack_events = self
            .reads
            .lock()
            .expect("read state poisoned")
            .ack_events
            .clone();
        let applied = self.applied_watch.changed(seen.0);
        let acked = ack_events.changed(seen.1);
        let poll = self.env.sleep(READ_POLL);
        let applied = std::pin::pin!(applied);
        let acked = std::pin::pin!(acked);
        let poll = std::pin::pin!(poll);
        let _ = select(select(applied, acked), poll).await;
    }

    /// The **ReadIndex read barrier** (ADR 0017 B.2): wait until this leader has
    /// committed an entry of its **own term** (Raft §6.4 — see below), record
    /// `read_index = commit_index` for the current term, confirm via a quorum of
    /// read-probe acks that we are still the leader for that term (no log entry,
    /// no wall clock), and wait until applied state reaches `read_index`. Returns
    /// `true` when it is safe to serve a local read linearizably; `false` if this
    /// node is not (or stops being) the leader, or confirmation times out — so a
    /// deposed leader never serves a stale read (a newer leader needs a quorum at
    /// a higher term, which rejects the probe). Shared by `linearizable_get` +
    /// `linearizable_scan`.
    ///
    /// **The current-term-commit gate is mandatory for linearizability** (the
    /// dissertation's second ReadIndex requirement): a freshly elected leader's
    /// log contains every committed entry (leader completeness), but its
    /// `commit_index` may still lag an entry the *previous* leader committed and
    /// acked — the commit rule never counts old-term entries toward a majority.
    /// Capturing `read_index = commit_index` in that window (with only the term
    /// probe, which involves no log state) would serve a read *below* an acked
    /// write: a stale read. So the barrier first waits (bounded by the same
    /// [`READ_TIMEOUT`]) for `commit_index` to reach the leader's first
    /// current-term entry (its election no-op, [`RaftCore::first_term_index`]);
    /// committing that no-op also commits every prior-term entry beneath it. An
    /// established leader passes the gate immediately (no extra latency).
    async fn read_barrier(&self) -> bool {
        let deadline = self.env.now().0 + READ_TIMEOUT.as_nanos() as u64;
        let (term, read_index) = loop {
            // Sampled BEFORE the state it guards is read, so a wake landing
            // between the read and the park is never lost (see
            // `wait_read_progress`).
            let seen = self.read_wake_marks();
            let captured = {
                let c = self.lock();
                if !c.is_leader() {
                    return false;
                }
                let first = c
                    .first_term_index()
                    .expect("a leader has a first-term index");
                // Issue #1228: a storage-full leader cannot apply what it
                // cannot persist (the WAL is suspect, or the engine's own
                // writes are stalled on ENOSPC), so `commit_index` can sit past
                // what its engine will ever reach until space returns, and
                // waiting for the engine to reach it would never finish. What
                // the read must cover is every write ever *acknowledged*:
                // those of this leader's own term were acked only after
                // being applied here, and the read is served from the
                // engine's state at serving time, which holds them; those of
                // earlier terms are all at or below this leader's first
                // current-term entry (its election no-op), which it
                // confirmed committed above. So the ReadIndex that must be
                // applied is `first`, not the (unreachable) commit index.
                let target = if self.is_storage_full() {
                    first
                } else {
                    c.commit_index()
                };
                (c.commit_index() >= first).then(|| (c.term(), target))
            };
            if let Some(state) = captured {
                break state;
            }
            // Fresh leader whose no-op has not committed yet: wait for it (it
            // commits within one replication round on a healthy quorum) rather
            // than risk a read below a previously acked write.
            if self.env.now().0 >= deadline {
                self.metrics.incr(Metric::CpReadBarriersTimedOut);
                return false;
            }
            // The no-op's commit is followed by its apply, which bumps the
            // applied watch, so that is the wake (`READ_POLL` is the net).
            self.wait_read_progress(seen).await;
        };
        // Register the read barrier (self trivially confirms its own term).
        let epoch = {
            let mut r = self.reads.lock().expect("read state poisoned");
            r.next_epoch += 1;
            let epoch = r.next_epoch;
            let mut acks = BTreeSet::new();
            acks.insert(self.env.node_id());
            r.pending.insert(epoch, (term, acks));
            epoch
        };
        // Probe peers immediately (periodic heartbeats would also carry it, but an
        // explicit probe confirms promptly). Probe the **current** voter config
        // (see `majority`'s doc), not the static `all_nodes` — else a rebalanced
        // group's read barrier would probe peers that are no longer voters and
        // never reach the ones that are.
        let probe = gates::encode_for_send(&KvWire::ReadProbe { term, epoch }, &self.features);
        for p in self.config() {
            if p != self.env.node_id()
                && let Some(probe) = &probe
            {
                self.env
                    .send_stream_classed(
                        p,
                        self.stream,
                        animus_env::MsgClass::Heartbeat,
                        None,
                        probe.clone(),
                    )
                    .await;
            }
        }

        // The confirmation wait shares the barrier's one deadline (set above), so
        // the whole barrier — gate + probe + applied wait — is bounded by a single
        // READ_TIMEOUT.
        let majority = self.majority();
        let ok = loop {
            let seen = self.read_wake_marks();
            // Still the leader for this term? A step-down/term change invalidates
            // the barrier — fail rather than risk a stale read.
            let still_leader = {
                let c = self.lock();
                c.is_leader() && c.term() == term
            };
            let confirmed = {
                let r = self.reads.lock().expect("read state poisoned");
                r.pending
                    .get(&epoch)
                    .is_some_and(|(_, acks)| acks.len() >= majority)
            };
            // Gate on **engine-applied** progress, not the core's `last_applied`:
            // the async apply task merges into the engine behind the core's apply
            // cursor, and this read serves from the engine — so waiting on
            // `last_applied` could read a key the engine has not yet merged.
            let applied = self.engine_applied.load(Ordering::SeqCst) >= read_index;
            if !still_leader || self.env.now().0 >= deadline {
                break false;
            }
            if confirmed && applied {
                break true;
            }
            self.wait_read_progress(seen).await;
        };
        self.reads
            .lock()
            .expect("read state poisoned")
            .pending
            .remove(&epoch);
        // Record the real outcome of this barrier attempt (not the immediate
        // not-leader short-circuit above, which never registered one, nor the gate
        // timeout above, already recorded there): served iff it confirmed
        // leadership by quorum before its deadline, else it either stepped
        // down/changed term or genuinely timed out.
        if ok {
            self.metrics.incr(Metric::CpReadBarriersServed);
        } else {
            self.metrics.incr(Metric::CpReadBarriersTimedOut);
        }
        ok
    }

    /// The timestamp a **linearizable read** is served at, with the committed
    /// read ceiling covering it (`None`: nothing may be served -- the caller
    /// treats it exactly like a failed [`read_barrier`](Self::read_barrier)).
    ///
    /// Normally: mint a fresh `ts` and [`ensure_ceiling_above`](Self::ensure_ceiling_above)
    /// it, proposing and waiting for a `ReadCeiling` when the committed one has
    /// lapsed (it covers `HLC_MAX_OFFSET` of wall time per proposal).
    ///
    /// **Issue #1228 -- a storage-full leader cannot extend the ceiling.** A
    /// `ReadCeiling` must commit *and apply*, and a leader that cannot persist
    /// applies nothing new (its visible state is gated at its own durable
    /// index); proposing one anyway would only grow a log nobody can commit and
    /// stall the read for a whole `READ_TIMEOUT`. So once the ceiling has
    /// lapsed such a leader serves at the **committed floor** instead: the
    /// highest version its engine holds (`latest_version`, which includes the
    /// ceiling marker and every applied write's commit ts), not a fresh mint.
    ///
    /// That is linearizable, not merely available: the read barrier already
    /// confirmed leadership by quorum and that the engine holds everything
    /// committed, so a read at the floor sees every write ever acknowledged
    /// (each acked write's version is at or below the floor); and any
    /// *future* write, on this leader or on whichever replica leads after a
    /// change, is minted strictly above every timestamp it has applied or
    /// witnessed -- the floor included -- so it can never land below a read
    /// served here. The ceiling exists to cover a *fresh* mint that no
    /// replicated entry yet bounds; the floor is bounded by committed entries
    /// by construction.
    async fn read_serve_ts(&self) -> Option<HlcTimestamp> {
        let ts = self.hlc.mint(self.env.now());
        if self.committed_ceiling() > ts {
            return Some(ts);
        }
        if self.is_storage_full() {
            if !self.is_leader() {
                return None;
            }
            return Some(hlc::unpack(self.storage.latest_version()).max(self.committed_ceiling()));
        }
        self.ensure_ceiling_above(ts).await.then_some(ts)
    }

    /// Ensure this group's **committed read ceiling** (ADR 0018 §2/PR2b,
    /// `ceiling.rs`) is strictly above `ts`, proposing a fresh
    /// `KvCommand::ReadCeiling` (and waiting for it to commit + apply) if it
    /// is not — the mechanism that makes a read served at `ts` recoverable
    /// after a leader change (see `ceiling.rs`'s module doc for the full
    /// safety argument). The candidate ceiling is
    /// [`Hlc::uncertainty_upper`]`(ts)` (`ts.wall_ms + max_offset`): a
    /// comfortable margin above `ts` so ceiling proposals amortize to
    /// roughly one per `HLC_MAX_OFFSET` of wall time under continuous
    /// reads at monotonically advancing timestamps, **not** one per read —
    /// the common case (`committed_ceiling() > ts` already) proposes
    /// nothing at all.
    ///
    /// Returns `false` if this node is not (or stops being) the leader, or
    /// the proposal doesn't land within [`READ_TIMEOUT`] — the caller must
    /// treat that exactly like a failed [`read_barrier`](Self::read_barrier)
    /// (no read may be served).
    async fn ensure_ceiling_above(&self, ts: HlcTimestamp) -> bool {
        if self.committed_ceiling() > ts {
            return true;
        }
        if !self.is_leader() {
            return false;
        }
        // `uncertainty_upper` intentionally collapses to `(wall_ms +
        // max_offset, logical: 0)` — millisecond-granular, not the full HLC
        // total order. Two reads whose serve `ts` merely share a wall-clock
        // millisecond (differing only in `logical`) would otherwise compute
        // *byte-identical* margins; embedding that margin directly as the
        // command's `ts` risks two separately-proposed `ReadCeiling`
        // entries landing with the exact same `ts`, tripping the
        // apply-time monotonicity assert every command must satisfy
        // (`assert_ts_monotonic`) — a real, seed-found regression this
        // comment exists to warn future edits away from.
        //
        // The fix is deliberately **not** `self.hlc.witness(margin, ..)`:
        // witnessing a margin that is 500ms in the *future* would drag this
        // leader's own `self.hlc` forward to match it, so every ordinary
        // read immediately afterward mints a `ts` already close to that
        // inflated baseline — catching up to (and exceeding) the very
        // ceiling just proposed almost at once, forcing a fresh proposal
        // on every subsequent read (a real regression this comment exists
        // to warn future edits away from: it turns O(1) amortized
        // proposals into O(N)). `next_ceiling_candidate` disambiguates
        // via a **separate** ratchet that never feeds back into `self.hlc`
        // (the clock every read/write proposer shares) — only the
        // committed-ceiling candidate sequence itself.
        //
        // That ratchet's own CAS loop only serializes a ReadCeiling proposal
        // against *other* ReadCeiling proposals (the regression above) — it
        // never touched `core`'s lock, so it did nothing to order a
        // ReadCeiling against a *concurrent write*'s `mint_pushed`. Computing
        // `candidate` inside `propose_ordered` (which now also wraps every
        // write proposer) is what closes that residual: see the doc on
        // `propose_ordered` for the shared root cause both fixes address.
        match self.propose_ordered(|_term| {
            let margin = self.hlc.uncertainty_upper(ts);
            let candidate = self.next_ceiling_candidate(margin);
            KvCommand::ReadCeiling { ts: candidate }
        }) {
            ProposeResult::Accepted { .. } => {
                self.metrics.incr(Metric::CpReadCeilingProposals);
            }
            ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => return false,
        }
        let deadline = self.env.now().0 + READ_TIMEOUT.as_nanos() as u64;
        loop {
            let seen = self.read_wake_marks();
            if self.committed_ceiling() > ts {
                return true;
            }
            if !self.is_leader() || self.env.now().0 >= deadline {
                return false;
            }
            // The ceiling is applied by the apply task, which bumps the
            // applied watch right after.
            self.wait_read_progress(seen).await;
        }
    }

    /// Whether this node currently believes it is the group's leader.
    pub fn is_leader(&self) -> bool {
        self.lock().is_leader()
    }

    /// The group's current leader id as this node sees it (its Raft `leader_id`),
    /// or `None` if unknown (e.g. mid-election). The id is a group member id; a
    /// caller maps it to the hosting node for cross-process routing (ADR 0017 #3b).
    pub fn leader(&self) -> Option<NodeId> {
        self.lock().leader()
    }

    /// This node's `Env` handle.
    pub fn env(&self) -> &E {
        &self.env
    }

    /// This node's backing storage engine — for admin/debug introspection of the
    /// CP group's on-disk state (ADR 0020). Read-only access to the concrete
    /// engine (e.g. `LsmEngine`) so the assembly layer can surface SSTable/WAL
    /// debug views without the engine state leaking into the consensus core.
    pub fn storage(&self) -> &S {
        &self.storage
    }

    /// The physical, engine-global key this group stores logical `key` under,
    /// for a given row `kind` (ADR 0041 §3).
    ///
    /// The companion to [`storage`](Self::storage): anything reading this
    /// group's bytes straight off a (possibly node-shared) engine — a
    /// diagnostic, or a test asserting what a replica physically holds — must
    /// address them through the same scope the group writes them under, not by
    /// assembling the layout itself. Hard-coding `prefix || key` was correct
    /// only while a group had exactly one scope; it silently stopped being
    /// correct when kinds arrived, which is precisely the breakage this exists
    /// to prevent recurring.
    ///
    /// An unknown `kind` falls back to the base scope.
    #[must_use]
    pub fn physical_key(&self, kind: u8, key: &[u8]) -> Vec<u8> {
        self.kind_scopes
            .get(kind as usize)
            .unwrap_or(&self.scope)
            .physical(key)
    }

    // ---- admin / debug introspection (ADR 0020) -------------------------
    // Read-only projections of this group's Raft state, mirroring the control
    // plane's `RaftNode` accessors. Each takes the core lock briefly and returns
    // a copy; no mutation.

    /// This node's current Raft role in the group.
    pub fn role(&self) -> animus_control::Role {
        self.lock().role()
    }

    /// The group's current Raft term.
    pub fn term(&self) -> u64 {
        self.lock().term()
    }

    /// The election lag stretch currently installed (ADR 0078), read-only.
    pub fn lag_stretch(&self) -> Duration {
        self.lock().lag_stretch()
    }

    /// Pre-vote traffic counters (issue #1297 diagnosis).
    pub fn campaign_stats(&self) -> animus_control::CampaignStats {
        self.lock().campaign_stats()
    }

    /// Whether a due campaign is currently deferred for lack of a campaign
    /// permit (ADR 0078). Read-only diagnostic.
    pub fn campaign_deferred(&self) -> bool {
        self.lock().campaign_deferred()
    }

    /// The group's installed election-timeout base (ADR 0075 section 3.4:
    /// 150 ms on the LAN profile, wider on the WAN one). Read-only.
    pub fn election_timeout(&self) -> Duration {
        self.lock().election_timeout()
    }

    /// This node's own observability sink (ADR 0015) — the same
    /// [`MetricsHandle`] `record_propose` increments `CpProposalsAccepted`
    /// into (see that function's doc). Exposed so a caller that proposes a
    /// **housekeeping** write through this group (`animusd::index_drain::
    /// trim_janitor` today) can attribute the acceptance to
    /// `Metric::CpHousekeepingProposalsAccepted` in the *same synchronous
    /// step* as the propose itself — issue #1037: incrementing that counter
    /// only after the write's own confirm/apply wait returns (the original
    /// #974 fix's shape) left a real window, between "raw accepted" and
    /// "marked housekeeping," wide enough for a concurrent `/metrics` scrape
    /// to observe the former without the latter — a genuine trim propose
    /// read back as an unattributed client one. Cheap to clone (an `Arc`
    /// dereference), matching every other `MetricsHandle` in this crate.
    #[must_use]
    pub fn metrics_handle(&self) -> MetricsHandle {
        self.metrics.clone()
    }

    /// Whether this replica is still resolving the issue #900/#667
    /// boot-time cluster check — while `true` it never grants a real vote
    /// and never campaigns (mirrors `animus_control::node::
    /// GenericControlHandle::cluster_check_pending`, added for the
    /// control-plane's own issue #864 diagnostic; see `RaftCore::
    /// begin_cluster_check`'s doc for the full mechanism, inherited
    /// unchanged by this crate's `KvCore`).
    #[must_use]
    pub fn cluster_check_pending(&self) -> bool {
        self.lock().cluster_check_pending()
    }

    /// Whether this replica's boot-time cluster check resolved that it is a
    /// genuinely wiped, previously-established voter of this tablet's Raft
    /// group — permanently refused as a voter (never votes/campaigns again)
    /// until re-admitted through the learner/rejoin path (ADR 0032/0058).
    /// See `RaftCore::handle_cluster_probe_resp`'s doc for the full
    /// decision table.
    #[must_use]
    pub fn refused_as_voter(&self) -> bool {
        self.lock().refused_as_voter()
    }

    /// Highest committed log index.
    pub fn commit_index(&self) -> u64 {
        self.lock().commit_index()
    }

    /// Highest applied log index (the MVCC version high-water mark).
    pub fn last_applied(&self) -> u64 {
        self.lock().last_applied()
    }

    /// Highest Raft log index whose effects the **engine** has merged — the same
    /// watermark linearizable reads gate on (the async apply task advances it
    /// after each merge; the core's `last_applied` is only the buffer cursor and
    /// *leads* the engine). This is the **confirm-by-index** primitive (audit
    /// A4): a proposer holding a [`ProposeResult::Accepted`] `index` confirms its
    /// write is committed *and applied* by checking `engine_applied_index() >=
    /// index` while this node is still the leader **in the proposal's term** —
    /// exact under concurrency, unlike polling for value equality, which
    /// false-negatives when a concurrent later write to the same key overwrites
    /// the proposed value before the poll observes it.
    pub fn engine_applied_index(&self) -> u64 {
        self.engine_applied.load(Ordering::SeqCst)
    }

    /// The wake-on-apply handle mirroring [`engine_applied_index`](Self::
    /// engine_applied_index): a caller can either poll the index directly or
    /// park on [`AppliedWatch::changed`] to be notified the instant it
    /// advances past a chosen value, instead of a fixed-interval poll. See
    /// [`AppliedWatch`]'s doc — cheap to clone, safe to hand to any number of
    /// concurrent callers.
    #[must_use]
    pub fn applied_watch(&self) -> AppliedWatch {
        self.applied_watch.clone()
    }

    /// Highest log index known durable on disk (durable-before-visible frontier).
    pub fn durable_index(&self) -> u64 {
        self.lock().durable_index()
    }

    /// The current snapshot base index (0 if none taken).
    pub fn snapshot_index(&self) -> u64 {
        self.lock().snapshot_index()
    }

    /// Number of log entries currently retained (the tail after the snapshot).
    pub fn log_len(&self) -> usize {
        self.lock().log_len()
    }

    fn lock(&self) -> std::sync::MutexGuard<'_, KvCore> {
        self.core.lock().expect("raftkv core poisoned")
    }
}

/// Record the real outcome of a data propose (`put`/`put_batch`/`delete`/`cas`) —
/// accepted, or rejected because this node is not the leader — and pass the
/// result through unchanged. ADR 0015: count the outcome, never the attempt.
fn record_propose(metrics: &MetricsHandle, result: ProposeResult) -> ProposeResult {
    match result {
        ProposeResult::Accepted { .. } => metrics.incr(Metric::CpProposalsAccepted),
        ProposeResult::NotLeader { .. } => metrics.incr(Metric::CpProposalsRejectedNotLeader),
        // ADR 0080: a `Busy` refusal is counted where it is decided
        // (`gated_propose`, `OverloadShedBusy`), not as a not-leader reject.
        ProposeResult::Busy { .. } => {}
    }
    result
}

/// Like `record_propose` but for a `change_membership` step (direct call or the
/// automatic [`RaftKvNode::reconfigure_step`]) — kept as its own counter family so
/// reconfiguration churn is distinguishable from data-write contention.
fn record_reconfigure(metrics: &MetricsHandle, result: ProposeResult) -> ProposeResult {
    match result {
        ProposeResult::Accepted { .. } => metrics.incr(Metric::CpReconfigureAccepted),
        ProposeResult::NotLeader { .. } | ProposeResult::Busy { .. } => {
            metrics.incr(Metric::CpReconfigureRejected);
        }
    }
    result
}

/// Emit the growth of a core's [`animus_control::RemovalStats`] since the
/// previous reading as `Metric::CpRemoval*`/`CpDepartingPeersDropped` (issue
/// #1061 observability). A reading that went *backwards* (the core was
/// replaced) counts from zero.
fn record_removal_stats(
    metrics: &MetricsHandle,
    prev: animus_control::RemovalStats,
    now: animus_control::RemovalStats,
) {
    let delta = |prev: u64, now: u64| now.saturating_sub(if now < prev { 0 } else { prev });
    metrics.incr_by(
        Metric::CpRemovalNoticesSent,
        delta(prev.notices_sent, now.notices_sent),
    );
    metrics.incr_by(
        Metric::CpRemovalNoticesAcked,
        delta(prev.notices_acked, now.notices_acked),
    );
    metrics.incr_by(
        Metric::CpRemovalNoticesIgnored,
        delta(prev.notices_ignored, now.notices_ignored),
    );
    metrics.incr_by(
        Metric::CpDepartingPeersDropped,
        delta(prev.departing_dropped, now.departing_dropped),
    );
}

/// Record the snapshot-shipping + replication-traffic metrics implied by the
/// messages the consensus loop just emitted (ADR 0015), mirroring the control
/// plane's `record_outbound`: every outbound `InstallSnapshot` is one chunk
/// actually *shipped*; an outbound `InstallSnapshotResp` whose `last_index >
/// 0` marks a completed *install* on the follower that just finished
/// (observed here since the follower is what emits the ack); every outbound
/// `AppendEntries` (replication or heartbeat) counts once — the per-tablet
/// counterpart of the control plane's `AppendEntriesSent`, and what an
/// idle/quiesced group's own heartbeat traffic going flat (ADR 0044 phase-1)
/// is measured against. A pure read of `outs`.
fn record_kv_outbound(metrics: &MetricsHandle, outs: &[(NodeId, KvWire)]) {
    for (_, wire) in outs {
        if let KvWire::Raft(msg) = wire {
            match msg {
                RaftMsg::AppendEntries { .. } => metrics.incr(Metric::CpAppendEntriesSent),
                RaftMsg::InstallSnapshot { .. } => metrics.incr(Metric::CpSnapshotShips),
                RaftMsg::InstallSnapshotResp { last_index, .. } if *last_index > 0 => {
                    metrics.incr(Metric::CpSnapshotInstalls);
                }
                _ => {}
            }
        }
    }
}

/// Persist the core's pending WAL records (append + `fsync`) and advance the
/// durable watermark so committed entries become applicable. **Runs on the
/// consensus loop only** and is deliberately cheap — engine apply and compaction
/// (the slow work that used to share this pass) now run on the separate apply task,
/// so this loop stays responsive to Raft messages / heartbeats within the election
/// timeout (ADR 0017 — the driver-liveness fix). Holds `wal_lock` so the append
/// cannot interleave with the compaction rewrite's capture and final swap of the
/// same file (issue #1116: the rewrite's slow staged write runs outside the lock,
/// recording rounds persisted meanwhile via `wal_lock.tail()`).
/// `wal_lock` is a FIFO-fair [`FairMutex`]: this loop starts the next round as
/// soon as the last lands, so an unfair lock lets it re-lock ahead of the apply
/// task's compaction wait forever and freeze the engine-applied frontier (ADR
/// 0038's 2026-09-30 amendment).
/// Durability precedes visibility: `mark_durable_through` follows the `fsync`.
///
/// **Raises `apply_signal`** (ADR 0044 phase-1 PR1) whenever it reaches
/// `mark_durable_through`: the leader's apply frontier is `min(commit_index,
/// durable_index)` (`RaftCore::apply`'s doc), so advancing `durable_index` here is
/// exactly the point that can newly unblock already-committed-but-not-yet-durable
/// entries for the apply task to merge — a transition the follower-side in-line
/// apply (on `AppendEntries`, gated on `commit_index` alone) doesn't need, but this
/// leader-side one does.
///
/// **Halted-gated error tolerance** (mirrors the compaction path's `env.replace`
/// handling below): a `shutdown()` that lands mid-append/sync — aborting tasks and
/// tearing down the env, or a test's `TempDir` deleting the WAL file out from under
/// a still-running loop — can surface as an `env.append`/`env.sync` error here.
/// Tolerated **only** while `halted` is set: this returns early with **no**
/// `mark_durable_through` (never mark durability that didn't happen) and no
/// `apply_signal` notify, leaving the driver's own top-of-loop `halted` check
/// (which `shutdown()`'s `wake_signal.notify()` promptly wakes) to exit the loop —
/// so a tolerated error can't spin the loop hot or ack anything. A failure while
/// *not* halted is a real durability fault on a live leader (crash-stop-before-ack)
/// and stays exactly as loud as before: a hard panic.
///
/// C-05 PR 2 (ADR 0028): when `shared` is `Some`, this round's whole record
/// batch is submitted as ONE `SharedWal::append_tagged` call — one physical
/// `append` and `sync`, coalesced with any other hosted group's own
/// overlapping round, instead of this group's own per-record `env.append`
/// followed by a trailing `env.sync` against its private file — the
/// mechanism `docs/design/shared-wal-fsync-benchmark.md` measured. Error
/// tolerance mirrors the raw path exactly (halted-gated, a hard panic
/// otherwise), since `SharedWal`'s own `io::Result` is the identical error
/// surface `env.append`/`env.sync` already return.
#[allow(clippy::too_many_arguments)] // one extra param over the shared-WAL wiring
async fn persist_wal<E: Env>(
    env: &E,
    wal: &str,
    core: &Arc<Mutex<KvCore>>,
    wal_lock: &FairMutex,
    apply_signal: &ApplySignal,
    halted: &AtomicBool,
    progress: &PersistProgress,
    shared: Option<&SharedWal<KvCommand, KvState>>,
    tablet: TabletId,
    metrics: &MetricsHandle,
) {
    let wal_guard = wal_lock.lock().await;
    // The one recovery sequence (suspect WAL -> rewrite -> wake the apply
    // task). Takes the `wal_lock` guard by value so every caller drops it
    // before `recover_kv_wal` re-locks `wal_lock`.
    let recover = |wal_guard| async move {
        drop(wal_guard);
        recover_kv_wal(
            env, wal, core, wal_lock, progress, halted, shared, tablet, metrics,
        )
        .await;
        apply_signal.notify();
    };
    // Disk-full (R-01 (d), ADR 0074 §2): a suspect WAL is never appended to
    // again — a compaction rewrite (or an earlier round) hit ENOSPC, so go
    // straight to the rewrite recovery, even with nothing new to drain.
    if progress.is_suspect() {
        recover(wal_guard).await;
        return;
    }
    // The round number is claimed in the *same* core-lock acquisition as the
    // drain (issue #279): that is what lets the consensus loop ask "which round
    // covers the mutation I just made?" and get an answer no concurrent
    // compaction can invalidate between the question and the answer. An empty
    // drain consumes no round — it persists nothing, and `PersistProgress::gate`
    // relies on the latest round being the one that took the records.
    let (records, through, round) = {
        let mut c = core.lock().expect("raftkv core poisoned");
        let (records, round) = persist_round::drain_for_round(&mut c, progress);
        (records, c.last_log_index(), round)
    };
    let Some(round) = round else {
        debug_assert!(records.is_empty());
        return;
    };
    // Both WAL flavours reduce to one `io::Result`; on success it carries the
    // private path's encoded round (`None` on the shared path), which the
    // success bookkeeping below needs. Every other local of the write (the
    // `append` buffer, and on failure the encoded round) is dropped at the end
    // of this block, i.e. before any recovery parks (issue #1331).
    let (what, written): (&str, std::io::Result<Option<Vec<u8>>>) = if let Some(shared) = shared {
        (
            "shared wal append",
            shared
                .append_tagged(env, wal, tablet, &records)
                .await
                .map(|()| None),
        )
    } else {
        // Issue #1092: ONE `append` for the whole round, not one per record.
        // The WAL is line-framed, so the concatenation is byte-identical to
        // the per-record sequence; what changes is the cost model. A round
        // is one physical write + one `fsync` (exactly what the `SharedWal`
        // branch above already does), so a 512-entry `AppendEntries` batch
        // costs a slow disk two latencies, not 513 — per-record appends made
        // a joining learner's persist round for one MAX_APPEND_ENTRIES_BATCH
        // batch outlast the whole run on a slow-disk `SimEnv` node (and, on
        // `ProdEnv`, cost one `open` + `write` + `flush` per record).
        //
        // Issue #1132: the previous round's sync marker (if its fsync
        // succeeded) rides at the front of this same `append` — never its own
        // append under `wal_lock` (see `animus_control::persist::SyncMarkerState`).
        let mut buf = wal_lock
            .markers()
            .take_marker(env, &animus_control::persist::CONTROL_WAL, wal)
            .await;
        let mut record_bytes = Vec::new();
        for record in &records {
            record_bytes.extend(PersistedState::encode_record(record));
        }
        buf.extend_from_slice(&record_bytes);
        let io = async {
            env.append(wal, &buf).await?;
            env.sync(wal).await
        }
        .await;
        ("wal write", io.map(|()| Some(record_bytes)))
    };
    match written {
        Ok(None) => metrics.incr(Metric::CpSharedWalSyncs),
        Ok(Some(record_bytes)) => {
            wal_lock.markers().mark_synced();
            // Issue #1116: a compaction rewrite staging its replacement outside
            // the lock must re-append this durable round before it swaps (the
            // records, not the piggybacked marker, which describes the live file).
            wal_lock.tail().push(&record_bytes);
        }
        Err(e) => {
            if animus_env::is_storage_full(&e) && !halted.load(Ordering::SeqCst) {
                // ENOSPC: the file's tail is now unknown (a torn partial
                // append, or bytes a failed fsync may have dropped), so it is
                // marked suspect and rewritten from the in-memory log onto a
                // fresh file once space returns. Never retry the fsync on this
                // file and assume success (fsyncgate). The round is NOT marked
                // durable and nothing is acked until that rewrite lands.
                tracing::error!(error = %e, "raftkv {what} hit ENOSPC; group is StorageFull until the WAL is rewritten");
                progress.mark_suspect();
                // Issue #1331: this future parks inside `recover_kv_wal` for as
                // long as the disk stays full, and an async fn's locals live
                // until it returns. The failed round's records are subsumed by
                // the recovery image, so release them first instead of pinning
                // them -- per stalled group -- for the whole ENOSPC.
                drop(records);
                recover(wal_guard).await;
                return;
            }
            assert!(
                halted.load(Ordering::SeqCst),
                "raftkv {what} failed while running: {e}"
            );
            return;
        }
    }
    // Durable now: advance the log watermark and the round watermark under one
    // acquisition, then release whatever the consensus loop buffered on this
    // round (`complete_drain` wakes it).
    {
        let mut c = core.lock().expect("raftkv core poisoned");
        c.mark_durable_through(through);
        progress.complete_drain(round);
    }
    apply_signal.notify();
}

/// Rewrite a suspect per-tablet WAL from the group's in-memory log onto a
/// fresh file and clear the `StorageFull` state — see
/// [`persist_round::recover_suspect_wal`]. The write is `Disk::replace` on the
/// per-group-file path (a temp file + rename: new descriptor, a torn tail
/// simply disappears) and the coordinator's whole-file `compact_group` on the
/// shared-WAL path (which replaces this tablet's cached tail with the image and
/// rewrites the one shared file from every tablet's tail). A non-ENOSPC
/// failure of the rewrite is a real durability fault and stays a hard panic
/// (tolerated only while `halted`).
#[allow(clippy::too_many_arguments)] // mirrors `persist_wal`'s own parameter list
async fn recover_kv_wal<E: Env>(
    env: &E,
    wal: &str,
    core: &Arc<Mutex<KvCore>>,
    wal_lock: &FairMutex,
    progress: &PersistProgress,
    halted: &AtomicBool,
    shared: Option<&SharedWal<KvCommand, KvState>>,
    tablet: TabletId,
    metrics: &MetricsHandle,
) {
    let result = persist_round::recover_suspect_wal(
        env,
        core,
        wal_lock,
        progress,
        halted,
        || persist_round::probe_free_space(env, wal),
        |image: Vec<animus_control::persist::WalRecord<KvCommand, KvState>>| async move {
            if let Some(shared) = shared {
                let r = shared.compact_group(env, wal, tablet, image).await;
                if r.is_ok() {
                    metrics.incr(Metric::CpSharedWalGcRewrites);
                }
                r
            } else {
                let mut buf = Vec::new();
                for record in &image {
                    buf.extend(PersistedState::encode_record(record));
                }
                // Only the encoded bytes are written: free the image clone
                // before the (possibly long) write, not after it (issue #1331).
                drop(image);
                let r = env.replace(wal, &buf).await;
                if r.is_err() {
                    // Free the half-written temp sibling so the space it holds
                    // can return to the volume.
                    let _ = env.remove(&format!("{wal}.tmp")).await;
                }
                r
            }
        },
    )
    .await;
    if let Err(e) = result {
        assert!(
            halted.load(Ordering::SeqCst),
            "raftkv wal recovery (free-space probe or image rewrite) failed while running: {e}"
        );
    }
}

/// Whether `key` falls inside any range this group has already sealed
/// (ADR 0018 §2 amendment): a `Seal` entry applies before every entry
/// ordered after it, so `sealed` only ever needs entries seen so far in this
/// pass (plus whatever the group-start rebuild found) — never the whole
/// group's history looked up freshly each time.
fn is_sealed(sealed: &[(KeyRange, HlcTimestamp)], key: &[u8]) -> bool {
    sealed.iter().any(|(range, _)| range.contains(key))
}

/// Assert that `ts` is strictly greater than every `ts` this group has
/// applied so far (the log-order-monotonicity invariant the whole HLC/
/// witnessing design rests on — see `hlc.rs` and `seal.rs`'s module docs).
/// `None` (the very first non-`NoOp` entry applied since this apply task
/// started, including right after a restart) is trivially satisfied — a
/// fresh `Hlc` at `HlcTimestamp::zero()` could otherwise collide with a
/// same-instant first entry. **A failure here means the witnessing chain is
/// broken**: either a leader change didn't witness its predecessor's last
/// entry, or two leaders minted concurrently without one witnessing the
/// other — a correctness bug, not a recoverable condition, so this is a hard
/// `assert!`, matching `hlc::pack`'s own doctrine.
///
/// The name of the [`KvCommand`] variant being applied, purely for
/// [`assert_ts_monotonic`]'s panic context — a bare "HLC ts didn't exceed
/// the last applied" was undiagnosable live (found debugging a stale-
/// `InstallSnapshot` rewind, see `RaftCore::handle_install_snapshot`'s own
/// doc). Exhaustive over the enum so a future variant fails to compile here
/// rather than silently reporting "unknown".
fn kv_command_variant_name(c: &KvCommand) -> &'static str {
    match c {
        KvCommand::Put { .. } => "Put",
        KvCommand::Batch { .. } => "Batch",
        KvCommand::KindBatch { .. } => "KindBatch",
        KvCommand::KindEval { .. } => "KindEval",
        KvCommand::KindEvalBatch { .. } => "KindEvalBatch",
        KvCommand::SeedBatch { .. } => "SeedBatch",
        KvCommand::Delete { .. } => "Delete",
        KvCommand::Cas { .. } => "Cas",
        KvCommand::Freeze { .. } => "Freeze",
        KvCommand::SplitTablet { .. } => "SplitTablet",
        KvCommand::ReadCeiling { .. } => "ReadCeiling",
        KvCommand::TxnStage { .. } => "TxnStage",
        KvCommand::TxnCommit { .. } => "TxnCommit",
        KvCommand::TxnAbort { .. } => "TxnAbort",
        KvCommand::TxnCommitSealChecked { .. } => "TxnCommitSealChecked",
        KvCommand::TxnAbortSealChecked { .. } => "TxnAbortSealChecked",
        KvCommand::TxnResolve { .. } => "TxnResolve",
        KvCommand::TxnSettle { .. } => "TxnSettle",
        KvCommand::TxnReap { .. } => "TxnReap",
        KvCommand::NoOp => "NoOp",
    }
}

/// The last ts-carrying entry this apply task applied, alongside
/// `max_applied_ts` — `(log index, term, KvCommand variant name)`. Threaded
/// exactly like `max_applied_ts` (this apply task's own sequential,
/// single-writer bookkeeping, reset to `None` at the same points), purely so
/// an `assert_ts_monotonic` panic can report what immediately preceded it
/// without re-deriving it from the log, which may already be compacted past
/// that point by the time anyone reads the panic.
type LastAppliedTsEntry = Option<(u64, u64, &'static str)>;

fn assert_ts_monotonic(
    max_applied_ts: &mut Option<HlcTimestamp>,
    last_applied_ts_entry: &mut LastAppliedTsEntry,
    ts: HlcTimestamp,
    index: u64,
    term: u64,
    variant: &'static str,
) {
    if let Some(prev) = *max_applied_ts {
        assert!(
            ts > prev,
            "raftkv apply: HLC ts {ts:?} did not strictly exceed the last applied {prev:?} — \
             the witnessing chain is broken (a leader change or concurrent leader failed to \
             witness a predecessor's timestamp) [this_entry=(index={index}, term={term}, \
             variant={variant}) prev_entry={last_applied_ts_entry:?}]"
        );
    }
    *max_applied_ts = Some(ts);
    *last_applied_ts_entry = Some((index, term, variant));
}

/// The exact dual of [`materialize_derived`]'s own key completion (`prefix
/// || hlc::pack(ts) || ordinal`, issue #852): recovers a `KIND_CHANGE`
/// record's own `(ts, ordinal)` from its **logical** key (post-
/// [`StorageScope::strip_in_range`]). `None` on a malformed/too-short
/// suffix — an engine-internal key this crate itself wrote should never be
/// malformed, mirroring `seal.rs`/`ceiling.rs`'s "defensive read" doctrine.
/// A small in-crate duplicate of `animusd::index_drain::record_hlc_ordinal`
/// (that crate decodes the identical suffix from the *physical* key
/// `hot_read` reads back over the wire) — kept local rather than shared
/// since [`scan_hot_change_max`]'s boot-time seed (issue #859) is this
/// crate's only consumer, and the encoding itself already has exactly one
/// source of truth: `materialize_derived`'s own key-building code.
fn decode_change_suffix(key: &[u8]) -> Option<(HlcTimestamp, u32)> {
    const ORDINAL_BYTES: usize = 4;
    const HLC_BYTES: usize = 8;
    let suffix_start = key.len().checked_sub(HLC_BYTES + ORDINAL_BYTES)?;
    let ts = cursor::decode_watermark(&key[suffix_start..suffix_start + HLC_BYTES])?;
    let ordinal = u32::from_be_bytes(key[suffix_start + HLC_BYTES..].try_into().ok()?);
    Some((ts, ordinal))
}

/// [`RaftKvNode::hot_change_max`]'s boot-time seed (issue #859): one bounded
/// scan of `KIND_CHANGE`'s own scope, decoding every record's key suffix to
/// find the `(ts, ordinal)` of the highest one — the identical maximum
/// `animusd::index_drain::hot_read`'s own decode-sort-truncate would find,
/// computed once here (via a plain `max()` fold, no allocation/sort) so
/// every `GetShardIterator{LATEST}` call afterward is an `Arc<Mutex<_>>`
/// read instead. Paid exactly once per group start, alongside `sealed`/
/// `committed_ceiling`/`txn_tracker`'s own rebuild-at-start scans (`drive`'s
/// doc). `None` for a tablet that has never materialized a change record —
/// including a fresh `StorageScope::whole()` group, which
/// [`pending_changes`](RaftKvNode::pending_changes)'s identical `end`-less
/// guard also treats as empty.
async fn scan_hot_change_max<S: StorageEngine>(
    storage: &S,
    kind_scopes: &[StorageScope; ALL_KINDS.len()],
) -> Option<(HlcTimestamp, u32)> {
    let scope = &kind_scopes[KIND_CHANGE as usize];
    let (start, end) = scope.physical_bounds();
    let end = end?;
    storage
        .scan(&start, &end)
        .await
        .ok()
        .into_iter()
        .flatten()
        .filter_map(|(k, vv)| {
            let logical = scope.strip_in_range(&k)?;
            match txn::decode_envelope(&vv.value) {
                txn::Envelope::Committed(_) => decode_change_suffix(logical),
                txn::Envelope::Intent { .. } => None,
            }
        })
        .max()
}

/// **The one shared "materialize derived writes at this ts" helper (ADR
/// 0046 binding decision)** — `KvCommand::KindBatch`'s apply arm and
/// `KvCommand::TxnResolve`'s commit branch both call this and only this,
/// so their output is byte-identical for identical payloads. Queues every
/// `(kind, key, value)` write (`None` = tombstone) into `pending` at
/// `hlc::pack(ts)`, then — if `change_log` is present — completes each
/// record's key as `prefix || hlc::pack(ts) || ordinal` (issue #852) and
/// queues it too, in [`KIND_CHANGE`]'s scope.
/// `ts` is always the caller's OWN entry's commit timestamp: `KindBatch`
/// passes its own entry's `ts`; `TxnResolve` passes the *resolve* entry's
/// `ts` (never the transaction's `commit_ts`, and never the stage's `ts` —
/// see `txn::TxnWrite`'s doc and ADR 0018 §2's B1 amendment for why a
/// change record must be keyed by the entry that actually fixes its
/// position in this tablet's own commit order). An unknown row kind is
/// skipped with a warning, never guessed at — the same discipline
/// `KindBatch`'s own arm already had before this extraction.
///
/// **`ordinal` (issue #852 fix).** `ts` alone is not a unique key for a
/// change-log record: every record sharing one commit shares the identical
/// `ts` — either because ONE call's own `change_log` slice carries several
/// (a marker-table `KindBatch`), or because `KvCommand::TxnResolve`'s
/// commit branch calls this function ONCE PER RESOLVED KEY in a loop, all
/// at the SAME resolve entry's `ts` (a multi-key `TransactWriteItems`
/// commit — this is issue #852's actual concrete trigger, and the reason
/// `starting_ordinal`/the return value exist at all: a single call's own
/// internal `change_log.iter().enumerate()` alone cannot see across
/// separate calls in that loop). A `GetRecords`/`GetShardIterator` page
/// boundary landing inside such a tie used to be indistinguishable from
/// "already delivered," permanently dropping every record still on the far
/// side of it.
///
/// The fix widens the record's own key/cursor to `(packed_hlc, ordinal)`:
/// `ordinal` starts at the caller-supplied `starting_ordinal` and increments
/// once per record actually completed by `change_log` — deterministic and
/// coordination-free, since every replica applies the identical writes in
/// the identical order for the identical entry. It is appended to the
/// completed key immediately after the packed HLC (`prefix || hlc::pack(ts)
/// || ordinal`, big-endian, 4 bytes) — the physical key stays the one true
/// source of a record's own position, so a sealed-segment read and a
/// hot-tail scan agree by construction. Returns the ordinal the NEXT call
/// in the same logical entry should start from (`starting_ordinal +
/// change_log.len()`) — every caller that materializes more than one
/// record for the SAME `ts` across more than one call (`TxnResolve`'s own
/// loop) must thread this return value back in as the next call's
/// `starting_ordinal`; a caller that materializes its whole `change_log` in
/// one call (`KindBatch`'s own arm, the stage-marker batch) always passes
/// `0` and may discard the return value. See `animus_cp_data::segment`'s
/// own module doc for the full design and `animusd::index_drain`/
/// `animusd::dynamo_streams` for the reader side.
#[must_use]
fn materialize_derived(
    kind_scopes: &[StorageScope; ALL_KINDS.len()],
    writes: &[KindWrite],
    change_log: &[(Vec<u8>, Vec<u8>)],
    ts: HlcTimestamp,
    pending: &mut Vec<MergeOp>,
    starting_ordinal: u32,
) -> u32 {
    for (kind, key, value) in writes {
        let Some(kscope) = kind_scopes.get(*kind as usize) else {
            tracing::warn!(
                kind,
                "materialize_derived: write of unknown row kind skipped"
            );
            continue;
        };
        let physical = kscope.physical(key);
        match value {
            Some(v) => pending.push(MergeOp::put(
                physical,
                txn::encode_committed(v),
                hlc::pack(ts),
            )),
            None => pending.push(MergeOp::tombstone(physical, hlc::pack(ts))),
        }
    }
    // Each change-log record's key is completed here, with THIS caller's
    // commit timestamp — the only one that agrees with this entry's
    // position in the log (ADR 0041 §4a / ADR 0046 principle 1) — plus this
    // record's own `ordinal`, counting up from `starting_ordinal` (issue
    // #852): several records sharing this `ts` (a multi-key
    // `TransactWriteItems` resolve, spread across several calls to this
    // function, or a marker-table batch's own single call) also have
    // per-item prefixes that are NOT guaranteed distinct — two items
    // sharing a partition key differ only by sort key, which the
    // change-log prefix does not carry — so `ordinal` is what keeps every
    // completed key unique regardless, closing that collision too.
    for (i, (prefix, record)) in change_log.iter().enumerate() {
        let ordinal = starting_ordinal
            .checked_add(u32::try_from(i).expect(
                "materialize_derived: a single call's change_log carries far fewer than 2^32 records",
            ))
            .expect("materialize_derived: ordinal overflow — an entry minted far more than 2^32 change records");
        let mut key = prefix.clone();
        key.extend_from_slice(&hlc::pack(ts).to_be_bytes());
        key.extend_from_slice(&ordinal.to_be_bytes());
        pending.push(MergeOp::put(
            kind_scopes[KIND_CHANGE as usize].physical(&key),
            txn::encode_committed(record),
            hlc::pack(ts),
        ));
    }
    starting_ordinal
        .checked_add(u32::try_from(change_log.len()).expect(
            "materialize_derived: a single call's change_log carries far fewer than 2^32 records",
        ))
        .expect("materialize_derived: ordinal overflow — an entry minted far more than 2^32 change records")
}

/// Folds one just-materialized change-log write into [`RaftKvNode::
/// hot_change_max`]'s shared cache (issue #859) — called at every
/// `materialize_derived` call site whose `change_log` was non-empty, with
/// that entry's own `ts` and the highest ordinal it just wrote
/// (`next_ordinal - 1`, `materialize_derived`'s own return value minus
/// one). Takes the `max()` against whatever is already cached rather than
/// unconditionally overwriting: `ts` only increases monotonically *across*
/// applied entries (`assert_ts_monotonic`), but `TxnResolve`'s own commit
/// loop can call `materialize_derived` more than once for the SAME entry's
/// `ts`, each with a growing `ordinal` (`materialize_derived`'s own doc) —
/// tuple `Ord` compares `ts` first, so `max()` is correct regardless of
/// call order and never needs a caller to know whether it holds an entry's
/// LAST call.
fn note_hot_change_write(
    hot_change_max: &Arc<Mutex<Option<(HlcTimestamp, u32)>>>,
    ts: HlcTimestamp,
    max_ordinal: u32,
) {
    let mut guard = hot_change_max.lock().expect("hot change max poisoned");
    let candidate = (ts, max_ordinal);
    *guard = Some(guard.map_or(candidate, |existing| existing.max(candidate)));
}

/// The logical `KIND_BASE` key of one item, given its identity alone —
/// `partition_token(escape(pk)) || escape(pk) || sk` (ADR 0022): the ADR
/// 0022 partition token this crate derives (via `animus-tablet`, which
/// `animus-item` deliberately does not depend on) prepended to
/// `animus_item::storage_key`'s within-table key. Shared by
/// [`RaftKvNode::propose_kind_eval`] (to mint this write's `ts` against the
/// same key `mint_pushed`'s overlap check needs) and `KvCommand::
/// KindEval`'s apply arm (to know which physical row to read/gate against).
fn kind_eval_base_key(pk: &AttributeValue, sk: Option<&AttributeValue>) -> Vec<u8> {
    let mut key = animus_tablet::partition_token(&animus_item::storage_key(pk, None)).to_vec();
    key.extend_from_slice(&animus_item::storage_key(pk, sk));
    key
}

/// The outcome of [`evaluate_kind_eval`] — the pure decision half of
/// [`KvCommand::KindEval`]'s apply arm, factored out so it is directly
/// unit-testable with no engine/`Env` in sight (the arm itself owns
/// everything I/O-shaped: the current-value read and the actual merge).
#[derive(Debug, PartialEq, Eq)]
enum KindEvalDecision {
    /// The write evaluated cleanly: `writes`/`change_log` are exactly what
    /// [`materialize_derived`] needs, and `old`/`new` are the leader-local
    /// result payload (ADR 0054 mechanism 3).
    Applied {
        writes: Vec<KindWrite>,
        change_log: (Vec<u8>, Vec<u8>),
        old: Option<Item>,
        new: Option<Item>,
        /// The MREC stamp the base row was written with: `Some` exactly when
        /// the entry's `WriteSchema::mrec` is `Some` (a local write stamped
        /// by [`animus_item::MrecVersion::next_local`], or a replicated
        /// record's own stamp written verbatim); `None` for every ordinary
        /// table, whose base row stays byte-identical to the pre-MREC
        /// encoding.
        new_ver: Option<animus_item::MrecVersion>,
    },
    /// ADR 0075 G-d M2: a [`KindEvalOp::Replicate`] whose stamp does not beat
    /// the stored one (last-writer-wins: `ver <= stored`, including the
    /// idempotent equal re-delivery). **No writes of any kind** — not even a
    /// change record: the receiver's streams/PITR/GSI drain see nothing for a
    /// record that changed nothing. `current` is the item as stored (the
    /// leader-local result's `old == new`).
    Superseded { current: Option<Item> },
    /// `condition` evaluated to `Ok(false)` — an ordinary
    /// `ConditionalCheckFailedException`-shaped no-op.
    ConditionFailed,
    /// `condition` evaluated to `Err` (a domain violation, e.g. `size()` on
    /// the wrong type), or `op`'s `Update` folded via
    /// [`animus_item::apply_update`] and that returned `Err` — see
    /// [`KindBatchOutcome::Rejected`]'s own doc for the full account of
    /// the two cases this covers.
    Rejected { code: String, message: String },
}

/// Test-only negative-control switch for the G-d MREC corpus (ADR 0075 section
/// 4.9, `animusd`'s `sim_world_mrec_corpus`): `true` makes a replicated record
/// apply by arrival order (last delivered wins) instead of last-writer-wins on
/// the stamp, proving the corpus oracle detects a broken LWW rule. A
/// thread-local, so it scopes to one simulated test (`SimEnv` runs on the
/// calling thread); it is always `false` in production (never set outside the
/// corpus's own negative control).
#[doc(hidden)]
pub mod mrec_test_switch {
    use std::cell::Cell;

    thread_local! {
        static LWW_BY_ARRIVAL: Cell<bool> = const { Cell::new(false) };
    }

    /// Arm (`true`) or disarm the arrival-order apply for this thread.
    pub fn set_lww_by_arrival(on: bool) {
        LWW_BY_ARRIVAL.with(|c| c.set(on));
    }

    pub(crate) fn lww_by_arrival() -> bool {
        LWW_BY_ARRIVAL.with(Cell::get)
    }
}

/// The pure evaluation core of [`KvCommand::KindEval`]'s apply arm (ADR
/// 0054 step 2): given the schema slice the entry carries, the item's
/// identity, its OWN partition token (`token_prefix`), the current item
/// read from the engine in commit order, the operation, and an optional
/// client condition, decide what this write does. No I/O, no clock, no
/// RNG — a pure function of its arguments, which is what makes every
/// replica's decision identical by construction.
#[allow(clippy::too_many_arguments)] // one item write's full identity + before/after, mirrors kind_writes_for_item
fn evaluate_kind_eval(
    schema: &WriteSchema,
    pk: &AttributeValue,
    sk: Option<&AttributeValue>,
    token_prefix: &[u8],
    old: Option<Item>,
    stored_ver: Option<animus_item::MrecVersion>,
    op: &KindEvalOp,
    condition: Option<&ConditionExpression>,
    ttl_expired: bool,
) -> KindEvalDecision {
    // ADR 0075 G-d M2: a replicated MREC record is **unconditional** (the
    // shipper never sets a condition; one that rides anyway is ignored by
    // construction) and is decided by last-writer-wins on the stored stamp
    // alone, before anything else is evaluated.
    if let KindEvalOp::Replicate { item, ver } = op {
        // A replicate only makes sense on an MREC table. The proposer builds
        // the receiver's own `WriteSchema` (so `mrec` is `Some` on every
        // legitimate one); a deterministic rejection, never a panic or a
        // versioned row on a table that is not MREC.
        if schema.mrec.is_none() {
            return KindEvalDecision::Rejected {
                code: "ValidationException".to_owned(),
                message: "MREC replicate on a table that is not an MREC global table".to_owned(),
            };
        }
        if !ver.supersedes(stored_ver) && !mrec_test_switch::lww_by_arrival() {
            return KindEvalDecision::Superseded { current: old };
        }
        return kind_eval_applied(
            schema,
            pk,
            sk,
            token_prefix,
            old,
            item.clone(),
            Some(*ver),
            ttl_expired,
        );
    }
    if let Some(cond) = condition {
        match cond.evaluate(old.as_ref()) {
            Ok(true) => {}
            Ok(false) => return KindEvalDecision::ConditionFailed,
            Err(e) => {
                return KindEvalDecision::Rejected {
                    code: "ValidationException".to_owned(),
                    message: e.message,
                };
            }
        }
    }
    let new = match op {
        KindEvalOp::Put(item) => Some(item.clone()),
        KindEvalOp::Delete => None,
        KindEvalOp::Replicate { .. } => unreachable!("handled above"),
        KindEvalOp::Update { key_item, actions } => {
            let base = old.clone().unwrap_or_else(|| key_item.clone());
            match animus_item::apply_update(base, actions) {
                Ok(item) => Some(item),
                Err(e) => {
                    return KindEvalDecision::Rejected {
                        code: e.code.to_owned(),
                        message: e.message,
                    };
                }
            }
        }
    };
    // ADR 0075 G-d M2: a local write on an MREC table stamps its row from the
    // frozen `WriteSchema::mrec` and the stored stamp — a pure function of
    // `(entry, engine state)`, so every replica writes identical bytes.
    let new_ver = schema
        .mrec
        .map(|m| animus_item::MrecVersion::next_local(stored_ver, m.wall_ms, m.region_id));
    kind_eval_applied(schema, pk, sk, token_prefix, old, new, new_ver, ttl_expired)
}

/// The shared tail of [`evaluate_kind_eval`]: encode the base row (versioned
/// iff `new_ver` is `Some`) and derive every companion write and the change
/// record through `animus_item::derive_kind_writes` — the one derivation
/// every writer shares, so LSI rows, change-log images, Streams and PITR see
/// a replicated write exactly as they see a local one.
#[allow(clippy::too_many_arguments)] // one item write's full identity + before/after
fn kind_eval_applied(
    schema: &WriteSchema,
    pk: &AttributeValue,
    sk: Option<&AttributeValue>,
    token_prefix: &[u8],
    old: Option<Item>,
    new: Option<Item>,
    new_ver: Option<animus_item::MrecVersion>,
    ttl_expired: bool,
) -> KindEvalDecision {
    let base_value = match (&new, new_ver) {
        (Some(item), None) => animus_item::encode_stored_item(item),
        (None, None) => animus_item::encode_tombstone(),
        (Some(item), Some(ver)) => animus_item::encode_stored_item_versioned(item, ver),
        (None, Some(ver)) => animus_item::encode_tombstone_versioned_keyed(ver, pk, sk),
    };
    let derived = animus_item::derive_kind_writes(
        schema,
        pk,
        sk,
        token_prefix,
        base_value,
        old.as_ref(),
        new.as_ref(),
        ttl_expired,
        KIND_BASE,
        KIND_LSI,
    );
    KindEvalDecision::Applied {
        writes: derived.writes,
        change_log: derived.change_log,
        old,
        new,
        new_ver,
    }
}

/// ADR 0046 A1: every kind-write key a [`txn::TxnWrite`] stages must lead
/// with `base_key`'s own partition token (ADR 0022) — see the call sites'
/// doc for why this is checked, not assumed. `base_key` shorter than a full
/// token is itself invalid (every real data-plane key leads with one).
fn kind_writes_token_valid(base_key: &[u8], kind_writes: &[KindWrite]) -> bool {
    let tb = animus_tablet::TOKEN_BYTES;
    base_key.len() >= tb
        && kind_writes
            .iter()
            .all(|(_, kk, _)| kk.len() >= tb && kk[..tb] == base_key[..tb])
}

/// ADR 0049 §3: a [`txn::TxnWrite`]'s `stage_marker` prefix must lead with
/// its own base key's partition token, exactly like
/// [`kind_writes_token_valid`]'s rule for kind-write keys and for the
/// identical reason — the stage entry's `fence` covers `base_key`, so a
/// token-matching marker key sits at the same tablet-range position; an
/// arbitrary (wire-reachable, via `ClientRequest::TxnPrepare`) prefix could
/// otherwise land a change-log row outside this tablet's own declared range.
/// Validated, never assumed; a miss folds into the same structural `Fenced`
/// outcome bucket.
fn stage_marker_token_valid(base_key: &[u8], stage_marker: Option<&(Vec<u8>, Vec<u8>)>) -> bool {
    let tb = animus_tablet::TOKEN_BYTES;
    stage_marker.is_none_or(|(prefix, _)| {
        base_key.len() >= tb && prefix.len() >= tb && prefix[..tb] == base_key[..tb]
    })
}

/// The [`txn::TxnWrite::change_log`] twin of [`stage_marker_token_valid`]
/// (ADR 0049 Train A rung 4): the resolve-time change record's key prefix is
/// staged through the identical wire-reachable payload
/// (`ClientRequest::TxnPrepare`) as `kind_writes`/`stage_marker`, yet was
/// the one of the three that went unvalidated — `TxnResolve` completes
/// `change_log`'s key with its own `ts` and writes it wherever the staged
/// prefix points, so a mis-tokened prefix could land a change-log row
/// outside the anchor's own tablet range long after the stage's fence check
/// passed. Same rule, same structural `Fenced` bucket, validated at stage
/// (the serialization point that admits the payload), never at resolve
/// (which must stay able to finish any stage that was admitted).
fn change_log_token_valid(base_key: &[u8], change_log: Option<&(Vec<u8>, Vec<u8>)>) -> bool {
    let tb = animus_tablet::TOKEN_BYTES;
    change_log.is_none_or(|(prefix, _)| {
        base_key.len() >= tb && prefix.len() >= tb && prefix[..tb] == base_key[..tb]
    })
}

/// ADR 0054 step 4a: a [`txn::PendingTxnWrite`]'s own `pk`/`sk` must derive
/// exactly the base key its enclosing [`txn::TxnWrite`] carries — checked
/// here (a validated rejection, folding into the same structural `Fenced`
/// bucket as the token checks above), never assumed, since `key` and
/// `pending` are independently wire-reachable via `ClientRequest::
/// TxnPrepare`. Mirrors `KvCommand::KindEval`'s own apply arm, which derives
/// its base key fresh from `pk`/`sk` rather than trusting a leader-computed
/// one for the identical reason.
fn pending_base_key_matches(base_key: &[u8], p: &txn::PendingTxnWrite) -> bool {
    let token = animus_tablet::partition_token(&animus_item::storage_key(&p.pk, None));
    let mut expected = token.to_vec();
    expected.extend_from_slice(&animus_item::storage_key(&p.pk, p.sk.as_ref()));
    expected == base_key
}

/// Logged-warning cap for [`surface_suspicious_merge_noop`] (below): the
/// [`Metric`] counters there are always incremented (cheap, unconditional),
/// but a genuinely-reoccurring bug logging one line per applied entry would
/// flood the log with no signal past the first handful — capped so the
/// first occurrences are loud without a live incident drowning everything
/// else out. Threaded per apply task, like `max_applied_ts`/`sealed` — this
/// task is this group's sole writer, so a plain `&mut u32` needs no atomic.
const SUSPICIOUS_MERGE_NOOP_LOG_CAP: u32 = 20;

/// **Part B of the ADR 0018 §2 write-loss amendment (the seatbelt).**
/// Surface a `storage.merge`/`merge_tombstone` call that returned
/// `Ok(false)` ("did not take effect") at one of the three apply-arm sites
/// that used to discard that bool outright via `.expect(..)`
/// (`TxnStage`'s intent write, `TxnResolve`'s commit/abort-restore writes,
/// `Cas`'s swap) — sites whose *caller-visible* outcome
/// (`StageOutcome::Staged`, a resolved commit/abort, a decided CAS) is
/// computed independently of whether the merge itself actually landed.
/// `StorageEngine::merge`'s silent per-key-LWW no-op contract was designed
/// for the deleted leaderless-AP plane's stale-replay tolerance (ADR 0001,
/// gone under ADR 0019); every one of this CP plane's callers instead
/// assumes a write its own gating logic accepted genuinely lands, so a
/// silent `false` here is exactly the class of failure Bug 3 (acked
/// participant writes silently lost) hid in — see the amendment for the
/// full mechanism (the real root cause was `ClientCtx::recovery_resolve`'s
/// table-only grouping misrouting a resolve to the wrong tablet, closed at
/// the source in `animusd`, with `KvCommand::TxnResolve`'s own `fence` as
/// the structural seatbelt against a repeat — see that variant's doc; this
/// function closes the class so the *next* bug shaped like it can't hide
/// the same way).
///
/// **Why this can't be a bare, unconditional panic/hard-assert.** Apply
/// arms can legitimately re-run after a crash: WAL recovery replays this
/// group's log tail unconditionally (`drive`'s doc), and the *engine*'s own
/// durability can lead the *driver*'s in-memory bookkeeping — `max_applied_
/// ts`/`engine_applied` both start fresh "each time this task starts,
/// including after a restart" (`apply_loop`'s doc) — so re-applying an
/// entry the engine already durably reflects from before this process
/// started is expected, and `merge` correctly no-ops on it (the identical
/// value, at the identical version, is already there). A bare assert here
/// would turn every ordinary restart-and-replay into a crash loop.
///
/// **The replay-safe distinguisher.** `recovered_baseline_version` is
/// `storage.latest_version()` captured **once**, at this apply task's own
/// start, before it has applied (or this process has minted) anything —
/// the engine-durable high-water mark a WAL replay can explain a no-op
/// against. `entry_version` (this specific merge's own version — the same
/// value [`assert_ts_monotonic`] already checked strictly increases in log
/// order) at or below that baseline is structurally indistinguishable from
/// an ordinary post-crash replay and is *not* surfaced loudly. Strictly
/// above it, a no-op is **provable**, not merely suspicious: this group's
/// own witnessing chain guarantees a fresh mint already exceeds
/// `storage.latest_version()` as observed at group start (`start_inner`'s
/// group-start witness, `drive`'s doc), so nothing this process could
/// legitimately mint after that point should ever collide with — let alone
/// lose to — a version already sitting in the engine, unless the value that
/// beat it got there via exactly Bug 3's mechanism (or a sibling of it this
/// seatbelt exists to also catch, present or future).
fn surface_suspicious_merge_noop(
    metrics: &MetricsHandle,
    log_budget: &mut u32,
    site: &'static str,
    key: &[u8],
    entry_version: Version,
    recovered_baseline_version: Version,
) {
    metrics.incr(Metric::CpMergeTookNoEffect);
    if entry_version <= recovered_baseline_version {
        return; // explainable by an ordinary WAL-replay re-application
    }
    metrics.incr(Metric::CpMergeTookNoEffectUnexplained);
    if *log_budget > 0 {
        *log_budget -= 1;
        tracing::warn!(
            site,
            key = ?key,
            entry_version,
            recovered_baseline_version,
            "raftkv: apply-time merge silently took no effect on a write this apply arm's own \
             control flow already treated as landed — not explainable by WAL replay (this \
             entry's own version exceeds the engine-durable watermark recovered at this apply \
             task's start), so this is a provable, live invariant violation — see ADR 0018 §2's \
             write-loss amendment"
        );
    }
    // FIXME(PR3 WIP): a `debug_assert!` here was found to fire on legitimate,
    // documented scenarios this design didn't account for (e.g. same-txn
    // re-staging / an application-level client retry landing an identical
    // entry a second time within the *same* process lifetime, well after
    // `recovered_baseline_version` — not a node restart at all) — see the
    // in-progress investigation notes. Metrics + a capped warn log only,
    // until the fresh-vs-replay distinguisher is redesigned to also
    // recognize an idempotent identical-value re-application, not just a
    // post-restart one.
}

/// The version of `physical`'s newest record, **tombstones included**
/// (`get` hides a deleted key, so it cannot prove a later delete ran). A
/// bloom-gated point lookup on the LSM (`StorageEngine::
/// latest_version_incl_tombstone`, issue #1349), not a range scan: the apply
/// path probes every staged key and resolved marker per entry.
async fn latest_version_incl_tombstone<S: StorageEngine>(
    storage: &S,
    physical: &[u8],
) -> Option<u64> {
    StorageEngine::latest_version_incl_tombstone(storage, physical)
        .await
        .expect("raftkv replay-ahead tombstone-aware read")
}

/// Replay check for a `KindEval`/`KindEvalBatch` entry's decided key (issues
/// #1242/#1247): `true` iff the key's newest record — tombstones included —
/// carries a version **at or above** `entry_version` (the packed `ts` of the
/// entry being applied), which proves this entry or a later one already wrote
/// it. Unlike `TxnStage`'s strictly-greater check, equal counts: a `KindEval*`
/// entry's whole write set (base row, LSI/footprint rows, change record) goes
/// down in ONE atomic `merge_batch` (a single WAL record), so a base row at
/// this entry's own version proves every row of the entry landed, and
/// re-evaluating it would read its own post-state (an `Update`'s `ADD` would
/// apply twice, a `not_exists` condition would flip). `current` is the live row
/// the caller already read with `get` (a hit answers without a second read;
/// only a miss pays the tombstone-aware scan, since `get` hides a deleted key).
/// Never true on the live path (`assert_ts_monotonic`: every row is stamped at
/// an earlier entry's strictly smaller `ts`) except for a `SeedBatch`-seeded
/// key carrying a source-cluster version.
async fn key_reached_by_entry<S: StorageEngine>(
    storage: &S,
    physical: &[u8],
    current: Option<&animus_storage::VersionedValue>,
    entry_version: u64,
) -> bool {
    match current {
        Some(vv) => vv.version >= entry_version,
        None => latest_version_incl_tombstone(storage, physical)
            .await
            .is_some_and(|v| v >= entry_version),
    }
}

/// Install any received snapshot, apply committed-and-durable commands to the
/// engine in commit order, and compact when the engine has merged enough past the
/// snapshot base. **Runs on the apply task only** — off the consensus loop, so a
/// slow batch of engine merges never stalls heartbeats (the WAL rewrite runs in a
/// background task, issue #1116) /
/// append processing (the driver-liveness fix). Returns whether it did any work, so
/// the caller can back off when idle. `engine_applied` publishes engine progress
/// (linearizable reads gate on it), and `wal_lock` guards the compaction rewrite.
///
/// `hlc` witnesses every entry received this pass (WAL recovery's own
/// witnessing happens once, in `drive`, before this function is ever called —
/// see that function's doc); `sealed`/`max_applied_ts` are this apply task's
/// own sequential, single-writer bookkeeping (see `is_sealed`/
/// `assert_ts_monotonic`), threaded by the caller across calls — never
/// touched by any other task, so no `Arc`/lock is needed for either.
#[allow(clippy::too_many_arguments)] // the apply task's shared-state bundle
async fn apply_and_compact<E: Env, S: StorageEngine>(
    env: &E,
    wal: &str,
    core: &Arc<Mutex<KvCore>>,
    storage: &S,
    cas: &Arc<Mutex<CasResults>>,
    stage: &Arc<Mutex<StageOutcomes>>,
    resolve: &Arc<Mutex<ResolveOutcomes>>,
    kind_outcomes: &Arc<Mutex<KindBatchOutcomes>>,
    kind_eval_results: &Arc<Mutex<KindEvalResults>>,
    kind_eval_batch_results: &Arc<Mutex<KindEvalBatchResults>>,
    engine_applied: &AtomicU64,
    applied_watch: &AppliedWatch,
    wal_lock: &Arc<FairMutex>,
    halted: &Arc<AtomicBool>,
    metrics: &MetricsHandle,
    scope: &StorageScope,
    // `kind_scopes`: every row kind (ADR 0041 §3). Only the snapshot image
    // and its install span the whole tablet; all other work here is base-kind
    // work through `scope`.
    kind_scopes: &[StorageScope; ALL_KINDS.len()],
    tablet: u64,
    hlc: &Hlc,
    sealed: &mut Vec<(KeyRange, HlcTimestamp)>,
    max_applied_ts: &mut Option<HlcTimestamp>,
    // Threaded exactly like `max_applied_ts` (this apply task's own
    // sequential, single-writer bookkeeping) — see `LastAppliedTsEntry`'s doc.
    last_applied_ts_entry: &mut LastAppliedTsEntry,
    committed_ceiling: &AtomicU64,
    // ADR 0050 rung 5: the split-cutover freeze latch — set by
    // `KvCommand::Freeze`'s apply arm, read by the propose-side refusals
    // (`RaftKvNode::is_frozen`); re-latched at group start from the
    // whole-range seal marker (the same rebuild `sealed` gets).
    frozen: &AtomicBool,
    txn_tracker: &Mutex<TxnTracker>,
    // ADR 0018 §2 write-loss amendment (Part B): the engine-durable version
    // watermark recovered once at this apply task's own start, and this
    // task's own remaining `tracing::warn!` budget for a suspicious no-op —
    // see `surface_suspicious_merge_noop`'s doc. Threaded like `sealed`/
    // `max_applied_ts`: this apply task's own sequential, single-writer
    // bookkeeping, never touched by any other task.
    recovered_baseline_version: Version,
    suspicious_noop_log_budget: &mut u32,
    // ADR 0058 Train 2 rung 4 layer 1: raised the instant `KvCommand::
    // SplitTablet` durably applies below — see `ForkSignal`'s doc.
    fork_signal: &ForkSignal,
    // Issue #279: the shared persist-round counter. This task is the WAL's
    // *second* drainer (its compaction rewrite), so it must number and complete
    // the rounds it consumes or the consensus loop's buffered acks strand.
    persist: &PersistProgress,
    // C-05 PR 2 (ADR 0028): `Some` routes this compaction rewrite through
    // `SharedWal::compact_group` (this tablet's own cached tail replaced,
    // the whole shared file atomically rewritten from every hosted
    // tablet's own current tail) instead of `env.replace` against this
    // group's private file. See `persist_wal`'s doc for the sibling append
    // half.
    shared: Option<&SharedWal<KvCommand, KvState>>,
    // Issue #898 follow-up: owned by `apply_loop` across iterations — see
    // `COMPACT_DEFER_IDLE_CEILING`'s own doc for why this lives at the
    // driver layer rather than in `RaftCore` (a `now`-unaware pure core
    // cannot track elapsed time itself). `compact_defer_since` resets to
    // `now` every time `compact_defer_progress` (the last-observed sum of
    // `RaftCore::snapshot_chunk_advances` across every outstanding peer)
    // changes, so together they measure idle time since the last genuine
    // forward progress, never total transfer duration.
    compact_defer_since: &mut Option<Nanos>,
    compact_defer_progress: &mut Option<u64>,
    // Issue #859: the shared, incrementally-maintained cache
    // `GetShardIterator{LATEST}` reads instead of a full `hot_read` scan —
    // see `RaftKvNode::hot_change_max`'s doc. Updated in-memory at every
    // `materialize_derived` call site below whose `change_log` was
    // non-empty (`note_hot_change_write`); never written durably.
    hot_change_max: &Arc<Mutex<Option<(HlcTimestamp, u32)>>>,
    // Issue #1064 part-2 test seam — see [`CompactTuning`]'s own doc.
    compact_tuning: &CompactTuning,
    // Issue #1116: the in-flight background WAL rewrite (per-group-file path).
    rewrite: &WalRewriteSlot,
    // ADR 0073 P2-B: selects the snapshot image's frame version.
    features: &ClusterFeatures,
) -> bool {
    let mut did_work = false;

    // Install a fully-received snapshot (a follower catching up) into the engine
    // *before* applying log-tail effects, so the tail merges on top of the base.
    let pending_install = core
        .lock()
        .expect("raftkv core poisoned")
        .drain_pending_install();
    // Issue #811: whether this pass just installed a fully-received
    // snapshot — see the compaction section below, which this flag forces
    // into even though `behind` (computed from `engine_applied` vs.
    // `snapshot_index`) is typically `0` immediately after an install (both
    // are set to the same `last_index` in the same step: `engine_applied`
    // here, `snapshot_index` synchronously by `RaftCore::
    // handle_install_snapshot` on the consensus loop).
    let just_installed_snapshot = pending_install.is_some();
    if let Some((last_index, bytes)) = pending_install {
        // Issue #554: the durable applied watermark rides in the SAME
        // `merge_batch` as every row this image installs — `install_engine_
        // image` takes `last_index` for exactly this — so the watermark and
        // the data it attests to are crash-consistent: a torn write here can
        // only ever understate progress (this node re-detects `state_machine_
        // behind` and re-requests), never overstate it.
        let install_max_ts =
            install_engine_image(storage, kind_scopes, &bytes, tablet, last_index).await;
        engine_applied.fetch_max(last_index, Ordering::SeqCst);
        applied_watch.bump(last_index);
        // Belt, not the buckle: the consensus loop's own per-iteration live
        // feed (`engine_applied.load() < c.snapshot_index()`, see `drive`'s
        // doc) is what actually keeps `state_machine_behind` correct and
        // race-free — a one-shot clear here alone was tried first and
        // produced a livelock (that loop runs independently of this apply
        // task, so a response built in the gap between this install landing
        // and the loop's next iteration would otherwise still echo stale
        // `needs_snapshot: true`). This clear is now redundant with that
        // live feed but harmless (the loop overwrites it on its very next
        // iteration regardless) and gives this exact moment — right after
        // the install this node was waiting on — a head start rather than
        // waiting on the loop's own cadence.
        core.lock()
            .expect("raftkv core poisoned")
            .set_state_machine_behind(false);
        // Witnessing point (ADR 0018 §2 amendment): a snapshot can carry
        // versions this node has never seen minted, so fold in the engine's
        // new high-water mark before this node ever mints/compares again.
        //
        // **Issue #804 fix**: `storage.latest_version()` alone only reflects
        // the highest MVCC version some entry actually WROTE — a committed,
        // applied entry whose outcome wrote no row (a failed `Cas`, an
        // aborted txn, a sealed/condition-failed `KindBatch`/`KindEval`, ...)
        // carries a `ts` (`assert_ts_monotonic` runs on it) that never moves
        // `latest_version()`, and the sender's own `entries_with_tombstones`
        // scan `engine_image` builds this image from can't see it either —
        // there is no row to see. `install_max_ts` is the sender's own
        // `max_applied_ts` at image-build time, carried in the image's
        // header (`codec::encode_image`/`decode_image`)
        // instead of as a scanned row, so this fold covers exactly the case
        // `latest_version()` structurally cannot: witnessing every entry the
        // sender ever committed for this tablet, not just the ones that
        // happened to write something.
        hlc.witness(hlc::unpack(storage.latest_version()), env.now());
        if let Some(ts) = install_max_ts {
            hlc.witness(ts, env.now());
        }
        // ADR 0018 §2/PR6 corrective note: the `TxnTracker` must be rebuilt
        // from the freshly-installed image, exactly like `start_inner`
        // already does at group start, and for the identical reason
        // (`TxnTracker`'s own doc: compaction — and a snapshot install is
        // exactly that, from the receiving replica's perspective — can
        // skip straight past the individual `TxnStage`/`TxnCommit`/
        // `TxnAbort` log entries a catching-up replica would otherwise have
        // relied on to keep its tracker in sync). Before this fix, a
        // replica that caught up via `InstallSnapshot` (rather than
        // replaying every log entry individually) could be left with a
        // **stale** `pending` entry for a transaction the engine itself
        // already reflects as decided — the resolver loop would then find
        // it "Pending" forever from this replica's own (stale) tracker,
        // repeatedly re-proposing a no-op decide (harmless since the
        // duelling-decider fix above makes that safe) but never
        // transitioning it into `unresolved_decided`, so the resolver never
        // proactively resolves the participant's intent (only an on-demand
        // foreign-intent read, which doesn't consult the tracker at all,
        // would still find it). Found live by the ADR 0018 multi-tablet
        // transaction corpus's `anchor_leader_kill_early` scenario (seed
        // 3924719889167511385): a leader-killed-then-healed replica caught
        // up via snapshot install partway through a transaction's own
        // lifecycle, precisely reproducing this gap.
        #[allow(unused_mut, reason = "mutated only under feature legacy-r1-model")]
        let mut rebuilt = rebuild_txn_tracker(storage, scope).await;
        #[cfg(feature = "legacy-r1-model")]
        rebuilt.carry_model(&txn_tracker.lock().expect("txn tracker poisoned"));
        *txn_tracker.lock().expect("txn tracker poisoned") = rebuilt;
        // Issue #859 follow-up: `hot_change_max` needs the identical
        // re-seed `txn_tracker` just got, for the identical reason — an
        // `InstallSnapshot` replaces this ALREADY-RUNNING replica's whole
        // engine (`engine_image` walks every `ALL_KINDS` scope, `KIND_CHANGE`
        // included), but unlike a fresh `start_inner` boot this apply task
        // keeps running with whatever it had cached before the install, and
        // nothing else in this branch touches the cache. Left unfixed, a
        // replica that caught up via `InstallSnapshot` would keep a cache
        // reflecting only what IT locally materialized before falling
        // behind — too low — and if it later became this group's leader,
        // `GetShardIterator{LATEST}` would return a too-low position,
        // re-delivering records that already existed before the iterator
        // was minted (breaking the `LATEST` contract this whole cache
        // exists to serve correctly). `note_hot_change_write`'s own `max()`
        // fold-in (not an unconditional overwrite) keeps this correct even
        // in the (never-expected) case this replica's own cache already
        // led the sender's.
        if let Some((ts, ordinal)) = scan_hot_change_max(storage, kind_scopes).await {
            note_hot_change_write(hot_change_max, ts, ordinal);
        }
        did_work = true;
    }

    // Issue #554: while this node's own engine is behind its log's compacted
    // start, do NOT drain and merge committed log-tail effects — those
    // entries' indices are necessarily all > the OLD `snapshot_index` (that
    // is what `RaftCore::apply` buffers into `pending_apply` in the first
    // place, see its own doc), so merging them and advancing `engine_applied`
    // to their index would leapfrog straight over the still-missing prefix,
    // making a hollow engine falsely report itself caught up — precisely the
    // bug this whole mechanism exists to close. Simply leave them queued in
    // the core (`pending_apply` keeps accumulating, harmlessly — see
    // `applied.rs`'s module doc) until an install (above) closes the gap;
    // this node keeps voting/appending/committing normally in the meantime
    // (`RaftCore::apply` itself is untouched), only the async merge into the
    // engine is deferred. Applying is naturally idempotent (per-key LWW), so
    // whatever sits queued from before the gap was noticed merges harmlessly
    // once this resumes.
    let state_machine_behind = core
        .lock()
        .expect("raftkv core poisoned")
        .state_machine_behind();
    // Apply the now-durable committed commands to the engine, in commit order.
    // The packed HLC commit timestamp is the MVCC version: per-key LWW then
    // reproduces the agreed cross-group order, and re-applying on recovery is
    // idempotent (the same command always computes the same `ts`).
    let effects = if state_machine_behind {
        Vec::new()
    } else {
        core.lock().expect("raftkv core poisoned").drain_apply()
    };
    if !effects.is_empty() {
        metrics.incr_by(Metric::CpApplies, effects.len() as u64);
    }
    did_work |= !effects.is_empty();
    // Coalesce the WAL `fsync` for a run of plain Put/Delete commands: the apply
    // loop is a single sequential task, so applying each command with its own
    // `merge`/`merge_tombstone` pays one `fsync` per command (the WAL group commit
    // only coalesces *concurrent* writers — there are none here). Accumulating the
    // run into one `merge_batch` collapses it to a single sync. A command that must
    // *read* committed state (`Cas`, `Seal`) first drains the pending run so its
    // read sees those writes; `NoOp` needs no drain but we keep ordering simple by
    // leaving the run intact across it (it mutates nothing).
    let mut pending: Vec<MergeOp> = Vec::new();
    // Highest index processed this pass. `engine_applied` (the watermark
    // linearizable reads gate on) advances to it ONLY after the trailing
    // `flush_pending` below — never per-command: a Put/Delete sits un-flushed in
    // `pending`, so advancing mid-loop would claim the engine holds an index it has
    // not merged yet, letting a read gate open and observe past the engine.
    let mut max_index = 0u64;
    for (index, term, command) in effects {
        // Stall fix (reconciler group-driver-stop timing): re-check `halted`
        // at the top of EVERY entry, not only once at the top of
        // `apply_loop`'s own outer loop. Before this, a backlog of N
        // committed-not-yet-applied entries at shutdown time had to be
        // fully applied — real engine I/O per entry, including this loop's
        // own internal `flush_pending` drains for `Cas`/`Freeze`/
        // `ReadCeiling`/conditioned-`KindBatch` — before `apply_stopped`
        // could ever flip, which is exactly what let one slow stop block
        // `Reconciler::teardown`'s inline wait for the full
        // `RECLAIM_STOP_TIMEOUT` and starve every other tablet this node
        // hosts (see `host.rs`'s `RECLAIM_STOP_TIMEOUT`/`teardown` docs).
        //
        // Abandoning the rest of this pass here is always safe:
        // - `RaftKvNode::shutdown`'s own doc: `halted` is one-way — "a
        //   halted node must not be used again — restarting the tablet
        //   means a fresh `start`." So this process never applies another
        //   entry for this tablet again in its own lifetime once this branch
        //   fires; there is no "resume mid-pass later" case to protect.
        // - The remaining entries are not lost: they are still durably
        //   committed in the Raft log (that's what "effects" already means
        //   here), and a fresh `start` — this process reusing the tablet
        //   after a `Reconciler::teardown` timeout re-registers it (pre-fix
        //   behavior), or a brand new process after a real restart —
        //   rebuilds `RaftCore`'s `pending_apply` from the log/WAL and this
        //   apply task re-derives and re-drains the identical backlog from
        //   scratch. Applying is idempotent (per-key LWW at the entry's own
        //   packed-HLC version), so redoing already-in-flight work here
        //   costs nothing beyond repeated I/O.
        // - The durable applied watermark (`applied.rs`'s engine-global
        //   marker, `applied_marker_key`) is written ONLY at compaction
        //   (`RaftCore::snapshot_upto`, below) and at `InstallSnapshot`
        //   receipt (`install_engine_image`) — never on an ordinary pass
        //   like this one (see `applied.rs`'s own module doc, "deliberately
        //   coarser than every commit"). So a restart's recovery
        //   (`drive()` reading that marker back, `engine_applied.store` at
        //   the bottom of this file's recovery path) always replays the
        //   WHOLE committed log tail since the last durable marker forward
        //   — it never trusts how far a since-halted process's in-memory
        //   `engine_applied` watermark (bumped below, after the trailing
        //   `flush_pending`) got mid-pass before stopping. Breaking early
        //   changes nothing about what gets recovered.
        // - `Reconciler::teardown` only erases this tablet's engine/WAL
        //   files once `RaftKvNode::is_stopped()` — `stopped &&
        //   apply_stopped` — is true, i.e. strictly after this loop has
        //   actually exited (either by draining `effects` or by this
        //   `break`) and `apply_loop`'s own outer `halted` check has run
        //   again. So erasure can never race a merge this break just chose
        //   not to perform.
        // - Every in-process waiter for one of these skipped entries'
        //   outcome (`wait_applied`/`wait_stage_outcome`/`cas_result`'s own
        //   poll loop/the `KindBatchOutcomes`/`KindEvalResults` probes) is
        //   already a bounded poll against `CAS_TIMEOUT`/`CAS_POLL` that
        //   also re-checks `is_leader()` every iteration — never an
        //   unbounded channel wait — so a skipped entry's waiter simply
        //   times out and the caller retries (indistinguishable from any
        //   other mid-flight leadership loss/shutdown), rather than hanging
        //   forever.
        if halted.load(Ordering::SeqCst) {
            break;
        }
        // Monotonic-timestamp check, once, for every `ts`-carrying command
        // and before any arm runs (so before any flush, effect or outcome
        // record, exactly where each arm used to do it as its first
        // statement). Driven by `command_ts`, which is exhaustive over
        // `KvCommand`: a new variant must decide whether it carries a `ts`,
        // and cannot forget the check. `NoOp` carries none and is exempt.
        // Done before `command` is matched/moved so the variant name is
        // still available for the panic context.
        if let Some(ts) = command_ts(&command) {
            assert_ts_monotonic(
                max_applied_ts,
                last_applied_ts_entry,
                ts,
                index,
                term,
                kv_command_variant_name(&command),
            );
        }
        match command {
            KvCommand::Put { key, value, ts } => {
                // A sealed-out key is a deterministic no-op (ADR 0018 §2
                // amendment, now `Freeze`'s apply-time backstop): the key fell
                // in a range this group already closed, so this entry —
                // necessarily proposed before the freeze applied — is
                // rejected. The seal check is against the *logical* key; only
                // the storage-bound `MergeOp` gets the physical address (see
                // `StorageScope`'s doc).
                if !is_sealed(sealed, &key) {
                    pending.push(MergeOp::put(
                        scope.physical(&key),
                        txn::encode_committed(&value),
                        hlc::pack(ts),
                    ));
                }
            }
            KvCommand::Batch { puts, ts } => {
                // The seal gates the *whole* batch, not per-key: a batch is
                // one atomic Raft entry (see `KvCommand::Batch`'s doc), so
                // partially applying it on a miss would silently break that
                // guarantee. Every key in the batch merges at this one entry's
                // shared `ts`. The keys are distinct, so per-key LWW is
                // well-defined; `engine_applied` advances once past the whole batch
                // at the end of the loop iteration (the batch is one entry).
                // Issue #834: queued onto the shared `pending` run exactly like
                // `Put`/`Delete`/`SeedBatch`, instead of a direct per-key
                // `storage.merge` — a batch entry's own N keys now share the
                // run's one coalesced `merge_batch` `fsync` (`flush_pending`)
                // rather than paying one `fsync` per key, and inherit
                // `flush_pending`'s halted-gated error tolerance for free
                // (this arm used to hard-panic via `.expect(..)` even during a
                // graceful shutdown racing an in-flight write).
                if puts.iter().all(|(key, _)| !is_sealed(sealed, key)) {
                    let version = hlc::pack(ts);
                    for (key, value) in &puts {
                        pending.push(MergeOp::put(
                            scope.physical(key),
                            txn::encode_committed(value),
                            version,
                        ));
                    }
                }
            }
            KvCommand::SeedBatch { rows, .. } => {
                // ADR 0050 rung 4 (fork F3): history transfer into this child
                // group's own engine. Each row merges at its CARRIED version
                // (never this entry's own `ts`) with the parent's stored bytes
                // verbatim — envelope tag included, so a staged intent copies
                // as an intent (fork F7) — making re-proposal an idempotent
                // no-op and a mid-build parent update a per-key LWW winner on
                // the child too. Whole-batch seal discipline (`Batch`'s): a
                // frozen group (`Freeze`'s whole-range seal) refuses seeds —
                // a SeedBatch is never legitimately directed at a split
                // PARENT, only its children, so a refusal only fires on a
                // driver bug, as a loud whole-batch no-op, never a partial
                // install. The driver filters rows to each child's immutable
                // range by construction (no per-entry range check remains —
                // ranges are immutable and the route is child-group-direct).
                if rows
                    .iter()
                    .all(|(_, logical, _, _)| !is_sealed(sealed, logical))
                {
                    let mut max_seeded: u64 = 0;
                    for (kind, logical, value, version) in &rows {
                        let Some(kscope) = kind_scopes.get(*kind as usize) else {
                            // An unknown kind can only come from a newer
                            // build's driver (ALL_KINDS grew) — drop it, the
                            // `install_engine_image` discipline.
                            tracing::warn!(kind, "seed row of unknown kind dropped");
                            continue;
                        };
                        let physical = kscope.physical(logical);
                        match value {
                            Some(v) => pending.push(MergeOp::put(physical, v.clone(), *version)),
                            None => pending.push(MergeOp::tombstone(physical, *version)),
                        }
                        max_seeded = max_seeded.max(*version);
                    }
                    // Witnessing point (the snapshot-install discipline, this
                    // arm's own doc): copied rows carry versions this group
                    // never minted — fold the batch's high-water mark in so a
                    // child leader's own future mints strictly exceed every
                    // seeded row.
                    if max_seeded > 0 {
                        hlc.witness(hlc::unpack(max_seeded), env.now());
                    }
                } else {
                    tracing::warn!("seed batch outside the child's declared range dropped whole");
                }
            }
            KvCommand::KindBatch {
                writes,
                change_log,
                ts,
            } => {
                // ADR 0054 step 4b: the ADR 0046 "evaluate at leader"
                // apply-time OCC seatbelt (`conditions`) this arm used to
                // check here, before the fence/seal gate below, is deleted
                // along with the field — see `KvCommand::KindBatch`'s own
                // doc. Every remaining producer commits precomputed bytes
                // with no condition of its own.
                // Gated as one unit, exactly like `Batch` — an index write that
                // half-applied would leave an LSI row describing a base row
                // that never landed, which is the one thing colocating them was
                // supposed to make impossible. Every kind shares this tablet's
                // single range, so one fence covers them all.
                //
                // ADR 0050 rung 5: the seal/freeze gate applies only to a
                // batch carrying USER data (a base or LSI write). A pure
                // consumer-bookkeeping batch — cursor rows, footprint rows,
                // change-log-only entries (the backfill seeder's synthetic
                // records) — passes a frozen group's whole-range seal, so
                // the GSI drain and the backfill seeder can finish draining
                // a frozen split parent's (static) base state; without this
                // the rung-5 cutover vetoes deadlock against the very
                // freeze that made the state drainable. The base state
                // itself stays fixed at the freeze position (the contract);
                // bookkeeping kinds are either never copied to the children
                // (CHANGE/CURSOR) or self-healing on them (FOOTPRINT — the
                // drain always reconciles toward the current base row).
                let carries_user_data = writes
                    .iter()
                    .any(|(kind, _, _)| *kind == KIND_BASE || *kind == KIND_LSI);
                let sealed_key = if carries_user_data {
                    writes
                        .iter()
                        .find(|(_, key, _)| is_sealed(sealed, key))
                        .map(|(_, key, _)| key.clone())
                } else {
                    None
                };
                // Record what this entry actually did, keyed by its Raft log
                // index (and own term — see `KindBatchOutcomes`' doc), so a
                // proposer can tell "no-op'd" from "applied and then
                // overwritten" instead of comparing the value back — the
                // introspection channel `TxnStage` and `Cas` already have.
                let outcome = match &sealed_key {
                    Some(key) => KindBatchOutcome::Sealed { key: key.clone() },
                    None => KindBatchOutcome::Applied,
                };
                kind_outcomes
                    .lock()
                    .expect("kind batch outcomes poisoned")
                    .record(index, term, outcome);
                if sealed_key.is_none() {
                    // ADR 0046 binding decision: the ONE shared
                    // materialization helper, also used by `TxnResolve`'s
                    // commit branch below — never a second copy of this
                    // loop.
                    // Single call, whole `change_log` at once — always
                    // starts at ordinal 0; nothing else materializes at
                    // this same `ts` in this entry.
                    let next_ordinal =
                        materialize_derived(kind_scopes, &writes, &change_log, ts, &mut pending, 0);
                    if !change_log.is_empty() {
                        note_hot_change_write(hot_change_max, ts, next_ordinal - 1);
                    }
                }
            }
            KvCommand::KindEval {
                schema,
                pk,
                sk,
                op,
                condition,
                ttl_expired,
                ts,
            } => {
                // Read the current item in COMMIT ORDER (ADR 0054's
                // Decision section) — drain the pending run first so this
                // read observes every earlier write in this same apply
                // pass, mirroring `Cas`'s identical read-after-flush
                // discipline.
                flush_pending(storage, &mut pending, metrics, halted).await;
                let token = animus_tablet::partition_token(&animus_item::storage_key(&pk, None));
                let base_key = {
                    let mut key = token.to_vec();
                    key.extend_from_slice(&animus_item::storage_key(&pk, sk.as_ref()));
                    key
                };
                let outcome = if is_sealed(sealed, &base_key) {
                    KindBatchOutcome::Sealed {
                        key: base_key.clone(),
                    }
                } else {
                    let physical_base = scope.physical(&base_key);
                    let raw = storage
                        .get(&physical_base)
                        .await
                        .expect("raftkv kind eval read");
                    // Replay stability (issue #1247, the `TxnStage` #1242
                    // shape). WAL recovery re-applies this entry over an
                    // engine that already holds later entries' effects, so
                    // the decision below (condition result, foreign-intent
                    // `ConditionFailed`) would read the *future* of this
                    // entry and could flip — and the derived rows
                    // `materialize_derived` then writes (change-log record
                    // on a unique `prefix||ts||ordinal` key, LSI/footprint
                    // rows keyed by item attributes) are NOT protected by
                    // per-key LWW the way the base row is: an orphan stream
                    // record / index row on this replica only. A base-key
                    // version (tombstones included) strictly above this
                    // entry's `ts` proves a later entry already ran, and one
                    // EQUAL to it proves this entry's own (atomic, single
                    // `merge_batch`) write already landed, whose post-state
                    // a re-evaluation would misread: replay as a no-op
                    // BEFORE any derived row is written (see
                    // `key_reached_by_entry`). Nobody waits on a replayed
                    // entry, so `ConditionFailed` is the safe recorded
                    // outcome. Unreachable live except a
                    // `SeedBatch`-seeded key at a carried higher version,
                    // where the write could not land on the base row anyway.
                    let ahead =
                        key_reached_by_entry(storage, &physical_base, raw.as_ref(), hlc::pack(ts))
                            .await;
                    if ahead {
                        tracing::debug!(
                            ?base_key,
                            "raftkv: KindEval replayed over an engine already ahead of it — no-op"
                        );
                    }
                    match raw.map(|vv| txn::decode_envelope(&vv.value)) {
                        _ if ahead => KindBatchOutcome::ConditionFailed {
                            key: base_key.clone(),
                        },
                        // An unresolved intent from a concurrent transaction
                        // makes "the current committed value" ambiguous —
                        // never guess, mirroring `KindBatch.conditions`'
                        // and `Cas`'s identical discipline for a foreign
                        // intent. The proposer's cue is the same as any
                        // other no-op: retry. (A `KindEvalOp::Replicate`
                        // gets the same outcome: it carries no condition,
                        // so for it `ConditionFailed` can only mean
                        // "intent on the key", which the MREC shipper
                        // treats as `Retry`, ADR 0075 G-d M2.)
                        Some(txn::Envelope::Intent { .. })
                            if !matches!(op, KindEvalOp::Replicate { .. }) =>
                        {
                            KindBatchOutcome::IntentBlocked {
                                key: base_key.clone(),
                            }
                        }
                        Some(txn::Envelope::Intent { .. }) => KindBatchOutcome::ConditionFailed {
                            key: base_key.clone(),
                        },
                        committed => {
                            let (old, stored_ver): (
                                Option<Item>,
                                Option<animus_item::MrecVersion>,
                            ) = match committed {
                                Some(txn::Envelope::Committed(bytes)) => {
                                    animus_item::decode_stored_item_versioned(&bytes)
                                        .expect("raftkv kind eval decode")
                                }
                                Some(txn::Envelope::Intent { .. }) => {
                                    unreachable!("handled by the arm above")
                                }
                                None => (None, None),
                            };
                            match evaluate_kind_eval(
                                &schema,
                                &pk,
                                sk.as_ref(),
                                &token,
                                old,
                                stored_ver,
                                &op,
                                condition.as_ref(),
                                ttl_expired,
                            ) {
                                KindEvalDecision::ConditionFailed => {
                                    KindBatchOutcome::ConditionFailed {
                                        key: base_key.clone(),
                                    }
                                }
                                KindEvalDecision::Rejected { code, message } => {
                                    KindBatchOutcome::Rejected {
                                        key: base_key.clone(),
                                        code,
                                        message,
                                    }
                                }
                                KindEvalDecision::Superseded { current } => {
                                    // ADR 0075 G-d M2: LWW lost — no writes,
                                    // not even a change record. The entry
                                    // itself applied (it is committed and
                                    // deterministic on every replica), so
                                    // the replicated outcome is `Applied`;
                                    // `Superseded` is only the leader-local
                                    // result payload.
                                    kind_eval_results
                                        .lock()
                                        .expect("kind eval results poisoned")
                                        .fill(
                                            index,
                                            term,
                                            KindEvalResult {
                                                old: current.clone(),
                                                new: current,
                                                superseded: true,
                                            },
                                        );
                                    KindBatchOutcome::Applied
                                }
                                KindEvalDecision::Applied {
                                    writes,
                                    change_log,
                                    old,
                                    new,
                                    ..
                                } => {
                                    // ADR 0046 binding decision, reused
                                    // verbatim: the ONE shared
                                    // materialization helper `KindBatch`'s
                                    // own arm above and `TxnResolve`'s
                                    // commit branch below also call. Single
                                    // call, one key evaluated here — always
                                    // starts at ordinal 0.
                                    let next_ordinal = materialize_derived(
                                        kind_scopes,
                                        &writes,
                                        std::slice::from_ref(&change_log),
                                        ts,
                                        &mut pending,
                                        0,
                                    );
                                    // `std::slice::from_ref` above always
                                    // hands `materialize_derived` exactly
                                    // one record, so `change_log` here is
                                    // never empty — unconditional update.
                                    note_hot_change_write(hot_change_max, ts, next_ordinal - 1);
                                    // Leader-local result payload (ADR 0054
                                    // mechanism 3) — a no-op unless this
                                    // node itself registered interest in
                                    // this exact index at propose time (see
                                    // `RaftKvNode::propose_kind_eval`'s
                                    // doc); a follower that never proposed
                                    // this entry never fills anything here.
                                    kind_eval_results
                                        .lock()
                                        .expect("kind eval results poisoned")
                                        .fill(
                                            index,
                                            term,
                                            KindEvalResult {
                                                old,
                                                new,
                                                superseded: false,
                                            },
                                        );
                                    KindBatchOutcome::Applied
                                }
                            }
                        }
                    }
                };
                kind_outcomes
                    .lock()
                    .expect("kind batch outcomes poisoned")
                    .record(index, term, outcome);
            }
            KvCommand::KindEvalBatch { entries, ts } => {
                // Read every EARLIER entry's writes in this same apply pass
                // before this entry's own reads — the identical
                // read-after-flush discipline `Cas`/`KindEval` already use
                // — flushed ONCE for the whole entry, never per item: a
                // same-key collision BETWEEN two items of THIS entry is
                // handled below by `overlay`, not by re-flushing (see
                // `KvCommand::KindEvalBatch`'s own doc for why a per-item
                // flush would defeat the entry-granularity throughput this
                // variant exists to provide).
                flush_pending(storage, &mut pending, metrics, halted).await;
                // Whole-entry seal check, mirroring `KindBatch`'s own
                // `carries_user_data`/`sealed_key` scan: every item in one
                // `KindEvalBatch` entry shares this tablet's single range,
                // so either every item's base key is sealed (a `Freeze`
                // already applied) or none are — there is no torn
                // "half-sealed" state to represent. Scanning every item
                // defensively costs nothing (`entries.len()` is bounded by
                // `BatchWriteItem`'s own 25-item wire cap).
                let sealed_key = entries.iter().find_map(|entry| {
                    let bk = kind_eval_base_key(&entry.pk, entry.sk.as_ref());
                    is_sealed(sealed, &bk).then_some(bk)
                });
                if let Some(key) = sealed_key {
                    // No per-item results filled — `take_kind_eval_batch_
                    // result`'s own caller must treat a `Sealed` outcome as
                    // "nothing to take", exactly like `KindEval`'s own
                    // Sealed path.
                    kind_outcomes
                        .lock()
                        .expect("kind batch outcomes poisoned")
                        .record(index, term, KindBatchOutcome::Sealed { key });
                } else {
                    // In-apply overlay (NEW logic — see `KvCommand::
                    // KindEvalBatch`'s own doc for why no existing command
                    // needed this before: `TxnResolve`'s multi-key commit
                    // loop is guaranteed distinct keys by
                    // `TransactWriteItems`'s own wire-level validation).
                    // Consulted BEFORE `storage.get` so a later item whose
                    // key duplicates an EARLIER item's in this same entry
                    // observes that earlier write, preserving today's
                    // (undocumented) last-write-wins-by-submission-order
                    // behavior for a duplicate `BatchWriteItem` key — with
                    // zero extra `merge_batch`/sync calls in the common
                    // (all-distinct-keys) case.
                    // Replay stability (issue #1247; the `TxnStage` #1242
                    // shape). WAL recovery re-applies this entry over an
                    // engine that already holds its own — and later entries'
                    // — effects, so re-evaluating would read post-state and
                    // can decide differently than the live apply did (a
                    // `not_exists` item that passed live fails on its own
                    // write, shifting every later item's change-record
                    // `ordinal` onto a different key; a later delete makes a
                    // live-rejected condition pass). Base rows are protected
                    // by per-key LWW but the derived rows are not (a
                    // change-log key is unique `prefix||ts||ordinal`, LSI
                    // keys follow item attributes). The entry's write set is
                    // one atomic `merge_batch`, so ANY item's base key at or
                    // above this entry's `ts` (tombstones included; see
                    // `key_reached_by_entry`) proves the whole entry already
                    // landed: the entire entry replays as a no-op before a
                    // single derived row is written. Entry-granular on
                    // purpose: a per-item skip would leave later items
                    // re-evaluating against shifted ordinals. Reads are
                    // collected here and reused by the loop below (one `get`
                    // per distinct key, as before). Unreachable live except
                    // a `SeedBatch`-seeded key at a carried higher version.
                    'eval: {
                        let entry_version = hlc::pack(ts);
                        let mut engine_rows: BTreeMap<
                            Vec<u8>,
                            Option<animus_storage::VersionedValue>,
                        > = BTreeMap::new();
                        let mut replayed_noop = false;
                        for entry in &entries {
                            let bk = kind_eval_base_key(&entry.pk, entry.sk.as_ref());
                            if engine_rows.contains_key(&bk) {
                                continue;
                            }
                            let physical_base = scope.physical(&bk);
                            let raw = storage
                                .get(&physical_base)
                                .await
                                .expect("raftkv kind eval batch read");
                            let reached = key_reached_by_entry(
                                storage,
                                &physical_base,
                                raw.as_ref(),
                                entry_version,
                            )
                            .await;
                            engine_rows.insert(bk, raw);
                            if reached {
                                replayed_noop = true;
                                break;
                            }
                        }
                        if replayed_noop {
                            tracing::debug!(
                                "raftkv: KindEvalBatch replayed over an engine that already holds it \
                             — no-op"
                            );
                            kind_outcomes
                                .lock()
                                .expect("kind batch outcomes poisoned")
                                .record(index, term, KindBatchOutcome::Applied);
                            kind_eval_batch_results
                                .lock()
                                .expect("kind eval batch results poisoned")
                                .fill(
                                    index,
                                    term,
                                    KindEvalBatchResult {
                                        items: entries
                                            .iter()
                                            .map(|_| KindEvalItemResult::ConditionFailed)
                                            .collect(),
                                    },
                                );
                            break 'eval;
                        }
                        // ADR 0075 G-d M2: the overlay also carries the stamp the earlier
                        // item wrote, so a second local write to the same MREC key in one
                        // entry bumps from it (and a replicate sees it).
                        let mut overlay: BTreeMap<
                            Vec<u8>,
                            (Option<Item>, Option<animus_item::MrecVersion>),
                        > = BTreeMap::new();
                        let mut next_ordinal: u32 = 0;
                        let mut items: Vec<KindEvalItemResult> = Vec::with_capacity(entries.len());
                        for entry in &entries {
                            let base_key = kind_eval_base_key(&entry.pk, entry.sk.as_ref());
                            let token = animus_tablet::partition_token(&animus_item::storage_key(
                                &entry.pk, None,
                            ));
                            let (old, stored_ver): (
                                Option<Item>,
                                Option<animus_item::MrecVersion>,
                            ) = if let Some(cached) = overlay.get(&base_key) {
                                cached.clone()
                            } else {
                                // Read once up front (`engine_rows`, above).
                                let raw = engine_rows.get(&base_key).cloned().expect(
                                    "every item's base key was read by the replay pre-pass",
                                );
                                match raw.map(|vv| txn::decode_envelope(&vv.value)) {
                                    // An unresolved intent from a concurrent
                                    // transaction makes "the current committed
                                    // value" ambiguous for THIS item only —
                                    // never guess; siblings still evaluate on
                                    // their own merits (see this variant's own
                                    // doc: one item's no-op never aborts
                                    // another's).
                                    Some(txn::Envelope::Intent { .. }) => {
                                        items.push(KindEvalItemResult::ConditionFailed);
                                        continue;
                                    }
                                    Some(txn::Envelope::Committed(bytes)) => {
                                        animus_item::decode_stored_item_versioned(&bytes)
                                            .expect("raftkv kind eval batch decode")
                                    }
                                    None => (None, None),
                                }
                            };
                            match evaluate_kind_eval(
                                &entry.schema,
                                &entry.pk,
                                entry.sk.as_ref(),
                                &token,
                                old,
                                stored_ver,
                                &entry.op,
                                entry.condition.as_ref(),
                                entry.ttl_expired,
                            ) {
                                KindEvalDecision::ConditionFailed => {
                                    items.push(KindEvalItemResult::ConditionFailed);
                                }
                                KindEvalDecision::Rejected { code, message } => {
                                    items.push(KindEvalItemResult::Rejected { code, message });
                                }
                                KindEvalDecision::Superseded { current } => {
                                    // ADR 0075 G-d M2: LWW lost, nothing written
                                    // (the overlay is unchanged: the stored row
                                    // is still what a later same-key item sees).
                                    items.push(KindEvalItemResult::Superseded { current });
                                }
                                KindEvalDecision::Applied {
                                    writes,
                                    change_log,
                                    old,
                                    new,
                                    new_ver,
                                } => {
                                    // Record this item's own `new` image (and
                                    // stamp) in the overlay BEFORE moving on — a
                                    // later item sharing this same key must see
                                    // it.
                                    overlay.insert(base_key, (new.clone(), new_ver));
                                    // ADR 0046 binding decision, reused
                                    // verbatim: the ONE shared materialization
                                    // helper `KindBatch`'s/`KindEval`'s own arms
                                    // and `TxnResolve`'s commit branch also
                                    // call. `next_ordinal` threads across this
                                    // loop exactly like `TxnResolve`'s own
                                    // multi-key commit loop (issue #852) so
                                    // every item's change record lands at a
                                    // distinct `(ts, ordinal)` pair.
                                    let starting = next_ordinal;
                                    next_ordinal = materialize_derived(
                                        kind_scopes,
                                        &writes,
                                        std::slice::from_ref(&change_log),
                                        ts,
                                        &mut pending,
                                        next_ordinal,
                                    );
                                    if next_ordinal > starting {
                                        note_hot_change_write(hot_change_max, ts, next_ordinal - 1);
                                    }
                                    items.push(KindEvalItemResult::Applied { old, new });
                                }
                            }
                        }
                        // Collapse this entry's own pending writes to at most ONE
                        // op per PHYSICAL key, keeping the LAST one pushed.
                        // `pending` holds exactly (and only) this entry's own
                        // writes here — `flush_pending` emptied it above, and
                        // nothing else can touch it mid-arm — so this cannot
                        // affect any other entry.
                        //
                        // Needed because [`StorageEngine::merge`]'s per-key LWW
                        // takes effect only when its `version` is STRICTLY
                        // greater than the key's current latest: two writes to
                        // the SAME physical key sharing this entry's one `ts`
                        // (the same-key-duplicate case `overlay` above makes
                        // read-consistent) would otherwise silently keep the
                        // FIRST push and drop the second — the opposite of the
                        // last-write-wins behavior this variant preserves for a
                        // duplicate `BatchWriteItem` key (see this variant's own
                        // doc). Every change-log op's own key is unique per item
                        // (it carries that item's `ordinal`), so this can only
                        // ever collapse a genuine BASE/LSI collision, never a
                        // change record.
                        let mut last_index_for_key: BTreeMap<Vec<u8>, usize> = BTreeMap::new();
                        for (i, op) in pending.iter().enumerate() {
                            last_index_for_key.insert(op.key.clone(), i);
                        }
                        let mut keep = vec![false; pending.len()];
                        for &i in last_index_for_key.values() {
                            keep[i] = true;
                        }
                        let mut next = 0;
                        pending.retain(|_| {
                            let k = keep[next];
                            next += 1;
                            k
                        });
                        // ONE `KindBatchOutcome::Applied` for the whole entry —
                        // never a per-item breakdown in the replicated map (see
                        // this variant's own doc) — plus the ordered per-item
                        // breakdown in the leader-local, never-replicated
                        // `KindEvalBatchResults` slot map.
                        kind_outcomes
                            .lock()
                            .expect("kind batch outcomes poisoned")
                            .record(index, term, KindBatchOutcome::Applied);
                        kind_eval_batch_results
                            .lock()
                            .expect("kind eval batch results poisoned")
                            .fill(index, term, KindEvalBatchResult { items });
                    }
                }
            }
            KvCommand::Delete { key, ts } => {
                if !is_sealed(sealed, &key) {
                    pending.push(MergeOp::tombstone(scope.physical(&key), hlc::pack(ts)));
                }
            }
            KvCommand::Cas {
                key,
                expected,
                value,
                ts,
            } => {
                // Drain the pending run so the CAS read observes every earlier
                // committed write in this apply pass.
                flush_pending(storage, &mut pending, metrics, halted).await;
                // A sealed-out CAS never reads/writes storage — it is
                // recorded as `false` ("did not swap"), the same outcome shape a
                // proposer already handles for an ordinary `expected` mismatch, so
                // a confirm-poll on this index never hangs waiting for an outcome
                // that will never come.
                let swapped = if !is_sealed(sealed, &key) {
                    // Read the key's *current committed* value (the latest applied,
                    // since we apply in commit order and earlier entries in this
                    // batch already merged above) and compare to `expected`. Equal
                    // → swap; else no-op. Deterministic on every replica (same
                    // order, same committed state, no clock/RNG), so concurrent CAS
                    // from the same `expected` resolve to exactly one winner —
                    // whichever Raft put first, since the first swap moves the
                    // committed value and the second's compare then fails.
                    let physical_key = scope.physical(&key);
                    let raw = storage.get(&physical_key).await.expect("raftkv cas read");
                    // ADR 0018 §2/PR3: a pending (or otherwise unresolved)
                    // intent makes "the current committed value" ambiguous
                    // — every replica deterministically fails the swap
                    // rather than ever guessing at a match or an absence.
                    // PR4 revisits CAS-vs-in-flight-txn interaction
                    // (push/wait the blocking transaction).
                    let swapped = match raw.map(|vv| txn::decode_envelope(&vv.value)) {
                        None => expected.is_none(),
                        Some(txn::Envelope::Committed(v)) => Some(v) == expected,
                        Some(txn::Envelope::Intent { .. }) => false,
                    };
                    if swapped {
                        // Same write path as `Put`: `hlc::pack(ts)` is the MVCC
                        // version, so re-applying on recovery is idempotent
                        // (per-key LWW).
                        let cas_version = hlc::pack(ts);
                        let took_effect = storage
                            .merge(&physical_key, &txn::encode_committed(&value), cas_version)
                            .await
                            .expect("raftkv apply cas");
                        // ADR 0018 §2 write-loss amendment (Part B): this arm
                        // already decided "swapped" from the *read* above,
                        // independently of whether the merge itself lands —
                        // see `surface_suspicious_merge_noop`'s doc.
                        if !took_effect {
                            surface_suspicious_merge_noop(
                                metrics,
                                suspicious_noop_log_budget,
                                "Cas",
                                &physical_key,
                                cas_version,
                                recovered_baseline_version,
                            );
                        }
                    }
                    swapped
                } else {
                    false
                };
                cas.lock()
                    .expect("cas results poisoned")
                    .record(index, term, swapped);
            }
            KvCommand::Freeze { ts } => {
                // Idempotent: an already-frozen group (a duplicate propose, a
                // WAL-replay re-application over a marker-rebuilt sealed set)
                // applies nothing a second time.
                if !frozen.load(Ordering::SeqCst) {
                    // The whole-range seal marker — `seal.rs`'s own durability
                    // discipline (the marker survives compaction; the sealed
                    // set is rebuilt from it at group start, which is also
                    // what re-latches `frozen` across a restart). Flush the
                    // pending run first, `Seal`'s ordering hygiene.
                    flush_pending(storage, &mut pending, metrics, halted).await;
                    let whole = KeyRange::whole();
                    let marker_key = seal::seal_marker_key(tablet, &whole);
                    let durable = merge_seal_marker_or_halted(
                        storage,
                        &marker_key,
                        &seal::encode_seal_value(&whole, ts),
                        hlc::pack(ts),
                        halted,
                        "raftkv apply freeze marker",
                    )
                    .await;
                    if !durable {
                        // Tolerated (halted): the seal marker never became
                        // durable, so this entry must not advance
                        // `max_index` either — that would let the trailing
                        // `flush_pending`/`engine_applied.fetch_max` below
                        // claim the engine holds an effect it never merged.
                        // The driver's own top-of-loop `halted` check ends
                        // this apply pass on its next iteration.
                        continue;
                    }
                    sealed.push((whole, ts));
                    frozen.store(true, Ordering::SeqCst);
                }
            }
            KvCommand::SplitTablet {
                split_key,
                children,
                ts,
            } => {
                // Idempotent, mirroring `Freeze`'s own "already sealed"
                // check: a duplicate propose or a WAL-replay
                // re-application over a marker-rebuilt sealed set applies
                // nothing a second time. `frozen` is shared with `Freeze`
                // deliberately — the two workflows are mutually exclusive
                // per tablet (selected by the operator's split-mode flag),
                // and every existing "refuse if frozen" gate must cover
                // this fork too with no separate allowlist entry.
                if !frozen.load(Ordering::SeqCst) {
                    flush_pending(storage, &mut pending, metrics, halted).await;
                    let whole = KeyRange::whole();
                    let seal_marker_key = seal::seal_marker_key(tablet, &whole);
                    let durable = merge_seal_marker_or_halted(
                        storage,
                        &seal_marker_key,
                        &seal::encode_seal_value(&whole, ts),
                        hlc::pack(ts),
                        halted,
                        "raftkv apply split-fork seal marker",
                    )
                    .await;
                    if !durable {
                        // Tolerated (halted): the seal marker never became
                        // durable, so this apply must not proceed as if it
                        // had — no `sealed` push, no `frozen` latch, and,
                        // critically, no fork payload write below (a fork
                        // payload written without its own seal marker would
                        // let `pending_split()` answer `Some` for a tablet
                        // that was never actually sealed). The driver's own
                        // top-of-loop `halted` check ends this apply pass on
                        // its next iteration.
                        continue;
                    }
                    sealed.push((whole, ts));
                    frozen.store(true, Ordering::SeqCst);
                    // The fork-specific durable payload (split.rs): what the
                    // host reconciler needs to actually materialize the two
                    // children — see `KvCommand::SplitTablet`'s own doc for
                    // why that work happens outside this apply path.
                    //
                    // `bootstrap_voters` is captured HERE, once, from the
                    // core's own config at this exact apply — see
                    // `split.rs`'s module doc for why this read is
                    // guaranteed identical on every replica (Raft log order:
                    // every prior config-change entry has already applied by
                    // the time THIS entry does). ADR 0062 rung 4 ("fork
                    // first, always local"): this is the parent's own
                    // current VOTER set only — no `.extend(core_guard.
                    // learners())`. Both children bootstrap directly on it,
                    // no over-replication, no Stage-5 trim step needed at
                    // all (there is nothing left to trim down from). Fork D
                    // (accepted, narrow residual): an unrelated, in-flight,
                    // ordinary rebalance's learner on the parent at this
                    // exact apply is no longer inherited by either child —
                    // self-healed by the ordinary Placing convergence path
                    // (ADR 0062 §2) re-running its own add-learner →
                    // catch-up → promote sequence from scratch, at most one
                    // extra `reconfigure_step` hop, bounded and
                    // self-healing.
                    let bootstrap_voters = {
                        let core_guard = core.lock().expect("raftkv core poisoned");
                        core_guard.config()
                    };
                    let split_marker_key = split::split_marker_key(tablet);
                    storage
                        .merge(
                            &split_marker_key,
                            &split::encode_split_value(
                                &split_key,
                                &children,
                                &bootstrap_voters,
                                ts,
                            ),
                            hlc::pack(ts),
                        )
                        .await
                        .expect("raftkv apply split-fork marker");
                    // ADR 0058 Train 2 rung 4 layer 1: the fork is now
                    // durable on THIS replica (`pending_split()` will answer
                    // `Some` from this point on, including across a crash —
                    // it re-derives from this same marker at group start).
                    // Wake any external caller waiting to react to a local
                    // fork immediately, instead of leaving discovery to that
                    // caller's own next scheduled poll — see `ForkSignal`'s
                    // doc. Raised unconditionally on every path that reaches
                    // here (this whole arm already only runs once, gated by
                    // `!frozen` above), so a WAL-replay re-application after
                    // a restart never re-notifies (the `if !frozen` guard
                    // above skips the whole block on replay, exactly like
                    // `Freeze`'s own idempotency).
                    fork_signal.notify();
                }
            }
            KvCommand::ReadCeiling { ts } => {
                // No fence, no scoped engine write — a ceiling carries no
                // keys (see `KvCommand::ReadCeiling`'s doc). Bump the
                // driver's watermark unconditionally (`fetch_max`, since a
                // stale re-application on recovery replay must never
                // regress it) and durably merge the marker (ADR 0018 §2/
                // PR2b, `ceiling.rs`) so this survives a restart even after
                // compaction truncates this very log entry — see that
                // module's doc for the full argument. Flush the pending run
                // first, matching `Seal`'s ordering hygiene above.
                committed_ceiling.fetch_max(hlc::pack(ts), Ordering::SeqCst);
                flush_pending(storage, &mut pending, metrics, halted).await;
                let marker_key = ceiling::ceiling_marker_key(tablet);
                storage
                    .merge(
                        &marker_key,
                        &ceiling::encode_ceiling_value(ts),
                        hlc::pack(ts),
                    )
                    .await
                    .expect("raftkv apply read-ceiling marker");
            }
            KvCommand::TxnStage {
                txn_id,
                record_key,
                record_table,
                is_anchor,
                writes,
                spans,
                conditions,
                ts,
            } => {
                // Issue #834: drain the pending run first, mirroring `Cas`'s
                // identical call above — this arm's own reads below
                // (`already_decided`, and `blocked_by`'s per-write conflict
                // check) must observe every earlier committed write in this
                // apply pass, including a `TxnResolve` commit that finalized
                // an `Intent` into a `Committed` envelope at one of these
                // same keys. Before issue #834 routed `TxnResolve`'s commit
                // writes through the shared `pending` run, this call wasn't
                // needed here: those writes landed via a direct, immediate
                // `storage.merge`. Now that they're deferred like every
                // other write in this loop, a `TxnStage` later in the same
                // pass without this flush could still see the stale
                // pre-resolve `Intent` and spuriously treat it as a
                // foreign-transaction block (`blocked_by`) — see
                // `docs/lessons/` for the regression this closed.
                flush_pending(storage, &mut pending, metrics, halted).await;
                // Replay stability (issue #1242). WAL recovery re-applies this
                // group's log tail from `snapshot_index` over an engine that
                // already holds the effects of entries past it (a
                // `kill -9` restart: the engine is durable per call, the
                // replay start is the last compaction). Every decision below
                // reads engine state, so on that replay it sees state from
                // the *future* of this entry and can decide differently than
                // the live apply did: a stage the live apply rejected (a
                // stale/duplicate stage caught by a resolved marker, a stage
                // blocked by a since-resolved foreign intent) is accepted,
                // and its merge lands on every key that has no later write —
                // an intent resurrected on this replica only, which then
                // blocks every later stage touching that key here (the
                // acknowledged transaction's other key silently never
                // applies on this replica). Entries apply in strictly
                // increasing `ts` order, so a row or resolved marker at one
                // of this stage's own keys with a version strictly above this
                // entry's proves a later entry already ran: this entry has
                // been applied (or rejected) in full already and replays as a
                // no-op, exactly as the live apply left it. Equal is NOT
                // ahead: it is this very entry's own (possibly partial,
                // crash-interrupted) intent merge, which re-applies normally.
                // Never true on the live path (no row can carry a version
                // above the entry being applied) — one exception: a
                // `SeedBatch` (the restore driver) merges rows at carried
                // source-cluster versions, so a stage hitting a seeded key
                // with a higher version is Fenced live too (deterministic on
                // every replica; a liveness edge on a not-yet-served table
                // only). Replicas that did not restart otherwise behave
                // exactly as before. The record key joins the check on the
                // anchor: its version moves with every later decision.
                let stage_version = hlc::pack(ts);
                let mut engine_ahead = false;
                #[cfg(feature = "legacy-r1-model")]
                let legacy_r1 = txn_tracker.lock().expect("txn tracker poisoned").legacy_r1;
                #[cfg(not(feature = "legacy-r1-model"))]
                let legacy_r1 = false;
                'ahead: for physical in writes
                    .iter()
                    .flat_map(|w| [w.key.clone(), txn::resolved_marker_key(&w.key)])
                    .chain(is_anchor.then(|| record_key.clone()))
                    .map(|k| scope.physical(&k))
                {
                    // Tombstone-aware: a key deleted after this stage (a
                    // resolve-as-delete, a DeleteItem, a TTL reap) has no
                    // live row, but its tombstone's version still proves a
                    // later entry ran.
                    if !legacy_r1
                        && latest_version_incl_tombstone(storage, &physical)
                            .await
                            .is_some_and(|v| v > stage_version)
                    {
                        engine_ahead = true;
                        break 'ahead;
                    }
                }
                if engine_ahead {
                    tracing::debug!(
                        ?txn_id,
                        ?record_key,
                        "raftkv: TxnStage replayed over an engine already ahead of it (a later \
                         entry wrote one of its keys) — no-op, as the live apply left it"
                    );
                }
                // ADR 0018 §2/PR5 resurrection guard: PR4's prepare phase
                // is concurrent, so the anchor's own `TxnStage` (this
                // entry, when `is_anchor`) can arrive **after** a recovery
                // pusher has already decided this transaction — the
                // pusher found an orphaned participant intent, got no
                // record back, and created an `Aborted` tombstone
                // (`KvCommand::TxnAbort`'s `orphan_created_ts` case). A
                // late-arriving genuine stage must never resurrect a
                // `Pending` record over an already-decided one (nor write
                // fresh intents nobody will ever resolve, since this
                // record's `intent_spans` — fixed at creation — likely
                // doesn't name them): first decision wins, exactly like
                // `TxnCommit`/`TxnAbort`'s own duelling-decider no-op.
                // Only meaningful for `is_anchor`: a non-anchor
                // participant's own tablet never holds the record to check
                // against at all (see the doc below for why that's fine).
                let already_decided = is_anchor
                    && storage
                        .get(&scope.physical(&record_key))
                        .await
                        .expect("raftkv txn stage record read")
                        .and_then(|vv| txn::decode_record(&vv.value))
                        .is_some_and(|r| r.txn_id == txn_id && r.status != txn::TxnStatus::Pending);
                if already_decided {
                    tracing::warn!(
                        ?txn_id,
                        ?record_key,
                        "raftkv: TxnStage arrived after this record already decided — no-op \
                         (a late anchor stage racing a recovery decision; first decision wins, \
                         never a resurrection)"
                    );
                }
                // ADR 0018 §2/PR6 (task #16): writers **push** intents —
                // a target key already holding an *unresolved* intent from
                // a *different* transaction blocks this whole stage, rather
                // than silently overwriting it, so an abort-restore's own
                // one-hop-back lookback can never land on another still-
                // live intent (see `KvCommand::TxnStage`'s doc for the full
                // durability argument this closes). Same-txn re-staging
                // (a WAL-replay re-application) is unaffected — matched by
                // `txn_id` equality, not mere presence of *an* intent.
                let blocked_by = 'blocked: {
                    for w in &writes {
                        let key = &w.key;
                        let Some(vv) = storage
                            .get(&scope.physical(key))
                            .await
                            .expect("raftkv txn stage conflict read")
                        else {
                            continue;
                        };
                        if let txn::Envelope::Intent {
                            txn_id: blocker,
                            record_key: blocker_record_key,
                            record_table: blocker_record_table,
                            ..
                        } = txn::decode_envelope(&vv.value)
                            && blocker != txn_id
                        {
                            break 'blocked Some((
                                key.clone(),
                                blocker,
                                blocker_record_key,
                                blocker_record_table,
                            ));
                        }
                    }
                    None
                };
                // ADR 0018 §2/PR6 seatbelt (issue #298 shape A): reject a
                // stage that targets a key THIS EXACT transaction already
                // resolved on this group — `blocked_by` above only ever
                // catches a *different* transaction's still-live `Intent`,
                // never a same-txn resurrection of an already-`Committed`/
                // restored value. The decision reads the durable
                // **resolved marker** (`txn::resolved_marker_key`) that
                // `TxnResolve`'s apply wrote beside the resolve — engine
                // state, so it is identical on every replica whether it
                // restarted, installed a snapshot image, or never lost
                // anything (issue #1243: an in-memory map here made the
                // same log entry apply differently per replica). Checking
                // (key, txn_id) IDENTITY, not mere presence, is
                // load-bearing: a *different*, genuinely later transaction
                // reusing the same physical key is the ordinary, unrelated
                // write path and must stage normally.
                let mut resurrection_attempt = false;
                #[cfg(feature = "legacy-r1-model")]
                if legacy_r1 {
                    let t = txn_tracker.lock().expect("txn tracker poisoned");
                    resurrection_attempt = writes
                        .iter()
                        .any(|w| t.recently_resolved.get(&scope.physical(&w.key)) == Some(&txn_id));
                }
                for w in writes.iter().filter(|_| !legacy_r1) {
                    let marker = storage
                        .get(&scope.physical(&txn::resolved_marker_key(&w.key)))
                        .await
                        .expect("raftkv txn stage resolved-marker read");
                    if marker
                        .and_then(|vv| txn::decode_resolved_marker(&vv.value))
                        .is_some_and(|resolved| resolved == txn_id)
                    {
                        resurrection_attempt = true;
                        break;
                    }
                }
                if resurrection_attempt {
                    tracing::warn!(
                        ?txn_id,
                        ?record_key,
                        "raftkv: TxnStage rejected — at least one target key was already \
                         resolved by this exact transaction on this group (a stale/duplicate \
                         stage arriving after its own resolve; issue #298 shape A seatbelt) — \
                         no-op"
                    );
                }
                if let Some((blocked_key, blocker, ..)) = &blocked_by {
                    tracing::warn!(
                        ?txn_id,
                        blocking_txn = ?blocker,
                        ?blocked_key,
                        "raftkv: TxnStage blocked by another transaction's unresolved intent \
                         on a target key — whole-or-nothing no-op (the proposer must push the \
                         blocking transaction and retry)"
                    );
                }
                // Whole-or-nothing, matching `Batch`: a partial stage would
                // let a reader observe some of a transaction's intents but
                // not others (see `KvCommand::TxnStage`'s doc). A
                // non-anchor participant's `record_key` names the
                // **anchor's** record — a key in a different tablet's (or
                // even a different table's) keyspace entirely — so it is
                // never checked against or written into *this* group's own
                // seal set/engine (ADR 0018 §2/PR4).
                let record_in_fence = !is_anchor || !is_sealed(sealed, &record_key);
                // ADR 0046 A1: every kind-write key a write stages must lead
                // with that write's own base key's partition token — checked
                // here (a validated rejection, folded into the same
                // structural `Fenced` outcome bucket as a fence/seal miss,
                // never an `assert!`, since this payload is wire-reachable
                // via `ClientRequest::TxnPrepare`) rather than assumed. This
                // is also what makes `TxnResolve`'s own fence check over
                // these same kind keys meaningful: a kind key sharing its
                // base key's token sits at the same tablet-range position a
                // plain `KindBatch` write's own key would.
                let kind_tokens_ok = writes.iter().all(|w| {
                    kind_writes_token_valid(&w.key, &w.kind_writes)
                        && stage_marker_token_valid(&w.key, w.stage_marker.as_ref())
                        && change_log_token_valid(&w.key, w.change_log.as_ref())
                        // ADR 0054 step 4a: a `pending` write's own `pk`/`sk`
                        // must derive exactly this write's own `key` — a
                        // validated rejection (folded into this same
                        // structural `Fenced` bucket), never trusted, since
                        // `key` and `pending` are independently
                        // wire-reachable via `ClientRequest::TxnPrepare`.
                        && w.pending.as_ref().is_none_or(|p| pending_base_key_matches(&w.key, p))
                });
                let all_in_fence = !already_decided
                    && !engine_ahead
                    && !resurrection_attempt
                    && blocked_by.is_none()
                    && kind_tokens_ok
                    && writes.iter().all(|w| !is_sealed(sealed, &w.key))
                    && record_in_fence;
                // ADR 0018 §2 apply-time write-key conditions amendment:
                // evaluate this stage's own-key conditions (byte-level OCC
                // — see `KvCommand::TxnStage`'s doc) once, only when the
                // stage is otherwise eligible to proceed at all — a
                // condition check never masks a more fundamental fence/
                // seal/foreign-intent/already-decided rejection, and those
                // reasons are exactly what `StageOutcome` still needs to
                // tell apart from a genuine condition failure. Drain the
                // pending run first (mirrors `Cas`'s own
                // read-after-flush-pending discipline) so a condition
                // observes every earlier committed write in this same
                // apply pass.
                let condition_failure: Option<Vec<u8>> = if all_in_fence && !conditions.is_empty() {
                    flush_pending(storage, &mut pending, metrics, halted).await;
                    let mut failure = None;
                    for (key, expected) in &conditions {
                        let raw = storage
                            .get(&scope.physical(key))
                            .await
                            .expect("raftkv txn stage condition read");
                        let matches = match raw.map(|vv| txn::decode_envelope(&vv.value)) {
                            None => expected.is_none(),
                            Some(txn::Envelope::Committed(v)) => Some(v) == *expected,
                            // Same-txn re-staging (a WAL-replay
                            // re-application): this exact stage already
                            // landed this exact intent at this exact key,
                            // which means this exact deterministic check
                            // already passed the first time it ran — trust
                            // that instead of re-evaluating against an
                            // intent envelope that no longer holds "the
                            // value before this stage" at all.
                            Some(txn::Envelope::Intent {
                                txn_id: blocker, ..
                            }) if blocker == txn_id => true,
                            // A *foreign* intent here would already have
                            // been caught by `blocked_by` above (every
                            // condition key is expected to also be a write
                            // key) — but never silently treat an
                            // unresolvable "current value" as a match.
                            Some(txn::Envelope::Intent { .. }) => false,
                        };
                        if !matches {
                            failure = Some(key.clone());
                            break;
                        }
                    }
                    failure
                } else {
                    None
                };
                // ADR 0054 step 4a: evaluate every `TxnWrite::pending` write
                // right here, at apply, in commit order — the identical win
                // `KvCommand::KindEval`'s own arm already gives the ordinary
                // write path, extended to a transaction's own stage. Gated
                // on `all_in_fence && condition_failure.is_none()`: a
                // pending write's own evaluation never masks a more
                // fundamental fence/seal/foreign-intent/already-decided/
                // byte-OCC rejection — those reasons are exactly what
                // `StageOutcome` still needs to tell apart from a genuine
                // condition failure or validation rejection.
                //
                // Evaluated `(value, kind_writes, change_log)` per write
                // index, substituted for that write's own (empty, at
                // propose time) fields when merging below — `None` means
                // "use the write's own pre-set fields unchanged" (a
                // non-`pending` write, evaluated by its own caller as
                // before ADR 0054, or one produced by a caller outside the
                // Dynamo kind-write path, e.g. a raw `ClientRequest::Txn`).
                let mut evaluated_payload: Vec<Option<EvaluatedPendingWrite>> =
                    vec![None; writes.len()];
                let mut pending_failure: Option<txn::StageOutcome> = None;
                if all_in_fence
                    && condition_failure.is_none()
                    && writes.iter().any(|w| w.pending.is_some())
                {
                    flush_pending(storage, &mut pending, metrics, halted).await;
                    'pending_eval: for (i, w) in writes.iter().enumerate() {
                        let Some(p) = w.pending.as_ref() else {
                            continue;
                        };
                        let raw = storage
                            .get(&scope.physical(&w.key))
                            .await
                            .expect("raftkv txn stage pending-eval read");
                        let (old, stored_ver): (Option<Item>, Option<animus_item::MrecVersion>) =
                            match raw.map(|vv| txn::decode_envelope(&vv.value)) {
                                None => (None, None),
                                Some(txn::Envelope::Committed(bytes)) => {
                                    animus_item::decode_stored_item_versioned(&bytes)
                                        .expect("raftkv txn stage pending-eval decode")
                                }
                                // Same-txn re-staging (a WAL-replay
                                // re-application): this exact stage already
                                // landed this exact intent at this exact key —
                                // reuse its already-computed payload verbatim
                                // instead of re-evaluating `op`/`condition`
                                // against it as though it were the pre-stage
                                // value (which would, e.g., double-apply a
                                // non-idempotent `ADD` against its own prior
                                // result). A *foreign* intent here is
                                // unreachable: `blocked_by` above already
                                // rejected the whole stage (`all_in_fence ==
                                // false`) before this loop ever runs.
                                Some(txn::Envelope::Intent {
                                    txn_id: owner,
                                    staged_value,
                                    kind_writes,
                                    change_log,
                                    ..
                                }) if owner == txn_id => {
                                    evaluated_payload[i] =
                                        Some((staged_value, kind_writes, change_log));
                                    continue;
                                }
                                Some(txn::Envelope::Intent { .. }) => {
                                    unreachable!(
                                        "a foreign intent here was already caught by `blocked_by` \
                                     above (all_in_fence would be false)"
                                    )
                                }
                            };
                        // ADR 0075 G-d M2: a replicated MREC record is never
                        // part of a transaction (transactions are
                        // region-local, each committed item takes a local
                        // stamp); a stage carrying one is a deterministic
                        // validation rejection, same structural bucket as a
                        // failed evaluation — whether or not its stamp would
                        // have won.
                        if matches!(p.op, KindEvalOp::Replicate { .. }) {
                            pending_failure = Some(txn::StageOutcome::Rejected {
                                key: w.key.clone(),
                                code: "ValidationException".to_owned(),
                                message: "an MREC replicate cannot be staged in a transaction"
                                    .to_owned(),
                            });
                            break 'pending_eval;
                        }
                        let token =
                            animus_tablet::partition_token(&animus_item::storage_key(&p.pk, None));
                        match evaluate_kind_eval(
                            &p.schema,
                            &p.pk,
                            p.sk.as_ref(),
                            &token,
                            old,
                            stored_ver,
                            &p.op,
                            p.condition.as_ref(),
                            p.ttl_expired,
                        ) {
                            KindEvalDecision::ConditionFailed => {
                                pending_failure =
                                    Some(txn::StageOutcome::ConditionFailed { key: w.key.clone() });
                                break 'pending_eval;
                            }
                            KindEvalDecision::Rejected { code, message } => {
                                pending_failure = Some(txn::StageOutcome::Rejected {
                                    key: w.key.clone(),
                                    code,
                                    message,
                                });
                                break 'pending_eval;
                            }
                            // Only a `Replicate` can be superseded, and one was
                            // rejected above; kept total (never a panic in a
                            // replicated apply) with the same rejection.
                            KindEvalDecision::Superseded { .. } => {
                                pending_failure = Some(txn::StageOutcome::Rejected {
                                    key: w.key.clone(),
                                    code: "ValidationException".to_owned(),
                                    message: "an MREC replicate cannot be staged in a \
                                              transaction"
                                        .to_owned(),
                                });
                                break 'pending_eval;
                            }
                            KindEvalDecision::Applied {
                                writes: derived_writes,
                                change_log,
                                ..
                            } => {
                                let base_value = derived_writes
                                    .iter()
                                    .find(|(kind, _, _)| *kind == KIND_BASE)
                                    .and_then(|(_, _, v)| v.clone());
                                let kind_writes_only: Vec<KindWrite> = derived_writes
                                    .into_iter()
                                    .filter(|(kind, _, _)| *kind != KIND_BASE)
                                    .collect();
                                evaluated_payload[i] =
                                    Some((base_value, kind_writes_only, Some(change_log)));
                            }
                        }
                    }
                }
                let stage_ok =
                    all_in_fence && condition_failure.is_none() && pending_failure.is_none();
                if stage_ok {
                    flush_pending(storage, &mut pending, metrics, halted).await;
                    let version = hlc::pack(ts);
                    for (i, w) in writes.iter().enumerate() {
                        // ADR 0046 A1: the derived kind-writes/change-log
                        // payload rides inside this intent, opaque until
                        // `TxnResolve`'s commit branch materializes it —
                        // never written into a kind scope here.
                        let (value, kind_writes, change_log) = match &evaluated_payload[i] {
                            Some((v, kw, cl)) => (v.as_deref(), kw.as_slice(), cl.as_ref()),
                            None => (
                                w.value.as_deref(),
                                w.kind_writes.as_slice(),
                                w.change_log.as_ref(),
                            ),
                        };
                        let physical_key = scope.physical(&w.key);
                        // ADR 0018 §2's 2026-10-04 amendment: the intent
                        // carries the committed value it shadows, so an
                        // abort (or a reader predating the commit) never
                        // has to find it in MVCC history below the intent,
                        // which compaction GC and a latest-only snapshot
                        // image both discard. `pending` was flushed above,
                        // so this read sees every earlier entry of this
                        // apply pass.
                        let prior = stage_intent_prior(storage, &physical_key, &txn_id).await;
                        let intent_env = txn::encode_intent(
                            &txn_id,
                            &record_key,
                            &record_table,
                            value,
                            kind_writes,
                            change_log,
                            prior.as_deref(),
                        );
                        let took_effect = storage
                            .merge(&physical_key, &intent_env, version)
                            .await
                            .expect("raftkv apply txn stage intent");
                        // ADR 0018 §2 write-loss amendment (Part B): `outcome`
                        // below is computed from the fence/seal/foreign-intent/
                        // condition gates above, independently of whether this
                        // specific key's intent merge actually lands — see
                        // `surface_suspicious_merge_noop`'s doc.
                        if !took_effect {
                            surface_suspicious_merge_noop(
                                metrics,
                                suspicious_noop_log_budget,
                                "TxnStage intent",
                                &physical_key,
                                version,
                                recovered_baseline_version,
                            );
                        }
                    }
                    // ADR 0049 §3: the stage marker — an image-less,
                    // consumer-hidden change-log record per staged write,
                    // materialized at THIS stage entry's own `ts` (its key
                    // HLC therefore strictly precedes the resolve entry's
                    // materialized record, by log order — the per-item
                    // ordering the split-build tail relies on). Goes through
                    // the ONE shared materialization helper (ADR 0046's
                    // binding shared-helper rule) with an empty kind-writes
                    // list; record bytes stay opaque to this crate (ADR 0043
                    // layering — the edge built them). Only written when the
                    // stage itself lands (`stage_ok`): a fenced/blocked/
                    // condition-failed stage leaves no intent, so there is
                    // no dirty key to signal. WAL-replay re-application
                    // re-merges the identical row at the identical version —
                    // a no-op, like the intent merges above. An aborted
                    // transaction's marker simply remains as a dirty-key
                    // hint pointing at a row whose envelope reverted —
                    // harmless by design: consumers re-read current state.
                    let stage_markers: Vec<(Vec<u8>, Vec<u8>)> = writes
                        .iter()
                        .filter_map(|w| w.stage_marker.clone())
                        .collect();
                    if !stage_markers.is_empty() {
                        // Single call, the WHOLE stage-marker list at once
                        // (built above from every write in this stage) —
                        // always starts at ordinal 0.
                        let next_ordinal = materialize_derived(
                            kind_scopes,
                            &[],
                            &stage_markers,
                            ts,
                            &mut pending,
                            0,
                        );
                        note_hot_change_write(hot_change_max, ts, next_ordinal - 1);
                    }
                    if is_anchor {
                        let record = txn::TxnRecord {
                            txn_id: txn_id.clone(),
                            status: txn::TxnStatus::Pending,
                            intent_spans: spans,
                            created_ts: ts,
                        };
                        storage
                            .merge(
                                &scope.physical(&record_key),
                                &txn::encode_record(&record),
                                version,
                            )
                            .await
                            .expect("raftkv apply txn stage record");
                        // ADR 0018 §2/PR5: track this freshly-created (or
                        // re-staged/replayed) `Pending` record so
                        // `animusd`'s resolver loop can find it without a
                        // full re-scan. Idempotent: re-inserting the same
                        // `(record_key, created_ts)` on a WAL-replay
                        // re-application is harmless.
                        txn_tracker
                            .lock()
                            .expect("txn tracker poisoned")
                            .pending
                            .insert(txn_id, (record_key, ts));
                    }
                }
                // ADR 0018 §2 apply-time write-key conditions amendment:
                // record *why*, not just whether, this stage no-op'd — see
                // `StageOutcome`'s doc for the coordinator-facing meaning of
                // each variant. Priority mirrors the gates above: a
                // structural fence/seal-miss, already-decided race, or
                // resurrection attempt (all three fold into `Fenced` — the
                // `resurrection_attempt` case flows through the `!all_in_
                // fence` branch below) and a foreign-intent block
                // (`IntentBlocked`) both pre-empt ever evaluating this
                // stage's own conditions, so they take priority over
                // `ConditionFailed` here too.
                let outcome = if already_decided || engine_ahead {
                    txn::StageOutcome::Fenced
                } else if let Some((
                    blocked_key,
                    blocker,
                    blocker_record_key,
                    blocker_record_table,
                )) = blocked_by
                {
                    txn::StageOutcome::IntentBlocked {
                        key: blocked_key,
                        txn_id: blocker,
                        record_key: blocker_record_key,
                        record_table: blocker_record_table,
                    }
                } else if !all_in_fence {
                    txn::StageOutcome::Fenced
                } else if let Some(key) = condition_failure {
                    txn::StageOutcome::ConditionFailed { key }
                } else if let Some(pf) = pending_failure {
                    pf
                } else {
                    txn::StageOutcome::Staged
                };
                stage
                    .lock()
                    .expect("stage outcomes poisoned")
                    .record(index, term, outcome);
            }
            // R-01 F-2 (fourth mechanism): a SEAL-CHECKED txn DECISION whose
            // record key falls in a range this group has already sealed (the
            // whole-range seal a `Freeze` or the in-place `SplitTablet` fork
            // applies) is a deterministic no-op, exactly like every other
            // mutating arm. The legacy `TxnCommit`/`TxnAbort` arms below stay
            // seal-blind on purpose (ADR 0073: apply never branches on a gate;
            // an entry an older binary committed replays identically).
            //
            // The check is not harmless to omit: the children of a fork are
            // cloned from the parent's CURRENT engine by the host reconciler,
            // asynchronously and per replica, so a decision ordered after the
            // fork entry landed in the clone of the replicas that cloned late
            // and not in the others -- replica-divergent children, plus an
            // acked commit the record's real owner never saw (its participants'
            // intents then never resolved and the keys reverted to their prior
            // values). The proposer's own post-decide status read sees the
            // record still `Pending` on the frozen group and re-routes the SAME
            // decision to the child that now owns the record
            // (`txn_decide_anchor_retrying`). Its `ts` still advances
            // `max_applied_ts` via the pre-match monotonicity check above.
            KvCommand::TxnCommitSealChecked { record_key, .. }
            | KvCommand::TxnAbortSealChecked { record_key, .. }
                if is_sealed(sealed, &record_key) => {}
            KvCommand::TxnCommit {
                txn_id,
                record_key,
                ts,
            }
            | KvCommand::TxnCommitSealChecked {
                txn_id,
                record_key,
                ts,
            } => {
                flush_pending(storage, &mut pending, metrics, halted).await;
                let physical_record = scope.physical(&record_key);
                let current = storage
                    .get(&physical_record)
                    .await
                    .expect("raftkv txn commit read")
                    .and_then(|vv| txn::decode_record(&vv.value));
                match current {
                    // The stage never landed here (fenced/sealed out at
                    // propose time) — nothing to commit. Matches this
                    // crate's fence-miss doctrine: a deterministic, silent
                    // no-op, never a surfaced error.
                    None => {}
                    Some(r) if r.txn_id != txn_id => {
                        // `record_key` is derived from `txn_id` itself
                        // (`txn::record_key`); a mismatch means two
                        // different transactions computed the identical
                        // key — a real bug, not a recoverable condition.
                        panic!(
                            "raftkv txn commit: record at {record_key:?} belongs to a \
                             different txn ({:?} != {txn_id:?})",
                            r.txn_id
                        );
                    }
                    Some(r) => match r.status {
                        txn::TxnStatus::Pending => {
                            let record = txn::TxnRecord {
                                status: txn::TxnStatus::Committed { commit_ts: ts },
                                ..r
                            };
                            storage
                                .merge(
                                    &physical_record,
                                    &txn::encode_record(&record),
                                    hlc::pack(ts),
                                )
                                .await
                                .expect("raftkv apply txn commit");
                            // ADR 0018 §2/PR5: the first (winning) decision
                            // on this record — move it out of `pending` and
                            // into `unresolved_decided` for the resolver
                            // loop to fan out.
                            let mut t = txn_tracker.lock().expect("txn tracker poisoned");
                            t.pending.remove(&txn_id);
                            let entry = (record_key, txn::TxnOutcome::Committed { commit_ts: ts });
                            t.unresolved_decided.insert(txn_id.clone(), entry.clone());
                            t.unsettled.insert(txn_id, entry);
                        }
                        // Idempotent WAL-replay re-application: identical
                        // decision, nothing to do (the tracker was already
                        // updated the first time this applied).
                        txn::TxnStatus::Committed { commit_ts } if commit_ts == ts => {}
                        // ADR 0018 §2/PR6 corrective note: a **second**,
                        // differently-timestamped `TxnCommit` for an
                        // already-`Committed` record is NOT "impossible by
                        // construction" the way PR5 originally assumed —
                        // `txn_commit_at_least`'s own `mint_at_least` is not
                        // idempotent across calls (each proposes a *fresh*
                        // ts), so two independent, individually well-formed
                        // deciders (a coordinator whose own round trip is
                        // still genuinely in flight — `animusd`'s own
                        // `CLIENT_TIMEOUT`, 10s, comfortably exceeds
                        // `RECOVERY_GRACE`, 5s — racing the recovery
                        // resolver's own post-grace push) can each conclude
                        // "commit" and each get their own entry accepted;
                        // whichever applies first is definitionally the
                        // winner (this group's one totally-ordered log is
                        // still the sole arbiter), and this second entry is
                        // exactly the same *legal* duelling-decider shape as
                        // the `Aborted` arm below — a logged no-op, never an
                        // assert. The one case that stays a hard assert
                        // (impossible by construction, no live decider
                        // reachable) is two *conflicting* decisions racing
                        // to a genuinely-simultaneous first-applied log
                        // position, which cannot happen in one sequential
                        // log — that invariant is unaffected; this arm only
                        // relaxes "same outcome, different ts". Every
                        // resolve caller (`ClientCtx::cp_txn`/`txn_recover`,
                        // `txn_resolver_loop`) already re-reads the record's
                        // *actual* decided status before resolving anything
                        // (never assumes its own proposal won), and the
                        // `TxnTracker` update below only ever happens on the
                        // *first*-applied decision (the losing entry never
                        // touches it) — so no caller can ever resolve using
                        // a losing, stale `commit_ts`. See the ADR's PR6
                        // amendment for the full account (found live by the
                        // multi-tablet transaction corpus under
                        // participant-leader-kill fault injection).
                        txn::TxnStatus::Committed { commit_ts } => {
                            tracing::warn!(
                                ?txn_id,
                                first_commit_ts = ?commit_ts,
                                second_commit_ts = ?ts,
                                "raftkv: TxnCommit lost to an earlier-applied TxnCommit on the \
                                 same record, at a different ts (duelling deciders reaching the \
                                 same outcome independently — log order is the ballot); no-op"
                            );
                        }
                        // ADR 0018 §2/PR5 (decision-semantics amendment):
                        // recovery makes duelling deciders legal — a
                        // still-live coordinator's commit can race a
                        // recovery pusher's abort. The anchor's own Raft log
                        // is the sole arbiter: whichever decision applied
                        // FIRST already flipped the record and updated the
                        // tracker; this later, losing proposal is a logged
                        // no-op, never an assert. A caller must re-read the
                        // record's actual status (`txn_status_local`) to
                        // report honestly rather than assume its own
                        // proposal won.
                        txn::TxnStatus::Aborted => {
                            tracing::warn!(
                                ?txn_id,
                                commit_ts = ?ts,
                                "raftkv: TxnCommit lost to a prior TxnAbort on the same record \
                                 (duelling decider — both outcomes are legal, log order is the \
                                 ballot); no-op"
                            );
                        }
                        // Issue #1380: a decision arriving after the record
                        // settled lost to the earlier decision exactly like
                        // the two arms above; the stub keeps that outcome.
                        txn::TxnStatus::Settled { .. } => {
                            tracing::warn!(
                                ?txn_id,
                                commit_ts = ?ts,
                                "raftkv: TxnCommit arrived after the record settled — no-op \
                                 (the settled stub keeps the first decision)"
                            );
                        }
                    },
                }
            }
            KvCommand::TxnAbort {
                txn_id,
                record_key,
                ts,
                orphan_created_ts,
            }
            | KvCommand::TxnAbortSealChecked {
                txn_id,
                record_key,
                ts,
                orphan_created_ts,
            } => {
                flush_pending(storage, &mut pending, metrics, halted).await;
                let physical_record = scope.physical(&record_key);
                let current = storage
                    .get(&physical_record)
                    .await
                    .expect("raftkv txn abort read")
                    .and_then(|vv| txn::decode_record(&vv.value));
                match current {
                    // ADR 0018 §2/PR5: no record exists at all — either
                    // the ordinary fence-miss no-op (unchanged: the
                    // anchor's own stage never landed here, `None` is
                    // this arm's caller-supplied signal that this isn't a
                    // recovery push), or a recovery pusher's orphan-abort
                    // tombstone (`Some(created_ts)`): synthesize a fresh
                    // `Aborted` record directly. Safe unconditionally —
                    // there is no existing record here to resurrect or
                    // clobber (that's the `Some(r) => ..` arm below,
                    // untouched). `intent_spans` is empty: unknown, since
                    // no real record ever existed to learn participants
                    // from — a documented residual (proactive resolver
                    // fan-out can't reach unlisted participants this way;
                    // on-demand resolution via any reader hitting any of
                    // their own intents is unaffected, since that path
                    // routes through this record's `record_table`/
                    // `record_key` — carried in the intent envelope
                    // itself — never through `intent_spans`).
                    None => {
                        if let Some(created_ts) = orphan_created_ts {
                            let record = txn::TxnRecord {
                                txn_id: txn_id.clone(),
                                status: txn::TxnStatus::Aborted,
                                intent_spans: Vec::new(),
                                created_ts,
                            };
                            storage
                                .merge(
                                    &physical_record,
                                    &txn::encode_record(&record),
                                    hlc::pack(ts),
                                )
                                .await
                                .expect("raftkv apply txn orphan-abort tombstone");
                            tracing::warn!(
                                ?txn_id,
                                ?record_key,
                                ?created_ts,
                                "raftkv: recovery created an orphan-abort tombstone (no record \
                                 ever existed for this txn_id — a stale intent with a crashed \
                                 or fence/seal-missed anchor stage)"
                            );
                        }
                    }
                    Some(r) if r.txn_id != txn_id => {
                        panic!(
                            "raftkv txn abort: record at {record_key:?} belongs to a \
                             different txn ({:?} != {txn_id:?})",
                            r.txn_id
                        );
                    }
                    Some(r) => match r.status {
                        txn::TxnStatus::Pending => {
                            let record = txn::TxnRecord {
                                status: txn::TxnStatus::Aborted,
                                ..r
                            };
                            storage
                                .merge(
                                    &physical_record,
                                    &txn::encode_record(&record),
                                    hlc::pack(ts),
                                )
                                .await
                                .expect("raftkv apply txn abort");
                            let mut t = txn_tracker.lock().expect("txn tracker poisoned");
                            t.pending.remove(&txn_id);
                            let entry = (record_key, txn::TxnOutcome::Aborted);
                            t.unresolved_decided.insert(txn_id.clone(), entry.clone());
                            t.unsettled.insert(txn_id, entry);
                        }
                        // Idempotent WAL-replay re-application.
                        txn::TxnStatus::Aborted => {}
                        // ADR 0018 §2/PR5: the dual of `TxnCommit`'s
                        // duelling-decider no-op above — this abort lost to
                        // a prior commit on the same record. Legal, logged,
                        // never an assert; see that arm's doc for the full
                        // argument.
                        txn::TxnStatus::Committed { commit_ts } => {
                            tracing::warn!(
                                ?txn_id,
                                ?commit_ts,
                                abort_ts = ?ts,
                                "raftkv: TxnAbort lost to a prior TxnCommit on the same record \
                                 (duelling decider — both outcomes are legal, log order is the \
                                 ballot); no-op"
                            );
                        }
                        // Issue #1380: see the matching `TxnCommit` arm.
                        txn::TxnStatus::Settled { .. } => {
                            tracing::warn!(
                                ?txn_id,
                                abort_ts = ?ts,
                                "raftkv: TxnAbort arrived after the record settled — no-op \
                                 (the settled stub keeps the first decision)"
                            );
                        }
                    },
                }
            }
            KvCommand::TxnResolve {
                txn_id,
                record_key,
                keys,
                outcome,
                ts,
            } => {
                flush_pending(storage, &mut pending, metrics, halted).await;
                // ADR 0018 §2/PR4: `outcome` is carried explicitly by the
                // command rather than re-derived by reading `record_key`
                // locally — see `KvCommand::TxnResolve`'s doc. This is what
                // lets a non-anchor participant (whose own tablet never
                // holds the record at all) resolve its own intents
                // uniformly with the anchor.
                {
                    let outcome_commit_ts: Option<HlcTimestamp> = match &outcome {
                        txn::TxnOutcome::Committed { commit_ts } => Some(*commit_ts),
                        txn::TxnOutcome::Aborted => None,
                    };
                    // `Some(record) if record.txn_id == txn_id` means *this*
                    // group holds `txn_id`'s own record, i.e. this group
                    // **is** the anchor for this transaction (only an
                    // anchor's own `TxnStage` ever writes it — see
                    // `KvCommand::TxnStage`'s `is_anchor` doc) — never a
                    // non-anchor participant, and never a different
                    // transaction's own coincidentally colliding key
                    // (`record_key` is derived from `txn_id` itself).
                    //
                    // (An earlier PR3 draft also witnessed `outcome`'s
                    // `commit_ts` into a non-anchor participant's clock here,
                    // to let a lagging participant catch up to the anchor's
                    // pace. Abandoned: even gated to a genuine non-anchor
                    // participant, that witness reignited a clock-witnessing
                    // runaway under sustained cross-group transaction + read
                    // load — confirmed super-linear in round count by
                    // `tests/ts_cache.rs`'s `cross_group_txn_traffic_never_
                    // lets_either_groups_clock_run_away`, which stays as a
                    // permanent regression against re-introducing it. See
                    // ADR 0018 §2's write-loss amendment for the full story
                    // and why the real fix is the fence below instead.)
                    let local_record = storage
                        .get(&scope.physical(&record_key))
                        .await
                        .expect("raftkv txn resolve record read")
                        .and_then(|vv| txn::decode_record(&vv.value));
                    // ADR 0046 A1: read every key's own current value up
                    // front — before deciding the whole-or-nothing fence
                    // gate below — so that gate can also cover the derived
                    // kind keys a commit is about to materialize (the #213
                    // lesson: every key-writing command must carry AND
                    // enforce the apply-time fence over every key it
                    // writes, not just a subset). One read per key, reused
                    // by the resolve loop further down — never a second
                    // read pass.
                    struct ResolvedIntent {
                        staged_value: Option<Vec<u8>>,
                        intent_version: Version,
                        kind_writes: Vec<KindWrite>,
                        change_log: Option<(Vec<u8>, Vec<u8>)>,
                        prior: txn::IntentPrior,
                    }
                    let mut resolved: Vec<Option<ResolvedIntent>> = Vec::with_capacity(keys.len());
                    for key in &keys {
                        let found = storage
                            .get(&scope.physical(key))
                            .await
                            .expect("raftkv txn resolve key read")
                            .and_then(|vv| match txn::decode_envelope(&vv.value) {
                                txn::Envelope::Intent {
                                    txn_id: found,
                                    staged_value,
                                    kind_writes,
                                    change_log,
                                    prior,
                                    ..
                                } if found == txn_id => Some(ResolvedIntent {
                                    staged_value,
                                    intent_version: vv.version,
                                    kind_writes,
                                    change_log,
                                    prior,
                                }),
                                // Already resolved, or a different/newer
                                // txn's intent has since overwritten this
                                // key — nothing of ours left here.
                                // Idempotent no-op.
                                _ => None,
                            });
                        resolved.push(found);
                    }
                    // ADR 0018 §2 write-loss amendment (Bug 3): every key in
                    // `keys` must fall inside this entry's own `fence` (and
                    // not a range this group has since sealed off) — the
                    // structural seatbelt against a caller (present or
                    // future) that misroutes a resolve to the wrong tablet,
                    // exactly like `TxnStage`'s own fence check above and
                    // `KvCommand::TxnResolve`'s doc. Whole-or-nothing, not
                    // per-key: a partial reject would leave some of this
                    // transaction's keys resolved and others not, the same
                    // torn state a fence exists to prevent elsewhere.
                    //
                    // ADR 0046 A1 extends this same gate to the derived
                    // kind keys a commit is about to materialize (LSI rows,
                    // the change-log record) — new key-writing surface this
                    // entry didn't have before, and just as capable of
                    // landing on the wrong tablet if misrouted. The
                    // change-log record's own key isn't checked here (its
                    // HLC suffix isn't even minted yet at this point,
                    // exactly like `KindBatch`'s own arm never fence-checks
                    // its `change_log` prefix directly — it rides under the
                    // same entry-wide gate as `kind_writes`' keys instead).
                    let all_in_fence = keys.iter().all(|k| !is_sealed(sealed, k))
                        && resolved.iter().flatten().all(|ri| {
                            ri.kind_writes
                                .iter()
                                .all(|(_, kk, _)| !is_sealed(sealed, kk))
                        });
                    // ADR 0018 §2/PR6 hardening (defense-in-depth, not a
                    // reproduced bug): every current decider
                    // (`animusd`'s ordinary `cp_txn` commit path and its
                    // recovery pusher alike — see `txn_commit_at_least`/
                    // `txn_abort`'s doc) already re-reads the record's
                    // *actual* decided status before resolving, rather than
                    // trusting its own candidate outcome. But nothing at
                    // apply time structurally enforced that discipline —
                    // a future caller that resolved from a stale/assumed
                    // outcome instead of a re-read would be
                    // LWW-unrepairable (this key's version chain would
                    // carry a wrong-outcome rewrite no later correct
                    // resolve can undo). When this group holds
                    // `record_key` locally — i.e. this is the anchor's own
                    // group for `txn_id` — cross-check the carried
                    // `outcome` against the record's real `status` and
                    // refuse to resolve on a mismatch, whole-or-nothing,
                    // rather than silently applying the wrong outcome.
                    // **No known live violator as of PR6; guards a class,
                    // not a reproduced bug** (see the PR6 audit recorded in
                    // `docs/engineering-lessons.md` and ADR 0018's PR5
                    // amendment §1's corrective note).
                    //
                    // A non-anchor participant's own apply cannot run this
                    // check at all — its tablet never holds a copy of
                    // `record_key`'s record (that's the entire reason
                    // `outcome` travels explicitly on this command; see
                    // `KvCommand::TxnResolve`'s doc). That residual is
                    // accepted, not fixed, here: closing it would need the
                    // resolver to also carry the record's own decision
                    // `ts` so a participant could at least reject an
                    // outcome inconsistent with it, which is left for a
                    // future PR if the cost proves worth it.
                    let outcome_mismatch = match &local_record {
                        Some(record) if record.txn_id == txn_id => match (&record.status, &outcome)
                        {
                            (
                                txn::TxnStatus::Committed { commit_ts: rec_ts },
                                txn::TxnOutcome::Committed { commit_ts: out_ts },
                            ) => rec_ts != out_ts,
                            (txn::TxnStatus::Aborted, txn::TxnOutcome::Aborted) => false,
                            // Issue #1380: a settled stub still knows the decision.
                            (txn::TxnStatus::Settled { outcome: rec, .. }, out) => rec != out,
                            // Resolving before the record itself ever
                            // decided, or a flat Committed-vs-Aborted
                            // disagreement — either way, a mismatch.
                            _ => true,
                        },
                        // No local record for this exact `txn_id` — either
                        // a non-anchor participant (nothing to check), or
                        // this group is the anchor but hasn't applied its
                        // own decision yet in this same batch (can't
                        // happen: `TxnCommit`/`TxnAbort` always apply
                        // strictly before the `TxnResolve` that follows
                        // them — see `txn_commit_at_least`/`txn_abort`'s
                        // callers). Proceed either way; this is the
                        // expected, common case.
                        _ => false,
                    };
                    if outcome_mismatch {
                        tracing::warn!(
                            ?txn_id,
                            ?record_key,
                            carried_outcome = ?outcome,
                            "raftkv: TxnResolve's carried outcome does not match the anchor's own \
                             decided record — skipping resolve as defense-in-depth (no known live \
                             violator as of PR6; guards a class, not a reproduced bug)"
                        );
                    }
                    // ADR 0018 §2 write-loss amendment §3/§6: record *why*,
                    // not just whether, this resolve no-op'd — see
                    // `ResolveOutcome`'s doc for the coordinator-facing
                    // meaning of each variant. `OutcomeMismatch` takes
                    // priority over `Fenced` here only because both are
                    // already mutually exclusive whole-entry no-ops in the
                    // loop below (`outcome_mismatch || !all_in_fence`);
                    // either could in principle be true at once, and
                    // `OutcomeMismatch` is the more specific diagnosis when
                    // it is.
                    let resolve_outcome = if outcome_mismatch {
                        txn::ResolveOutcome::OutcomeMismatch
                    } else if !all_in_fence {
                        txn::ResolveOutcome::Fenced
                    } else {
                        txn::ResolveOutcome::Resolved
                    };
                    let version = hlc::pack(ts);
                    // Issue #852: this loop calls `materialize_derived`
                    // ONCE PER RESOLVED KEY, all at the identical `ts` — a
                    // multi-key `TransactWriteItems` commit's actual
                    // concrete trigger. `materialize_derived`'s own
                    // internal enumeration only sees ONE call's own
                    // `change_log` slice (0 or 1 elements here — `TxnWrite`
                    // carries at most its own record), so it cannot by
                    // itself disambiguate across separate calls; this
                    // counter threads the running ordinal across the whole
                    // loop instead, so keys resolved 2nd/3rd/... in one
                    // entry get distinct ordinals rather than every call
                    // independently starting over at 0.
                    let mut next_ordinal: u32 = 0;
                    for (key, resolved_intent) in keys.iter().zip(resolved) {
                        if outcome_mismatch || !all_in_fence {
                            continue; // whole-or-nothing: skip every key, not just this one
                        }
                        let physical_key = scope.physical(key);
                        let Some(ResolvedIntent {
                            staged_value,
                            intent_version,
                            kind_writes,
                            change_log,
                            prior,
                        }) = resolved_intent
                        else {
                            continue; // nothing left here to resolve (idempotent no-op)
                        };
                        // ADR 0018 §2 write-loss amendment (Part B) /
                        // issue #834: every branch below already treats this
                        // key as resolved (it is removed from `TxnTracker`,
                        // and the coordinator's own client-facing ack was
                        // computed independently); this variant's own
                        // `fence` (above, in `KvCommand::TxnResolve`'s doc)
                        // is the structural backstop against a misrouted
                        // resolve leaving a foreign tablet's key permanently
                        // unable to land correctly. The commit/abort-restore
                        // writes below used to call `storage.merge`/
                        // `merge_tombstone` directly (one `fsync` per key)
                        // and check the returned `took_effect` against
                        // `surface_suspicious_merge_noop`'s soft seatbelt.
                        // Issue #834 routes them through the shared
                        // `pending` run instead — one coalesced `fsync` per
                        // `TxnResolve` entry, however many keys it commits,
                        // and `flush_pending`'s halted-gated error tolerance
                        // for free — which means `merge`'s per-op
                        // `took_effect` is no longer observed here. That
                        // diagnostic is a deliberately soft, metric+log-only
                        // seatbelt with no correctness role (see ADR 0018's
                        // "kept from the investigation" §3, "deliberately
                        // not a hard assert"); the real safety net is the
                        // `fence` above, which is untouched by this change.
                        // See ADR 0018's 2026-09-16 amendment. It stays live
                        // on `Cas`'s swap and `TxnStage`'s own intent write,
                        // neither of which this change touches.
                        match outcome_commit_ts {
                            Some(_commit_ts) => {
                                match staged_value {
                                    // Committed: the staged value becomes the
                                    // committed value.
                                    Some(v) => {
                                        pending.push(MergeOp::put(
                                            physical_key.clone(),
                                            txn::encode_committed(&v),
                                            version,
                                        ));
                                    }
                                    // A staged delete resolves to an actual
                                    // tombstone — the only place `TxnResolve`
                                    // writes one, since it's finalizing an
                                    // already-decided delete, not guessing.
                                    None => {
                                        pending.push(MergeOp::tombstone(
                                            physical_key.clone(),
                                            version,
                                        ));
                                    }
                                }
                                // ADR 0046 A1 ("materialize-at-resolve"): on
                                // commit only, materialize this write's
                                // derived kind-scope rows + change-log
                                // record — via the SAME shared helper
                                // `KindBatch`'s own apply arm uses — at THIS
                                // resolve entry's own `ts`, never the
                                // transaction's `commit_ts` and never the
                                // stage's own `ts` (ADR 0018 §2 B1: the key
                                // position must be monotone in this
                                // tablet's own log, which only the entry
                                // that actually fixes commit order can
                                // provide). Discarded entirely on abort —
                                // see the `None` arm below. `next_ordinal`
                                // (issue #852) threads the running ordinal
                                // across every key this loop resolves, so a
                                // multi-key commit's records land at
                                // distinct `(ts, ordinal)` pairs rather than
                                // every one colliding on ordinal 0 — see
                                // this loop's own doc, above.
                                let starting_ordinal = next_ordinal;
                                next_ordinal = materialize_derived(
                                    kind_scopes,
                                    &kind_writes,
                                    // A `TxnWrite` carries at most one record
                                    // (its own); the helper's slice shape
                                    // exists for the marker-batch case.
                                    change_log.as_slice(),
                                    ts,
                                    &mut pending,
                                    next_ordinal,
                                );
                                // Issue #859: only when THIS call actually
                                // materialized a record (`next_ordinal`
                                // advanced) — `change_log` can be empty for
                                // a resolved key with no record of its own.
                                if next_ordinal > starting_ordinal {
                                    note_hot_change_write(hot_change_max, ts, next_ordinal - 1);
                                }
                            }
                            None => {
                                // Aborted: restore whatever this key held
                                // immediately before the intent — never a
                                // tombstone over a committed value, which
                                // would lose an acknowledged write (see
                                // `txn.rs`'s module doc). A current
                                // (`txn-envelope` v2) intent carries that
                                // value itself (`IntentPrior::Known`,
                                // captured by `TxnStage`'s apply from the
                                // key's latest record when the intent was
                                // written), so the restore never depends on
                                // the engine still holding MVCC history
                                // below the intent — which `LsmEngine`
                                // compaction GC and a latest-only
                                // `InstallSnapshot` image both discard (ADR
                                // 0018 §2's 2026-10-04 amendment: an
                                // aborted transaction tombstoned acked
                                // writes). Only a legacy v1 intent
                                // (`IntentPrior::Unknown`) still falls back
                                // to the one-MVCC-version lookback; that is
                                // sound only while the history is retained,
                                // and only because ADR 0018 §2/PR6's
                                // writer-push-intents guard
                                // (`KvCommand::TxnStage`'s doc) rules out
                                // another transaction's live intent sitting
                                // one version below.
                                let restored: Option<Vec<u8>> = match prior {
                                    txn::IntentPrior::Known(prior) => {
                                        prior.map(|v| txn::encode_committed(&v))
                                    }
                                    txn::IntentPrior::Unknown => storage
                                        .get_at(&physical_key, intent_version.saturating_sub(1))
                                        .await
                                        .expect("raftkv txn resolve prior read")
                                        .map(|pvv| pvv.value),
                                };
                                // Issue #834: queued onto `pending` like the
                                // commit branch above — see this match's own
                                // doc for why `took_effect`/
                                // `surface_suspicious_merge_noop` are no
                                // longer checked here.
                                match restored {
                                    Some(committed_envelope) => {
                                        pending.push(MergeOp::put(
                                            physical_key.clone(),
                                            committed_envelope,
                                            version,
                                        ));
                                    }
                                    None => {
                                        pending.push(MergeOp::tombstone(
                                            physical_key.clone(),
                                            version,
                                        ));
                                    }
                                }
                            }
                        }
                        // ADR 0018 §2/PR6 seatbelt (issue #298 shape A):
                        // durably record that THIS exact transaction's
                        // intent at this key has now been resolved here
                        // (commit or abort — both leave nothing of
                        // `txn_id`'s own at this key), in the SAME merge
                        // batch as the resolve itself so the two are
                        // atomic, so a stale/duplicate `TxnStage`
                        // re-arriving for the identical `(key, txn_id)` is
                        // rejected on every replica instead of
                        // resurrecting it — see `TxnStage`'s own
                        // resurrection guard and `txn::resolved_marker_key`.
                        #[cfg(feature = "legacy-r1-model")]
                        let legacy_r1 = txn_tracker.lock().expect("txn tracker poisoned").legacy_r1;
                        #[cfg(not(feature = "legacy-r1-model"))]
                        let legacy_r1 = false;
                        if legacy_r1 {
                            #[cfg(feature = "legacy-r1-model")]
                            txn_tracker
                                .lock()
                                .expect("txn tracker poisoned")
                                .record_resolution(scope.physical(key), txn_id.clone());
                        } else {
                            pending.push(MergeOp::put(
                                scope.physical(&txn::resolved_marker_key(key)),
                                txn::encode_resolved_marker(&txn_id),
                                version,
                            ));
                        }
                    }
                    // ADR 0018 §2/PR5, refined by the write-loss amendment
                    // §3/§6 fix: this group's own recovery-retry bookkeeping
                    // may only be retired by a GENUINE resolve — a
                    // `Fenced`/`OutcomeMismatch` no-op touched no intent at
                    // all, so clearing it here (the pre-fix behavior, which
                    // ran unconditionally before this outcome was even
                    // computed) would let `txn_resolver_loop`'s passive
                    // sweep silently give up on a transaction that still
                    // needs resolving on whichever tablet actually owns
                    // these keys now — exactly the "resolve reports success
                    // but the intent stays live" shape the amendment's
                    // captured trace describes. `unresolved_decided` only
                    // ever holds entries this group itself anchors (see its
                    // own doc), so a plain `remove` on a `txn_id` this group
                    // never tracked (a pure participant applying its own
                    // resolve) is a harmless no-op either way.
                    if resolve_outcome == txn::ResolveOutcome::Resolved {
                        txn_tracker
                            .lock()
                            .expect("txn tracker poisoned")
                            .unresolved_decided
                            .remove(&txn_id);
                    }
                    resolve.lock().expect("resolve outcomes poisoned").record(
                        index,
                        term,
                        resolve_outcome,
                    );
                }
            }
            // Issue #1380 (`Gate::TxnSettled`): rewrite each decided record as
            // a Settled stub. Per entry a deterministic no-op unless the record
            // here is this transaction's own decided, not-yet-settled record
            // outside any sealed range (see the variant's doc). The tracker
            // update is on EVERY replica -- that is what drains a follower.
            KvCommand::TxnSettle { entries, ts } => {
                flush_pending(storage, &mut pending, metrics, halted).await;
                for (txn_id, record_key) in entries {
                    if is_sealed(sealed, &record_key) {
                        continue;
                    }
                    let physical_record = scope.physical(&record_key);
                    let Some(record) = storage
                        .get(&physical_record)
                        .await
                        .expect("raftkv txn settle read")
                        .and_then(|vv| txn::decode_record(&vv.value))
                    else {
                        continue;
                    };
                    if record.txn_id != txn_id {
                        tracing::warn!(
                            ?txn_id,
                            found = ?record.txn_id,
                            "raftkv: TxnSettle names a record that belongs to a different txn — \
                             no-op"
                        );
                        continue;
                    }
                    let Some(outcome) = record.status.decided_outcome() else {
                        continue; // Pending: nothing decided to settle
                    };
                    if matches!(record.status, txn::TxnStatus::Settled { .. }) {
                        continue; // idempotent WAL-replay re-application
                    }
                    let stub = txn::TxnRecord {
                        txn_id: txn_id.clone(),
                        status: txn::TxnStatus::Settled {
                            outcome,
                            settled_ts: ts,
                        },
                        intent_spans: Vec::new(),
                        created_ts: record.created_ts,
                    };
                    storage
                        .merge(&physical_record, &txn::encode_record(&stub), hlc::pack(ts))
                        .await
                        .expect("raftkv apply txn settle");
                    let mut t = txn_tracker.lock().expect("txn tracker poisoned");
                    t.unresolved_decided.remove(&txn_id);
                    t.unsettled.remove(&txn_id);
                    t.settled.insert(txn_id, (record_key, ts));
                }
            }
            // Issue #1380 (`Gate::TxnSettled`): delete Settled stubs old enough
            // (`TXN_SETTLED_REAP_AGE` of HLC wall time between the stub's
            // `settled_ts` and this entry's `ts`). The age test lives here, in
            // the deterministic apply, so no proposer can delete a young stub.
            KvCommand::TxnReap { entries, ts } => {
                flush_pending(storage, &mut pending, metrics, halted).await;
                for (txn_id, record_key) in entries {
                    if is_sealed(sealed, &record_key) {
                        continue;
                    }
                    let physical_record = scope.physical(&record_key);
                    let Some(record) = storage
                        .get(&physical_record)
                        .await
                        .expect("raftkv txn reap read")
                        .and_then(|vv| txn::decode_record(&vv.value))
                    else {
                        continue;
                    };
                    let txn::TxnStatus::Settled { settled_ts, .. } = record.status else {
                        continue;
                    };
                    let old_enough = record.txn_id == txn_id
                        && ts.wall_ms.saturating_sub(settled_ts.wall_ms)
                            >= TXN_SETTLED_REAP_AGE.as_millis() as u64;
                    if !old_enough {
                        continue;
                    }
                    pending.push(MergeOp::tombstone(physical_record, hlc::pack(ts)));
                    txn_tracker
                        .lock()
                        .expect("txn tracker poisoned")
                        .settled
                        .remove(&txn_id);
                }
            }
            // `NoOp` carries no `ts` (`command_ts` returns `None`), so the
            // pre-match monotonicity check skips it.
            KvCommand::NoOp => {}
        }
        max_index = index; // ascending; watermark advances after the final flush
    }
    // Apply any trailing Put/Delete run under one final sync. Only now does the
    // engine reflect every index in this pass. Runs unconditionally, whether
    // the loop above drained every effect or broke early on `halted` — the
    // entries already matched before the break earned real, if buffered,
    // work (sealed/frozen/txn-tracker bookkeeping, recorded CAS/stage/
    // kind-batch outcomes), so flushing what's already accumulated in
    // `pending` makes that work durable instead of silently discarding it;
    // it costs nothing extra (this call already runs on every pass) and
    // keeps `max_index`/`engine_applied` an honest reflection of what is
    // actually merged (see the `halted` check inside the loop above for why
    // an early break is safe either way).
    flush_pending(storage, &mut pending, metrics, halted).await;
    // Publish the watermark: the engine now holds all effects through `max_index`,
    // so linearizable reads may serve up to it and compaction may snapshot up to it.
    // (Issue #554's DURABLE watermark marker is written only at compaction/
    // install time, not here on every ordinary pass — see the compaction
    // block below for why.)
    if max_index > 0 {
        engine_applied.fetch_max(max_index, Ordering::SeqCst);
        applied_watch.bump(max_index);
    }

    // Compact once the *engine* has merged enough past the snapshot base: truncate
    // the Raft log prefix and rewrite the WAL to its bounded image (ADR 0017 A.2).
    // We snapshot only up to `engine_applied`, not the core's `last_applied`
    // (which the async apply lags) — else the truncated log prefix would run past
    // what the engine state contains. This task is the only engine writer, so
    // nothing merges between reading `ea` and the snapshot below.
    //
    // **The engine image is built lazily, on demand** (audit P1/P5): threshold
    // compaction alone no longer scans + serializes the whole tablet — that cost
    // was paid every `COMPACT_THRESHOLD` applies on every replica, and the image
    // then sat resident in the core forever, whether or not any follower ever
    // needed a snapshot. Instead, when the core's replication path actually needs
    // to ship an `InstallSnapshot` and has no image (`take_snapshot_needed`), this
    // pass scans the engine once, re-bases the snapshot to exactly what that image
    // reflects (`snapshot_upto(ea)` *before* `set_snapshot_blob`, so base and
    // image agree), and installs it; the core drops the image again once no
    // transfer is in flight. A `KvState` WAL snapshot record carries only the unit
    // placeholder, so the threshold rewrite never needed the image bytes.
    let ea = engine_applied.load(Ordering::SeqCst);
    let now = env.now();
    let (
        behind,
        image_needed,
        transfer_in_flight,
        transfer_progress,
        compaction_floor,
        learner_transfer_in_flight,
    ) = {
        let mut c = core.lock().expect("raftkv core poisoned");
        let transfer_peers = c.snapshot_transfer_peers();
        let transfer_progress: u64 = transfer_peers
            .iter()
            .map(|p| c.snapshot_chunk_advances(p))
            .sum();
        // Issue #1064: whether the (or a) transfer currently in flight is to
        // a LEARNER specifically — see `emergency_ceiling_hit`'s own doc a
        // few lines down for why this, not `compaction_floor`, is where a
        // joining learner's in-flight transfer gets protected. Deliberately
        // NOT a standing, entry-count-capped retention floor for a learner's
        // ordinary (no transfer in flight) position — an earlier draft of
        // this fix tried exactly that (mirroring `compaction_floor`'s own
        // voters-only shape) and it silently reintroduced the pre-#1047
        // wedge for a fully PARTITIONED learner: with no transfer ever in
        // flight (nothing to send to a peer nothing can reach), a bare
        // `match_index`-based floor pins compaction at the learner's own
        // (permanently `0`) position for as long as `last_log_index` stays
        // under `COMPACT_RETENTION_CAP_ENTRIES` (4096) — confirmed live
        // against `tests/snapshot_transfer_survives_compaction.rs`'s own
        // `a_stalled_partitioned_peer_does_not_block_compaction_forever`,
        // whose own 4000-round budget never reaches that cap. A floor with
        // no idle-time escape hatch is exactly the class of "bound only in
        // entries, not in whether anything is actually stalled" mistake
        // this issue's own `COMPACT_DEFER_EMERGENCY_CEILING` fix (below)
        // exists to move away from — see `docs/lessons/testing/2026-09-28-
        // a-wal-bound-safety-valve-sized-in-entries-is-not-a-progress-
        // guarantee.md`. The repeated-small-reinstall cost for a learner
        // that has already caught up once and is merely waiting on its next
        // ack (this constant's own follow-on finding) is accepted as-is:
        // bounded by `idle_ceiling_hit`/`emergency_ceiling_hit` exactly like
        // any other in-flight transfer once it recurs, never by pre-empting
        // ordinary threshold compaction ahead of time.
        let learner_transfer_in_flight = c.learners().iter().any(|l| transfer_peers.contains(l));
        (
            ea.saturating_sub(c.snapshot_index()),
            c.take_snapshot_needed(),
            c.snapshot_transfer_in_flight(),
            transfer_progress,
            c.compaction_floor(COMPACT_RETENTION_CAP_ENTRIES),
            learner_transfer_in_flight,
        )
    };
    // Follower-aware retention (etcd-style, issue found live alongside PR
    // #1047's flood): a THRESHOLD-triggered compaction must not advance the
    // base past the slowest-but-still-worth-retaining-for peer's own
    // `match_index` — see `RaftCore::compaction_floor`'s own doc. `None`
    // (not the leader, no peers, or every peer already excluded by the hard
    // cap) means retain nothing extra: compact all the way to `ea`, exactly
    // as before this existed. This clamps only the ACTUAL base the
    // threshold path advances to, never the `behind`/`threshold_hit`
    // trigger below — those stay computed against `ea` unclamped, so a
    // caught-up-to-the-floor group's own cadence for even ATTEMPTING
    // compaction is unchanged; a floor below `ea` just means some of those
    // attempts advance the base by less than the full amount currently
    // applied, until the retained peers ack far enough to let it catch up.
    let compact_target = ea.min(compaction_floor.unwrap_or(ea));
    // Issues #532/#537 (and PR #1047's amendment below): a
    // THRESHOLD-triggered base advance (never an `image_needed` one — a
    // peer is actively waiting on that image, so it must always proceed) is
    // deferred while some peer's chunked transfer is genuinely in flight,
    // UNLESS the defer has now sat IDLE (no forward progress at all) for
    // `COMPACT_DEFER_IDLE_CEILING` (issue #898 follow-up — see that
    // constant's own doc: a peer that never acks at all — down,
    // partitioned, or crashed — must not wedge this replica's own
    // compaction indefinitely), OR `behind` has grown all the way to
    // `COMPACT_DEFER_EMERGENCY_CEILING` — a last-resort WAL-retention bound
    // for the pathological case of a transfer that keeps inching forward
    // just often enough to keep resetting the idle clock without ever
    // landing (see that constant's own doc for why `behind` alone used to
    // be an independent, much lower trigger here, and why that was the
    // PR #1047 flood: it fired on a transfer that was genuinely
    // advancing, just slower than the sustained write rate, restarting it
    // from chunk 0 over and over). Below both ceilings this gives a real
    // in-flight transfer a genuine window to land before the next
    // threshold crossing would otherwise yank it back to chunk 0 forever.
    //
    // `compact_threshold`/`compact_emergency_ceiling` below read
    // `compact_tuning`'s own possibly-test-overridden value (production:
    // always the compiled-in constant — see `CompactTuning`'s own doc).
    let compact_threshold = compact_tuning.threshold();
    let compact_emergency_ceiling = compact_tuning.emergency_ceiling();
    let would_defer = behind >= compact_threshold && transfer_in_flight;
    // Real forward progress (the tracked sum changed since the last pass)
    // restarts the idle clock — this bounds idle time since the LAST
    // advance, never total transfer duration. `None` (first observation of
    // this streak) also counts as "just restarted."
    let progressed = compact_defer_progress.is_some_and(|prev| prev != transfer_progress);
    let idle_since = if progressed {
        None
    } else {
        *compact_defer_since
    };
    let idle_ceiling_hit = would_defer
        && idle_since.is_some_and(|since| {
            now.0.saturating_sub(since.0) >= COMPACT_DEFER_IDLE_CEILING.as_nanos() as u64
        });
    // Issue #1064's own field-scale finding: `COMPACT_DEFER_EMERGENCY_
    // CEILING` is a WAL-retention safety valve sized in LOG ENTRIES, which is
    // not a bound on real progress at all under a continuous writer — a
    // joining learner's transfer is fully in-flight and genuinely advancing
    // (never idle long enough to trip `idle_ceiling_hit`), but `behind`
    // itself climbs at the WRITE rate, wholly independent of how close the
    // transfer is to landing; a write rate the learner's own disk can
    // otherwise sustain in steady state can still cross this ceiling before
    // one (increasingly large) image ever completes, forcing
    // `snapshot_upto` to invalidate it and restart from chunk 0 against a
    // still-larger image — forever, without the emergency ceiling itself
    // ever being what's actually stalled. See `docs/lessons/testing/`'s
    // matching entry and this ADR's own amendment for the full account.
    //
    // Fixed by never letting the emergency ceiling override a transfer that
    // is in flight to a LEARNER: a learner's own bounded catch-up contract
    // (ADR 0058 Train 1 — it is expected to need exactly one `InstallSnapshot`
    // before promotion, not a running total of entries applied elsewhere)
    // means the only question worth asking about ITS transfer is "is it
    // actually progressing," which `idle_ceiling_hit` already answers
    // correctly — the entries-sized ceiling adds nothing but a false
    // deadline keyed to a quantity (`behind`) the learner's own transfer has
    // no way to influence. A VOTER's in-flight transfer keeps the original,
    // unmodified behavior (both ceilings, exactly as PR #1047 tuned them) —
    // voters are the flood scenario this mechanism was built for, and their
    // own catch-up is meant to stay on ordinary `AppendEntries`
    // (`compaction_floor`'s own voters-only retention already tries to keep
    // them there in the first place), so an ordinary voter that DOES fall
    // into the snapshot path is still bounded exactly as before.
    let emergency_ceiling_hit = behind >= compact_emergency_ceiling && !learner_transfer_in_flight;
    let threshold_hit = behind >= compact_threshold
        && (!transfer_in_flight || idle_ceiling_hit || emergency_ceiling_hit);
    // PR #1047: a transfer forced out while it was still genuinely in
    // flight is a real restart-from-chunk-0 event, not routine compaction —
    // count it so a flood (many restarts, few/no completed installs) is
    // directly observable instead of inferred from ships-vs-installs.
    if threshold_hit && transfer_in_flight {
        metrics.incr(Metric::CpSnapshotTransferRestarts);
    }
    // Bookkeeping for the NEXT pass: still genuinely deferring (would defer,
    // and didn't just get overridden by either ceiling) keeps the idle
    // clock running (restarting it on real progress); anything else —
    // compaction proceeded, or there is nothing to defer at all — clears
    // both, so a fresh defer streak always starts its own clock rather than
    // inheriting a stale one from an unrelated, long-since-resolved episode.
    if would_defer && !threshold_hit {
        *compact_defer_since = Some(idle_since.unwrap_or(now));
        *compact_defer_progress = Some(transfer_progress);
    } else {
        *compact_defer_since = None;
        *compact_defer_progress = None;
    }
    // Issue #811: a just-completed `InstallSnapshot` (`just_installed_
    // snapshot`, above) must force a WAL rewrite in THIS pass, same as
    // `threshold_hit`/`image_needed` — never deferred by the in-flight-
    // transfer check above (that check exists only for a THRESHOLD-driven
    // base advance; this one is this node's own receive, unrelated to
    // whatever it might separately be sending elsewhere as a leader).
    //
    // Without this, `RaftCore::handle_install_snapshot`'s successful-install
    // path (`animus-control::raft`) durably fixes up the CORE's in-memory
    // `snapshot_index`/log/`snapshot_dirty` synchronously on the consensus
    // loop, but nothing ever flushes that to the WAL FILE: `behind` here is
    // `engine_applied.saturating_sub(snapshot_index)`, and immediately after
    // an install both are set to the identical `last_index` in the same
    // step, so `threshold_hit` is false; `image_needed` is unrelated (it
    // fires only when a PEER needs a snapshot FROM this node); and
    // `RaftCore::has_unflushed_wal` — the consensus loop's own ordinary
    // per-message persist gate — checks only the pending log-append queue
    // and the current term/vote, never `snapshot_dirty`. A replica that
    // caught up ENTIRELY via `InstallSnapshot` (no log entry of its own ever
    // logged) can therefore sit fully caught-up with a WAL file that still
    // reads back empty. A later genuine process restart (`sim.stop` + a
    // fresh `RaftKvNode::start` on the same engine — never `sim.crash`/
    // `sim.restart`, which mute/re-arm the SAME still-live in-memory `Raft
    // Core` and never touch the WAL at all) then recovers from that empty
    // WAL: `drive`'s `fresh_group` check is true, so `RaftCore::recovered`
    // is skipped and the fresh core keeps `snapshot_index == last_applied ==
    // 0` — while `engine_applied` is correctly reseeded from the ENGINE's
    // own durable watermark (already caught up, e.g. `201`). `behind` is
    // then permanently `engine_applied` itself: `snapshot_upto(ea)` clamps
    // to `ea.min(last_applied)`, and `last_applied` is ALSO stuck at `0` on
    // this fresh, never-recovered core, so it can never advance
    // `snapshot_index` past `0` — `behind` never shrinks, `threshold_hit`
    // (recomputed fresh every pass) is `true` forever, and this whole apply
    // task spins `did_work = true` on every single pass with no forward
    // progress: `apply_loop` never reaches its idle
    // `select(ApplyPending, sleep(APPLY_SAFETY_POLL))`, so `SimEnv`'s
    // executor never advances virtual time and `run_for`/`run_until` never
    // return (one CPU core pinned indefinitely — issue #811). Forcing the
    // WAL rewrite here, in the SAME pass that installs the snapshot,
    // durably records `snapshot_index`/the (here, empty) log BEFORE any
    // restart can ever race it, closing the gap at its source rather than
    // papering over the eventual symptom. Regression:
    // `tests/restart_after_install_snapshot.rs`.
    let just_installed_snapshot_needs_wal_rewrite = just_installed_snapshot;
    // Skip compaction once a shutdown is requested: it is only a WAL-bounding
    // optimization (the engine + un-truncated WAL stay consistent without it), and
    // starting a full WAL rewrite while the env is being torn down races the task
    // abort — the `replace` can then fail on a half-gone data dir.
    //
    // Issue #1116: at most one background WAL rewrite is in flight. A
    // threshold-only trigger is recomputed fresh every pass, so it simply
    // waits (the finishing rewrite raises `apply_signal`). `image_needed` and
    // `just_installed_snapshot` are TAKE-ONCE events that cannot be deferred
    // without losing them, so those wait out the running rewrite instead.
    if rewrite.is_busy() && (image_needed || just_installed_snapshot_needs_wal_rewrite) {
        while rewrite.is_busy() && !halted.load(Ordering::SeqCst) {
            env.sleep(WAL_REWRITE_WAIT_POLL).await;
        }
    }
    if (threshold_hit || image_needed || just_installed_snapshot_needs_wal_rewrite)
        && !halted.load(Ordering::SeqCst)
        && !rewrite.is_busy()
    {
        // The on-demand image: a slow whole-engine scan, done with no locks held,
        // and only when a follower is actually waiting on a snapshot.
        let image = if image_needed {
            metrics.incr(Metric::CpSnapshotImageBuilds);
            // Issue #804: carry this apply task's own running `max_applied_ts`
            // in the image header, so a receiver that installs it witnesses
            // every entry this tablet has ever committed — including one
            // whose apply wrote no row — not just `latest_version()`.
            //
            // **Folded with the engine's own durable mark, not used alone**:
            // `max_applied_ts` resets to `None` every time this apply task
            // starts (including after a restart, see `start_inner`'s doc a
            // few lines above this task's own spawn) until the first
            // qualifying entry it processes *this lifetime* runs
            // `assert_ts_monotonic`. A sender that has applied nothing since
            // its last compaction — restarted, then immediately asked for a
            // snapshot by a peer that only just caught up to it — would ship
            // `None` even though its own `hwm.rs` marker (written durably at
            // that last compaction) has already raised `latest_version()` to
            // the true mark. `storage.latest_version()` is exactly as cheap/
            // synchronous here as at the two other witness points (`start_
            // inner`'s own doc), so folding it in costs nothing and closes
            // this restart gap without weakening the entry-level witness the
            // header exists for.
            let engine_mark = hlc::unpack(storage.latest_version());
            let header_ts = Some(match *max_applied_ts {
                Some(ts) => ts.max(engine_mark),
                None => engine_mark,
            });
            Some(engine_image(storage, kind_scopes, header_ts, features).await)
        } else {
            None
        };
        // Issue #811: `did_work` must mean "state provably changed," never
        // "a branch that usually changes state was entered." Being
        // ELIGIBLE to attempt compaction (`threshold_hit`/`image_needed`)
        // is not itself progress — `snapshot_upto` below can legitimately
        // no-op (bounded by `last_applied`, which a restart can leave
        // stuck below `ea` — see this function's own restart-disagreement
        // note a few lines down), so the outcome is judged by what
        // actually happened: a freshly-built on-demand image was installed
        // (`image_needed` was true — a peer is genuinely waiting on it,
        // and `image_needed` is a take-once flag so this can't itself
        // spin), and/or a real WAL-rewriting compaction completed
        // (`bytes.is_some()`, checked below).
        let image_installed = image.is_some();
        // Serialize the WAL rewrite against the consensus loop's appends. The
        // lock is FIFO-fair so back-to-back persist rounds cannot starve this.
        let mut wal_guard = Some(wal_lock.lock().await);
        // Disk-full (R-01 (d)): never compact over a suspect WAL; the consensus
        // loop is about to rewrite the whole file from the in-memory log.
        if persist.is_suspect() {
            return did_work;
        }
        let (bytes, lli) = {
            let mut c = core.lock().expect("raftkv core poisoned");
            // Advance the base to exactly the engine state (`snapshot_upto` drops
            // any stale image + in-flight transfer offsets), THEN install the
            // fresh image built from that same state — order matters, or the
            // base-move would drop the image we just built.
            //
            // Issue #811: `snapshot_upto` clamps its target to `c.last_applied()`
            // (its own doc), which a restart can leave BELOW `ea` for a while.
            // `engine_applied` is seeded at driver startup from the engine's own
            // durable applied-watermark marker (written eagerly by
            // `install_engine_image` in the SAME `merge_batch` as an installed
            // snapshot's rows), but a completed `InstallSnapshot`'s matching
            // `RaftCore::snapshot_index`/`last_applied` advance is only ever
            // WAL-rewritten by a LATER pass of this same compaction block — one
            // this exact restart-then-isolated scenario can never reach before
            // the process stops, since `behind == 0` right after the install
            // suppresses `threshold_hit` at the time. A restart recovering from
            // that still-stale WAL comes back with `last_applied` pinned at the
            // OLD, pre-install value until a leader re-drives commit past it, so
            // `snapshot_upto(ea)` legitimately no-ops here (`new_index <=
            // snapshot_index`) call after call — `behind` alone
            // (`ea.saturating_sub(c.snapshot_index())`) can never shrink on its
            // own without that Raft-level trigger, which `did_work`'s own
            // truthfulness (not any change here) is what stops from spinning.
            //
            // Follower-aware retention only clamps a PURE threshold-driven
            // advance. When `image_needed` (a peer is genuinely waiting on
            // a snapshot) or a snapshot was just installed, the base must
            // land at exactly `ea` regardless of `compact_target`: the
            // on-demand image above was built from the engine's state AS OF
            // `ea`, and `snapshot_upto`'s own invariant requires the base
            // and the shipped image to agree (see this function's own doc a
            // few lines up) — holding the base back here while shipping an
            // image captured at `ea` would corrupt the receiver.
            let target = if image_needed || just_installed_snapshot_needs_wal_rewrite {
                ea
            } else {
                compact_target
            };
            c.snapshot_upto(target);
            if let Some(image) = image {
                c.set_snapshot_blob(image);
            }
            if !c.take_snapshot_dirty() {
                // The base did not move (e.g. an image rebuild at an unchanged
                // base): nothing to rewrite. The installed image alone makes the
                // pending transfer progress on the next heartbeat.
                (None, 0)
            } else {
                // The snapshot base actually advanced (a real truncation), whether
                // driven by the size threshold or by servicing an on-demand image
                // build above — distinct from `CpSnapshotImageBuilds` (PR #29's
                // lazy-image design decouples the two).
                metrics.incr(Metric::CpSnapshotTriggers);
                let lli = c.last_log_index();
                // The full, minimal record set this compaction reduces the
                // group's own durable state to (snapshot + hard state + log
                // tail) — encoded to raw bytes below only on the non-shared
                // path; the shared-WAL path (C-05 PR 2) hands the typed
                // records straight to `SharedWal::compact_group`, which does
                // its own encoding as part of the whole-file rewrite.
                let records = c.wal_image();
                // The rewrite (below) makes the whole current log durable, so the
                // consensus loop's accumulated pending append records are now
                // redundant — drop them (`replay` is push-based, so re-appending
                // them would duplicate entries). `wal_image` already captures the
                // net durable state (snapshot + hard + log tail), the current
                // term/vote included. Under this one lock hold, so no
                // propose/append interleaves.
                //
                // Issue #279: this drain is a **persist round like any other**,
                // and claiming its number here — in the same lock hold as the
                // drain itself — is what stops it stranding the consensus loop.
                // The loop buffers a vote grant / append accept against "the next
                // round to drain"; before this, compaction could silently be that
                // drainer, the loop's own peek then saw nothing left to persist,
                // no round was ever started, and the ack sat undelivered for
                // seconds. Now compaction completes the round it consumed (after
                // its `replace` lands, below), and the buffered acks go out.
                let (superseded, round) = persist_round::drain_for_round(&mut c, persist);
                (Some((records, round, c.snapshot_index(), superseded)), lli)
            }
        };
        // Captured before `bytes` is moved into the `if let` below — the
        // other half of this attempt's own "did anything provably happen"
        // verdict (see `image_installed`'s doc above).
        let bytes_produced = bytes.is_some();
        if let Some((records, round, new_snapshot_index, superseded)) = bytes {
            // Issue #1116: on the per-group-file path the slow half of the
            // rewrite runs OUTSIDE `wal_lock`, so before releasing it the
            // records the drain above took must be made durable in the LIVE
            // WAL exactly as a persist round would (the image alone only
            // becomes the WAL at the swap, and a later round may complete and
            // ack before then — it must never do so over a gap). This is one
            // ordinary append + fsync under the lock, the same cost a persist
            // round already pays; the rewrite's temp-file write + fsync is
            // what moves out. Then recording of later rounds begins (still
            // under the lock) so the swap can re-append them.
            let mut early: std::io::Result<()> = Ok(());
            if shared.is_none() {
                if let Some(round) = round {
                    let mut buf = wal_lock
                        .markers()
                        .take_marker(env, &animus_control::persist::CONTROL_WAL, wal)
                        .await;
                    for record in &superseded {
                        buf.extend(PersistedState::encode_record(record));
                    }
                    early = async {
                        env.append(wal, &buf).await?;
                        env.sync(wal).await
                    }
                    .await;
                    if early.is_ok() {
                        wal_lock.markers().mark_synced();
                        let mut c = core.lock().expect("raftkv core poisoned");
                        c.mark_durable_through(lli);
                        persist.complete_drain(round);
                    }
                }
                if early.is_ok() {
                    wal_lock.tail().begin();
                }
                drop(wal_guard.take());
            }
            // Issue #554: the durable applied-watermark marker is written
            // ONLY here (compaction/on-demand-image time), never on every
            // ordinary apply pass. Two reasons:
            // (1) **Correctness granularity matches exactly.** The
            //     needs-snapshot check is `engine watermark <
            //     RaftCore::snapshot_index()` — and `snapshot_index` itself
            //     only ever changes right here (`snapshot_upto`, or an
            //     `InstallSnapshot`, already handled separately) — so the
            //     marker only ever needs to track THIS value, never anything
            //     finer-grained. Between compactions, `snapshot_index` is
            //     fixed, so a marker that is merely stale (behind the
            //     engine's true progress) can never be BELOW it either,
            //     since the marker and `snapshot_index` are set from the
            //     identical `ea`/`c.snapshot_index()` value at every write —
            //     they can only ever drift apart if the engine holding the
            //     marker is wiped, exactly the case this exists to catch.
            // (2) **Avoids a real dead-space regression.** A marker written
            //     on every commit rides into whatever SSTable that commit's
            //     own flush produces; since its own reserved-namespace key
            //     sorts above every row kind's own byte range (`applied.rs`'s
            //     doc), any single-kind table that also carries it no longer
            //     LOOKS single-kind to `LsmEngine::clone_to_filtered`'s
            //     whole-file `[min_key, max_key]` overlap check — its
            //     inflated `max_key` spuriously overlaps every OTHER kind's
            //     own `keep` range too, defeating split's whole-file
            //     dead-space exclusion for that table (never a correctness
            //     bug — `trim_split_child` backstops it regardless — but a
            //     real, avoidable regression to the ADR 0058 dead-space win,
            //     caught by `tests/inplace_split_dead_space.rs`). Compaction
            //     is far rarer (every `COMPACT_THRESHOLD` applies, or an
            //     on-demand image build) than an ordinary commit, so this
            //     keeps the same risk profile `seal.rs`/`ceiling.rs`'s own
            //     markers already carry — never eliminated, but not worsened
            //     into "every write, every table."
            //
            // Written durably BEFORE the WAL rewrite below (not after): a
            // crash between the two leaves the marker CAUGHT UP but the
            // recovered `snapshot_index` still at its OLD (lower) value —
            // never behind, and the untouched, un-truncated WAL still holds
            // the tail `RaftCore::apply` needs to safely re-deliver the
            // identical (idempotent) effects the marker already reflects.
            // The reverse order would instead risk the (still-safe, merely
            // wasteful) opposite: a crash leaving `snapshot_index` already
            // advanced but the marker stale, falsely requesting a fresh
            // snapshot this replica didn't need.
            //
            // (Issue #1116: on the per-group-file path these markers now run
            // after `wal_lock` is released — they still precede the swap
            // below, which is the only ordering that matters.)
            if early.is_ok() {
                storage
                    .merge(
                        &applied::applied_marker_key(tablet),
                        &applied::encode_applied_value(new_snapshot_index),
                        new_snapshot_index,
                    )
                    .await
                    .expect("raftkv applied watermark marker (compaction)");
            }
            // Issue #804 (ADR 0018 §2 amendment): durably raise
            // `storage.latest_version()` to cover the highest `ts` ANY
            // entry through this compaction's own base has committed —
            // including one whose apply wrote no row at all, which never
            // moves `latest_version()` on its own. Written in the same
            // before-the-WAL-rewrite slot as the applied-watermark marker
            // just above, for the identical crash-direction reason (see
            // `hwm.rs`'s module doc for the full account of why this marker
            // exists and why compaction time, not every apply, is the right
            // cadence). `None` only for a tablet that has never applied a
            // single ts-bearing entry — nothing to raise the mark to yet.
            if early.is_ok()
                && let Some(ts) = *max_applied_ts
            {
                storage
                    .merge(
                        &hwm::hwm_marker_key(tablet),
                        &hwm::encode_hwm_value(ts),
                        hlc::pack(ts),
                    )
                    .await
                    .expect("raftkv hlc high-water-mark marker (compaction)");
            }
            let write_result = if let Some(shared) = shared {
                shared
                    .compact_group(env, wal, TabletId(tablet), records)
                    .await
            } else if early.is_err() {
                early
            } else {
                // The staged write + swap runs in the background so the apply
                // task keeps applying (a read confirms off the engine, which
                // only this task advances) while the rewrite's `fsync` stalls.
                // The slot is claimed here, before the spawn, and released by
                // the guard's `Drop` even if the task panics or is aborted.
                let guard = rewrite.claim();
                let (env, wal, wal_lock, halted) = (
                    env.clone(),
                    wal.to_owned(),
                    Arc::clone(wal_lock),
                    Arc::clone(halted),
                );
                env.clone().spawn_task(async move {
                    let _release = guard;
                    if let Err(e) = rewrite_wal_staged(&env, &wal, &wal_lock, &records).await {
                        if animus_env::is_storage_full(&e) && !halted.load(Ordering::SeqCst) {
                            // ENOSPC on the staged rewrite: the live WAL is
                            // untouched and already holds every acked record
                            // (the round that drained `records` was made
                            // durable by the `early` append above), so this is
                            // only a deferred shrink — no durability claim
                            // hangs on it. The next compaction retries.
                            tracing::warn!(error = %e, "raftkv wal compaction rewrite hit ENOSPC; deferred");
                        } else {
                            // Same rule as the persist path: tolerated only
                            // while halted (the pre-compaction WAL is intact,
                            // so recovery is unaffected); a live failure is a
                            // real fault.
                            assert!(
                                halted.load(Ordering::SeqCst),
                                "raftkv wal compaction failed while running: {e}"
                            );
                        }
                    }
                });
                Ok(())
            };
            match write_result {
                Ok(()) => {
                    if shared.is_some() {
                        metrics.incr(Metric::CpSharedWalGcRewrites);
                    }
                    // Physically durable now — advance both watermarks (the log
                    // index, and the persist round this rewrite consumed) under
                    // one acquisition, then let the consensus loop ship whatever
                    // it buffered against that round.
                    let mut c = core.lock().expect("raftkv core poisoned");
                    c.mark_durable_through(lli);
                    if let Some(round) = round {
                        persist.complete_drain(round);
                    }
                }
                // A shutdown that landed mid-rewrite (aborting tasks + dropping the
                // data dir) can fail the `replace`; tolerate it only while halted —
                // the pre-compaction WAL is still intact, so recovery is unaffected.
                // A failure while *not* halted is a real durability fault → surface.
                Err(e) => {
                    if animus_env::is_storage_full(&e) && !halted.load(Ordering::SeqCst) {
                        // ENOSPC on the compaction's early append (or the
                        // shared WAL's whole-file rewrite): the drain above
                        // took the loop's pending records and numbered a round
                        // that will now never complete here. Hand it to the
                        // consensus loop's recovery, which rewrites the whole
                        // file from the in-memory log (snapshot base included)
                        // and completes every drained round.
                        tracing::error!(error = %e, "raftkv wal compaction hit ENOSPC; group is StorageFull until its WAL is rewritten");
                        persist.mark_suspect();
                    } else {
                        assert!(
                            halted.load(Ordering::SeqCst),
                            "raftkv wal compaction failed while running: {e}"
                        );
                    }
                }
            }
        }
        // Issue #811: NOT unconditional. Merely being eligible to attempt
        // compaction (`threshold_hit`/`image_needed`, the outer `if` this
        // whole block is gated on) is not itself progress — see
        // `image_installed`'s doc above for the exact restart shape that
        // used to make this spin forever with no eligibility ever expiring.
        did_work |= image_installed || bytes_produced;
    }

    did_work
}

/// How often a take-once compaction trigger (`image_needed`, a just-installed
/// snapshot) re-checks whether the in-flight background WAL rewrite finished.
const WAL_REWRITE_WAIT_POLL: Duration = Duration::from_millis(2);

/// The apply task's handle on its (at most one) background WAL rewrite.
struct WalRewriteSlot {
    inflight: Arc<AtomicBool>,
    /// Raised when a rewrite finishes, so an idle apply task re-checks a
    /// compaction trigger that was deferred behind it.
    apply_signal: Arc<ApplySignal>,
}

impl WalRewriteSlot {
    fn new(apply_signal: Arc<ApplySignal>) -> Self {
        Self {
            inflight: Arc::new(AtomicBool::new(false)),
            apply_signal,
        }
    }

    fn is_busy(&self) -> bool {
        self.inflight.load(Ordering::Acquire)
    }

    fn claim(&self) -> WalRewriteGuard {
        self.inflight.store(true, Ordering::Release);
        WalRewriteGuard {
            inflight: Arc::clone(&self.inflight),
            apply_signal: Arc::clone(&self.apply_signal),
        }
    }
}

/// Releases a [`WalRewriteSlot`] on drop (task end, panic or abort alike).
struct WalRewriteGuard {
    inflight: Arc<AtomicBool>,
    apply_signal: Arc<ApplySignal>,
}

impl Drop for WalRewriteGuard {
    fn drop(&mut self) {
        self.inflight.store(false, Ordering::Release);
        self.apply_signal.notify();
    }
}

/// The per-group-file WAL compaction rewrite, with its slow half **outside
/// `wal_lock`** (issue #1116).
///
/// `Disk::replace` is a temp-file write + `fsync` + rename + directory
/// `fsync`. Run under `wal_lock` (as it used to be) one slow `fsync` froze
/// every persist round of the group — on a shared CI runner a 2s tail turned a
/// write confirm into a 2s one. Here:
///
/// 1. [`Disk::stage_replace`] writes + fsyncs the image to the staging file
///    with **no lock held**. Persist rounds keep appending to the live WAL
///    (still durable-before-ack) and record their encoded bytes in
///    [`FairMutex::tail`] (armed by the caller under the lock that captured
///    `records`).
/// 2. A bounded catch-up loop drains that tail into the staging file, still
///    unlocked, so the final locked step usually has nothing left to sync.
/// 3. Under the lock: drain the tail one last time into the staging file
///    (an `fsync` only if rounds raced in since step 2), invalidate the
///    piggybacked sync marker (the file is being rebuilt), and
///    [`Disk::commit_staged`] (rename + directory `fsync`).
///
/// The swapped-in file is `image ++ every round persisted since the image`, the
/// same bytes a rewrite under the lock would have produced. A crash before the
/// swap leaves the live WAL, which holds every acked record; after it, the new
/// file, whose tail is already durable (it was synced before the rename).
async fn rewrite_wal_staged<E: Env>(
    env: &E,
    wal: &str,
    wal_lock: &FairMutex,
    records: &[animus_control::persist::WalRecord<KvCommand, KvState>],
) -> std::io::Result<()> {
    /// Unlocked catch-up passes before the final locked drain.
    const CATCH_UP_PASSES: usize = 2;
    let result = async {
        let mut buf = Vec::new();
        for record in records {
            buf.extend(PersistedState::encode_record(record));
        }
        env.stage_replace(wal, &buf).await?;
        for _ in 0..CATCH_UP_PASSES {
            let delta = {
                let _wal = wal_lock.lock().await;
                wal_lock.tail().take()
            };
            if delta.is_empty() {
                break;
            }
            env.stage_extend(wal, &delta).await?;
        }
        let _wal = wal_lock.lock().await;
        let delta = wal_lock.tail().take();
        env.stage_extend(wal, &delta).await?;
        // Issue #1132: rebuilt from records — any pending piggybacked marker
        // no longer describes this file.
        wal_lock.markers().invalidate();
        env.commit_staged(wal).await
    }
    .await;
    wal_lock.tail().end();
    if result.is_err() {
        let _ = env.discard_staged(wal).await;
    }
    result
}

/// Apply and clear an accumulated run of per-key LWW merges under a single WAL
/// `fsync` (see the apply loop). A no-op when the run is empty.
///
/// **Halted-gated error tolerance** (issue #278 item 1 follow-up, the identical
/// idiom `persist_wal`/the compaction path above use): `apply_and_compact`'s
/// effects loop re-checks `halted` once per entry (the reconciler
/// group-driver-stop-timing fix — see that loop's own comment), but a single
/// entry's own apply arm can still call this function more than once before
/// that next check (up to ten times per pass, once per `Cas`/`Freeze`/
/// `ReadCeiling`/conditioned-`KindBatch` ordering-hygiene drain, plus the
/// trailing flush) with no `halted` re-check between those calls, so a
/// `shutdown()` racing a still-in-flight `merge_batch` mid-entry can surface
/// the identical class of teardown-artifact I/O error `persist_wal`
/// tolerates. On error: tolerated (no `pending` restore — the caller is
/// discarding this pass on the same halt anyway) iff `halted` is already
/// set; a live group's identical failure stays a hard panic
/// (durable-before-visible: an apply failure while running means the engine
/// may now be silently missing a committed write, so this must never be
/// softened into a swallowed error).
async fn flush_pending<S: StorageEngine>(
    storage: &S,
    pending: &mut Vec<MergeOp>,
    metrics: &MetricsHandle,
    halted: &AtomicBool,
) {
    if pending.is_empty() {
        return;
    }
    metrics.incr(Metric::CpApplyBatchRuns);
    metrics.incr_by(Metric::CpApplyBatchSizeSum, pending.len() as u64);
    if let Err(e) = storage.merge_batch(std::mem::take(pending)).await {
        assert!(
            halted.load(Ordering::SeqCst),
            "raftkv apply merge batch failed while running: {e}"
        );
    }
}

/// Durably write one of the apply loop's whole-range **seal markers**
/// (`Freeze`'s own marker, and `SplitTablet`'s identical seal marker —
/// `split.rs`'s own separate fork-payload marker is untouched by this
/// helper and is only ever reached once this call has already returned
/// `true`), applying the same **halted-gated error tolerance** as
/// `flush_pending`/the WAL-compaction `replace` path above (issue #939):
/// a `merge` failure is tolerated **iff** the group is already `halted` —
/// the identical class of teardown-artifact I/O error those two paths
/// already surface — and stays a hard panic otherwise (a live seal-marker
/// failure means the group's own sealed/split state is now silently
/// unrepresented on disk, so this must never be softened into a swallowed
/// error).
///
/// Returns `true` iff the marker is now durable, so the caller may treat
/// this entry as having actually sealed (push into `sealed`, latch
/// `frozen`, and — for `SplitTablet` — go on to write the fork payload).
/// Returns `false` iff the write failed but was tolerated because `halted`
/// was already set: the caller must **not** proceed as though the marker
/// were durable — no `sealed` push, no `frozen` latch, no fork payload,
/// and no `max_index` advance for this entry (`continue` back to the
/// loop's own top-of-iteration `halted` check, which ends the pass on its
/// next turn).
async fn merge_seal_marker_or_halted<S: StorageEngine>(
    storage: &S,
    key: &[u8],
    value: &[u8],
    version: u64,
    halted: &AtomicBool,
    context: &'static str,
) -> bool {
    match storage.merge(key, value, version).await {
        Ok(_) => true,
        Err(e) => {
            assert!(
                halted.load(Ordering::SeqCst),
                "raftkv apply {context} failed while running: {e}"
            );
            false
        }
    }
}

/// One key's snapshot entry: `(row kind, key, value-or-tombstone, version)`.
///
/// The kind (ADR 0041 §3) is what lets one image carry a whole tablet — every
/// row kind's scope — while the key stays the *logical* key within its own
/// scope, so the receiver can re-prefix it under its own scope set.
pub(crate) type ImageEntry = (u8, Vec<u8>, Option<Vec<u8>>, u64);

/// Serialize this tablet's contents (including tombstones) as the snapshot
/// image shipped to a lagging follower. Since ADR 0050 rung 1 the engine is
/// the tablet's own private one, so the whole-engine walk IS the tablet's
/// own data; the kind scopes classify each row by kind byte and exclude the
/// engine-global reserved-namespace markers (which lead `0x5F`, matching no
/// kind — each replica re-derives its own markers at apply, exactly as
/// before).
/// Every logical key currently physically present in one `scope` — **raw**,
/// bypassing both the record-key filter and the value-envelope resolution
/// [`RaftKvNode::local_scan`] applies. The only caller is
/// [`RaftKvNode::erase_scope`], which sweeps each of a tablet's row-kind scopes
/// in turn (ADR 0041 §3); a free function rather than a method because it is
/// per-*scope*, not per-group.
async fn raw_scoped_keys<S: StorageEngine>(storage: &S, scope: &StorageScope) -> Vec<Vec<u8>> {
    let (physical_start, physical_end) = scope.physical_bounds();
    match physical_end {
        Some(e) => storage
            .scan(&physical_start, &e)
            .await
            .ok()
            .into_iter()
            .flatten()
            .filter_map(|(k, _)| scope.strip_in_range(&k).map(<[u8]>::to_vec))
            .collect(),
        None => storage
            .entries()
            .await
            .ok()
            .into_iter()
            .flatten()
            .filter_map(|(k, _)| scope.strip_in_range(&k).map(<[u8]>::to_vec))
            .collect(),
    }
}

/// `max_applied_ts` (issue #804, ADR 0018 §2 amendment) is this apply task's
/// own running high-water mark (the same variable `assert_ts_monotonic`
/// maintains) at image-build time — an upper bound on every `ts` any entry
/// has ever committed for this tablet, whether or not that entry's apply
/// wrote a row. It rides in the image's own header (`codec::encode_image`),
/// NOT as a scanned row: `KIND_BASE`/`KIND_LSI`/`KIND_CHANGE`/
/// `KIND_FOOTPRINT`/`KIND_CURSOR` are the only row kinds this scan classifies
/// — the engine-global reserved-namespace markers (`ceiling.rs`/`seal.rs`/
/// `split.rs`, leading `0x5F`, matching no kind) are deliberately excluded
/// from it, so a marker row alone could never cross via this path. Passing
/// the timestamp explicitly, rather than trying to make it look like a row,
/// keeps that exclusion intact for every other reserved-namespace marker.
async fn engine_image<S: StorageEngine>(
    storage: &S,
    kind_scopes: &[StorageScope; ALL_KINDS.len()],
    max_applied_ts: Option<HlcTimestamp>,
    features: &ClusterFeatures,
) -> Vec<u8> {
    // One pass over the engine, classified by kind (ADR 0041 §3): a tablet's
    // scopes are disjoint, so each physical key is claimed by at most one of
    // them — `strip_in_range` on the wrong kind returns `None`, which is also
    // what excludes a co-resident sibling tablet's data from this image.
    let rows = storage
        .entries_with_tombstones()
        .await
        .expect("raftkv engine scan");
    // ADR 0073 (class G, `txn-envelope` v2, 2026-10-05 amendment): engine
    // values cross nodes inside this image, and a previous-release replica
    // panics on an intent whose tag it does not know (`txn: unknown envelope
    // tag 2`). While the version that introduces v2 (`Gate::GlobalTables`) is
    // closed — which includes "this node has not read the cluster version
    // yet" (floor) — every v2 intent in a base row ships down-converted to
    // v1 (v1 cannot express the carried `prior`, so it ships as the committed
    // row one MVCC version below the intent, where the old lookback reads it).
    // The local engine is untouched and apply never branches on the gate, so
    // replicas stay deterministic; a finalized cluster ships v2 as is.
    let ship_v1_intents = !features.is_open(Gate::GlobalTables);
    let mut entries: Vec<ImageEntry> = Vec::new();
    for (k, v, version) in rows {
        let claimed = ALL_KINDS
            .iter()
            .zip(kind_scopes)
            .find_map(|(kind, scope)| scope.strip_in_range(&k).map(|l| (*kind, l.to_vec())));
        if let Some((kind, logical)) = claimed {
            // ADR 0073 (`txn-resolved-marker` v1, issues #1243/#1251): a
            // previous-release replica's scan/`has_data` filters know only
            // record keys and would surface a marker row (`token || 0x00 0x04
            // || key`) as a client item, so while the introducing gate is
            // closed it cannot ship as a `KIND_BASE` row. It must still
            // ship: `TxnStage`'s stale-restage rejection reads it, so a
            // replica that installs this image without the sender's markers
            // would accept a stage its peers reject (a replica-divergent
            // intent). It rides in the SAME image under the wire-only kind
            // [`KIND_WIRE_RESOLVED_MARKER`], which no `ALL_KINDS` scope
            // claims: a previous-release receiver drops an unknown kind
            // (`install_engine_image`, verified at the R-1 reference), a
            // current one files it back as the base-scope marker row. A
            // gate-open image ships it as the plain base row, as before.
            if ship_v1_intents && kind == KIND_BASE && txn::is_resolved_marker_key(&logical) {
                entries.push((KIND_WIRE_RESOLVED_MARKER, logical, v, version));
                continue;
            }
            let v = match v {
                Some(bytes) if ship_v1_intents && kind == KIND_BASE => {
                    match txn::legacy::v1::downgrade_intent_to_v1_with_prior(&bytes) {
                        Some((v1, prior)) => {
                            // v1 cannot carry the prior, but a v1 reader
                            // looks one MVCC version below the intent for
                            // it: ship it there, so a replica that rebuilds
                            // from this image can still restore the value on
                            // an abort (as far as that lookback reaches).
                            if let (Some(p), Some(below)) = (prior, version.checked_sub(1)) {
                                entries.push((
                                    kind,
                                    logical.clone(),
                                    Some(txn::encode_committed(&p)),
                                    below,
                                ));
                            }
                            Some(v1)
                        }
                        None => Some(bytes),
                    }
                }
                other => other,
            };
            entries.push((kind, logical, v, version));
        }
    }
    codec::encode_image(&entries, max_applied_ts, features)
}

/// Write a received snapshot image into the engine (a follower catching up),
/// versioned so per-key LWW keeps it consistent with the log tail merged on top.
/// The wire image carries *logical* keys (stripped by the sender's
/// `engine_image`); each is re-prefixed to *this* replica's own `scope`
/// before writing into the (possibly shared) engine. Returns the sender's own
/// `max_ts` header (issue #804), for the caller to *additionally* fold into
/// its own in-memory `Hlc` alongside the existing `storage.latest_version()`
/// witness — see the call site's doc. That in-memory witness alone is not
/// this fix: see the issue #804 paragraph below for the durable half.
///
/// **Issue #554**: every row plus the durable applied-watermark marker
/// (`applied.rs`, at `last_index` — the snapshot's own index) land in ONE
/// `merge_batch` call, so a receiving replica can never observe the image's
/// rows without the watermark that attests to them, or vice versa. Before
/// this, each row merged through its own awaited, unbatched call — durable
/// per call (this crate's `merge`/`merge_tombstone` contract), just not
/// atomic with the others, which would have left a window where a crash
/// mid-install could durably hold some rows with no watermark yet — safe on
/// its own re-detection (this node just requests another snapshot), but
/// needlessly so when batching the whole install is no more work.
///
/// **Issue #804**: the header's `max_ts`, when present, ALSO durably `merge`s
/// this receiver's own `hwm.rs` marker, in that same batch — not just an
/// in-memory `hlc.witness` at the call site. Without this, a crash-restart of
/// *this* replica before its own next compaction would fall back to the
/// group-start witness's `storage.latest_version()` read over rows alone,
/// silently forgetting exactly the no-row-writing entries the header exists
/// to carry — this replica's own WAL never had them to replay (it only just
/// installed this image; it did not apply those entries itself), so nothing
/// else here could re-derive the mark after such a restart. Batching it into
/// the same `merge_batch` as the rows and the applied-watermark marker keeps
/// the identical crash-atomicity property the issue #554 paragraph above
/// already establishes for those two: rows, watermark, and this mark all land
/// together or not at all.
async fn install_engine_image<S: StorageEngine>(
    storage: &S,
    kind_scopes: &[StorageScope; ALL_KINDS.len()],
    bytes: &[u8],
    tablet: u64,
    last_index: u64,
) -> Option<HlcTimestamp> {
    let (max_ts, entries): (Option<HlcTimestamp>, Vec<ImageEntry>) =
        match codec::decode_image(bytes) {
            Ok(e) => e,
            Err(err) => {
                tracing::warn!(?err, "undecodable raftkv snapshot image dropped");
                return None;
            }
        };
    let mut ops: Vec<MergeOp> = Vec::with_capacity(entries.len() + 1);
    for (kind, key, value, version) in entries {
        // An unknown kind can only come from a peer that knows a row kind this
        // build does not (ALL_KINDS grew). Dropping it is the safe read: this
        // replica has no scope to put it in, and silently mis-filing it under
        // another kind would corrupt that kind's keyspace.
        // The wire-only marker kind (issue #1251) is the base-scope
        // resolved-marker row, shipped under a kind a previous-release
        // receiver ignores; anything else unknown is dropped.
        let kind = if kind == KIND_WIRE_RESOLVED_MARKER && txn::is_resolved_marker_key(&key) {
            KIND_BASE
        } else {
            kind
        };
        let Some(scope) = kind_scopes.get(kind as usize) else {
            tracing::warn!(kind, "snapshot image entry of unknown row kind dropped");
            continue;
        };
        let physical = scope.physical(&key);
        ops.push(match value {
            Some(v) => MergeOp::put(physical, v, version),
            None => MergeOp::tombstone(physical, version),
        });
    }
    ops.push(MergeOp::put(
        applied::applied_marker_key(tablet),
        applied::encode_applied_value(last_index),
        last_index,
    ));
    // Issue #804 fix: durably write the receiver's OWN `hwm.rs` marker in the
    // same batch as the rows, not just `hlc.witness(...)` the header value in
    // memory at the call site. In-memory-only witnessing loses the fact the
    // instant this apply task restarts before its own next compaction: the
    // group-start witness then falls back to `storage.latest_version()` over
    // rows alone, which is exactly the gap this header exists to close (see
    // `hwm.rs`'s module doc). Batched with the row/applied-marker ops for the
    // identical reason the issue #554 doc above already gives for those two:
    // one atomic `merge_batch` means a crash mid-install can never durably
    // hold the rows without this mark (or vice versa).
    if let Some(ts) = max_ts {
        ops.push(MergeOp::put(
            hwm::hwm_marker_key(tablet),
            hwm::encode_hwm_value(ts),
            hlc::pack(ts),
        ));
    }
    storage
        .merge_batch(ops)
        .await
        .expect("raftkv install snapshot image");
    max_ts
}

/// The shared-state bundle handed to the driver tasks, built once in
/// [`RaftKvNode::start_inner`]. Bundled into a struct so the split into a consensus
/// loop + an apply task doesn't spread a dozen positional args across two spawns.
struct DriveState<E: Env, S: StorageEngine> {
    env: E,
    core: Arc<Mutex<KvCore>>,
    all_nodes: Vec<NodeId>,
    storage: S,
    reads: Arc<Mutex<ReadState>>,
    cas: Arc<Mutex<CasResults>>,
    stage: Arc<Mutex<StageOutcomes>>,
    resolve: Arc<Mutex<ResolveOutcomes>>,
    kind_outcomes: Arc<Mutex<KindBatchOutcomes>>,
    kind_eval_results: Arc<Mutex<KindEvalResults>>,
    kind_eval_batch_results: Arc<Mutex<KindEvalBatchResults>>,
    engine_applied: Arc<AtomicU64>,
    applied_watch: AppliedWatch,
    wal_lock: Arc<FairMutex>,
    halted: Arc<AtomicBool>,
    stopped: Arc<AtomicBool>,
    apply_stopped: Arc<AtomicBool>,
    apply_stalled: Arc<AtomicBool>,
    propose_signal: Arc<ProposeSignal>,
    apply_signal: Arc<ApplySignal>,
    wake_signal: Arc<WakeSignal>,
    /// See [`RaftKvNode::fork_signal`]'s doc — threaded through to the apply
    /// task, the only raiser.
    fork_signal: Arc<ForkSignal>,
    /// Issue #279: persist-round accounting shared by this group's two WAL
    /// drainers (the consensus loop and the apply task's compaction rewrite).
    persist: Arc<PersistProgress>,
    metrics: MetricsHandle,
    /// The **base**-kind scope (ADR 0041 §3) — see [`RaftKvNode::scope`].
    scope: StorageScope,
    /// Every row kind's scope, for the whole-tablet snapshot image.
    kind_scopes: [StorageScope; ALL_KINDS.len()],
    stream: u64,
    hlc: Arc<Hlc>,
    committed_ceiling: Arc<AtomicU64>,
    frozen: Arc<AtomicBool>,
    txn_tracker: Arc<Mutex<TxnTracker>>,
    external_quiesce_veto: Arc<AtomicBool>,
    external_quiesce_veto_fresh_through: Arc<AtomicU64>,
    /// ADR 0058 Train 2 rung 4: campaign for leadership immediately on a
    /// genuine first formation instead of waiting out the randomized
    /// election timeout — see [`RaftKvNode::start_hosted_campaigning`]'s doc.
    campaign_immediately: bool,
    /// Issue #945: skip the issue #900/#667 boot-time cluster check
    /// entirely for this fresh group, because the caller already knows —
    /// by construction, not by convention — that an empty local WAL here
    /// can never be an established voter's wiped disk. `true` for
    /// `campaign_immediately` (the one replica proven fresh by being the
    /// parent's own leader at an in-place split fork) **and** for every
    /// other replica of that same [`materialize_split_child`](crate::host)
    /// call (a brand new `TabletId` minted once, at the fork, from the
    /// parent's own committed entry — there is no prior identity for THIS
    /// tablet id to have been wiped). `false` for every ordinary fresh
    /// hosting (`CreateTablet`, an ADR 0060 growth join, a
    /// reconciler-adopted replica of an already-established tablet) —
    /// those genuinely are ambiguous with a wiped voter and must still run
    /// the check. See `start_hosted_split_follower_with_batcher_and_shared_wal`'s
    /// doc for why this can't just be `campaign_immediately` itself: only
    /// ONE replica per child ever campaigns, but EVERY replica of that
    /// child is equally safe to skip the check.
    skip_cluster_check: bool,
    /// See [`RaftKvNode::voter_history`]'s doc — threaded through so this
    /// loop can record the initial (post-recovery) config and every later
    /// distinct one it adopts.
    voter_history: Arc<Mutex<VoterHistory>>,
    /// ADR 0044 phase 2 (C-02 PR 2): `Some` opts this group's own bare
    /// (no-entries) heartbeats into the per-node batcher instead of
    /// shipping immediately — see [`heartbeat_batch`]'s module doc. `None`
    /// (every pre-PR-2 constructor) is byte-for-byte today's behavior.
    heartbeat_batcher: Option<HeartbeatBatcher<E>>,
    /// C-05 PR 2 (ADR 0028): `Some` routes this group's own Raft log
    /// persistence through the given per-node [`SharedWal`], tagged by
    /// `TabletId(stream)`, instead of this group's own private
    /// `wal_file(stream)`. `None` (every pre-C-05-PR-2 constructor) is
    /// byte-for-byte today's per-group-file behavior.
    shared_wal: Option<Arc<SharedWal<KvCommand, KvState>>>,
    /// See [`RaftKvNode::hot_change_max`]'s doc — threaded through so
    /// `drive` can seed it from one bounded boot scan and the apply task
    /// can keep it current as new `KIND_CHANGE` records materialize.
    hot_change_max: Arc<Mutex<Option<(HlcTimestamp, u32)>>>,
    /// See [`RaftKvNode::compact_tuning`]'s doc — threaded through so the
    /// apply task can read the same override the public setter writes.
    compact_tuning: Arc<CompactTuning>,
    /// See [`RaftKvNode::features`] — the gate handle every send site in
    /// `drive` (and the apply task's snapshot-image build) consults.
    features: ClusterFeatures,
    /// ADR 0078: the node's election-backpressure handles. The default (all
    /// `None`) is byte-for-byte the pre-ADR driver.
    backpressure: ElectionBackpressure,
}

/// One split-build seed row (ADR 0050 Train B rung 4): `(kind index into
/// [`ALL_KINDS`], logical key, stored-bytes-or-tombstone, MVCC version)` —
/// a parent engine row verbatim, shipped by the split-build driver and
/// merge-applied at the carried version by [`KvCommand::SeedBatch`].
pub type SeedRow = (u8, Vec<u8>, Option<Vec<u8>>, u64);

/// A group's own **pending (or already-applied) in-place split fork** (ADR
/// 0058 Train 2 rung 3), as read back by
/// [`RaftKvNode::pending_split`](RaftKvNode::pending_split) — the durable
/// payload `KvCommand::SplitTablet`'s apply arm wrote, decoded.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PendingSplit {
    /// The key the parent's range splits at.
    pub split_key: Vec<u8>,
    /// Exactly two children, left half first — each `replicas` is that
    /// child's placement-chosen FINAL replica set (what `CutoverSplit`
    /// records into `Metadata`, driving the post-cutover trim).
    pub children: [SplitChild; 2],
    /// The parent's own full voter-plus-learner config at the moment this
    /// entry applied — the BOOTSTRAP voter set both children's local
    /// `RaftKvNode` start with (a superset of either child's own final
    /// `replicas`, deliberately: see `split.rs`'s module doc for why every
    /// fork participant safely votes for both new groups initially, trimmed
    /// down post-cutover by the ordinary reconciler).
    pub bootstrap_voters: BTreeSet<NodeId>,
    /// The HLC timestamp the fork applied at (diagnostic only).
    pub ts: HlcTimestamp,
}

/// The `ts` a mutating [`KvCommand`] variant carries, or `None` for `NoOp`
/// (which carries none). The one place that knows every variant's `ts`
/// field, shared by the WAL-recovery and entry-receipt witnessing sites.
fn command_ts(command: &KvCommand) -> Option<HlcTimestamp> {
    match command {
        KvCommand::Put { ts, .. }
        | KvCommand::Batch { ts, .. }
        | KvCommand::KindBatch { ts, .. }
        | KvCommand::KindEval { ts, .. }
        | KvCommand::KindEvalBatch { ts, .. }
        | KvCommand::SeedBatch { ts, .. }
        | KvCommand::Delete { ts, .. }
        | KvCommand::Cas { ts, .. }
        | KvCommand::Freeze { ts }
        | KvCommand::SplitTablet { ts, .. }
        | KvCommand::ReadCeiling { ts, .. }
        | KvCommand::TxnStage { ts, .. }
        | KvCommand::TxnCommit { ts, .. }
        | KvCommand::TxnAbort { ts, .. }
        | KvCommand::TxnCommitSealChecked { ts, .. }
        | KvCommand::TxnAbortSealChecked { ts, .. }
        | KvCommand::TxnResolve { ts, .. }
        | KvCommand::TxnSettle { ts, .. }
        | KvCommand::TxnReap { ts, .. } => Some(*ts),
        KvCommand::NoOp => None,
    }
}

/// Witnessing point (ADR 0018 §2 amendment): fold every command's `ts` found
/// in an incoming `AppendEntries`' entries into `hlc` — the "entry
/// receipt/append on every replica" chokepoint. Deliberately witnesses
/// **every** entry in the message, whether or not `RaftCore::handle` (called
/// separately, right after) ultimately accepts it (e.g. a stale/conflicting
/// term) — a witness that turns out to be unnecessary is always safe (it
/// only ever advances the clock, never regresses it), while skipping one a
/// genuinely-accepted entry needed would be a real gap. Other `RaftMsg`
/// variants carry no commands and are ignored.
fn witness_append_entries(hlc: &Hlc, msg: &RaftMsg<KvCommand>, now: Nanos) {
    if let RaftMsg::AppendEntries { entries, .. } = msg {
        for entry in entries {
            if let Some(ts) = command_ts(&entry.command) {
                hlc.witness(ts, now);
            }
        }
    }
}

/// Safety-net back-off for the apply task (ADR 0044 phase-1 PR1 — replaces the old
/// unconditional `APPLY_IDLE_POLL` 5ms poll): when there is nothing committed-and-
/// durable to merge, `apply_loop` races [`ApplyPending`] against a sleep of this
/// length rather than looping every few milliseconds regardless of whether
/// anything changed. [`ApplySignal`] normally resolves this well before the
/// deadline; this bound only matters for a **signal-less** transition (the
/// on-demand snapshot-image build `RaftCore::take_snapshot_needed` triggers, which
/// is set purely off the leader's own heartbeat/replicate cycle with no commit
/// advance — see `ApplySignal`'s doc) or a missed/lost wakeup, so a missed signal
/// degrades to today's (pre-fix) latency at worst, never a stall. Under load
/// `apply_and_compact` keeps returning `true`, so the task never sleeps and apply
/// stays close behind commit — this only bounds latency (and CPU) while idle.
///
/// **Not armed while the group is quiesced** (issue #1180, ADR 0048): a quiesced
/// group's apply task parks on [`ApplySignal`] alone, and the consensus loop
/// raises the signal on every quiesced/awake transition, so the poll is re-armed
/// the moment the group wakes.
const APPLY_SAFETY_POLL: Duration = Duration::from_millis(250);

/// The leak backstop of a campaign permit (ADR 0078): `2 * election_base_max`
/// of the holder's profile, where `election_base_max` is the top of the drawn
/// window, `2 * (election_base + lag_stretch)`.
fn campaign_ttl(c: &KvCore) -> Duration {
    (c.election_timeout() + c.lag_stretch()) * 4
}

/// One timer-path tick with campaign admission (ADR 0078 mechanism 1). With no
/// governor this is exactly `RaftCore::tick`. With one: when a campaign is due
/// the group first returns any slot it holds (its previous attempt failed, so
/// it re-enters at the back of the queue with a fresh ticket) and asks the
/// governor; the core then either starts the round (`admit`) or records the
/// deferral and leaves its lapsed election timer alone (so it keeps granting
/// pre-votes to admitted campaigners, see `RaftCore::tick_gated`).
#[allow(clippy::too_many_arguments)]
fn gated_tick(
    c: &mut KvCore,
    now: Nanos,
    entropy: u64,
    governor: Option<&CampaignGovernor>,
    permit: &mut Option<CampaignPermit>,
    waiting: &mut bool,
    stream: u64,
    wake: &CampaignWake,
) -> Vec<Out<KvCommand>> {
    let Some(governor) = governor else {
        return c.tick(now, entropy);
    };
    let admit = if c.campaign_due(now) {
        *permit = None;
        match governor.try_admit(stream, now, campaign_ttl(c), wake) {
            Admission::Admitted(p) => {
                *permit = Some(p);
                *waiting = false;
                true
            }
            Admission::Deferred => {
                *waiting = true;
                false
            }
        }
    } else {
        true
    };
    let outs = c.tick_gated(now, entropy, admit);
    if !admit && governor.fault() == campaign_governor::GovernorFault::RearmOnDefer {
        // Negative control (c) only: a deferral that re-arms the timer.
        c.rearm_election_timer_for_test(now, entropy);
    }
    outs
}

/// The per-node **consensus loop**: recover from the WAL, spawn the apply task, then
/// repeatedly persist the WAL, wait for the next message or timer, step the core,
/// persist again, and ship outbound. Engine apply + compaction run on the *separate*
/// apply task (see [`apply_loop`]), so this loop never blocks on a slow batch of
/// merges or a compaction rewrite and can always service heartbeats / append
/// processing within the election timeout (the driver-liveness fix, ADR 0017).
/// Mirrors the control-plane `RaftNode` driver, minus its reconcile/failure-detector
/// loops.
async fn drive<E: Env, S: StorageEngine + 'static>(st: DriveState<E, S>) {
    let DriveState {
        env,
        core,
        all_nodes,
        storage,
        reads,
        cas,
        stage,
        resolve,
        kind_outcomes,
        kind_eval_results,
        kind_eval_batch_results,
        engine_applied,
        applied_watch,
        wal_lock,
        halted,
        stopped,
        apply_stopped,
        apply_stalled,
        propose_signal,
        apply_signal,
        wake_signal,
        fork_signal,
        persist,
        metrics,
        scope,
        kind_scopes,
        stream,
        hlc,
        committed_ceiling,
        frozen,
        txn_tracker,
        external_quiesce_veto,
        external_quiesce_veto_fresh_through,
        campaign_immediately,
        skip_cluster_check,
        voter_history,
        heartbeat_batcher,
        shared_wal,
        hot_change_max,
        compact_tuning,
        features,
        backpressure,
    } = st;

    // ADR 0044 phase 2 (C-02 PR 2): register this group's own stream with
    // the per-node batcher (if attached) so its demux task can deliver a
    // received batched heartbeat here — see `heartbeat_batch`'s module doc.
    // `None` (every pre-PR-2 caller) skips this entirely, so `heartbeat_arm`
    // below stays a `Pending` future forever and this loop's behavior is
    // byte-for-byte unchanged.
    let heartbeat_inbox = heartbeat_batcher
        .as_ref()
        .map(|b| b.register_hosted(stream));

    // ADR 0078 (election backpressure), mechanism 1. `governor` is `None` when
    // the node runs without one (the pre-ADR driver, byte for byte). `permit`
    // is the campaign slot this group holds while it is in a campaign attempt
    // (`RaftCore::campaign_active`); `campaign_waiting` says it is queued for
    // one. Both are released on every exit of this future (RAII).
    let governor: Option<CampaignGovernor> = backpressure.governor.clone();
    let campaign_wake: CampaignWake = {
        let ws = Arc::clone(&wake_signal);
        Arc::new(move || ws.notify())
    };
    let mut permit: Option<CampaignPermit> = None;
    let mut campaign_waiting = false;
    let load_monitor = backpressure.monitor.clone();
    // ADR 0079 layer 2 (awake-group admission). `awake` is `None` without
    // `--cores` (the pre-ADR driver, byte for byte). A hosted group registers
    // as awake (hosting is exempt from the cap) and the guard returns its slot
    // on every exit of this future. `awake_quiesced` is the quiescence this
    // loop last reported.
    let awake: Option<AwakeAdmission> = backpressure.awake.clone();
    let _awake_membership = awake.as_ref().map(|a| a.membership(stream));
    let hard_cap = awake.as_ref().is_some_and(AwakeAdmission::is_hard_cap);
    let mut awake_quiesced = false;
    // ADR 0079 layer 3 (background budget): this group's snapshot send/receive
    // and learner catch-up permits. `None` when every pool is off (the
    // pre-ADR driver, byte for byte); the permits are RAII and return on every
    // exit of this future.
    let mut bg_flow: Option<background_budget::BgFlow> = backpressure
        .budget
        .clone()
        .map(background_budget::BgFlow::new);
    // The queue's callback is a *bulk* wake of this group: the re-ask it
    // triggers goes through the admission again, whereas a client `wake()` of
    // a queued group (soft cap) does not.
    let awake_wake: CampaignWake = {
        let ws = Arc::clone(&wake_signal);
        Arc::new(move || {
            ws.bulk.store(true, Ordering::Release);
            ws.notify();
        })
    };

    // C-05 PR 2 (ADR 0028): a `Some` shared WAL routes both the recovery
    // READ and every future write through the per-node coordinator (tagged
    // by `TabletId(stream)`, mirroring `host.rs`'s own `stream = tablet.0`
    // convention) instead of this group's own private `wal_file(stream)`.
    // Both branches produce the identical `PersistedState<KvCommand,
    // KvState>` shape below, so every line after this block is unchanged
    // either way.
    let tablet = TabletId(stream);
    let wal = shared_wal
        .as_ref()
        .map_or_else(|| wal_file(stream), |_| SHARED_WAL.to_string());
    let state = if let Some(shared) = &shared_wal {
        shared.recovered_state(tablet).await
    } else {
        // Issue #1132: `recover` also cuts a torn tail back on disk (see
        // `PersistedState::recover`), so later appends never sit after garbage.
        // ADR 0073 Phase 0 workstream B: `PersistedState::decode` is now
        // fallible (pre-baseline / unknown-version / malformed WAL). `drive`
        // is spawned fire-and-forget with no `Result` to propagate into, so
        // mirror `animus_control::node::drive`: log the named error loudly
        // and halt this group before recovery — never panic, never recover
        // as an empty log.
        match PersistedState::recover(&env, &wal).await {
            Ok(records) => PersistedState::replay(records),
            Err(e) => {
                tracing::error!(
                    error = %e,
                    stream,
                    "raftkv WAL failed to decode; refusing to recover as an \
                     empty log - halting this tablet group"
                );
                halted.store(true, Ordering::SeqCst);
                return;
            }
        }
    };
    // Issue #1368: a replayed log whose entries are not at their own
    // positions would be silently misread (term checks and the apply labels
    // are positional), and surfaces much later as an `assert_ts_monotonic`
    // panic on the apply task. Same doctrine as an undecodable WAL: loud, and
    // halted before this group can vote, campaign or apply anything.
    if let Err(e) = state.check_log_contiguous() {
        tracing::error!(
            error = %e,
            stream,
            "raftkv WAL replays to a misaligned log; refusing to recover from \
             it - halting this tablet group"
        );
        halted.store(true, Ordering::SeqCst);
        return;
    }
    // Witnessing point (ADR 0018 §2 amendment): "WAL recovery, each recovered
    // entry." Every command this node ever durably logged for this group —
    // applied or not yet — must be witnessed before this node ever mints or
    // compares a timestamp again, so a restart can never re-mint below
    // anything it (or a predecessor leader whose entries it holds) already
    // committed. Borrowed from `state.log` *before* `PersistedState::replay`'s
    // output is consumed by `RaftCore::recovered` below.
    for entry in &state.log {
        if let Some(ts) = command_ts(&entry.command) {
            hlc.witness(ts, env.now());
        }
    }
    // ADR 0058 Train 2 rung 4: captured before `state` is (conditionally)
    // moved into `RaftCore::recovered` below — an immediate campaign is only
    // ever safe for a genuine first formation, never a restart mid-catch-up
    // or a replica rejoining an already-populated log.
    let fresh_group = state.is_empty();
    if !fresh_group {
        let recovered =
            RaftCore::recovered(env.node_id(), &all_nodes, state, env.now(), env.next_u64());
        *core.lock().expect("raftkv core poisoned") = recovered;
    } else if !skip_cluster_check {
        // Issue #900 (P0 Raft safety, mirrors issue #667's control-plane
        // fix — `animus-control::node::drive`'s own identical branch, ADR
        // 0009's 2026-09-15 amendment): an empty per-tablet WAL is exactly
        // as ambiguous as the control plane's own empty WAL — it reads
        // identically for "this tablet group is a genuine first formation"
        // (`CreateTablet`, an in-place split child, a reconciler-hosted new
        // replica) and "this voter was already an established member of
        // this tablet's Raft group and its disk was wiped (ephemeral
        // storage)". `RaftKvNode` reuses `animus-control`'s generic, sync
        // `RaftCore<C, S>` unchanged (ADR 0016/0017), so the disambiguation
        // mechanism itself — `begin_cluster_check`/`handle_cluster_probe`/
        // `handle_cluster_probe_resp`, the `ClusterProbe`/`ClusterProbeResp`
        // wire messages, and the vote/campaign gating — is inherited for
        // free (it lives on the generic core, not on `MetaCommand`
        // specifically, and this crate's own `codec.rs` already encodes/
        // decodes both variants — see that module's own issue #667 comment).
        // The ONLY thing missing was this driver ever calling
        // `begin_cluster_check` in the first place; every other node in
        // this crate's own `drive` loop already dispatches every inbound
        // `RaftMsg` (including these two) generically through
        // `RaftCore::handle`.
        //
        // Gated on `!skip_cluster_check`, NOT `!campaign_immediately`
        // (issue #945 fix — see `DriveState::skip_cluster_check`'s own
        // doc): `campaign_immediately` (ADR 0058 Train 2 rung 4) is set for
        // exactly ONE replica per split child — the parent's own leader at
        // the fork — but EVERY replica of that same child is equally
        // provably fresh by construction (`materialize_split_child` mints
        // a brand new `TabletId` once, at the fork, from the parent's own
        // committed entry; there is no prior identity for that tablet id
        // to have been wiped). The original `!campaign_immediately` gate
        // only exempted the one campaigning replica, so a real production
        // split still gated its OTHER replicas' `handle_request_vote` on
        // their own `cluster_check_pending` — which refuses to grant a
        // REAL vote while pending (see that function's own comment) — so
        // the "no added latency" deterministic-first-leader optimization
        // was silently degraded to "wait one probe round trip" on every
        // split despite this comment's own prior claim otherwise. Callers
        // now pass `skip_cluster_check` independently of
        // `campaign_immediately`, `true` for every replica
        // `materialize_split_child` hosts (both the campaigning one and
        // every sibling), `false` for every ordinary fresh hosting
        // (`CreateTablet`, an ADR 0060 growth join, a reconciler-adopted
        // replica of an already-established tablet) — those still
        // genuinely need the check.
        let initial_probe = {
            let mut c = core.lock().expect("raftkv core poisoned");
            c.begin_cluster_check(env.now(), env.next_u64())
        };
        if !initial_probe.is_empty() {
            // Spawned, never awaited inline, for the identical reason
            // `animus-control::node::drive`'s own initial probe send is
            // spawned rather than run before this task's first `recv`:
            // every peer in a genuine multi-replica fresh formation is
            // doing the same thing at once, and blocking this task's own
            // first read of its inbox behind every peer's `env.send`
            // completing risks a mutual stall under real scheduling.
            let probe_env = env.clone();
            let probe_stream = stream;
            let probe_features = features.clone();
            env.spawn_task(async move {
                for (to, msg) in initial_probe {
                    let (class, key) = msg.transport_class();
                    if let Some(bytes) = gates::encode_for_send(&KvWire::Raft(msg), &probe_features)
                    {
                        probe_env
                            .send_stream_classed(to, probe_stream, class, key, bytes)
                            .await;
                    }
                }
            });
        }
    }
    // Issue #554: seed `engine_applied` from the ENGINE'S OWN durable applied
    // watermark (`applied.rs`), never from `core.last_applied()`. Right after
    // `RaftCore::recovered`, `last_applied` always equals the recovered
    // `snapshot_index` — a fact about where the LOG's own compaction left
    // off, not about what the engine holds. That is a sound proxy only when
    // the engine and the log both survived the restart intact (the seed and
    // the true watermark coincide); it silently overstates progress the
    // moment the engine did not (a wiped/rebuilt engine reopened fresh,
    // `host.rs`'s destroy-and-reopen recovery) — the fresh engine holds
    // NOTHING, yet the old seed claimed it was caught up through
    // `snapshot_index`. The marker is 0 for a fresh/empty engine, exactly
    // like every other never-yet-written key, which is the correct seed in
    // that case. See `applied.rs`'s module doc for the full account.
    let applied_marker = applied::applied_marker_key(stream);
    let engine_watermark = storage
        .get(&applied_marker)
        .await
        .expect("system-keyspace engine read (cp applied watermark)")
        .and_then(|v| applied::decode_applied_value(&v.value))
        .unwrap_or(0);
    engine_applied.store(engine_watermark, Ordering::SeqCst);
    applied_watch.bump(engine_watermark);
    // Issue #1368: an installed snapshot's base move reaches the WAL at once
    // (in log order with the appends that follow it), not only with the
    // apply task's later rewrite. The WAL base can then run ahead of the
    // engine's install across a crash, which the `state_machine_behind`
    // seed just below (issue #554) recovers from.
    core.lock()
        .expect("raftkv core poisoned")
        .set_wal_records_install(true);
    // Issue #1229: an in-place split child's engine was cloned from its
    // parent (ADR 0058), so its pre-fork rows are in no log entry. The
    // durable trim marker identifies such a group (it survives restarts,
    // unlike how the group was started); tell the core, so a learner is
    // shipped the engine image instead of a log that lacks those rows.
    if storage
        .get(&trim_marker::trim_marker_key(stream))
        .await
        .expect("system-keyspace engine read (cp split trim marker)")
        .is_some()
    {
        core.lock()
            .expect("raftkv core poisoned")
            .set_log_omits_base(true);
    }
    // Needs-snapshot state (issue #554): the engine's own watermark is below
    // the log's own compacted start — the prefix through `snapshot_index` is
    // gone from both the log (compacted) and the engine (never merged, or
    // lost and rebuilt fresh). Only an `InstallSnapshot` from a caught-up
    // peer can close this gap; see `RaftCore::state_machine_behind`'s doc
    // for what this replica does — and does not do — while it is set.
    {
        let mut c = core.lock().expect("raftkv core poisoned");
        let behind = engine_watermark < c.snapshot_index();
        c.set_state_machine_behind(behind);
        if behind {
            metrics.incr(Metric::CpEngineNeedsSnapshot);
            tracing::warn!(
                tablet = stream,
                engine_watermark,
                snapshot_index = c.snapshot_index(),
                "raftkv: this replica's own engine is behind its log's compacted \
                 start (issue #554) — refusing reads/campaigning until a fresh \
                 InstallSnapshot closes the gap"
            );
        }
    }
    // Issue #596: seed the voter history with the real starting
    // configuration — a fresh group's own initial config, or whatever WAL
    // recovery just restored above — so the very first entry is never
    // synthesized, and a config change that lands before this loop's first
    // iteration (vanishingly unlikely, but not impossible on a slow
    // recovery) still has a prior entry to be compared against.
    {
        let initial_voters = core.lock().expect("raftkv core poisoned").config();
        voter_history
            .lock()
            .expect("voter history poisoned")
            .record(env.now(), initial_voters);
    }
    // Rebuild this group's in-memory sealed-range set from the engine's own
    // durable marker keys (ADR 0018 §2 amendment) — the deterministic
    // recovery source, deliberately NOT the recovered log tail: compaction
    // can truncate a `Seal` entry out of the log long before its rejection
    // duty is done (a stale/un-ticked leader's late proposal can still land
    // many entries later), so only the engine-durable marker — which
    // survives compaction like any other key — is a complete source across
    // a restart. See `seal.rs`'s module doc.
    let (seal_start, seal_end) = seal::scan_bound(stream);
    let sealed: Vec<(KeyRange, HlcTimestamp)> = storage
        .scan(&seal_start, &seal_end)
        .await
        .unwrap_or_default()
        .into_iter()
        .filter_map(|(_, vv)| seal::decode_seal_value(&vv.value))
        .collect();
    // Re-latch the split-cutover freeze (ADR 0050 rung 5) from the same
    // rebuilt marker set: a whole-range seal IS the freeze (its apply wrote
    // exactly that marker), so a restarted — even fully log-compacted —
    // frozen parent refuses proposes from its very first post-recovery one.
    if sealed
        .iter()
        .any(|(range, _)| range.start.is_empty() && range.end.is_none())
    {
        frozen.store(true, Ordering::SeqCst);
    }
    // Rebuild `committed_ceiling` from its own durable engine marker (ADR
    // 0018 §2/PR2b, `ceiling.rs`) — the same "engine marker survives
    // compaction, log replay might not" reasoning as `sealed` above. This is
    // also what lets a restarted node re-witness a compacted-away ceiling:
    // the marker's `merge` durably advanced `storage.latest_version()`, and
    // this group's `Hlc` already witnessed that (`start_inner`'s group-start
    // witness, above `drive`'s own caller) before this function ever ran.
    let ceiling_key = ceiling::ceiling_marker_key(stream);
    if let Ok(Some(vv)) = storage.get(&ceiling_key).await
        && let Some(ts) = ceiling::decode_ceiling_value(&vv.value)
    {
        committed_ceiling.fetch_max(hlc::pack(ts), Ordering::SeqCst);
    }
    // Rebuild this group's transaction-record tracker (ADR 0018 §2/PR5) from
    // the engine's own durable records — the same "engine marker survives
    // compaction, log replay might not" reasoning as `sealed`/
    // `committed_ceiling` above: a `TxnStage`/`TxnCommit`/`TxnAbort` entry can
    // be compacted out of the log long before the record's own lifecycle is
    // done. One bounded scope scan for `txn::is_record_key` markers, the
    // accepted cost this crate already pays for `has_data`/`engine_image`.
    #[allow(unused_mut, reason = "mutated only under feature legacy-r1-model")]
    let mut rebuilt_tracker = rebuild_txn_tracker(&storage, &scope).await;
    #[cfg(feature = "legacy-r1-model")]
    rebuilt_tracker.carry_model(&txn_tracker.lock().expect("txn tracker poisoned"));
    *txn_tracker.lock().expect("txn tracker poisoned") = rebuilt_tracker;
    // Issue #859: seed `hot_change_max` from one bounded scan of this
    // tablet's own `KIND_CHANGE` scope — the same "engine scan paid once at
    // group start" cost `sealed`/`committed_ceiling`/`txn_tracker` already
    // pay just above, so every `GetShardIterator{LATEST}` call afterward
    // reads the cache instead of re-deriving this maximum.
    *hot_change_max.lock().expect("hot change max poisoned") =
        scan_hot_change_max(&storage, &kind_scopes).await;
    // Spawn the apply task now — after recovery seeded the core + `engine_applied`
    // + `sealed` + `committed_ceiling` + `txn_tracker` + `hot_change_max`, so it
    // never merges against pre-recovery state.
    env.spawn_critical_task(apply_loop(
        env.clone(),
        wal.clone(),
        Arc::clone(&core),
        storage,
        cas,
        stage,
        resolve,
        kind_outcomes,
        kind_eval_results,
        kind_eval_batch_results,
        Arc::clone(&engine_applied),
        applied_watch.clone(),
        Arc::clone(&wal_lock),
        Arc::clone(&halted),
        apply_stopped,
        Arc::clone(&apply_stalled),
        metrics.clone(),
        scope,
        kind_scopes,
        stream,
        Arc::clone(&hlc),
        sealed,
        committed_ceiling,
        frozen,
        Arc::clone(&txn_tracker),
        Arc::clone(&apply_signal),
        Arc::clone(&fork_signal),
        Arc::clone(&persist),
        shared_wal.clone(),
        Arc::clone(&hot_change_max),
        Arc::clone(&compact_tuning),
        features.clone(),
        Arc::clone(&wake_signal),
    ));

    // Issue #279: the loop's own in-flight persist round, and the outbound
    // messages held back until a round lands. Both are owned exclusively by this
    // task — no other task can observe or mutate them — which is what makes the
    // round bookkeeping correct by construction; see `persist_round`'s module
    // doc for the two reverted attempts whose watermarks were sampled outside
    // the lock hold that produced the mutation.
    let mut persist_fut: Option<PersistFut<'_>> = None;
    // Issue #1061 observability: the previous `RaftCore::removal_stats()` reading,
    // so each loop pass emits only the growth as metrics.
    let mut last_removal_stats = animus_control::RemovalStats::default();
    let mut gated = GatedOuts::default();

    // ADR 0058 Train 2 rung 4: the deterministic first-leader mechanism.
    // Only for a genuine first formation (`fresh_group`) of a replica the
    // caller has identified as the parent's own leader at the fork
    // (`campaign_immediately` — see `start_hosted_campaigning`'s doc). Runs
    // exactly once, before this loop ever selects on the timer, so it wins
    // the race against the group's own cold randomized election timeout
    // rather than merely shortening it.
    if campaign_immediately && fresh_group {
        let entropy = env.next_u64();
        let (campaign_outs, campaign_gate) = {
            let mut c = core.lock().expect("raftkv core poisoned");
            // Structural belt on top of `RaftCore::campaign_now`'s own
            // `is_voter()` gate (which alone would make calling this on a
            // learner or non-member a harmless no-op): the caller's own
            // contract says this flag is only ever set for a replica that
            // was the PARENT's leader, which is necessarily a voter of the
            // parent, and every child's `bootstrap_voters` — this group's
            // own `all_nodes` — is the parent's full voter-plus-learner
            // union, a superset. So this assertion should never fire; if it
            // does, the `plan`/`materialize_split_child` wiring upstream
            // computed `campaign` for the wrong replica, which is exactly
            // the class of bug this exists to catch loudly instead of
            // silently no-op'ing away.
            assert!(
                c.config().contains(&env.node_id()),
                "ADR 0058 rung 4: an immediate campaign was requested for a \
                 replica that is not a voter of the freshly-forked child — \
                 the parent-leader-at-fork invariant was violated upstream"
            );
            let outs = c.campaign_now(env.now(), entropy);
            (outs, persist.gate(c.has_unflushed_wal()))
        };
        let campaign_outs: Vec<(NodeId, KvWire)> = campaign_outs
            .into_iter()
            .map(|(to, m)| (to, KvWire::Raft(m)))
            .collect();
        match campaign_gate {
            // The common case: a pre-vote round touches no persisted hard
            // state, so nothing is owed and this ships at once — no
            // network hop, no consensus round, no drain to wait on beyond
            // the pre-vote/vote round trip itself.
            None => {
                for (to, wire) in campaign_outs {
                    if let Some(bytes) = gates::encode_for_send(&wire, &features) {
                        let (class, key) = wire_class(&wire);
                        env.send_stream_classed(to, stream, class, key, bytes).await;
                    }
                }
            }
            // Only reachable for a degenerate single-voter bootstrap set,
            // where `campaign_now` runs straight through pre-vote's own
            // self-majority short-circuit into `start_election`/
            // `become_leader` and dirties hard state (`current_term`/
            // `voted_for`). Mirror the main loop's own gate/release
            // discipline (issue #279) rather than shipping anything ahead
            // of the fsync that makes it durable — the loop's very first
            // iteration below will start that round (`has_unflushed_wal()`
            // is true) and its own release logic drains `gated` once it
            // lands, with no special-casing needed here.
            Some(round) => {
                gated.push(round, campaign_outs);
            }
        }
    }

    // ADR 0078: `campaign_now` is an exempt campaign (one designated replica per
    // split child): it takes a slot if one is free and proceeds over the cap
    // if not, so a fresh child never waits behind a storm.
    if let Some(g) = &governor {
        let c = core.lock().expect("raftkv core poisoned");
        if c.campaign_active() {
            permit = Some(g.acquire_exempt(stream, env.now(), campaign_ttl(&c)));
        }
    }

    // The quiesced flag as this loop last observed it (issue #1180) -- see the
    // `apply_signal.notify()` on transitions below.
    let mut quiesced_seen = false;
    // Issue #1219 storage-full step-down bookkeeping (consensus-loop-local): the
    // target of the last transfer this leader armed because it is out of disk
    // (rotated away from on the next attempt, so a target that is itself full --
    // it declines `TimeoutNow` -- cannot pin the handoff), and the earliest
    // time a further attempt may be armed.
    let mut stepdown_last: Option<NodeId> = None;
    let mut stepdown_next = animus_env::Nanos(0);
    // Issue #1228: when this node entered the storage-full state. The step-down
    // waits a settle window from then (below) so the followers -- which learn
    // they are full from the same failed write, not before -- have reported it
    // on their frozen acks before the leader picks a "healthy" successor.
    let mut full_since: Option<animus_env::Nanos> = None;
    loop {
        // A requested shutdown exits *between* persist rounds so the WAL is never
        // left mid-write; `stopped` (paired with the apply task's `apply_stopped`)
        // tells the teardown path the artifacts are quiescent. An in-flight round
        // is **awaited to completion**, never dropped: `abort()` is a request, not
        // a guarantee, and `Reconciler::teardown` deletes this WAL the moment
        // `is_stopped()` goes true. Anything still gated is discarded — a halted
        // node ships nothing more, and its artifacts are about to be deleted.
        if halted.load(Ordering::SeqCst) {
            if let Some(fut) = persist_fut.take() {
                fut.await;
            }
            gated.clear();
            // ADR 0044 phase 2 (C-02 PR 2): unregister before this group's
            // own inbox is dropped, so a batch frame that arrives for this
            // now-releasing group is dropped-and-counted by the demux task
            // instead of pushed into a queue nothing will ever drain again.
            if let Some(batcher) = &heartbeat_batcher {
                batcher.unregister_hosted(stream);
            }
            // ADR 0078: a halted group neither holds a campaign slot nor
            // waits for one.
            permit = None;
            if let Some(g) = &governor {
                g.cancel(stream);
            }
            drop(permit);
            stopped.store(true, Ordering::SeqCst);
            return;
        }

        // Start a round if this node owes the WAL anything and none is in flight.
        // The pending records are whatever the previous iteration's step left, or
        // what a proposer appended outside this loop (`propose_and_wake`). This is
        // the loop's one round-start site, and — the whole point of issue #279 —
        // the `append`/`fsync` it runs is raced *inside* the `select` below rather
        // than blocking the loop before it, so heartbeats keep flowing and the
        // election deadline keeps being re-armed while the disk is slow.
        if persist_fut.is_none()
            && (core
                .lock()
                .expect("raftkv core poisoned")
                .has_unflushed_wal()
                || persist.is_suspect())
        {
            persist_fut = Some(Box::pin(persist_wal(
                &env,
                &wal,
                &core,
                &wal_lock,
                &apply_signal,
                &halted,
                &persist,
                shared_wal.as_deref(),
                tablet,
                &metrics,
            )));
        }
        // A group with an unfinished round or an undelivered ack must keep its
        // timers: quiescence drops the timer arm entirely, so entering it here
        // would leave a completing round (or the compaction rewrite that
        // supersedes it) as the only wake source for messages a peer is waiting
        // on. ORed into the existing veto inputs below.
        let persist_veto = persist_fut.is_some() || !gated.is_empty();

        let now = env.now();
        // ADR 0044 phase-1 PR3: feed the one external input the core has no
        // visibility into itself — whether the (separate, async) apply task
        // has actually caught the engine up to `last_applied` — in the same
        // lock acquisition as `next_deadline`, once per loop iteration, before
        // `tick` can ever consult it (`quiesce_entry_ok`'s own doc).
        let (deadline, was_quiesced, current_voters) = {
            let mut c = core.lock().expect("raftkv core poisoned");
            let caught_up = engine_applied.load(Ordering::SeqCst) == c.last_applied();
            c.set_quiesce_engine_caught_up(caught_up);
            // Issue #554: feed the needs-snapshot state LIVE, every loop
            // iteration, from the two always-current facts — never latched.
            // `drive()`'s own one-time seeding (at start, from the durable
            // watermark) still runs first so the very first outbound message
            // this node ever builds is already correct; this is what keeps
            // it correct afterward too, and — critically — what closes it
            // the INSTANT it stops being true. `state_machine_behind` can't
            // be a driver-cleared latch the way `set_state_machine_behind`'s
            // OTHER caller (the apply task's `pending_install` branch) makes
            // it look: a latch cleared only by the async apply task leaves a
            // window, between the consensus loop synchronously adopting a
            // just-installed snapshot's `snapshot_index` and the apply task
            // actually draining that same install into the engine, where
            // this node's `AppendEntriesResp` would still report
            // `needs_snapshot: true` — a stale ack processed by the leader
            // AFTER it already completed the transfer would then reset
            // `next_index` straight back down and restart the whole cycle,
            // forever, with `engine_applied` never reaching `snapshot_index`
            // — a real livelock this exact race produced (caught building
            // this fix, `docs/engineering-lessons.md`'s matching entry).
            // Recomputing live off `engine_applied`/`snapshot_index` instead
            // has no such window: the moment `snapshot_index` itself
            // advances (synchronously, inside `handle_install_snapshot`'s
            // own complete branch — see that method's doc), THIS read sees
            // it in the very same tick, before any response can go out.
            let engine_behind = engine_applied.load(Ordering::SeqCst) < c.snapshot_index();
            c.set_state_machine_behind(engine_behind);
            // Issue #1330 (`Gate::FollowerAppliedIndex`): feed the engine-applied
            // index live, in the same lock acquisition, so every
            // `AppendEntriesResp` built below echoes it. Always fed; whether it
            // reaches the wire is the frame version's (gate's) decision.
            c.set_local_applied(engine_applied.load(Ordering::SeqCst));
            // Issue #1219 (R-01 (d), ADR 0074 §2): feed the storage-full state
            // live, like `state_machine_behind` just above. A storage-full node
            // never campaigns (`RaftCore::set_storage_full`), and a storage-full
            // **leader** hands leadership to its most up-to-date follower so a
            // replica with free disk serves writes. This runs on every loop
            // pass -- including the one a refused write's `wake()` (or the
            // apply task's stall transition) forces on a parked, quiesced
            // leader; arming the transfer un-quiesces it. A transfer to a target
            // that is also full simply aborts at its deadline (the leader keeps
            // leading, never leaderless) and the retry rotates to the next
            // voter after a cooldown.
            let storage_full = persist.is_suspect() || apply_stalled.load(Ordering::SeqCst);
            c.set_storage_full(storage_full);
            if storage_full {
                let at = env.now();
                let since = *full_since.get_or_insert(at);
                let settled =
                    at.0.saturating_sub(since.0) >= c.election_timeout().as_nanos() as u64;
                if c.is_leader()
                    && settled
                    && at.0 >= stepdown_next.0
                    && let Some(target) = c.storage_full_step_down(at, stepdown_last.as_ref())
                {
                    tracing::warn!(
                        tablet = tablet.0,
                        target = %target,
                        "raftkv leader is StorageFull; transferring leadership to a replica with free disk"
                    );
                    stepdown_last = Some(target);
                    // Past the transfer's own election-timeout deadline.
                    stepdown_next = animus_env::Nanos(
                        at.0.saturating_add(2 * c.election_timeout().as_nanos() as u64),
                    );
                    // Ship the `TimeoutNow` now rather than at the next heartbeat.
                    propose_signal.notify();
                }
            } else {
                stepdown_last = None;
                full_since = None;
            }
            // ADR 0044 phase-1 PR5, fork D: feed the quiesce veto — a
            // non-empty `TxnTracker` (this group has a pending 2PC intent or
            // a decided-but-unresolved record still owed a resolve) always
            // vetoes on its own; ORed with whatever external subsystem
            // (`animusd`'s `change_consumer_loop`) has set via
            // `set_quiesce_veto`, and (issue #279) with this loop's own
            // in-flight persist round / undelivered gated acks. Same lock
            // acquisition, same once-per-iteration cadence as
            // `quiesce_engine_caught_up` just above.
            let txn_veto = {
                let t = txn_tracker.lock().expect("txn tracker poisoned");
                !t.pending.is_empty()
                    || !t.unresolved_decided.is_empty()
                    // Issue #1380: undecided-to-settle records owe a settle,
                    // but only once the gate is open can anything retire them.
                    || (features.is_open(Gate::TxnSettled) && !t.unsettled.is_empty())
            };
            // Freshness (issue #302 fix): `txn_veto`/`persist_veto` are both
            // computed synchronously right here from always-current
            // in-memory state, so they need no freshness bound of their
            // own — only the external sweeper's own observation
            // (`external_quiesce_veto`, refreshed on its own ~200ms cadence
            // by `animusd`'s `change_consumer_loop`, not this loop's) can be
            // stale. `RaftCore::quiesce_entry_ok` only consults this value
            // when the OR'd veto is false, at which point it is exactly the
            // bound that matters: "as of what index did the last real
            // observation of this tablet's own obligation state land."
            c.set_quiesce_veto(
                txn_veto
                    || persist_veto
                    || storage_full
                    || external_quiesce_veto.load(Ordering::SeqCst),
                external_quiesce_veto_fresh_through.load(Ordering::SeqCst),
            );
            // Issue #596: same "recompute live, once per consensus-loop
            // iteration, same lock acquisition" cadence as
            // `state_machine_behind`/the quiesce veto above — `record` is a
            // cheap no-op on the overwhelming majority of iterations, where
            // the config hasn't changed since last checked.
            // ADR 0078 mechanism 2: install the node's observed scheduling lag
            // as follower patience (a no-op when unchanged, draws no entropy,
            // applies at the next timer reset). Absent monitor = never called.
            if let Some(m) = &load_monitor {
                let stretch = m.stretch(c.election_timeout());
                c.set_lag_stretch(stretch);
            }
            (c.next_deadline(), c.is_quiesced(), c.config())
        };
        voter_history
            .lock()
            .expect("voter history poisoned")
            .record(env.now(), current_voters);
        // `None` (ADR 0044 phase-1 PR3 quiescence) drops the timer arm
        // entirely rather than sleeping on a synthetic wait, so a genuinely
        // quiesced group posts zero `SimEnv` timeline events instead of a
        // degenerate busy-loop.
        let timer = match deadline {
            Some(deadline) => {
                Either::Left(env.sleep(Duration::from_nanos(deadline.0.saturating_sub(now.0))))
            }
            None => Either::Right(std::future::pending()),
        };

        // Snapshot the commit index before stepping the core so a real advance
        // (ADR 0015: record the outcome, not the attempt) can be attributed below.
        let before_commit = core.lock().expect("raftkv core poisoned").commit_index();

        // Each step yields outbound `KvWire` messages (Raft traffic and/or a read
        // probe ack) plus the persist round those messages must not outrun. Five
        // wakeup sources race: **a persist round landing** (issue #279 — either
        // this loop's own `fsync` finishing, or the apply task's compaction
        // rewrite completing a round it drained, which is why the watermark is
        // shared rather than loop-private), an inbound message, the Raft timer
        // deadline (absent — `None` — while quiesced, PR3), a **wake-on-propose**
        // signal — a proposer raising the flag so a freshly appended entry
        // replicates at once (ADR 0017 single-write latency), treated like an
        // immediate heartbeat (`replicate_now`) rather than waiting for the ~50ms
        // tick — and the driver-level **wake** signal (`shutdown`/`wake`, PR2/PR4),
        // which does nothing itself beyond looping back to re-check `halted` and
        // re-evaluate `next_deadline`.
        let recv_or_timer = select(env.recv_stream(stream), timer);
        let wake_or_recv_or_timer = select(
            WakePending {
                signal: &wake_signal,
            },
            recv_or_timer,
        );
        let stepped_inner = select(
            ProposePending {
                signal: &propose_signal,
            },
            wake_or_recv_or_timer,
        );
        // ADR 0044 phase 2 (C-02 PR 2): a demuxed batched heartbeat for
        // THIS group, if the per-node batcher is attached — races alongside
        // every other wakeup source. `None` (`heartbeat_inbox` unset, the
        // batcher not attached) makes this arm a `Pending` future forever,
        // so `select` never resolves it and this loop's behavior is
        // byte-for-byte today's when batching is off.
        let heartbeat_arm = match heartbeat_inbox.as_deref() {
            Some(inbox) => Either::Left(HeartbeatPending::new(inbox)),
            None => Either::Right(std::future::pending::<RaftMsg<KvCommand>>()),
        };
        let stepped = select(heartbeat_arm, stepped_inner);
        // The persist arm is polled first, so a landed round releases its acks
        // ahead of taking on more work.
        let persist_arm = PersistArm::new(&persist, persist_fut.as_mut(), gated.min_round());
        let mut own_round_done = false;
        let (outs, gate): (Vec<(NodeId, KvWire)>, Option<u64>) = match select(persist_arm, stepped)
            .await
        {
            // A round landed. Nothing to step: the release below ships
            // whatever was waiting on it.
            Either::Left((wake, _)) => {
                own_round_done = wake == PersistWake::OwnRoundDone;
                (Vec::new(), None)
            }
            // ADR 0044 phase 2 (C-02 PR 2): a demuxed batched heartbeat
            // arrived for this group. Handled through **exactly** the
            // same path an ordinary wire-arrived `KvWire::Raft` message
            // takes below (witness, `core.handle`, gate) — see
            // `heartbeat_batch`'s module doc for why `from` is taken
            // from the message's own embedded `leader` field rather
            // than any wire envelope.
            Either::Right((Either::Left((msg, _)), _)) => {
                let entropy = env.next_u64();
                let from = match &msg {
                    RaftMsg::AppendEntries { leader, .. } => leader.clone(),
                    other => unreachable!(
                        "HeartbeatBatcher only ever demuxes bare AppendEntries \
                             heartbeats (demux_loop drops other variants, #1381), \
                             got {other:?}"
                    ),
                };
                witness_append_entries(&hlc, &msg, env.now());
                let (raft_outs, gate): (Vec<Out<KvCommand>>, Option<u64>) = {
                    let mut c = core.lock().expect("raftkv core poisoned");
                    let outs = c.handle(from, msg, env.now(), entropy);
                    (outs, persist.gate(c.has_unflushed_wal()))
                };
                (
                    raft_outs
                        .into_iter()
                        .map(|(to, m)| (to, KvWire::Raft(m)))
                        .collect(),
                    gate,
                )
            }
            Either::Right((Either::Right((stepped, _)), _)) => match stepped {
                // Wake-on-propose: ship the new entry now (leader-only; empty otherwise).
                Either::Left(((), _)) => {
                    let (raft_outs, gate) = {
                        let mut c = core.lock().expect("raftkv core poisoned");
                        // ADR 0079 negative control (b) only: a hard cap
                        // refuses the replication kick of a group that
                        // holds no awake slot.
                        let outs =
                            if hard_cap && awake.as_ref().is_some_and(|a| a.hard_refuses(stream)) {
                                Vec::new()
                            } else {
                                c.replicate_now(env.now())
                            };
                        // The gate is read in the **same lock acquisition** as
                        // the step that made the mutation — the one detail
                        // both reverted attempts got wrong (see
                        // `persist_round`'s module doc).
                        (outs, persist.gate(c.has_unflushed_wal()))
                    };
                    (
                        raft_outs
                            .into_iter()
                            .map(|(to, m)| (to, KvWire::Raft(m)))
                            .collect(),
                        gate,
                    )
                }
                // Driver-level wake: looping back already re-checks `halted` and
                // re-evaluates `next_deadline` (finding 4's hazard 1). It also
                // covers a locally-woken **quiesced follower**'s "are you still
                // there?" check (ADR 0044 phase-1 PR3, fork B) —
                // `on_local_wake` is a no-op for every other state (not quiesced,
                // or this node is the leader), so this arm stays inert exactly as
                // it was in PR2 for a quiesced-leader wake or any wake on a
                // ticking group.
                Either::Right((Either::Left(((), _)), _)) => {
                    let entropy = env.next_u64();
                    let (raft_outs, gate) = {
                        let mut c = core.lock().expect("raftkv core poisoned");
                        // ADR 0079: a *bulk* wake of a quiesced follower
                        // (the reconciler's `Down` wake) asks the awake
                        // admission first; a deferred group stays
                        // quiesced and is woken from the FIFO queue when
                        // a slot frees. Every other wake (a client
                        // `wake()`, shutdown) skips the ask: the cap is
                        // soft.
                        let direct = wake_signal.direct.swap(false, Ordering::AcqRel);
                        let bulk = wake_signal.bulk.swap(false, Ordering::AcqRel) && !direct;
                        let lost_leader = wake_signal.leader_lost.swap(false, Ordering::AcqRel);
                        let mut defer = false;
                        if bulk
                            && c.is_quiesced()
                            && !c.is_leader()
                            && let Some(a) = &awake
                            && !(lost_leader && a.lost_leader_bypass())
                        {
                            match a.try_admit_wake(stream, env.now(), &awake_wake) {
                                WakeAdmission::Deferred => defer = true,
                                WakeAdmission::Admitted => awake_quiesced = false,
                            }
                        }
                        let mut outs = if defer {
                            Vec::new()
                        } else {
                            c.on_local_wake(env.now(), entropy)
                        };
                        // ADR 0078: a wake from the governor (a slot freed
                        // for this queued group) retries admission now
                        // rather than at the next timer.
                        if campaign_waiting && c.campaign_due(env.now()) {
                            outs.extend(gated_tick(
                                &mut c,
                                env.now(),
                                entropy,
                                governor.as_ref(),
                                &mut permit,
                                &mut campaign_waiting,
                                stream,
                                &campaign_wake,
                            ));
                        }
                        (outs, persist.gate(c.has_unflushed_wal()))
                    };
                    (
                        raft_outs
                            .into_iter()
                            .map(|(to, m)| (to, KvWire::Raft(m)))
                            .collect(),
                        gate,
                    )
                }
                Either::Right((Either::Right((Either::Left((envelope, _)), _)), _)) => {
                    let entropy = env.next_u64();
                    match codec::decode_wire(&envelope.payload) {
                        // ADR 0079 negative control (b) only: a hard cap
                        // refuses inbound peer messages to a group that
                        // holds no awake slot.
                        Ok(KvWire::Raft(_))
                            if hard_cap
                                && awake.as_ref().is_some_and(|a| a.hard_refuses(stream)) =>
                        {
                            (Vec::new(), None)
                        }
                        // ADR 0079 layer 3: an `InstallSnapshot` chunk (or a
                        // learner's catch-up traffic) that finds this node's
                        // receive / catch-up pool full is dropped
                        // unacknowledged; the sender's heartbeat backoff
                        // resends it (a refused chunk looks like a slow peer).
                        Ok(KvWire::Raft(msg))
                            if bg_flow.as_mut().is_some_and(|f| {
                                let (hb, learner) = {
                                    let c = core.lock().expect("raftkv core poisoned");
                                    (c.timing().1, c.is_learner())
                                };
                                !f.admit_inbound(&envelope.from, &msg, env.now(), hb, learner)
                            }) =>
                        {
                            (Vec::new(), None)
                        }
                        Ok(KvWire::Raft(msg)) => {
                            // Witnessing point (ADR 0018 §2 amendment): every
                            // command entry this replica receives — leader or
                            // follower alike — before the core decides whether to
                            // accept it (see `witness_append_entries`'s doc).
                            witness_append_entries(&hlc, &msg, env.now());
                            let (raft_outs, gate): (Vec<Out<KvCommand>>, Option<u64>) = {
                                let mut c = core.lock().expect("raftkv core poisoned");
                                let outs = c.handle(envelope.from, msg, env.now(), entropy);
                                (outs, persist.gate(c.has_unflushed_wal()))
                            };
                            (
                                raft_outs
                                    .into_iter()
                                    .map(|(to, m)| (to, KvWire::Raft(m)))
                                    .collect(),
                                gate,
                            )
                        }
                        // A ReadProbe is answered iff we are still in the prober's term
                        // (we have not moved on to help elect a newer leader). Not
                        // consensus traffic — the core never sees it, and it makes no
                        // durable claim, so it never waits on a round.
                        Ok(KvWire::ReadProbe { term, epoch }) => {
                            let same_term =
                                core.lock().expect("raftkv core poisoned").term() == term;
                            if same_term {
                                (
                                    vec![(envelope.from, KvWire::ReadProbeAck { term, epoch })],
                                    None,
                                )
                            } else {
                                (Vec::new(), None)
                            }
                        }
                        Ok(KvWire::ReadProbeAck { term, epoch }) => {
                            let mut r = reads.lock().expect("read state poisoned");
                            if let Some((t, acks)) = r.pending.get_mut(&epoch)
                                && *t == term
                            {
                                acks.insert(envelope.from);
                                // Issue #1197: wake the parked barrier now
                                // (it re-checks quorum + term itself).
                                r.ack_generation += 1;
                                r.ack_events.bump(r.ack_generation);
                            }
                            (Vec::new(), None)
                        }
                        // ADR 0044 phase 2: `HeartbeatBatch` only ever
                        // rides the reserved `HEARTBEAT_BATCH_STREAM`,
                        // decoded solely by `heartbeat_batch::
                        // demux_loop` — never a group's own `stream`.
                        // Unreachable in production (nothing ever sends
                        // one here), but the match must stay exhaustive;
                        // logged and dropped like any other
                        // unexpected-on-this-stream payload.
                        Ok(KvWire::HeartbeatBatch(_)) => {
                            tracing::warn!(
                                "unexpected KvWire::HeartbeatBatch on a per-group stream, \
                                     dropped"
                            );
                            (Vec::new(), None)
                        }
                        Err(err) => {
                            tracing::warn!(?err, "undecodable raftkv message dropped");
                            (Vec::new(), None)
                        }
                    }
                }
                Either::Right((Either::Right((Either::Right(((), _)), _)), _)) => {
                    let entropy = env.next_u64();
                    let (raft_outs, gate) = {
                        let mut c = core.lock().expect("raftkv core poisoned");
                        let outs = gated_tick(
                            &mut c,
                            env.now(),
                            entropy,
                            governor.as_ref(),
                            &mut permit,
                            &mut campaign_waiting,
                            stream,
                            &campaign_wake,
                        );
                        (outs, persist.gate(c.has_unflushed_wal()))
                    };
                    // ADR 0044 phase 2 (C-02 PR 2): a bare (no-entries)
                    // `AppendEntries` from THIS branch — `tick()`'s own
                    // heartbeat send — is handed to the per-node batcher
                    // instead of the ordinary immediate pipeline, when
                    // one is attached. Nothing else `tick()` can emit
                    // (a non-empty `AppendEntries` still replicating a
                    // lagging peer, `TimeoutNow`, or the quiesce
                    // message) is ever batched — only this one shape,
                    // and only from this one call site (`replicate_now`'s
                    // wake-on-propose output is never filtered, so ADR
                    // 0017's single-write latency is untouched). See
                    // `heartbeat_batch`'s module doc for the full
                    // rationale, including why this keeps
                    // `Metric::CpAppendEntriesSent` counting the
                    // logical per-group heartbeat unchanged (recorded
                    // inside `HeartbeatBatcher::register` itself, since
                    // a batched message never reaches
                    // `record_kv_outbound`'s own `outs` scan below).
                    let raft_outs = match &heartbeat_batcher {
                        Some(batcher) => {
                            let mut rest = Vec::with_capacity(raft_outs.len());
                            for (to, msg) in raft_outs {
                                match &msg {
                                    RaftMsg::AppendEntries { entries, .. }
                                        if entries.is_empty() =>
                                    {
                                        batcher.register(to, stream, msg);
                                    }
                                    _ => rest.push((to, msg)),
                                }
                            }
                            rest
                        }
                        None => raft_outs,
                    };
                    (
                        raft_outs
                            .into_iter()
                            .map(|(to, m)| (to, KvWire::Raft(m)))
                            .collect(),
                        gate,
                    )
                }
            },
        };
        // Safe only here: the `select` above (which borrows it) has been dropped.
        if own_round_done {
            persist_fut = None;
        }

        let (after_commit, install_pending, is_quiesced_now, removal_stats) = {
            let c = core.lock().expect("raftkv core poisoned");
            // ADR 0078: keep the campaign slot consistent with the core's role
            // after every step. Holding one only while in a campaign attempt
            // covers the win, the step-down (a heard leader or a higher term)
            // and a leadership-transfer `TimeoutNow`, which starts a campaign
            // outside the timer path: it takes a slot if free and proceeds over
            // the cap if not (an exempt campaign).
            if let Some(g) = &governor {
                if !c.campaign_active() {
                    permit = None;
                } else if permit.is_none() && !c.campaign_deferred() {
                    // (A deferred retry of a PreCandidate/Candidate is
                    // `campaign_active` by role but is waiting in the queue,
                    // not campaigning: giving it an exempt permit here took
                    // it out of the queue and leaked an over-cap slot on
                    // every retry, starving the queue.)
                    permit = Some(g.acquire_exempt(stream, env.now(), campaign_ttl(&c)));
                    campaign_waiting = false;
                }
                if campaign_waiting && !c.campaign_due(env.now()) {
                    g.cancel(stream);
                    campaign_waiting = false;
                }
            }
            (
                c.commit_index(),
                c.has_pending_install(),
                c.is_quiesced(),
                c.removal_stats(),
            )
        };
        if after_commit > before_commit {
            metrics.incr_by(Metric::CpCommits, after_commit - before_commit);
        }
        // Issue #1061 observability: fold the core's lifetime removal-notice
        // counters into the metrics sink as deltas (the core is sync and
        // I/O-free, so it only keeps the facts).
        if removal_stats != last_removal_stats {
            record_removal_stats(&metrics, last_removal_stats, removal_stats);
            last_removal_stats = removal_stats;
        }
        // ADR 0044 phase-1 PR7: count every genuine quiesced/ticking
        // transition this loop iteration observed — `was_quiesced` was
        // sampled at the very top of this same iteration (before the
        // message/timer/wake select and the core step that could have
        // entered or exited quiescence), so exactly one of these fires per
        // transition, never both and never a repeat while the state holds.
        match (was_quiesced, is_quiesced_now) {
            (false, true) => metrics.incr(Metric::CpQuiesces),
            (true, false) => metrics.incr(Metric::CpUnquiesces),
            _ => {}
        }
        // Issue #1180: the apply task parks WITHOUT its safety-poll timer
        // while quiesced, so every quiesced <-> awake transition must raise
        // `apply_signal` (awake: re-arm the poll for signal-less work such as
        // `take_snapshot_needed`; quiesced: let a still-armed poll drop).
        // `quiesced_seen` is this loop's own last-observed state, compared
        // against both samples of this iteration, so an un-quiesce performed
        // OUTSIDE this loop (a local propose, `wake()`, `read_barrier`) is
        // still caught at the top of the next iteration -- every such trigger
        // also wakes this loop, so one always follows.
        if quiesced_seen != was_quiesced || was_quiesced != is_quiesced_now {
            apply_signal.notify();
        }
        quiesced_seen = is_quiesced_now;
        // ADR 0079: report a quiescence change to the node's awake admission
        // (a quiesce frees a slot for the wake queue; an un-quiesce that was
        // not an admitted bulk wake is a soft-cap wake, counted as overcap).
        if let Some(a) = &awake
            && awake_quiesced != is_quiesced_now
        {
            awake_quiesced = is_quiesced_now;
            a.report(stream, is_quiesced_now);
        }
        // Wake-on-commit (ADR 0044 phase-1 PR1): a commit-index advance covers both
        // a follower's in-line apply on `AppendEntries` (gated on `commit_index`
        // alone, so it can create apply work with no separate `mark_durable_through`
        // call this pass) and a completed snapshot install's `commit_index` jump
        // (`RaftCore::handle`'s install-completion path sets it directly). A
        // pending install is also checked explicitly — a read-only peek, never
        // drained here — since a future core change could in principle decouple
        // the two; over-notifying is always safe (the apply task just finds no
        // work and re-parks), so this errs toward raising it.
        if after_commit > before_commit || install_pending {
            apply_signal.notify();
        }
        // ADR 0079 layer 3: a snapshot chunk goes out only under a send
        // permit; our own install ack returns the receive slot; a promoted
        // learner returns its catch-up slot.
        let outs = match bg_flow.as_mut() {
            Some(f) => {
                let (hb, leader, learner) = {
                    let c = core.lock().expect("raftkv core poisoned");
                    (c.timing().1, c.is_leader(), c.is_learner())
                };
                f.after_step(learner);
                f.filter_outbound(outs, env.now(), hb, leader)
            }
            None => outs,
        };
        record_kv_outbound(&metrics, &outs);

        // Durability before action, message by message (issue #279). A step that
        // owes the WAL nothing (`gate` is `None`) ships everything at once, as
        // before. Otherwise only the messages that make a durability claim —
        // vote grants, append accepts, and the rest of the non-allowlisted set —
        // wait for their round; replication, heartbeats and pre-vote traffic go
        // out immediately, which is what keeps a group alive across a slow
        // `fsync`. Engine apply happens independently on the apply task.
        //
        // Issue #1228: while the WAL is suspect (ENOSPC) the round a held ack
        // waits on may never land, and a full follower that holds every ack
        // starves its leader of the contact leadership and read barriers need.
        // So an `AppendEntriesResp { success: true }` whose `match_index` is
        // already at or below this node's *durable* index ships at once: it
        // vouches only for entries that are on disk (the core freezes a full
        // follower's ack there, `RaftCore::handle_append_entries`), so it can
        // never help commit an entry this node did not persist. Anything that
        // claims more stays held, exactly as before.
        let frozen_durable = if gate.is_some() && persist.is_suspect() {
            Some(core.lock().expect("raftkv core poisoned").durable_index())
        } else {
            None
        };
        let (immediate, held): (Vec<_>, Vec<_>) = match gate {
            None => (outs, Vec::new()),
            Some(_) => outs.into_iter().partition(|(_, wire)| {
                ships_before_durable(wire) || frozen_durable.is_some_and(|d| is_frozen_ack(wire, d))
            }),
        };
        if let Some(round) = gate {
            gated.push(round, held);
        }
        for (to, wire) in immediate {
            if let Some(bytes) = gates::encode_for_send(&wire, &features) {
                let (class, key) = wire_class(&wire);
                env.send_stream_classed(to, stream, class, key, bytes).await;
            }
        }
        // Whatever round landed — this loop's own `fsync` or the apply task's
        // compaction rewrite — releases the acks that were waiting on it.
        for (to, wire) in gated.release(persist.durable()) {
            if let Some(bytes) = gates::encode_for_send(&wire, &features) {
                let (class, key) = wire_class(&wire);
                env.send_stream_classed(to, stream, class, key, bytes).await;
            }
        }
        // Safety net, and the reason a stranded ack is structurally impossible
        // rather than merely unlikely (issue #279's second bug): if this node
        // owes the WAL nothing *and* no round is in flight, then everything on
        // disk already backs every message still held — whichever task drained
        // it, and whether or not the round number lines up. Release the lot.
        // Without this, any drain that failed to number its round would leave
        // its buffer waiting on a round with no drainer, for as long as it took
        // an unrelated later write to start one (measured at 10.1s).
        if !gated.is_empty() {
            let settled = {
                let c = core.lock().expect("raftkv core poisoned");
                persist.fully_durable(c.has_unflushed_wal())
            };
            if settled && persist_fut.is_none() {
                for (to, wire) in gated.release(u64::MAX) {
                    if let Some(bytes) = gates::encode_for_send(&wire, &features) {
                        let (class, key) = wire_class(&wire);
                        env.send_stream_classed(to, stream, class, key, bytes).await;
                    }
                }
            }
        }
    }
}

/// The per-node **apply task**: repeatedly install any received snapshot, apply
/// committed-and-durable commands to the engine, and compact — all off the consensus
/// loop, so this slow work never delays Raft message/heartbeat processing (the
/// driver-liveness fix, ADR 0017). Backs off by racing [`ApplyPending`] against
/// [`APPLY_SAFETY_POLL`] only when idle (ADR 0044 phase-1 PR1 — replaces the old
/// unconditional `APPLY_IDLE_POLL` 5ms poll); under load it stays in lockstep
/// behind commit. Exits after [`shutdown`](RaftKvNode::shutdown) between full
/// apply passes (so the engine/WAL are never left mid-write), setting
/// `apply_stopped` for the teardown path — `shutdown` also raises `apply_signal`,
/// so a parked task notices within one wake rather than waiting out the (now much
/// longer) safety poll.
#[allow(clippy::too_many_arguments)] // the apply task's shared-state bundle
async fn apply_loop<E: Env, S: StorageEngine>(
    env: E,
    wal: String,
    core: Arc<Mutex<KvCore>>,
    storage: S,
    cas: Arc<Mutex<CasResults>>,
    stage: Arc<Mutex<StageOutcomes>>,
    resolve: Arc<Mutex<ResolveOutcomes>>,
    kind_outcomes: Arc<Mutex<KindBatchOutcomes>>,
    kind_eval_results: Arc<Mutex<KindEvalResults>>,
    kind_eval_batch_results: Arc<Mutex<KindEvalBatchResults>>,
    engine_applied: Arc<AtomicU64>,
    applied_watch: AppliedWatch,
    wal_lock: Arc<FairMutex>,
    halted: Arc<AtomicBool>,
    apply_stopped: Arc<AtomicBool>,
    apply_stalled: Arc<AtomicBool>,
    metrics: MetricsHandle,
    scope: StorageScope,
    kind_scopes: [StorageScope; ALL_KINDS.len()],
    stream: u64,
    hlc: Arc<Hlc>,
    mut sealed: Vec<(KeyRange, HlcTimestamp)>,
    committed_ceiling: Arc<AtomicU64>,
    frozen: Arc<AtomicBool>,
    txn_tracker: Arc<Mutex<TxnTracker>>,
    apply_signal: Arc<ApplySignal>,
    fork_signal: Arc<ForkSignal>,
    persist: Arc<PersistProgress>,
    shared_wal: Option<Arc<SharedWal<KvCommand, KvState>>>,
    // Issue #859: seeded by `drive`'s own boot scan before this task
    // spawns, then kept current in-memory as this task materializes new
    // `KIND_CHANGE` records — see `RaftKvNode::hot_change_max`'s doc.
    hot_change_max: Arc<Mutex<Option<(HlcTimestamp, u32)>>>,
    // Issue #1064 part-2 test seam — see [`CompactTuning`]'s own doc.
    compact_tuning: Arc<CompactTuning>,
    // ADR 0073 P2-B: selects the snapshot image's frame version.
    features: ClusterFeatures,
    // Issue #1219: raised when an ENOSPC stall begins/ends so the consensus
    // loop (possibly parked, quiesced) re-evaluates the storage-full state.
    wake_signal: Arc<WakeSignal>,
) {
    // R-01 (d) residual (#1218): every engine call this task makes pauses and
    // retries on ENOSPC instead of panicking — see `apply_stall`.
    let storage = apply_stall::StallingEngine::new(
        storage,
        env.clone(),
        Arc::clone(&halted),
        Arc::clone(&apply_stopped),
        apply_stalled,
        wake_signal,
    );
    // This apply task's own sequential, single-writer bookkeeping (see
    // `apply_and_compact`'s doc): `sealed` is seeded from the engine-durable
    // recovery scan `drive` already did; `max_applied_ts` starts `None` each
    // time this task starts (including after a restart) — the first
    // qualifying entry it processes is unconditionally accepted (see
    // `assert_ts_monotonic`'s doc for why that boundary case is safe).
    let mut max_applied_ts: Option<HlcTimestamp> = None;
    // Threaded alongside `max_applied_ts` for exactly the same lifetime —
    // see `LastAppliedTsEntry`'s doc.
    let mut last_applied_ts_entry: LastAppliedTsEntry = None;
    // ADR 0018 §2 write-loss amendment (Part B): the engine-durable version
    // watermark, captured once, right here, before this task (or this
    // process) has applied or minted anything this lifetime — the
    // replay-safe baseline `surface_suspicious_merge_noop` compares a
    // no-op's own entry version against. `drive`'s own recovery has already
    // run by the time this task is spawned (its doc: "after recovery seeded
    // the core + `engine_applied` + `sealed` + ..."), so this genuinely
    // reflects every write durable before this restart, not a half-recovered
    // snapshot.
    let recovered_baseline_version = storage.latest_version();
    let mut suspicious_noop_log_budget = SUSPICIOUS_MERGE_NOOP_LOG_CAP;
    // Issue #898 follow-up: owned by this loop, across iterations — see
    // `COMPACT_DEFER_IDLE_CEILING`'s own doc for why this lives here rather
    // than in `RaftCore` (a `now`-unaware pure core cannot track elapsed
    // time itself). `compact_defer_since` is reset to `now` every time
    // `compact_defer_progress` (the last-observed sum of `RaftCore::
    // snapshot_chunk_advances` across every outstanding peer, not
    // wall-clock alone) changes, so it always measures idle time since the
    // last genuine forward progress, never total transfer duration.
    let mut compact_defer_since: Option<Nanos> = None;
    let mut compact_defer_progress: Option<u64> = None;
    let rewrite = WalRewriteSlot::new(Arc::clone(&apply_signal));
    loop {
        if halted.load(Ordering::SeqCst) {
            // Issue #1116: a background WAL rewrite is part of this task's
            // work — `is_stopped()` (which gates deleting the group's files)
            // must not turn true while one is still writing `{wal}.tmp`.
            while rewrite.is_busy() {
                env.sleep(WAL_REWRITE_WAIT_POLL).await;
            }
            apply_stopped.store(true, Ordering::SeqCst);
            return;
        }
        let did_work = apply_and_compact(
            &env,
            &wal,
            &core,
            &storage,
            &cas,
            &stage,
            &resolve,
            &kind_outcomes,
            &kind_eval_results,
            &kind_eval_batch_results,
            &engine_applied,
            &applied_watch,
            &wal_lock,
            &halted,
            &metrics,
            &scope,
            &kind_scopes,
            stream,
            &hlc,
            &mut sealed,
            &mut max_applied_ts,
            &mut last_applied_ts_entry,
            &committed_ceiling,
            &frozen,
            &txn_tracker,
            recovered_baseline_version,
            &mut suspicious_noop_log_budget,
            &fork_signal,
            &persist,
            shared_wal.as_deref(),
            &mut compact_defer_since,
            &mut compact_defer_progress,
            &hot_change_max,
            &compact_tuning,
            &rewrite,
            &features,
        )
        .await;
        if !did_work {
            // Issue #1180 / ADR 0048: a quiesced group parks on `ApplySignal`
            // ALONE -- no safety-poll timer -- so it posts zero timeline events
            // while idle. Sound because (a) a quiesced group cannot reach any
            // signal-less transition without first un-quiescing (the entry
            // predicate requires `!snapshot_needed`, no pending/incoming
            // snapshot, every peer fully matched, engine caught up; and
            // `take_snapshot_needed` is only ever set by a leader's
            // replicate cycle, which a quiesced leader does not run), and
            // (b) the consensus loop raises `apply_signal` on every
            // quiesced <-> awake transition it observes (see its
            // `quiesced_seen` bookkeeping), so un-quiescing re-arms the poll.
            //
            // Lost-wakeup safety: the flag is read under the core lock AFTER
            // `apply_and_compact` returned. If the group is awake here we use
            // the poll as before. If it is quiesced here and un-quiesces
            // afterwards, the consensus loop (which always runs after any
            // un-quiesce trigger) sets `ApplySignal.pending` *after* the
            // flag flipped; `ApplyPending::poll` registers its waker and
            // then swaps the flag, so the notify is observed whether it
            // lands before or after we park.
            let quiesced = core.lock().expect("raftkv core poisoned").is_quiesced();
            if quiesced {
                ApplyPending {
                    signal: &apply_signal,
                }
                .await;
            } else {
                select(
                    ApplyPending {
                        signal: &apply_signal,
                    },
                    env.sleep(APPLY_SAFETY_POLL),
                )
                .await;
            }
        }
    }
}

/// **In-crate regression** for the orphan-record recovery + resurrection
/// guard (ADR 0018 §2/PR5, the corner the team lead's review of the
/// `intent_spans` fix flagged): lives here, not in `tests/txn_recovery.rs`,
/// because reproducing "a late-arriving anchor `TxnStage` for an
/// **already-known** `txn_id`" needs `pub(crate)` access
/// (`txn::record_key`, a direct `KvCommand::TxnStage` construction, and the
/// private `propose_ordered_aux`/`mint_pushed` primitives) — the public
/// `RaftKvNode::txn_stage_anchor` always **mints a fresh** `TxnId`, so it
/// cannot express "the identical, already-referenced transaction arrives
/// late"; an external integration test genuinely cannot construct this
/// scenario at all.
#[cfg(test)]
mod kind_scope_tests {
    use super::*;

    /// A tablet's parent scope (F2b: no table prefix — a private engine holds
    /// exactly one tablet of one table).
    fn table_scope(_name: &[u8]) -> StorageScope {
        StorageScope::whole()
    }

    #[test]
    fn sibling_scopes_carry_the_same_immutable_range() {
        let range = KeyRange::new(b"m".to_vec(), Some(b"n".to_vec()));
        let parent = StorageScope::new(range.clone());
        // Every kind reports the one declared range; nothing can move it
        // (ADR 0050: `narrow` died with the zero-copy split).
        assert_eq!(parent.with_kind(KIND_BASE).range(), range);
        assert_eq!(parent.with_kind(KIND_CHANGE).range(), range);
        assert_eq!(parent.range(), range);
    }

    #[test]
    fn no_kind_can_read_another_kinds_key() {
        let parent = table_scope(b"users");
        let logical = b"\x01\x02logical-key".to_vec();
        for &mine in &ALL_KINDS {
            let scope = parent.with_kind(mine);
            let physical = scope.physical(&logical);
            assert_eq!(
                scope.strip_in_range(&physical),
                Some(logical.as_slice()),
                "a kind must read back its own key"
            );
            for &other in ALL_KINDS.iter().filter(|k| **k != mine) {
                assert_eq!(
                    parent.with_kind(other).strip_in_range(&physical),
                    None,
                    "kind {other:#04x} must not see kind {mine:#04x}'s key"
                );
            }
        }
    }

    /// `latest_version_incl_tombstone` (issue #1242 replay-ahead check) sees a
    /// tombstone's version where `get` sees nothing, ignores neighbouring keys
    /// that merely share a prefix, and reports `None` for a never-written key.
    #[test]
    fn latest_version_incl_tombstone_sees_deletes_and_exact_key_only() {
        use animus_storage::{MemoryEngine, StorageEngine};
        futures::executor::block_on(async {
            let e = MemoryEngine::new();
            e.merge(b"k", b"v", 5).await.unwrap();
            e.merge(b"k\x00x", b"other", 99).await.unwrap();
            assert_eq!(latest_version_incl_tombstone(&e, b"k").await, Some(5));
            e.merge_tombstone(b"k", 9).await.unwrap();
            assert!(e.get(b"k").await.unwrap().is_none(), "get hides it");
            assert_eq!(latest_version_incl_tombstone(&e, b"k").await, Some(9));
            assert_eq!(latest_version_incl_tombstone(&e, b"nope").await, None);
        });
    }

    /// The rung-B4 seed path's foundation (ADR 0050): an `engine_image` of
    /// one tablet's private engine installs **byte-identically** — keys,
    /// values, tombstones, MVCC versions — into a different tablet's own
    /// engine through that tablet's own kind scopes.
    #[test]
    fn engine_image_round_trips_byte_identically_into_another_tablets_engine() {
        use animus_storage::{MemoryEngine, StorageEngine};
        futures::executor::block_on(async {
            let src = MemoryEngine::new();
            let src_scopes = kind_scopes(&StorageScope::whole());
            // Rows across three kinds + a tombstone, at distinct versions.
            type SeedRow = (u8, &'static [u8], Option<&'static [u8]>, u64);
            let rows: [SeedRow; 4] = [
                (KIND_BASE, b"k1", Some(b"v1"), 7),
                (KIND_LSI, b"k1", Some(b"lsi"), 8),
                (KIND_CHANGE, b"c1", Some(b"rec"), 9),
                (KIND_BASE, b"gone", None, 10),
            ];
            for (kind, key, value, version) in rows {
                let physical = src_scopes[kind as usize].physical(key);
                match value {
                    Some(v) => {
                        src.merge(&physical, v, version).await.unwrap();
                    }
                    None => {
                        src.merge_tombstone(&physical, version).await.unwrap();
                    }
                }
            }

            // Issue #804: the image header carries the sender's own
            // `max_applied_ts`, distinct from any row's own MVCC version —
            // proving install returns it rather than silently dropping it.
            let max_ts = HlcTimestamp {
                wall_ms: 4300,
                logical: 101,
            };
            let image =
                engine_image(&src, &src_scopes, Some(max_ts), &ClusterFeatures::new()).await;
            let dst = MemoryEngine::new();
            let dst_scopes = kind_scopes(&StorageScope::new(KeyRange::new(
                Vec::new(),
                Some(b"zzzz".to_vec()),
            )));
            let installed_max_ts = install_engine_image(&dst, &dst_scopes, &image, 1, 42).await;
            assert_eq!(installed_max_ts, Some(max_ts));

            let mut src_rows = src.entries_with_tombstones().await.unwrap();
            // Issue #554: the install also writes the durable applied-watermark
            // marker (`applied.rs`) in the same batch as the image's own rows —
            // a real row in `dst`'s engine, but not part of the image itself, so
            // it is excluded here rather than expected to match `src` (which
            // never had one written at all).
            let marker_key = applied::applied_marker_key(1);
            // Issue #804 fix (1): the install ALSO writes `dst`'s own durable
            // `hwm.rs` marker (from the header's `max_ts`) in that same batch —
            // the identical "real row in `dst`, no counterpart in `src`" shape
            // as the applied-watermark marker just above, excluded here for the
            // identical reason.
            let hwm_key = hwm::hwm_marker_key(1);
            let mut dst_rows: Vec<_> = dst
                .entries_with_tombstones()
                .await
                .unwrap()
                .into_iter()
                .filter(|(k, ..)| k != &marker_key && k != &hwm_key)
                .collect();
            src_rows.sort();
            dst_rows.sort();
            assert_eq!(
                src_rows, dst_rows,
                "the installed engine must be byte-identical to the source"
            );
            assert_eq!(
                dst.get(&marker_key).await.unwrap().map(|v| v.value),
                Some(applied::encode_applied_value(42)),
                "the installed applied watermark must reflect the snapshot's own index"
            );
            assert_eq!(
                dst.get(&hwm_key).await.unwrap().map(|v| v.value),
                Some(hwm::encode_hwm_value(max_ts)),
                "the installed hwm marker must reflect the image header's own max_ts"
            );
        });
    }

    /// Issue #1251: a resolved marker crosses in EVERY image. While
    /// `Gate::GlobalTables` is closed it rides under the wire-only kind
    /// `KIND_WIRE_RESOLVED_MARKER` and never as a base row, so a
    /// previous-release receiver (which files only `ALL_KINDS` entries and
    /// drops an unknown kind) never holds a marker-shaped client row; once
    /// the gate is open it ships as the plain base row. A current receiver
    /// ends up with the sender's marker either way.
    #[test]
    fn engine_image_ships_resolved_markers_through_the_ignorable_kind_while_the_gate_is_closed() {
        use animus_storage::{MemoryEngine, StorageEngine};
        futures::executor::block_on(async {
            let src = MemoryEngine::new();
            let src_scopes = kind_scopes(&StorageScope::whole());
            let base = [7u8; 12];
            let mk = txn::resolved_marker_key(&base);
            let marker_val = txn::encode_resolved_marker(&txn::TxnId {
                ts: HlcTimestamp {
                    wall_ms: 3,
                    logical: 1,
                },
                node: animus_env::nid(5),
            });
            src.merge(
                &src_scopes[KIND_BASE as usize].physical(&mk),
                &marker_val,
                40,
            )
            .await
            .unwrap();
            src.merge(
                &src_scopes[KIND_BASE as usize].physical(&base),
                &txn::encode_committed(b"v"),
                41,
            )
            .await
            .unwrap();

            let closed = ClusterFeatures::new();
            let image = engine_image(&src, &src_scopes, None, &closed).await;
            let (_, entries) = codec::decode_image(&image).unwrap();
            // What a previous-release receiver files: only `ALL_KINDS` rows.
            assert!(
                entries
                    .iter()
                    .filter(|(k, ..)| ALL_KINDS.contains(k))
                    .all(|(_, key, ..)| !txn::is_resolved_marker_key(key)),
                "a gate-closed image must carry no marker-shaped base row"
            );
            assert!(
                entries
                    .iter()
                    .any(|(k, key, v, ver)| *k == KIND_WIRE_RESOLVED_MARKER
                        && key == &mk
                        && v.as_deref() == Some(&marker_val[..])
                        && *ver == 40),
                "the marker must ship under the wire kind: {entries:?}"
            );
            assert!(
                !ALL_KINDS.contains(&KIND_WIRE_RESOLVED_MARKER),
                "the wire kind must never be a storage scope"
            );

            // A current receiver files the marker back as the base-scope row.
            let dst = MemoryEngine::new();
            let dst_scopes = kind_scopes(&StorageScope::whole());
            install_engine_image(&dst, &dst_scopes, &image, 1, 42).await;
            let got = dst
                .get(&dst_scopes[KIND_BASE as usize].physical(&mk))
                .await
                .unwrap()
                .expect("receiver holds the marker");
            assert_eq!((got.value, got.version), (marker_val.clone(), 40));

            // Gate open: the plain base row, as before; same receiver result.
            let open = ClusterFeatures::new();
            open.update(&animus_control::Metadata {
                cluster_version: 2,
                ..animus_control::Metadata::default()
            });
            let image = engine_image(&src, &src_scopes, None, &open).await;
            let (_, entries) = codec::decode_image(&image).unwrap();
            assert!(
                entries
                    .iter()
                    .any(|(k, key, ..)| *k == KIND_BASE && key == &mk),
                "a gate-open image ships the marker as a base row"
            );
            assert!(
                entries
                    .iter()
                    .all(|(k, ..)| *k != KIND_WIRE_RESOLVED_MARKER),
                "a gate-open image never uses the wire kind"
            );
        });
    }

    #[test]
    fn engine_global_marker_keys_never_match_any_kind_scope() {
        // F2b's load-bearing disjointness: a kind scope's keys lead with a
        // kind byte (0x00..=0x04); the engine-global marker keys
        // (`seal.rs`/`ceiling.rs`/syskv) lead with
        // `escape(RESERVED_NAMESPACE)`'s first byte, `b'_'` = 0x5F. A marker
        // physically resident in a tablet's private engine must be invisible
        // to every kind scope's strip (`engine_image`, `has_data`, scans).
        let marker_key =
            animus_tablet::escape(animus_control::syskv::RESERVED_NAMESPACE.as_bytes());
        assert_eq!(marker_key[0], 0x5F);
        let parent = StorageScope::whole();
        for &kind in &ALL_KINDS {
            assert_eq!(
                parent.with_kind(kind).strip_in_range(&marker_key),
                None,
                "kind {kind:#04x} must not claim a reserved-namespace marker key"
            );
        }
    }

    #[test]
    fn a_kinds_prefix_is_the_parents_plus_one_byte() {
        // The property `physical_bounds` on the parent relies on: every kind
        // lives physically *under* the parent's prefix, so a whole-tablet sweep
        // (drop-table GC, the snapshot image) can bound on the parent and then
        // sort entries out by kind.
        let parent = table_scope(b"users");
        let parent_physical = parent.physical(b"");
        for &kind in &ALL_KINDS {
            let child_physical = parent.with_kind(kind).physical(b"");
            assert!(child_physical.starts_with(&parent_physical));
            assert_eq!(child_physical.len(), parent_physical.len() + 1);
        }
    }
}

#[cfg(test)]
mod pr5_orphan_and_resurrection_tests {
    use super::*;
    use animus_env::nid;
    use animus_sim::{SimEnv, Simulator};
    use animus_storage::MemoryEngine;
    use std::sync::Mutex as StdMutex;

    type KvNode = RaftKvNode<SimEnv, MemoryEngine>;

    fn drive<T: Send + 'static>(
        sim: &mut Simulator,
        env: &SimEnv,
        budget: Duration,
        fut: impl Future<Output = T> + Send + 'static,
    ) -> Option<T> {
        let slot: Arc<StdMutex<Option<T>>> = Arc::new(StdMutex::new(None));
        let s = Arc::clone(&slot);
        env.clone().spawn_task(async move {
            let v = fut.await;
            *s.lock().unwrap() = Some(v);
        });
        sim.run_for(budget);
        slot.lock().unwrap().take()
    }

    fn key(token: u8, tail: &[u8]) -> Vec<u8> {
        let mut k = vec![token; animus_tablet::TOKEN_BYTES];
        k.extend_from_slice(tail);
        k
    }

    /// **The full scenario the team lead's review named**: a pusher aborts
    /// a record-less orphan intent (no anchor record ever existed — the
    /// coordinator's own anchor `TxnStage` silently no-op'd, or never
    /// landed); a late-arriving genuine anchor `TxnStage` for that exact
    /// `txn_id` then no-ops against the tombstone instead of resurrecting
    /// a `Pending` record; and the coordinator's own (also-late) commit
    /// attempt converges to the same `Aborted` outcome. Final state: every
    /// intent resolved away, no zombie `Pending` anywhere, no assert.
    #[test]
    fn orphan_abort_survives_a_late_anchor_stage_and_a_late_coordinator_commit() {
        let seed = 0xA5B1_0001u64;
        let mut sim = Simulator::new(seed);
        let engine = MemoryEngine::new();
        let id_a = nid(9001);
        let id_b = nid(9011);
        // ADR 0050: each tablet holds its own private engine (the pre-pivot
        // version scoped two tables onto one shared engine — incidental to
        // this scenario's substance, which is txn orphan-abort convergence).
        let node_a: KvNode = RaftKvNode::start_scoped(
            sim.env(id_a.clone()),
            vec![id_a.clone()],
            engine.clone(),
            StorageScope::whole(),
        );
        let node_b: KvNode = RaftKvNode::start_scoped(
            sim.env(id_b.clone()),
            vec![id_b.clone()],
            MemoryEngine::new(),
            StorageScope::whole(),
        );
        sim.run_for(Duration::from_secs(2)); // elect (single voter each)

        let ka = key(1, b":order");
        let kb = key(2, b":balance");

        // Hand-construct the transaction's identity: `TxnId`'s fields are
        // `pub`, and `txn::record_key` is `pub(crate)` — both reachable
        // here, unlike from an external integration test. This stands in
        // for "the coordinator's anchor `TxnStage` call reported success
        // (`Some((txn_id, record_key))`, since `wait_applied` only checks
        // the entry APPLIED, never that it actually wrote anything) while
        // its apply silently no-op'd" — PR4's own documented fence/seal-miss
        // gap, now applying to the anchor's own stage too.
        let anchor_token = &ka[..animus_tablet::TOKEN_BYTES];
        let txn_id = TxnId {
            ts: HlcTimestamp {
                wall_ms: 1_000,
                logical: 0,
            },
            node: id_a.clone(),
        };
        let record_key = txn::record_key(anchor_token, &txn_id);

        // The participant stages for real, referencing this txn_id/record_key
        // exactly as if the anchor's own stage had genuinely succeeded.
        let n_b = node_b.clone();
        let (txn_id_b, record_key_b) = (txn_id.clone(), record_key.clone());
        let kb_clone = kb.clone();
        let stage_ts = drive(
            &mut sim,
            node_b.env(),
            Duration::from_millis(300),
            async move {
                n_b.txn_stage_participant(
                    txn_id_b,
                    record_key_b,
                    "orders".to_string(),
                    vec![txn::TxnWrite::plain(kb_clone, Some(b"debited".to_vec()))],
                    Vec::new(),
                )
                .await
            },
        )
        .flatten();
        assert_eq!(
            stage_ts.as_ref().map(|(_, outcome)| outcome.clone()),
            Some(StageOutcome::Staged),
            "participant stage should succeed (seed={seed})"
        );

        // Recovery discovers the orphan (group A has no record at all for
        // this txn_id) and creates the abort tombstone directly.
        let n_a = node_a.clone();
        let (txn_id_o, record_key_o) = (txn_id.clone(), record_key.clone());
        let created_ts_hint = HlcTimestamp {
            wall_ms: 900,
            logical: 0,
        };
        let orphan_ts = drive(
            &mut sim,
            node_a.env(),
            Duration::from_millis(300),
            async move {
                n_a.txn_abort_orphan(txn_id_o, record_key_o, created_ts_hint)
                    .await
            },
        )
        .flatten();
        assert!(
            orphan_ts.is_some(),
            "orphan-abort tombstone proposal should be accepted (seed={seed})"
        );
        let status = drive(&mut sim, node_a.env(), Duration::from_millis(300), {
            let n = node_a.clone();
            let rk = record_key.clone();
            async move { n.txn_status_local(&rk).await }
        })
        .flatten();
        assert_eq!(
            status,
            Some(TxnDecisionStatus::Aborted),
            "the orphan-abort tombstone should be Aborted (seed={seed})"
        );

        // "The anchor stage arrives late": propose the genuine
        // `KvCommand::TxnStage` for this exact (already-decided) txn_id
        // directly — `RaftKvNode::txn_stage_anchor` cannot express this
        // (it always mints a fresh id), so this in-crate test builds the
        // command by hand via the same private primitives
        // `txn_stage_anchor` itself uses internally.
        let anchor_writes = vec![txn::TxnWrite::plain(ka.clone(), Some(b"placed".to_vec()))];
        let participant_span_end = txn::immediate_successor(&kb);
        let (result, late_ts) = node_a.propose_ordered_aux(|term| {
            let ts = node_a.mint_pushed(term, std::slice::from_ref(&ka));
            let cmd = KvCommand::TxnStage {
                txn_id: txn_id.clone(),
                record_key: record_key.clone(),
                record_table: "orders".to_string(),
                is_anchor: true,
                writes: anchor_writes.clone(),
                spans: vec![(
                    "accounts".to_string(),
                    KeyRange::new(kb.clone(), Some(participant_span_end.clone())),
                )],
                conditions: Vec::new(),
                ts,
            };
            (cmd, ts)
        });
        let late_index = match result {
            ProposeResult::Accepted { index, .. } => index,
            other => panic!("late anchor stage proposal rejected: {other:?} (seed={seed})"),
        };
        let applied = drive(&mut sim, node_a.env(), Duration::from_millis(300), {
            let n = node_a.clone();
            async move { n.wait_applied(late_index).await }
        });
        assert_eq!(
            applied,
            Some(true),
            "the late entry itself must still apply (as a no-op) (seed={seed}, ts={late_ts:?})"
        );

        // No resurrection: the anchor's own key was never written (no
        // zombie intent), and the record is still exactly the Aborted
        // tombstone from before — never flipped back to Pending.
        let anchor_local = drive(&mut sim, node_a.env(), Duration::from_millis(300), {
            let n = node_a.clone();
            let k = ka.clone();
            async move { n.local_get(&k).await }
        })
        .flatten();
        assert_eq!(
            anchor_local, None,
            "the late anchor stage must not write the anchor's own key — the whole entry must \
             no-op against the already-decided record (seed={seed})"
        );
        let status_after_late_stage = drive(&mut sim, node_a.env(), Duration::from_millis(300), {
            let n = node_a.clone();
            let rk = record_key.clone();
            async move { n.txn_status_local(&rk).await }
        })
        .flatten();
        assert_eq!(
            status_after_late_stage,
            Some(TxnDecisionStatus::Aborted),
            "the record must still be Aborted — the late stage must never resurrect it to \
             Pending (seed={seed})"
        );

        // "The coordinator's commit": a still-live coordinator, unaware of
        // any of this, tries to commit — this must also no-op against the
        // already-Aborted record (the decision-semantics fix), never panic.
        let commit_ts = drive(&mut sim, node_a.env(), Duration::from_millis(300), {
            let n = node_a.clone();
            let txn_id = txn_id.clone();
            let record_key = record_key.clone();
            async move {
                n.txn_commit_at_least(txn_id, record_key, txn_id_hint_floor())
                    .await
            }
        })
        .flatten();
        assert!(
            commit_ts.is_some(),
            "the commit PROPOSAL itself still succeeds at the Raft level (seed={seed})"
        );
        let final_status = drive(&mut sim, node_a.env(), Duration::from_millis(300), {
            let n = node_a.clone();
            let rk = record_key.clone();
            async move { n.txn_status_local(&rk).await }
        })
        .flatten();
        assert_eq!(
            final_status,
            Some(TxnDecisionStatus::Aborted),
            "the coordinator's late commit must lose to the already-applied abort (seed={seed})"
        );

        // Resolve everywhere per the final, actual decision — no zombie
        // Pending intent survives.
        drive(&mut sim, node_b.env(), Duration::from_millis(300), {
            let n = node_b.clone();
            let txn_id = txn_id.clone();
            let record_key = record_key.clone();
            let kb = kb.clone();
            async move {
                n.txn_resolve(txn_id, record_key, vec![kb], txn::TxnOutcome::Aborted)
                    .await
            }
        });
        let b_final = drive(&mut sim, node_b.env(), Duration::from_millis(300), {
            let n = node_b.clone();
            let kb = kb.clone();
            async move { n.local_get(&kb).await }
        })
        .flatten();
        assert_eq!(
            b_final, None,
            "the participant's key must revert to its pre-transaction (absent) value — no \
             zombie Pending intent (seed={seed})"
        );
    }

    /// A ts safely below the group's current floor is fine here — this
    /// mirrors the coordinator's own candidate-ts computation
    /// (`max(anchor stage ts, every participant's acked stage ts)`); the
    /// point under test is the *decision* outcome (Aborted, no assert),
    /// never the exact ts `txn_commit_at_least` would have used — see
    /// `mint_at_least`'s own floor-enforcement doc for why a caller's
    /// candidate is always safe to pass through unmodified.
    fn txn_id_hint_floor() -> HlcTimestamp {
        HlcTimestamp {
            wall_ms: 1_000,
            logical: 0,
        }
    }

    /// **Issue #298 shape A seatbelt**: `KvCommand::TxnStage`'s apply arm
    /// must reject a stage that targets a key THIS EXACT transaction
    /// already resolved on this group — `blocked_by`'s own foreign-intent
    /// check can never catch this (the key holds a plain `Committed`
    /// envelope by then, not an `Intent`). The live #298 trigger this
    /// guards (found while investigating a captured soak trace): a
    /// client-level retry of the same logical write races its own
    /// already-committed first attempt with a fresh `txn_id`, which stages
    /// (and later resolves) cleanly since it is a genuinely different
    /// transaction — this seatbelt instead covers the narrower but real
    /// same-txn case (a duplicate/stale re-propose of the identical
    /// `TxnStage` command), the shape the original candidate mechanism
    /// named. Pre-fix, this test's own re-stage attempt would overwrite
    /// `kb`'s committed value with a fresh `Intent` (`StageOutcome::
    /// Staged`); post-fix it is rejected (`StageOutcome::Fenced`) and the
    /// committed value is untouched.
    #[test]
    fn a_resolved_key_rejects_a_same_txn_restage_issue_298_shape_a() {
        let seed = 0xA5B1_0002u64;
        let mut sim = Simulator::new(seed);
        let id_b = nid(9021);
        let node_b: KvNode = RaftKvNode::start_scoped(
            sim.env(id_b.clone()),
            vec![id_b.clone()],
            MemoryEngine::new(),
            StorageScope::whole(),
        );
        sim.run_for(Duration::from_secs(2)); // elect (single voter)

        let kb = key(2, b":balance");
        // `record_key` only needs to be a structurally valid txn record key
        // here — this group never holds it locally (a pure-participant
        // stage, `is_anchor: false`, exactly like the live trace's own
        // participant-side resurrection).
        let anchor_token = &kb[..animus_tablet::TOKEN_BYTES];
        let txn_id = TxnId {
            ts: HlcTimestamp {
                wall_ms: 1_000,
                logical: 0,
            },
            node: id_b.clone(),
        };
        let record_key = txn::record_key(anchor_token, &txn_id);

        // Stage the participant's own key for real.
        let n = node_b.clone();
        let (txn_id_1, record_key_1, kb_1) = (txn_id.clone(), record_key.clone(), kb.clone());
        let staged = drive(
            &mut sim,
            node_b.env(),
            Duration::from_millis(300),
            async move {
                n.txn_stage_participant(
                    txn_id_1,
                    record_key_1,
                    "orders".to_string(),
                    vec![txn::TxnWrite::plain(kb_1, Some(b"v1".to_vec()))],
                    Vec::new(),
                )
                .await
            },
        )
        .flatten();
        assert_eq!(
            staged.as_ref().map(|(_, outcome)| outcome.clone()),
            Some(StageOutcome::Staged),
            "initial stage should succeed (seed={seed})"
        );

        // Resolve it: Committed.
        let n = node_b.clone();
        let (txn_id_2, record_key_2, kb_2) = (txn_id.clone(), record_key.clone(), kb.clone());
        let commit_ts = txn_id.ts;
        let resolve_ts = drive(
            &mut sim,
            node_b.env(),
            Duration::from_millis(300),
            async move {
                n.txn_resolve(
                    txn_id_2,
                    record_key_2,
                    vec![kb_2],
                    txn::TxnOutcome::Committed { commit_ts },
                )
                .await
            },
        );
        assert!(
            resolve_ts.flatten().is_some(),
            "resolve should apply (seed={seed})"
        );

        let committed_value = drive(&mut sim, node_b.env(), Duration::from_millis(300), {
            let n = node_b.clone();
            let kb = kb.clone();
            async move { n.local_get(&kb).await }
        })
        .flatten();
        assert_eq!(
            committed_value,
            Some(b"v1".to_vec()),
            "the resolved value must be visible before the re-stage attempt (seed={seed})"
        );

        // A stale/duplicate stage for the SAME (txn_id, key) arrives —
        // built by hand exactly like the sibling resurrection test above,
        // since `txn_stage_participant` always mints a fresh entry `ts`
        // but this scenario needs the identical `txn_id` to reuse the
        // already-resolved one.
        let restage_writes = vec![txn::TxnWrite::plain(
            kb.clone(),
            Some(b"v2-should-never-land".to_vec()),
        )];
        let (result, restage_ts) = node_b.propose_ordered_aux(|term| {
            let ts = node_b.mint_pushed(term, std::slice::from_ref(&kb));
            let cmd = KvCommand::TxnStage {
                txn_id: txn_id.clone(),
                record_key: record_key.clone(),
                record_table: "orders".to_string(),
                is_anchor: false,
                writes: restage_writes.clone(),
                spans: Vec::new(),
                conditions: Vec::new(),
                ts,
            };
            (cmd, ts)
        });
        let (restage_index, restage_term) = match result {
            ProposeResult::Accepted { index, term } => (index, term),
            other => panic!("restage proposal rejected: {other:?} (seed={seed})"),
        };
        let applied = drive(&mut sim, node_b.env(), Duration::from_millis(300), {
            let n = node_b.clone();
            async move { n.wait_applied(restage_index).await }
        });
        assert_eq!(
            applied,
            Some(true),
            "the restage entry itself must still apply (as a rejected no-op) \
             (seed={seed}, ts={restage_ts:?})"
        );
        assert_eq!(
            node_b.stage_outcome(restage_index, restage_term),
            Some(StageOutcome::Fenced),
            "the seatbelt must reject the restage as Fenced, never silently stage it \
             (seed={seed})"
        );

        let value_after_restage = drive(&mut sim, node_b.env(), Duration::from_millis(300), {
            let n = node_b.clone();
            let kb = kb.clone();
            async move { n.local_get(&kb).await }
        })
        .flatten();
        assert_eq!(
            value_after_restage,
            Some(b"v1".to_vec()),
            "the committed value must be untouched — no resurrection into Intent (seed={seed})"
        );
    }
}

/// Whether an outbound [`KvWire`] may ship before its persist round is durable
/// (issue #279) — this plane's thin wrapper over the shared
/// [`persist_round::ships_before_durable`] policy.
///
/// The consensus traffic decision is the shared one, so the two planes can
/// never drift on which Raft messages make a durability claim. Only this
/// crate's own **non-consensus** variants are decided here:
/// `ReadProbe`/`ReadProbeAck` are a ReadIndex barrier the `RaftCore` never even
/// sees, carry no state claim, and so are never held back.
/// Issue #1228: whether `wire` is a successful append ack that claims nothing
/// past `durable` -- the only ack a storage-full follower may send before its
/// WAL is rewritten (see the partition in the consensus loop).
fn is_frozen_ack(wire: &KvWire, durable: u64) -> bool {
    matches!(
        wire,
        KvWire::Raft(RaftMsg::AppendEntriesResp { success: true, match_index, .. })
            if *match_index <= durable
    )
}

/// ADR 0080 section 3: the transport class and supersede key a wire message is
/// queued with in the per-peer outbox.
fn wire_class(wire: &KvWire) -> (animus_env::MsgClass, Option<u64>) {
    match wire {
        KvWire::Raft(msg) => msg.transport_class(),
        KvWire::ReadProbe { .. } | KvWire::ReadProbeAck { .. } => {
            (animus_env::MsgClass::Heartbeat, None)
        }
        KvWire::HeartbeatBatch(_) => (animus_env::MsgClass::Heartbeat, None),
    }
}

fn ships_before_durable(wire: &KvWire) -> bool {
    match wire {
        KvWire::ReadProbe { .. } | KvWire::ReadProbeAck { .. } => true,
        KvWire::Raft(msg) => persist_round::ships_before_durable(msg),
        // ADR 0044 phase 2: `HeartbeatBatch` never reaches this function —
        // it never enters a group's own `outs` list (`heartbeat_batch::
        // HeartbeatBatcher`'s flush task ships it directly via
        // `env.send_stream`, bypassing this crate's per-group durability
        // gate entirely, exactly like a bare heartbeat always did before
        // batching existed). `true` here is the value consistent with that
        // — a batched heartbeat is unconditionally immediate, same as the
        // `AppendEntries` it replaces — kept only for match exhaustiveness.
        KvWire::HeartbeatBatch(_) => true,
    }
}

/// ADR 0058 Train 2 rung 4's structural belt-and-suspenders test: the
/// deterministic-first-leader mechanism (`start_hosted_campaigning`,
/// `RaftCore::campaign_now`) must never be exercised for a replica that
/// isn't itself a voter of the freshly-forked group. The upstream caller
/// contract (`plan`/`materialize_split_child`) makes this structurally
/// impossible in production — the self-nominating replica is always the
/// parent's own leader, hence always a voter of both children by
/// construction (see `start_hosted_campaigning`'s own doc) — so this proves
/// the *tripwire* actually fires, not that the invariant can be violated in
/// practice.
#[cfg(test)]
mod campaign_now_tests {
    use super::*;
    use animus_env::nid;
    use animus_sim::{SimEnv, Simulator};
    use animus_storage::MemoryEngine;

    #[test]
    #[should_panic(expected = "parent-leader-at-fork invariant was violated upstream")]
    fn start_hosted_campaigning_panics_if_the_caller_is_not_a_voter_of_the_group() {
        let mut sim = Simulator::new(0x0580_0004);
        let env: SimEnv = sim.env(nid(9));
        // Node 9 is deliberately NOT a member of `all_nodes` at all — an
        // upstream bug class this assertion exists to catch loudly instead
        // of `RaftCore::campaign_now`'s own `is_voter()` gate silently
        // no-op'ing it away.
        let _node = RaftKvNode::<SimEnv, MemoryEngine>::start_hosted_campaigning(
            env,
            vec![nid(0), nid(1), nid(2)],
            MemoryEngine::new(),
            StorageScope::whole(),
            77,
        );
        sim.run_for(Duration::from_millis(10));
    }

    /// The mirror-image happy path, proving the assertion is not simply
    /// always-fires: a genuine bootstrap voter campaigning for its own
    /// freshly-formed group's leadership never panics and does become
    /// leader — the fast path this whole rung exists to provide.
    #[test]
    fn start_hosted_campaigning_elects_the_campaigning_voter_promptly() {
        let mut sim = Simulator::new(0x0580_0005);
        let all: Vec<NodeId> = vec![nid(0), nid(1), nid(2)];
        let env0 = sim.env(nid(0));
        let node0 = RaftKvNode::<SimEnv, MemoryEngine>::start_hosted_campaigning(
            env0,
            all.clone(),
            MemoryEngine::new(),
            StorageScope::whole(),
            77,
        );
        // The other two replicas start ordinarily (no campaign) — mirrors
        // "every fork participant materializes both children, only the
        // parent-leader-at-fork replica campaigns."
        for id in [nid(1), nid(2)] {
            let env = sim.env(id);
            let _ = RaftKvNode::<SimEnv, MemoryEngine>::start_hosted(
                env,
                all.clone(),
                MemoryEngine::new(),
                StorageScope::whole(),
                77,
            );
        }
        sim.run_for(Duration::from_millis(200));
        assert!(
            node0.is_leader(),
            "the campaigning voter must win leadership well within one election timeout"
        );
    }
}

/// Issue #1228: the eventual-read gate for a **storage-full** replica that has
/// had a leader but currently knows none. A full node never campaigns, so once
/// its leader belief is cleared (a higher-term message deposed the leader, as in
/// a step-down onto a voter that cannot win) nothing would ever restore "knows a
/// leader"; the replica still holds a genuine prefix of the log and keeps serving.
#[cfg(test)]
mod storage_full_stale_read_tests {
    use super::*;
    use animus_sim::{SimEnv, Simulator};
    use animus_storage::MemoryEngine;

    #[test]
    fn a_full_replica_that_had_a_leader_serves_an_eventual_read_leaderless() {
        let mut sim = Simulator::new(0x5A1E_F011);
        let ids = [0u64, 1, 2];
        let nodes: Vec<RaftKvNode<SimEnv, MemoryEngine>> = ids
            .iter()
            .map(|&i| {
                RaftKvNode::start(
                    sim.env(animus_env::nid(i)),
                    ids.iter().copied().map(animus_env::nid).collect(),
                    MemoryEngine::new(),
                )
            })
            .collect();
        sim.run_for(Duration::from_secs(2));
        let leader = nodes.iter().position(|n| n.is_leader()).expect("a leader");
        let f = (0..3).find(|&i| i != leader).unwrap();
        assert!(nodes[f].stale_read_ready(), "a settled follower serves");
        // A higher-term vote request clears the follower's leader belief.
        {
            let mut c = nodes[f].lock();
            let term = c.term() + 5;
            let _ = c.handle(
                animus_env::nid(ids[leader]),
                RaftMsg::RequestVote {
                    term,
                    candidate: animus_env::nid(ids[leader]),
                    last_log_index: 0,
                    last_log_term: 0,
                },
                sim.now(),
                7,
            );
            assert!(c.leader().is_none(), "the leader belief should be cleared");
            assert!(c.has_had_leader_contact());
        }
        assert!(
            !nodes[f].stale_read_ready(),
            "healthy and leaderless: not ready (never serve from a replica that cannot tell it was ever led)"
        );
        // Out of disk: the same replica keeps serving what it holds.
        nodes[f].persist.mark_suspect();
        assert!(nodes[f].is_storage_full());
        assert!(nodes[f].stale_read_ready());
    }
}

/// Table-driven coverage of [`RaftKvNode::stale_read_ready_decision`] (ADR
/// 0055's cheap eventually-consistent-read freshness gate): the full outcome
/// table over its two real inputs (knows-a-leader, and whether the engine
/// has applied everything the core has committed) plus the boundary cases
/// around "caught up" — no `RaftCore`/`RaftKvNode` construction, no `Env`,
/// no lock.
#[cfg(test)]
mod stale_read_ready_tests {
    use super::*;
    use animus_sim::SimEnv;
    use animus_storage::MemoryEngine;

    /// `RaftKvNode<SimEnv, MemoryEngine>::stale_read_ready_decision` — the
    /// concrete instantiation is arbitrary (the function reads none of
    /// `E`/`S`), just something that satisfies the impl block's bounds.
    fn decide(has_leader: bool, engine_applied_index: u64, commit_index: u64) -> bool {
        RaftKvNode::<SimEnv, MemoryEngine>::stale_read_ready_decision(
            has_leader,
            engine_applied_index,
            commit_index,
        )
    }

    /// The full 2x3 outcome table this gate computes: has-a-leader crossed
    /// with applied-vs-commit being behind / exactly caught up / ahead
    /// (`engine_applied_index` can only ever be `>= commit_index` once
    /// caught up, in practice, but the function itself takes plain `u64`s
    /// and its `>=` check is what's under test, not that invariant).
    #[test]
    fn full_outcome_table() {
        let cases: &[(bool, u64, u64, bool, &str)] = &[
            // (has_leader, engine_applied_index, commit_index, expected, why)
            (
                false,
                0,
                0,
                false,
                "no leader, trivially caught up -> still not ready",
            ),
            (
                false,
                100,
                10,
                false,
                "no leader, engine way ahead of commit -> still not ready: \
                 a replica with no leader_id may hold state that never \
                 existed on this tablet, so the gate must not trust it \
                 regardless of how far it has applied",
            ),
            (
                true,
                0,
                1,
                false,
                "leader known, but engine strictly behind the committed index -> not ready",
            ),
            (
                true,
                9,
                10,
                false,
                "leader known, engine one entry behind commit -> not ready (off-by-one floor)",
            ),
            (
                true,
                10,
                10,
                true,
                "leader known, engine exactly caught up to commit -> ready (the >= boundary)",
            ),
            (
                true,
                11,
                10,
                true,
                "leader known, engine ahead of the sampled commit (a commit_index read \
                 before a concurrent advance) -> ready",
            ),
            (
                true,
                0,
                0,
                true,
                "leader known, nothing committed yet -> trivially ready",
            ),
        ];
        for &(has_leader, applied, commit, expected, why) in cases {
            assert_eq!(
                decide(has_leader, applied, commit),
                expected,
                "has_leader={has_leader} applied={applied} commit={commit}: {why}"
            );
        }
    }

    /// Without a known leader, the gate is closed no matter how far ahead
    /// the engine is of the commit index — the leader check is a hard
    /// prerequisite, not something a sufficiently-caught-up engine can
    /// substitute for.
    #[test]
    fn no_leader_never_ready_regardless_of_applied_index() {
        for applied in [0, 1, 1_000, u64::MAX] {
            for commit in [0, 1, 1_000, u64::MAX] {
                assert!(
                    !decide(false, applied, commit),
                    "applied={applied} commit={commit} must stay not-ready with no known leader"
                );
            }
        }
    }

    /// With a known leader, readiness is exactly the "caught up" predicate:
    /// ready iff `engine_applied_index >= commit_index`.
    #[test]
    fn with_leader_readiness_matches_caught_up_predicate() {
        for applied in 0u64..8 {
            for commit in 0u64..8 {
                assert_eq!(
                    decide(true, applied, commit),
                    applied >= commit,
                    "applied={applied} commit={commit}"
                );
            }
        }
    }
}

/// Unit tests for [`AppliedWatch`] mirroring `animus_control::node`'s own
/// `MetadataWatch` tests (issue #276's fix, and the general lesson it left
/// behind — see this module's own doc and `docs/engineering-lessons.md`):
/// multi-waiter delivery, register-before-check, and no leaked registry
/// slots. No `SimEnv`/`RaftKvNode` bring-up needed — `AppliedWatch` is a
/// plain `Waker`-registry primitive exercised directly with hand-built
/// test wakers, exactly like `MetadataWatch`'s own module.
#[cfg(test)]
mod applied_watch_tests {
    use std::pin::Pin;
    use std::sync::atomic::AtomicBool;
    use std::task::{Context, Poll, Wake, Waker};

    use super::*;

    /// A `Waker` that just flags whether it was ever woken, so a test can
    /// assert on wake delivery without needing a real executor — mirrors
    /// `animus_control::node`'s own `WakeFlag`.
    struct WakeFlag(AtomicBool);

    impl Wake for WakeFlag {
        fn wake(self: Arc<Self>) {
            self.wake_by_ref();
        }
        fn wake_by_ref(self: &Arc<Self>) {
            self.0.store(true, Ordering::SeqCst);
        }
    }

    impl WakeFlag {
        fn woken(&self) -> bool {
            self.0.load(Ordering::SeqCst)
        }
    }

    fn test_waker() -> (Waker, Arc<WakeFlag>) {
        let flag = Arc::new(WakeFlag(AtomicBool::new(false)));
        let waker = Waker::from(flag.clone());
        (waker, flag)
    }

    /// Two independent `changed()` callers on one [`AppliedWatch`] must
    /// *both* be woken by a single `bump()` — the exact multi-writer shape
    /// this type exists for (many concurrent single-item writes waiting on
    /// one leader's applied index at once). Red on a lone `AtomicWaker`:
    /// registering the second waiter's waker would evict the first's, so
    /// only the most recently registered waiter would ever wake (issue
    /// #276's own `MetadataWatch` lost-wakeup, reproduced here for this
    /// type's own registry rather than merely inherited by analogy).
    #[test]
    fn bump_wakes_every_registered_waiter_not_just_the_most_recent() {
        let watch = AppliedWatch::default();

        let (waker_a, woken_a) = test_waker();
        let (waker_b, woken_b) = test_waker();
        let mut cx_a = Context::from_waker(&waker_a);
        let mut cx_b = Context::from_waker(&waker_b);

        let mut fut_a = watch.changed(0);
        let mut fut_b = watch.changed(0);

        // Park both: register-before-check means each poll registers its
        // own slot before observing `applied == 0 == last_seen`, so both
        // return Pending.
        assert_eq!(Pin::new(&mut fut_a).poll(&mut cx_a), Poll::Pending);
        assert_eq!(Pin::new(&mut fut_b).poll(&mut cx_b), Poll::Pending);
        assert_eq!(watch.registered_waiters(), 2);

        watch.bump(1);

        assert!(woken_a.woken(), "the first-registered waiter must be woken");
        assert!(
            woken_b.woken(),
            "the second-registered waiter must ALSO be woken -- a single-slot \
             AtomicWaker would have evicted the first registration and only \
             woken this one, or vice versa depending on registration order"
        );

        // Both resolve on their next poll.
        assert_eq!(Pin::new(&mut fut_a).poll(&mut cx_a), Poll::Ready(1));
        assert_eq!(Pin::new(&mut fut_b).poll(&mut cx_b), Poll::Ready(1));
    }

    /// Register-before-check: if `bump` races in between a waiter's
    /// `applied` load and its park, the waiter must still catch it — there
    /// is no wake-before-park window to lose a signal in. Proven directly
    /// by registering the waker *first* (as `poll` always does), THEN
    /// bumping, THEN checking `applied` — the exact order `poll` follows
    /// internally, just pulled apart into separate steps here so the test
    /// can assert on the intermediate state.
    #[test]
    fn a_late_registrant_still_sees_a_watermark_that_already_advanced() {
        let watch = AppliedWatch::default();
        watch.bump(5);

        // A waiter created AFTER the advance must resolve on its very
        // first poll, not park at all.
        let (waker, _woken) = test_waker();
        let mut cx = Context::from_waker(&waker);
        let mut fut = watch.changed(0);
        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Ready(5));
        assert_eq!(
            watch.registered_waiters(),
            0,
            "a future that resolves on its first poll must not leave a \
             slot behind"
        );

        // A waiter parked on the CURRENT watermark, then bumped again,
        // still wakes and resolves to the new value.
        let (waker2, woken2) = test_waker();
        let mut cx2 = Context::from_waker(&waker2);
        let mut fut2 = watch.changed(5);
        assert_eq!(Pin::new(&mut fut2).poll(&mut cx2), Poll::Pending);
        watch.bump(6);
        assert!(woken2.woken());
        assert_eq!(Pin::new(&mut fut2).poll(&mut cx2), Poll::Ready(6));
    }

    /// A `changed()` future dropped before `bump()` (e.g. a write whose
    /// caller gave up) must remove its own slot from the registry — no
    /// leak — and must not prevent a surviving waiter from being woken.
    #[test]
    fn dropped_waiter_does_not_leak_its_slot_or_block_the_survivor() {
        let watch = AppliedWatch::default();

        let (waker_survivor, woken_survivor) = test_waker();
        let (waker_dropped, _woken_dropped) = test_waker();
        let mut cx_survivor = Context::from_waker(&waker_survivor);
        let mut cx_dropped = Context::from_waker(&waker_dropped);

        let mut fut_survivor = watch.changed(0);
        assert_eq!(
            Pin::new(&mut fut_survivor).poll(&mut cx_survivor),
            Poll::Pending
        );

        {
            let mut fut_dropped = watch.changed(0);
            assert_eq!(
                Pin::new(&mut fut_dropped).poll(&mut cx_dropped),
                Poll::Pending
            );
            assert_eq!(watch.registered_waiters(), 2);
        }
        // `fut_dropped` is now dropped without ever resolving.
        assert_eq!(
            watch.registered_waiters(),
            1,
            "the dropped future's slot must be removed"
        );

        watch.bump(1);
        assert!(woken_survivor.woken(), "the survivor must still be woken");
        assert_eq!(
            Pin::new(&mut fut_survivor).poll(&mut cx_survivor),
            Poll::Ready(1)
        );
    }

    /// `bump` with a non-advancing (or regressing) index is a no-op: no
    /// wake, no watermark change — mirrors `MetadataWatch::bump`'s own
    /// `if index > prev` guard.
    #[test]
    fn bump_with_a_non_advancing_index_is_a_no_op() {
        let watch = AppliedWatch::default();
        watch.bump(5);

        let (waker, woken) = test_waker();
        let mut cx = Context::from_waker(&waker);
        let mut fut = watch.changed(5);
        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending);

        watch.bump(3); // regresses -- must not wake or move the watermark
        assert!(!woken.woken());
        assert_eq!(watch.latest(), 5);
        assert_eq!(Pin::new(&mut fut).poll(&mut cx), Poll::Pending);

        watch.bump(5); // repeats the current value -- also a no-op
        assert!(!woken.woken());
    }
}

/// Issue #1383: every apply-time outcome registry must stay bounded, keep
/// recent records readable, and read pruned records or a wrong term as `None`.
#[cfg(test)]
mod outcome_registry_bound_tests {
    use super::*;

    const CAP: usize = (TermOutcomes::<()>::RETAIN as usize) * 2 + 1;

    fn exercise<T: Clone + PartialEq + std::fmt::Debug>(mut reg: TermOutcomes<T>, v: T) {
        let n = TermOutcomes::<()>::RETAIN * 2 + 1000;
        for i in 1..=n {
            reg.record(i, 7, v.clone());
        }
        assert!(reg.outcomes.len() <= CAP, "len {}", reg.outcomes.len());
        assert_eq!(reg.get(n, 7), Some(&v), "newest, right term");
        assert_eq!(reg.get(n, 8), None, "right index, wrong term");
        assert_eq!(reg.get(1, 7), None, "pruned index");
        assert_eq!(reg.get(n + 1, 7), None, "not yet applied");
    }

    #[test]
    fn cas_stage_resolve_kind_batch_registries_stay_bounded() {
        exercise(CasResults::default(), true);
        exercise(StageOutcomes::default(), StageOutcome::Staged);
        exercise(ResolveOutcomes::default(), ResolveOutcome::Resolved);
        exercise(KindBatchOutcomes::default(), KindBatchOutcome::Applied);
    }
}

/// Group-start scans must not materialise a whole tablet at once (soak RSS
/// finding): the chunking helper's contract and the two callers' equivalence
/// with the single whole-range scan they replaced.
#[cfg(test)]
mod scan_chunk_tests {
    use super::*;
    use animus_storage::MemoryEngine;

    /// xorshift64*: a seeded, dependency-free generator.
    struct Rng(u64);
    impl Rng {
        fn next(&mut self) -> u64 {
            self.0 ^= self.0 >> 12;
            self.0 ^= self.0 << 25;
            self.0 ^= self.0 >> 27;
            self.0.wrapping_mul(0x2545_F491_4F6C_DD1D)
        }
        fn bytes(&mut self, max_len: usize) -> Vec<u8> {
            let n = (self.next() % (max_len as u64 + 1)) as usize;
            // Few distinct byte values so ranges share long prefixes.
            (0..n).map(|_| (self.next() % 4) as u8 * 85).collect()
        }
    }

    fn seed() -> u64 {
        std::env::var("ANIMUS_SEED")
            .ok()
            .and_then(|s| s.parse().ok())
            .unwrap_or(0x5CA9_C4A4)
    }

    /// The chunks tile `[start, end)` exactly: ordered, contiguous, disjoint,
    /// non-empty, and every key in the range falls in exactly one.
    #[test]
    fn scan_chunk_ranges_tile_the_range_exactly() {
        let mut rng = Rng(seed() | 1);
        for round in 0..2000 {
            let (mut a, mut b) = (rng.bytes(5), rng.bytes(5));
            if a > b {
                std::mem::swap(&mut a, &mut b);
            }
            let chunks = scan_chunk_ranges(&a, &b);
            if a == b {
                assert!(chunks.is_empty(), "seed {} round {round}", seed());
                continue;
            }
            assert_eq!(chunks.first().map(|c| &c.0), Some(&a), "round {round}");
            assert_eq!(chunks.last().map(|c| &c.1), Some(&b), "round {round}");
            for w in chunks.windows(2) {
                assert_eq!(w[0].1, w[1].0, "contiguous, round {round}");
            }
            for (lo, hi) in &chunks {
                assert!(lo < hi, "non-empty chunk, round {round}");
            }
            for _ in 0..20 {
                let k = rng.bytes(6);
                let inside = k >= a && k < b;
                let hits = chunks.iter().filter(|(lo, hi)| &k >= lo && &k < hi).count();
                assert_eq!(
                    hits,
                    usize::from(inside),
                    "key {k:?} in [{a:?},{b:?}) round {round}"
                );
            }
        }
    }

    /// The point of the change: with token-spread keys no single chunk holds
    /// more than a small fraction of the rows, so one `scan` call returns
    /// a small fraction of the tablet. Includes a narrow range (a tablet
    /// after many splits), which needs the second refinement level.
    #[test]
    fn scan_chunks_bound_the_rows_returned_per_call() {
        futures::executor::block_on(async {
            let mut rng = Rng(seed() | 1);
            const N: usize = 20_000;
            for (lo, hi) in [
                (vec![0x00u8], vec![0x01u8]),
                // Narrow: one first-token-byte value wide.
                (vec![0x00, 0x40], vec![0x00, 0x41]),
            ] {
                let e = MemoryEngine::new();
                let mut inserted = 0;
                while inserted < N {
                    let mut k = lo.clone();
                    k.extend_from_slice(&rng.next().to_be_bytes());
                    k.extend_from_slice(&rng.next().to_be_bytes());
                    if k.as_slice() < hi.as_slice() && e.merge(&k, b"v", 1).await.unwrap() {
                        inserted += 1;
                    }
                }
                let chunks = scan_chunk_ranges(&lo, &hi);
                assert!(
                    chunks.len() >= SCAN_CHUNKS_MIN,
                    "seed {}: {} chunks for {lo:?}..{hi:?}",
                    seed(),
                    chunks.len()
                );
                let (mut max_rows, mut total) = (0, 0);
                for (a, b) in &chunks {
                    let n = e.scan(a, b).await.unwrap().len();
                    max_rows = max_rows.max(n);
                    total += n;
                }
                assert_eq!(total, N, "the chunks cover every row once");
                // Uniform keys: ~N/256 per chunk; allow 8x headroom for
                // skew. The whole-range scan this replaces returned N.
                assert!(
                    max_rows <= N / 32,
                    "seed {}: one chunk returned {max_rows} of {N} rows for {lo:?}..{hi:?}",
                    seed()
                );
            }
        });
    }

    /// The pre-change `rebuild_txn_tracker`, verbatim in effect: one whole-range scan.
    async fn rebuild_whole_range<S: StorageEngine>(
        storage: &S,
        scope: &StorageScope,
    ) -> TxnTracker {
        let (start, end) = scope.physical_bounds();
        let rows = storage
            .scan(&start, &end.unwrap())
            .await
            .unwrap_or_default();
        let mut t = TxnTracker::default();
        for (pk, vv) in rows {
            let Some(logical) = scope.strip_in_range(&pk) else {
                continue;
            };
            if !txn::is_record_key(logical) {
                continue;
            }
            let Some(r) = txn::decode_record(&vv.value) else {
                continue;
            };
            match r.status {
                txn::TxnStatus::Pending => {
                    t.pending.insert(r.txn_id, (logical.to_vec(), r.created_ts));
                }
                txn::TxnStatus::Committed { commit_ts } => {
                    let e = (logical.to_vec(), txn::TxnOutcome::Committed { commit_ts });
                    t.unresolved_decided.insert(r.txn_id.clone(), e.clone());
                    t.unsettled.insert(r.txn_id, e);
                }
                txn::TxnStatus::Aborted => {
                    let e = (logical.to_vec(), txn::TxnOutcome::Aborted);
                    t.unresolved_decided.insert(r.txn_id.clone(), e.clone());
                    t.unsettled.insert(r.txn_id, e);
                }
                txn::TxnStatus::Settled { settled_ts, .. } => {
                    t.settled.insert(r.txn_id, (logical.to_vec(), settled_ts));
                }
            }
        }
        t
    }

    fn parent_scope() -> StorageScope {
        StorageScope::new(KeyRange {
            start: vec![0; 8],
            end: Some(vec![0xff; 8]),
        })
    }

    fn base_scope() -> StorageScope {
        parent_scope().with_kind(KIND_BASE)
    }

    /// `rebuild_txn_tracker` finds exactly the records the single whole-range
    /// scan found, over pending / committed / aborted records mixed with base
    /// rows, resolved markers and rows of other kinds.
    #[test]
    fn chunked_rebuild_matches_the_whole_range_scan() {
        futures::executor::block_on(async {
            let mut rng = Rng(seed() | 1);
            let scope = base_scope();
            let e = MemoryEngine::new();
            let node = animus_env::NodeId::propose("n0").unwrap();
            for i in 0..3000u64 {
                let token = rng.next().to_be_bytes().to_vec();
                let txn_id = txn::TxnId {
                    ts: HlcTimestamp {
                        wall_ms: 1_000 + i,
                        logical: (i % 3) as u32,
                    },
                    node: node.clone(),
                };
                let status = match i % 5 {
                    0 | 3 => txn::TxnStatus::Pending,
                    1 => txn::TxnStatus::Committed {
                        commit_ts: HlcTimestamp {
                            wall_ms: 2_000 + i,
                            logical: 1,
                        },
                    },
                    2 => txn::TxnStatus::Aborted,
                    // Issue #1380: settled stubs mixed in (both outcomes).
                    _ if i % 2 == 0 => txn::TxnStatus::Settled {
                        outcome: txn::TxnOutcome::Aborted,
                        settled_ts: HlcTimestamp {
                            wall_ms: 3_000 + i,
                            logical: 2,
                        },
                    },
                    _ => txn::TxnStatus::Settled {
                        outcome: txn::TxnOutcome::Committed {
                            commit_ts: HlcTimestamp {
                                wall_ms: 2_000 + i,
                                logical: 1,
                            },
                        },
                        settled_ts: HlcTimestamp {
                            wall_ms: 3_000 + i,
                            logical: 2,
                        },
                    },
                };
                let rec = txn::TxnRecord {
                    txn_id: txn_id.clone(),
                    status,
                    intent_spans: Vec::new(),
                    created_ts: HlcTimestamp {
                        wall_ms: 1_000 + i,
                        logical: 0,
                    },
                };
                e.merge(
                    &scope.physical(&txn::record_key(&token, &txn_id)),
                    &txn::encode_record(&rec),
                    i + 1,
                )
                .await
                .unwrap();
                let mut base = token.clone();
                base.extend_from_slice(b"user-key");
                e.merge(&scope.physical(&base), b"value", i + 1)
                    .await
                    .unwrap();
                e.merge(
                    &scope.physical(&txn::resolved_marker_key(&base)),
                    &txn::encode_resolved_marker(&txn_id),
                    i + 1,
                )
                .await
                .unwrap();
                // A row of a different kind sharing the token must be ignored.
                e.merge(
                    &parent_scope().with_kind(KIND_BASE + 1).physical(&base),
                    b"x",
                    i + 1,
                )
                .await
                .unwrap();
            }
            let want = rebuild_whole_range(&e, &scope).await;
            let got = rebuild_txn_tracker(&e, &scope).await;
            assert!(!want.unresolved_decided.is_empty() && !want.pending.is_empty());
            assert_eq!(got.pending, want.pending, "seed {}", seed());
            assert_eq!(
                got.unresolved_decided,
                want.unresolved_decided,
                "seed {}",
                seed()
            );
            assert_eq!(got.unsettled, want.unsettled, "seed {}", seed());
            assert_eq!(got.settled, want.settled, "seed {}", seed());
            assert!(!want.settled.is_empty(), "the mix includes settled stubs");
            // A settled stub never re-enters the resolver's backlog.
            assert!(
                got.settled
                    .keys()
                    .all(|id| !got.unresolved_decided.contains_key(id)
                        && !got.unsettled.contains_key(id))
            );
        });
    }

    /// `has_data` answers as the whole-range scan did: internal bookkeeping
    /// rows alone are "no data"; a user row anywhere in the range (first
    /// chunk, last chunk, among thousands of internal rows) is "data"; an
    /// empty engine, and user rows of another kind, are not.
    #[test]
    fn chunked_has_data_matches_the_whole_range_scan() {
        futures::executor::block_on(async {
            let scope = base_scope();
            let node = animus_env::NodeId::propose("n0").unwrap();
            let internal_rows = |e: &MemoryEngine, n: u64| {
                let scope = scope.clone();
                let node = node.clone();
                let e = e.clone();
                async move {
                    for i in 0..n {
                        let token = (i.wrapping_mul(0x9E37_79B9_7F4A_7C15))
                            .to_be_bytes()
                            .to_vec();
                        let txn_id = txn::TxnId {
                            ts: HlcTimestamp {
                                wall_ms: 1 + i,
                                logical: 0,
                            },
                            node: node.clone(),
                        };
                        let mut base = token.clone();
                        base.extend_from_slice(b"k");
                        e.merge(
                            &scope.physical(&txn::resolved_marker_key(&base)),
                            &txn::encode_resolved_marker(&txn_id),
                            i + 1,
                        )
                        .await
                        .unwrap();
                    }
                }
            };
            let e = MemoryEngine::new();
            assert!(!scope.has_data(&e).await, "empty engine");
            internal_rows(&e, 2000).await;
            assert!(!scope.has_data(&e).await, "internal rows only");
            e.merge(
                &parent_scope().with_kind(KIND_BASE + 1).physical(&[1; 9]),
                b"x",
                9_999,
            )
            .await
            .unwrap();
            assert!(
                !scope.has_data(&e).await,
                "a row of another kind is not this kind's data"
            );
            for token_byte in [0x00u8, 0x7f, 0xfe] {
                let e2 = MemoryEngine::new();
                internal_rows(&e2, 2000).await;
                let mut key = vec![token_byte; 8];
                key.extend_from_slice(b"user");
                e2.merge(&scope.physical(&key), b"v", 9_999).await.unwrap();
                assert!(
                    scope.has_data(&e2).await,
                    "user row led by {token_byte:#04x}"
                );
            }
        });
    }
}
