# Healing a partition right before killing the peers lets the cut-off replica catch up, and a probe write to a quorum-less leader moves its log

**In a lost-tail recovery test, never `heal_all()` before the kill, and re-plan after any probe write.**
The tablet force-new-configuration corpus (ADR 0077 phase 2) builds a lost tail by
partitioning the survivor from the two replicas that will die, acking writes through
the pair, then crashing the pair. Calling `SimCluster::heal_all()` between the
partition and the crash delivered enough traffic for the survivor to catch up (the
"lagging" cell lost nothing and read as vacuous); `heal_all` also restarts every
crashed node. Leave the links cut: the crashed peers make the heal pointless.

Second: a client write to a leader that lost its quorum is appended to its log and
never acked, so a "premise" probe (the tablet must refuse writes) extends the very
log the operator is about to keep, and a plan reviewed before the probe is stale
(`expect_last_log_index` correctly refuses it). Order the test as probe, then fresh
plan, then acknowledge.

Why it matters: both mistakes made a cell pass or fail for the wrong reason (a
vacuous lost tail; a spurious stale-plan refusal). Assert non-vacuity (something was
lost) in the lagging cell and snapshot "what the survivor had" before the fault.
