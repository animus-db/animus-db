# A regression cell pinned to an engine default loses its bite when the default moves

**Context.** Closing B-3 for chaos Finding 1 (an aborted txn lost an acked write
because the abort read MVCC history that LSM compaction had GC'd). The fix's
cells (`txn_abort_restore_history`, the `animus-test` `lsm_compaction_*` tier)
relied on `LsmOptions::default()` for "the production GC grace", which was 1 ms
of HLC when they were written. Issue #1206 later made the default grace 5 s.

**What happened.** With the fix reverted locally the cells stayed green: their
bursts and windows (hundreds of ms to a few seconds) no longer outlasted the
grace, so compaction never dropped the version below the intent. Nobody noticed
because nothing re-checked red-before.

**Rule.** A cell whose oracle depends on an engine knob (GC grace, flush
threshold, timeouts) either sets the knob explicitly or derives its workload
length from it, and states why. When closing a "converted to a cell" criterion,
re-run the cell with the fix reverted; green-with-fix-reverted means the cell is
decoration. Changing a default that tests inherit should trigger the same check.
