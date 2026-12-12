# Bump the exported metric before the counter a poller waits on

**Context.** `ProdEnv::spawn_counted` counted a spawned task's panic by bumping
the `SeqCst` counter `task_panics` (what `spawned_task_panics()` reads, and what
tests poll), and then the exported `Metric::SpawnedTaskPanics`. A test that
waited for the counter and then asserted the metric read 0 for the metric: it
observed the count in the few instructions between the two writes. This failed
once in the merge queue (2026-12-12, `animus-env`
`prod::tests::critical_task_panic_is_counted_separately_and_exported`) and did
not reproduce in 600 local runs under load.

**Rule.** When several writes publish one event and a reader waits on one of
them, make that one the **last** write, and make it a release (or `SeqCst`)
operation. The reader's acquire load of it then sees every earlier write,
including `Relaxed` metric increments. The same applies to a pair of counters
where one is a subset of the other: bump the subset first.

**Why not a sleep or a second poll in the test.** The test was right: a
dashboard or alert that reads the metric after the counter moved has the same
race. The fix is the write order, not the reader.
