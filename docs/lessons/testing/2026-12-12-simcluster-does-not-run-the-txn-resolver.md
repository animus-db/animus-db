# `SimCluster` does not run the transaction resolver: a test that leaves in-doubt records must spawn it

**Found by:** the `tablet_recovery` corpus at nightly depth (seed 8040939, cell
`lagging_survivor`): `read tr0/x4 never answered`.

**Cause (proven):** the recovered survivor held a `Pending` anchor record plus its intent
(the stage was replicated, the decision sat in the lost tail). A consistent read of the key
blocks on a local `Pending` intent; only `txn_resolver_loop` ever pushes such a record. In
production `animusd` spawns that loop; `SimCluster` does not (`txn_recover` was never called
in the failing run). Seeds where the survivor happened not to hold a pending record passed,
so the gap only showed at depth K=8.

**Rule:** any `SimCluster` test whose history can leave a transaction in doubt (a crash,
partition or log rewrite between stage and decision) must drive the production passes
itself (`txn_resolver_pending_pass` / `txn_resolver_decided_pass` on a
`spawn_detached` loop, see `sim_cluster_txn_settled.rs`), and re-spawn them after a
`restart` (a restart drops the node's tasks). It was a test bug, not a mechanism defect.
Diagnose a "never answered" read by dumping the key's `FastRead` state and the group's
`pending_txns()` before suspecting the mechanism under test.
