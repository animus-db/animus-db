# A gate judged on the metadata is not the gate the send site checks

**What.** Issue #1451 (nightly `chaos_kill`): `repair_settled_tick` decided "is `Gate::NodeCapacity` open?" from
the applied `Metadata` (`capacity_gate_open()`), but the relay it then sent through checks the node-level
`ClusterFeatures` handle at `encode_client_frame_gated`. The two are fed separately: the handle by the version
feeder on its own tick, and from the floor at process start. A node restarted by the chaos harness emitted
between the two, which is a `debug_assert!` panic in debug builds and a refused emit in release.

**Rule.** Any emit site that pre-checks a gate must pre-check it on the same `ClusterFeatures` handle the send or
propose path will consult, after `features.update(&view)` from the view it just read (the shape of
`relay_gate_verdict`, `propose_gated` and `sync_node_capacity`), and wait for the next tick when it is still
closed. Judging the gate on a different source than the one the choke point reads is a race that only shows up
after a restart.

**Test trap.** `SimRelayClient` does not run `encode_client_frame_gated`, so a SimEnv cell cannot see the panic
through the relay. Give the handle a fresh, never-fed `VersionState` (what a restarted process has) and assert
the emit site opened the handle itself; confirm the test fails without the fix.
