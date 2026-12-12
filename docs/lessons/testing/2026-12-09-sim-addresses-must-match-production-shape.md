# A sim fixture's address shape must pass the production parsers

Issue #1431: `SimCluster` addresses were bare node names (`n0`), while
`topology::parse_not_leader_refusal` requires `host:port`. Every not-leader
`leader_hint` was silently downgraded to "no hint", so no sim cell ever
exercised the hinted-retry chase, and a cell that needed it (#1271's MRSC
`revert_*`) grew a workaround instead of exposing the gap.

Lesson: when a fixture substitutes a value that production parses (addresses,
ids, versions), give it the production *shape* and adapt the fixture's own
consumer (`SimRelayClient::relay` strips the port), never the other way round.
A tolerant parser that falls back to "no hint" hides this class of gap, so pin
the behaviour with a test that asserts the parsed hint, not just the outcome
(`sim_cluster_leader_hint`).
