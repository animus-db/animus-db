# Latency

Alert entry point (rules in `deploy/observability/animus-alerts.yml`, R-01(f)). Conventions (`<admin-addr>`, `GET /metrics` on the DynamoDB port) are in [README.md](README.md).

Alert: `AnimusLatencyP99AboveTarget` (the 5m p99 of one `op_class`, `status="ok"`, above the target an operator defined in `animus:slo_latency_p99_target_seconds`, for 10m). No target ships with AnimusDB: every p99 target is provisional pending B-01 numbers, so the alert only exists in effect once you define one.

The source is the server-side histogram `dynamo_request_duration_seconds{op_class,status}` on `GET /metrics`, measured on the node from request decoded to response produced (it excludes the network, TLS handshake, SigV4 verification and the in-flight admission refusal). Classes: `read_eventual`, `read_consistent`, `write`, `query_scan`, `batch`, `transaction`, `other`. The same data per series, with p50/p95/p99 estimates, is the `request_latency` array of `GET /admin/metrics`.

First checks:

1. Is it one op class or all? `read_consistent` and `write` and `transaction` go through the tablet Raft leader (fsync plus a quorum round trip); `read_eventual` does not. A slow `write` with a healthy `read_eventual` points at the write path (disk fsync latency, a leader election in progress, a follower lagging).
2. Is it one node? Break the recording rule down by `instance` (`histogram_quantile(0.99, sum by (le, instance, op_class) (rate(dynamo_request_duration_seconds_bucket{status="ok"}[5m])))`).
3. Load or throttling: `throttled_reads`/`throttled_writes`, [overload-and-throttling.md](overload-and-throttling.md); leaderless or moving groups: [tablet-unavailable.md](tablet-unavailable.md); `cp_read_barriers_timed_out` for consistent reads.
4. Storage: `storage_compactions`, `storage_flushes`, the L0 write-stall counters (ADR 0081), and the node's disk latency.

Caveat: `histogram_quantile` interpolates linearly inside a fixed bucket (0.5 ms to 10 s), so the estimate is only as fine as the bucket, and a p99 beyond 10 s reads as 10 s.

## Maturity

Derived from the histogram implementation and its SimCluster tests (the request lands in the right class); not exercised against a real incident, and the alert has never run against a real target.
