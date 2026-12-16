# AnimusDB observability kit

Prometheus alert and recording rules, a Grafana dashboard and the SLO
definitions for an AnimusDB cluster (production-readiness sub-track R-01 (f);
exit criteria F-2 to F-5). Everything here is checked against the metrics the
code really exports: see [The metrics-exist check](#the-metrics-exist-check).

| File | What it is |
|------|------------|
| `animus-alerts.yml` | 10 recording rules plus 34 alert rules. Every alert has a `runbook_url`. `promtool check rules` passes. |
| `animus-dashboard.json` | Grafana 10+ dashboard (import it, pick the Prometheus datasource). |

## How animusd exposes metrics

* **Scrape path:** `GET /metrics` on the node's **DynamoDB listener** (the
  `dynamo` port, ADR 0015), plain text, `name value` per line, no `HELP`/`TYPE`
  lines and no labels (Prometheus ingests them as untyped) for the counters
  and gauges. The one exception is the request-latency histogram family
  `dynamo_request_duration_seconds` (below), which is typed and labelled. It is served ahead of
  the SigV4 gate, so no credentials are needed. With TLS on (ADR 0064, server-only
  on `dynamo`) scrape over `https` with the cluster CA.
* **`/admin/metrics` is not a Prometheus endpoint.** It is the admin API's JSON
  view of the same counters (plus `is_leader`, per-tablet rates), used by the
  dashboard/CLI. Prometheus must scrape `/metrics`.
* **Request-latency histogram** (ADR 0015's histogram amendment):
  `dynamo_request_duration_seconds_bucket{op_class,status,le}`, `_sum`
  (seconds) and `_count`, with `# TYPE ... histogram`. It is recorded on the
  node that serves the request, from the request decoded to the response
  produced, timed through `env.now()`. It does not include the network, the
  TLS handshake, SigV4 verification or the in-flight admission refusal (a
  request refused there never reaches the timer). Labels are closed sets:
  `op_class` is one of `read_eventual` (`GetItem` default), `read_consistent`
  (`GetItem` with `ConsistentRead: true`), `write` (`PutItem`, `UpdateItem`,
  `DeleteItem`), `query_scan`, `batch` (`BatchGetItem`, `BatchWriteItem`,
  `BatchExecuteStatement`), `transaction` (`TransactWriteItems`,
  `TransactGetItems`, `ExecuteTransaction`) and `other` (DDL, catalog and
  admin operations, PartiQL `ExecuteStatement`, Streams, backups, and an
  undecodable request); `status` is `ok` (HTTP 200), `throttled`
  (`ProvisionedThroughputExceededException`, `ThrottlingException`,
  `RequestLimitExceeded`) or `error` (anything else; Streams requests only
  distinguish 200 from non-200). Buckets (`le`, seconds): 0.0005, 0.001,
  0.0025, 0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10, `+Inf`.
  All 21 `(op_class, status)` series are always exposed, 17 lines each. A
  latency SLI must select `status="ok"`. Quantiles from `histogram_quantile`
  are linear estimates inside a bucket; a value above 10 s reads as 10 s.
  `GET /admin/metrics` carries the same data as `request_latency` (series
  with at least one request, cumulative buckets, p50/p95/p99 estimates).
* **Names have no namespace prefix** (`cp_commits`, not `animus_cp_commits`).
  They come from the closed `Metric` enum in `crates/animus-env/src/metrics.rs`;
  every name is always present (value `0` until recorded). Recording rules we
  define use the `animus:` prefix to stay distinguishable.
* **Per node, summed across the node's role sinks.** Counters reset on restart,
  so use `rate()`/`increase()`. Several "counters" are level gauges
  (`cp_groups_quiesced`, `cp_groups_refused_as_voter`, `stream_*_backlog*`,
  `stream_hot_bytes`, `change_log_trim_blocked`, `demux_queued_*`,
  `spawned_task_handles_tracked`, `control_is_leader`); the enum docs say which.

Minimal scrape config (Kubernetes pods created by the operator; adjust the port
to `base_port + 2`, the `dynamo` offset):

```yaml
scrape_configs:
  - job_name: animusd
    metrics_path: /metrics
    kubernetes_sd_configs: [{role: pod}]
    relabel_configs:
      - source_labels: [__meta_kubernetes_pod_label_app_kubernetes_io_name]
        regex: animusdb
        action: keep
      - source_labels: [__meta_kubernetes_pod_container_port_name]
        regex: dynamo
        action: keep
```

Load the rules with `rule_files: [animus-alerts.yml]`. The kubelet PVC and
cert-manager alerts need those exporters' metrics and are the only rules that
use non-animusd metrics.

## SLOs

Scope: the client-facing DynamoDB wire. SLO window is 30 days.

### Availability

* **SLI:** `1 - animus:dynamo_request_errors:ratio_*`, where the ratio is
  `dynamo_responses_5xx / dynamo_requests_total` (recording rules in
  `animus-alerts.yml`). A request counts as bad only if the server answered
  5xx (`InternalServerError`, `ServiceUnavailable`). Throttles
  (`ProvisionedThroughputExceededException`) and validation or auth errors
  are 4xx: they are the contract working and do not burn the budget.
* **Objective:** 99.9% good over 30 days, for every op class below. (The availability
  counters `dynamo_requests_total` and `dynamo_responses_5xx` have no op label;
  per-op-class availability can be derived from the latency histogram's
  `_count{status="error"}`, which includes 4xx, so it is not the same SLI. Until
  a per-class 5xx counter exists one availability objective covers all
  classes; see gap 2.)
* **Alerts:** multiwindow burn rate: `AnimusErrorBudgetFastBurn` (14.4x over
  1h and 5m, page) and `AnimusErrorBudgetSlowBurn` (6x over 6h, ticket), plus
  the plain `AnimusHighServerErrorRate` (>1% for 5m).
* **Supporting SLIs for the strongly-consistent paths:**
  `animus:linearizable_read_barrier_failures:ratio_rate5m` (ConsistentRead
  barrier timeouts) and `animus:write_proposals_not_leader:ratio_rate5m`.

### Latency (p99 per op class)

| Op class (`op_class`) | Examples | p99 target | Status |
|----------|----------|-----------|--------|
| Point read, eventually consistent (`read_eventual`) | `GetItem` default | provisional, pending B-01 numbers | Measurable, no target |
| Point read, linearizable (`read_consistent`) | `GetItem` with `ConsistentRead: true` | provisional, pending B-01 numbers | Measurable, no target |
| Single-item write (`write`) | `PutItem`, `UpdateItem`, `DeleteItem` | provisional, pending B-01 numbers | Measurable, no target |
| Query / Scan page (`query_scan`) | `Query`, `Scan` | provisional, pending B-01 numbers | Measurable, no target |
| Batch (`batch`) | `BatchGetItem`, `BatchWriteItem` | provisional, pending B-01 numbers | Measurable, no target |
| Transactions (`transaction`) | `TransactWriteItems`, `TransactGetItems` | provisional, pending B-01 numbers | Measurable, no target |

Every latency target is **provisional pending B-01 numbers**: no benchmark
baseline exists to anchor a number honestly, and none is invented here. The
SLO itself (a number per class) is therefore **not yet defined**, which is why
criterion F-2 stays Pending-dependency; what changed is that the SLI is now
measurable. The recording rules `animus:dynamo_request_duration_seconds:p99_rate5m`
(and `p99_rate1h`, `p50_rate5m`), labelled `op_class` and `status`, give the p99
per class (select `status="ok"`); the dashboard has a latency row. The alert
`AnimusLatencyP99AboveTarget` ships **without target values**: it compares
the p99 with `animus:slo_latency_p99_target_seconds{op_class=...}`, a series
the operator defines once a target exists (a recording rule such as
`record: animus:slo_latency_p99_target_seconds`, `expr: vector(0.05)`,
`labels: {op_class: write}`; the 0.05 is an illustration, not a recommendation),
and with no such series it never fires. When B-01 publishes numbers, put them
in this table and ship the target rules.

## Alerts and signals

| Concern | Alert(s) | Metric(s) |
|---------|----------|-----------|
| Node down / scrape absent | `AnimusNodeDown`, `AnimusScrapeAbsent` | `up` |
| Control plane leaderless or quorum at risk | `AnimusControlPlaneLeaderless`, `AnimusQuorumToleranceExhausted`, `AnimusControlPlaneElectionChurn`, `AnimusControlPlaneMultipleLeaders`, `AnimusMemberDeclaredDown` | `control_is_leader`, `control_elections_started`, `control_failure_detector_down`, `up` |
| Tablet group leaderless | `AnimusTabletGroupLeaderless`, `AnimusWritesBouncingOffNonLeaders`, `AnimusLinearizableReadsTimingOut` | `cp_route_fanout_exhausted`, `cp_proposals_rejected_not_leader`, `cp_read_barriers_timed_out` |
| Under-replicated / data at risk | `AnimusReplicaRefusedAsVoter`, `AnimusEngineOpenFailed`, `AnimusEngineRebuildFailed`, `AnimusReplicaNeedsSnapshotRepeated`, `AnimusStreamRepairBacklog` | `cp_groups_refused_as_voter`, `cp_engine_*`, `stream_repair_backlog` |
| Latency | `AnimusLatencyP99AboveTarget` (fires only once an operator defines a target) | `dynamo_request_duration_seconds_bucket` |
| 5xx / ServiceUnavailable | `AnimusHighServerErrorRate`, burn-rate alerts | `dynamo_responses_5xx`, `dynamo_requests_total` |
| Throttling | `AnimusThrottlingHigh` | `throttled_reads`, `throttled_writes` |
| Backlog | `AnimusStreamSealBacklog`, `AnimusStreamSealFailures`, `AnimusChangeLogTrimBlocked`, `AnimusTxnRecoveryStuck` | `stream_seal_backlog_ms`, `change_log_trim_blocked`, `cp_txn_*` |
| Disk | `AnimusDataVolumeFillingUp`, `AnimusDataVolumeAlmostFull` | kubelet `kubelet_volume_stats_*` (third party) |
| Cert expiry | `AnimusTlsCertificateExpiringSoon` | cert-manager (third party) |

### Gaps: signals with no animusd metric today

These are deliberately not faked with invented names. Each needs a metric
added through the `animus-env` seam.

1. **Latency histograms** (per op class): **closed** (ADR 0015 histogram
   amendment). Remaining limits: the timer starts when the request is
   decoded, so queueing before that (accept, TLS, the in-flight admission
   refusal, SigV4) is not in it; the buckets are fixed (0.5 ms to 10 s); and
   there is no client-side or end-to-end view, so a blackbox probe is still
   the check for the network path.
2. **Per-op-class 5xx counters** (`op` label). `dynamo_requests_total` and
   `dynamo_responses_5xx` are aggregate over all ops. The latency histogram's
   `_count` is per op class and status (`ok`, `throttled`, `error`), which
   gives per-class request rates and an error-or-throttle share, but `error`
   mixes 4xx client errors with 5xx, so it does not replace a per-class 5xx
   counter.
3. **Per-tablet replica health:** number of leaderless, under-replicated or
   quorum-lost tablet groups, and per-group replica counts. Leaderless is
   approximated by `cp_route_fanout_exhausted`, under-replicated by
   `cp_groups_refused_as_voter` and the engine-loss counters. `/admin/raftkv`
   has the per-group truth but it is JSON, not scrapable. A control-plane
   `Metadata`-derived gauge (tablets with fewer Active replicas than policy RF)
   is the right fix.
4. **WAL and compaction backlog:** no level for pending compaction bytes, L0
   file count, WAL bytes outstanding or memtable pressure. Only activity
   counters exist (`storage_flushes`, `storage_compactions`,
   `storage_wal_segment_rotations`).
5. **Disk usage from the node itself:** animusd exports none; the disk alerts
   rely on kubelet or node_exporter.
6. **Certificate expiry:** animusd exports no `not_after` for its own TLS
   material; the alert relies on cert-manager and cannot see a manually
   provisioned `Secret`.
7. **Request-path saturation:** no in-flight request gauge or queue depth for
   the client listener.
8. **Metric typing and prefix:** no `HELP`/`TYPE` on the counters and gauges
   (only the latency histogram is typed) and no `animus_` namespace,
   so Prometheus treats those as untyped, and the names can collide with
   other exporters in a shared Prometheus.

## Runbook pages

Every alert links to `docs/runbook/<page>.md` (sub-track (e) writes them).
Planned pages: `node-down`, `quorum-risk`, `control-plane-leader`,
`tablet-leaderless`, `replica-health`, `engine-recovery`, `txn-recovery`,
`errors-5xx`, `throttling`, `auth`, `network`, `stream-backlog`, `disk-space`,
`cert-expiry`.

## The metrics-exist check

`crates/animusd/src/sim_cluster_admin.rs::metric_references_exist_in_exposition`
(runs in the `animusd --lib` nextest tier on every push) boots a `SimCluster`,
renders the real `ClientCtx::metrics_text()` exposition (the string `GET
/metrics` serves) and `/admin/metrics`, asserts they and `Metric::ALL` agree,
then scans `docs/`, `website/`, `deploy/helm/`, `deploy/operator/` and this directory
(the Helm charts and operator manifests reference no metric today; they are scanned so a
future reference is checked, as prose):

* In this directory (strict) every identifier whose first `_` segment is a
  metric family prefix must be an exposed metric. Recording rules contain `:`
  and are skipped.
* The histogram family `dynamo_request_duration_seconds` is expected with its
  `_bucket`, `_sum` and `_count` series (labels stripped, `# HELP`/`# TYPE`
  lines skipped), and `/admin/metrics` must carry a `request_latency` array.
* In `docs/` and `website/` a backticked or `<code>` identifier with a family
  prefix, on a line that mentions metric/counter/gauge/Prometheus/scrape or in
  the first cell of a `Metric` table, must be exposed, or be listed with a
  reason in the test's `NOT_A_METRIC` allowlist.

Renaming or removing a metric therefore fails CI until every reference follows.
