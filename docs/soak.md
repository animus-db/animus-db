# Soak

R-01 sub-track (a) ([`docs/roadmap.md`](roadmap.md),
[ADR 0074](adr/0074-production-readiness-exit-criteria.md), criteria A-1 to A-4
in [`production-readiness.md`](production-readiness.md)): **real `animusd`
processes** (bare multi-process on loopback, no root) under a **continuous
recorded DynamoDB-wire workload** for hours or days, with the `animus-test`
oracles run over the recorded history and per-node **resource-trend
assertions** (RSS, open fds, threads, disk, WAL bytes, SSTable file count,
queue gauges must not grow monotonically).

It reuses the chaos harness (`crates/animusd/tests/chaos_support/`: cluster
processes, the DynamoDB client, the list-append workload and recorder, the
oracle wiring; see [`chaos.md`](chaos.md)) with no faults armed. The workload is
the chaos history recorder, not `animus-bench`'s generator: the bench generator
measures latency and does not yield the append-only history that
`check_cycles`/`check_durability` need. It is the same key/op mix the oracles
were validated against, with a slower default pace. Two **backends** run the same driver, epoch loop,
oracles and trend detector: bare processes (default) and an operator-managed
`AnimusCluster` on `kind` ([`scripts/soak-kind.sh`](../scripts/soak-kind.sh),
see "Operator-on-`kind` leg"; **written, never run**, kind cannot run in the
authoring sandbox).

## Run it

```sh
export CARGO_TARGET_DIR=/path/to/target   # debug build is enough
# a 15 minute leg
ANIMUS_SOAK_DURATION=15m \
  cargo test -p animusd --features soak --test soak -- --nocapture
# the exit-criterion run, on dedicated hardware (7 consecutive days)
ANIMUS_SOAK_DURATION=7d ANIMUS_SOAK_SAMPLE_SECS=60 ANIMUS_SOAK_RESTART_EVERY=12 \
  ANIMUS_SOAK_DIR=/data/soak ANIMUS_SOAK_OUT=/data/soak-out \
  cargo test -p animusd --features soak --test soak --release -- --nocapture
```

The `soak` cargo feature keeps it out of the per-push gates (plain `cargo test`
never schedules it; `clippy --all-features` still lints it).

| Knob | Default | Effect |
|---|---|---|
| `ANIMUS_SOAK_DURATION` | `10m` | total length: seconds, or `s`/`m`/`h`/`d` suffix; no epoch starts with less than half an epoch left |
| `ANIMUS_SOAK_SEED` | name hash | seed of the workload ops and the port range; printed |
| `ANIMUS_SOAK_NODES` / `_TABLETS` | 3 / 4 | cluster size (>= 3), workload-table tablets |
| `ANIMUS_SOAK_EPOCH_SECS` | 300 | length of one verification epoch (see below) |
| `ANIMUS_SOAK_SAMPLE_SECS` | 15 | resource sampling interval (use 60 for multi-day) |
| `ANIMUS_SOAK_WARMUP` | duration/4, max 6h | samples before this are ignored by the trend check |
| `ANIMUS_SOAK_PACE_MS` | `20,60` | per-client pause between ops: `base,spread` ms |
| `ANIMUS_SOAK_RESTART_EVERY` | 0 | `kill -9` + restart one node (rotating) every N epochs |
| `ANIMUS_SOAK_LOG` | node default (`info`) | the node processes' log filter, `RUST_LOG` / `tracing` `EnvFilter` syntax (e.g. `info,animusd=debug`); node logs grow faster with it, budget disk |
| `ANIMUS_SOAK_DIR` / `_OUT` | temp dir | scratch data dir parent; artifact dir parent |

## What it checks

**Epochs keep the history bounded.** A 7-day history held in memory would grow
without limit and `check_cycles` would not finish. Instead the run is cut into
epochs. Each epoch uses a fresh key range, runs the workload, stops it, reads
every key back (consistent reads through two different nodes), runs
`check_durability`, `check_convergence`, `check_cycles` (with the converged
state fed back in as reads), the eventual-read-prefix and transaction-atomicity
checks over *that epoch's* history, then drops the history. The oracles' properties
are per key and each key belongs to one epoch, so nothing is lost by cutting.
Memory is bounded by one epoch's history, and the op trace is capped at 50k lines.

**Cold data.** At every epoch end the previous epoch's keys and epoch 0's keys
are re-read and must equal what was recorded when they were verified
(`[cold-data]`): data written hours ago survives compaction, restarts and
splits unchanged. Keys two epochs old are then deleted (epoch 0 is kept as the permanent canary), so the live data set
is bounded by design (and tombstone reclamation and compaction run
continuously); any resource growth that remains is a leak, not the workload.

**Process health.** Any node exiting on its own (`[node-exit]`), a `panicked at`
line in a node log (`[node-panic]`), a restarted node that never serves again
(`[availability]`), or fewer than 50 acknowledged writes in an epoch
(`[non-vacuity]`) fails the run.

**Resource trends.** Every `ANIMUS_SOAK_SAMPLE_SECS`, per node: `VmRSS` and
`Threads` from `/proc/<pid>/status`, open fds from `/proc/<pid>/fd`, bytes under
the node's data dir (total, WAL files, count of `sst-*` files: a compaction
that falls behind shows as SSTable-count and byte growth), and the gauges
`demux_queued_frames`, `demux_queued_bytes`, `spawned_task_handles_tracked`
from `/admin/metrics` (names from `crates/animus-env/src/metrics.rs`).
`animus_test::soak::evaluate` (pure, deterministic, unit-tested on growth,
plateau, sawtooth, step-then-flat, late-onset and slow-leak series) drops the
warm-up, cuts the rest into six equal windows, reduces each to its median, and
flags **growing** when the last window is a new high above every earlier
window by more than the tolerance, or when the series climbs steadily
(first to last window above tolerance, at least 80% of steps rising, and a
least-squares slope that agrees). Tolerance is
`max(abs, rel x first-window median)` per series (the `SERIES` table in
`tests/soak.rs`). A series with too few samples is `Insufficient`: printed, not a failure,
and the run is unproven for it, so size the duration so warm-up plus six
windows of at least three samples fit.

## Operator-on-`kind` leg

`ANIMUS_SOAK_BACKEND=kind` runs the same driver against an `AnimusCluster` on a
`kind` cluster (production-readiness A-1). [`scripts/soak-kind.sh`](../scripts/soak-kind.sh)
does the whole thing: it builds the driver and (if absent) the `animusd` and
operator images from the `Dockerfile`, creates the `kind` cluster (nodes labelled
with a region/zone like `scripts/e2e-kind.sh`), `kind load`s the images, installs
the operator (**default: the `deploy/helm/animus-operator` chart, an in-cluster
`Deployment`**, `SOAK_OPERATOR=local` runs the binary on the host as
`e2e-kind.sh` does), applies a 3-node `AnimusCluster` (durable PVC per pod), waits
for it, then runs the driver. On exit it deletes the cluster (kept on failure by
default, `SOAK_KEEP_CLUSTER`).

How the driver reaches the cluster (`crates/animusd/tests/soak_support/kind.rs`,
everything through `kubectl` and the script's `KUBECONFIG`):

| Need | Bare backend | Kind backend |
|---|---|---|
| Workload and admin | loopback ports | one supervised `kubectl port-forward pod/soak-<i>` per pod (local ports `ANIMUS_SOAK_LOCAL_PORT` + 2i, +2i+1); respawned when a pod is deleted or the admin port stops answering for a minute |
| RSS, threads, fds, data/WAL bytes, SSTable count | `/proc/<pid>`, data-dir walk | one `kubectl exec <pod> -- sh -c ...` per pod and sample (animusd is PID 1; `animus_test::soak::POD_SAMPLE_SCRIPT`, parsed by the unit-tested `parse_pod_sample`); same series names, same trend detector, same tolerances |
| Queue gauges, WAL/compaction backlog | `/admin/metrics` | `/admin/metrics` through the port-forward |
| `[node-exit]` | child exited | a pod UID that changed, or a container restart count that rose, which this harness did not cause (an `OOMKilled` shows as the reason) |
| `[node-panic]` | scan of the node log file | `kubectl logs --timestamps --since-time` per pod at each epoch end and before every fault (a deleted pod's log is gone). Kubelet rotates container logs at about 10 MiB, so a panic older than that is only seen if a scan ran in time; at WARN level that is days |
| Periodic fault `ANIMUS_SOAK_RESTART_EVERY` | `kill -9` + restart one node | **force-delete one pod** (grace period 0, SIGKILL), the `StatefulSet` recreates it on the same PVC; the driver waits for a new Ready pod, then the same `[availability]` probe |
| `ANIMUS_SOAK_ROLL_EVERY` (kind only) | n/a | **rolling restart**: every pod, highest ordinal first, gracefully deleted and waited back to Ready (and its admin port answering) before the next; the operator, the `PodDisruptionBudget` and repair react as they would in production |
| Failure artifacts | node logs | per pod current and `--previous` logs, `kubectl describe pods`, events, the `AnimusCluster` yaml, and (script) the operator's log |

The faults run between epochs, after the epoch's verification, like the bare
restart: the oracles never judge an epoch that straddles a fault. The cluster
version is finalized to this build's `MAX_SUPPORTED` at bring-up
(`ANIMUS_SOAK_FINALIZE=0` skips it) so every gate is open. The in-cluster
`StatefulSet` roll driven by an image edit (`spec.image`) is **not** exercised
here; that is `E2E_UPGRADE=1` in `scripts/e2e-kind.sh` and the upgrade corpora.

| Knob | Default | Effect |
|---|---|---|
| `ANIMUS_SOAK_BACKEND` | `bare` | `bare` or `kind` (the script sets `kind`) |
| `ANIMUS_SOAK_ROLL_EVERY` | 0 (script: 12) | kind only: rolling restart of every pod every N epochs |
| `ANIMUS_SOAK_NAMESPACE` / `_CLUSTER` | `animus-soak` / `soak` | the `AnimusCluster`'s namespace and name (pods are `<name>-<i>`) |
| `ANIMUS_SOAK_LOCAL_PORT` / `_REMOTE_BASE_PORT` | 28100 / 14000 | first local port of the forwards; the CRD `basePort` (dynamo is +2, admin +3) |
| `ANIMUS_SOAK_KUBECTL` / `_FINALIZE` | `kubectl` / on | the kubectl binary; `0` leaves the cluster version alone |
| `SOAK_OUT`, `SOAK_NODES`, `SOAK_STORAGE_SIZE`, `SOAK_CLUSTER_NAME`, `SOAK_OPERATOR`, `ANIMUSD_IMAGE`, `OPERATOR_IMAGE`, `KIND_NODE_IMAGE`, `SOAK_KEEP_CLUSTER`, `SOAK_MIN_FREE_GB`, `SOAK_RELEASE` | see the header of `scripts/soak-kind.sh` | script-level knobs |

## The 7-day run on a dedicated machine (A-2, A-3)

GitHub-hosted jobs stop at 6 hours, so the exit run is a command on a machine
you control. **Prerequisites:** Linux with `docker` (daemon running, your user
may use it), `kind`, `kubectl`, `helm`, a Rust toolchain (1.96, as CI), `git`, and about 8 GB RAM and 4 cores free for the
three pods plus the driver. **Disk:** 100 GB free under `$SOAK_OUT` and under
docker's root (`docker info -f '{{.DockerRootDir}}'`); the script refuses to start
under `SOAK_MIN_FREE_GB` (default 20, raise it: `SOAK_MIN_FREE_GB=100`). The
image build is a full release compile (10 to 30 minutes, once). Disable sleep.

```sh
git clone https://github.com/animus-db/animus-db && cd animus-db
ANIMUS_SOAK_DURATION=7d ANIMUS_SOAK_SAMPLE_SECS=60 SOAK_MIN_FREE_GB=100 \
  SOAK_OUT=/data/soak-out SOAK_KEEP_CLUSTER=1 \
  nohup scripts/soak-kind.sh > /data/soak-kind.log 2>&1 &
```

(`tmux`/`screen` instead of `nohup` is fine.) The defaults inject a pod delete
every 4 epochs (20 minutes) and a rolling restart every 12 (an hour). For
the bare-process 7-day run use the command under "Run it".

**Watching it:** `tail -f /data/soak-kind.log` prints one line per epoch (`soak:
epoch N ... violations=0`), each restart and roll, and the trend verdicts at the
end. The first violation stops the run (the cluster is kept on failure).
`<out>/soak-<seed>/samples.csv` grows during the run.

**Reading the result:** exit status 0 and `soak PASSED` is a pass. Then read
`<out>/soak-<seed>/trend-summary.txt`: every line must say `Bounded`; an
`Insufficient` is an unproven series (too few samples: it should not happen at
`SAMPLE_SECS=60` over 7 days), a `Growing` is a failure (also in
`violations.txt` as `[resource-trend]`). A-2 needs zero `[durability]`,
`[cycles]`, `[convergence]` and `[cold-data]` lines; `events.txt` lists every
pod delete and roll with the time each took.

**What to send back:** the whole `<out>/soak-<seed>/` directory (tar it; it holds
`soak-run.log`, `samples.csv`, `trend-summary.txt`, `events.txt`, `cluster-final.txt`,
`operator.log`, and on a failure `violations.txt`, `history.json`, `op-trace.txt`,
per-pod logs, `pods-describe.txt`, `k8s-events.txt`), plus `uname -a`, CPU count,
RAM, `docker version`, `kind version`, `kubectl version`, the git commit, and the
exact command. Samples for a 7-day run are a few tens of MB. If the run died
for a reason that is not a violation (the script failed during setup, docker
ran out of disk, the host rebooted), say so: that is a harness finding, not a
soak result. Do not retry-until-green; a violation is a finding to triage.

## What only a first run can prove

The kind leg has compiled but never run. Expect to find and fix, in roughly
this order: image build/`kind load` and Helm chart install problems (the charts
have never been installed by CI either), a pod the operator does not make Ready
before `readyReplicas` (script timeout 600 s), `kubectl exec` having no
`find`/`ls` in the runtime image (then the data/WAL/SSTable series are missing
and `trend-summary.txt` shows them `Insufficient`), port-forward stalls under
sustained load or at pod deletion (the supervisor's one-minute health probe is
untested), forced pod deletion racing the StatefulSet controller, and whether the
`kind` node's disk (local-path PVCs) and docker's own growth are bounded over
days. Whether the soak's tolerances (set from bare runs) suit pods is also unknown: a first kind
run may flag a series a bare run does not, since the pods run with the operator's own
log filter and quiesce settings. Treat a first-run trend flag as a calibration question
before it is a leak claim; compare against the bare leg on the same commit.

## Artifacts

`<out>/soak-<seed>/`: `samples.csv` (always: `secs,node,series,value`),
`trend-summary.txt`, `events.txt`; on failure also `history.json` (the failing
epoch's history, `animus_test::export` format), `op-trace.txt`, `violations.txt`
and each node's log; on a `[final-read]` failure also `diag-final-read.txt` and
`diag-n<i>-<endpoint>.txt` (see "When it fails").

## CI and the 7-day run

`.github/workflows/soak.yml` runs two short legs weekly and on demand: the
bare-process leg (`soak`) and the operator-on-`kind` leg (`soak-kind`,
`scripts/soak-kind.sh`; default 45 minutes each, up to 5h via
`workflow_dispatch` inputs `duration` and `kind_duration`). The `kind` leg
uploads its results directory always, the bare leg on failure. GitHub-hosted
runners cap a job at 6h, so the 7-day exit run is the documented command for
dedicated hardware in "The 7-day run on a dedicated machine", not a CI job. It is not a required
check: a red run is a finding to triage, never to retry or quarantine.

## When it fails

Keep the artifact directory. A `[durability]`/`[cycles]`/`[cold-data]` violation
is a correctness finding: replay-minimize it against the sim corpora (ADR 0074
section 1). A `[resource-trend]` line names the node, series and rule; compare
`samples.csv` against the node log and `/admin` state before concluding leak vs.
a legitimate step. Do not widen a tolerance without a documented reason.

**`[final-read]` is an availability finding, not data loss.** A consistent
final read that no retry within 60s could complete through one node (a 503,
`NoLeader`, a stuck forwarded read) fails the run, but the key is never treated
as empty. If the other node's read answered, its state feeds the value oracles
(`[durability]`, `[cycles]`, atomicity, eventual-prefix) and the `[final-read]`
line says so; `[convergence]` compares only keys both nodes answered. If neither
answered, the key is excluded from the value oracles and the `[final-read]` line
says `inconclusive`: nothing about that key's data is known, so read it by hand
(keep the cluster, or re-run with the same seed). A `[cold-data]` re-read that
fails is reported the same way, not as a change.

Before the cluster stops, a `[final-read]` failure writes
`diag-final-read.txt` (each failed key, and the tablet the error names, when it
names one; the key-to-tablet map is in `diag-n<i>-status.txt`) and, per node,
`diag-n<i>-<endpoint>.txt` for `status` (tablet map), `raft` (control plane),
`raftkv` (per-tablet Raft role, term, leader, applied index), `txns` (pending
and undecided transactions per tablet, `PendingTxnView`), `metrics`, `health`
and `roll-health`. Compare leadership and the pending transactions on the
failing tablet across nodes. Re-run with `ANIMUS_SOAK_LOG` raised (e.g.
`info,animusd=debug`) when the WARN-level node logs cannot show the leader state.

## Not done

A verified run of the operator-on-`kind` leg (written, compiled, never run);
a roll driven by a `spec.image` edit inside the soak; running faults
concurrently with the soak (chaos owns faults; `ANIMUS_SOAK_RESTART_EVERY` and
`_ROLL_EVERY` only add faults between epochs); the 7-day run itself; node log
rotation on the bare backend (logs grow with the run; budget disk).

## Restart-rotation throughput decay (fixed 2026-10-23)

Before this fix `ProdEnv::now()` was process uptime, and a soak with
`ANIMUS_SOAK_RESTART_EVERY` set lost roughly half its acked-write throughput
(and more over hours) once every node had restarted once, because the HLC wall
froze. A no-restart control stayed flat. If throughput decays with restart
count again, compare `storage_tombstones_reclaimed`, `storage_sstable_block_reads`
and `cp_snapshot_ships` per request, early vs late.
