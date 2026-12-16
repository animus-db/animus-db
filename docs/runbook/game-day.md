# Game-day drill checklist (kind)

**STATUS: AUTOMATED, FIRST RUN PENDING.** Drills 1-6, 10 and 11 are now automated by `scripts/drill-kind.sh` (job `drills-kind`, `.github/workflows/drills-kind.yml`, nightly and `workflow_dispatch`); see "Automation status" below. "Executed" becomes true once the first scheduled run is green and its record is entered in the table at the bottom. Until then:

**NOT EXECUTED.** This checklist was written in a sandbox that cannot run `kind`
(no `CAP_SYS_RESOURCE`, see `crates/animus-operator/CLAUDE.md`'s e2e section). No item
below has been run on `kind`. **Executing it once is an outstanding criterion (E-9)**, and
every "expected" result is a prediction from code, not an observation. Record the first
execution (date, commit, image digest, result per item, deviations) at the bottom of this
page and file a bug for every deviation.

Conventions are in [README.md](README.md). Each drill points at the page whose procedure it
tests.

## Substrate

`scripts/e2e-kind.sh` is the supported way to get a `kind` cluster running the operator and
a 3-node `AnimusCluster` (`name: e2e`, namespace `animus-e2e`, `nodes: 3`, `controlNodes: 3`,
base port 14000, so admin `14003`, DynamoDB `14002`):

```sh
docker build -t animusd:e2e .
E2E_KEEP_CLUSTER=1 E2E_TLS=1 E2E_ENCRYPTION=1 scripts/e2e-kind.sh      # optional legs: E2E_TLS, E2E_S3, E2E_ENCRYPTION, E2E_WEBHOOK; needs docker, kind, kubectl, curl, jq
```

**The script tears its cluster down on exit by default.** Set `E2E_KEEP_CLUSTER=1` to keep it:
the kind cluster and the `AnimusCluster` stay up (the final delete-and-GC phase is skipped, on
a failed run too), the port-forwards and the out-of-cluster operator are stopped, and the exit
log prints the `KUBECONFIG` to export and the `kind delete cluster --name animus-e2e` command.
Restart the operator before a drill step that needs reconciliation (`KUBECONFIG=<workdir>/kubeconfig
cargo run -p animus-operator -- run`, or apply `deploy/operator/{rbac,deployment}.yaml`).
Not run in the sandbox (no `kind`); `bash -n` only. Reach pods with
`kubectl port-forward pod/e2e-<n> 18101:14003 18100:14002` (the script does this itself).

Use a larger shape for the drills that need it: `nodes: 5`, `controlNodes: 3`, so that data-only
ordinals 3 and 4 exist.

## Preflight (every drill)

- [ ] `GET /admin/health` 200 on all pods, all members `Active`, dashboard `healthy`.
- [ ] A test table with 10k+ items and a GSI, PITR enabled, and a loop writing and
      reading with `ConsistentRead: true`, recording every error and any lost acknowledged
      write (the oracle: every acked write must be readable afterwards).
- [ ] Alerts loaded if the observability PR is deployed; note which fire.

## Drills

| # | Drill | Do | Expect (prediction) | Page |
|---|---|---|---|---|
| 1 | Kill a data pod | `kubectl delete pod e2e-3` | pod returns with its PVC; no acked write lost; a brief 5xx burst; if back within about 5.5 s no data movement, else replicas re-planned; `AnimusMemberDeclaredDown` fires | [node-down.md](node-down.md) |
| 2 | Kill the control leader's pod | find leader via `/admin/raft`, delete the pod | new leader within seconds; DDL (`CreateTable`) works after; no data loss | [control-plane-leader.md](control-plane-leader.md) |
| 3 | Lose control quorum | delete 2 of 3 voter pods and hold them down (cordon their node or scale the node pool) | `/admin/health` 503 after 3 election timeouts but `/admin/ready` stays 200 and pods stay `Ready`, so the client Service keeps its endpoints (issue #1274; the earlier "all pods NotReady" prediction was stale); DDL refused; recover by bringing the pods back | [control-plane-quorum-loss.md](control-plane-quorum-loss.md) |
| 4 | Lose a volume | delete pod `e2e-4` and its PVC | follow the Kubernetes section; confirm the replacement rejoins and the tablet statuses return to `healthy` | [node-replace.md](node-replace.md) |
| 5 | Lose a control voter's volume | as 4 on `e2e-2` | verify the operator re-adds the voter by itself; check #667 behaviour | [node-replace.md](node-replace.md) |
| 6 | Scale down | `kubectl patch animuscluster e2e --type merge -p '{"spec":{"nodes":4}}'` | scale-down drains highest ordinal first on the control leader (issue #1177 fixed the old 409 defect): expect the pod gone and its member `absent`, no `DrainFailed` | [node-decommission.md](node-decommission.md) |
| 7 | Network partition | `NetworkPolicy` or `tc netem` isolating one pod, then two | minority side: no leadership, majority continues; heal and compare `commit_index` | [tablet-unavailable.md](tablet-unavailable.md) |
| 8 | Disk full | fill a pod's data volume (`dd` into a temp file on the same filesystem under `/var/lib/animus`) | expected (WAL path, sim-proven only): 503 `StorageFull` on writes, `storage_full` on `/admin/health`, self-recovery after freeing space with no restart; **unknown** for the LSM engine. Record the log, client errors and recovery | [disk-full.md](disk-full.md) |
| 9 | Slow disk / CPU pressure | cgroup limits or a throttled device (`IOChaos` if installed) | elections stay stable? record churn alert and tail latency | [overload-and-throttling.md](overload-and-throttling.md) |
| 10 | Overload | drive writes above a table's provisioned throughput | 400 `ProvisionedThroughputExceededException`, `throttled_writes` rising; no node instability; record behaviour with no throttle configured and saturating load (no admission control exists) | [overload-and-throttling.md](overload-and-throttling.md) |
| 11 | Backup and restore | the drill in the page, with `E2E_S3=1` (RustFS) | restore equals the backup point; PITR `Latest` lag measured | [backup-restore-pitr.md](backup-restore-pitr.md) |
| 12 | Cert rotation | with `E2E_TLS=1`: reissue the `<name>-tls` Certificate, then pod-by-pod restart | no handshake-refused growth; old cert gone from `openssl s_client` | [cert-rotation.md](cert-rotation.md) |
| 13 | Encryption key | `E2E_ENCRYPTION=1`; change the Secret content and restart one pod | pod refuses to start with the named wrong-key error; restore the key | [encryption-key-rotation.md](encryption-key-rotation.md) |
| 14 | Whole-cluster upgrade | recreate the `AnimusCluster` with a new image | data intact, as in the page; confirm that editing `spec.image` in place produces the mixed-version roll we say not to do (do it only on a throwaway cluster) | [upgrade.md](upgrade.md) |

After each drill: the preflight checks again, the write/read oracle reports no lost
acknowledged write, and any alert that should have fired did (and linked to the right page).

## Automation status

`scripts/drill-kind.sh` installs the operator and the cluster with the Helm charts, runs each
drill as an independent leg and prints a result table (`drill-results.{tsv,json,md}`, per-pod
logs and diagnostics are uploaded as the `drill-report` artifact). Legs, selectable with
`DRILL_LEGS`:

| Drill | Leg | Asserts |
|---|---|---|
| 1 | `kill-data-pod` | pod back Ready on its PVC, oracle: no lost acked write, 0 stalls |
| 2 | `kill-control-leader` | new leader, `CreateTable`/`DeleteTable` work, no loss |
| 3 | `quorum-loss` | `/admin/health` 503, `/admin/ready` 200, pods stay Ready, DDL refused; uncordon: voters return, orders checksum unchanged |
| 4 | `lose-data-volume` | node-replace.md K sequence (drain, remove, delete PVC and pod), member rejoins `Active` |
| 5 | `lose-control-voter-volume` | control-remove, delete PVC and pod, the operator re-adds the voter (#667 check) |
| 6 | `scale-down` | `nodes` 5 to 4: pod gone, member `absent`, no `DrainFailed` |
| 10 | `overload` | `ProvisionedThroughputExceededException` seen, no other error class, writes recover |
| 11 | `backup-restore`, `pitr`, `disaster-rebuild` | see backup-restore-pitr.md |
| E-2 | `recover-control` | see control-plane-quorum-loss.md |

After every leg: all pods Ready, `/admin/health` 200 everywhere, every member `Active`, the
write/read oracle reports no lost acknowledged write, and the 10k-item `orders` table equals its
baseline checksum.

**Stay manual**, and why: 7 network partition (needs a CNI that enforces `NetworkPolicy` per pod
or `tc netem`, neither is guaranteed on the `kind` node image); 8 disk full (the `local-path`
volumes are not size-enforced, so filling one fills the runner's disk; the real-filesystem form is
`chaos_disk_full`); 9 slow disk / CPU pressure (needs `IOChaos` or cgroup throttling); 12 cert
rotation and 13 encryption key (need the cert-manager / key-Secret substrate of
`E2E_TLS`/`E2E_ENCRYPTION`; scriptable, not yet done); 14 whole-cluster upgrade (the rolling form is
`upgrade-kind-nightly`; the recreate form is not scripted); the preflight alert checks (no
alerting stack in the cluster); and every "record the behaviour" judgement (alert text, tail
latency, whether a prediction deserves a bug).

## Execution record

| Date | Commit / image | Operator | Drills run | Result and deviations |
|---|---|---|---|---|
| (never executed) | | | | |

## Related, executed on a dev cluster (not kind) on 2026-10-04

The author ran, against a local `animusd --cluster-control 1 --cluster-data 2 --ephemeral`
(one process, in-memory engines): the backup, restore and PITR sequence
([backup-restore-pitr.md](backup-restore-pitr.md)), the throttle check
([overload-and-throttling.md](overload-and-throttling.md)), drain and remove of a data node
and the refusal paths ([node-decommission.md](node-decommission.md)), and the admin-port
`animus` CLI failure noted in [node-replace.md](node-replace.md). This does not satisfy E-9.
