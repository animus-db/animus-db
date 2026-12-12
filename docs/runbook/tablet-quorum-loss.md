# A tablet group lost its majority permanently

One tablet (a Raft group of RF replicas) cannot commit because a majority of its
voters is permanently gone. Conventions are in [README.md](README.md); how to
recognise the state is [tablet-unavailable.md](tablet-unavailable.md)
(`quorum-lost`). The control plane must still have its own majority; if it does
not, start with [control-plane-quorum-loss.md](control-plane-quorum-loss.md).

**This discards data.** The recovery (ADR 0077 phase 2) makes one surviving
replica the group's sole voter. It keeps everything in that replica's log,
**including entries it never saw committed** (they become committed), and loses
any write the old group acknowledged that this replica never received. Restoring
from backup or PITR ([backup-restore-pitr.md](backup-restore-pitr.md)) loses
data too, so decide which loss you prefer. Exhaust the returnable cases first:
if the missing nodes can come back with their disks, bring them back
([node-down.md](node-down.md)); the group then recovers with no loss.

## Before you start

1. **Confirm the majority is really gone.** `GET /admin/raftkv` on every node that
   hosts the tablet shows no leader and the missing nodes' replicas absent; the
   control plane lists the missing nodes as `Down`. The tool refuses a group whose
   recorded voters still have a live majority per the failure detector.
2. **Quiesce multi-item transactions** that touch the table if you can
   (`TransactWriteItems`). A transaction acknowledged with its half on this tablet
   inside the lost tail stays committed on the healthy tablets and is gone here: it
   becomes partial. Single-item writes and transactions inside the survivor's log
   are unaffected. `in_doubt_txns` in the plan lists the transactions still
   undecided on the survivor; the background resolver decides each by asking its
   coordinator (an absent record aborts).
3. **Stop client writes to the table** if you can. A quorum-less leader keeps
   appending client writes it can never commit; they extend the log you are about to
   keep, and move the plan under you (the run then refuses with a re-plan message).

## Procedure

1. **Pick the survivor with the highest log.** For each node that still hosts a
   replica, run the plan (no acknowledgement, nothing is written; it needs no
   downtime, the group keeps its state):
   ```sh
   animus admin tablet-force-new-config <node-admin-addr> <tablet>
   ```
   Compare `plan.last_log_index` and `commit_index`; prefer the highest. The plan
   also names the recorded voters and how many tail entries have unknown commit
   status.
2. **Run it for real on that node only**, passing the index you reviewed:
   ```sh
   animus admin tablet-force-new-config <survivor-admin-addr> <tablet> \
       --expect-last-log-index <last_log_index> --acknowledge-data-loss
   ```
   The node stops only that tablet's group (every other group on it keeps serving),
   backs the WAL up as `<wal>.pre-force-new-config.<term>` (for the shared WAL this
   is a copy of the **whole** file, which also holds other tablets' records; delete
   it once the group is healthy), appends a term bump and a configuration naming
   only this node, and re-hosts the group. It then commits `CasTabletReplicas` on the
   control plane. A `409` is a refusal and nothing was written (live majority, stale
   plan, not a replica here); re-plan and retry. A `202` means the WAL was rewritten
   but the control-plane step did not commit; re-send the same request (safe).
3. **Wipe the other replicas' data** before those nodes run the tablet again. The
   control plane no longer lists them, so a returning node releases its old replica,
   and its stale term is fenced, but do not rely on the fence: only a wiped replica
   may be re-admitted.
4. **Watch it re-grow.** The group serves immediately as a one-voter group; the
   normal repair adds learners and promotes them until the replica count reaches the
   policy (`/admin/raftkv`: `voters`, `commit_index`). Until then one more failure
   loses it again.
5. **Reconcile the lost tail.** Writes acknowledged after the survivor's last
   received entry are gone. The plan's `last_log_index` and your client logs bound
   the window. Check the transactions you quiesced or logged for partial ones.

## Kubernetes

Run the plan and the acknowledged request against the surviving pod's admin port
(`kubectl port-forward`). Delete the lost replicas' PVCs (or let the operator
replace the pods on fresh volumes) before they host the tablet again.

## Maturity

Proven in simulation only: the `sim_cluster_tablet_recovery` corpus (six
`LsmEngine` nodes, the real admin route, a lagging and a caught-up survivor, a
stale replica returning, a re-run, transactions) and the shared-WAL form in
`animus-control`. The cluster corpus runs the per-group WAL layout. Not drilled on
a real cluster. It cannot enumerate the partial transactions a lost tail leaves.
