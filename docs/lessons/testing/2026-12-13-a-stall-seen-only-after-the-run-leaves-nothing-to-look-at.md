# Capture a stall's live state while it happens, and digest the op trace into the job log (issue #1476)

`upgrade-previous-release` `clean_3_nodes` failed once with `no write was
acknowledged for 43 s` while two of three nodes (a majority of every RF3
group) were up. The artifact was not fetchable and the job log held only the
stall length, the roll steps and the txn-warning digest, so the cause (a slow
`SIGTERM` of the R-1 node, a 26 s restart-to-healthy, fast refusals vs
timeouts) could not be decided from it.

- A tracker that only reports `worst stall` afterwards is a symptom detector.
  While no write has been acked for 10 s (and every 10 s after) the tracker now
  prints every node's `/admin/raft`, `/admin/raftkv` and `/admin/roll-health`.
- The op trace (one line per non-200 answer) is bucketed per 5 s by answer text
  in the digest: `info_writes` 1035 against 33 elsewhere already said the nodes
  answered quickly with errors rather than timing out, but not which error.
- Per-node WARN/ERROR lines other than the txn-stage noise are summarised
  (count, first/last time), so a node's own complaint during the window shows.
- Clues in the first failure: `stopped_ms` 14.7 s is `CP_GC_STOP_TIMEOUT`
  (10 s wait for a hosted group's driver, `shutdown_all_cp_groups`) plus the
  listener wait, i.e. one group driver (an in-flight WAL persist round or a WAL
  rewrite, which the halt path awaits to completion) did not stop for 10 s;
  and the replay `TxnStage` warnings on the restarted node came 25 s after its
  process start. Both point at a node-wide durable-I/O stall rather than at a
  Raft rule, but no log proved it. Read the new `STALL` lines first next time.
