# A stale ack after a snapshot base move wedged the InstallSnapshot transfer (issue #1468)

## What happened

`large_metadata_catch_up_stays_live` flaked a third time (after #741/#898 and
#1362) with `node2 snap=0 applied=0` after 12 s. "Received nothing" was
misleading: `snapshot_index` only moves when the *whole* image has installed,
so a transfer stuck at chunk 9 of 55 reads the same as one never started. It
only reproduced under heavy CPU starvation (`taskset -c 0` plus busy loops,
several runs in parallel) with a temporary `eprintln!` of every chunk send;
the log of one failing run showed the leader resending offset 524288 ten times
with no progress, after the leader's base had moved 416 -> 431.

## Root causes

1. **Stale ack re-seeds the leader after the base moves.** `snapshot_upto`
   drops the lazy image and the per-peer send state, restarting at offset 0
   against the new image. The follower's last ack for the OLD image was still in
   flight; processed afterwards it set the leader's tracked offset to its
   `next_offset`, so the leader shipped the NEW image's chunk at that offset.
   The follower, holding the old image's buffer, could not append it
   (`fresh` only restarts at offset 0) and acked its old buffer length, an exact
   duplicate that ships nothing since #1362. Only the backed-off heartbeat
   retried, with the same result: a permanent stall. Fix: a chunk at a nonzero
   offset of a newer image drops the stale buffer and acks 0, the existing "I
   hold nothing" answer the leader restarts from (no wire change).
2. **The heartbeat duplicated every slow chunk.** `Backoff` counted a new offset
   from attempt 0 (a send), but the ack path had already shipped that chunk, so
   any round trip longer than a heartbeat tick sent it again (and again at
   attempt 1). Each duplicate costs an encode (10 ms debug for 64 KiB, the
   JSON number-array form), a decode and an ack, so a loaded node shipped ~3x
   the bytes, which slowed it further. Fix: the original send is attempt 0; the
   first retransmit comes on the second tick.

## Lessons

- A "received nothing" failure message for a chunked transfer says nothing about
  chunks in flight; log per-chunk sends before theorising about connections.
- A fix that makes duplicate acks silent (#1362) turns any state where the
  receiver cannot make progress but still acks into a permanent stall. Every
  ack path must either make progress or tell the peer to restart.
- Acks carry no image identity: any receiver-side mismatch between the offered
  image and the buffered one must answer "restart from 0", never echo the stale
  buffer length.
- To reproduce a ProdEnv liveness flake, starve the CPU (`taskset -c 0` plus
  busy loops, several test processes at once) rather than looping on an idle
  box; the failure rate went from 0/45 to about half.
