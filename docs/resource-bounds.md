# Resource bounds and overload (R-01 sub-track d)

As-built record for the overload semantics ADR 0074 §2 fixes: every queue on a
path reachable from an untrusted peer is bounded, and overload is a prompt,
typed, retryable refusal, never an unbounded queue and never a silent hang.
Status per criterion lives in `docs/production-readiness.md` (D-4 to D-8).

## 1. What is implemented

| Bound | Where | Default | Setting | Refusal | Counter |
|---|---|---|---|---|---|
| DynamoDB listener concurrent connections | `animusd::dynamo::serve` | 4096 | `overload.max_connections` / `--max-connections N` | HTTP 503 `ServiceUnavailable`, `Connection: close` (plain TCP); closed outright on a TLS listener | `overload_shed_conn_cap` |
| Node-wide in-flight DynamoDB requests | `animusd::dynamo::handle_conn`, around `dispatch` | 2048 | `overload.max_inflight_requests` / `--max-inflight N` | HTTP 503 `ServiceUnavailable`, connection kept | `overload_shed_admission` |
| Admin listener and console listener, each | `admin::serve`, `console::serve` | 256 | `overload.max_admin_connections` (config file only) | HTTP 503 text; closed outright on TLS | `overload_shed_admin_conn_cap` |
| Client-protocol and intra listener, each | `serve_requests` | 16384 | `overload.max_peer_connections` (config file only) | connection closed (framed protocol, peer reconnects) | `overload_shed_peer_conn_cap` |
| Refusal tasks themselves | `overload::shed_connection` | 64 | fixed | beyond 64 the refused connection is dropped without a response | none |

Zero is rejected for every setting: the DynamoDB port has no "unlimited"
mode (`OverloadSection::validate`). `overload` is a per-node section of a
`nodes[]` entry in the cluster config (`RoleAddrs::overload`, absent means
all defaults, not serialized when absent so the `cluster-config` v1 fixture is
unchanged). The flags apply to `--config/--node`, `data --config`, `data
--seed` and `join`; they are refused with `--cluster N` and
`--cluster-control/--cluster-data` (no per-node config entry). A flag and the
same config field set together is a hard error, like `--tls-*`.

Mechanics:

- `overload::CountGate` is an atomic counter handing out RAII permits. It never
  blocks or queues. A connection permit is held for the connection's whole
  life (so the cap bounds live connections); the in-flight permit is held for
  `dispatch` only. `/metrics` is exempt from admission control so a shedding
  node stays scrapeable.
- Per-connection pipelining is bounded at 1 by construction: `handle_conn`
  reads, executes and answers one request before reading the next.
- A refused connection never gets a task from the accept loop. It goes to a
  bounded refusal task that writes the 503, half-closes, drains the peer's
  unread request for up to 250 ms (so the close is a FIN, not an RST that
  could destroy the response), and exits.
- ADR 0065 per-table throttling is unchanged (`ProvisionedThroughputExceeded
  Exception`, 400). A node-level shed is deliberately a different code.
- When ADR 0074's observability counters (`dynamo_requests_total`,
  `dynamo_responses_5xx`) land, a shed 503 should count as a 5xx; the shed path
  in `handle_conn` is the place to bump them.

Tests: `crates/animusd/tests/overload.rs` (real `ProdEnv`, real TCP):
over-cap connections get a prompt 503 and the listener recovers when held
connections drop; 24 concurrent clients against `max_inflight_requests=2` see
only 200 and 503 `ServiceUnavailable`, the counter moves, and the node serves
again after the load stops. `overload::tests` pins `CountGate` exactness under
8-thread contention. All waits are converged-or-timeout polls.

Worst-case memory for the DynamoDB wire is now a computable bound per node:
`max_connections x MAX_BODY (1 MiB)` of buffered request plus the working set
of `max_inflight_requests` executing requests (each bounded by the 1 MiB
response page cap below). Default: about 4 GiB of request buffer in the
adversarial case, which is why the knob exists; lower it on small nodes.

Idle and slow clients (ADR 0080 section 5, 4.6): every HTTP listener now closes
an idle keep-alive connection after 120 s (`KEEPALIVE_IDLE_TIMEOUT`, a clean
close) and a connection whose header block has not completed 10 s after its
first byte (`HEADER_READ_TIMEOUT`, an error), so a slowloris client no longer
holds a slot indefinitely. Admin handlers share a `max_admin_inflight` gate
(default 32, `overload.max_admin_inflight`); `/admin/health`, `/admin/live` and
`/metrics` are exempt (`overload_shed_admin_inflight`). The client-protocol
listener refuses a declared frame over 16 MiB before allocating, and so does the
intra listener (16 MiB since D-6, down from 64 MiB; see section 2). The dynamo and
admin listeners bound the header block at 64 KiB and the console at 16 KiB.

### ADR 0080: the client path and the transport

| Bound | Default | Setting | Refusal | Counter |
|---|---|---|---|---|
| Per-group leader backlog (appended minus applied) | 512 entries / 4 MiB, lag-scaled | `overload.propose_backlog_max_entries` / `_bytes` (`0` = off) | `ProposeResult::Busy` -> 400 `ThrottlingException` | `overload_shed_busy` |
| Node gate | `max_inflight_requests`, halved at 30 ms lag, quartered at 100 ms, floor 256 | `overload.max_inflight_requests` | 503 `ServiceUnavailable` | `overload_shed_admission` |
| Leaderless group | refused after 2 s without a leader | `overload.leaderless_wait_ms` | 503 `ServiceUnavailable` (`no-leader:`) | `overload_shed_no_leader` |
| Per-group in-flight | 256 | `overload.group_inflight_max` (`0` = off) | 400 `ThrottlingException` | `overload_shed_group_inflight` |
| Forwarded requests | 4096 | `overload.max_forwarded_inflight` | forwarded refusal string | `overload_shed_forwarded` |
| Cold wake of a quiesced group | lag >= 100 ms and awake >= `A_eff` | none | 400 `ThrottlingException` | `overload_shed_cold_wake` |
| Node `QueuedBytes` budget | 256 MiB; soft 70 %, hard 100 % | `overload.queued_bytes_budget` / `--queued-bytes-budget` (`0` = unlimited); operator: 25 % of the memory limit | client class refused at the hard mark; Internal and Liveness are charged, never refused | `overload_shed_budget`, `queued_bytes`, `queued_bytes_hwm` |
| Per-peer outbox | Vote 4096 frames, Heartbeat 4096 (coalesced per stream and key), Replicate/Normal 8 MiB and 4096 frames, all drop-oldest; Bulk 4 MiB on a second connection with producer-blocking credit | fixed | drop-oldest, counted | `transport_outbox_dropped_*`, `transport_outbox_bytes` |
| `ProdEnv` accept channel | 16384 | fixed | the reader waits (TCP back-pressure) | none |
| `HeartbeatInbox` | 8, drop oldest | fixed | drop-oldest | `heartbeat_inbox_dropped` |
| Admin handlers | 32 | `overload.max_admin_inflight` | 503 JSON | `overload_shed_admin_inflight` |

`Busy` and the per-group refusals are `ThrottlingException` (HTTP 400, an SDK
retries it with backoff); a missing leader and the node gate stay 503. In a
batch, a `Busy` item lands in `UnprocessedItems` / `UnprocessedKeys`; in a
transaction it cancels with `ThrottlingError`. `/admin/health` reports
`queued_bytes_budget`, `queued_bytes`, `queued_bytes_hwm`,
`queued_bytes_over_soft` and `transport_outbox_bytes` (advisory, never part of
`ok`). See `docs/runbook/overload-and-throttling.md`.

## 2. Memory audit (D-6)

Every row names the test that pins its bound. A row without a test is not
"Bounded".

| Path | What is bounded | Bound | Status and test |
|---|---|---|---|
| HTTP request head, `read_http_request` (dynamo, admin) | request line plus header block | 64 KiB (`http::MAX_HEAD_BYTES`), refused before the terminator arrives or when it ends past the bound | Bounded. `http::timeout_tests::an_oversized_header_block_is_refused`; real socket `tests/memory_bounds.rs::http_listeners_close_a_connection_with_an_oversized_header_block` |
| Console listener request head | request line plus header block | 16 KiB (`http::CONSOLE_MAX_HEAD_BYTES`); body keeps the 1 MiB cap (the console can put a 400 KB item); idle 120 s and header 10 s timeouts | Bounded. Same tests (the console case); `tests/memory_bounds.rs` |
| `animus_node::http::MAX_BODY` | request body | 1 MiB; `Content-Length` above it is rejected before the body is read | Bounded. `animus-node` `http::tests` (`oversized_content_length_is_rejected_before_any_body_read`, `content_length_exactly_at_max_body_is_accepted`) |
| DynamoDB `Query`/`Scan` page | evaluated item data per page, **and the per-tablet read** | 1 MiB page (`MAX_QUERY_SCAN_PAGE_BYTES`); each per-tablet RPC is cut at 4 MiB (`SCAN_RPC_MAX_BYTES`) at the serving replica, which reads the engine in ~1 MiB windows | Bounded (finding 4.3 closed). `animus-cp-data` `scan_byte_cap::` (engine rows read are measured), `animusd` `sim_cluster_scan_byte_cap`, `sim_cluster_dynamo_page_size_cap::scan_with_no_limit_pages_by_evaluated_bytes` (the 1 MiB page), fixture `client-frame/v1-scan-max-bytes.bin` |
| `BatchGetItem` | keys per call, response size | 100 keys, 16 MiB (`BATCH_GET_MAX_KEYS`, `MAX_BATCH_GET_RESPONSE_BYTES`) | Bounded. `animus-dynamo` `batch_get_accepts_the_cap_and_rejects_one_over_it`; `sim_cluster_dynamo_byte_caps::batch_get_item_over_the_response_byte_cap_paginates_via_unprocessed_keys` |
| `BatchWriteItem` | items, request size | 25 items, 16 MiB (the 1 MiB HTTP body is the tighter bound in practice) | Bounded at decode. `animus-dynamo` `batch_write_accepts_the_cap_and_rejects_one_over_it` |
| `TransactWriteItems`/`TransactGetItems` | actions, bytes | 100 actions, 4 MiB | Bounded. `animus-dynamo` `transact_write_accepts_the_cap_and_rejects_one_over_it`, `transact_get_accepts_the_cap_and_rejects_one_over_it`; `sim_cluster_dynamo_byte_caps::transact_write_items_over_the_byte_cap_is_rejected_and_writes_nothing` |
| Client listener frame (`read_frame_capped`) | one request frame | 16 MiB (`CLIENT_LISTENER_FRAME_CAP`), checked before allocation | Bounded. `client_frame_cap_tests::a_frame_over_a_listener_cap_is_refused_before_allocation`; real socket `tests/memory_bounds.rs::the_intra_and_client_listeners_refuse_oversized_frames` |
| Intra listener frame | one forwarded request frame | 16 MiB (`INTRA_LISTENER_FRAME_CAP`, was 64 MiB). Largest legitimate frame is about 6 MiB, derivation in `lib.rs` and ADR 0080's 2026-12-09 amendment | Bounded (finding 4.4 closed). Same tests; `the_intra_cap_is_between_the_largest_legitimate_frame_and_the_ceiling` |
| `animus_node::codec` `MAX_FRAME_LEN`, `read_frame` (response reads) | one frame read by a requester | 64 MiB, before allocation; a scan reply is held to about 4 MiB by the serving cap | Bounded. `tests/frame_cap.rs::read_frame_rejects_oversized_length_prefix`, `write_frame_rejects_an_over_cap_message` |
| Per-listener connection count | tasks and buffers per listener | section 1 | Bounded. `tests/overload.rs::connections_over_the_cap_get_503_and_service_recovers` |
| In-flight DynamoDB requests | concurrent executing requests | section 1 | Bounded. `tests/overload.rs::requests_over_the_inflight_bound_are_shed_and_service_recovers` |
| Node `QueuedBytes` budget | bytes parked in queues on the client path | section 1 | Bounded. `tests/overload.rs::a_small_queued_bytes_budget_bounds_a_large_write_flood` |
| Raft `InstallSnapshot` | one chunk | 64 KiB (`SNAPSHOT_CHUNK_BYTES`), streamed chunked | Bounded. `animus-control` `install_snapshot::follower_catches_up_via_multi_chunk_snapshot` (asserts every chunk) |
| Raft `AppendEntries` | entries per message | 512 (`MAX_APPEND_ENTRIES_BATCH`); not a byte bound | Bounded by count. `animus-control` `install_snapshot::append_entries_batches_never_exceed_the_entry_bound` |
| `ProdEnv` inbox per stream (demux) | queued frames and bytes per stream | `InboxCap`; oldest dropped past it, `demux_frames_dropped_overflow` | Bounded. `animus-env` `prod::tests::inbox_cap_drops_oldest_frames_past_the_cap_and_counts_them` |
| `ProdEnv` internal wire, `read_frames` | one frame's payload and sender id | 64 MiB payload and 1 KiB sender id (`check_frame_len`), before allocation | Bounded. `animus-env` `prod::tests::read_frames_rejects_oversized_payload_length`, `read_frames_rejects_oversized_sender_id_length` (finding 4.1 closed) |
| `ProdEnv` accept-to-pump channel (`spawn_accept`) | frames between socket readers and the demux pump | bounded channel, 16384 (`ACCEPT_CHANNEL_CAP`); a full channel parks the reader (TCP back-pressure), no drop | Bounded. `animus-env` `prod::tests::read_frames_waits_when_the_accept_channel_is_full` |
| Every other channel in production source | queue growth | none is unbounded | Bounded. `animus-test` `no_unbounded_channels::no_crate_source_creates_an_unbounded_channel` (the load generator's schedule queue in `animus-bench` is the one named exception: a client tool, not a server path) |
| `SharedWal`/WAL group commit | pending append batch | one round per drain; size follows the Raft batch bound | Bounded transitively by `MAX_APPEND_ENTRIES_BATCH` (the `AppendEntries` test above) |
| Streams `GetRecords` | records per call | `Limit` clamped to 1000 (`MAX_GET_RECORDS_LIMIT`) and the page size | Bounded. `dynamo_streams::tests::get_records_limit_is_clamped_to_the_aws_maximum` |
| Export job | rows and bytes per in-memory chunk | `EXPORT_CHUNK_ROWS` 1000 rows and the 4 MiB scan cap per read | Bounded per chunk. `animus-test` `export_import_fault_corpus`; the whole-job object count is not bounded in memory (objects go to the store) |
| Import job | per-line decode | one JSON line at a time | Bounded per line. `animus-test` `export_import_fault_corpus` |

No `unbounded_channel`/`mpsc::unbounded` exists in production source outside the
named exception (`no_unbounded_channels` pins it; it replaces the old `grep`).
Std/other channels in the tree are `oneshot`.

## 3. Disk-full (D-7): implemented (R-01 (d), issue #1185)

**Status: implemented in simulation; not yet proven on a real size-limited
filesystem** (see Residuals). Before this change an ENOSPC on a WAL `append`/
`sync` hit an `assert!` in `animus_cp_data::persist_wal` /
`animus_control::node::persist_wal` and silently killed that group's consensus
task until a process restart (the node still looked healthy). Now:

1. **Classification.** `animus_env::is_storage_full(&io::Error)` names
   `ErrorKind::StorageFull` at the `Disk` seam, so every layer matches the same
   thing and `SimEnv`'s `DiskConfig::set_enospc_prob` injector exercises it.
2. **Suspect WAL, never retried.** On ENOSPC in a persist round the group calls
   `PersistProgress::mark_suspect`. A suspect WAL is never appended to again and
   its `fsync` is never retried on the old descriptor (fsyncgate: after a
   failed `fsync` the kernel may have dropped the dirty pages, and a torn
   partial append may sit in the file). The round is never marked durable, so
   nothing it covers is applied, visible or acked. A leader in this state
   (or with a stalled apply task) hands leadership off, see "Leader step-down
   (issue #1219)" below.
3. **Recovery without a restart** (`persist_round::recover_suspect_wal`). The
   persist future probes on `env.sleep` with exponential backoff (50 ms up to a
   2 s cap, so a disk that stays full for minutes is not hammered). Each probe
   first writes a fixed 64 KiB canary (`persist_round::probe_free_space`,
   `{wal}.probe`, removed straight after) and goes no further while that
   fails with ENOSPC: the image below is a clone of the whole in-memory log plus
   its JSON encoding (3-6x), and building it per probe per group on a disk that
   stays full was the RSS runaway of issue #1331 (4 GB to 13 GB, then OOM, with
   flat accepted writes). The failed round's own records and encodings are
   likewise dropped before the future parks in recovery, and a `StorageFull`
   leader refuses `Client`-class proposals in `gated_propose` (`Busy`,
   `overload_storage_full`). Once the canary passes, the probe
   takes the group's `wal_lock`, skips if a staged compaction rewrite is in
   flight, drains whatever the core owes, captures `RaftCore::wal_image()`
   (snapshot + hard state + the whole in-memory log, a superset of everything any
   failed or stranded round tried to write) and writes it as a **fresh file**:
   `Disk::replace` on the per-group path (a failed replace removes its `.tmp`
   sibling so the space can return), `SharedWal::compact_group` on the shared-WAL
   path. Only after that succeeds does it `mark_durable_through`, declare every
   drained round durable and clear the suspect flag; ENOSPC on the rewrite keeps
   probing, any other error is still a hard failure. No persisted-format change
   (the rewritten file is an ordinary WAL; `scripts/check-format-fixtures.sh`
   passes untouched). A compaction rewrite that hits ENOSPC also marks suspect,
   and compaction is skipped while suspect.
4. **Shared WAL.** `SharedWal` carries a `needs_rewrite` flag armed only by an
   ENOSPC append/sync failure; while armed every `Append` is refused with a
   StorageFull error until a `Compact` succeeds, so a healthy sibling tablet
   cannot stack bytes after the suspect tail.
5. **Wire.** A suspect group refuses writes before proposing with
   `decide::STORAGE_FULL_REFUSAL` ("StorageFull: ...; retry"), mapped by
   `map_throttleable_error` (and `read_should_retry`) to a 503
   `WireError::service_unavailable`, the same house `; retry` suffix as every
   transient refusal. The write and 2PC retry loops stop on
   `is_storage_full_refusal` instead of spinning to a timeout, and each refusal
   bumps `Metric::OverloadStorageFull` (`overload_storage_full`). Reads of
   already-applied state continue.
6. **Admin.** `/admin/health` gains `storage_full`, `storage_full_control` and
   `storage_full_tablets` (degraded signal; the status code deliberately does not
   flip, because pulling the node out of rotation would also take its reads
   away), and `/admin/raftkv` gains a per-group `storage_full` field.
7. **Tests.** The raftkv corpus gains an ENOSPC family
   (`crates/animus-test/tests/it/raftkv_linearizable.rs`, knob
   `ANIMUS_DISK_FULL_SEEDS`): full disk on every replica, on the leader only, and
   a flaky disk (30% per op), each opening and closing a window mid-workload. It
   asserts the linearizability oracle (no acked write lost or duplicated), that
   progress resumes after the window with no restart, and seed determinism.

### LSM-engine ENOSPC (issue #1218)

ENOSPC inside `LsmEngine` no longer panics the apply task:

1. **Classification.** `StorageError::StorageFull` (built from
   `animus_env::is_storage_full` at every disk-seam error site) is the
   recoverable class; its contract is that the failed operation changed nothing
   durable or visible, so the identical call may be retried.
2. **WAL commit.** A failed group commit applies nothing and surfaces
   `StorageFull` to every writer in the lost batch. After an ENOSPC the segment
   is cut back (`replace`) to its last known-durable length before the next
   batch rides it, so a short write left by the failed `append` can never sit in
   front of an acked record. (Only ENOSPC arms this; other errors are unchanged.)
3. **Flush and compaction** fail cleanly: a failed flush leaves the memtable and
   WAL untouched, a failed compaction leaves its inputs authoritative, and both
   remove their partial/complete-but-unreferenced outputs (seqs are only
   consumed by the manifest swap, so the retry reuses them). Inline post-write
   maintenance ENOSPC is **deferred, not surfaced**: the write that triggered it
   is already durable and applied, so it must not fail; the next write retries
   the maintenance. `flush_now`/`compact_now` and the background-maintenance
   backpressure error still return `StorageFull`.
4. **Apply pause.** The apply task's engine handle (`animus-cp-data`
   `apply_stall::StallingEngine`) retries any `StorageFull` call on the `Env`
   clock instead of panicking. The task is blocked inside that one call, so
   nothing is lost, duplicated or reordered. While paused,
   `RaftKvNode::is_storage_full()` is true, so `animusd` refuses new writes with
   the existing 503 `StorageFull` and `/admin/health` reports `storage_full`;
   the flag clears when the call succeeds, with no restart. On shutdown a paused
   call raises `apply_stopped` and parks (no panic).
5. **Tests.** `animus-storage` `tests/it/lsm_disk_full.rs` (WAL commit applies
   nothing and retries, torn-tail repair, flush/compaction ENOSPC leave no
   orphans and retry, deferred inline maintenance; depth
   `ANIMUS_LSM_DISK_FAULT_SEEDS`), and the disk-full corpus now also runs over
   `LsmEngine<SimEnv>` (three representative cells always on; the whole corpus
   under `ANIMUS_RAFTKV_LSM=1`).

Not covered: engine reads and other non-apply engine users (read path, TTL
reaper, reconciler) still propagate the error to their caller, and a
`ProdEnv` size-limited filesystem test is still outstanding.

### Leader step-down (issue #1219)

A StorageFull tablet leader now hands leadership to a replica with free disk, so
the group stays writable through a leader-only disk-full window instead of
refusing every write until space returns.

1. **Mechanism.** The per-tablet consensus loop (`animus-cp-data`) feeds
   `RaftKvNode::is_storage_full()` into the core every pass
   (`RaftCore::set_storage_full`). A storage-full **leader** calls
   `RaftCore::storage_full_step_down`, which arms the existing
   `transfer_leadership` (Raft section 3.10, `TimeoutNow`) toward the voter with
   the highest `match_index` (at least `commit_index`, the arm gate), then wakes
   the loop so `TimeoutNow` ships at once. No new wire message, no persisted
   state.
2. **No ping-pong.** A storage-full node never starts a pre-vote or an election
   and declines `TimeoutNow` (the same gate as `state_machine_behind`): it
   could not persist the term bump anyway, and winning would put leadership back
   on a node that refuses writes. It recovers its WAL in place and campaigns
   normally again once space returns.
3. **No permanent leaderlessness.** A transfer only arms; the leader keeps
   leading until a target actually wins. Since #1228 it arms only when a
   **majority of the other voters** reported healthy (`check_pending == false`,
   which includes "not storage-full") on an ack within one election timeout
   (`RaftCore::healthy_followers`), after a one-election-timeout settle from
   entering the full state, and never toward a voter that reported it cannot
   vote (`transfer_leadership` refuses it for every caller, including the G-01
   preferred-leader step). With fewer healthy voters nobody could win an
   election or commit under any leader, so the leader **stays leader**, serving
   reads and refusing writes; stepping down would only have left the group
   leaderless (F-1). A target that is itself full still declines `TimeoutNow`,
   the transfer aborts at its one-election-timeout deadline, and the retry (after
   a two-election-timeout cooldown) rotates to the next voter. When space returns
   on any node the group converges. The control-plane group is unchanged: it
   never calls `set_storage_full`.
4. **Quiesced groups.** A group that is storage-full vetoes quiescence, arming
   a transfer un-quiesces the leader, and both the apply task's ENOSPC stall
   transition and each refused write (`record_storage_full_refusal`) wake the
   consensus loop, so a parked leader still steps down.
5. **Follower side (issue #1228: frozen acks).** A follower whose WAL is suspect
   still must never vouch for an entry it could not persist, but it no longer
   goes silent either. Before #1228 the failed round gated every later
   `AppendEntriesResp`, even a bare heartbeat's, so a full leader lost all
   follower contact; combined with a step-down that could not see which voters
   were full, an every-replica-full group could lose its leader (F-1). Now the
   follower's ack is **frozen at its own durable index**
   (`RaftCore::handle_append_entries` clamps `match_index` to `durable_index`
   while storage-full) and ships immediately (the consensus loop lets an
   `AppendEntriesResp{success}` with `match_index <= durable_index` out ahead of
   the round, while the WAL is suspect). The leader therefore keeps hearing
   from it (leadership, `peer_last_contact`, ReadIndex probes), the commit index
   can never advance on an entry the follower did not persist, and the ack's
   `check_pending` flag (now also true while storage-full) tells the leader it
   cannot vote. Rejects, vote grants and any ack claiming more than its durable
   prefix are still held until the rewrite lands. Pinned by the
   `a_full_followers_ack_is_frozen_at_its_durable_index` unit test, the
   `raftkv_disk_full_follower_acks_nothing_it_could_not_persist` sim test and the
   `fresh_full_acks` check of the all-full cells.
6. **Tests.** `animus-control` `tests/it/storage_full_step_down.rs` (pure core),
   `animus-cp-data` `tests/it/quiescence.rs` (viii) (quiesced leader), and the
   disk-full corpus: every cell runs a probe writer outside the Elle history and
   the `LeaderDiskFull` cells assert probe writes are acked **inside** the window
   (past a 1.5 s grace), plus linearizability; the all-replica `DiskFull` cells
   still assert recovery after the window.

### Every replica full (issue #1228, F-1 / F-3)

With every replica of a group full the contract is: **the established leader
keeps leading, serves linearizable and eventual reads of what the group already
holds, and refuses every write promptly with a named 503 `StorageFull`** (no
timeouts); a leader that dies in that window is not replaced until space
returns (below). The mechanism is the frozen follower ack and the
healthy-quorum step-down described above, plus two read-path changes:

1. **Linearizable reads at the committed floor.** A linearizable read needs a
   committed `ReadCeiling` above its timestamp (ADR 0018 section 2, 500 ms of
   cover per proposal); a storage-full leader cannot commit a new one. Once the
   ceiling lapses it serves at the highest version its engine holds
   (`RaftKvNode::read_serve_ts`), after the usual ReadIndex barrier whose index
   for a full leader is its first-term entry (the engine may be paused short of
   the commit index and never reach it): every acknowledged write is at or below
   that floor and every later write, on any leader, is minted above anything it
   applied or witnessed. It does not propose ceilings (they could never commit,
   and each would grow the in-memory log and stall the read a full
   `READ_TIMEOUT`).
2. **Eventual reads without a current leader.** `stale_read_ready` accepts a
   storage-full replica that has had leader contact in this process's life even
   when it currently knows no leader, and even with its apply paused (its engine
   is then an in-order prefix of the log; only a half-installed snapshot is
   excluded). A full
   node never campaigns, so after the leader's death nothing would otherwise
   re-establish the "knows a leader" condition.
3. **Leader death while every replica is full.** Not replaced: electing needs a
   durable term bump and self-vote and durable grants, and a node that cannot
   write cannot make a vote it could safely forget never to have cast (see ADR
   0074's 2026-10-06 amendment for why a full node winning "write-refusing" is
   rejected). The group serves eventual reads from every survivor, loses
   nothing, and elects as soon as space returns on a quorum. A node restarted
   *during* the window serves no eventual read until it hears a leader.
4. **Tests.** Unit: `animus-control` `tests/it/storage_full_step_down.rs`
   (frozen ack, healthy quorum, stale report, transfer guard). Corpus:
   `raftkv_disk_full_all_replicas_keep_leadership_and_serve_reads[_lsm]` (RF3 and
   RF5), `raftkv_disk_full_step_down_requires_a_healthy_quorum`,
   `raftkv_disk_full_all_replicas_leader_crash_*`, `quiescence.rs` (ix); wire:
   `animusd` `sim_cluster_dynamo_disk_full`; real: `chaos_disk_full` phase 2.

### Residuals (not done; file as issues)

- ~~LSM engine ENOSPC is not handled.~~ Handled (issue #1218), see "LSM-engine
  ENOSPC" below.
- ~~No leader step-down.~~ Done (issue #1219), see "Leader step-down" below.
- ~~`spawned_task_panics` is not exported, and `/admin/health` does not fail on a
  panicked consensus task.~~ Done (issue #1220): `spawned_task_panics` (any
  spawned task) and `consensus_task_panics` (a `Spawner::spawn_critical` task: the
  control Raft driver and `Metadata` apply loop, each CP-data group's driver and
  apply loop) are `Metric`s; a nonzero `consensus_task_panics` makes
  `/admin/health` return 503 with a `consensus_task_panics` field (a dead consensus
  loop is never restarted, so only a restart repairs it; `/admin/live` is
  unchanged). Alerts `AnimusConsensusTaskPanicked` / `AnimusBackgroundTaskPanicked`
  in `deploy/observability/animus-alerts.yml`; test
  `crates/animusd/tests/consensus_task_panic_health.rs`.
- ~~No `ProdEnv` test on a size-limited filesystem.~~ Done (issue #1221):
  `chaos_disk_full` in the real-process chaos harness (`docs/chaos.md`, "Disk full
  on real filesystems"), per-node tmpfs mounts, CI job `chaos-disk-full`. It found
  defects, now all fixed: **F-1** reads were not reliably served while every node was
  full and **F-3** the 503 refusal raced leadership loss (both closed by #1228, see
  "Every replica full"), and **F-2** a disk-full window with 2PC ops on left an
  unresolved intent that blocked a key after space returned (a split cut a txn
  record off its anchor; `docs/chaos.md`).
- SimEnv injects ENOSPC on reads as well, so a `StopRestart` during a 100%
  window would read an empty WAL; the corpus never combines the two.

## 4. Findings

All closed (D-6, 2026-12-09). Kept for the record.

1. ~~Unbounded allocation from a peer frame~~ (`animus-env` `read_frames`): capped
   by `check_frame_len` (64 MiB payload, 1 KiB sender id) before allocation.
2. ~~Disk-full is a silent group death~~ fixed for the WAL path and the LSM-engine path (section 3).
3. ~~`Query`/`Scan` byte cap applied at the coordinator after the per-tablet RPC~~:
   the serving replica now stops at `max_bytes` (4 MiB) and reads the engine in
   windows (ADR 0080's 2026-12-09 amendment).
4. ~~Client/intra protocol frame bound~~: 16 MiB on both listeners (the intra one
   was 64 MiB).
5. ~~The `ProdEnv` accept-to-pump `unbounded_channel`~~ now a bounded channel (16384, ADR 0080).
6. ~~No idle/slow-header timeout on any HTTP listener~~ fixed (ADR 0080 section 5).
7. ~~Admin and console listeners covered by a connection cap only~~: an in-flight
   gate on admin handlers (ADR 0080), idle and header timeouts on both, and a
   header-size bound (64 KiB admin, 16 KiB console). Both listeners remain
   unauthenticated by design; that is a deployment concern (`NetworkPolicy`, TLS).

Residual, by design: Raft `AppendEntries` is bounded by entry count, not bytes,
so the `Network` wire keeps a 64 MiB payload ceiling; one engine window (about
1 MiB) is the transient of a capped scan.
