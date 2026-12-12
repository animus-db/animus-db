# CLAUDE.md — animus-control

This file provides guidance to Claude Code (claude.ai/code) when working in this
crate.

> **Test layout (2026-10-02).** All SimEnv/pure integration tests are modules of one binary, `tests/it/main.rs` (`cargo test -p animus-control --test it <file>::`); only the real-thread `prod_liveness` and `control_membership_prod` (`prod-heavy`) stay separate `tests/*.rs` targets. Older sections below that cite `tests/<name>.rs` mean `tests/it/<name>.rs`.

## Purpose

The strongly-consistent control plane: an in-house Raft (ADR 0009, *not*
openraft, so `SimEnv` can drive it) replicating cluster metadata — membership
and the tablet map — with epoch compare-and-swap transactions. All consensus
logic is a synchronous, I/O-free state machine; a thin `Env` driver does the
I/O. The sync core is generic (ADR 0016) and is reused unchanged by the
per-tablet CP data plane (`animus-cp-data`).

## Entry points

- **`version.rs`** (ADR 0073 Phase 2, P2-A) — `ClusterVersion` (`u32` alias),
  `VersionRange`, `MIN_SUPPORTED`/`MAX_SUPPORTED`/`own_range()`, the `Gate`
  registry (`Gate::version()` is an exhaustive table; `Gate::Era` is
  era-gated) and the per-node cheap-clone `ClusterFeatures` handle (floor
  semantics until first `update(&Metadata)`; no globals). **Gates are read by
  emitters/proposers only — `Metadata::apply` never reads one.** The record
  lives in `Metadata::node_versions` + `cluster_version` (additive,
  skipped-at-default fields; era-0 bytes equal the frozen `metadata/v1.json`,
  pinned by `era_0_metadata_encoding_is_byte_identical_to_the_v1_fixture`).
  `versioning_active()` is the **sticky** stored `cluster_version != 0` (the
  first applied `ReportNodeVersion` sets it to 1; nothing resets it, so
  removing the last reporter keeps the era on; the apply corpus
  `tests/it/version_apply_corpus.rs` asserts it).
  The required set (`required_version_set`) is `members` ∪ `node_addrs` keys,
  because control-only voters have no `Member` row. The mirror carries the
  record as `EntityKind::NodeVersion` and the version as counter
  `CLUSTER_VERSION_COUNTER`; both are era-only (a Phase 1 reader ignores
  unknown kinds/counters). `ReportNodeVersion`/`FinalizeClusterVersion` are
  relayable in `animus-node` since P2-B (era-only; refused pre-era by the gate
  checks below).

- **Finalize at apply** (issue #1168): `Metadata::apply` for
  `FinalizeClusterVersion` rejects (`"blocked: a member is Down, Leaving, or a
  never-activated Joining"`) on any `members` row for which
  `Member::finalize_block_reason()` is `Some`, after the target check and
  before the required-set range loop; `animusd`'s admin pre-check calls the same
  method, so the two cannot drift. `tests/it/version_finalize_status.rs` pins
  each status and the pre-check/apply race (a member flipped `Down` between
  them); the apply corpus's independent oracle carries the status half.

- **`version_observe.rs` + `RaftNode`'s `version_loop`** (ADR 0073 Phase 2,
  P2-A section 2). Leader-local, passive, **no wire change**: the driver loop
  records `Envelope.from -> (Option<VersionRange>, build, observed_at)` for
  EVERY inbound control envelope (control-only voters never heartbeat; they are
  seen through Raft traffic) into a `VersionObservations` table created inside
  `RaftNode` like the `FailureDetector` (so no `RaftNode::start*` call site
  changed). Empty or malformed `ext` is `range: None` (a Phase 1 peer).
  Read it with `RaftNode::version_observations()`. Own profile:
  `set_own_version_range(Option<VersionRange>)` (default `None` = Phase 1 profile, never proposes;
  an assembler opts in with `Some(own_range())` alongside the `Env`'s `ext` — a
  `Some` default made a lone voter start the era and refuse every empty-ext
  peer, breaking 13 `animusd` lib tests) and `set_own_build`.
  The pure `era_start_proposals` (precondition P: era off, own range `Some`,
  every `required_version_set()` ∪ control voter ∪ learner observed within
  `OBSERVATION_WINDOW` = 3 x `HEARTBEAT_INTERVAL` with a `Some` range
  containing `cluster_version()`; then one `ReportNodeVersion` per required
  node) and `era_on_proposals` (re-report a required node whose fresh
  observation differs from, or has no, record) feed `version_loop`
  (`detect_loop`-shaped: leader-gated, waits one window after a term change,
  waits until the apply cache has caught up to `commit_index`, one proposal
  per node per window; proposals are fire-and-forget and re-derived from the
  applied cache every tick, identical re-reports are `NoOp`). A control voter
  or learner outside `node_addrs` still blocks P (it is in the voter/learner
  set) but cannot get a record until it registers; once it does, the era-on
  upkeep records it. The loop is spawned LAST in `start_with_orphan_sweep_after`
  so it never shifts earlier tasks' ids. Tests: `tests/it/version_observe_corpus.rs`
  (cells a-f over the shared `tests/it/version_world.rs` harness; its safety
  check "era active => every required node is currently B2" has teeth: it fails
  if P stops requiring `Some(range)`), and `animusd`'s
  `sim_cluster_version_observation` for every node role.

- **Era-on refusal and the range check** (ADR 0073 Phase 2, P2-A; `node.rs`
  `EraWatch`). The control apply task (the boot seed in `drive`, and after
  every `meta_apply_loop` pass, so tail applies, `InstallSnapshot` installs and
  committed `FinalizeClusterVersion`s all go through one place) compares
  `(versioning_active, cluster_version, own range)` with what it last acted on.
  When the era is first seen it calls `env.set_require_peer_ext(true)` (sticky,
  never reset): every era-on peer then refuses a handshake with an empty `ext`
  (a Phase 1 binary), which the sim shows as `protocol_refusals` /
  `"phase1-peer-refused"`. When the era is on and the own range is `Some` and
  excludes the cluster version, the `RaftNode` latches `halted` and
  `halt_reason()` returns the ADR's message (`cluster version A is above this
  binary's max M (downgrade is not supported)` / `... below this binary's min m
  (upgrade through a release whose range contains A first)`, built by
  `VersionRange::exclusion_message`). `halt()` does not stop the driver loops
  (pre-existing semantics); the named process exit is `animusd` wiring (P2-C), as
  is flipping the flag on data-only (`ControlHandle::Remote`) nodes. A late
  `set_own_version_range` is re-checked on the next apply pass.
  Tests: `tests/it/version_era_on.rs` (mutation-checked: removing the flag flip
  or the halt fails them).

- **`sim_versions.rs` + `tests/it/version_mixed_corpus.rs`** (ADR 0073 Phase 2,
  P2-D). Test-only (`cfg(any(test, feature = "sim-versions"))`; `animus-test`
  enables the feature for every dev-dependent crate), inert unless a profile is
  installed. `BinaryProfile {Phase1, B2, Release(N)}` derives own range, build,
  handshake `ext` and `accepts(Gate)`; `RaftNode::set_binary_profile(p) -> CapLog`
  applies own range + build + a **capped decode** atomically: the control recv
  arm (`node.rs`, one match guard before `Ok(msg)`) takes the SAME branch as an
  undecodable message (warn, drop, nothing reaches the core) when
  `RaftMsg::required_gate(msg).join(content_gate(msg))` is a gate the profile
  does not know, and records a `CapRejection`. `required_gate` is the emitter's
  classification (P2-B); `content_gate` is what an older binary's strict decode
  would need whatever the classifier says (it reads the synthetic gate/field
  labels), which is what lets the "ungated field" negative control (N3) fail the
  oracle: the cap, not the classifier, models the old binary. The cap state
  lives in `OwnVersion::sim_cap` (cfg-gated field, `None` by default).
  **Synthetic gate ladder**: `Gate::Synthetic(n)` (same cfg; version `n`,
  rank `n`; never in `Gate::ALL`) is attached to a command only through the
  `synthetic.gate=n` label of an `UpsertMember` (`SYNTHETIC_GATE_LABEL`, read by
  `MetaCommand::required_gate`); the `synthetic.field=n` label
  (`SYNTHETIC_FIELD_LABEL`) is the deliberately *unclassified* twin. `Release(N)`
  profiles accept `Synthetic(k <= N)`. A new match on `Gate` anywhere in the
  workspace must cope with the cfg'd variant (features unify: `animus-test`
  enables `sim-versions` for every dev-dependent crate).
  Pure-tier corpus: the `version_world` harness has a *faithful* mode
  (`World::new_faithful`, `profiles`, `cap_logs`, `downgrade_to_phase1`) that P2-A's
  cells never use; cells and the oracle (era safety, delivery = empty cap log,
  Phase 1 state, wedge) are documented in the module doc. N1 acts as the buggy
  proposer from the test body (never a production switch): while a Phase 1 voter
  exists it proposes `ReportNodeVersion` directly, bypassing P. Two facts worth
  knowing: the era-on dial-side handshake refusal (`network_protocol_refused`
  refuses *sending to* an empty-ext peer once the sender's flag is set) also
  protects a Phase 1 node, so N1 requires the cap to have fired on at least one
  seed; and the pure N1 additionally asserts the Phase 1 replica's
  `last_log_index` did not move, which is what makes a "cap logs but delivers"
  mutation fail.

- **`lib.rs`** — the public surface: re-exports the core types (`SharedWal`,
  `RaftCore`, `RaftNode`, `Metadata`/`MetaCommand`, the schema types,
  `FailureDetector`) plus `animus_placement::PlacementPolicy` (so a downstream
  assembler can `SetTabletPolicy` without a direct `animus-placement`
  dependency — the policy is part of this plane's public metadata surface).

  and `Metadata::rebalance` are the *pure* placement decisions (see
  Invariants). Holds members, the tablet map, placement policies, the
  table-schema catalog, node addressing (`node_addrs`), the
  DynamoDB Streams segment catalog (`stream_shards`), and the secondary-index
  backfill-completion catalog (`index_backfill`, ADR 0045 §4 — per-`(tablet,
  index)` "this tablet finished seeding change-log coverage for this index",
  populated by `MetaCommand::MarkIndexBackfilled` and consumed by `animusd`'s
  `index_backfill_loop`, the control-leader-only aggregator that flips an
  index from `Creating` to `Active` once every one of its table's *current*
  tablets has reported; same `(tablet, name)`-not-`(table, name, tablet)`
  identity convention as `stream_shards`, and the same
  `#[serde(with = "..._codec")]` tuple-key JSON workaround). Tablets are
  **split-only** (ADR 0044) — `MergeTablets` and its dual `absorbed_by`/
  `merged_tablets` provenance (ADR 0033) were removed entirely, taking
  with them the ADR 0042 §12/ADR 0043 §A5 "F1" merge-vs-streamed-table
  stopgap. See `MetaCommand`'s and `Metadata`'s own doc comments for the
  exact per-variant contract — this bullet only calls out what isn't
  derivable from those.

  **`Metadata::stream_shards`'s own field-level codec, not its natural
  `BTreeMap<(TabletId, u64), _>` shape, is what actually rides the wire.**
  `serde_json` cannot serialize a tuple (or any non-string) map key at
  all — `MapKeySerializer` errors "key must be a string" the moment the
  map is non-empty, which every pre-existing whole-`Metadata` round-trip
  test missed by never populating it. `#[serde(with =
  "stream_shards_codec")]` encodes/decodes a flat `Vec<{tablet, epoch,
  ...StreamShardRow fields}>` instead. The in-memory type is unchanged
  (still a plain `BTreeMap`); only `Metadata`'s own `Serialize`/
  `Deserialize` impl is affected. Regression:
  `meta::tests::metadata_round_trips_through_json_with_populated_stream_
  shards`. See `docs/engineering-lessons.md` for the general "an empty
  collection can't prove a map-key encoding rule" lesson this is an
  instance of.

  **The caller (never this pure state machine) is responsible for never
  removing a tablet's own current highest-epoch stream-shard row while
  that tablet still exists** — `SealStreamShard`'s own epoch derivation is
  "the chain's own highest existing row, plus one," so physically removing
  that row out from under a still-live tablet would let a future seal
  silently reuse the same epoch number; see `animusd/CLAUDE.md`'s
  `segment_janitor.rs` entry (and `docs/streams-notes.md`) for the guard
  that upholds this.

  **`RegisterNode` is the sole claim path for a fresh node identity.**
  **The CAS key is `Metadata::node_addrs` alone, not `members`**: an id
  absent from `node_addrs` claims the address slot (inserting a `Down`
  `Member` too, but only if `members` doesn't already have an entry); a
  byte-identical re-registration is `NoOp` (idempotent retry / ADR 0032
  rejoin); a *different* `NodeAddrs` already on file is `Rejected` — the
  real collision. **Keying on `node_addrs` rather than the full
  `NodeAddrs`+`labels` pair is load-bearing, not an oversight**: a
  labels-inclusive CAS breaks the moment two *independent* commands can
  each partially establish the same identity, which several call sites in
  `animusd` do — see `MetaCommand::RegisterNode`'s own doc and
  `docs/engineering-lessons.md`'s entry for the integration-test failure
  that caught the naive design.

  `Member.has_activated: bool` is **sticky**: `Metadata::apply`'s
  `UpsertMember` arm sets it the moment a member's status is *ever*
  recorded `Active` — by any caller — and never clears it again, regardless
  of any later transition. Deliberately **not** scoped to "only the
  detector's own promotion": a bootstrap-declared member starts `Active`
  directly, never passing through `Down`→`Active` at all, so a narrower
  rule would leave a founding member's `has_activated` permanently `false`
  — indistinguishable from a genuine orphan the instant it later
  legitimately crashes. This is the field the orphan-member sweep
  (`node.rs`, below) keys on to distinguish "never showed up" from "was
  alive, currently down."

- **`raft.rs`** — `RaftCore<C, S>`: the synchronous, I/O-free Raft state
  machine, **generic over its command `C` and applied state-machine `S`**
  (defaults `MetaCommand` / `Metadata`, so existing references are unchanged).
  Time and randomness are parameters (`now`, `entropy`); it returns outbound
  messages and emits `WalRecord`s. The state machine is the `StateMachine<C>`
  trait (`apply` + `noop`), implemented by `Metadata` here and by a KV store in
  the data plane. Consensus (election / replication / commit / snapshot /
  `InstallSnapshot` / pre-vote / leadership transfer / durability) is identical
  for any `S`; only `apply` and the snapshot image type are `S`-specific. The
  `RaftNode` driver stays control-plane-specific (it bakes in reconcile +
  failure detection); the KV data plane gets its own driver.

- **`node.rs`** — `RaftNode<E>`: the `Env` driver wrapping the core. Runs
  `reconcile_loop` (placement reconciler + rebalancer), `detect_loop`
  (failure detector, ADR 0012), `orphan_sweep_loop` (ADR 0040 PR6, below),
  and the heartbeat loop. Records control-plane metrics (ADR 0015);
  read-only state accessors back the `animusd` admin interface (ADR 0020).
  `metadata_watch() -> MetadataWatch` (ADR 0031) is the "applied index
  advanced" notification the per-node CP reconciler uses instead of
  polling.

  Runtime control-group membership change (`change_membership`/
  `transfer_leadership`, ADR 0037) and the control-id-native liveness
  signal (`RaftCore::peer_last_contact`, `RaftNode::
  control_peer_believed_alive`) are mechanically identical to the
  per-tablet primitives `animus-cp-data` already drives — see ADR 0037 for
  the design; the admin/CLI surface lives in `animusd` (that crate's
  `CLAUDE.md`). One gotcha worth restating: **`peer_last_contact` is
  deliberately never persisted or snapshotted**, like `next_index`/
  `match_index` — it's a volatile per-peer liveness timestamp, not
  replicated state.

  **A second gotcha (issue #923): `become_leader` seeds every peer's
  `peer_last_contact` to the instant a leadership stint begins — a
  courtesy timestamp, not a genuine ack, there only so a peer that stays
  silent the whole stint can't hide behind the "never contacted yet" grace
  forever.** That seed ages out after the same `CONTROL_PEER_LIVENESS_
  TIMEOUT` a real ack would, with no wider allowance for "this leader only
  just took over" — a fresh leader's first real heartbeat round can
  legitimately take longer than that steady-state timeout under the load a
  leadership change itself creates. `control_peer_believed_alive` covers
  this with a **second**, wider, separately-named grace —
  `RaftCore::leader_since` (gated on `role == Leader`, so a stepped-down
  node reads `None` with no explicit clearing needed) +
  `CONTROL_LEADER_TAKEOVER_GRACE` — deliberately not a reuse of
  `CONTROL_PEER_LIVENESS_TIMEOUT` itself, since an equal-sized second grace
  would be a no-op (`become_leader`'s own seed already provides exactly
  that much). See ADR 0037's 2026-09-16 amendment and ADR 0012's matching
  one (the identical shape of fix for the **raftkv**-id `FailureDetector`'s
  own `LEADER_GRACE`, a structurally separate mechanism/id-space that
  needed the same kind of post-election patience).

  **`Metadata` is `DRIVER_APPLIED` (ADR 0038): the driver is split into a
  consensus loop (`drive`, no engine I/O — services heartbeats regardless
  of engine speed) and an async apply task (`meta_apply_loop`/
  `meta_apply_and_compact`, the sole owner of mutable `Metadata`).** See
  ADR 0038 for the full mechanics; four gotchas that aren't in the ADR
  text: (1) the apply task seeds its watermark from the **engine's own
  `_applied_index` key, not `core.last_applied()`**, which can understate
  what the engine already durably holds; (2) **every reader now reads
  `cache`, never the core** (`metadata()`/`members()`/`placement_view()`)
  — `reconcile_loop`/`detect_loop` still read leadership/term off the core
  (a consensus-level fact) but the placement view off `cache`; (3) the
  incremental `WatchMetadata` delta ring (`delta_ring.rs`) is pushed
  **before** bumping `MetadataWatch` in the same apply pass, so a watcher
  woken by that bump always finds the ring already populated; (4) **the
  apply task's one-time startup seed (engine scan + `_applied_index`
  read + `cache`/`engine_applied`/`watch` publish — `meta_apply_seed`) runs
  inline in `drive`
  before its first tick** (issue #1024, ADR 0038's 2026-09-21 amendment)
  — so `is_leader()` implies the durable `Metadata` is published, and a
  restarted node can never be leader over `Metadata::default()` /
  watermark 0 while its scan is still in flight. Do not move the seed back
  into the spawned loop, and do not gate on leadership as a proxy for
  metadata readiness anywhere the two could be reordered again. `start`/
  `start_with_metrics` **require** a `StorageEngine` — there is no
  engine-less control-plane deployment shape.

- **`delta_ring.rs`** (ADR 0038) — the apply task's bounded, per-node,
  best-effort in-memory ring of [`mirror::KeyWrite`] deltas keyed by Raft log
  index. Pure (no `Env`, no I/O); `push`/`clear`/`writes_since(last_seen,
  upto)` are its whole surface. Bounded by **bytes alone** (`max_bytes`;
  `DeltaRing::default` is 4 MiB, ~7000 single-tablet deltas; no entry-count
  cap since issue #1191 -- it made a 10k-tablet drain overflow the ring),
  oldest evicted first — except a push never evicts the entry it just inserted,
  even if that single entry alone exceeds `max_bytes` (discarding your own
  freshest entry would defeat the ring's purpose). **`writes_since`'s
  contiguity check is subtle at the boundary: `last_seen + 1 ==
  front().index` is *not* a gap** (the caller's very next needed index is
  exactly the ring's oldest retained entry) — only `last_seen + 1 <
  front().index` is (see the unit tests' `byte_bound_eviction_from_one_huge_
  entry`). Unit-tested directly; `node.rs`'s own white-box apply-task tests
  and `tests/watch_deltas.rs` prove it wired up correctly against a real
  `RaftNode`.

- **`schema.rs`** — the replicated **table-schema catalog** (ADR 0013), all
  plain data (no I/O/clock/RNG): `TableSchema`, `ColumnType`,
  `SchemaCatalog`, `IndexDef`/`IndexKind`/`IndexProjection` (the replicated
  GSI/LSI *shape*, not its entry data), `StreamSpec` (a table's
  DynamoDB Streams config, ADR 0042 §2/§4), and `TtlSpec` (a table's
  DynamoDB-style TTL config, ADR 0051: just `attribute_name` — the item
  attribute holding an absolute Unix epoch second; the control plane never
  interprets an item, so it stores only the declaration). See the module's
  own doc comments for the type/accessor inventory. **`StreamViewType` is a
  read-time projection only** — a shard record always stores both images
  regardless (ADR 0043), so a view-type change never needs a backfill.
  **`TtlSpec` mints no identity label** (unlike `StreamSpec`'s `label`), so
  `MetaCommand::SetTableTtl`'s idempotency rule is the opposite of
  `SetTableStream`'s: re-enabling with the same attribute is a `NoOp`, and
  changing the attribute in place (no disable/re-enable round trip) is
  `Applied` — see the variant's own doc before copying `SetTableStream`'s
  shape for a future replicated-config command that also has no label.
  **`TableSchema::tags: BTreeMap<String, String>`** (roadmap W-06, DynamoDB
  `TagResource`/`UntagResource`/`ListTagsOfResource`) is a third shape,
  neither `StreamSpec`'s label-carrying nor `TtlSpec`'s no-label-single-
  value one: it **merges** rather than replaces, so `MetaCommand::
  TagResource`/`UntagResource`'s apply arms are per-key set/remove, and
  (unlike `SetTableTtl`) a caller checking whether its own write committed
  must compare per-key membership, never the whole map — see
  `docs/engineering-lessons.md`'s entry on this for the general form.
  `Metadata::table_tags` mirrors `table_ttl`/`table_pitr`'s read-accessor
  shape (empty map rather than `None` for a known table with no tags, since
  a tag set has no "disabled" state to distinguish from "empty").

  **`IndexDef` carries `hash_attribute_type`/`sort_attribute_type: Option<
  ColumnType>` (issue #319/W-05)** — the DynamoDB `AttributeType` an
  index's own hash/sort key attribute was declared with, resolved by
  `animus_dynamo::schema::index_to_control` from a `CreateTable`/
  `UpdateTable` call's own `AttributeDefinitions` when the caller supplied
  one; `#[serde(default)]`, `None` for a pre-existing definition or an
  attribute nobody ever declared a type for (still renders `DescribeTable`'s
  honest `S` placeholder, never a fabricated type). Every one of this
  struct's ~24 existing construction sites across this crate, `animus-node`,
  `animus-test`, and `animusd`'s tests needed both new fields added —
  compiler-enumerated via `error[E0063]`, the same fan-out pattern root
  `CLAUDE.md`'s "a future 8th port" entry describes for `RoleAddrs`.

- **`persist.rs`** — `WalRecord`, `PersistedState` (durability/recovery; the
  write/compact/recover flow is diagrammed in `docs/wal.md`). **`Metadata` is
  `DRIVER_APPLIED` (ADR 0038), so its WAL `Snapshot` record's `metadata` field
  is always the meaningless `Metadata::default()`** (the real durable state
  lives in the system-keyspace engine). An earlier blob-reuse snapshot encoder
  (`encode_snapshot_record_from_blob`/`RaftCore::encoded_wal_image`) that
  serialized an in-core state machine's snapshot once instead of twice was
  deleted (unreachable since ADR 0038 made every real state machine in this
  workspace `DRIVER_APPLIED`, so its own `!S::DRIVER_APPLIED` assert could
  never pass outside a toy test machine) — the live compaction path
  (`node.rs`'s `meta_apply_and_compact`) has only ever called plain
  `wal_image()`/`encode_record`.

  **Every WAL line carries a per-record CRC32 checksum (issue #495)**:
  `<crc32 as 8 lowercase hex chars>:<tag+payload>\n`, checked in
  `format::decode_lines_extent` before the JSON is ever parsed. Before this, the
  newline-terminated-`serde_json` framing had no way to distinguish a
  bit-flip that happened to keep a record's JSON syntactically valid (e.g.
  a digit inside a packed numeric field) from a legitimate value — it
  decoded successfully into a silently wrong record instead of a decode
  error, confirmed to reach a hard panic once such a record applied past
  `animus_cp_data::assert_ts_monotonic` (`docs/engineering-lessons.md` has
  the full account). **A checksum failure is a torn tail only if no durable
  sync marker proves otherwise (issue #1132, `CWL1`/`SWL1` v2).** Until v2,
  `decode`/`decode_tagged` stopped at the first bad record anywhere and
  silently dropped it plus everything after, so rot in an early line lost
  acked history. v2 writers **piggyback** a `!sync:<N>` marker line
  on the round after every successful `fsync` (`persist::SyncMarkerState`; `N` =
  live file length = the marker's own offset; see the piggyback note at the
  end of this file), and `format::decode_lines_extent` returns
  `FormatError::MidFileCorruption {offset, durable_to}` for a bad line that
  starts before the greatest valid marker (it keeps scanning past the first
  bad line for markers, so a rotted first line cannot hide the proof). A bad
  line at or after the last marker is still a tolerated tail; a marker-less
  (v1) file keeps the old lenient rule. **Do not "simplify" this to the LSM
  WAL's "a valid line follows" resync proof**: a persist round appends N lines
  and syncs once, and `corrupt_on_crash` flips a byte anywhere in the kept part
  of that un-synced region, so a correct writer plus a crash yields "bad line,
  valid line" (72/300 seeds); see
  `docs/lessons/testing/2026-10-01-a-positional-torn-tail-proof-needs-a-durable-sync-boundary.md`.
  **Writers repair on open**: `PersistedState::recover` (control + per-group
  WAL) and `SharedWal::open` cut a torn tail back with `Disk::replace` before
  any append; without it the next appends sit after garbage and the next
  recovery refuses the file. The marker is prepended to the NEXT round's single
  append under the same lock (so its offset is exact), never its own append. Tests: `tests/it/wal_midfile_corruption.rs`. Residual: the
  latest round has no durable marker until the next sync; a disk that lied
  about `fsync` can now fail loudly. Corruption of a CRC-valid line's
  *payload* was always loud (`Malformed`). No back-compat for a pre-checksum
  WAL file (pre-baseline). **`SWL1` (the `SharedWal` file) is v2 too**:
  `SharedWal::flush` prepends the pending marker to the next tagged
  `Append`-batch's single append and sets the pending flag after that batch's
  sync (typed/tagged API only; the raw untyped `append` the fsync bench uses
  neither takes nor sets one; a failed append/sync and a `Compact` clear it), `SharedWal::open` repairs a torn tail via
  `decode_tagged_with_extent` + `repair_tail` and maps `MidFileCorruption` to
  `InvalidData` naming the offset. A `Compact` (`Disk::replace`) writes no
  marker (its file is rebuilt from records; markers never survive a rewrite,
  which is what keeps every marker's offset exact). Tests:
  `tests/it/shared_wal_midfile_corruption.rs`.

- **`detector.rs`** — `FailureDetector` (ADR 0012): a pure, unit-tested
  interval+timeout liveness detector. No clock, no RNG.

- **`shared_wal.rs`** — `SharedWal<C, S>` (ADR 0028): a multi-tenant WAL I/O
  coordinator that serializes concurrent tablet WAL writers into one file
  with coalesced `append`+`sync`. **Wired into `animus-cp-data`'s persist
  path behind `--shared-wal`/`--no-shared-wal`/`cluster_settings.shared_wal`
  since C-05 PR 2 (2026-09-06) — additive default OFF; C-05 PR 3
  (2026-09-06, same day) is the cutover that flips the default ON**, the
  identical two-step shape C-02 (heartbeat batching) used — see `crates/
  animusd/CLAUDE.md`'s "Shared WAL" section for the flag/default/opt-out
  detail and the real-thread liveness proof this cutover added
  (`tests/shared_wal_liveness.rs`). Two APIs: the original raw, untyped `append`/
  `compact` pair (unchanged — still what `benches/wal_fsync_bench.rs`
  measures directly) and a **tagged, group-aware** one added by PR 2 —
  `append_tagged`/`compact_group`/`forget`/`open`/`recovered_state`,
  backed by an in-memory `group_tails: BTreeMap<TabletId, Vec<WalRecord<C,
  S>>>` cache mutated in the same critical section as each op's own queue
  enqueue (the property the round/ack and GC arguments both rest on — see
  the type's own module doc for the full "Two APIs"/"Recovery / GC
  contract" account). **A tolerated (halted-gated) failure now rolls that
  mutation back rather than leaving it permanent (issue #838, fixed
  2026-09-14)**: the eager-at-enqueue mutation is correct and load-bearing
  for the FIFO ordering argument, but it is not itself a durability claim
  — `submit_with_mutation` also snapshots the mutated tablet's own
  `group_tails` entry from immediately before `mutate` runs
  (`GroupTailsUndo{tablet, previous}`, carried on the queued `Pending`),
  and `drive()`'s failure branch applies every batch member's own undo, in
  **reverse** enqueue order (the LIFO unwind a batch coalescing several
  `append_tagged` calls for the SAME tablet needs to land back on the
  pre-batch state). Before this fix, a tolerated failure's phantom
  mutation survived to be durably written out by a completely different,
  healthy tablet's own next `compact_group`/`forget` whole-file rewrite —
  see ADR 0028's matching 2026-09-14 amendment and `docs/engineering-
  lessons.md`'s entry for the full incident and the general "eager for
  ordering is not the same claim as final" lesson. Regression:
  `crates/animus-cp-data/tests/sharedwal_fault_corpus.rs`'s cell (e).
  **A tolerated `sync`-only failure's own buffered bytes are now repaired
  before `drive()` can hand the file to the next queued op (issue #883,
  fixed 2026-09-15)**: `#838`'s undo above is a `group_tails` (in-memory
  bookkeeping) fix and has nothing to say about `flush`'s own `Append`
  branch, where `env.append` succeeding before the round's own `env.sync`
  fails leaves those bytes genuinely sitting in the file's un-synced
  buffered region — `Disk::append`/`Disk::sync` are two independently
  observable physical steps, and a failed `sync` does not retroactively
  un-write bytes an earlier `append` already buffered. Left in place, a
  completely different, healthy tablet's own next **ordinary** (not even
  compacting) `append_tagged` round would extend the SAME buffered
  region, and that tablet's own successful `sync` would durably commit
  the whole thing, doomed bytes included. `flush` now repairs this
  itself on a tolerated `Append`-batch `sync` failure: read the file
  back, confirm its tail is exactly the bytes this round itself just
  appended, and atomically `Disk::replace` the file with everything
  before that tail — caller-agnostic (no `Serialize` bound needed, so it
  covers the raw/untyped API too), no I/O added on the happy path,
  best-effort (a repair failure leaves the caller with the same original
  `sync` error as before this fix). See ADR 0028's matching 2026-09-15
  amendment for the alternatives rejected. Regression:
  `crates/animus-cp-data/tests/sharedwal_fault_corpus.rs`'s cell (f),
  which needed a new `DiskConfig::set_sync_error_prob` knob in
  `animus-sim` (every existing knob fires uniformly across every disk
  op, so none could fail only a `sync` while leaving the repair's own
  immediate `read`/`replace` free to succeed).
  `physical_write_count()` is a plain running counter
  of completed physical writes (append-batches and rewrites alike) —
  the coalescing-observability primitive a caller (or a test) reads
  before/after a burst to measure the win directly, without needing a
  `MetricsHandle` threaded through this coordinator (`animus-cp-data`'s
  own `Metric::CpSharedWalSyncs`/`CpSharedWalGcRewrites` are recorded from
  its caller side, using this as the underlying signal).
  **Gated and confirmed worth it on real disk (C-05 PR 1, 2026-09-06)**:
  `crates/animus-cp-data/benches/wal_fsync_bench.rs` measures the raw API
  directly against real `ProdEnv` I/O — on this host's real block-device-
  backed filesystem, a burst across K=128 groups costs ~10.5–11.2ms p50 as
  K separate per-group fsyncs vs. ~1.4–1.6ms p50 routed through
  `SharedWal::append` into one file, with the measured fsync count
  dropping from 128 to ~2. See `docs/design/shared-wal-fsync-benchmark.md`
  for the full method/numbers and ADR 0028's 2026-09-06 amendments (both
  PR 1's benchmark and PR 2's wiring) for the full design record —
  including the round/ack semantics, the GC policy and its bound, the
  flag shape, and layout-mismatch handling. See `crates/animus-cp-data/
  CLAUDE.md`'s own C-05 PR 2 entry for the persist-path wiring itself.

- **`Metadata` tablet index** (issue #1192, `meta.rs`) — private
  `#[serde(skip)]` `TabletIndex` (table -> ordered tablet ids), equality-neutral,
  never serialized. All in-crate `tablets` inserts/removes go through
  `insert_tablet`/`remove_tablet`; readers trust the index only when its
  recorded count equals `tablets.len()` (else scan), `CreateTablet` rebuilds
  lazily. After editing the public `tablets` map directly call
  `rebuild_tablet_index()`. `next_free_tablet_id` uses `keys().next_back()`.
  `Metadata::rebalance_batch` = N x `rebalance` + apply in one pass
  (`animus_placement::rebalance_plan`); the leader tick still uses the
  one-move `rebalance`.
- **`syskv.rs`** (ADR 0038) — the control plane's reserved **system keyspace**
  key encoding: pure functions, no I/O. `RESERVED_NAMESPACE =
  "__animus_system"` is the top-level namespace no user table/keyspace may
  claim; one `EntityKind` per `Metadata` collection (ADR 0044 dropped
  `Merged`/`AbsorbedBy` along with tablet merge), each with a typed
  `*_key`/`decode_key` helper pair used by the mirror's own engine-scan
  path (`mirror::rebuild_metadata_from_engine`) — see the module doc for
  the full type list.

  **`is_reserved_name` matching is a case-sensitive prefix test** (exact
  match *or* merely prefixed, e.g. `__animus_system_backup`) — a combined
  node's mirror writes directly through this same already-globally-
  namespaced engine with no further `StorageScope` wrapper, and a prefix
  match is the collision that scheme cannot tell apart from a real system
  key. Called from both `Metadata::apply`'s `CreateTableSchema` arm
  (state-machine-level gate) and the DynamoDB wire edge's client-side
  validation (surfaces as an immediate error instead of an opaque
  commit-wait timeout) — same two-layer idiom the duplicate-table check
  uses.

  `reserved_scan_bounds() -> (Vec<u8>, Vec<u8>)` is **the load-bearing
  bound the admin endpoint scans with instead of
  `StorageEngine::entries()`**, which would scan the whole engine (every
  user table's data too, on a combined node sharing it with the CP data
  plane, ADR 0028). See `docs/engineering-lessons.md` for why this must
  never be "simplified" to `entries()`.

- **`mirror.rs`** (ADR 0038) — the apply task's write-derivation
  (`apply_and_derive_mirror`) and restart-rebuild
  (`rebuild_metadata_from_engine`) logic; see the module doc for the split.

  **`apply_and_derive_mirror` has an explicit match arm for every
  `MetaCommand` variant, no wildcard** — a future variant fails to compile
  here until its mirror behavior is a deliberate decision. It takes
  `&mut Metadata` (not just post-apply state) **because `DropTableTablets`'s
  derived deletions depend on identities gone by the time `apply`
  returns** (its dropped-tablet-id set — the dual `MergeTablets` case this
  once also covered was removed by ADR 0044, and the legacy
  `cp_member_addrs` prune this once also covered was removed by ADR 0073
  Phase 0) — diffing this way, rather than re-deriving the pruning
  predicate a second time, avoids the "two places must agree on a gating
  rule" hazard this crate's engineering practices warn about.

  `apply_key_write` is the single decode implementation shared by the
  bulk-rebuild and the incremental-delta consumer path (`animusd`'s
  `RemoteControlClient::observe_delta`), so they can't drift. Tested by
  this module's own unit tests, `tests/apply_engine.rs`'s `SimEnv`
  differential oracle, and `animusd`'s `tests/control_mirror_restart.rs`
  (a real `ProdEnv` restart).

## Versioned formats (ADR 0073 Phase 0)

**Phase 1 dispatch (P1-C layer 1, 2026-09-30):** `unwrap`/`decode_lines` return
the version and every caller now uses it: `persist::dispatch` holds one
`match version { 1 => .., found => format::unsupported_version(tag, found) }`
body decoder per format (`wal_record` for `control-wal`, `shared_wal_line` for
`shared-wal` — its only decode site is `PersistedState::decode_tagged`, here,
not in `animus-cp-data` — and `snapshot_body` for `control-snapshot`, used by
`raft.rs`'s InstallSnapshot install and `node.rs`'s `decode_syskv_image_bytes`).
A bound-and-dropped `_version` is a review failure. `control-wal` is now v2
(#1132): `dispatch::wal_record` has `1 => legacy::v1::wal_record`, `2 =>` current
(the record payload shape is unchanged; v2 adds marker lines the line decoder
consumes), with a `cfg(test)` v1 legacy encoder anchoring the v1 fixture
(ADR 0073 "Phase 1 design" checklist). Do not change the `format.rs` helpers'
signatures (`unsupported_version` is an addition).

**P1-C (metadata):** `Metadata::from_json` dispatches with `match` on the peeked `"v"`; `Metadata`'s serde default on `"v"` deliberately stays (frozen `control-wal`/`shared-wal`/`control-snapshot` fixtures embed a `"v"`-less `Metadata`; see the field's doc). The fixture test is per-version (name-derived version, per-version expected value, panics on an unrecognised one).

**`format.rs`** is the shared tagged-envelope convention Phase 0 workstream
B introduced, and the one workstream C (`animus-cp-data`) reuses rather
than inventing a second "envelope wraps an inner payload" scheme for the
same problem (see `docs/adr/0073-upgrade-compatibility.md`'s Phase 0
conventions and workstream table). Pure, no `Env`/I/O/`HashMap` — a format
tag plus two independent framing shapes:

- **`FormatTag { magic: [u8; 4], version: u8, name: &'static str }`** —
  `Copy`, `Debug`, const-constructible. `version` is the version an encoder
  using this tag currently writes; a decoder accepts `1..=version`. Every
  format defines its own `pub const FormatTag`, e.g. this module's own
  [`persist::CONTROL_WAL`] (magic `CWL1`, version 1).
- **`FormatError`** — one enum shared across every format in the codebase,
  not one per format: `PreBaselineFormat { format }` (no/unrecognized
  magic — pre-baseline data, or garbage), `UnsupportedFormatVersion {
  format, found, max_supported }` (right magic, version `0` or newer than
  this build knows), `Malformed { format, detail }` (right magic + a
  supported version + a valid checksum, but the payload itself doesn't
  decode — real corruption or a decoder/encoder bug, always loud). Manual
  `Display`/`std::error::Error` (this crate carries no `thiserror`
  dependency).
- **The binary envelope — `wrap`/`unwrap`**: `magic(4) || version(u8) ||
  payload`, the shape already proven by the LSM manifest (`CMF1`) and the
  encryption envelope (`ADE1`, both `animus-env`). For a self-contained
  blob with no internal line framing of its own — [`persist::
  CONTROL_SNAPSHOT`] (below) is this shape's own user, wired in the PR
  after the one that landed `format.rs` itself.
- **The line envelope — `encode_line`/`decode_lines`**: `<crc32 as 8
  lowercase hex chars>:<magic(4 ASCII)><version as 2 lowercase hex
  digits><payload>\n`, the CRC (`crc32fast::hash`) covering everything
  after the colon (magic + version + payload). **The hex-rendered version
  is the one deliberate deviation from a raw `u8` byte** — a raw version
  byte can equal `\n` itself (version `10` = `0x0A`), which would corrupt
  this format's own line delimiter; two lowercase hex digits keep the
  *value* space at `0..=255` like every other tag in this codebase while
  making that collision structurally impossible (every hex digit is ASCII
  `[0-9a-f]`, none of which is `\n`). `wrap`/`unwrap` has no line delimiter
  to protect, so it keeps the ADR's plain raw-byte shape.
- **Decode semantics (both shapes), never a panic**: a **torn tail** (a
  write cut short by a crash — no `:` separator, a non-8-hex-digit prefix,
  a CRC mismatch, or a body too short to hold `magic + version` once the
  CRC does check out) **stops decoding silently**, returning whatever was
  collected before it, **unless a v2 sync marker proves the bad line was
  already durable** (`MidFileCorruption`; `BadSyncMarker` for a marker not at
  its own offset — see the persist.rs entry above) — never an `Err` otherwise, since a torn/un-fsynced write was
  never acknowledged either way (durable-before-visible, ADR 0009), so
  recovering it or not is equally safe. A **CRC-valid line with the wrong
  magic** is `Err(PreBaselineFormat)` — exactly what a pre-baseline,
  untagged record looks like to a post-baseline decoder. A **CRC-valid,
  correctly-tagged line with an unsupported version** is
  `Err(UnsupportedFormatVersion)`.

**`persist::CONTROL_WAL`** (magic `CWL1`, **version 2** since #1132; v1 is
`dispatch::legacy::v1`, fixture `control-wal/v1.bin`, v2 fixture
`control-wal/v2.bin` with markers) is what
`PersistedState::encode_record`/`PersistedState::decode` use via
`format::encode_line`/`format::decode_lines` — replacing the two-generation
"a reader distinguishes them structurally, not by a tag" scheme ADR 0073's
own format inventory described (**that description was already stale by
the time this PR read it**: the code had already dropped the unchecksummed
predecessor format with no structural sniff left to remove — see the ADR's
own "Workstream B as-built" amendment). `decode` now returns
`Result<Vec<WalRecord<C, S>>, FormatError>`: a torn tail is `Ok` with a
shorter prefix (unchanged recovery behavior); a pre-baseline/unrecognized-
version/malformed-payload WAL is a loud, named `Err`, never silently
treated as an empty log. **This tag applies to `animus-cp-data`'s own
non-`SharedWal` per-group WAL too** — its fallback persist path
(`--no-shared-wal`) is the *same* generic `PersistedState<C, S>` defined
here, just instantiated `C = KvCommand`/`S = KvState`; there is no second
WAL-line codec for that crate to keep in sync. **`encode_tagged_record`/
`decode_tagged` (the `SharedWal` outer `Line{tablet, record}` envelope)
are `persist::SHARED_WAL_TAG`** (magic `SWL1`, version 2 since #1132, ADR 0073 workstream
C) — the same `format::encode_line`/`decode_lines` shape as `CWL1`, payload
`{"tablet":..,"record":..}` `serde_json` whose inner `record` is the same
`WalRecord<C, S>` shape (not a `codec.rs` payload). `decode_tagged` returns
`Result<_, FormatError>`: a torn tail/CRC-failed line stays a silent stop
(`Ok(prefix)`); pre-baseline/unknown-version/CRC-valid-but-bad-JSON
(`Malformed`) are loud, and `SharedWal::open` maps them to `InvalidData`.
(`SWL1` is **version 2** since #1132: sync markers, `legacy_shared::v1`, fixtures
`shared-wal/v1.bin` + `v2.bin`.) The old private `encode_checksummed_line`/`verify_checksummed_line` are
deleted. **`shared_wal.rs` lives in this crate (`animus-control`), not
`animus-cp-data`, despite the ADR's workstream table listing the
`SharedWal` envelope under workstream C** — grep before assuming a format
lives in the crate that "owns" it. Fixture:
`tests/fixtures/formats/shared-wal/v1.bin`.

**Golden fixture**: `tests/fixtures/formats/control-wal/v1.bin` — one of
each `WalRecord<MetaCommand, Metadata>` variant, deterministic content only
(fixed constants, `Metadata::default()` — see `tests/format_fixtures.rs`'s
own module doc for why the embedded `Metadata` is deliberately minimal: a
later PR in this same stack adds a `"v"` field to `Metadata`'s JSON shape
that serde-defaults to 1 when absent, so this frozen fixture still decodes —
a checked-in fixture may never be edited once merged).
`tests/it/format_fixtures.rs` has the decode/round-trip tests plus the
`#[ignore]`d `generate_fixture_control_wal` generator (`cargo test -p
animus-control --test it format_fixtures::generate_fixture_control_wal --
--ignored`) — refuses to overwrite an existing fixture file; bump
`CONTROL_WAL::version` and add a new one instead.

**`persist::CONTROL_SNAPSHOT`** (magic `CSN1`, version 1) is the
[`format::wrap`]/[`format::unwrap`] binary envelope wrapped around **the
bytes a control-plane `InstallSnapshot` transfer carries** — a single tag
covering two distinct producers/consumers (see the constant's own doc for
the full account):

- The real, `DRIVER_APPLIED` control plane's actual payload: `node.rs`'s
  `syskv_image`/`install_syskv_image` build/consume it, wrapping/unwrapping
  the `serde_json`-encoded `Vec<(key, value-or-tombstone, version)>`
  system-keyspace image — **never a serialized `Metadata` blob** (`Metadata`
  is `DRIVER_APPLIED`, so `RaftCore::metadata` is a meaningless placeholder;
  see this file's `node.rs` entry above). The pure `#[doc(hidden)] pub`
  `encode_syskv_image_bytes`/`decode_syskv_image_bytes` pair does the
  wrap/unwrap itself (no `Env`/engine needed) so `tests/format_fixtures.rs`
  can build/decode a golden fixture directly.
- `RaftCore`'s own generic `!S::DRIVER_APPLIED` fallback
  (`raft.rs`'s `snapshot_upto`/`recovered`/`handle_install_snapshot`), which
  wraps `serde_json::to_vec(&self.metadata)`/`serde_json::from_slice::<S>`
  directly. In this workspace this branch is exercised **only** by the toy
  test state machine (`tests/generic_state_machine.rs`'s `KvStore`) — every
  real `S` here is `DRIVER_APPLIED`. Wrapped for consistency (one envelope
  for "the bytes an `InstallSnapshot` transfer carries," not two formats
  that happen to look similar), not because production traffic exercises it
  today.

**`install_syskv_image`'s decode-failure behavior is deliberately
asymmetric with `merge_batch`'s pre-existing one**: a `CONTROL_SNAPSHOT`
envelope failure (pre-baseline/untagged bytes, an unsupported version, or a
malformed JSON body) is logged at `error`, installs nothing and **halts the
node** (sets `halted`, returns `false`) — **never a panic**, even while the
driver is not halted. Halting (not skipping) is required: `pending_install`
is only set after the core has already adopted the snapshot, so skipping the
install would leave the node running with its engine silently behind its own
Raft state, and nothing re-sends the transfer. A `merge_batch` (real
engine-write) failure keeps its original halted-gated-panic discipline
unchanged: tolerated only while `halted` is set, a hard panic otherwise. `raft.rs`'s own generic-path decode failure
(`handle_install_snapshot`) keeps its **pre-existing** behavior exactly:
logged at `error`, then `InstallSnapshotResp { last_index: 0, next_offset:
0 }` — telling the leader to restart the transfer, never a panic (this
path never had one to begin with).

**Golden fixture**: `tests/fixtures/formats/control-snapshot/v1.bin` — a
small, deterministic system-keyspace image (fixed keys built from the real
`syskv` key helpers, fixed values, fixed versions, including one tombstone)
wrapped via `encode_syskv_image_bytes`. Same `tests/format_fixtures.rs`
file, extended with `decodes_every_checked_in_control_snapshot_fixture_
structurally`/`control_snapshot_round_trips_through_encode_and_decode`/the
`#[ignore]`d `generate_fixture_control_snapshot` generator — same
refuses-to-overwrite discipline as `control-wal`'s.

**`Metadata`'s own top-level `"v": <u32>` field (ADR 0073 Phase 0 workstream
B PR 4)** — the `serde_json` "Phase 0 conventions" shape (a plain field, not
a `format::wrap`/`encode_line` envelope, since every real `Metadata` value
is already a single top-level struct — see the ADR's Phase 0 conventions
section for why this format group gets a different shape from `CWL1`/
`CSN1`). `meta::METADATA_VERSION` (currently `1`) is both the value a fresh
`Metadata` is constructed with (`Metadata::default`'s manual impl — no
longer `#[derive(Default)]`, since `version` must always be the current
constant, never `0`) and the highest a decoder accepts. `#[serde(rename =
"v", default = "metadata_v1", deserialize_with = ..)] pub version: u32` —
an absent `"v"` defaults to **1** under plain serde (see the control-wal
paragraph below for why), and a present `0`/`> METADATA_VERSION` is rejected
by the validator (untyped serde error). `Metadata::from_json(bytes)
-> Result<Metadata, format::FormatError>` is the ADR-shaped decode path for
untrusted bytes: it peeks `"v"` via a small internal struct first, so a
missing field is `FormatError::PreBaselineFormat` and an unrecognized
(`0` or `> METADATA_VERSION`) one is `FormatError::UnsupportedFormatVersion`
(`found`/`max_supported` are `u8` on that variant — a `"v"` too large to fit
saturates to `u8::MAX`, a version that large already being nonsensically far
past what this build could support) — only a structurally malformed body
past that point is `FormatError::Malformed`. **This versions `Metadata`'s
JSON *shape* only** — see the very next paragraph for why the system-keyspace
mirror (the real durable state, since `Metadata` is `DRIVER_APPLIED`, ADR
0038) needed an entirely separate signal. The `animusd` DynamoDB-adjacent
admin `Status` wire response happens to carry a `Metadata` value (and so
picks up `"v"` for free through the same `Serialize` impl) but that is
incidental — **wire versioning of the `Status`/admin surfaces themselves is
Workstream D's scope, not this one's**; nothing here gates or interprets
that field on the wire.

**The system-keyspace mirror's own format-version row
(`mirror::SYSKV_FORMAT_VERSION_COUNTER`, an `EntityKind::Counter` row named
`"syskv_format_version"`, `mirror::SYSKV_MIRROR_VERSION = 1`)** — a
*second*, independent version signal, and the reason is load-bearing, not
redundant: since `Metadata` is `DRIVER_APPLIED` (ADR 0038), its own
`Serialize`/`Deserialize` impl — and so its new `"v"` field — is **never**
what actually reaches the real system-keyspace engine on the production
path (only the WAL's always-meaningless `Metadata::default()` snapshot
record, and the toy non-`DRIVER_APPLIED` test state machine, ever serialize
a real `Metadata` value at all). A type's own version field can only version
storage that actually serializes the type; this storage never does. See
`docs/lessons/code-patterns/2026-09-28-a-types-own-version-field-does-not-
version-storage-that-never-serializes-the-type.md` for the general lesson.
`mirror::syskv_format_version_key()`/`mirror::put_syskv_format_version()`
are written **unconditionally** (idempotent — the engine's per-key LWW makes
a repeat write of the same value a no-op) on every durable apply-task batch,
alongside the pre-existing `_applied_index` watermark
(`node.rs`'s `meta_apply_and_compact`) — but is **excluded from the delta
ring** (`delta_ring.rs`): it is mirror-internal bookkeeping, not part of
`Metadata`, and a `WatchMetadata` consumer has no use for it.
`mirror::rebuild_metadata_from_engine` now returns `Result<Metadata,
mirror::RebuildError>` (`RebuildError::Storage(StorageError)` for a real
backend fault; `RebuildError::Format(format::FormatError)` for the version
row's own check) instead of a bare `Result<Metadata, StorageError>`: a
**non-empty** reserved keyspace with no version row is
`FormatError::PreBaselineFormat { format: "syskv-mirror" }` (every write the
real apply task makes carries the row, so its absence means pre-baseline
on-disk state); an unrecognized version is
`FormatError::UnsupportedFormatVersion`; a genuinely **empty** keyspace
(a brand-new node's first-ever boot) is `Ok` — nothing to check yet. The
rebuilt `Metadata`'s own `version` field is always `METADATA_VERSION`
regardless (this row never feeds back into it — `apply_put`'s
`EntityKind::Counter` arm doesn't recognize this counter's name, so it's
silently skipped during an ordinary rebuild scan, exactly like any other
mirror-internal key would be). **Both of `rebuild_metadata_from_engine`'s
two real call sites (`node.rs`'s `meta_apply_seed`, the apply task's
one-time startup seed, and `meta_apply_and_compact`'s post-`InstallSnapshot`
rebuild) give a `RebuildError::Format` the established halt-not-panic
treatment** (log the named error at `error`, `halted.store(true, SeqCst)`,
return without advancing anything) — the identical discipline
`install_syskv_image`'s own decode-failure branch already established two
PRs up this same stack; a `RebuildError::Storage` at either site keeps the
pre-existing hard panic (a real backend fault this early means the engine
itself is unusable, not a format problem). **Golden fixtures (ADR 0073 Phase 1, P1-C layer 3)**: the row's value bytes are
`tests/fixtures/formats/mirror-version/v1.bin` (8-byte big-endian `1`), and
every `EntityKind` has its own value fixture under
`tests/fixtures/formats/mirror-entities/<EntityKind::as_str()>/v1.<ext>`
(`.json` for the JSON-valued kinds; `.bin` for `counter`, an 8-byte
big-endian `u64`, and for `index_backfill`/`pitr_base_backup`, whose value
is an always-empty presence marker, so those two fixtures are **zero-byte
files by design**). The fixture is the value bytes only; the key is re-derived
from the real `syskv` key helpers. `tests/format_fixtures.rs` generates them
from a fixed `MetaCommand` script run through `apply_and_derive_mirror` (so
the bytes are what the real encoder wrote, one representative non-trivial row
per kind, including a directed-Placing `split_placing` row), decodes each
through `apply_key_write`/`rebuild_metadata_from_engine` with a `match` on the
file-name version (an unrecognised version panics), and requires a fixture for
`SYSKV_MIRROR_VERSION` in every kind directory. **Adding an `EntityKind`
variant**: the exhaustive matches in that file (`kind_witness`, `v1_entity`)
stop compiling, `ALL_KINDS` and the scenario need the new kind, and
`every_entity_kind_has_a_fixture_for_the_current_version` fails until its
fixture directory exists (generate with the `#[ignore]`d
`generate_fixture_mirror_entities`). The decoders (`apply_put`) take no
version themselves, but the mirror version is a real dispatch in
`rebuild_metadata_from_engine` (P1-C): `match found_version { 1 =>
rebuild_metadata_v1(..), v => unsupported-version error }`, so a v2 layout
adds an arm there, moves the v1 body and its `apply_put` shapes to a frozen
`legacy`, and keeps the v1 fixtures decoding.

**Golden fixture**: `tests/fixtures/formats/metadata/v1.json` — a small,
deterministic `Metadata` built by *applying real `MetaCommand`s* through
`Metadata::apply` (two members, a tablet with a placement policy, and a
table schema — never hand-constructed field-by-field, which could silently
drift from what `apply` actually produces), fixed constants only. Same
`tests/format_fixtures.rs` file, extended with
`decodes_every_checked_in_metadata_fixture_structurally`/
`metadata_round_trips_through_encode_and_decode`/
`metadata_fixture_carries_the_v_field`/the `#[ignore]`d
`generate_fixture_metadata` generator — same refuses-to-overwrite discipline
as `control-wal`'s/`control-snapshot`'s.

**`control-wal/v1.bin` stays valid (frozen) via `Metadata`'s `"v"` serde
default.** That fixture embeds a `WalRecord::Snapshot { metadata:
Metadata::default(), .. }` serialized before `"v"` existed; a checked-in
fixture is never edited, so plain serde decoding defaults an absent `"v"` to
1 (`meta::metadata_v1`). Sound because pre-baseline detection is the
envelope's job (CWL1/CSN1 magic), a `Metadata` inside a tagged v1 envelope is
post-reset by construction, and v1 is the only untagged `Metadata` schema
that ever existed. **Lesson: a fixture that embeds a nested versioned type
freezes that type's absent-field semantics once merged.**

## Key invariants

- **Boot-time genesis-vs-wiped-restart check (ADR 0009's 2026-09-15
  amendment, issue #667 — P0 Raft safety).** A `RaftCore` whose persisted
  state replays empty (`node.rs`'s `drive`, the branch that keeps the
  fresh `RaftCore::new` rather than calling `RaftCore::recovered`) never
  grants a real vote or campaigns (`RaftCore::cluster_check_pending`/
  `refused_as_voter`) until `begin_cluster_check`'s peer probe round
  (`RaftMsg::ClusterProbe`/`ClusterProbeResp`) resolves whether this is a
  genuine first-ever bootstrap/ADR 0060 growth join (safe — the config a
  responding peer already has committed does not yet name this node id as
  a voter) or an already-established voter's disk wiped clean (unsafe —
  the peer's config already does; refuse permanently, re-admit only
  through the learner/rejoin path, ADR 0032/0058). Gates only the real
  vote grant in `handle_request_vote`, deliberately not `handle_pre_vote`
  (touches no persisted state, so it's never part of the hazard — see the
  ADR amendment for why gating it too was tried and reverted). The
  initial probe is sent from a separate spawned task at boot (never
  inline before the first `env.recv()`, which risks a multi-node-genesis
  mutual stall) and reuses the SAME entropy `RaftCore::new`'s own
  construction already drew, never a fresh draw — seemingly-unrelated
  fixed-seed corpus cells can desync from either an extra draw or the
  extra task/wire-traffic alone; see `docs/lessons/testing/2026-09-15-
  boot-path-entropy-desyncs-fixed-seeds.md`. **CP data plane
  (`animus-cp-data`) has the identical hazard, unfixed** — tracked as
  issue #900, since a tablet's peer set is dynamic and reconstituted
  constantly (unlike the control plane's one-time genesis config), a
  materially different liveness tradeoff needing its own design decision.
  **Two further real regressions in this same mechanism, found and fixed
  the same day (ADR 0009's second 2026-09-15 amendment)**: (1)
  `RaftCore::next_deadline()` didn't account for the cluster-check's own
  independent resend deadline, so `node.rs`'s driver could oversleep past
  a due resend for as long as `election_deadline` kept getting reset by
  ordinary heartbeat traffic — fixed by including
  `cluster_check_resend_deadline` in `next_deadline()`'s own `min(..)`.
  (2) `config.contains(&self.id)` alone can never distinguish an ordinary
  genesis race (every founder's config trivially contains every other
  founder from birth) from a genuinely established restart — fixed by a
  new `RaftMsg::ClusterProbeResp` field, `ever_heard_from_prober`, backed
  by a per-core `heard_from: BTreeSet<NodeId>` marked ONLY at the three
  sites representing a genuinely durable, forgettable vote (a candidate's
  own self-vote, a vote WE granted it, or proof it won a real election) —
  see `RaftMsg::ClusterProbeResp`'s and `RaftCore::
  handle_cluster_probe_resp`'s own doc comments for the full decision
  table, and the two matching `docs/lessons/code-patterns/2026-09-15-*`
  entries for the incidents (including a real bug in the fix's own first
  draft: a rejected vote is not participation, and counting it
  reintroduced the exact false refusal the fix exists to prevent).
  **Third amendment, same day**: `ever_heard_from_prober` was originally
  wired as decisive on the FIRST peer to answer `false`, on the (false)
  assumption that an established voter's peers all keep answering `true`
  forever. `heard_from` is only marked at message sites that route through
  a candidate/leader, so two ordinary followers that never themselves
  campaign never learn of each other — any 3-voter cluster with one stable
  leader is guaranteed to have a follower-follower pair that legitimately,
  permanently answers `false` for each other. A real, deterministically
  reproducing (not intermittent) `ProdEnv` failure in `prod_liveness.rs`'s
  `wiped_voter_refuses_and_the_rest_of_the_cluster_keeps_serving` caught
  this. Fixed by folding the signal into the SAME wait-for-every-peer
  aggregation the established verdict already uses (decide only once
  every peer has answered, refuse if *any* showed `true`, resolve fresh
  only if *none* did) instead of letting a single `false` short-circuit
  the wait — see `docs/lessons/testing/2026-09-15-a-per-peer-any-false-
  signal-is-not-safe-when-the.md` and the new
  `tests/wiped_voter_follower_peer_evidence.rs`.

- **Never promote a learner whose boot-time cluster check is pending (issue
  #1131, ADR 0009's 2026-09-30 amendment).** A pending check refuses every vote
  and never campaigns, so a promoted-but-pending voter can leave a group
  leaderless forever (its wait-for-all probe set may contain a dead peer).
  `AppendEntriesResp::check_pending` (`RaftCore::cannot_vote_yet`: check pending
  OR resolved-to-refused) carries the learner's own state to the
  leader (`peer_check_pending`); `RaftCore::learner_caught_up` is `false` until
  it reports `false`, and is the one gate every production promoter consults
  (cp-data `reconfigure_step`; the control plane has no automatic promoter).
  Any new promotion path must go through it. In cp-data's binary codec the flag
  is bit 1 of the `needs_snapshot` byte (v1 frames unchanged). Regression:
  `tests/learner_promotion_pending_check.rs`
  (`ANIMUS_LEARNER_PENDING_CHECK_SEEDS`).

- **Config-in-log + current-term-commit gate (ADR 0017 C).** `LogEntry` may
  carry a `config: Option<voters>`; `RaftCore` keeps `peers`/`cluster_size` in
  sync with the latest log config (config rides snapshots + `InstallSnapshot`).
  `change_membership` appends a single-server config entry — one in flight, no
  leader self-removal, and **rejected until `commit_index >=
  first_term_index()`** (the index of the election no-op). This is the
  reconfiguration erratum guard; `first_term_index()` is also what the data
  plane's ReadIndex barrier gates on (Raft §6.4). The control plane itself never
  reconfigures, so its config stays `= initial_config`.

- **Election no-op is committed in `become_leader` itself.** After appending its
  no-op, `become_leader` advances commit, so a **single-node** group commits it
  immediately — which is what makes a restarted sole voter re-apply its
  recovered WAL tail instead of waiting for the next propose, and what stops any
  "current-term entry committed" gate from deadlocking a 1-of-1 group.

- **Commit advances only for current-term entries** via majority `matchIndex`
  (the Raft safety rule). Don't relax this.

- **Durable-before-visible, role-aware apply frontier (ADR 0009).** `apply`'s
  frontier is `min(commit_index, durable_index)` on the **leader** and
  `commit_index` on a **non-leader**. Only the leader's applied state is what a
  proposer acks on, so a command is leader-visible only after it is fsynced. A
  follower never acks a write (it only serves reads) and a committed entry
  already rests on a quorum of durable logs, so it applies on commit without
  waiting on its own fsync — gating there would only widen cross-node
  read-visibility lag. See "What's non-obvious" for the driver mechanics and
  hand-driven gotchas.

- **`BeginSplitInPlace`'s apply arm enforces F11 token alignment on a
  streamed table (ADR 0042 §14, growth PR2).** A split key that isn't exactly
  `TOKEN_BYTES` (8) long is rejected outright when the source tablet's
  table has a stream (`self.table_stream(table).is_some()`) — an
  apply-time structural seatbelt: `animusd`'s `ClientCtx::trigger_split`
  is the one choke point that actually rounds a caller's key before ever
  proposing, so this check guards a future caller reaching apply without
  going through it, never the primary enforcement. See `meta::tests::
  split_in_place_rejects_a_non_token_aligned_key_on_a_streamed_table`/
  `split_in_place_rejects_a_token_aligned_key_equal_to_range_start` (the
  latter proving the accepted single-token hot-partition limit, Fork E,
  still rejects at the pre-existing `KeyRange::split_at` "strictly inside" guard
  rather than accepting a zero-width sibling).

- **Epoch-CAS discipline on `BeginSplitInPlace`/`CutoverSplit`/
  `CasTabletReplicas`.** Every tablet-mutating command is a compare-and-swap
  on the tablet's epoch, evaluated identically on every replica, so
  accept/reject is consistent and racing proposers can't both commit.
  (`MergeTablets` — ADR 0033, carrying *two* expected epochs since it read
  two tablets from one snapshot — was removed by ADR 0044; tablets are
  split-only.) Any new tablet-mutating command must adopt the same guard.

- **The copy-based split lifecycle (ADR 0050 Train B rung 3:
  `BeginSplit`/`CutoverSplit`'s copy branch) was deleted whole 2026-09-01**
  (the copy-split-deletion stack, Layers A/B1/B2 — see `docs/adr/0058-*.md`'s
  2026-09-01 as-built note and `docs/adr/0050-*.md`'s matching amendment),
  retrievable from git history. `MetaCommand::BeginSplit` — its enum
  variant, apply arm, mirror arm, and `is_relayable_command`
  classification — no longer exists; `CutoverSplit` survives as one apply
  arm, not two branches (below). The in-place lifecycle that follows is
  now the sole split mechanism.

- **The in-place split lifecycle (ADR 0058 Train 2 rung 3, directed by ADR
  0062): `BeginSplitInPlace`/`CutoverSplit`.** `BeginSplitInPlace`
  (epoch-CAS + a state gate: parent must be `Active`, F11 seatbelt above,
  monotonic child-id allocator) mints **no** `Building` tablet-map rows at
  all — it records the intent directly on the parent
  (`Tablet::inplace_split = Some(InPlaceSplitIntent{split_key, children})`,
  `animus-tablet`) and marks it `Splitting`, full stop. There is nothing
  physical to place a policy on yet, so no policy copy happens here. The
  data plane's own `KvCommand::SplitTablet` (`animus-cp-data`) — not this
  command — is what actually materializes the two children, entirely
  outside control-plane Raft; this command only ever sees the *intent*,
  never the fork itself.

  `CutoverSplit` (epoch-CAS; parent must be `Splitting` — its own apply arm
  creates both children's tablet-map rows DIRECTLY from the parent's own
  intent's `(id, replicas)` pairs; a `Splitting` parent carrying no intent
  is structurally impossible (`BeginSplitInPlace` is the sole path into
  `Splitting`) and is rejected defensively rather than trusted with an
  `.expect()`. **Issue #684 defense-in-depth**: before minting either
  child's row, this arm also rejects outright —
  `"child tablet id already occupied — allocator invariant violated"`, plus
  a `tracing::error!` — if either slot is already occupied, rather than the
  unconditional `self.tablets.insert` it used to be; the `CreateTablet`
  floor guard (below) is meant to make this structurally unreachable
  through ordinary commands, but the insert itself no longer trusts that.
  A rejected cutover here leaves the parent `Splitting` forever — safe, not
  a wedge, since `animusd`'s `index_drain::inplace_split_driver_tick`
  re-proposes `CutoverSplit` every tick regardless, idempotently, until the
  parent vanishes — only this one already-corrupt split stays pending,
  loudly) atomically activates both children, **removes** the parent
  (tablet + policy; the reconciler reclaims it as ordinary
  hosted-but-absent), and writes `Metadata::split_lineage[child] =
  SplitLineage {parent, parents_final_epoch, cutover_wall_ms}` — fork F9,
  recorded at the one moment the parent's shard chain is complete (never
  pruned; the B6 `ParentShardId` source). **`parents_final_epoch` is
  legitimately `None`** whenever the parent itself never sealed a shard of
  its own before it split further (a fast cascade's intermediate tablet —
  ADR 0043 §A3's "never seal an empty segment" — not a bug, and not the
  same thing as "no ancestor in this chain ever sealed anything").
  `Metadata::stream_shard_parent_id` — the sole reader of this field —
  accounts for this: a `None` here makes it walk one hop further up
  `split_lineage` (`lineage.parent`) rather than stopping, so a
  descendant's `ParentShardId` still resolves to the nearest REAL sealed
  ancestor, however many never-sealed hops lie in between (issue #588,
  2026-09-04; see that ADR's Fork F9 entry for the full incident — the
  fix is entirely in the derived read, `split_lineage` itself writes
  exactly as before). Wall time rides the command
  (`cutover_wall_ms`), `SealStreamShard::seal_wall_ms`'s discipline — the
  state machine has no clock. The zero-copy split's own command and
  provenance maps (`SplitTablet`, `split_parents`, `stream_split_basis`)
  were deleted in the ADR 0050 Train B rung-7 sweep, and its build/
  copy-based command and provenance stayed only through `split_lineage`
  either way — `split_lineage` is the sole split-provenance record.
  Placement (`reconcile_placement`/`rebalance_placement`) skips every
  non-`Active` tablet — the mid-split set is frozen.

  **Since ADR 0062**, each `replicas` in the intent is that child's
  FORK-TIME homes — the parent's own current replicas, verbatim, identical
  for both children, never placement-chosen — a child's eventual *final*
  home is a separate decision this same apply arm also makes (below), not
  something the intent carries. `CutoverSplit` inherits the parent's
  policy **at this moment** — the in-place workflow's only chance to,
  since there was no tablet row to attach it to at `BeginSplitInPlace`
  time. **G1 (ADR 0058's own "Open forks" table, decided 2026-08-25,
  reversing that ADR's own Stage 4 draft text): the GSI-drain/
  backfill-seeder cutover vetoes stay PRE-cutover, caller-side** — this
  command's own apply never gates on drain state; `animusd`'s in-place
  split driver (`index_drain.rs::inplace_split_driver_tick`) runs those
  vetoes before ever proposing this command. Mirror arms + `syskv::
  EntityKind::SplitLineage` follow the usual per-entity conventions
  (`BeginSplitInPlace`: parent row + allocator counter only; `CutoverSplit`'s
  arm also mirrors each child's policy). Tests: `meta::tests::
  begin_split_in_place_*`/`cutover_split_in_place_*`; `apply_engine.rs`'s
  `cache_matches_engine_through_a_mixed_scenario_and_a_restart` and
  `cache_matches_engine_through_directed_placing` for the
  differential-oracle proof; `mirror.rs`'s own
  `rebuild_from_engine_matches_direct_apply` for `BeginSplitInPlace`'s
  write-derivation shape (parent row + counter, no `Building` rows).

- **ADR 0062: directed Placing — `Metadata::split_placing` +
  `MetaCommand::MarkSplitPlacingDone`.** A split child's *final* replica
  placement is decided once, separately from the fork, as a pure function
  of already-agreed `Metadata` — the same discipline `BeginBackup` already
  established for its manifest stub (fork C). `CutoverSplit`'s in-place
  branch (above) computes `select_replicas` over `active_candidates` for
  each child, once, right after minting its fork-inherited-replicas row:
  already-satisfying ⟹ no entry; a differing target ⟹
  `Metadata::split_placing[child] = SplitPlacing{target: Some(wanted),
  done: false}`; `select_replicas` erring (too few `Active`
  candidates/domains) ⟹ still written, `SplitPlacing{target: None, done:
  false}` (fork B — a visible, keep-retrying obligation, mirroring
  `reconcile_placement`'s own stance rather than staying silent). A child
  with no inherited policy gets no entry at all — nothing to place
  against. **`SplitPlacing::target` is AUTHORITATIVE, not a write-once
  diagnostic (fixed for issue #528, ADR 0062's 2026-09-01 amendment)** —
  it used to be treated as a frozen snapshot of what `CutoverSplit`
  decided, with the reconcile loop always recomputing `select_replicas`
  fresh off current membership instead of trusting it; under sustained
  load the ordinary failure detector's own flap (ADR 0012) made that fresh
  recompute pick a *different* target almost every tick, faster than
  `animus-cp-data`'s learner-phased mover (`reconfigure_step`) could ever
  complete one cycle — a livelock that meant `MarkSplitPlacingDone` never
  fired. `node.rs`'s `reconcile_loop`'s **third phase**,
  `Metadata::split_placing_reconcile`/`PlacementView::
  split_placing_reconcile`, still runs unconditionally every tick (own
  cadence, independent of repair/rebalance's gating — a split-triggered
  relief obligation shouldn't wait behind `REBALANCE_EVERY_N_TICKS`), but
  now: (1) drives toward the STORED target **verbatim**, proposing a
  `CasTabletReplicas` only when it differs from the tablet's current
  replicas, as long as every one of the target's members is currently
  `Active` — never recomputed while healthy; (2) **pauses** (proposes
  nothing) for a tablet whose stored target has a transiently non-`Active`
  member; (3) only past a dwell (`node::SPLIT_PLACING_RETARGET_DWELL`, 5s,
  tracked per-`(tablet, member)` in a driver-local, `env.now()`-keyed
  `BTreeMap` — `node::retarget_ready_this_tick`) does it recompute — via
  `replan` (keeping still-live survivors of the old target, replacing only
  the genuinely-gone member, minimizing churn), never `select_replicas`
  from scratch — and propose the result as a REPLICATED
  `MetaCommand::RetargetSplitPlacing{tablet, expected_epoch, target}`
  (epoch-CAS'd against the child's own current epoch, `MarkSplitPlacingDone`'s
  discipline), so the new target is itself stable for every subsequent
  tick and every replica rather than independently re-derived by whichever
  node happens to lead. `target: None` (unsatisfiable at cutover, fork B)
  keeps its original "nothing stored to protect, keep retrying every tick"
  stance — a successful recomputation there now *establishes* the first
  stored target via the same `RetargetSplitPlacing` command. This phase
  never proposes `MarkSplitPlacingDone` itself — that observes *live Raft*
  convergence (`RaftKvNode::config()`/`learners()`), which this pure
  metadata-level view can't see; a leader-gated `animusd` background loop
  does, once a led tablet's live group matches `Metadata`'s current
  `replicas` with no dangling learners, held continuously for a settle
  window (see `animusd/CLAUDE.md`). `MarkSplitPlacingDone` is epoch-CAS'd
  against the **child's own** current epoch and idempotent on an
  already-`done` entry (`MarkIndexBackfilled`/`RecordBackupTabletComplete`'s
  idiom exactly); on `is_relayable_command`'s allowlist
  (`animus-node/src/wire.rs`), since a tablet's leader is frequently not
  the control-plane leader — `RetargetSplitPlacing` is deliberately **not**
  on that allowlist (like `CasTabletReplicas`, it's proposed directly by
  the control-plane leader off its own live `RaftNode` handle, never
  relayed). Both `rebalance_placement`'s own eligibility filter AND
  `reconcile_placement`'s (repair) now exclude a tablet carrying an
  un-`done` `split_placing` entry (the repair exclusion is the issue #528
  fix's own addition — closing a secondary, compounding race where repair
  could independently retarget the same tablet in the same tick) — the
  dwell-gated placing phase is the sole mover for that tablet until
  `done`, so none of the three convergence sources ever compete for the
  same tablet's epoch in the same tick. `DropTableTablets` prunes any
  `split_placing` row for a tablet it removes (`mirror.rs`), the same
  orphan-sweep `MarkIndexBackfilled`'s own doc describes for
  `index_backfill`. `syskv::EntityKind::SplitPlacing` follows the usual
  per-entity mirror conventions (`RetargetSplitPlacing`'s own mirror arm is
  identical to `MarkSplitPlacingDone`'s). Tests: `meta::tests::
  cutover_split_*` for the apply-time decision (already-satisfying/
  differing-target/unsatisfiable-at-cutover/no-policy shapes),
  `meta::tests::split_placing_reconcile_*`/`retarget_split_placing_*`/
  `reconcile_skips_an_undone_split_placing_tablet_even_with_a_down_replica`
  for the issue #528 fix's dwell-gate/retarget/repair-exclusion behavior at
  the pure-`Metadata` level, `tests/placement_split_placing.rs`'s
  `split_placing_phase_retargets_a_member_down_past_the_dwell`/
  `split_placing_phase_flapping_under_the_dwell_does_not_retarget` for the
  same behavior proven live over a real `reconcile_loop`/`SimEnv`,
  `drop_table_tablets_prunes_split_placing_rows_for_the_dropped_tablets`
  for the cascade. **Issue #513** (a suspected oscillation in the
  convergence primitive this phase drives — `reconfigure_step`, ADR 0058
  Train 1 — for a two-(or-more)-replica-difference target) **was
  investigated and closed as not reproducible**; see `crates/animusd/
  tests/split_placing_two_replica_diff_e2e.rs`, `crates/animus-cp-data/
  tests/reconfigure_multi_replica_diff.rs`, `docs/engineering-lessons.md`,
  and ADR 0062's #513 amendment. Directed Placing relocates a child
  regardless of how many replicas its fresh target differs by.

  **Issues #670/#921/#928 (2026-09-16, two-layer fix): an achieved
  directed-Placing target could be discarded by a failure-detector false
  positive, both before AND after `done`.** `retarget_ready_this_tick`'s
  dwell above (`SPLIT_PLACING_RETARGET_DWELL`, 5s) applied identically
  whether a tablet's stored target was still converging or already
  achieved (`t.replicas == target`) — but discarding an ALREADY-achieved
  target via a fresh `replan` is strictly more disruptive (a split child's
  only other eligible candidates are typically its own pre-split
  siblings, so this can converge the tablet right back toward the set the
  split was moving it away from) than discarding one still mid-move.
  Fixed with a separate, longer dwell,
  `node::SPLIT_PLACING_RETARGET_DWELL_ACHIEVED` (30s), used once
  `t.replicas == target`. **This alone only protects the narrow window
  before `done` fires** (`animusd`'s own settle window,
  `SPLIT_PLACING_DONE_SETTLE`, is 1.5s) — the instant `done` is set, the
  tablet falls under *ordinary* `reconcile_placement`/`rebalance_placement`,
  which had no dwell at all against the identical false positive. Closed
  by `node::recently_done_this_tick` (the same driver-local,
  `env.now()`-keyed pattern as `retarget_ready_this_tick`, tracking the
  FIRST tick each tablet's `split_placing` entry was observed `done`) and
  a new `recently_done: &BTreeSet<TabletId>` parameter on
  `Metadata::reconcile`/`rebalance` (and their `PlacementView` mirrors) —
  a tablet named in it is excluded from repair/rebalance for the same
  `SPLIT_PLACING_RETARGET_DWELL_ACHIEVED` window, counted from when `done`
  was first observed rather than from when the target was achieved (one
  continuous protection window in spirit, two mechanisms in practice
  because `reconcile_placement`/`rebalance_placement` have no
  `split_placing`-specific timing state of their own before this fix). An
  empty `recently_done` (every pure/unit-test caller) reproduces the
  pre-fix behavior exactly — at the time this landed, this was **not** yet a
  fix to issue #928's fully general form (an ordinary tablet with no
  `split_placing` history had no repair dwell at all against a false
  positive); only the directed-Placing-specific instance this crate could
  name a tablet set for. **That general form is now closed too (2026-09-20,
  same issue #928): `node::REPAIR_DWELL` + `node::recently_down_this_tick`**
  — a new `recently_down: &BTreeSet<NodeId>` parameter on
  `reconcile_placement`/`Metadata::reconcile`/`PlacementView::reconcile` (and
  `rebalance_placement`/`Metadata::rebalance`/`PlacementView::rebalance`, for
  parameter symmetry — see that entry's own doc for why rebalance needs no
  actual protection) that dwell-protects ANY tablet's replica, not just a
  split child's, the identical `env.now()`-keyed pattern one layer up from
  `split_placing`. See the "Automatic placement + rebalancing" entry below
  for the full mechanics. Tests: `meta::tests::
  reconcile_does_not_repair_away_an_achieved_recently_done_target` (pure,
  proves the bug existed with an empty `recently_done` and closes with a
  populated one), `tests/placement_split_placing.rs`'s test 10
  (`split_placing_phase_holds_an_already_achieved_target_past_the_base_dwell`,
  the pre-`done` half) and test 11
  (`ordinary_reconcile_holds_a_recently_done_target_past_the_grace_window`,
  the post-`done` half, driven through the real `reconcile_loop`/`SimEnv`).
  See ADR 0062's 2026-09-16 amendment and `docs/lessons/testing/
  2026-09-16-a-directed-placement-decision-can-be-undone-by-a-transient-
  failure-detector-false-positive.md`.

- **The backup catalog (ADR 0059 §3, Train 1 PR ①): `BeginBackup`/
  `RecordBackupTabletComplete`/`CompleteBackup`/`FailBackup`/`DeleteBackup`.**
  `Metadata::backups: BTreeMap<BackupId, BackupRow>` (`BackupId = String`,
  an opaque freshly-minted identity — never a table name, the ADR's own
  "scar": a name-keyed catalog would let a drop-then-recreate of the same
  table name silently poison a still-live backup row) plus `Metadata::
  backup_tablet_progress: BTreeMap<(BackupId, TabletId), BackupTabletProgress>`
  (mirroring `MarkIndexBackfilled`'s per-tablet-report shape). `BeginBackup`
  derives its whole manifest stub (an owned `TableSchema` clone + the
  table's current tablet list) from **already-agreed `Metadata` at apply
  time**, never from anything the proposer captured — the same
  determinism argument `BeginSplitInPlace`'s child-id mint and
  `CutoverSplit`'s child materialization already rest on (see
  `docs/engineering-lessons.md`'s entry on this). The tablet list feeding
  `pinned_tablets` filters out `TabletState::Building` rows — a `Building`
  tablet today is a restore's not-yet-activated destination (ADR 0059 §7);
  the now-deleted copy-based split's own build/tail window used to leave up
  to three live rows covering one key range at once (the still-
  authoritative `Splitting` parent plus its two not-yet-cutover `Building`
  children), which is what originally motivated this filter (see
  `docs/engineering-lessons.md`'s entry on this fix) — the filter is a
  no-op on the in-place split path today (which mints no `Building` rows
  at all) but is still load-bearing for the restore case. `CompleteBackup` requires every pinned tablet to have a
  progress row; `RecordBackupTabletComplete` is idempotent on an identical
  repeat but rejects a genuinely differing one outright (no repair-update
  path yet, unlike `SealStreamShard`'s replicas-only allowance).
  **`BackupTabletProgress`/`RecordBackupTabletComplete` also carry
  `chunk_count: u64` (issue #856, 2026-09-14)** — the capture driver's own
  `CaptureCursor::next_chunk` at the moment its capture completed, so a
  reporting tablet's valid chunk-object indices are exactly
  `0..chunk_count`. This is restore's own recorded end-of-sequence bound
  (`animusd::backup_restore::restore_tick`, threaded through the manifest
  object via `BackupManifestTabletEntry::progress`): before this field
  existed, restore's chunk sweep used "no object at this index" as its
  sole end-of-sequence signal, which a `DeleteBackup` racing an in-flight
  restore (with the janitor reclaiming chunks out of order) could turn
  into a silently truncated table — see `docs/engineering-lessons.md`'s
  matching entry and `docs/adr/0059-backup-restore.md`'s 2026-09-14
  amendment for the full account. `#[serde(default)]` on both the field
  and its `backup_progress_codec::Entry` wire counterpart, per this repo's
  no-migration convention.
  `BackupStatus` already carries an `Expired` variant for the (not yet
  built) two-phase retention janitor's mark phase, so that later PR doesn't
  reshape the enum. **`DropTableSchema`/`DropTableTablets` deliberately
  never touch `Metadata::backups`/`backup_tablet_progress`** — ADR 0024's
  explicit carve-out (ADR 0059 §3): a backup catalog row outlives its
  source table, which is what makes "restore a table dropped days ago"
  possible at all later in this train. `syskv::EntityKind::Backup`/
  `BackupProgress` follow the usual mirror conventions; `backup_progress_key`
  physically encodes `(tablet, backup_id)` (fixed-width field first, the
  `index_backfill_key` shape) even though `Metadata`'s own map key is
  `(BackupId, TabletId)` — see `docs/engineering-lessons.md`'s entry on why
  those two orders are independent decisions, not the same constraint
  twice. Scope of PR ①: the catalog only — no capture driver, no
  `SegmentStore` plumbing, no wire API, no janitor loop (later PRs in the
  ADR 0059 stack).

  **§6 (the backup-vs-split race), added by Train 1 PR③**: `RecordBackup
  TabletComplete`'s admission check and `CompleteBackup`'s completeness
  check both went from a bare direct-membership test to `traces_to_pinned`
  (walk a reporting tablet's own `split_lineage` chain up until a pinned
  tablet is found, or the chain runs out) / `pinned_tablet_capture_complete`
  (a pinned tablet is satisfied once every one of its current live
  `split_lineage` descendants — `live_split_descendants`, walking the
  chain the other direction — has its own progress row), so a re-planned
  split descendant's completion report is accepted even though it was
  never itself pinned. `backup_manifest_tablet_progress` is the one
  accessor every consumer of "what tablets does this backup's manifest
  actually cover" now shares (`backup_total_bytes`, the completion
  aggregator's manifest assembly, `animusd`'s `/admin/backups` view) —
  **not** a blanket scan of `Metadata::backup_tablet_progress`, because a
  pinned tablet that reported directly and only *then* happened to split
  (an ordinary, backup-unrelated split racing an already-finished tablet)
  leaves its own report behind as a harmless orphan row once its
  descendants become the authoritative reporters instead; summing both
  would double-count that range in the final manifest. `backup_ready_to_
  complete`/`backup_capture_target` are the two pure predicates the
  capture driver and completion aggregator (`animusd`, PR③) — and the
  `ANIMUS_BACKUP_SEEDS` corpus (`animus-test`) — all share rather than
  re-deriving independently. See `docs/engineering-lessons.md`'s entry on
  why this needed one canonical accessor rather than a per-consumer
  re-derivation.

  **Train 1 PR④ (wire surface + janitor) additions**: one new command,
  `MetaCommand::MarkBackupDeleted { backup_id }` — the two-phase janitor's
  own **mark** step (`Available`/`Failed` → `Expired`, idempotent once
  `Expired`, rejects `Creating` as an apply-time seatbelt behind the wire
  edge's own `BackupInUseException` check), proposed by the `DeleteBackup`
  wire operation (`animusd::dynamo::delete_backup`) — never by the janitor
  itself. **Issue #856's second half (2026-09-14)**: the apply arm also
  rejects while `Metadata::backup_referenced_by_a_live_restore(backup_id)`
  answers true — any restore still `Seeding` from this backup — the
  authoritative seatbelt behind `delete_backup`'s own client-side
  `BackupInUseException` check (a `metadata_fresh` read, so it can race a
  restore that starts seeding in the narrow window between that read and
  this propose; this apply-time check is what actually closes it). A
  `Done`/`Failed` restore never blocks a delete. `MetaCommand::BeginRestore`
  gained the mirror-direction seatbelt in the same change: it rejects when
  its own `backup_id` names a row that is present but already
  `Expired`/`Failed` (the shape a `MarkBackupDeleted` that commits between
  the wire edge's own freshness read and this propose would produce) — a
  `backup_id` naming no row at all (already fully reclaimed) is
  deliberately left unrejected, the far narrower residual `RESTORE_STUCK_
  TIMEOUT`'s own eventual `FailRestore` self-heals. See `docs/adr/0059-
  backup-restore.md`'s 2026-09-14 amendment for the full account and both
  halves' own unit tests (`mark_backup_deleted_refuses_while_a_restore_is_
  seeding`/`begin_restore_rejects_an_expired_or_failed_backup`, `meta.rs`). The pre-existing `MetaCommand::DeleteBackup` (PR①'s own row-plus-
  progress removal) is unchanged and becomes the janitor's own
  **finalizing** command instead, proposed only once every one of a marked
  backup's objects has been reclaimed (`animusd::backup_janitor`); no new
  `BackupStatus` variant was needed (`Expired` already existed for exactly
  this). Two new `BackupRow` fields: `backup_name: String` (the client's
  `CreateBackup` request field, threaded through a new `MetaCommand::
  BeginBackup.backup_name` field — recorded verbatim, never interpreted,
  never part of this row's own identity) and `total_bytes: u64` (frozen
  **once**, by `CompleteBackup`'s own apply arm, from `Metadata::
  backup_total_bytes` at the moment every pinned tablet's live descendant is
  still resolvable — **not** re-derived live by the wire surface, which
  would silently collapse to zero the instant the source table is dropped;
  see `docs/engineering-lessons.md`'s entry on this). `backup_name` being a
  new required `MetaCommand::BeginBackup` field meant updating every
  existing `BeginBackup{..}` construction site across this crate's own
  tests, `animus-test`, and `animusd`'s tests — compiler-enumerated, the
  same "grep every site" fan-out root `CLAUDE.md`'s engineering-practices
  log already documents for this class of change; `total_bytes` needed no
  such fan-out (it is derived and stored only inside `Metadata::apply`'s own
  `BeginBackup`/`CompleteBackup` arms, never constructed by a caller).

- **The replicated credential catalog (ADR 0066 §1/§2/§3, S-02 step 1):
  `PutCredential`/`RotateCredential`/`RevokeCredential`.** `Metadata::
  credentials: BTreeMap<AccessKeyId, CredentialRow>` (`AccessKeyId = String`,
  a plain alias like `BackupId`/`RestoreId` — an access key id is not
  secret) modelled directly on `BackupRow`'s own catalog-row shape
  (`meta.rs`). `CredentialRow`'s `secret`/`previous.secret` fields are
  `SecretKey`, a newtype whose `Debug` always renders `"SecretKey(REDACTED)"`
  regardless of the actual value — never derive/hand-roll a `Debug` for any
  future type that embeds one, and never `.as_str()` it into a log/panic
  message. **`created_at`/`updated_at`/`PreviousSecret::valid_until` are
  epoch SECONDS, not milliseconds** — a deliberate ADR 0066 convention for
  this one catalog, unlike every other wall-clock field in this crate
  (`BackupManifest::created_wall_ms`, `SealStreamShard::seal_wall_ms`, …),
  which are epoch milliseconds straight off `env.wall_now()`; a proposer
  (`animusd`) divides `wall_now()`'s milliseconds down to whole seconds
  before building any of the three commands below — this state machine
  itself reads no clock at all and performs no conversion. `Policy {
  tables: TableMatch, ops: BTreeSet<OpClass> }` is one flat `(tables, ops)`
  pair with no composition — deliberately not an authorization engine (ADR
  0066's Context section draws this line explicitly); `Policy::allow_all()`
  is the pre-S-02 "every class except `Admin`, every table" default a key
  created with no explicit policy gets, and `Policy::allows(class, table:
  Option<&str>)` is the one predicate both this crate's own tests and the
  eventual dispatch-gate consumer (S-02 step 3) share — never re-derive its
  logic at the call site.
  - `PutCredential { id, secret, policy, enabled, now }` — create-or-replace
    (unlike `BeginBackup`'s "already exists" rejection, a credential id has
    no natural collision error). Replacing the secret is an **immediate
    cutover**: `previous` is cleared, never preserved, the moment `secret`
    itself actually changes; a policy/enabled-only `Put` (identical
    `secret`) leaves `secret`/`previous` untouched. Idempotent on an
    identical repeat, `now` included.
  - `RotateCredential { id, new_secret, grace_secs, now }` — moves the
    row's current `secret` into `previous` with `valid_until = now +
    grace_secs`; a second `Rotate` inside an already-open grace window
    **replaces** `previous` outright (never chains a third secret, mirroring
    AWS IAM's own two-active-keys-per-user limit). Rejected against an
    unknown id (unlike `Put`'s create-or-replace shape). **Idempotence
    gotcha, closed already — read before touching this arm**: the
    idempotence check must recognize a retry from facts already on the
    **existing, unmutated** row (current secret already equals
    `new_secret`, `updated_at` already equals `now`, `previous.valid_until`
    already equals what `(now, grace_secs)` would produce) — it must
    **not** recompute the would-be `PreviousSecret` from `existing.secret`
    and compare that recomputation against storage, since on a genuine
    replay `existing.secret` has already moved past the row's real
    pre-rotation value, and comparing a wrong recomputation was a caught
    (not shipped) bug; see `docs/engineering-lessons.md`'s matching entry
    for the general form.
  - `RevokeCredential { id }` — removes the row outright. Idempotent on an
    already-absent id, mirroring every other catalog's "replayed
    proposal" discipline; an in-flight request already past
    `sigv4::verify` is unaffected.
  - `Metadata::credential(id) -> Option<&CredentialRow>` and `Metadata::
    verify_secret_candidates(id, now_secs) -> impl Iterator<Item =
    &SecretKey>` are the read API S-02 step 3's dispatch gate calls: the
    latter yields the current secret first, then the previous one too iff
    a grace window is still open at `now_secs` (strict `<`, so the exact
    boundary instant is already past), and yields nothing at all for an
    absent **or disabled** id (a disabled row reads exactly like an
    absent one, per ADR 0066 §3 step 2 — never let a caller distinguish
    the two). All three commands join the usual gating match sites: `is_
    relayable_command` (`animus-node/src/wire.rs`, schema-catalog class —
    the admin API proposing one of these may land on any node), the
    `mirror.rs` apply-derivation match (`Delete` for `RevokeCredential`,
    `Put` for the other two, keyed under a new `syskv::EntityKind::
    Credential`/`credential_key`), and `apply_put`/`apply_delete`'s own
    exhaustive per-kind matches. `crates/animus-control/tests/
    credentials_catalog.rs` is this catalog's own fixed-seed corpus
    (modelled on `backup_catalog.rs`: replicate, survive a leader kill, a
    real node restart, and seed-reproducibility) — no `ANIMUS_*_SEEDS`
    depth knob, mirroring `backup_catalog.rs`'s own fixed-single-seed
    shape rather than `animus-test`'s deeper corpora.

- **The restore catalog (ADR 0059 §7, Train 2): `BeginRestore`/
  `CompleteRestore`/`FailRestore`.** `Metadata::restores: BTreeMap<RestoreId,
  RestoreRow>` (`RestoreId = String`, an opaque internally-minted identity —
  never wire-visible, unlike `BackupId`, since `RestoreTableFromBackup` has
  no AWS-defined "restore id" to echo back). `BeginRestore` mints exactly
  **one** `Building` tablet over the whole ring for the target table
  (`Tablet::with_table` + `state = Building`, the identical monotonic-
  allocator-floor seatbelt `CreateTablet`/`BeginSplitInPlace` already
  enforce) plus the `Seeding` row — the ADR's own as-built decision to mint a *fresh*
  single-tablet layout rather than mirror the backup's historical
  multi-tablet topology (see the ADR's Train 2 amendment for the full
  reasoning: this needs no `range` field anywhere, since a single
  destination tablet needs no per-row key routing at all). `CompleteRestore`
  activates that tablet (`Building` → `Active`, epoch bumped — mirroring
  `CutoverSplit`'s own activation, minus the "retire a parent" half) and
  flips the row `Done`; `FailRestore` mirrors `FailBackup`'s own idempotent-
  on-identical-repeat, rejects-a-terminal-contradiction shape, deliberately
  leaving the tablet `Building` forever (never routable, never half-serving
  — an ordinary `DeleteTable` cleans it up exactly like any other tablet,
  state-agnostic). `RestoreRow::gsi_defs: Vec<IndexDef>` carries the
  restore's own resolved GSI plan (the wire caller's
  `GlobalSecondaryIndexOverride`, or the backup manifest's own captured
  GSIs, forced to `IndexStatus::Creating` regardless of the source's status)
  from propose time to the restore driver (`animusd::backup_restore`),
  which declares them via `CreateTableIndex` only **after** `CompleteRestore`
  — declaring them earlier would let the backfill seeder observe an empty/
  `Building` tablet and mark it backfilled before any row is ever seeded,
  silently losing every restored row's GSI entry forever (see the ADR's own
  amendment for the full incident this ordering avoids). No new `syskv`
  companion progress kind exists for restore the way `Backup`/
  `BackupProgress` pair up — a restore mints exactly one destination tablet,
  so `RestoreRow` alone carries everything a restore has to say;
  `syskv::EntityKind::Restore` mirrors `Backup`'s own plain-string-key
  convention. **Deliberately no restore reclaim/delete command** yet (a
  named Train 2 residual, not a correctness gap — rows are small, bounded
  one-per-`RestoreTableFromBackup`-call, and never referenced again once
  terminal).

- **PITR (ADR 0059 §9, Train 3): `UpdateContinuousBackups`/
  `SealPitrSegment`/`ExpirePitrSegments`.** A fifth consumer's own catalog,
  deliberately mirroring the backup/stream ones' conventions rather than
  inventing new shapes: `TableSchema.pitr: Option<PitrSpec>` (generation +
  enable wall-clock, the `SetTableStream`/`SetTableTtl` schema-catalog
  class) toggled by `UpdateContinuousBackups`, which mints a fresh
  `generation` from `Metadata::pitr_generation`'s own never-rewound
  per-table counter (reusing `EntityKind::Counter` with a
  `"pitr_gen:{table}"`-prefixed name rather than a new entity kind).
  `Metadata::pitr_segments: BTreeMap<(TabletId, u64), PitrSegmentRow>`
  mirrors `stream_shards` exactly (same tuple-key JSON codec workaround,
  same first-committer-wins-on-content `SealPitrSegment`/two-phase
  `ExpirePitrSegments` shape, same epoch-derivation-guard obligation on the
  caller) but is a fully separate collection — a table's stream and its
  PITR coverage never share a row or gate each other. **`Metadata::
  pitr_base_backups: BTreeSet<BackupId>`, not a `BackupRow` field**: tags a
  `BeginBackup`'d row as a PITR base snapshot via that same command's own
  `pitr_base: bool` flag, applied **atomically with the mint, in the same
  apply** (issue #593, fixed 2026-09-04) — `Metadata::apply`'s `BeginBackup`
  arm inserts into `pitr_base_backups` itself when the flag is set, so
  there is no committed state in which a PITR base snapshot exists
  untagged. **This was originally a separate side-tag command,
  `MetaCommand::MarkBackupPitrBase`, proposed only once `pitr_janitor::
  pitr_snapshot_loop` (`animusd`) observed its own `BeginBackup` row exist**
  — a real committed window (not merely theoretical) in which the row was
  an ordinary untagged `Creating` backup, closed by folding the tag into
  `BeginBackup` itself and deleting `MarkBackupPitrBase` outright (no
  self-healing sweep needed either, since there is nothing left for one to
  heal). See the ADR's 2026-09-04 as-built amendment for the full incident
  and `meta::tests::begin_backup_pitr_base_tags_atomically_with_the_mint`
  for the regression. PITR segments/generation floor deliberately
  **survive** `DropTableSchema`/`DropTableTablets`, the identical ADR 0024
  carve-out `backups` already gets — never gated on the source table's
  schema still existing, an explicit override of the streams drop-table
  retention-zero rule (ADR 0059 §9/§10).

  **`RestoreTableToPointInTime` (ADR 0059 §10, Train 3 PR②) reuses the
  restore catalog above rather than inventing a second one**:
  `RestoreRow`/`MetaCommand::BeginRestore` gained one optional field,
  `pitr: Option<PitrRestorePlan>` (`{target_wall_ms, segments:
  Vec<PitrReplaySegmentRef>}`), carried verbatim exactly like `gsi_defs`
  already is — a PITR restore is otherwise indistinguishable from an
  on-demand one to every downstream consumer (activation, GSI declare,
  `/admin/restores`). Two new pure accessors, both taking `&self` and
  doing no I/O:
  - `Metadata::pitr_restore_window(table) -> Option<PitrRestoreWindow>`
    (`{generation, earliest_ms, latest_ms}`) is the validation gate's
    `EarliestRestorableDateTime`/`LatestRestorableDateTime` — scoped to the
    table's **current** generation only (an earlier generation's own
    window, crossed by a disable/re-enable cycle, is never reachable
    through this accessor, which is what makes a generation-gap `T` reject
    on the ordinary out-of-bounds check rather than needing a dedicated
    error path), and it answers correctly whether or not the source
    table's schema still exists (falls back to `Metadata::pitr_generation`'s
    own surviving counter) — a deleted table's PITR history stays
    queryable, mirroring the backup catalog's own ADR 0024 carve-out.
  - `Metadata::pitr_replay_segments(base_tablet_progress, cutoff_wall_ms)
    -> Vec<PitrReplaySegmentRef>` selects which segments a restore must
    replay: a forward DFS over `split_lineage` starting from each of the
    chosen base snapshot's own pinned tablets, including **every** visited
    tablet's own `pitr_segments` rows regardless of that tablet's current
    liveness (a root tablet's floor is the base snapshot's own recorded
    cut version; a descendant's floor is 0, since ADR 0050's copy-based
    split gives every child an empty change log at birth). **Built on a
    direct DFS, deliberately not `live_split_descendants`** (§6's
    on-demand-capture re-planning accessor) — that accessor answers "live"
    descendants only and returns empty for a tablet retired by an ordinary
    `DropTableTablets` (no `split_lineage` entry, unlike a split), which
    silently dropped every segment of a deleted-and-never-split table's
    own tablet the first time this function was built that way. See the
    ADR's Train 3 PR② as-built amendment for the full incident; regression:
    `meta::tests::
    pitr_replay_segments_still_finds_a_dropped_never_split_tablets_own_segments`.

- **The export catalog (ADR 0068, S-05 PR 1): `BeginExport`/
  `CompleteExport`/`FailExport`.** `Metadata::exports: BTreeMap<ExportId,
  ExportRow>` (`ExportId = String`, the export's own ARN — unlike
  `BackupId`, which is an opaque mint, `wire::export_arn` mints this one
  directly since AWS's own `ExportArn` shape is the natural identity and
  there's no name-collision hazard a table drop/recreate could exploit the
  way there would be for a name-keyed backup). Modelled directly on
  `BeginBackup`/`CompleteBackup`/`FailBackup`'s own shape (one-shot
  `Creating`/`InProgress`-style row, a terminal `Completed`/`Failed`), but
  **deliberately simpler**: there is no per-tablet progress catalog
  (`backup_tablet_progress`'s dual) and no `RecordExportTabletComplete`
  command, because an export is one job run once on whichever node
  received the wire request (`animusd::dynamo::run_export_job`, reusing
  `ctx.cp_scan` — the same primitive `Scan` uses, which already fans out
  across a table's tablets and tolerates a concurrent split transparently)
  rather than a distributed per-tablet-leader capture with a completion
  aggregator (see ADR 0068 §1 for the full reasoning and the trade-off this
  buys: no crash-resumability, a named residual). `BeginExport` records the
  export's own `s3_bucket`/`s3_prefix`/`format`/`export_type`/
  `export_time_ms`/`client_token` at apply time — every field a plain,
  already-agreed value the proposer supplies, no derivation from other
  `Metadata` state the way `BeginBackup`'s manifest-stub derivation needs
  (an export's own manifest is written by the job driver directly to the
  customer bucket, never mirrored into `Metadata`). `ExportFormat`
  (`DynamoDbJson`/`Ion` — only the former is actually reachable; the wire
  decoder rejects `ION` up front) and `ExportType` (`Full`/`Incremental` —
  only `Full` is reachable, `INCREMENTAL_EXPORT` rejected the same way) are
  both modeled even though only one variant of each is currently
  producible, so PR 2/3's own eventual `Incremental`/`Ion` support needs no
  catalog-shape change, only a wire-decoder relaxation. `CompleteExport`
  freezes `item_count`/`billed_size_bytes`/`export_manifest` (the
  customer-bucket key of `manifest-summary.json`, not a byte payload — this
  catalog never holds export content, only the pointer to where the job
  driver wrote it); `FailExport` mirrors `FailBackup`'s idempotent-on-
  identical-reason, rejects-a-terminal-contradiction shape exactly.
  `Metadata::export_by_client_token(table, token)` is the
  `ClientRequestToken` idempotency lookup `animusd::dynamo::create_export`
  uses to make a retried `ExportTableToPointInTime` call return the
  existing export rather than minting a second one — the identical
  linear-scan-over-a-small-map shape `export_by_client_token`'s own doc
  states plainly rather than indexing, since a table's export count is
  expected to stay small. `syskv::EntityKind::Export`/`export_key` follow
  the usual per-entity mirror conventions (`mirror.rs`'s `Put` arm for all
  three commands, no `Delete` arm needed — an export row is never removed,
  unlike a backup's janitor-driven reclaim); `is_relayable_command`
  (`animus-node/src/wire.rs`) allows all three — **all three**, not just
  `BeginExport`, since (unlike `CompleteBackup`/`FailBackup`, which the
  control-plane leader's own completion aggregator proposes locally) the
  export job runs on whichever node received the wire request, which may
  be any node in the cluster, control-plane leader or not. See
  `crates/animusd/CLAUDE.md`'s own ADR 0068 entry for the job driver, the
  customer-bucket store configuration/injection seam, and the object
  layout written.

- **The import catalog (ADR 0068 §6, S-05 PR 2): `BeginImport`/
  `CompleteImport`/`FailImport`.** `Metadata::imports: BTreeMap<ImportId,
  ImportRow>` (`ImportId = String`, the import's own ARN —
  `<TableArn-of-the-freshly-created-target>/import/<id>`,
  `wire::import_arn` — the identical "the id is its own ARN" shape
  `exports` already uses, since real DynamoDB's `ImportArn` is likewise a
  natural client-visible identity with no name-collision hazard to avoid).
  Modelled on **both** existing catalogs: `exports`' identity/no-delete
  shape (no `RecordImportTabletComplete`/aggregator — an import is one
  job, on whichever node hosts/leads the destination tablet, not a
  distributed per-tablet capture), and `restores`' target-provisioning
  shape (`BeginImport` mints exactly **one** fresh `Building` destination
  tablet directly, mirroring `BeginRestore`'s own mint — the mechanism
  that keeps a normal client write/read refused until the import driver
  activates it, reused rather than inventing a new tablet state; GSIs are
  resolved into `gsi_defs: Vec<IndexDef>` at `IndexStatus::Creating` but
  not declared on the schema until `CompleteImport`, the identical
  `RestoreRow::gsi_defs` backfill-race-avoidance reasoning). `BeginImport`
  additionally carries `base_schema: Box<TableSchema>` (boxed —
  `TableSchema` is by far this variant's largest field, and an unboxed
  copy would make the whole `MetaCommand` enum's in-memory size balloon to
  fit it, `clippy::large_enum_variant`'s own complaint) and `key_types`/
  `throughput`, recorded purely so `DescribeImport`'s echoed
  `TableCreationParameters` can render the original request's own
  declared shape — the wire edge (`animusd::dynamo::
  provision_import_target`) already committed the identical schema via an
  ordinary `CreateTableSchema` proposal *before* ever proposing
  `BeginImport`, so this apply arm performs no schema validation of its
  own, only the tablet mint + row insert.

  **`CompleteImport` activates the tablet** (`Building` → `Active`, epoch
  bumped — the identical `CompleteRestore` shape) **and freezes**
  `processed_item_count`/`imported_item_count`/`error_count`/
  `processed_size_bytes`. **`FailImport` deliberately leaves the tablet
  `Building` forever, exactly like `FailRestore`** — this apply arm never
  touches the tablet map on failure; the actual target-table cleanup (see
  below) is the import **driver**'s own separate, best-effort follow-up
  call through the ordinary `DropTableSchema`/`DropTableTablets` path, not
  something this pure state machine does atomically with the fail
  transition (dropping a table is itself a multi-step commit sequence).
  This is the one deliberate divergence from `restores`' own "leave it for
  manual `DeleteTable`" stance: real DynamoDB's own `ImportTable` rolls
  back a failed import's target table automatically, so `animusd::import`
  does too — but that rollback is driver-orchestrated, not catalog-time.
  `Metadata::import_by_client_token(token)` is the `ClientRequestToken`
  idempotency lookup — **not** scoped by table the way
  `export_by_client_token(table, token)` is, since a retried `ImportTable`
  call names the same target table by construction (a different name
  would already collide with the just-created target's own schema before
  the token lookup could matter), so a bare token match is enough.
  `syskv::EntityKind::Import`/`import_key` follow the usual per-entity
  mirror conventions (no `Delete` arm needed, the identical `Export`
  reasoning); `is_relayable_command` allows all three, the identical
  `BeginExport`/`CompleteExport`/`FailExport` reasoning (the import job
  may run on any node). See `crates/animusd/CLAUDE.md`'s own ADR 0068 PR 2
  entry for the driver, the item→row derivation, and the object-resolution
  mechanics.

## What's non-obvious

- **The sync/driver split is deliberate.** All consensus logic is in the sync
  `RaftCore` (unit-testable, deterministic); the driver only does I/O. When
  changing protocol behavior, change the core and keep it I/O-free — don't reach
  for the env inside it. The driver races `env.recv()` against a timer via
  `futures::select`, drawing `entropy` every iteration for randomized election
  timeouts.

- **The WAL `fsync` is raced inside that `select`, not awaited before it
  (issue #279).** `drive` used to `persist_wal` → `select` → step →
  `persist_wal` → send, both persists inline. That livelocks the control group
  whenever an `fsync` outlasts the 150 ms `election_base`: the blocked loop
  sends no heartbeats and re-arms no election deadline, followers campaign, each
  leadership change's no-op commit makes more persist work, repeat. The control
  group is not a bystander to the workload that surfaced this in the data plane
  — it is one of the replicas `fsync`ing concurrently during a
  split-during-backfill. Now only the messages that make a **durability claim**
  wait for their persist round (`RequestVoteResp{granted}`,
  `AppendEntriesResp{success}`, `RequestVote`, `InstallSnapshotResp`);
  `AppendEntries`/heartbeats and pre-vote traffic ship at once, which is what
  keeps the group alive. The accounting lives in **`persist_round.rs`, shared
  with `animus-cp-data`'s driver** — read its module doc before touching any of
  this. Two things specific to this plane:
  - **Three drainers, not two.** The consensus loop, the apply task's
    compaction rewrite, and the *public* `RaftNode::flush` (a graceful
    shutdown calls it from outside the driver). All three go through
    `persist_round::drain_for_round`, which is the only sanctioned drain
    precisely so a third or fourth one cannot take records without numbering
    the round that covers them.
  - **`flush`'s old doc claimed "the driver is parked, so this is the sole WAL
    writer".** That precondition is void now and is the exact shape of hazard
    the engineering-lessons log warns about: when a synchronous step becomes
    concurrent, every other writer's unstated "…while the loop is blocked" is
    load-bearing and must be re-examined.
  - This plane never quiesces (ADR 0048 fork G), so the timer arm is always
    present and the loop's `fully_durable` release is re-evaluated at least
    once per heartbeat interval — a belt the data plane does not have.
  Regression: `tests/slow_disk_no_livelock.rs` (verified red on the pre-fix
  driver across four seeds: 2/10 proposals accepted, the group leaderless).

  **This same "one slow thing on the shared driver task starves everyone"
  shape recurred on the *network* side (issue #661, S-07d)**: `drive`'s own
  outbound dispatch (`for (to, msg) in outs { env.send(to, bytes).await; }`)
  sequentially `.await`s one peer at a time; `ProdEnv::send_stream` used to
  run its `TcpStream::connect`+write inline with no timeout, so one
  silently-unreachable peer (a recreated pod's collapsed old network
  endpoint — exactly what a wiped-`EmptyDir` voter restart looks like)
  could ride the OS's own multi-minute TCP retry timeout and starve
  heartbeats to every *other* peer queued behind it in the same round —
  cluster-wide leaderlessness for 60+ seconds, invisible to `SimEnv` (no
  real sockets, no OS TCP timers). Fixed in `animus-env`'s `ProdEnv`
  (spawn + bounded `SEND_TIMEOUT`), not here — see
  `docs/engineering-lessons.md`'s matching entry and `wiped_voter_rejoin.rs`
  (this crate's own three `SimEnv` cells proving the *Raft protocol* side
  of a wiped-voter rejoin was never the bug: pre-vote's log-up-to-date
  check already makes a fresh, empty-log rejoiner safe).

  **`RaftNode<E>` now carries its own `halted: Arc<AtomicBool>`, mirroring
  `animus-cp-data::RaftKvNode::shutdown`/`is_halted` exactly (ADR 0038's
  2026-09-19 amendment, issue #939)**: `halt()`/`is_halted()` are the public
  latch/query pair, and `persist_wal`'s `env.append(WAL, ..)`/`env.sync(WAL)`,
  `meta_apply_and_compact`'s system-keyspace `merge_batch` write, its
  `install_syskv_image` `InstallSnapshot` install, and its WAL-compaction
  `env.replace` are all `if let Err(e) = ... { assert!(halted.load(SeqCst),
  "... while running: {e}") }` — tolerated only while `halted` is set, in
  which case the caller returns/skips without advancing anything that call
  would otherwise have advanced (see each function's own doc for exactly
  what). A failure while *not* halted stays a hard panic, live or not.
  **Unlike `RaftKvNode`, this crate's driver tasks (the consensus loop,
  the apply task) have no exit path of their own gated on `halted`** — it
  only ever changes what a *subsequent* I/O failure means, never when the
  loops stop; that is still entirely `task.abort()`'s job.
  `animusd::Node::shutdown`/`shutdown_and_wait` call a new
  `Node::halt_local_control()` (a no-op on a data-only node's
  `ControlHandle::Remote`) right alongside `ClusterEdgeState::
  halt_hosted_cp_groups`, before their hard `task.abort()`.
  **Test-authoring consequence, updated**: `DiskConfig::set_enospc_prob`/
  `set_error_prob` can now be pointed at a live node's disk in this crate's
  tests **once `halt()` has been called first** — that is the intended new
  regression-test idiom (`tests/halted_gate_apply_and_wal_fault.rs`); pointed
  at a node that is *not* halted, the identical fault still panics the test
  process, exactly as before this fix (this is what the "live" half of that
  test file's own pairs proves). `DiskConfig::set_fsync_lie_prob` (never
  errors — `sync` returns `Ok` and silently leaves the bytes buffered) and
  `torn_tail_on_crash`/`corrupt_on_crash` (fire only at `Simulator::crash`,
  not mid-`.expect()`/assert) remain safe regardless of `halted`.
  **Coverage gap, left open**: the WAL-compaction-rewrite and
  `install_syskv_image` sites are gated identically but have no dedicated
  regression — triggering either deterministically needs a genuine
  `SNAPSHOT_THRESHOLD` compaction or a received `InstallSnapshot`, which
  `tests/halted_gate_apply_and_wal_fault.rs` doesn't attempt to construct.
  There is also no `Drop for Node` counterpart in `animusd` for the control
  plane the way issues #282/#279 eventually added for the CP data plane
  (`docs/engineering-lessons.md`'s matching entry) — a panic that drops a
  `Node` with no explicit `shutdown()` call still leaves this plane's
  `halted` unlatched.

- **One apply model, generic across both planes (ADR 0017, cut over to
  `Metadata` by ADR 0038 PR3).** `StateMachine::DRIVER_APPLIED = true` is now
  set for **both** `Metadata` (this crate) and the data plane's `KvState`
  (`animus-cp-data`) — the core never applies in-core for either; it buffers
  each committed-and-durable command as an effect (`drain_apply`, which only
  hands out fsynced commands, since engine I/O is async and the core is
  sync) for an async **apply task** to apply to a real `StorageEngine`.
  For `Metadata` that apply task is `node.rs`'s `meta_apply_loop`/
  `meta_apply_and_compact` — see that module's doc and the "syskv.rs"/
  "mirror.rs" entries below. `DRIVER_APPLIED = false` (in-core, synchronous
  apply) is still the trait default and is exercised by
  `generic_state_machine.rs`'s toy state machine (proving `RaftCore<C, S>`'s
  genericity in both directions), but no real state machine in this codebase
  uses it anymore.

- **Pre-vote (ADR 0009).** An election timeout does **not** campaign directly —
  the node becomes a `PreCandidate` and runs a `PreVote`/`PreVoteResp` round
  *without bumping its term*; only a pre-vote majority triggers the real,
  term-incrementing `start_election`. Peers grant a pre-vote only with **no live
  leader** — `role == Leader`, or `leader_id.is_some() && now < election_deadline`,
  or (**issue #930, 2026-09-19**) a role-gated `voted_for.is_some() && now <
  election_deadline` while still `Follower`/`Candidate` — so a briefly-stalled
  node can't inflate the term and disrupt a healthy leader. The `voted_for` arm
  closes a real gap: `leader_id` is set only by `handle_append_entries`/
  `InstallSnapshot`/`become_leader`, never by a granted real vote, so a voter
  that had just granted a real vote to the term's eventual winner had *no*
  lease at all until that winner's first `AppendEntries` arrived — a window in
  which a different, unprotected voter's own timeout could win a pre-vote (and
  then real) election, deposing the just-elected leader. **The role gate is the
  load-bearing part**: a role-less `voted_for.is_some()` check deadlocks the
  ordinary post-leader-crash re-election, because every survivor already holds
  a stale `voted_for` for the dead leader that a mere timeout never clears,
  while `start_pre_vote` keeps refreshing `election_deadline` on every retry
  round regardless — see ADR 0009's 2026-09-19 amendment and
  `docs/lessons/code-patterns/2026-09-19-a-per-term-commitment-must-not-share-
  a-deadline-a-different-retry-loop-refreshes.md`. Pre-vote messages **bypass**
  higher-term step-down — the sole
  exception is a *rejecting* `PreVoteResp` with a higher real term, which reverts
  the pre-candidate to a follower at that term. Tick semantics: a multi-node
  election now needs a `PreVoteResp` grant fed before the real
  `RequestVote`/`RequestVoteResp`; a single-node group still elects on one tick
  (self is a pre-vote majority). **`set_election_timeout` — the setter this
  used to describe as configuring the base for a node doing real disk I/O —
  was deleted (issue #313, 2026-09-01): it had zero call sites, no assembly
  layer to widen it was ever built, and the doc text describing that
  assembly layer was aspirational, not a real gap left for later.**
  `election_timeout()` (read-only) survives — `transfer_leadership` arms its
  deadline from it, and it now also backs the driver's own abort-observability
  log (see the "Leadership transfer" entry below).

  **`leader()`'s own hair-trigger clear on this timeout is exactly right for
  consensus and exactly wrong for an operational health/readiness probe
  (issue #595) — see `RaftCore::leader_within`'s own doc and ADR 0020's
  2026-09-04 amendment for the full account.** `RaftCore::
  last_leader_contact: Option<(NodeId, Nanos)>` is a second, purely
  observational field: set only at a genuine leader contact
  (`handle_append_entries`/`handle_install_snapshot`'s valid-leader-for-
  this-term path, `become_leader` recording itself) and cleared only on a
  real higher-term step-down — **never** by `start_pre_vote`/
  `start_election`'s own `leader_id = None`, which is this node's own local
  suspicion with no evidence the leader actually failed. `leader_within
  (now, max_age)` (and `RaftNode`/`ControlHandle`'s thin wrappers, the
  latter's `Remote` variant falling back to `leader()` since the wire
  carries no contact timestamp yet) reads it against a caller-chosen grace
  window; `animusd::admin::health` is the one production consumer, gated at
  `3 × election_timeout()`. **Must never be read by any election/pre-vote/
  safety/replication decision** — `leader()` itself is completely
  unchanged and still backs every one of those. Regression:
  `tests/leader_within_hysteresis.rs`.

- **Leader lease on the real vote, check-quorum, conceded candidacy (ADR 0009's
  2026-10-29 amendment).** Pre-vote only guards the pre-vote phase: a starved
  follower holding a stale pre-vote grant still sends a real `RequestVote`, and
  `handle`'s step-down on any higher term used to depose a healthy leader.
  `RaftCore::leader_lease(now)` (pub): leader, and either quiesced, inside
  `lease_grace_until` (set by `become_leader` seeding and `arm_lease_grace` on
  every leave-quiescence site), or a quorum of voters (self counted) in
  `last_contact` within `stretched_base()`. `handle` checks it **first**, before
  the quiescence wake and the step-down: a higher-term `RequestVote` is ignored
  (no reply, no term adoption; `heard_from` and `stranger_notice` still run;
  `rv_ignored_lease`) unless the candidate is the leader's own `transfer_target`
  (the transfer bypass is local state, **no wire field**: a flag would reach the
  raftkv-wire binary codec and need a frame version plus a `Gate`). Only the
  leader holds the lease; a follower in lease still grants (documented limit).
  Check-quorum is lease validity, **not** an active step-down, and a leader
  **always refuses pre-votes** (`live_leader`): both choices were forced by the
  CPU-starved sims, where a leader's acks sit in its own queue past any window
  (making the pre-vote follow the lapsed lease regressed density cell 3 seed
  `s11`). Third part: a `Candidate` that **grants a pre-vote steps back to
  `Follower`** (keeps term and `voted_for`, `candidacies_conceded`), otherwise it
  can win a stale term a moment later and be deposed by the node it waved
  through via that node's higher-term `AppendEntriesResp`, which the lease cannot
  stop. Tests: `tests/it/leader_lease.rs`. Any test that wants a disruptive
  higher-term candidate to depose a leader must first let the lease lapse (no
  acks for `election_timeout()`).
  **The pre-vote grant (`handle_pre_vote`) also consults the cluster check**
  (issue #667): `Refused` always refuses; `Pending` refuses only when the PreVote's
  `last_log_index`/`last_log_term` is non-zero (the cluster is established), so a
  wiped, check-pending voter cannot help a live follower form a pre-vote majority
  (`pv_refused_unchecked`; test `wiped_voter_with_pending_check_refuses_pre_vote`)
  while a genesis group, where every fresh replica is `Pending` with an empty log,
  still elects promptly (`genesis_group_of_pending_nodes_elects_via_pre_vote`).
  Real votes keep the unconditional `blocks_voting()` gate. Any new grant path
  must consult the same check.

- **Learner (non-voting) membership class (ADR 0058 Train 1).** `RaftCore`
  gains a per-member `role`: alongside the existing voter `config`, a
  parallel `learners: BTreeSet<NodeId>` is kept in sync by the identical
  config-in-log discipline (a membership-change `LogEntry` carries both sets
  together, gated on the same `config.is_some()` check `config_at`/
  `config_change_in_flight` already use — see `LogEntry::learners`'s doc).
  Three points worth stating explicitly, since they are easy to get backwards:
  - **`peers`/`cluster_size` are derived from voters alone** (`apply_config`) —
    a learner is never in `peers`, so `maybe_advance_commit`'s replica tally
    and `majority()` need **zero** learner-awareness; this is what makes the
    "a learner never counts toward quorum" safety property hold by
    construction rather than by a scattered set of checks. A learner *is*
    still replicated to (its `match_index` tracked in the same
    `next_index`/`match_index` maps) via an explicit `peers ∪ learners` union
    at exactly three call sites: `broadcast_append`'s targets,
    `become_leader`'s next_index/match_index/last_contact seeding, and
    `quiesce_entry_ok`'s catch-up-complete check (plus `broadcast_quiesce`'s
    targets, so a fully-idle group's learners stop ticking too).
  - **A learner never campaigns for free** — `start_election`/`start_pre_vote`
    already gated on `is_voter()` before learners existed (the "pre-start a
    to-be-added node" gotcha below), so a learner (which is never in
    `config`) is simply a *durable* instance of that same transient state,
    not new logic. **The granting side does NOT additionally gate on voter
    membership** (issue #1019, 2026-09-21): `handle_request_vote`/
    `handle_pre_vote` grant purely on term, log up-to-dateness, and vote
    lease, exactly like any other Raft responder — never on `self.is_voter()`.
    Only `handle_vote_resp`/`handle_pre_vote_resp`'s **tallying** side (the
    candidate's own config, `self.config.contains(&from)`) enforces "a
    learner never influences an election," and that alone is sufficient —
    the responder-side gate this bullet used to describe as "a second,
    structurally-redundant line of defense" was removed because it wasn't
    redundant: a promoted-but-not-yet-caught-up learner's own `is_voter()` is
    stale relative to what a majority already committed (a membership entry
    takes effect on **append**, not commit — see the point above), and
    gating granting on it reproduced a permanent election deadlock whenever
    the leader died right after replicating a promotion to everyone except
    the promoted node. **Gotcha**: don't reintroduce a membership check on
    the granting side for "defense in depth" — trace whether the property
    already holds on the candidate's tally (it does) before adding a second,
    staler copy of the same decision. See ADR 0058's matching 2026-09-21
    amendment and `crates/animus-control/tests/
    learner_promotion_leader_crash.rs` for the reproduction.
    **A second, companion fix in the same change**: a non-voter's belief in
    a live leader (`leader_id`) and its pre-vote lease on a real vote it
    once granted (`handle_pre_vote`'s `voted_lease`) used to decay only as
    a side effect of the `Follower → PreCandidate` role transition a
    VOTER's own election timeout causes — a transition a learner can never
    make (that's the whole point of the `is_voter()` campaign gate above),
    so both could go stale forever, silently reinstating the same
    deadlock through a different door. `start_pre_vote`'s `!is_voter()`
    early return now also sets `vote_lease_lapsed = true` (a new
    liveness-only field, reset `false` at every real-vote-grant/self-vote/
    term-change site — see the field's own doc), which
    `handle_pre_vote`'s `voted_lease` conjuncts on. **Gotcha #2, the sharp
    one**: the obvious variant — clearing `voted_for` itself on the same
    signal — is unsafe; don't do that. `voted_for` is
    Raft hard state ("at most one real vote per term"); the candidate-side
    tally does **not** make clearing it safe, because the responder here
    genuinely *is* a voter in the candidates' own already-committed
    configs — only its own view is stale. Clearing it can let a node grant
    two different real candidates a vote in the same term, letting each
    reach its own majority: two leaders, one term. Only the pre-vote
    lease — a liveness optimization, never a safety mechanism — may lapse;
    `voted_for` itself is untouched by this fix. See
    `crates/animus-control/tests/non_voter_vote_lease.rs` for the
    dedicated unit cell pinning both halves (lease lapses; a second real
    vote in the same term still doesn't).
  - **The public surface is additive, not a signature change.** The existing
    `change_membership(voters)` keeps its exact old signature and behavior
    (learners untouched, byte-identical when no learner exists) — it gained
    one guard (`voters.is_disjoint(&self.learners)`, forcing a promotion
    through the dedicated method instead of an ambiguous direct add) but no
    new parameter, so every pre-existing call site across `animus-control`/
    `animus-cp-data`/`animusd` compiles unchanged. The new transitions are
    three sibling methods: `add_learner`/`promote_learner`/`remove_learner`
    (mirrored one-for-one as thin wrappers on `RaftNode` and
    `animus-cp-data::RaftKvNode`, exactly like `change_membership`'s own
    wrapper). `learner_caught_up(id, threshold)` is a pure predicate over
    already-tracked `match_index` state — the promotion-criterion primitive a
    later layer (the host reconciler) decides *when* to call; this train
    ships the primitive only, not the reconciler sequencing.

  Snapshot/WAL: the learner set rides the identical path the voter config
  already does — `LogEntry::learners`, `RaftMsg::InstallSnapshot::learners`,
  `WalRecord::Snapshot::learners`, `PersistedState::snapshot_learners` — so it
  survives compaction, `InstallSnapshot` catch-up, and restart the same way
  `config` does. `animus-cp-data::codec.rs`'s hand-rolled binary wire codec
  needed its own explicit encode/decode arms for both new fields (codec
  version bump to `22`) — the "grep every gating match site when a
  replicated/forwarded enum gains a variant" lesson applies just as much to a
  hand-rolled codec's field list as to a command-enum match arm; a codec that
  silently dropped `learners` on the wire would desync every replica's view
  of who is a learner the moment any message crossed it.

  **Deliberately out of scope for this primitive** (left to the reconciler
  layer, ADR 0058 Train 2 or later): notifying a *removed* learner of its own
  removal the way `departing`/`RaftMsg::Removed` (issue #1061, below) does for
  a removed voter (harmless — a removed learner can never campaign regardless
  of whether it learns about the removal, since it was never in `config` to
  begin with; and its host reconciler's `config_excludes_me` is already true
  for any learner, so `Metadata` alone releases it; only a cleanliness
  concern, not a safety one) and any policy for *when* to call
  `promote_learner` (the host reconciler's replica-move sequencing).

  **`RaftCore::config_history()` (issue #944)**: a small bounded ring
  (`config_history`, capacity 64, oldest dropped, never rebuilt at
  recovery) of every distinct `(config, learners)` pair this core has
  adopted, appended **synchronously inside `apply_config`** — the one call
  every real transition funnels through, whether it's a leader's own
  `add_learner`/`promote_learner`/`change_membership` call (mutating this
  core directly, from whatever task calls it — for `animus-cp-data` that's
  the host reconciler's own tick, not the consensus/drive loop) or a
  follower's own per-entry `log_append` while draining a batched
  `AppendEntries`. This is deliberately **not** the same mechanism as
  `animus-cp-data`'s `VoterHistory` (issue #596), which samples
  `config()`/`learners()` from OUTSIDE, once per consensus-loop iteration —
  fine-grained enough for a voter-set change (bounded by this core's own
  per-message processing) but NOT for the learner set specifically, since a
  caller invoking two membership-changing methods back-to-back (or a
  follower draining several batched entries) can mutate this core more than
  once before an external sampler next gets scheduled, silently coalescing
  the transient learner phase away — see `crates/animus-cp-data/CLAUDE.md`'s
  matching entry and `crates/animusd/tests/learner_reconfigure.rs` for the
  flake this closed. Recording at the mutation site itself cannot miss it,
  regardless of which task or how much batching triggered it. A pure
  accessor — `config_history()` never blocks or mutates anything.

- **Removing a voter: explicit `RaftMsg::Removed` notice (ADR 0058's issue
  #1061 amendment; supersedes the ADR 0029 `departing` prose).** A removed
  voter must be *told*, by a positive channel — never by a timeout, never by
  a snapshot. Read the amendment for the whole design; the gotchas that are
  not derivable from the doc comments:
  - **A departing peer is never shipped an `InstallSnapshot`.** `replicate_to`
    sends `Removed` when `next_index <= snapshot_index` for a `departing`
    peer (and only once the removing entry is **committed**), and drops that
    peer's transfer bookkeeping so `snapshot_transfer_in_flight` cannot wedge
    a compaction defer. A peer the log still covers keeps getting ordinary
    `AppendEntries`.
  - **Everything sent to a departing peer rides one *time-based* send gate**
    (`departing_send_gate`, `DepartingPeer::sched`, `now_hint`). Not tick-count
    based: under a sustained writer `replicate_now` keeps pushing
    `heartbeat_deadline` out, the heartbeat tick never fires, and a
    tick-counting schedule would either send a notice per write or never.
    `now_hint` is the last `now` `tick`/`handle`/`replicate_now` was driven
    with (`replicate_to` has no `now` parameter and should not grow one).
    Any reply from the peer resets the gate (`note_departing_reply`).
  - **`departing` is re-derived, not cleared, in `become_leader`**
    (`removals_in_log`): bounded by the config entries the leader's own log
    retains. A removal compaction has folded into the snapshot is invisible —
    the snapshot carries only the config *at* its boundary, and extending it
    would be a WAL/snapshot format change (ADR 0073) for a duty
    `stranger_notice` discharges for free. Do not "fix" that bound by adding
    a persisted removed-peers set without reading the amendment.
  - **`stranger_notice`**: a leader answering a `PreVote`/`RequestVote` from a
    non-member (of its current config) also sends the notice, stamped with the
    precise removing entry if still in the log, else the newest committed
    config entry/snapshot boundary. Needs no leader-side memory; this is what
    survives the `DEPARTING_NOTICE_GIVE_UP` (5 min) bound, compaction and
    leadership change. Not sent for a member (voter or learner), by a
    non-leader, or for an uncommitted stamp.
  - **The peer records a volatile `removed_by_leader` stamp and never writes
    it into `config`/`learners`.** `is_voter()` reads it (so `start_pre_vote`/
    `start_election`/`TimeoutNow` treat the node like a learner); granting
    votes is deliberately *not* gated on it (#1019 — do not add a membership
    check on the granting side). The guard compares `(term, index)` stamps
    lexicographically against the node's latest self-including config entry,
    snapshot boundary or initial config (`latest_self_membership_stamp`);
    `refresh_removed_flag` clears it when a later self-including entry or
    snapshot lands (re-add). `RaftCore::config()` still lists a node that has
    been told it was removed — by design; anything asking "was I removed" must
    consult `removed_by_leader()` too (the host reconciler's
    `gather_facts` does).
  - **The prototype's responder-side candidate-recognition guard in
    `handle_request_vote` was deliberately not kept**: a zombie's log lacks the
    removal entry, so every current voter already refuses its vote on
    `log_ok`. `learner_promotion_leader_crash.rs`'s
    `promoted_candidate_wins_election_after_leader_dies_right_after_commit` is
    the standing guard against adding one back.
  - **Two silence bounds, not one (2026-09-29 live check).** A departing
    peer is dropped after `DEPARTING_NOTICE_GIVE_UP` (5 min) of silence from
    its last reply — unless it is on the **short** bound,
    `DEPARTING_QUIET_GIVE_UP` (30s): `DepartingPeer::quiet` marks peers that
    already **acked** their notice and peers **inherited** at
    `become_leader`. Both are overwhelmingly peers that have *left* (their
    host released the replica), and a released replica can never reply, so
    the long bound just spent five minutes of frames per removal at a closed
    stream (and every leadership change re-armed it for every removal still
    in the retained log). Any reply resets the clock (`note_departing_reply`),
    so a live peer is unaffected, and a peer cut off early is still told by
    its own campaign (`stranger_notice`). Do not collapse the two into one
    constant without re-reading why a leader's own just-made, unanswered
    removal keeps the long one. `quiet` (like `since` and `sched`) lives in the
    per-peer `DepartingPeer` value in `departing`, so it is dropped with the
    entry by construction — no satellite map to prune.
  - **`RaftCore::removal_stats()` (`RemovalStats`)** are lifetime counters the
    core keeps as plain facts (`notices_sent`/`notices_acked`/
    `notices_ignored`/`departing_dropped`); the CP-data driver emits the
    deltas as `Metric::CpRemovalNoticesSent`/`Acked`/`Ignored`/
    `CpDepartingPeersDropped`. An ack from a peer **not** in `departing`
    answers a `stranger_notice` and counts as acked (the first draft filed
    those as ignored, which made `ignored == sent` on nodes that saw
    not-yet-added joiners campaign); `ignored` is a peer-side notice that
    failed a guard, or a leader-side ack covering nothing awaited
    (`removal_index == 0`, or below the awaited entry).
  - `ships_before_durable` lists both new variants (no vote, no durable
    state). Tests: `tests/removal_notice.rs` (bare-core harness — note it
    must emulate the driver's snapshot-image build for the `DRIVER_APPLIED`
    `Metadata`, or a snapshot path silently sends nothing and a
    "no snapshot" assertion passes vacuously).

- **A declined `InstallSnapshot` offer must resolve on the leader
  (`handle_install_snapshot_resp`, found live 2026-09-29, pre-existing).**
  A receiver that refuses an offer as redundant replies `last_index: 0,
  next_offset: 0` on purpose (never the shape of a completed install, PR
  #1048), and *nothing on the leader used to act on it*: `next_index` — reset
  to 1 by a `needs_snapshot` echo whose `snapshot_served_through` lagged a
  base that had since moved — stayed at 1, so the leader re-offered chunk 0
  on every heartbeat forever, the reply handler's `snapshot_send.entry(..)` + `acked_offset.get_or_insert(0)`
  left a phantom in-flight record (which the driver reads as
  "defer compaction", then counts a `CpSnapshotTransferRestarts` every
  `COMPACT_DEFER_IDLE_CEILING` at zero write rate), and the follower got no
  entries. The fix keys on the unambiguous shape: `(0, 0)` answering a chunk
  at **offset 0** (an accepting receiver always buffers it and reports
  `next_offset > 0`; a receiver that lost its buffer only ever reports `0` to
  a chunk at a *nonzero* offset) means the receiver holds state through the
  offer's base (`SnapshotSend::offer_base`, written at each send), so
  `match_index`/`next_index`/`snapshot_served_through` advance to it and the
  transfer is forgotten. Two gotchas: (1) the sender may resend the offset-0
  chunk up to `SNAPSHOT_ACK_RESEND_CAP` times before its first ack, so a
  *duplicate* refusal arrives after the first was handled — it must not
  re-create the phantom entry (the second guard); (2) a bare-core test needs
  its message delivery to take **a tick per hop**, not run to a fixpoint —
  with `needs_snapshot` set, a leader's `AppendEntries` and the follower's
  acks legitimately ping-pong at RTT rate while its engine digests, which a
  recursive pump reads as a storm. Regression:
  `tests/declined_snapshot_offer.rs` (red without the fix on every seed;
  note the absent third voter is *legitimately* re-offered a snapshot
  forever, so count only offers to the live peer).

- **Leadership transfer (`RaftCore::transfer_leadership`, ADR 0029).**
  Originally a per-tablet CP-data primitive living here because the sync
  core is shared, described in an earlier revision of this note as
  something "the control plane never calls" — **stale since ADR 0037**:
  `animusd::ClientCtx::admin_remove_control_member`'s leader-self-removal
  branch (`POST /admin/control/member/remove`) now arms one directly on
  the **control** group too, for the identical Raft §3.10 reason (the core
  always rejects removing the current leader, so relocating it needs a
  handoff first). `change_membership` always rejects removing the current
  leader, so relocating a leader's own replica needs a Raft §3.10
  handoff: arm a transfer to a voter with `peer_match(target) >= commit_index()`
  (no config change in flight; records a **single** one-election-timeout
  deadline **at arm time, from `now`, not re-derived from replication
  progress** — see the issue #405 note below for the caller-side
  consequence of that), then
  **freeze** `propose`/`change_membership` (return `NotLeader` hinting the
  target) so the log stops growing, and send `TimeoutNow` only once the target
  **reaches `last_log_index()`** (re-sent every heartbeat until step-down). A
  target that never steps down by the deadline **aborts** (clears the arm,
  resumes proposals). Re-arming the same target is idempotent and does **not**
  push the deadline (else a perpetual retry starves the abort check). The selector
  and the arm gate must read the *same* threshold, and the return value ("did it
  arm") must never be discarded — see the engineering-lessons log (root
  `CLAUDE.md`) for the war story where they diverged.

  **A single arm attempt can legitimately fail with no retry of its own
  (issue #405, `animusd`'s own gotcha, noted here since the root cause
  lives in this method's own gate).** `transfer_leadership` is meant to be
  re-armed every tick by a caller that needs the target to *eventually*
  catch up (`RaftKvNode::reconfigure_step`'s per-tablet pattern, its own
  doc above) — a **one-shot** caller like `admin_remove_control_member`
  instead calls it exactly once, so the arm only succeeds if `peer_match
  (target)` has already caught up to `commit_index()` at that precise
  instant. Ordinary background control-group churn (a liveness `UpsertMember`
  proposal, a placement reconcile) can advance `commit_index` between an
  operator's own "are the voters converged yet" check and this call, and a
  loaded machine widens that window — see `crates/animusd/CLAUDE.md`'s
  issue #405 entry and `docs/engineering-lessons.md`'s matching entry for
  the full account and the fix (retry the *whole admin call*, not just the
  side effect, since every refusal this one-shot arm can produce is
  equally retryable and maps to the identical HTTP status).

  **The abort above used to be cleared with no log, metric, or trace
  anywhere in the path (issue #313, fixed 2026-09-01) — now observable.**
  `RaftCore` itself stays pure/I/O-free (ADR 0003), so `node.rs`'s driver
  loop (`drive`) diffs `RaftCore::transfer_target()` across each
  `tick`/`handle` step, the same idiom `record_transition` already uses for
  election metrics: a `Some -> None` clear while still `Leader` is the
  deadline-timeout abort this section describes — logged
  (`tracing::warn!`, naming the target and the `election_timeout()` budget
  it had to fit in) and metered (`Metric::ControlTransferAborted`,
  `/metrics`'s `control_transfer_aborted`). A `Some -> None` clear while no
  longer `Leader` (this node itself stepped down to a higher term — the
  transfer likely succeeded, or was superseded by a different election) is
  logged at `info` with no metric — an operator chasing a stuck transfer
  cares about the abort case, not every routine completion.
  `RaftNode::transfer_target()`/`ControlHandle::transfer_target()` also
  surface the **live** armed target (or `None`) via `/admin/raft`'s
  `transfer_target` field, mirroring `voters`' "this replica's own view"
  diagnostic scope — `Remote` always answers `None` (no local `RaftCore`,
  and the wire carries no such signal). Regression:
  `tests/metrics.rs::aborted_leadership_transfer_is_observable` (arms a
  transfer, kills the target before it can ever see `TimeoutNow`, drives
  past the deadline, asserts the metric moved and the leader survived) +
  its seed-reproducibility sibling.

  **`RaftCore::set_election_timeout` — the setter, not the read-only
  `election_timeout()` accessor above — was deleted in the same change.**
  It had zero call sites (grep-verified) despite its own doc comment
  describing an "assembly layer" meant to widen it for a node doing real
  disk I/O; that assembly layer was never built, and — confirmed by
  reading `handle_timeout_now` — it was never the "missing `TimeoutNow`
  half" either: a received `TimeoutNow` already campaigns immediately via
  `start_election`, bypassing the election timer entirely, so this setter
  could not have made a transfer faster or more reliable even if wired up.
  Genuinely unused, aspirational API, not a documented gap worth leaving
  in limbo — see ADR 0009's matching 2026-09-01 amendment. If a real need
  to widen the timeout for a slow-disk node resurfaces, re-add the setter
  alongside its actual caller in the same change.

- **Snapshot transfer is chunked and O(chunk), not O(state).** A follower
  behind the compacted prefix is caught up via a chunked `InstallSnapshot`,
  all in the sync core (deterministic). `snapshot_chunk_for` **slices
  `snapshot_blob` by reference — it does NOT re-serialize per chunk**; a
  naive per-chunk serialize on a multi-MB metadata pins the loop past the
  election timeout (a self-sustaining election storm, invisible to
  `SimEnv`'s virtual clock). Blob management is keyed on
  `S::DRIVER_APPLIED`, **not** "in-core vs. data-plane" — since ADR 0038
  PR3's cutover, `Metadata::DRIVER_APPLIED = true` too (see `meta.rs`), so
  this plane's own blob is built **lazily on demand**, the identical shape
  to the data plane's:
  - **A non-`DRIVER_APPLIED` toy state machine** (`generic_state_machine.rs`
    only — nothing real in this workspace uses `DRIVER_APPLIED = false`
    anymore) keeps the blob **eagerly**, so the invariant `snapshot_index >
    0 ⟹ blob.is_some()` holds and a chunk is never a 0-byte ship
    (regression:
    `install_snapshot.rs::caught_up_control_node_reships_non_empty` proves
    this for `Metadata` specifically by hand-driving the eager-image
    contract as a stand-in for the real apply task — see that test file's
    own module doc for why: it decouples the chunk-mechanics tests from a
    real `StorageEngine`/`syskv_image` scan entirely).
  - **`DRIVER_APPLIED` (both planes — the data-plane KV and, since ADR 0038
    PR3, `Metadata`):** the image is the *engine* bytes (`syskv_image`/
    `install_syskv_image` here), built **lazily on demand** by the apply
    task (`meta_apply_and_compact`'s `image_needed`/`set_snapshot_blob`
    handling) only once a replication attempt actually raises
    `take_snapshot_needed`, and dropped whenever it would go stale/idle, so
    no whole-tablet/whole-metadata image is retained at rest (regression:
    `driver_applied_sm.rs::caught_up_node_reships_non_empty_snapshot`).

  Liveness teeth:
  `install_snapshot.rs::large_snapshot_ships_in_o_chunk_time_not_o_state` +
  `tests/prod_liveness.rs`.

  **`handle_install_snapshot`'s "already at least this far along"
  short-circuit must compare against `last_applied`, not `snapshot_index`
  (found live, `assert_ts_monotonic` panic under `animus-cp-data`'s shared
  `RaftCore`).** `snapshot_index` only advances at compaction; `last_applied`
  advances on every commit and is always `>= snapshot_index`. A STALE
  transfer built between the two — the common shape under a leader that
  floods/restarts snapshot transfers under load — used to sail past the old
  guard as "not yet redundant" and, on its final chunk, rewind `last_applied`/
  `commit_index`/the log backwards. Fixed by comparing against
  `last_applied` (the `&& !state_machine_behind` override from the #554 fix
  below is unaffected — see `animus-cp-data/CLAUDE.md`'s own entry for the
  full incident, including the diagnostic improvement to
  `assert_ts_monotonic`'s panic message this shipped alongside). Regression:
  `tests/stale_snapshot_no_rewind.rs`.

  **That same short-circuit's *reply* must not reuse a genuine completion's
  wire shape (PR #1048 follow-up; a redundant-and-a-genuine-completion-ack
  wire-shape conflation).** Widening the guard's trigger condition to
  `last_index <= last_applied` made it fire on almost every
  stale/duplicate/late-arriving chunk once a peer has caught up via ordinary
  `AppendEntries` — and it used to answer that redundant case with
  `InstallSnapshotResp { last_index: self.snapshot_index, next_offset: total
  }`, nonzero the instant this node has ever compacted at all and therefore
  byte-for-byte indistinguishable, on the wire, from a genuine just-completed
  install. Two leader-side consumers trusted `last_index > 0` alone as "a
  completed install, full stop": `animus-cp-data::record_kv_outbound`
  incremented `Metric::CpSnapshotInstalls` on any such outbound ack, and
  `handle_install_snapshot_resp`'s own "transfer complete" branch reset an
  already-advanced peer's `next_index` backward to the stale offer's base via
  a bare `insert` (unlike `match_index`, which already used `max`) — forcing
  a wholly unnecessary fresh `InstallSnapshot`. Fixed by replying
  `last_index: 0, next_offset: 0` for the redundant case — the "nothing
  buffered, reset your bookkeeping for me" shape
  `handle_install_snapshot_resp`'s own "still mid-transfer" branch already
  handles — and by making the genuine-completion branch's own `next_index`
  update monotonic (`max`, mirroring `match_index`) as belt-and-suspenders.
  See `docs/lessons/code-patterns/2026-09-27-a-redundant-and-a-genuine-
  completion-ack-must-not-share-one-wire-shape.md`. Regression:
  `tests/stale_snapshot_no_rewind.rs`'s `snapshot_index > 0` case (its
  pre-existing `last_index == 0` assertion had a `snapshot_index == 0`
  scenario and so did not actually exercise the buggy branch until this
  fix).

  **A resent duplicate `InstallSnapshot` chunk must not be reprocessed as a
  fresh completion while the receiver is still `state_machine_behind`
  (found live raising `SNAPSHOT_CHUNK_BYTES` to 64 KiB).** The
  `last_applied`-based short-circuit above deliberately falls through to
  full reassembly, unconditionally, whenever `state_machine_behind` is
  true (needed for the wipe-recovery case: a restarted node's intact log
  offers the SAME `last_applied`/`snapshot_index` a fresh, empty engine
  must not discard as "already have it"). But under sustained write load,
  a leader's `SnapshotResend::Always` keeps resending the SAME
  already-fully-received final chunk on every propose-wake before it has
  processed the first completion ack (a genuine round trip, not instant) —
  and every one of those, while the receiver is still digesting the first
  copy, re-enters the "fresh" branch (`incoming_snapshot` was already
  cleared by the prior completion) and re-completes from scratch: another
  genuine-looking `InstallSnapshotResp { last_index > 0, .. }`, inflating
  `Metric::CpSnapshotInstalls` and forcing another full WAL rewrite for
  data already installed. Measured live: 141 of 149 counted installs at
  `follower_aware_compaction.rs`'s pinned seed were the exact same
  `last_index`, a single genuine image reprocessed over and over. Fixed by
  `RaftCore::last_installed_index: Option<u64>` — set the moment a chunked
  install actually completes, `None` on every fresh/recovered core
  (unlike `last_applied`/`snapshot_index`, never inherited from a prior
  lifetime) — checked at the top of `handle_install_snapshot` REGARDLESS of
  `state_machine_behind`: an offer whose `last_index` exactly matches the
  last one this node itself just installed is always a pure duplicate,
  answered with the same `last_index: 0` "no completion happened" reply,
  never touching the wipe-recovery path (whose first offer, at whatever
  index, still has no `last_installed_index` to match against and falls
  through exactly as before). See ADR 0017's matching 2026-09-27 amendment
  for the full incident and `docs/lessons/testing/2026-09-27-follower-
  aware-compaction-voters-only.md`'s own follow-up note. Regression:
  `crates/animus-cp-data/tests/follower_aware_compaction.rs`'s tightened
  bound (10, down from 60).

  **The `&& !state_machine_behind` override above is itself only sound for
  `last_index == last_applied` (found live 2026-09-27, same
  `--cluster-control 3 --cluster-data 5` bulk-seeding shape).**
  `state_machine_behind` is `true` not only in the #554 wipe-recovery
  case it was built for, but also, transiently and legitimately, in the
  window after every ordinary genuine `InstallSnapshot` completes: this
  core's own `last_applied`/`snapshot_index` advance synchronously right
  here, while the separate async apply task (`animus-cp-data`'s
  `engine_applied`) is still draining `pending_install` into the engine —
  `state_machine_behind` is recomputed live every consensus-loop iteration
  as `engine_applied < snapshot_index`, with nothing in that boolean saying
  *why* it's true. In the wipe case an offer's `last_index` is always `>=
  last_applied` (the follower's log already matched the leader's base
  before its engine was lost — typically exactly equal); in the
  post-install-transient case, an unrelated, already-obsolete transfer can
  land with `last_index` strictly BELOW `last_applied`, and the override
  used to wave that through too, reinstalling and rewinding
  `last_applied`/`commit_index`/the log — the same rewind class as the fix
  directly above, just gated on `state_machine_behind` being true for an
  unrelated reason instead of on ordinary catch-up. Fixed by only excusing
  the `==` case from the redundancy check (`last_index < last_applied` is
  now unconditionally redundant, `state_machine_behind` or not); the `==`
  case still needs the override, since that's the actual #554 shape.
  Regression: `tests/stale_snapshot_no_rewind.rs`'s
  `stale_install_snapshot_below_last_applied_is_rejected_even_when_state_machine_behind`.
  See `docs/lessons/code-patterns/` for the general "a guard's escape
  hatch keyed on a flag must check why the flag is set" lesson this is an
  instance of.

  **A threshold-triggered compaction must defer while a peer's chunked
  transfer is genuinely in flight (issue #898, the control-plane instance of
  issues #532/#537's `animus-cp-data::COMPACT_DEFER_CEILING` finding).**
  `snapshot_upto` unconditionally invalidates every peer's in-flight
  transfer the moment the base moves again (required for correctness for a
  lazily-built `DRIVER_APPLIED` blob — see that method's own doc). Without a
  defer, ordinary sustained metadata churn — not even perpetual load, a
  handful of trailing commits landing while a fresh follower's very first
  transfer is still on the wire is enough — can re-cross
  `SNAPSHOT_THRESHOLD` before the transfer lands, restarting it from chunk 0
  forever. `meta_apply_and_compact`'s own doc claimed to mirror
  `animus-cp-data::apply_and_compact`'s shape/ordering "precisely," but
  never actually adopted this gate until issue #898 — confirmed live as the
  root cause of `prod_liveness.rs`'s intermittent CI stall (issue #898,
  recurrence of #741's shape one layer deeper: a follower stalling
  permanently mid-catch-up with `control term Δ0`, not the compaction-
  convergence poll #741 itself fixed). `node.rs`'s
  `SNAPSHOT_COMPACT_DEFER_CEILING` (`SNAPSHOT_THRESHOLD * 8`, mirroring
  `COMPACT_DEFER_CEILING`'s own derivation exactly) is the fix — a
  THRESHOLD-triggered (never `image_needed`-triggered — a peer is actively
  waiting on that exact image) compaction defers while
  `RaftCore::snapshot_transfer_in_flight()` is true, up to that ceiling,
  which still bounds the WAL even if a peer's transfer never completes.
  **`snapshot_transfer_in_flight()` itself had a second, compounding gap**:
  defined purely off `acked_offset` (populated only once a peer's FIRST
  ack is *processed*), it reported `false` for the whole round trip from
  "leader ships chunk 0" to "leader processes the first ack" — a window a
  slow/contended peer or link (`ProdEnv`'s real shape) can stretch
  arbitrarily far — so the defer never engaged during exactly the window it
  mattered most. Fixed by widening the accessor to also check
  `last_sent` (set at SEND time, not ack time) — both live in one
  `snapshot_send` record, cleared together at every existing invalidation/completion point,
  so this benefits `animus-cp-data` for free (same shared `RaftCore`).
  Regression: `tests/snapshot_compaction_race.rs` (a `SimEnv` test with an
  artificially slow leader<->follower link, since `SimEnv`'s own near-zero
  default latency lets a small synthetic transfer outrun even a bursty
  churn schedule and never exposes the race).

  **Fixing that defer unmasked a THIRD, previously-latent bug** — read this
  if you ever touch `handle_install_snapshot_resp`'s mid-transfer branch or
  the defer gate above again: a leader's per-peer `snapshot_send`
  bookkeeping is never reset when that peer's
  *process* restarts (same `NodeId`, a brand-new empty `RaftCore`), and a
  restarted follower reporting `next_offset == 0` forever can never be
  reconciled against a leader that keeps resending from its own stale,
  now-unreachable non-zero offset (`handle_install_snapshot`'s `fresh &&
  offset == 0` reassembly gate can't bootstrap from a non-zero offset onto
  an empty buffer). This was **masked** before the defer fix: ordinary
  threshold-triggered recompaction fired often enough, independent of any
  peer's own transfer state, to incidentally wipe this stale bookkeeping
  clean before a restarted peer's next request ever hit it — making
  compaction fire less often removed that accidental safety net.
  `tests/control_corpus.rs`'s pre-existing
  `chunked_snapshot_receiver_stop_restart_3` caught this immediately (a
  real `StopRestart` of the receiver mid-transfer) once the defer fix
  landed. Fixed by `SnapshotSend::regressions` +
  `SNAPSHOT_OFFSET_REGRESSION_REBASE`: a peer's mid-transfer ack reporting
  an offset below the currently tracked one increments a per-peer counter
  instead of being silently absorbed by the existing monotonic `max` guard;
  once that counter crosses the (small, bounded) threshold with no
  intervening forward progress, the leader REBASES down to the peer's own
  reported truth rather than trusting its own stale record — distinguishing
  "a stale, reordered ack for the ongoing transfer" (self-heals within a
  round trip, seen once or twice — tolerate it) from "the peer's buffer
  genuinely reset" (persists indefinitely — must be honored) by consecutive
  count, not a one-shot check. See `docs/lessons/testing/
  2026-09-14-control-snapshot-catch-up-stall.md` for the full incident and
  the generalizable lesson (a fix that makes a background process fire
  *less* often can remove an accidental cleanup side effect a different
  code path was quietly relying on — re-run the FULL existing suite, not
  just the new regression, before calling a fix done).

  **Two more gaps in the same mechanism, found stress-running
  `prod_liveness.rs` under real `ProdEnv` contention (not caught by any
  `SimEnv` test)**:

  - **Fourth: the leader-only `snapshot_send`
    bookkeeping outlived losing
    leadership.** `RaftCore::handle`'s generic higher-term step-down already
    clears a stale `transfer_target` on the exact same reasoning ("a future
    `is_leader`-independent inspection must never report a transfer in
    flight for a node that isn't leading") but never extended that to these
    three maps. Since `snapshot_transfer_in_flight()` has no `role ==
    Leader` guard of its own, a sender-side entry surviving an ordinary
    leadership handoff under real contention (not a bug by itself) made
    this node's *own* local compaction defer forever afterward, on behalf
    of a transfer with no sender left. Fixed by clearing all three at that
    step-down site too.
  - **Fifth: even with the fourth fix, a peer that never acks at all
    (down, partitioned, or configured but never started — exactly what
    `large_metadata_catch_up_stays_live`'s dark node 2 is) can still wedge
    compaction forever**, since `SNAPSHOT_COMPACT_DEFER_CEILING`'s escape
    hatch is sized in `behind` and simply never grows once a burst of
    writes stops. **Three designs were tried at this one gap; the first
    two were built, validated against `prod_liveness.rs`, and only later
    found wrong against a DIFFERENT test in the plane that shares this
    same `RaftCore`** — see the lessons doc for the full chronology:
    1. A resend-COUNT proxy for elapsed time — **rejected**: it scales
       with `heartbeat_interval`, not with how slow a genuinely live peer
       might legitimately be, and `snapshot_compaction_race.rs`'s own
       slow-link test needed ~40 un-acked heartbeat resends before a real
       peer's first-ever ack, landing right at a plausible count
       threshold and reopening the original race for a transfer that was
       actually fine.
    2. A flat "time since the defer streak started" ceiling, gated on
       `RaftCore::peer_last_contact` going stale as a faster secondary
       escape — **rejected**: `become_leader` optimistically seeds EVERY
       peer's `last_contact` to the moment leadership begins (see that
       method's own doc), so a peer that never started at all and a peer
       that stopped responding mid-transfer are both "stale relative to
       leadership start" by that field alone — indistinguishable. Worse,
       a flat "time since streak started" (rather than "idle") ceiling
       conflates "this transfer has run a while" (fine — a large
       multi-chunk snapshot legitimately takes many round trips) with
       "this transfer has made no progress in a while" (the actual
       question); `animus-cp-data/tests/hlc_differential_skew.rs`'s own
       crashed-peer scenario needed the answer within a few virtual
       seconds, far tighter than any margin safe for a large real
       transfer's TOTAL duration — a single constant cannot honestly
       answer both.
    3. **Shipped**: an **idle-progress-gated** ceiling —
       `SNAPSHOT_COMPACT_DEFER_IDLE_CEILING` (2s) — that bounds idle time
       since the LAST observed forward progress, never total transfer
       duration. `RaftCore::snapshot_transfer_peers()` (the set of peers
       with an outstanding transfer — reinstated after the rejected
       peer-recency design above, repurposed) plus the pre-existing
       `RaftCore::snapshot_chunk_advances(peer)` (a genuine
       forward-progress counter — already the exact metric
       `snapshot_resend_bound.rs` uses for the identical reason) give the
       driver a real progress signal: `meta_apply_and_compact` sums
       `snapshot_chunk_advances` across every outstanding peer each pass
       and resets its own `compact_defer_since: Option<Nanos>` to `now`
       every time that sum changes, so the idle clock only ever measures
       time since the last genuine advance. `RaftCore::
       snapshot_transfer_in_flight()` needed no change for any of the
       three designs — it stays the pure, `now`-unaware fact its own doc
       says it should be; the time-awareness belongs entirely at the
       driver layer that already has `env.now()`.
  - **Sixth, found only by running `cargo test -p animus-cp-data` in
    full (not `--lib`, which skips every `tests/*.rs` integration
    binary) — the shared `RaftCore` widening from the SECOND fix above
    (issue #898's own `snapshot_transfer_in_flight` gap-closer) regressed
    `animus-cp-data`'s own, PRE-EXISTING `hlc_differential_skew.rs`.**
    A crashed, partitioned replica's phantom, never-to-be-acked
    `InstallSnapshot` chunk held `snapshot_transfer_in_flight()` true on
    the SENDER indefinitely, wedging that replica's own compaction of an
    unrelated failed-CAS burst — the exact non-row-writing-entry
    durable-watermark advance that test exists to prove (ADR 0018 §2's
    issue #804 amendment). Fixed by mirroring the SAME idle-progress-gated
    ceiling (design 3 above) into `animus-cp-data`'s own
    `apply_and_compact`/`apply_loop` — see that crate's own
    `COMPACT_DEFER_IDLE_CEILING` and its `CLAUDE.md`'s matching entry.
    **The standing lesson this cost a full validation cycle to learn**:
    any change to `animus-control`'s `RaftCore` needs `cargo test -p
    animus-cp-data` run in FULL (integration tests included), never just
    `--lib` — the two planes share this exact state machine, and `--lib`
    only runs `lib.rs`'s own in-crate `#[cfg(test)]` module, silently
    skipping every one of that crate's ~55 `tests/*.rs` binaries. Added to
    this crate's own Tests section above — see it for the exact command.
  - None of the fourth/fifth/sixth gaps has a dedicated `SimEnv`
    regression (all are real-thread-contention/real-leadership-churn/
    cross-plane shapes); validated instead by 10-20x stress reps of
    `prod_liveness.rs` per round (0 failures with the shipped design,
    versus 20-40% with only the first three fixes) plus the full
    `animus-cp-data`/`animus-control` suites for the sixth. See the
    lessons doc above for the fuller account and the generalized lesson:
    any new bookkeeping feeding a defer/backoff gate needs an explicit
    answer to "what retires this, on *every* path that can make it stale,
    not just the happy one" — "how long is too long" is an `env.now()`
    question that belongs in the driver, never a retry count or a
    same-leadership-stint contact timestamp standing in for one — and it
    must measure idle time since the last real progress, never total
    elapsed time, or it can't tell "large and slow" from "stuck" either.

  **`state_machine_behind` + `AppendEntriesResp::needs_snapshot` (issue
  #554, ADR 0009's 2026-09-02 addendum): a follower-to-leader "I need a
  fresh `InstallSnapshot` regardless of `next_index`" signal, for a replica
  whose log tail matches its leader's but whose OWN state machine is behind
  its own log's compacted start** (an engine destroyed and reopened fresh
  behind an already-compacted log — `animus-cp-data`'s reconciler engine-
  loss recovery is the live trigger; see that crate's CLAUDE.md and ADR
  0017's matching addendum for the full mechanism this core-level piece
  supports). `RaftCore::state_machine_behind` is set only by a
  `DRIVER_APPLIED` plane's own driver — **the control plane never calls the
  setter, so it stays permanently `false` here**, making
  `AppendEntriesResp::needs_snapshot`, the `start_pre_vote`/`start_election`
  campaign gate, and `handle_install_snapshot`'s state-machine-behind
  fallthrough all dead code paths for `Metadata`. Not because the control
  plane is structurally immune to the same *class* of gap (nothing today
  destroys-and-reopens a control node's system-keyspace engine the way the
  data-plane reconciler does for a tablet — `Metadata`'s own apply task
  already seeds `engine_applied` from the engine's own durable watermark
  key, `node.rs`'s `meta_apply_loop`, not `core.last_applied()` — but that
  alone means no *active* trigger exists yet, not that one could never
  exist) — flagged, not built, since a detection/request path with no live
  caller would be speculative, untestable machinery.
  `snapshot_served_through: BTreeMap<NodeId, u64>` (leader-only, volatile
  like `next_index`/`match_index`) is the companion piece that stops a
  leader from restarting a fresh transfer on every one of a behind peer's
  still-`needs_snapshot: true` acks before the peer finishes digesting the
  last one — a real livelock without it (see ADR 0009's addendum for the
  full incident). Regression: `animus-cp-data/tests/
  engine_wipe_needs_snapshot.rs` is the only live exerciser; this crate's
  own suite stays green unchanged, by construction, since nothing here ever
  sets the flag.

  **`replicate_to`'s `AppendEntries` batch is capped, not unbounded
  (issues #532/#537, ADR 0009's 2026-09-01 amendment).**
  `MAX_APPEND_ENTRIES_BATCH` (512, derivation in that constant's own doc)
  bounds how many entries a single `AppendEntries` to a lagging peer may
  carry — without it, `replicate_to` shipped the ENTIRE outstanding tail
  every call, and `replicate_now`'s wake-on-propose (`animus-cp-data`'s own
  driver, re-invoked on every single write) resent that unbounded, growing
  tail on every propose, real unbounded CPU cost regardless of whether the
  peer had acked the last one. `RaftCore::snapshot_transfer_in_flight()` is
  the companion accessor a `DRIVER_APPLIED` driver's own compaction gate
  consults to avoid a second, independent pathology once a peer falls back
  to the chunked snapshot path — see `animus-cp-data/CLAUDE.md`'s
  `COMPACT_DEFER_CEILING` entry for that half; this core only supplies the
  fact, the policy lives entirely in the driver. See the ADR amendment for
  the full mechanism and honest residual.

  **A deep in-flight window is not re-sent (issue #1304, ADR 0009's
  2026-10-14 amendment).** `inflight_sent` (per peer: highest index sent and
  when) makes `replicate_to` send nothing on a propose/ack once
  `INFLIGHT_OVERLAP_MAX_ENTRIES` (4) entries are unacknowledged, and turns the
  heartbeat into an empty `AppendEntries` at the acknowledged position until
  `INFLIGHT_RETRANSMIT_HEARTBEATS` (4) beats pass; below the depth behaviour
  is unchanged. Every message stays anchored at `next_index - 1` (the
  acknowledged position): do NOT "optimise" this into a classic pipeline
  (`prev = last sent`), a reordered or lost message then rejects and the
  reject arm's `next_index -= 1` walks the peer down into `InstallSnapshot`.
  The follower's commit index is capped at `prev_log_index + entries.len()`
  (Raft section 5.3), not its own last index. Tests:
  `tests/it/pipelined_replication.rs`.

  **A resend of an already-outstanding chunk is bounded per caller, not
  unconditional (issues #532/#537, ADR 0009's THIRD 2026-09-01
  amendment — the residual the batch-cap/compaction-defer fixes above left
  open).** `snapshot_chunk_for` used to unconditionally re-slice and
  re-send whatever chunk was still outstanding for a peer on every call,
  from every caller — under a sustained proposer this meant the SAME
  unacked chunk shipped again and again at write rate (confirmed live:
  96,451 sends for 196 real offset transitions), and the ack-handler's own
  equally-unconditional resend turned every response the flood provoked,
  including a no-progress duplicate ack, into another send — a
  self-sustaining loop bounded only by round-trip time. A `SnapshotResend`
  gate now bounds a resend of an UNCHANGED offset per call site: `Capped(0)`
  for `replicate_now` (wake-on-propose — fires on every write, so it may
  never resend without new progress), `Capped(SNAPSHOT_ACK_RESEND_CAP)` for
  `handle_install_snapshot_resp`'s own ack-driven resend (a small, nonzero
  bound — see that constant's own doc for why neither `0` nor unbounded
  works there), and `Always` for a peer's own `AppendEntries` response,
  `WakeRequest`, and a fresh leadership term — each bounded by something
  other than write rate. A genuinely NEW offset (real ack progress) always
  ships immediately at every call site, never held back. A companion fix
  closes an independent defect found building this one:
  `handle_install_snapshot_resp`'s tracked offset is now updated via `max`,
  not a bare `insert` — under the pre-fix flood's own overlapping in-flight
  sends, acks could reach the leader out of real-progress order and
  regress the tracked offset backward (confirmed: 217 such regressions in
  one run), which the flood's own sheer volume had been silently
  absorbing. See the ADR's third amendment for the full account, including
  why two narrower prototypes (skip wake-on-propose entirely; throttle it
  by propose count) were tried and rejected first — `replicate_now`'s wake
  is a single coalesced `AtomicBool` (`ProposeSignal`), so under
  `learner_catchup_under_load.rs`'s own synchronous-burst workload it was
  never the flood's real amplifier in that test to begin with; the
  ack-handler's cascade was. `animus-cp-data/tests/
  snapshot_resend_bound.rs` is the dedicated message-VOLUME regression
  (distinct from the pre-existing convergence-timing one) — see that
  test's own module doc for why a `Metric`-based measurement was necessary
  at all (`SimEnv` charges a resend flood no virtual time and little real
  time, so a timing-only test cannot see it) and why its denominator is an
  exact in-core counter (`RaftCore::snapshot_chunk_advances`) rather than
  externally polling `SnapshotSend::acked_offset`.

  **`SnapshotResend::Backoff` (issue found live, 2026-09-27): the
  heartbeat tick's own resend was `Always`, not because it was truly
  bounded, but on the mistaken theory that a fixed per-tick rate is itself
  a bound.** It isn't: a heartbeat tick fires forever, unconditionally,
  for as long as this node leads, regardless of whether the peer it's
  resending to can ever possibly catch up — a real network partition, a
  permanently wedged peer disk, or a sustained write rate that genuinely
  outpaces what the peer can ever absorb (`apply_and_compact`'s own
  documented capacity limit, `animus-cp-data/CLAUDE.md`) all leave a chunk
  "outstanding" indefinitely, and `Always` kept resending it at the FULL
  heartbeat rate (every `heartbeat_interval`, 50ms by default) for as long
  as that lasted — unbounded in ELAPSED TIME, distinct from every other
  site's own per-offset flood the amendments above closed. Live symptom
  this produced: `cp_snapshot_ships` climbing tens of thousands ahead of
  `cp_commits`/genuine snapshot installs on a heavily auto-splitting
  cluster, with node RSS growing roughly 1GB every few minutes (every
  resend is a fresh `Vec<u8>` chunk queued for send). Reproduced directly:
  `animus-cp-data/tests/snapshot_heartbeat_resend_unbounded.rs` partitions
  a follower after it falls behind the compacted log, then measures
  `Metric::CpSnapshotShips` in two successive halves of a 60s idle window
  — pre-fix, ~600 chunks (one per heartbeat) ship in the SECOND half alone,
  with zero decay. **Fixed** by a new `SnapshotResend::Backoff` variant,
  used only at the heartbeat-tick call site: resend a peer's outstanding
  chunk only while its own per-offset ATTEMPT count is `0` or a power of
  two, an exponentially-thinning schedule that ships O(log(elapsed
  heartbeats)) chunks to a permanently-stuck peer instead of O(elapsed
  heartbeats) — bounding total volume to tens, not thousands, over a
  multi-minute stall — while never fully silencing the retry (a peer that
  later reconnects is still eventually resent to, unlike a hard `Capped`
  cutoff). **Deliberately keyed off a SEPARATE counter,
  `SnapshotSend::heartbeat_attempts` (not `last_sent`'s own
  `resends`)** — found building this fix: `resends_so_far` (the counter
  `Capped` reads) only advances on a call that actually SENDS, so gating
  `Backoff`'s own schedule on it directly freezes the schedule forever at
  whatever attempt count first got suppressed (confirmed live: stuck
  permanently at `resends_so_far == 3`, never reaching `4`, the next
  power of two, since a suppressed call never increments it — this broke
  `animus-control/tests/control_corpus.rs`'s `chunked_snapshot_*_3` cells
  outright, not merely a timing flake, catching the bug before it shipped).
  `heartbeat_attempts` instead advances on every heartbeat-tick
  ATTEMPT for the peer's current offset, sent or suppressed alike, and
  resets to `(offset, 0)` whenever the tracked offset itself changes (real
  progress always restarts the backoff) — cleared with the rest of the
  `SnapshotSend` record. A still-converging transfer is
  unaffected in practice: it advances the offset well before the attempt
  count climbs past the first few doublings, so `handle_install_snapshot_
  resp`'s own `Capped(SNAPSHOT_ACK_RESEND_CAP)` ack-driven resend — which
  fires on every ack, independent of heartbeat cadence entirely — is what
  actually keeps a healthy transfer flowing; this only changes behavior
  once a transfer has gone genuinely idle for a while.

  **Review finding on this same fix, same day: unbounded doubling bounds
  total volume within any FIXED window but not the GAP between resends,
  which keeps doubling right alongside the count.** Verified directly
  against the code before fixing it: (1) for a peer with `next_index <=
  snapshot_index`, `replicate_to` unconditionally calls `snapshot_chunk_
  for` and never `AppendEntries` — a resent chunk (or its absence, on a
  suppressed attempt) is that peer's ONLY leader-liveness signal while it
  stays in this mode; (2) `handle_install_snapshot` calls `reset_election_
  timer` on every valid-term receipt, exactly like `handle_append_entries`
  does — confirming a snapshot-mode peer's own election timer really is
  gated on chunk arrival alone. So a peer stuck for a long stretch (a real
  partition, or genuinely reachable but wedged/outpaced) can have its next
  scheduled chunk land an UNBOUNDEDLY long time away — and since that
  chunk is its only signal, reconnecting after a long stall doesn't help
  until that far-off resend finally comes due: up to another full
  gap-length wait, not "the next heartbeat." `snapshot_heartbeat_resend_
  unbounded.rs`'s own two-half-of-a-60s-window measurement doesn't catch
  this (doubling is logarithmic, so it stays comfortably under that test's
  bound with or without a ceiling) — the dedicated regression is
  `animus-cp-data/tests/snapshot_heartbeat_reconnect_latency.rs`, which
  partitions a follower for `STUCK_WINDOW` (5 minutes of virtual time,
  deep into the schedule), heals, and asserts catch-up resumes within a
  small bounded window — verified RED against the uncapped-doubling
  schedule and GREEN with the fix below.

  **Fixed by `SNAPSHOT_HEARTBEAT_BACKOFF_MAX_TICKS` (32, ≈1.6s at the
  default 50ms `heartbeat_interval`): past this many attempts, the
  schedule stops doubling and flattens into a steady resend every
  `MAX_TICKS`'th attempt forever** — `n == 0 || (n.is_power_of_two() && n <
  MAX) || n % MAX == 0`. This bounds the worst-case reconnect wait to one
  steady period, however long the stall ran, while still bounding total
  volume over a long stall to tens (not thousands) of chunks — the
  property the original fix was for. **The ceiling is deliberately NOT
  shrunk below the default election timeout** (`election_base` = 150ms, so
  a randomized `[150, 300)` window) to close the "peer hears nothing"
  gap entirely — at the default `heartbeat_interval` (50ms) that would mean
  a steady-state `MAX_TICKS` of 2-3, i.e. resending at very nearly the full
  heartbeat rate, reproducing almost exactly the unbounded-volume flood
  this mechanism exists to close. The sound resolution leans on pre-vote's
  own existing safety design (ADR 0009) instead: a snapshot-mode voter that
  times out between 1.6s-apart chunks runs a pre-vote round that every
  OTHER voter — which still sees the cluster's one real leader as alive —
  refuses to grant (`handle_pre_vote`'s `has_live_leader`/`voted_lease`
  gates), and pre-vote never bumps a term on its own; so this is wasted
  local work on the stuck peer alone, never real disruption. Proven
  directly (not merely inferred from "the leader survived") by
  `animus-control/tests/snapshot_heartbeat_no_disruption_during_backoff.rs`,
  which hand-drives three `RaftCore`s, delivers a snapshot-mode peer's
  chunks one-way (so the transfer never completes and the SAME Backoff
  schedule keeps gating every later resend — mirroring a genuinely
  stuck-but-reachable peer, not a partition), confirms the peer really does
  run at least one pre-vote round under the 1.6s cadence, and asserts on
  every tick that the leader's term/leadership never moves. The alternative
  that WOULD close the gap without leaning on pre-vote — teaching
  `replicate_to` to also ship a plain, chunk-free heartbeat to a
  snapshot-mode peer on every tick, independent of `Backoff`'s own
  suppression — was rejected: a second, structurally new liveness channel
  for exactly one peer state, for a cosmetic (not correctness) win
  pre-vote already provides for free. See `SNAPSHOT_HEARTBEAT_BACKOFF_
  MAX_TICKS`'s own doc (`raft.rs`) for the full trade-off.

- **Durable-before-visible mechanics + hand-driven gotchas.** The driver
  advances the durable watermark via `mark_durable_through` in `flush_wal`,
  immediately after `env.sync(WAL)` (passing the drain-time `last_log_index`);
  `recovered()` sets it to the recovered `last_log_index`. The leader gate closed
  the acked-before-durable window that flaked `animusd`'s
  `create_table_survives_node_restart`. Gotchas: (1) a *leader* core driven by
  hand must simulate the fsync — drain, then
  `mark_durable_through(last_log_index())` — or its `metadata()` never reflects
  proposals (see `persistence.rs`); a hand-driven *follower* applies on commit
  with no fsync (see `follower_visibility.rs`). (2) A read on a follower right
  after a leader `CreateTable` must still wait for the definition to *replicate*
  there (`await_table_*` in the `animusd` tests) — a cross-node race independent
  of the local durable gate.

- **Automatic placement + rebalancing (ADR 0005, 0029).** Policies are
  replicated (`SetTabletPolicy` → `policies`). The decision is the pure
  `Metadata::reconcile` (repair: `animus_placement::replan_repair` over
  `Active` members, emits a `CasTabletReplicas` only for policy-violating
  tablets — **issue #957**: `replan_repair`, not plain `replan`, so a
  policy RF the current candidate pool can't fully satisfy still gets
  grown as far as it genuinely can be, e.g. RF 3 on a 2-node cluster still
  repairs a 1-replica tablet up to 2, rather than refusing to propose
  anything until a 3rd candidate ever appears — see `animus-placement/
  CLAUDE.md`'s entry for the growth-only/never-shrinks contract) and its
  balance-driven complement `Metadata::rebalance` (`rebalance_step` picks a
  single balance-improving healthy-replica move, wrapped as a `CasTabletReplicas`
  at the current epoch — reusing the command, so no relay-allowlist change). The
  **leader** drives both in one `reconcile_loop`: repair first each tick, and
  rebalance only if repair proposed nothing *and* `tick % REBALANCE_EVERY_N_TICKS
  == 0`. That interval is pure churn control, not a safety invariant —
  correctness rests on the epoch-CAS and the data-plane catch-up gate. Keep the
  *timing* in the driver and the *decision* pure. A split child inherits the
  source's policy (else it is invisible to both repair and rebalance).
  **Issue #928 (2026-09-20): repair no longer reacts to a `Down` member
  instantly.** `reconcile_placement` used to feed `active_candidates`
  straight to `replan_repair` every tick, so a member merely marked `Down`
  by one missed heartbeat round (a GC pause, a scheduler hiccup — never an
  actual failure) had its healthy replica evicted and a full rebuild
  triggered on the very next tick. `node::REPAIR_DWELL` (5s, tracked
  per-member by a new driver-local `node::recently_down_this_tick`, the same
  `env.now()`-keyed shape ADR 0062 §2's `retarget_ready_this_tick`/
  `recently_done_this_tick` already use for the identical false-positive
  class) now gates it: `reconcile_placement` augments its candidate pool,
  PER TABLET, with a fresh `Candidate` for each of that tablet's own current
  replicas still inside its dwell — LOAD-BEARING as a per-tablet
  augmentation rather than a side-channel keep set, since `animus_placement::
  choose` only ever keeps a survivor that is actually a candidate — so a
  dwelling member is protected in place on the tablet(s) it already
  replicates but is never offered as a fresh destination for any other. An
  empty `recently_down` (every non-driver caller) reproduces the pre-fix
  behavior exactly. `rebalance_placement` takes the same parameter for
  symmetry but doesn't need it — `rebalance_step`'s own `set_satisfies`
  check already excludes a tablet with a non-candidate (still-dwelling)
  replica. This closes issue #928's fully general form (see the ADR 0062 §2
  entry's own #670/#921/#928 paragraph above, which fixed only the
  directed-Placing-specific instance) — see ADR 0005's 2026-09-20 amendment,
  ADR 0012's own 2026-09-20 amendment (the suspect/dead split), and
  `node::REPAIR_DWELL`'s doc for the dwell value and trade-off.

- **Automatic failure detection (ADR 0012).** Members heartbeat the control
  group (`heartbeat_loop` → `RaftMsg::Heartbeat`, a term-less message the driver
  **intercepts** in its `recv` arm and feeds to the pure `FailureDetector` — the
  core never sees it). The **leader** drives it: `detect_loop` proposes
  `UpsertMember{Active/Down}` for any tracked member whose liveness changed
  (`liveness_transitions`, idempotent — preserves labels, skips
  `Joining`/`Leaving`, and **only judges members that have heartbeated**). A
  committed `Down` cascades into re-placement. A freshly elected leader's
  detector is **cold**, so `detect_loop` applies a post-election grace
  (`LEADER_GRACE`, one `DETECT_TIMEOUT`, tracked via `Env`-time `leader_since`)
  during which it passes `allow_down = false`, so a new leader can't falsely mark
  live members `Down` before heartbeats repopulate the detector (recoveries are
  never suppressed). These loops are driven in production (`animusd`, proven over
  `ProdEnv`/TCP in `animusd/tests/self_heal.rs`). Detector state is per-node
  volatile; only transitions are replicated. **`Down` itself commits exactly
  as fast as before (issue #928, 2026-09-20)** — only placement *repair*'s
  reaction to it is now gated by `node::REPAIR_DWELL`, a separate, slower
  "dead enough to repair" threshold on top of this fast "suspect" signal;
  see the "Automatic placement + rebalancing" entry above and ADR 0012's own
  2026-09-20 amendment.

- **Orphan-member auto-reclaim sweep (ADR 0040 PR6), same home and pattern
  as the detector above.** `orphan_sweep_loop` is the leader's own volatile
  timer that reclaims a `RegisterNode`/`admin_add_member` claim whose node
  **never showed up at all**, as opposed to a real member that's merely
  currently `Down`. See ADR 0040 for the full mechanics (candidate set,
  timers, config knobs).

  **Safety argument for a sweep proposal racing a genuine late activation**
  (the one property that must never fail): `RemoveMember`'s own apply-time
  guard rejects `Active`/`Joining` outright, so neither commit order ever
  removes an already-`Active` member; and `liveness_transitions` only
  proposes a promotion for a member present in that same tick's fresh
  `Metadata` read, so a removed claim is never resurrected by a stray late
  heartbeat either — both proven directly as pure state-machine/decision-
  function properties in
  `meta::tests::remove_member_never_removes_a_member_that_activated_first_
  regardless_of_proposal_order` and
  `node::tests::liveness_transitions_never_proposes_for_an_absent_member`.
  Full seeded fault-injection suite: `tests/orphan_sweep.rs`.

- **Replicated schema catalog (ADR 0013).** `Metadata.schemas` is mutated only by
  the `*TableSchema` commands, so it is Raft-replicated and recovered from the
  WAL/snapshot like all metadata (no `persist.rs`/`InstallSnapshot` change — the
  snapshot is a full `Metadata` image). Secondary-index *definitions* ride the
  same path (`TableSchema.indexes`, mutated by `Create/DropTableIndex`) — only
  the index *shape* is replicated; the index *entry data* stays at the wire edge,
  rebuilt from observed writes. **`TableSchema.throughput: Option<
  ProvisionedThroughput>` (ADR 0065 §5(b), W-08 step 4)** — a table's
  provisioned read/write capacity units, mutated only through
  `MetaCommand::SetTableThroughput { table, spec }`, modeled directly on
  `SetTableTtl`'s own apply semantics (`ProvisionedThroughput` mints no
  identity label either): `spec: Some(new)` equal to the current value is a
  `NoOp`; a genuinely different value (including a live in-place unit
  change) is `Applied`; `spec: None` reverts to `PAY_PER_REQUEST`, itself a
  `NoOp` when already unset. `Metadata::table_throughput(table)` is the read
  accessor (`animusd`'s per-tablet throttle bucket resolves a table's
  effective limits from this, falling back to the cluster-wide default when
  `None`). On `is_relayable_command`'s allowlist (`animus-node/src/
  wire.rs`) and `mirror.rs`'s schema-catalog-class mirror bucket beside
  `SetTableTtl`/`TagResource` — a follower-connected `CreateTable`/
  `UpdateTable` carrying `BillingMode`/`ProvisionedThroughput` must reach
  the control leader like every other DDL mutation. `animus-dynamo`'s wire
  layer decodes `CreateTable`/`UpdateTable`'s `BillingMode`/
  `ProvisionedThroughput` into this type directly (re-exported, no
  wire-local duplicate) — see that crate's own `CLAUDE.md` entry for the
  decode/response-shape details, and `animusd/CLAUDE.md`'s "Per-table
  throttling" entry for the full end-to-end design (both configuration
  layers, enforcement, and tests).

- **Observability metrics (ADR 0015).** All from `Env`-supplied or core-derived
  inputs (deterministic): election counters + `is_leader` gauge
  (`record_transition`); `append_entries_sent`/`_rejected` + `snapshot_installs`
  (off emitted messages, `record_outbound`); `failure_detector_down`/`_up` (the
  `Active`↔`Down` edges `detect_loop` proposes). `RaftNode::start` records into
  `env.metrics()`; use `start_with_metrics` to thread a handle a sim test can
  read (`SimEnv::metrics()` is the no-op default, so no `animus-sim` change).

- **`MetadataWatch` (ADR 0031).** A wake-a-parked-task pattern (like
  `animus-cp-data`'s `ProposeSignal`), adapted to notify an *external* caller
  rather than the driver's own loop. Three points to remember if you touch or
  copy it: (1) it carries a **monotonic watermark** (`AtomicU64`, the observed
  `last_applied()`), not a one-shot consumed flag — `changed()` re-checks
  `current > last_seen` fresh every poll, so there is no wake-before-park race
  (a change that already happened resolves on the first poll). (2) It is
  bumped from the **driver loop** (`drive`), not the proposer, via `fetch_max`
  at exactly the points `last_applied` (gated by the same role-aware frontier
  `metadata()` uses) can have moved — so defensive calls on no-op iterations
  are free. (3) It is **multi-waiter** — a `Mutex<BTreeMap<u64, Waker>>`
  registry keyed by a per-`changed()`-future slot id, not a single
  `AtomicWaker`: any number of concurrent callers (across any number of
  handle clones) park independently, and `bump` wakes all of them. It used to
  be single-waiter (one `AtomicWaker`, one intended consumer: the per-node
  reconciler) until ADR 0035 PR5 started handing the same handle to a second
  concurrent consumer (each inbound `WatchMetadata` RPC's long-poll) — see
  `docs/engineering-lessons.md` for the lost-wakeup that produced (issue
  #276) and why the fix is multi-waiter, not a single-consumer contract
  restored by convention. Don't add a propose-side wake here the way
  `animus-cp-data` did — a metadata-watch caller only ever waits to learn when
  `metadata()` *could* reflect a change, and that visibility is bound by the
  driver's flush cadence anyway.
- **`RaftCore::compaction_floor(retention_cap_entries)` (ADR 0017's
  2026-09-27 amendment, PR #1047's own follow-up)** — a new pure,
  leader-only accessor: `min(match_index)` over every VOTER within
  `retention_cap_entries` of `last_log_index()`, `None` if this node isn't
  leader, has no peers, or every peer is excluded by the cap. Same shape
  as `snapshot_transfer_in_flight` (a fact this core states; the driver
  decides policy). Its sole consumer today is `animus-cp-data`'s
  `apply_and_compact`, which clamps a threshold-triggered compaction to
  this floor so a merely-lagging voter keeps catching up via
  `AppendEntries` instead of falling off the compacted log and needing a
  full `InstallSnapshot`. **Deliberately excludes learners** — see the
  method's own doc for why (a bad interaction with `state_machine_behind`/
  `needs_snapshot`, found live building this fix). **The control plane's
  own `meta_apply_and_compact` does not call this** — a single small
  per-cluster metadata group was never the flood's own mechanism (many
  tablet groups sharing one node's scheduler/fsync path); nothing stops
  it adopting this later if that judgment changes.

## Tests

`cargo test -p animus-control` (use `run_for`, never `run()` — perpetual
heartbeats). **Any change to `RaftCore` (`raft.rs`) or its driver (`node.rs`)
must also gate on `cargo test -p animus-cp-data` run in FULL — never
`--lib`** (issue #898's sixth gap, above): the two planes share this exact
state machine, and `--lib` only runs `lib.rs`'s own in-crate `#[cfg(test)]`
module, silently skipping every one of that crate's `tests/*.rs` integration
binaries (`hlc_differential_skew.rs` among them — the one that caught this
gap after `--lib` alone reported green). **A `RaftCore`/boot-path change also
gates on `cargo test -p animus-control --features prod-heavy` too**: this
crate's `prod_liveness.rs` and `control_membership_prod.rs` are `[[test]]`
targets with `required-features = ["prod-heavy"]`, so a plain `cargo test -p
animus-control` silently skips both real-thread `ProdEnv` liveness binaries
(issue #667's third amendment found this the hard way — a full plain run
reported green while CI's `--all-features` run caught a real, deterministic
failure the skipped binary alone exercised). One binary per behavior; the file names describe them
(`ls crates/animus-control/tests/`) — covering Raft core mechanics
(election/replication/leader-kill, the DRIVER_APPLIED apply gate, pre-vote,
leadership transfer, snapshot/InstallSnapshot), the ADR 0038 mirror/delta
differential oracles, runtime control-membership change (ADR 0037) and its
liveness guard, the ADR 0040 registration CAS and orphan sweep, placement/
failure-detection/schema-catalog/metrics end-to-end scenarios, and
`prod_liveness.rs`'s real-thread `ProdEnv` smoke tests for properties
`SimEnv`'s virtual clock can't see, and `slow_disk_no_livelock.rs`'s
slow-`fsync` driver-liveness regression (issue #279, via
`DiskConfig::set_sync_delay`).

**Test-design gotcha this file's own history records**: do not drive load with
`UpsertMember` for node ids that will never heartbeat. The leader's orphan
sweep (ADR 0040 PR6) then proposes a `RemoveMember` the state machine rejects
every tick, flooding the log with hundreds of entries — the first draft of
`slow_disk_no_livelock.rs` measured that churn's throughput instead of the
property it meant to. `CreateTableSchema` is inert: nothing in the driver
reacts to it.

**A second test-design gotcha (issue #741)**: any `prod_liveness.rs`/
`tests/*.rs` poll of `RaftNode::snapshot_index()` (or any other property
gated on the ADR 0038 apply task's own progress) must be **progress-gated,
not deadline-gated** — see `docs/engineering-lessons.md`'s DRIVER_APPLIED
entries for the general rule and this crate's own issue #741 entry for the
instance that caught it here. `snapshot_index()` only advances when the
apply task (`meta_apply_and_compact`) compacts, gated on **its own**
`engine_applied_index` crossing `SNAPSHOT_THRESHOLD` — a task the
consensus loop deliberately never waits on, so its forward progress has no
contention-independent latency bound. `large_metadata_catch_up_stays_live`
flaked on CI (`prod-liveness-scattered`) with one replica's
`engine_applied_index` frozen for a flat 30s deadline while its sibling's
inched forward — poll `engine_applied_index()` for forward progress
(fail only once it genuinely stalls for a generous idle window with the
target still unmet, plus a much larger overall backstop as a livelock
guard), never a flat wall-clock deadline, the same shape
`animusd/tests/support::poll_until_or_stalled` already uses for this
exact class of property one crate over.

### The control-plane machinery fault-injection corpus (`tests/control_corpus.rs`)

The seed-depth counterpart to this crate's ~30 fixed-single-seed acceptance
tests above, proving the control-plane-*unique* machinery (the ADR 0038 async
apply task, the replicated schema catalog's exclusivity guarantee) under a
real fault matrix, not just at one hand-picked seed. `learner_corpus.rs`
already covers the learner/membership-class vocabulary (ADR 0058 Train 1,
`ANIMUS_LEARNER_SEEDS`) — this is its sibling for everything else.
**Self-contained**, mirroring `animus-test`'s `raftkv_linearizable.rs`
architecture (declarative `Scenario`/`Nemesis`/`Group::apply`/`run_scenario`/
`assert_scenario_ok`) with one adaptation: a `Scenario::workload: Workload`
field selects which bespoke `spawn_*_workload` function the runner drives
(mirroring `animus-test`'s `txn_serializable.rs`'s own `Workload` struct),
since this plane's interesting scenarios need genuinely different client
shapes (concurrent schema proposers vs. plain no-contention churn), not just
different parameters of one shared loop.

**No `check_cycles` here** — a single Raft log total-orders every
`MetaCommand`, so there is no client-visible read/write history to build an
Elle dependency graph over. The property is convergence + safety invariants
instead, checked on every scenario: (1) **convergence** —
`nodes[i].metadata() == nodes[j].metadata()` for every replica pair, via the
same converged-or-timeout poll shape every corpus in this repo uses; (2)
**durability** — an effect a proposer's own retry loop actually *confirmed*
(read back after proposing, never merely `ProposeResult::Accepted`, which
only means "appended to the leader's log") must survive into the final
converged state; (3) **schema-catalog exclusivity** (a safety property,
checked unconditionally, fault or not) — `MetaCommand::CreateTableSchema`
rejects outright on an existing table name (first-committer-wins, **not**
idempotent-on-identical the way `RegisterNode`'s CAS is), so for every table
name two or more racers proposed, the surviving schema (if any) must be
byte-identical to exactly one of the racing proposals on every replica, and
never absent if any racer's proposal was ever durably confirmed; (4)
**allocator injectivity** (PR②, safety, unconditional) —
`Workload::AllocatorRace`'s `check_allocator_injectivity`: every `TabletId`
observed in any replica's tablet map, at every convergence poll AND every
fault-schedule step (not just the final state — `Shared::sample_tablets`),
must carry one stable identity (table + range) throughout the run, catching
a transient double-assignment even if a later poll happens to "correct" it
back. **Issue #684 layer**: `AllocatorRace` also drives a THIRD phase (the
winner repeatedly proposes `CutoverSplit` to completion, rather than
leaving the parent `Splitting` forever) plus one dedicated extra racer
(`allocator_race_table_b_client`) that races a `CreateTablet` for a wholly
SEPARATE table against the same allocator counter for the whole run —
reproducing #684's own production interleaving under fault injection.
`check_allocator_injectivity` asserts directly over `Shared::
confirmed_tablet_tables` (every `(id, table)` a racer's own confirm loop
durably observed win) that an id, once confirmed holding one table, is
never later found holding a different one in the final converged state —
independent of (layered on top of, never instead of) the sample-based
fingerprint check above; (5) **`RegisterNode` CAS integrity** (PR②, safety, unconditional) —
`Workload::RegisterCas`'s `check_register_cas_integrity`, mirroring check 3's
shape over `Metadata::node_addrs` instead of `Metadata::schemas`; (6)
**apply-task liveness / no-permanent-stall** (PR③, safety, unconditional on
EVERY scenario) — `poll_apply_task_caught_up`: after convergence,
`RaftNode::engine_applied_index()` must catch up to `RaftNode::commit_index()`
on every live replica within the same converged-or-timeout budget check (1)
uses. Deliberately a **separate** property from (1): a uniformly-stalled
apply task (every replica stuck at the same stale-but-consistent `Metadata`)
still looks "converged" to (1), which only ever compares replicas against
each other, never against the group's own `commit_index`. No separate
double-apply probe was added — checks (3)/(4) already catch a double-apply
if one ever happened (a double-applied `CreateTablet` would violate
injectivity or be naturally idempotent; a double-applied `CreateTableSchema`
would violate exclusivity if it somehow un-rejected on replay), so
`StopRestart`'s own cells just need to actually exercise those existing
checks post-recovery, which they do (`assert_scenario_ok` runs unconditionally).

**Gotchas this corpus's own build found** (see `docs/engineering-lessons.md`
for the full write-ups): (a) a racing proposer's confirm loop must decide
"won" vs. "lost" by **content**, never by presence — since
`CreateTableSchema` rejects rather than no-ops on an existing name, "the
table now exists" is true for every racer the instant *any* of them wins,
so a presence-only check makes a losing racer misreport itself as a winner
(`SchemaRace`, PR①; `AllocatorRace`'s split phase reuses the same
discipline, PR②). (b) The inverse trap for a workload whose racing
proposals are content-**identical** except for the field being raced
(`AllocatorRace`'s `CreateTablet` phase — same shared table/range/replicas
for every racer, only the candidate id differs): a raw "confirmed at most
once" assertion over that field is checking a *stronger, false* property,
since several racers legitimately and correctly agreeing "the tablet that
landed carries my own candidate id" is expected, not a bug — only a
content/fingerprint comparison (`sample_tablets`), never an occurrence
count, states injectivity correctly. (b′, copy-split deletion stack layer
1) `AllocatorRace`'s split phase was ported from `BeginSplit` to
`BeginSplitInPlace`, which mints no tablet-map row for its `left`/`right`
ids at all (this workload never proposes the `CutoverSplit` that would);
`sample_tablets` was extended to also fingerprint a `Splitting` parent's
own `inplace_split.children` (deriving the same `(table, range.start,
range.end)` shape `CutoverSplit` would eventually assign, from the
parent's own untouched range and the intent's split key) so those ids
still get injectivity teeth, and `check_durability_meta`'s "confirmed id
must survive into the final state" check was widened the same way — a
confirmed split id now counts as present via EITHER a materialized row or
a still-recorded parent intent naming it. (c) A fault-finding confirmed in one
plane over a shared codec (issue #495, the WAL-corruption gap in
`animus-control::persist::WalRecord` — since fixed by a per-record CRC32
checksum, see that module's own doc — confirmed reproducible at the time
in `animus-cp-data`) does **not** automatically reproduce in a sibling
plane that shares the codec but not the downstream invariant the
corruption has to trip — confirmed absent here across an 80-combination
sweep (this plane's commands carry no HLC timestamp, and its CAS/epoch
checks reject a mismatch rather than asserting on one); see
`control_corrupt_on_crash_may_hard_panic_issue_495`'s own doc — still a
useful standing regression probe post-fix, now for whichever future
`MetaCommand` field or replay-path invariant might one day become strict
enough for a merely-dropped (rather than wrong-valued) tail record to
matter. (d) PR③:
`Simulator::crash`+`Simulator::restart` (mutes/re-arms the SAME still-live
tasks) is **not** a stand-in for a real process restart — proving the ADR
0038 apply task's restart-recovery path (`meta_apply_loop`'s engine rebuild
+ watermark reseed) needs `Simulator::stop` (removes the tasks entirely)
followed by a genuinely fresh `RaftNode::start` reopening the SAME retained
engine handle; see `docs/engineering-lessons.md` for the general form of
this lesson. (e) PR③: a real multi-chunk `InstallSnapshot` transfer, once
shipping starts, completes in on the order of single-digit milliseconds of
virtual time in this plane (no artificial per-chunk delay) — a
fixed-`Duration` fault schedule aimed at "mid-transfer" will usually miss
entirely; a condition-based poll (has the receiver started but not
finished) is what actually lands inside the window regardless of a given
seed's exact timing (`wait_for_snapshot_transfer_in_flight`). (f) issue
#684: teaching `AllocatorRace`'s winner to actually finish via
`CutoverSplit` (rather than stopping once `BeginSplitInPlace` won) broke
`check_durability_meta`'s own confirmed-tablet-id check — Phase 1's
shared-parent id, previously permanent for the life of every scenario
(nothing ever cut it over), now legitimately gets RETIRED by a completed
cutover. The fix generalizes "still present" to also accept the id
appearing as some child's `parent` in the final `Metadata::split_lineage`
— a retired-by-a-split-it-itself-intended id is not a lost effect. General
form: widening a workload to exercise a command that legitimately
*removes* state (`CutoverSplit` removing the parent row) can turn an
existing "confirmed effect must survive" check into a false positive if
that check only ever checked raw presence — the fix is teaching the check
about the specific state transition that's expected to remove it, not
loosening the check generally.

**Scope as of PR③ (final — the stack is complete)**: `Workload::SchemaRace`
(2-3 concurrent proposers racing `CreateTableSchema`, same-table or
distinct-name), `Workload::PlainChurn` (non-contending `UpsertMember`, the
non-vacuity floor), `Workload::AllocatorRace` (several proposers racing
`CreateTablet`/`BeginSplitInPlace` against ONE shared table/tablet, hammering
`Metadata::next_tablet_id`/`next_free_tablet_id()`), `Workload::RegisterCas`
(several proposers each claiming a distinct node id then attempting one
deterministic differing-re-registration collision against their own claim —
lifts `register_node_cas.rs`'s fixed-single-seed CAS proof into this
corpus's fault matrix), and (PR③) `Workload::SustainedChurn` (like
`PlainChurn` but 50 rounds/proposer instead of 3, driving the log well past
`SNAPSHOT_THRESHOLD` so a swept `StopRestart` has real in-flight
apply-task/compaction state to interrupt) — over a nemesis set:
`LeaderKill`/`FollowerKill`/`PartitionLeader`/`SplitBrain`/`Lossy`/
`Duplicate` (`NetConfig::set_duplicate_prob`)/`FsyncLie`
(`DiskConfig::set_fsync_lie_prob`)/`TornTail` (`DiskConfig::
torn_tail_on_crash`, composed with a crash)/(PR③) `StopRestart` (a REAL
process restart — `sim.stop` + a fresh `RaftNode::start` reopening the SAME
retained `MemoryEngine` handle, `Group::engines` — categorically different
from `LeaderKill`/`FollowerKill`'s `sim.crash`, which mutes the SAME
still-live tasks and never exercises `meta_apply_loop`'s restart-recovery
path at all). `heal_all` resets **both** `NetConfig` and `DiskConfig` to
default — required for `FsyncLie`/`TornTail`, which are armed globally with
no auto-expiry (PR① never used `DiskConfig` at all). `CorruptOnCrash` is
deliberately **not** a `Nemesis` variant (issue #495 above); the one cell
exercising that composition is a dedicated, always-`#[ignore]`d test, never
part of the asserted `corpus_cells()` set.

**PR③'s two chunked-snapshot-under-fault tests** (`chunked_snapshot_
source_crash_mid_transfer_3`, `chunked_snapshot_receiver_stop_restart_3`) are
deliberately **outside** `corpus_cells()`/`Workload`/`Nemesis` — they grow a
REAL `Metadata` image through the actual `meta_apply_and_compact`/
`syskv_image` path until it forces a genuine multi-chunk `InstallSnapshot`
transfer, then inject a source-leader crash or a receiver `StopRestart`
while chunks are demonstrably still in flight
(`wait_for_snapshot_transfer_in_flight`, a condition-based poll rather than
a duration guess — an exploratory run found the whole transfer completes
within ~3ms of virtual time once shipping starts, too narrow a window for
this harness's `Vec<(Duration, Nemesis)>` schedule to land inside
reliably). Fixed-single-seed regressions (like `install_snapshot.rs`'s own
tests), not part of the `ANIMUS_CONTROL_SEEDS` seed-expansion.

Depth knob **`ANIMUS_CONTROL_SEEDS`** (default 1 = the frozen cells; held
green at `=15` and `=40` during both PR②'s and PR③'s own validation; now
wired into CI's nightly `corpus-deep.yml`, default `40`). A structural
`control_corpus_covers_the_fault_matrix` guard keeps the nemesis/workload
matrix honest, mirroring `raftkv_corpus_covers_the_fault_matrix` — it
deliberately does not (and must not) require the `#[ignore]`d
corrupt-on-crash cell to be part of the asserted set.

## Fresh replication progress on (re)introduction (stale-learner-promotion fix)

`RaftCore::log_append` (leader, config-bearing entry) calls
`reset_peer_progress_on_membership_change`: a node the entry newly introduces
as voter or learner (in neither old set) gets `match_index = 0`,
`next_index = entry.index`, and its snapshot-transfer bookkeeping forgotten; a
node that leaves membership without becoming `departing` (a removed learner)
has all per-peer progress dropped; a `departing` peer keeps its state (still
owed the removal notice). Before this, a peer removed and re-added as a
learner (its files erased meanwhile) inherited its old `match_index`, so
`learner_caught_up` judged it caught up and `reconfigure_step` promoted it
empty; the wiped-voter guard then refused it permanently. `learner_caught_up`
must therefore only ever be true from an ack received since the (re)add.
Tests: `tests/learner_membership.rs` `*_starts_with_fresh_progress`,
`animus-cp-data/tests/release_race_corpus.rs` stale-progress cells.

## `wal_lock` is a FIFO-fair `FairMutex` (apply-task starvation fix)

`node.rs`'s `wal_lock` (serializes the consensus loop's `persist_wal` append/fsync
against the apply task's compaction rewrite of the same WAL file) is
`fair_lock::FairMutex`, not `futures::lock::Mutex`. The unfair mutex let `drive`'s
back-to-back persist rounds barge ahead of the apply task's compaction wait
indefinitely under continuous proposals on a slow disk, freezing
`engine_applied_index` while core `last_applied == commit` hid it (ADR 0038
amendment 2026-09-30). Do not swap it back; any new `wal_lock` user must also be
cancel-safe-fair (it is). Liveness tests for the apply path assert on
`engine_applied_index()`, never core `last_applied` (`tests/apply_not_starved_by_wal_lock.rs`).
Known follow-up, deliberately not fixed here: the failure detector re-proposes
`status: Down` for members a stale cache still shows Active, feeding more WAL
rounds while the apply task is behind.

- Sync markers (CWL1/SWL1 v2, issue #1132) are **piggybacked**, never a separate
  append: `FairMutex::markers()` (`persist::SyncMarkerState`) remembers that the
  previous round's fsync succeeded, and the next round prepends `!sync:<N>` to
  its own single `append` (`N` = live file length = the marker's own start). A
  compaction `replace` calls `invalidate()`; `take_marker` clears the flag so a
  failed round leaves nothing pending. Do **not** add a standalone marker append
  under `wal_lock` (the sim charges `sync_delay` per append and it starves
  slow-disk learner catch-up, `snapshot_transfer_survives_compaction`), and do
  **not** gate markers on `has_unflushed_wal()` (it can stay true for whole
  bursts, leaving them unprotected). The newest round has no durable marker
  until the next round syncs.

**Upgrade-harness class (ADR 0073 P1-D):** `control-wal`/`shared-wal` are whole-file `TABLE` entries in `animus-test`'s transcode table (a bump edits that entry; legacy encoders must be `pub` + `legacy-encoders`-gated); `control-snapshot`, `metadata`, `mirror-version` and `mirror-entities` are `EMBEDDED` (a bump edits their carrier's transcode).

## Per-group Raft timing profile (`timing.rs`, ADR 0075 section 3.4)

`timing::TimingProfile {Lan, Wan{max_region_rtt}}` is a pure function to
`(election_base, heartbeat_interval)`: LAN is the historical 150 ms / 50 ms; WAN
is `election = max(150 ms, 5 x max_region_rtt)`, `heartbeat = max(50 ms,
election / 10)` (750 / 75 ms at the 150 ms default). A group is WAN iff its
voters **and learners** carry more than one distinct
`topology.kubernetes.io/region` label (`REGION_LABEL`, local copy: keep it equal
to G-a's). `RaftCore::set_timing(election_base, heartbeat_interval, now,
entropy)` installs the pair: zero refused, unchanged is a no-op, a follower
re-arms its election deadline from the new base, a leader only ever pulls its
heartbeat deadline in. **Callers compare first** (`RaftNode::set_timing_profile`
reads `RaftCore::timing()` before drawing `now`/entropy) because an extra RNG
draw desyncs fixed seeds. Everything derived from the pair follows it:
`transfer_leadership`'s deadline, `election_timeout()` (and animusd's health
grace), the cluster-check resend, the departing-peer gap, snapshot backoff.
`RaftNode::enable_region_timing(rtt)` is the opt-in control-group loop (a
spawned task, nothing in `start*` changed). **Control-only nodes have no
`Member` row, so their labels are invisible here** until G-a's config-borne
labels exist; `ControlHandle::Remote::election_timeout` still says 150 ms.
`timing::control_voter_change_check` is the admin add/remove region-majority
guard (see ADR 0075's 2026-10-04 amendment); tests `tests/it/set_timing.rs`.

## G-01 stage G-a: `RegisterNode` label fill-in (2026-10-04)

`RegisterNode`'s apply still never overwrites a *non-empty* member label set,
but now fills in an already-present member row whose labels are *empty*
(`fill_empty_labels`; status/`has_activated` untouched), on both the
unclaimed-address and the idempotent same-addresses arms. Reason: bootstrap's
`UpsertMember { labels: {} }` can beat the node's own registration, and no
relayable command can repair the row afterwards. Changing non-empty labels is
unsupported (would need a new non-relayable command). See ADR 0005's
2026-10-04 amendment.

- `Metadata::apply(UpsertMember)` keeps an existing non-empty label set when the incoming one is empty (status-only proposers like the detector build from stale reads that can predate a `RegisterNode` label fill-in); see `docs/lessons/testing/2026-10-04-status-only-upsert-built-from-a-stale-read-wipes-fields.md`.

## Syskv watermark guard (issues #1194/#1235, ADR 0038 2026-10-10)

`drive` halts (`halted`, error log naming both indices) when `meta_apply_seed`'s
engine watermark is below the recovered core's `snapshot_index()`: a lost
system-keyspace engine over a compacted control WAL is refused, never served
as partial `Metadata`. Fresh/empty-WAL and retained-engine restarts are
unaffected. A test that wants a "disk loss" restart must expect the halt.
Tests: `tests/it/restart_retained_syskv_engine.rs`.

## Fuzzing (roadmap R-01 (c))

The control WAL / shared WAL / snapshot image / `Metadata::from_json` / syskv key decoders are the `control_formats` fuzz target. The line-framed formats carry a CRC, so the target re-stamps CRCs (`fix_line_crcs`) to reach the payload decoders. `mirror::apply_key_write` still `.expect`s on a corrupt mirrored value (node-local data, by design) and is deliberately not fuzzed. See `fuzz/README.md` (stable smoke: `cd fuzz && cargo test --release --test smoke`).

## Gate enforcement (ADR 0073 Phase 2, P2-B)

- **`version.rs`**: `Gate::Base` (declared first, version 1, always open) and
  `Gate::Era`; `Gate::rank`/`join` find the strictest of several gates (never
  use derived `Ord` for "is open": use `ClusterFeatures::is_open`);
  `GatedCommand::required_gate`; `GateSurface` + per-surface violation counters
  inside `ClusterFeatures` (`check(surface, gate)` counts, `tracing::error!`s and
  `debug_assert!`s a closed gate, never panics in release; the caller refuses to
  emit on `false`). The counters are the release-build "metric" because the
  `Metric` enum lives in `animus-env`; P2-C exports them via
  `MetricsHandle::set`. `ClusterFeatures::update` is **monotonic** (version
  `fetch_max`, era flag only ever set): two feeders race (the apply task and a
  proposer re-reading the cache) and an older view must never close a gate.
- **Tables**: `impl GatedCommand for MetaCommand` (`meta.rs`, bottom, exhaustive,
  no `_`; Base for all but the two era commands) and `RaftMsg::envelope_gate`
  (unbounded impl, exhaustive) + `RaftMsg<C: GatedCommand>::required_gate`
  (separate bounded impl, joins `AppendEntries` entry gates). Do not add a
  `GatedCommand` bound to `RaftCore`/`StateMachine`: toy test commands must keep
  compiling.
- **Enforcement points in `node.rs`**: `RaftNode::features()` (fed in
  `EraWatch::sync` on every apply pass, before its unchanged-key early return);
  every control proposal (`RaftNode::propose` and the reconcile/detect/orphan/
  version loops) goes through `propose_gated` (closed gate -> `NotLeader {
  leader: None}`, never appended; a closed verdict first re-reads the applied
  cache, so a lagging handle cannot refuse spuriously). The **one exemption** is
  `propose_era_start` (the era-start `ReportNodeVersion`s, proposed while
  `Gate::Era` is closed under precondition P). Send sites (`drive`'s three, the
  initial probe) check `msg.envelope_gate()` only: **entry gates are enforced at
  propose, not send** (a leader's applied view lags its log; era-start entries
  ship before they apply; a new leader resends entries proposed under a gate that
  was open then). Tests: `tests/it/gate_enforcement.rs`, `tests/it/raft_msg_fixture.rs`
  (fixture `control-raft-msg/v1.bin`, **Phase 1 bytes from commit `941a5ea`**).


- **Negative controls vs P2-B gating (ADR 0073).** `RaftNode::propose` refuses a
  closed-gate command and `debug_assert!`s. A test that must emit a premature variant
  (mixed-version corpus N1) uses `propose_ungated_for_negative_control`
  (`cfg(any(test, feature = "sim-versions"))`). `sim_versions::BinaryProfile::accepts`
  treats `Gate::Base` as always accepted; the capped decode classifies with
  `RaftMsg::required_gate`.

## G-01 stage G-c M1: `GlobalTableSpec`, `ConvertTableToGlobal`, `Gate::GlobalTables` (2026-10-05)

- `MAX_SUPPORTED` is **2**; `Gate::GlobalTables` (version 2) gates
  `MetaCommand::ConvertTableToGlobal` (exhaustive `required_gate` row). The
  command sets `TableSchema.global` and pins every tablet's policy
  (`PlacementPolicy::mrsc`, IN-set + strict REGION spread) in one apply; an
  identical spec is a `NoOp`. State guards reject TTL/LSI on a global table.
- `reconcile_placement` uses `replan_pinned` for a pinned policy: no
  best-effort growth, never repairs across regions (a region with no node gives
  no command).
- **`BinaryProfile::B2` is the literal `[1,1]`**, not `own_range()`; test
  harnesses that flip a node to B2 must do the same (see the lessons log).
- New fields are skipped at default; shaped fixtures `v1-global.json` /
  `v1-pinned.json` cover them (the version tag does not change).

## StorageFull: suspect WAL and in-place recovery (R-01 (d), issue #1185)

`persist_round::PersistProgress` carries a `suspect` flag (`mark_suspect`/
`is_suspect`/`complete_all_drained`; `fully_durable` is false while suspect, so
no buffered ack ships on a file whose state is unknown). On ENOSPC in
`node.rs`'s `persist_wal` (and in a compaction rewrite) the group marks the WAL
suspect: it is **never appended to or `fsync`ed again** (fsyncgate, a torn
partial append may sit in it). `persist_round::recover_suspect_wal` (shared with
`animus-cp-data`) then probes on `env.sleep` (50 ms backoff to a 2 s cap; each
probe first writes a fixed-size free-space canary
(`persist_round::probe_free_space`, `{wal}.probe`) and builds nothing while it
fails with ENOSPC (issue #1331: the image is a whole-log clone plus a 3-6x JSON
encoding, and doing that per probe per group is an RSS runaway on a full disk);
then it takes `wal_lock`, defers while `RewriteTail::is_active()` since a staged
rewrite shares the `.tmp` sibling, drains, captures `RaftCore::wal_image()` and
hands it to a `write_image` closure that must write a **fresh file**). Only on
success does it `mark_durable_through`, `complete_all_drained` and clear the
flag; ENOSPC on the rewrite keeps probing, any other error stays a hard failure.
No persisted-format change. `RaftNode::is_storage_full()` feeds `/admin/health`.
Issue #1228 (full follower / all-full group): a full follower keeps acking, but
`handle_append_entries` clamps the success `match_index` to `durable_index` when
`storage_full` (and `log_truncate` lowers `durable_index`), so commit can never
advance on an ack for entries it did not persist; `cannot_vote_yet()` includes
`storage_full`, so every ack carries `check_pending = true`. The leader's
step-down and `transfer_leadership` need a *healthy quorum*
(`healthy_followers(now)`: acked `check_pending == false` within one election
timeout) and never target a `check_pending` peer, so a full leader does not hand
off to a full node or ping-pong. A voter this leader saw flip from `check_pending` true to false (`peer_recovered_at`) is also excluded until it has stayed healthy for 20 election timeouts (chaos F-4: a full disk regains a sliver from its own WAL rewrite and loses it on the next write; trusting that first healthy ack handed leadership back onto a group that could not commit its first-term entry). `handle_append_resp` skips the immediate resend
for an ack that made no progress while `check_pending` (a zero-latency
ack/resend spin otherwise; guarded by the trace-event bound in the corpus).
`had_leader_contact` is sticky (never cleared) and feeds the eventual-read gate.
`SharedWal` has a `needs_rewrite` flag armed ONLY by an ENOSPC append/sync
failure; while armed `Append` is refused (StorageFull error) until a `Compact`
succeeds, so a healthy sibling tablet cannot stack bytes after a suspect tail.
Leader step-down (issue #1219): `RaftCore::set_storage_full` (fed live by a DRIVER_APPLIED driver, `animus-cp-data`'s consensus loop; the control plane never sets it) makes `start_pre_vote`/`start_election` (and so `TimeoutNow`) no-ops, the same gate as `state_machine_behind`; `RaftCore::storage_full_step_down(now, avoid)` arms `transfer_leadership` toward the highest-`peer_match` voter (rotating away from `avoid`, the previous unanswered target). The control group's own storage-full handling is unchanged (no step-down). Tests: `tests/it/storage_full_step_down.rs`. (The apply
task's engine ENOSPC, formerly a gap, is handled by `animus-cp-data`'s
`apply_stall`, issue #1218.) Tests: `persist_round` unit tests; end-to-end by the
`animus-test` disk-full corpus (`ANIMUS_DISK_FULL_SEEDS`).

## MREC formats and `Gate::MrecReplication` (G-01 stage G-d M1, ADR 0075/0073 amendments)

`MAX_SUPPORTED = 3`; **`MIN_SUPPORTED` is held at the literal `1`**, not `MAX - 1`:
the era starts at cluster version 1 and `ReportNodeVersion` is rejected when its range
excludes the current version, so a floor of 2 would stop a fresh cluster ever starting
an era (raising it needs the era-start rule redesigned first). `Gate::MrecReplication`
(version 3) guards `MetaCommand::{ConvertTableToMrec, AddMrecReplica,
RemoveMrecReplica, SetMrecReplicaStatus}` (all relayable, mirrored as schema rows),
`MultiRegionConsistency::Eventual` and `GlobalTableSpec.replicas` (additive, skipped
when empty). A `ConvertTableToGlobal` carrying an `Eventual` spec is classified
`MrecReplication` **by content** (and rejected by apply). The MRSC-only restrictions
(no TTL/LSI) test `GlobalTableSpec::is_mrsc()`; anything that means "MRSC" must too.
`mrec_region_id` (FNV-1a, vectors pinned) is frozen. Sim: `BinaryProfile::Release(2)`
is `[1, 2]` as shipped (unit-tested); the sim cap's `content_gate` names the MREC
variants by content, independent of `required_gate`. Cells:
`version_mixed_corpus::release2_to_release3_mrec_gate` + N6; apply matrix:
`tests/it/mrec_table_apply.rs`; fixtures `metadata/v1-mrec.json`,
`mirror-entities/schema/v1-mrec.json` (shaped `vN-<shape>` names, read by dedicated tests).

- **Quiescence wake carve-outs (issue #1226, ADR 0048 2026-10-09 amendment):** `RaftCore::handle` does NOT wake a
  quiesced node on a stale ack (leader) or a no-new-information heartbeat from its leader (follower); every other
  inbound message still wakes. Keep any new inbound variant on the waking path unless it provably carries nothing new.

## `Gate::TxnSealChecked`, `MAX_SUPPORTED = 4` (R-01, ADR 0018/0073 2026-10-09 amendments)

The third real gate (version 4) guards `KvCommand::{TxnCommitSealChecked,
TxnAbortSealChecked}` in `animus-cp-data` (`gates.rs` row, `gated_propose`): the
only gate so far whose reason is a *changed apply behaviour* (a txn decision on an
already-sealed range is a no-op) rather than a new surface; the behaviour travels in
the entry because apply never branches on a gate (ADR 0073 decision 4). Adding a
gate still means a `Gate` variant + `version`/`rank`/`ALL` rows, the `sim_versions`
acceptance matrix (`profiles_accept_gates_exactly_up_to_their_known_version` gains a
`Release(n)` column per release), the `gate_table_is_exhaustive` test and the
`MAX_SUPPORTED` pin. `BinaryProfile::Release(n)` is `[n-1, n]` in the sim; `Release(2)`
stays the literal `[1, 2]`. Cell: animusd `sim_cluster_mixed_version_corpus`
`release3_to_release4_txn_seal_gate`.

## Force-new-configuration recovery (`recover.rs`, ADR 0077, issue #1178)

`recover::{plan, apply}` rewrite a survivor's own WAL offline: back it up
(`<file>.pre-force-new-config.<term>`), then append an existing-shape
`WalRecord::Hard` (term + `RECOVERY_TERM_JUMP`) and a config-bearing no-op
`Append` naming the survivor as sole voter. No new format (ADR 0073), so no tag or
fixture. `apply` needs a `DataLossAcknowledged` token and re-plans first
(`PlanChanged` if the WAL moved). Generic over `RaftCore<C, S>` and over the WAL
addressed (`WalTarget`: a plain file, or one tablet's records in the shared `SWL1` WAL
via the live `SharedWal`, whole-file backup through `SharedWal::copy_file`,
`plan_target`/`apply_target`; ADR 0077 phase 2, driven by `animus-cp-data`'s
`Reconciler::force_new_configuration`); the control CLI is `animusd recover-control`
(`crates/animusd/src/control_recover.rs`). A non-empty recovered WAL takes the
`recovered` boot path, so the ADR 0009 genesis-vs-wiped cluster check never runs on
the survivor. Stale un-wiped voters are fenced by the term jump plus `Removed`
(`RaftNode::removed_by_leader`) but must still be wiped to be re-admitted. Tests:
`tests/it/force_new_configuration.rs` (`ANIMUS_FORCE_RECOVER_SEEDS`, `ANIMUS_SEED`
replay). Its restarts use `sim.stop` + fresh `RaftNode::start` on the retained engine.
`tests/it/force_new_configuration_shared.rs` covers the shared-WAL target.

## Leader rebalance-plan cache (issue #1192, ADR 0029's 2026-10-11 amendment)

`reconcile_loop` serves its one-move-per-evaluation rebalance from
`rebalance_cache::RebalanceCache` (a `rebalance_batch` plan kept across ticks)
instead of re-planning O(tablets) per move. Contract: the offered move always
equals `PlacementView::rebalance` on the same view; the cache proves it with
`Metadata::placement_rev` (an in-memory, serde-skipped counter bumped by `apply`
on every `Applied` command, excluded from equality), the `recently_done` set, the
term and the map sizes, and pops its head only when the head's CAS is OBSERVED
(row at `expected_epoch.next()` with the planned replicas, rev exactly `+1`).
Rules: any new code path that mutates `members`/`tablets`/`policies`/
`split_placing` must go through `apply` (a direct edit of the pub maps is not seen
by `placement_rev`; only the map-size check catches some of them); a new input to
`rebalance_placement` must be added to the cache fingerprint. Test:
`cargo test -p animus-control --test it rebalance_cache::` (property test vs fresh
`rebalance`; `ANIMUS_REBALANCE_CACHE_SEEDS=K`, `ANIMUS_SEED` replay). Metrics
`control_rebalance_evals` / `control_rebalance_plan_rebuilds`.

**Campaign admission and lag stretch seam (ADR 0078 step 2).** `RaftCore` has a
driver-facing seam for node-level election backpressure; the core knows no
governor. `campaign_due(now)` is pure and mirrors `start_pre_vote`'s early
returns (cluster check pending or refused, non-voter, state machine behind,
storage full, single voter), so only a campaign that would broadcast asks for a
permit. `tick_gated(now, entropy, admit)` is `tick` with a permit; `tick` is
exactly `tick_gated(.., true)`. A refused due campaign changes no role or term,
does NOT reset the election timer (so the node still grants pre-votes and votes
to admitted campaigners; re-arming it would make every deferred voter refuse
everyone and no admitted campaign could reach a majority) and sets
`campaign_hold = now + election_base`, which `next_deadline` returns instead of
the lapsed deadline so the driver does not spin. `campaign_active()` lets a
driver release a permit on the way back to Follower or on to Leader.
`set_lag_stretch(d)` widens only the follower's draw in `reset_election_timer`
and `next_cluster_check_resend` (`election_base + stretch`); it is not folded
into `election_base`, which the transfer budget, `election_timeout()`, the
health grace, the heartbeat interval and the vote lease keep reading. It is a
no-op when unchanged and draws no entropy. Tests:
`cargo test -p animus-control --test it campaign_admission::`.
`RaftNode::rearm_election_timer_for_test` (`#[doc(hidden)]`) exists only for ADR
0078 negative control (c) (animus-cp-data): it re-arms a deferred follower's
election timer, the responder-side gating the ADR rejects. Never call it from
production code.

## `Gate::NodeCapacity`, `MAX_SUPPORTED = 5` (ADR 0079 step 3, ADR 0073's 2026-10-13 amendment)

- **State.** `Metadata::node_capacity: BTreeMap<NodeId, Capacity>` holds only
  non-default capacities (skipped when empty; default entries are removed, so
  "declares the default" and "declares nothing" are one state). A separate map,
  not a `Member` field, for the reason `node_versions` is one: `UpsertMember`
  replaces the whole `Member`. Mirror kind `EntityKind::NodeCapacity`
  (`node_capacity`), pruned by `RemoveMember`.
- **Commands.** `RegisterNode.capacity` (`Option`, fill-if-empty like labels,
  a control-role registration records nothing) and `SetNodeCapacity` (rejected
  for a non-member and a zero weight, `NoOp` when equal, default removes).
  `required_gate`: `SetNodeCapacity` and `RegisterNode { capacity: Some }` are
  `NodeCapacity`, a plain registration stays `Base`. `is_relayable_command`
  (`animus-node` `wire.rs`) lists `SetNodeCapacity`.
- **Placement reads the gate from the metadata.** `PlacementView.capacity` /
  `Metadata::effective_capacities()` is `node_capacity` iff `capacity_gate_open()`
  (the replicated cluster version, never a `ClusterFeatures` handle), else empty;
  an empty map keeps the original placement functions, a non-empty one switches
  `reconcile_placement`, `rebalance_*`, `split_placing_reconcile` and the
  `CutoverSplit` target to the step 2 `*_with_load` / `select_replicas_balanced`
  with `replica_load(tablets)`. Tests: `tests/it/node_capacity.rs`.
- **Fixtures** `metadata/v1-capacity.json`, `mirror-entities/node_capacity/v1.json`;
  `capacity_wire_shapes_are_pinned` freezes the command JSON. `sim_versions`
  `content_gate` names the new shapes by content.

## Repair pacing (`repair_pacing.rs`, ADR 0079 step 6)

`reconcile_loop` no longer proposes every violating tablet's repair in one
tick: `RepairPacer::select` lets through at most `R` (`RepairPacing::per_tick`,
default 8) new `CasTabletReplicas` per tick, ascending `TabletId`, while fewer
than `R_inflight` (default 16) repairs are in flight; the rest are deferred
(`CpRepairDeferred`) and come back from `reconcile` next tick. Set with
`RaftNode::set_repair_pacing` (animusd wires `cluster_settings.repair_*`); `0`
disables a limit. Non-obvious:

- **In flight ends at the observable end, with a TTL safety net.** A repair
  holds its slot from the accepted proposal until the tablet's
  `settled_epoch == epoch` (epoch past the tracked one): the data-plane leader
  reports `MetaCommand::RepairSettled` (`animusd::repair_settled`) once its
  group is the new voter set with no learner. `Metadata` itself never shows the
  learner phase (the CAS writes the desired set at once), which is why a
  report exists. The report is gated (`Gate::NodeCapacity`, v5): below it no
  report comes and the slot is held for `REPAIR_INFLIGHT_TTL` (= `REPAIR_DWELL`)
  as before. The TTL stays the safety net for a repair that never settles, or
  whose report is lost: never remove it, a repair that never completes would
  hold a slot forever. Also freed when the tablet disappears or leadership is
  lost.
- A proposal for a tablet whose tracked CAS has not applied yet (view epoch ==
  tracked `expected_epoch`) is a free retry that keeps its original start time.
- Deferred repairs still make `repaired` true, so rebalancing keeps yielding.
- Tests: `tests/it/repair_pacing.rs` (cell 9, controls (a), (f) and (g); the settled/unsettled cells) and the
  module's unit tests.

## Capacity: creation refusal, blocked gauge, cells 10-12 (ADR 0079 step 7)

- `Metadata::capacity_initial_replicas(policy)`: the capacity-aware first
  placement for a new tablet (`None` when capacity is not in effect, so callers
  keep their old pick byte-for-byte). Every `Active` node at `max_replicas` is
  `Err(CapacityExhausted)`; some-but-fewer-than-RF nodes with room mints on those
  (best effort). `animusd` maps the refusal to the retryable `ServiceUnavailable`.
  `Metadata::regions_without_capacity` is the region-pinned twin (the wire edge
  refuses `UpdateTable ReplicaUpdates` on a full Region).
- `Metric::PlacementCapacityBlockedTablets`: `reconcile_loop` sets it each tick
  from `PlacementView::capacity_blocked_tablets()` (an `Active` tablet short of its
  policy RF whose every admissible outside node is full). `0` on a non-leader.
- Tests: `tests/it/capacity_corpus.rs` (cells 10-12, controls (g)/(h), knob
  `ANIMUS_CAPACITY_SEEDS`). To open `Gate::NodeCapacity` in a real `RaftNode` rig,
  give every node (control and data) a `[1, 5]` handshake `ext`
  (`animus_env::handshake::encode_ext`) and `set_own_version_range`, wait for the
  era, then `ReportNodeVersion` for the data members and finalize 2..=5; the `[1,1]`
  `b2_ext()` of `version_world` blocks the finalize ("a registered node's range
  excludes the target"). A default-weight `SetNodeCapacity` is a `NoOp`.

## `ProposeResult::Busy` and `RaftMsg::transport_class` (ADR 0080)

`ProposeResult::Busy` is a definite refusal (never appended): every `match` on a
`ProposeResult` handles it. `RaftMsg::transport_class()` is exhaustive (no `_` arm) and
returns the outbox class and supersede key: votes -> Vote, bare `AppendEntries` -> Heartbeat
(superseded per group), `AppendEntries` with entries -> Replicate, `InstallSnapshot` -> Bulk.
A new variant must pick a class. Test: `tests/it/transport_class.rs`.

## `Gate::FollowerAppliedIndex`, `MAX_SUPPORTED = 6` (ADR 0080 / issue #1330, ADR 0073's 2026-10-18 amendment)

- `RaftMsg::AppendEntriesResp` gained `applied_index: u64` (`0` = unknown; JSON `serde(default)` and
  skipped at `0`, so control-plane messages and the `raft_msg_fixture` stay byte-identical). The core
  stores `local_applied` (fed by a `DRIVER_APPLIED` driver via `set_local_applied`; the control plane
  never calls it) and, on a leader, `peer_applied` (latest non-zero report + arrival time, cleared in
  `become_leader` and with a peer's other bookkeeping). `quorum_applied(own, now, fresh_within)` is the
  quorum-th highest of {self: `own`, each voter: fresh report or `own`}, capped at `own`; a lone slow,
  silent or never-reporting voter does not move it. The data plane's `raftkv-wire` v2 is what carries
  the field on the wire (`animus-cp-data` `codec.rs`). New `AppendEntriesResp` construction sites need
  `applied_index: 0` (patterns want `..`). Pure tests: `tests/it/quorum_applied.rs`.

- **A duplicate `InstallSnapshotResp` never resends** (issue #1362): an ack that
  repeats the offset the leader already tracks, for a chunk already shipped, is
  an echo of an overlapping re-offer, not a loss signal; resending on it
  multiplied every chunk ~9x (`handle_install_snapshot_resp`'s exact-repeat
  branch). Test: `install_snapshot::duplicate_install_snapshot_ack_does_not_resend_the_outstanding_chunk`.

## `Gate::MrscReplicaRemoval`, cluster version 7 (ADR 0075 / ADR 0073's 2026-10-21 amendments)

- `MetaCommand::RevertGlobalToRegional { table, keep_region }` (gate version 7) is the inverse of
  `ConvertTableToGlobal` for an MRSC table: clears `schema.global` and replaces each tablet's
  pinned policy with `zone_spread_policy(RF = min(3, non-Leaving members of keep_region))` +
  `allow_values(REGION_LABEL, [keep_region])`, **unpinned** so ordinary `reconcile_placement`
  (`replan_repair`) does the movement. A table with no `global` is a `NoOp` (idempotent under
  retries / leader change); rejections are state-based (MREC table, `keep_region` not a Region of
  the table or the witness, no member in `keep_region`). `Metadata::table_pinned_region` reads
  the single Region a table's policy is restricted to. New exhaustive-match sites touched:
  `required_gate`, `mirror.rs` (schema entry + policies), the `sim_versions` by-content
  `content_gate` row, `animus-node` relay allowlist. Tests: `tests/it/global_table_apply.rs`
  (`revert_*`).

## `Gate::MrecReplicaOverrides`, `MAX_SUPPORTED = 8` (ADR 0075's 2026-10-21 amendment)

- `MetaCommand::SetMrecReplicaOverrides { table, region, overrides }` replaces an MREC replica's
  `MrecReplica.overrides` (`MrecReplicaOverrides { read_units, index_read_units, stamp, origin }`).
  Apply: rejected for a non-MREC table / unknown replica / zero capacity; a record whose
  `(stamp, origin)` is not strictly newer than the stored one is a `NoOp` (last-writer-wins across
  independent clusters; a clear keeps its stamp as a tombstone). Index names are not checked at apply.
- `Metadata::local_read_override(table)` (table or hidden `<base>$<index>`) is what animusd's
  `throttle_limits_for` reads; `any_table_throughput()` counts a local override.
- The gate number is `version::MREC_REPLICA_OVERRIDES_VERSION` (8; 7 is the MRSC removal gate). Rows: `required_gate`, mirror (schema row), `sim_versions` content gate and
  matrix, relay list in `animus-node`. Fixture: `metadata/v1-mrec-overrides.json`. New
  `MrecReplica { .. }` literals need `overrides: Default::default()`.

## `Gate::LegacyGlobalTables`, `MAX_SUPPORTED = 9` (ADR 0075's 2026-10-21 legacy-API amendment)

- `GlobalTableSpec.legacy: Option<LegacyGlobal { created_ms, billing, stamp, origin }>` marks an MREC
  table as a legacy (2017.11.29) global table (skipped while `None`; MRSC + legacy is
  `ModeFieldsMixed`; `GlobalBilling` is `PayPerRequest` / `Provisioned { write_units }`).
  New `GlobalTableSpec { .. }` literals need `legacy: None`.
- `MetaCommand::ConvertTableToLegacyGlobal { table, local_region, region_id, created_ms }`:
  idempotent (`NoOp` if already legacy-local), adopts a standalone single-replica MREC table,
  otherwise rejects "table is already a global table". `SetLegacyGlobalSettings { table, billing,
  stamp, origin }` is last-writer-wins by `(stamp, origin)` and sets `schema.throughput`
  (`PayPerRequest` -> `None`; `Provisioned` keeps the read units, else uses the write units).
  `RemoveMrecReplica` clears `schema.global` when a legacy spec is left with one replica.
- The gate number is `version::LEGACY_GLOBAL_TABLES_VERSION` (9). Rows: `required_gate`, mirror
  (schema-only arms), `sim_versions` content gate and matrix (a `Release(9)` column), relay list in
  `animus-node`. Fixture: `metadata/v1-legacy-global.json`. Tests: `tests/it/legacy_global_apply.rs`.

## Installed snapshot reaches the WAL in log order (issue #1368)

`PersistedState::replay` is **positional**, and a `WalRecord::Snapshot` now
**resets the replayed log** (it is either the first record of a rewritten image
or the record an install emits right after clearing the log; a no-op in every
pre-existing WAL, so no format change and no new fixture). With
`RaftCore::set_wal_records_install(true)` (set by the `animus-cp-data` driver
only) `handle_install_snapshot` queues that record at once, so the base move is
durable in order with the `AppendEntries` that follow it instead of only with
the apply task's later rewrite. The control plane keeps it off: its WAL must
never run ahead of its engine (`state_machine_behind` is a data-plane
recovery). Both drivers call `PersistedState::check_log_contiguous` after
replay and halt loudly on a misaligned log. Regression tests:
`tests/it/install_snapshot_wal_replay.rs` and cp-data
`tests/it/install_snapshot_crash_window.rs`. Lesson:
`docs/lessons/code-patterns/2026-10-23-a-positional-wal-replay-needs-every-log-reshaping-event-in-the-wal.md`.

## Control-plane install holds appends back until its WAL rewrite (follow-up to #1368)

The control plane does not log an installed snapshot's base (WAL must not run
ahead of the engine), so `RaftCore::install_rewrite_owed` is set instead:
`persist_wal` appends nothing while it is set (records stay pending, acks stay
gated) and `meta_apply_and_compact` rewrites the whole image on its next pass
once the engine install has been drained (`install_owed` in its compaction
gate). `take_snapshot_dirty` clears it. Without this a crash after an install
replayed `[old tail] ++ [entries past the base]`, which `check_log_contiguous`
now turns into a halted node. Regression: `tests/it/control_install_crash_window.rs`.
Lesson: `docs/lessons/code-patterns/2026-10-23-a-control-plane-install-must-hold-back-appends-until-its-wal-rewrite.md`.

- `compaction_floor`: a peer with `match_index == 0` on a fresh leader is
  "unknown", estimated at `elected_at_commit` (not 0); the retention cap still
  excludes a peer that stays silent. See
  `docs/lessons/code-patterns/2026-10-23-a-volatile-leader-seed-of-zero-is-not-caught-up-to-zero.md`.

## `Gate::TxnSettled`, `MAX_SUPPORTED = 10` (issue #1380)

The tenth gate (cluster version 10) guards the data-plane `TxnSettle`/`TxnReap` commands (`animus-cp-data`'s `gates.rs` row). `sim_versions.rs` has a `Release(10)` column and a `TxnSettled` row; literal-9 tests were moved to 10. ADR 0073's 2026-10-27 amendment.

## Pre-vote dueling tie-break (issue #1471, ADR 0078's 2026-12-12 amendment)

`handle_pre_vote` refuses a higher-id candidate's pre-vote for the same prospective term while this node's own
FIRST live pre-vote round is running (`round_first`, no `campaign_hold`, deadline not lapsed) unless that
candidate's log is strictly better; counter `CampaignStats.pv_refused_tie_break`. Without it two surviving
pre-candidates of an RF3 group grant each other, both start a real election, split the vote and the term climbs.
Class L (node-local, no wire or state change). Do not extend it to restarted rounds (that is the livelock
guard) and keep the strictly-better-log exception. Tests: `tests/it/dueling_prevote.rs`. Pinned digests and
seeds in `animus-cp-data`'s `election_backpressure_corpus.rs` (cell 12, controls c and f) depend on it.
Lesson: `docs/lessons/code-patterns/2026-12-12-symmetric-pre-vote-grants-between-simultaneous-pre-candidates-duel.md`.

## InstallSnapshot transfer gotchas (issue #1468)

- Acks carry no image identity. A follower that gets a nonzero-offset chunk of a
  newer image than its buffer must drop the buffer and ack offset 0
  (`handle_install_snapshot`); echoing the stale buffer length is an exact
  duplicate ack, which ships nothing (#1362), so the transfer wedges. Regression:
  `install_snapshot.rs::a_stale_ack_after_the_base_moves_does_not_wedge_the_transfer`.
- The heartbeat `Backoff` counts the ack path's send as attempt 0
  (`SNAPSHOT_FRESH_CHUNK_BACKOFF_START`), so a chunk is not duplicated on the very
  next tick. Regression: `heartbeat_does_not_duplicate_a_chunk_the_ack_path_just_shipped`.
- `prod_liveness`'s "node2 snap=0 applied=0" does not mean nothing arrived: the
  snapshot index moves only when the whole image installs.

