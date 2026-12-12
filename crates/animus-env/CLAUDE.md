# CLAUDE.md — animus-env

This file provides guidance to Claude Code (claude.ai/code) when working in this crate.

## Purpose

The `Env` seam: the single boundary through which all AnimusDB code reaches
time, randomness, the network, disk, and task spawning. Defines the traits and
the production implementation; the deterministic implementation lives in
`animus-sim`.

## Entry points

- `lib.rs` — the traits `Clock`, `Rng`, `Network`, `Disk`, `Spawner`, combined
  into the **`Env` supertrait** (scoped to one `NodeId`), plus `Nanos`,
  `Envelope`, `BoxFuture`, `PRIMARY_STREAM` (the default stream id the
  `send`/`recv` defaults ride on, ADR 0026), and the `EnvExt::spawn_task`
  convenience. Also `SegmentStore` (ADR 0043 §A7, below) — a seam that is
  deliberately **not** part of `Env`. All of this is available
  **unconditionally** (no feature needed) — none of it depends on `prod.rs`.
- `prod.rs` — `ProdEnv`: real monotonic clock, `OsRng`, `tokio::spawn`,
  length-prefixed TCP, `tokio::fs` + `fsync`. Owns a real recording metrics sink
  and exposes `metrics_text()` (ADR 0015). Also `FsSegmentStore` (below),
  the single-directory `SegmentStore` impl, since it does the same real
  `tokio::fs` I/O `ProdEnv` does.
- `tls.rs` — `TlsConfig`/`TlsMaterial`/`MaybeTlsStream` (ADR 0064, S-01):
  the intra-node wire's TLS material and transport wrapper. See "TLS on the
  intra-node wire" below.
- `encrypted.rs` — encryption at rest (ADR 0069, S-03 PR 1):
  `EncryptedDisk<D: Disk, R: Rng>` (a frame-sealing AEAD wrapper — every
  `Disk::append`/`Disk::replace` call seals one XChaCha20-Poly1305 frame; a
  lazily-built per-file frame index serves `read`/`read_at`/`size` without
  ever decrypting a whole file), `EncryptedEnv<E: Env>` (the same wrapper
  as a drop-in `Env`, so `LsmEngine<EncryptedEnv<SimEnv>>` reuses the
  crash/fault corpora unchanged), `EncryptionKey` (a zeroize-on-drop
  256-bit key, `EncryptionKey::load_from_file` reading `--encryption-key
  PATH`'s 64-hex-character format), and `verify_or_init_marker` (the
  directory-level loud-refusal check — a listing plus at most one small
  marker-file read, mirroring `animus_cp_data::host::check_wal_layout`).
  **Unconditional, no `prod` feature** — generic over any `Disk`/`Env`, so
  `SimEnv`-driven tests/corpora in `animus-sim`/`animus-storage` exercise
  it with no `ProdEnv` in the build at all. `ProdEnv` (`prod.rs`) composes
  the *same* `EncryptedDisk`/`verify_or_init_marker` primitives internally
  (`DiskBackend::{Plain, Encrypted}` over a new `RawFsDisk`, dispatched by
  a small macro in `impl Disk for ProdEnv`) rather than being replaced by
  `EncryptedEnv<ProdEnv>` — see ADR 0069's "Crate placement" section for
  why (an `Arc` reference cycle risk, and `animusd`'s own concrete-`ProdEnv`
  call-site count). `DiskSaltRng` is a minimal, zero-sized `Rng` drawing
  real OS randomness for `RawFsDisk`'s per-file salts — deliberately not
  `ProdEnv` itself, which would create that cycle (`ProdEnv`'s `Inner`
  holding a `DiskBackend::Encrypted` that held a `ProdEnv` pointing back at
  the same `Inner`). Construct via `ProdEnv::bind_with_tls_and_key` (the
  general form `bind`/`bind_with_tls` both funnel through with
  `encryption_key: None`) — the loud refusal runs before the returned env
  is usable at all. Off by default: no key configured is byte-identical to
  pre-ADR-0069 `ProdEnv` (verified directly, `prod::tests::
  no_key_writes_no_marker_and_stays_byte_identical`).
  **ADR 0073 Phase 0, Workstream A**: `ADE1` already carried `MAGIC ||
  VERSION` before Phase 0, so it needed no reset — only a golden fixture,
  `tests/fixtures/formats/encryption-envelope/v1.bin`, plus the
  decode/round-trip/generator tests in `encrypted.rs`'s own
  `#[cfg(test)] mod format_fixture_tests`. A future format change to `ADE1`
  is a `VERSION` bump plus a new `v{N}.bin` fixture — the existing `v1.bin`
  is never edited or replaced (`scripts/check-format-fixtures.sh` enforces
  this in CI). `scan()` rejects a version byte outside
  `1..=VERSION` (once the full 21-byte header is present) with a distinct
  `InvalidData` error naming `ADE1`, the version found and the supported
  range (`Scan::UnsupportedVersion`, produced by the exact version `match` in `scan` —
  `1 => scan_v1`; an empty `mod legacy {}` awaits future `vN` scanners, ADR 0073 P1-B
  step 2); a strict header prefix still
  classifies as before. `open_whole` (marker/segment-store objects) does
  not inspect the version byte.
- **`encrypted_segment_store.rs`** (ADR 0069, S-03 PR 2) — the
  `SegmentStore` sibling of `encrypted.rs`: `EncryptedSegmentStore<S:
  SegmentStore, R: Rng>` seals each object as a whole standalone frame
  (one header + one AEAD frame at counter 0, reusing `encrypted.rs`'s own
  `seal_whole`/`open_whole` — factored out of `seal_marker`/
  `marker_authenticates`, which now call them — since a `SegmentStore`
  object, unlike a `Disk` file, is never incrementally appended: it's
  always written whole in one `put` and read whole in one `get`, so no
  frame index is needed). `verify_or_init_segment_store_marker` mirrors
  `verify_or_init_marker`'s three-way decision table exactly, over a
  small marker **object** (`SEGMENT_STORE_MARKER_ID =
  ".animus_segment_store_encryption_marker"`, filtered out of every
  `EncryptedSegmentStore::list` result) instead of a marker file.
  **Key scope is cluster-wide, not per-node** — a backup/PITR/stream-
  segment object is routinely read by a *different* node than the one
  that wrote it (a restore on a different node, a `GetRecords` served by
  whichever node happens to answer), so every node reading a given
  `fs:`/`s3://` store must be configured with the identical key file; see
  the type's own module doc and ADR 0069's PR 2 amendment for the full
  decision record (including the rejected `--segment-store-key`
  alternative and what a mixed-key cluster looks like — the short version:
  never silently half-encrypted, since each node's own marker check runs
  independently at ITS OWN startup). **Write-once is enforced at the
  plaintext level**, not ciphertext (`put` fetches and decrypts whatever
  already exists at `id` first and compares plaintext) — a fresh random
  salt per `put` means two calls with identical plaintext produce
  different ciphertext, so a raw-bytes comparison (what the wrapped store
  itself does) would wrongly reject a legitimate idempotent re-put. A
  `get`/`put`-plaintext-check authentication failure is always a hard
  error naming the object id — never a torn-tail trim, since a
  `SegmentStore` object has no partial-write window to distinguish from
  corruption in the first place. **Unconditional, no `prod` feature** —
  same reasoning as `encrypted.rs` itself, so `SimSegmentStore`-driven
  tests/corpora exercise it with no `ProdEnv` in the build. Wired into
  `animusd`'s `build_segment_store`/`build_backup_store`
  (`--segment-store`/`--backup-store fs:PATH`/`s3://...` + `--encryption-
  key`) — `Fs`/`S3` get wrapped directly. **The default `Cluster` store is
  wrapped too, since ADR 0069's 2026-09-07 "As-built: cluster store"
  amendment (closing issue #680)** — not by widening `animus-cp-data`'s
  `ClusterSegmentStore<E, S: SegmentStore>` itself (it was already generic
  over its local building block `S`, never concretely `FsSegmentStore`
  inside that type), but by giving `animusd` a new local type,
  `LocalSegmentStore { Plain(FsSegmentStore), Encrypted(
  EncryptedSegmentStore<FsSegmentStore, ProdEnv>) }`, occupying that
  existing parameter — see `crates/animusd/CLAUDE.md`'s `--encryption-key`
  entry for the wiring and `docs/adr/0069-encryption-at-rest.md`'s own
  amendment for the full design. `ProdEnv` itself supplies the `Rng` these
  salts draw from when
  used from `animusd` (it already implements `Rng`) — no new zero-sized
  `Rng` type was needed the way `DiskSaltRng` was for the `Disk` seam,
  since `EncryptedSegmentStore` is never nested inside `ProdEnv`'s own
  `Inner` (no `Arc` cycle risk to design around).
- **`prod.rs`/`tls.rs` are gated behind a default-off `prod` Cargo feature
  (ADR 0061 rung C0)**, added specifically so `ProdEnv`/`FsSegmentStore`
  can be made compiler-unreachable from a crate's manifest, not just
  avoided by convention — the prerequisite for the `animus-node` carve-out
  (ADR 0061 Phase C) to be an enforced boundary. `pub mod prod;`/`pub mod
  tls;` and `pub use prod::{FsSegmentStore, ProdEnv};`/`pub use
  tls::{MaybeTlsStream, TlsConfig, TlsMaterial};` in `lib.rs` all carry
  `#[cfg(feature = "prod")]`. The trait definitions, `NodeId`, and
  `metrics.rs` need none of this and are never gated.
  **Only `tokio`, `rand`, `tracing`, `rustls`, `tokio-rustls`,
  and `rustls-pki-types` are `prod`-only** and became
  `optional = true` dependencies pulled in by the feature
  (`async-trait`/`serde`/`thiserror` back the trait definitions and `NodeId`
  themselves, so they stay unconditional). Every current consumer that
  actually constructs a `ProdEnv`/`FsSegmentStore` opts in explicitly with
  `features = ["prod"]` — on the `[dependencies]` entry for a crate whose
  own *library* does the constructing (`animusd`, the one real process
  boundary before Phase C), or on a separate `[dev-dependencies]` entry for
  a crate that only needs it in tests/benches (`animus-control`,
  `animus-cp-data`, `animus-storage` — each has a real-thread `ProdEnv`
  liveness/regression test or, for `animus-storage`, `engine_bench` too).
  The dev-only placement doesn't yet *enforce* anything on its own — Cargo's
  resolver keeps a workspace member's dev-dependency features off its
  library build (verify with `cargo tree -e features -p <crate>
  --no-dev-dependencies`, which is exactly how this was checked), but a
  `cargo build --workspace` that also builds test/bench targets in the same
  invocation unifies features across everything being built in that
  invocation — it documents the real boundary correctly regardless. Prove
  the gate itself holds with a scratch crate depending on `animus-env { path
  = "...", default-features = false }`: naming `animus_env::ProdEnv` fails
  to compile with `error[E0425]: cannot find type ProdEnv in crate
  animus_env ... found an item that was configured out ... gated behind the
  prod feature`.
- `test_support.rs` — `assert_segment_store_contract` (below): a
  `#[doc(hidden)]`, always-compiled (not `#[cfg(test)]`) cross-crate test
  helper, since `#[cfg(test)]` only gates this crate's own test binaries and
  `animus-sim`'s `SimSegmentStore` tests need the same assertions.
- **Handshake `ext` (ADR 0073 Phase 2, P2-A).** `handshake.rs` gained an
  `ext` TLV codec (`tag:u16 LE | len:u16 LE | value`; tag 1 = range
  `min:u32,max:u32`, tag 2 = display-only build string; unknown tags
  skipped): `encode_ext`, `parse_ext_range` (empty = `None` = Phase 1 =
  `[1,1]`), `check_peer_ext(spec, own_ext, peer, require_peer_ext)`
  (`check_peer` + malformed/disjoint/`Phase1Peer` refusals, all new
  `HandshakeError` variants; `check_peer` itself is unchanged). `Envelope`
  gained `peer_ext: Arc<[u8]>` (use `Envelope::new` for an empty one).
  `ProdEnv::set_own_ext(Vec<u8>)` (default empty = today's preamble bytes)
  applies to handshakes after the call; `write_own_preamble_with` /
  `exchange_preamble_with` take the ext (the old fns delegate with empty).
  The accept path keeps the peer's `ext` and stamps one shared `Arc` into
  every `Envelope` of that connection; dialed connections carry no inbound
  frames, so they only *check* the acceptor's ext. `Network::
  set_require_peer_ext(bool)` (default no-op; `ProdEnv` stores an
  `AtomicBool`, `EncryptedEnv` forwards) refuses empty-ext peers at new
  handshakes **and** closes an already-open accepted connection whose peer
  sent an empty ext on its next frame (that frame is dropped, the re-dial is
  refused). Nothing in `animusd` sets an ext yet (P2-C), so no wire byte
  changes. Real-socket test: `tests/handshake_ext_prod.rs`.
- **`handshake.rs`** (ADR 0073 Phase 0, workstream D) — a per-connection
  handshake preamble: `Preamble { magic: [u8;4], version: u8, extensions:
  Vec<u8> }`, byte layout `magic[4] | version:u8 | ext_len:u16 LE |
  ext[ext_len]` (`HEADER_LEN = 7`, `ext` capped at `MAX_EXTENSION_LEN =
  1024`), `encode`/`decode` (the latter incremental-read-friendly: returns
  a distinct `Incomplete` so a caller can read `HEADER_LEN` bytes, decode,
  then read `ext_len` more), and `check_peer(expected, peer)` — v1 policy
  is **exact version equality**, Phase 2's job to relax to a supported-
  range intersection via the `ext` area this version carries through
  unrejected but never interprets. Two independently-versioned
  `ProtocolSpec` constants: `NETWORK_PROTOCOL` (magic `NHS1`, the internal
  `Network`/`Env` transport ADR 0026 multiplexes many `(node, stream)`
  instances over) and `CLIENT_PROTOCOL` (magic `CHS1`, the client/intra
  JSON-RPC wire — lives here rather than in `animus-node` since that crate
  already depends on this one's unconditional surface, so one codec
  serves both instead of two). **Unconditional, no `prod` feature, no new
  dependency** — pure codec, no socket/clock/RNG. `decode` is deliberately
  protocol-agnostic (doesn't take an expected spec) so it composes with
  incremental reads and so `check_peer` is the one place an expectation
  exists to attribute a refusal to the right protocol — see
  `docs/lessons/code-patterns/`'s matching 2026-09-28 entry for why that
  split, not a fused decode-and-check, is the right shape.
  **`ProdEnv`'s real internal-`Network` transport is wired to it (layer 2
  of the Phase 0 workstream D stack)**: `prod.rs`'s `perform_handshake` runs
  this exchange once per connection, on both `spawn_accept`'s accept path
  and `connect_maybe_tls`'s dial path (covering both the initial connect
  and the existing reconnect-once), before a single frame is read or
  written — paying the check once per pooled connection, not once per
  frame/heartbeat, exactly the cost `ProdEnv`'s "pools one outbound TCP
  connection per destination" entry below already amortizes for connection
  setup in general. Bounded by a 10s `HANDSHAKE_TIMEOUT` (real time — this
  is `ProdEnv`); a refusal (bad magic/version/oversized extension) or a
  timeout/EOF logs at `warn` (louder than `read_frames`'s own `debug`
  "peer connection closed") and simply drops the connection without
  entering the frame loop — never a panic, and the listener keeps serving
  every other peer, the same contract a failed TLS handshake already has.
  **Counting decision**: only a genuine protocol refusal increments
  `Metric::NetworkHandshakeRefused`; a plain I/O failure (EOF/reset) or a
  timeout is logged but not counted — both are what a merely slow or
  already-dead peer looks like (already covered by `POOLED_SOCKET_DEAD_
  PEER_TIMEOUT`/`SEND_TIMEOUT`), not evidence of a wire mismatch.
  **Pool-lock scope, checked at wiring time**: the per-address
  `tokio::sync::Mutex` slot `send_frame_pooled` holds across
  `connect_maybe_tls` (and thus across this handshake's own round trip) is
  scoped to one destination address — `Inner.conns`'s outer `StdMutex` is
  cloned out and dropped before any of this, unchanged from before — so
  the handshake only ever serializes concurrent senders to *that one peer*
  (already true for frame-interleaving safety) and never delays a send to
  any other peer; this is the identical scope the TLS handshake has
  already been paying for since ADR 0064. **Log-volume decision**: a
  persistently mismatched dial re-warns on every send (no caching of a
  failed handshake, no suppression added) — deliberate, since a real
  version mismatch can't yet occur this early in Phase 0 (no rolling
  upgrade exists), so it can only mean a misconfigured deploy an operator
  wants to see every occurrence of; the rate is bounded by the caller's
  own send cadence, never unbounded.
  **Layer 3 (`animusd`'s client/intra port) is wired too**: this module
  gained a small, `pub`, generic-over-`S: AsyncRead + AsyncWrite + Unpin`
  exchange, [`prod::exchange_preamble`] (with its own `read_preamble`/
  `write_own_preamble` halves), factored out of `perform_handshake`'s own
  layer-2 body so `animusd` reuses the *identical* write-ours-then-read-
  and-check-theirs sequence for `handshake::CLIENT_PROTOCOL` on its
  `client`/`intra` listeners and dialers, rather than a second
  hand-rolled copy — see that crate's own `CLAUDE.md` for the accept-/
  dial-side wrappers and `Metric::ClientHandshakeRefused`'s now-real
  wiring. Still to come: `SimEnv`'s per-node delivery check (layer 4) —
  since `SimEnv` has no real connections at all, that layer models the
  identical check as a per-node version checked on delivery via this same
  `check_peer`, standing in for the connection-shaped check a
  connectionless simulator can't otherwise express.
- `metrics.rs` — the **observability seam** (ADR 0015): a closed `Metric` enum
  (`control_*` Raft + `storage_*` LSM-engine counters, plus legacy `data_*`
  leaderless-AP counters that are **dormant** — the AP plane was deleted, ADR
  0019, but the enum is append-only so the variants stay), a fixed-array
  lock-free `MetricSink`, the cheap-to-clone `MetricsHandle`, and the
  `MetricSnapshot` text export. The enum is **append-only**: add new variants
  *after* the existing ones (and a matching row in `Metric::ALL`) so slots and
  the export order stay stable and the snapshot remains byte-reproducible.
- `latency.rs` — request-latency histograms (ADR 0015's 2026-12-09
  amendment): `LatencyHistograms` (one fixed-bucket histogram per `OpClass` x
  `OpStatus`, relaxed atomics) lives inside `MetricSink`, recorded via
  `MetricsHandle::observe_latency(class, status, Duration)` — the **caller**
  measures the `Duration` from `env.now()`; nothing here reads a clock. The
  bucket bounds and `le` labels are a stable scrape surface; do not edit them.
  A new `OpClass`/`OpStatus` variant needs `ALL`, `label`, the README table in
  `deploy/observability/` and the line-count assertion in the unit test.

## What's non-obvious

- **`NodeId` is a validated, opaque string newtype (`Arc<str>`, ADR 0040
  PR3), not a type alias and not numeric.** It went through two mechanical
  stages before landing here: PR2 made it an opaque `u64` newtype (proving,
  via the compiler, that no call site outside a short sanctioned list did
  numeric arithmetic on it); PR3 then swapped the representation to
  `Arc<str>` (dropping `Copy` — every `.copied()` over a `NodeId` became
  `.cloned()`, one refcount bump, not a byte copy). `Clone, PartialEq, Eq,
  PartialOrd, Ord, Hash` + `Display`/`Debug` (the raw string) +
  `#[serde(transparent)]` (a plain JSON string — but this means `serde`
  deserialization does **not** run charset validation; see below). Three
  ways to build one — see the type's own doc for the full contract:
  - `NodeId::propose(s: &str) -> Result<NodeId, InvalidNodeId>` — the
    **only** sanctioned path for a node/operator/config-supplied identity
    (config `id` field, CLI `--id`, an admin `add` request). Validates
    `[A-Za-z0-9._-]{1,64}` (excludes `@` — the leader-hint wire format is
    `leader_hint={id}@{addr}` — and `/`/whitespace). `FromStr` delegates to
    this, so `s.parse::<NodeId>()` at a CLI boundary is the idiom.
  - `NodeId::mint<R: Rng + ?Sized>(rng: &R) -> NodeId` (ADR 0040 Decision
    B/C, PR4) — self-mints a fresh id for a node that doesn't propose an
    explicit one: two `Rng::next_u64` draws packed into 16 bytes,
    base64url-encoded (unpadded, hand-rolled — no new dependency) into a
    22-char string; every base64url character already satisfies
    `propose`'s charset, so this bypasses that check via `new_unchecked`
    directly. **Never trusted probabilistically unique on its own** —
    uniqueness is enforced by `animus-control`'s `MetaCommand::RegisterNode`
    registration CAS on the replicated cluster state; a caller that hits a
    (astronomically unlikely) collision re-mints and retries. Sim callers
    pass a `SimEnv` handle (its own seeded `Rng`, so minting stays a pure
    function of the run's seed); production join paths mint at the CLI
    boundary via `prod::PreBindRng` (below) — the sanctioned pre-bind
    entropy source, replacing ADR 0036's old `generate_join_nonce`
    bespoke-exception with one reusable, documented seam.
  - `NodeId::new_unchecked(s) -> NodeId` — bypasses validation. Reserved for
    deserializing an id already validated once (wire frames, WAL/snapshot
    replay, a `serde` round-trip of already-stored `Metadata`) and the
    test-support `nid(n: u64) -> NodeId` (formats `"n{n}"`, also exported
    from here, ungated). Never call this on untrusted input.
  `.as_str()` recovers the raw string — the sole accessor, deliberately
  narrow (mirrors the old `.as_u64()` discipline from the PR2 stage: grep
  every call site before adding a new one, and prefer fixing the call site
  to carry a `NodeId` instead of unwrapping early).
- **`prod::PreBindRng` (ADR 0040 PR4)** is a minimal `Rng` impl (real
  `OsRng`, byte-for-byte the same source `ProdEnv`'s own `Rng` impl draws
  from) for the **one** narrow, still-sanctioned pre-bind exception to the
  `Env`-seam rule (ADR 0003): a joining CLI process minting its own
  `NodeId` *before* `Node::bind`/`ProdEnv::bind` exist, so there is no bound
  `Env` to draw from yet. It replaces ADR 0036's `generate_join_nonce`
  (deleted) with a reusable, documented seam instead of a one-off bespoke
  function. **Scope discipline**: anything that runs in-process on an
  already-bound node (e.g. `animusd`'s `admin_add_control_member`'s
  minted-id path) must keep drawing from its own bound env's `Rng`
  (`leader.env().next_u64()`/`NodeId::mint(leader.env())`), never
  `PreBindRng` — a `SimEnv` test can and does drive that code path
  deterministically, and `PreBindRng` would silently break that.
- `Env` is a *supertrait*, not a bag of accessors: a handle **is** a `Clock` +
  `Rng` + `Network` + `Disk` + `Spawner`. Callers write `env.now()`,
  `env.send(..)`, `env.recv()` directly. Because components are `<E: Env>`, the
  supertrait's methods are in scope from the bound — you do **not** need to
  `use animus_env::Clock` etc. in generic code (doing so trips an unused-import
  warning).
- `ProdEnv::now()` is **calendar-anchored**: boot wall-clock ns since the Unix
  epoch plus monotonic elapsed (2026-10-23). It used to be process uptime, which
  froze the HLC wall after every node had restarted once (LSM GC grace and the
  read ceiling stopped elapsing). It is still monotone and never re-reads the
  calendar after boot; it is not a substitute for `wall_now()` on TTL data.
- `Network::send` is fire-and-forget (no delivery result); `recv` is
  **single-consumer per node** — never run two receive loops on one `NodeId`.
  **`ProdEnv::send_stream` actually honors that contract now (issue #661)**:
  the connect+write runs on its own spawned task (tracked by the same
  `AbortHandle` list `shutdown`/`shutdown_and_wait` drain), bounded by
  `SEND_TIMEOUT` (2s). Before this it ran inline on the caller's own
  `.await` with no timeout at all — harmless for a caller that only ever
  sends to one peer, but every Raft driver (`animus-control`/
  `animus-cp-data`'s `drive()`) dispatches to *several* peers sequentially
  in one task, so one silently-unreachable peer (no RST — a recreated pod's
  collapsed old network endpoint is the real-world instance, ADR 0060 S-07d)
  rode the OS's own multi-minute TCP retry timeout and starved delivery to
  every other peer queued behind it: a 60+ second cluster-wide leaderless
  outage, invisible to `SimEnv` (no real sockets, no OS TCP timers) and
  structurally the network-path twin of `animus-control`'s issue #279
  slow-`fsync` livelock. See `docs/engineering-lessons.md`'s matching entry
  and `crates/animus-env/src/prod.rs`'s
  `a_send_to_an_unreachable_peer_does_not_delay_a_live_peers_delivery`
  regression (points at the reserved/unrouted `10.255.255.1`, confirmed by
  direct probe to hang rather than fail fast, modelling a real black hole
  without needing actual internet access).
- **`ProdEnv`'s peer book is keyed by `host:port` string, not `SocketAddr`
  (ADR 0060's advertise/dial split)** — `set_peers`/`merge_peer` both take
  `String`, and `Network::send`'s dial path resolves it (numeric parse or a
  real async DNS lookup, via `TcpStream::connect`'s own `ToSocketAddrs` impl
  for `&str`) only when it needs a fresh connection; an already-cached live
  stream is reused with zero resolution cost, and a write failure drops the
  stale cache entry and reconnects once, re-resolving fresh — the mechanism
  that lets a peer registered by a stable hostname (a Kubernetes pod's own
  DNS name) recover after moving to a new address, which a `SocketAddr`-
  keyed book could never express. Every caller building this crate's own
  peer/route maps from a bind address still has a plain `SocketAddr` in hand
  and stringifies it at the boundary (`animusd`'s own `advertised_addr`
  helper is the one place that decides whether that string is the bind
  address itself or an operator-supplied advertised host) — this seam
  itself has no opinion on *which* string it's handed, only that it's a
  dialable one.
- **`Env::merge_peer(id, addr)` has a default no-op on the trait itself
  since ADR 0061 rung D3 PR 2a** (`animusd`) — added so a caller reaching
  a peer-book update through a *generic* `E: Env` handle (`ClientCtx<E,
  R>::admin_add_control_member`, once `ClusterEdgeState::control` widened
  from a fixed `RaftNode<ProdEnv>` to a generic `RaftNode<E>`) still
  type-checks for any `E`, not just `ProdEnv` — the identical "additive
  default, no existing implementor has to change" shape `Env::metrics()`
  already established. `ProdEnv`'s own trait impl delegates to the
  pre-existing inherent method below (Rust's inherent-impl priority in
  method resolution means the delegation call reaches the inherent method,
  not itself, so this is not infinite recursion); `SimEnv` and every other
  non-`ProdEnv` implementor gets the no-op, which is the *correct* behavior
  for them — they have no peer-book concept to begin with, not merely an
  unimplemented one. See `crates/animusd/CLAUDE.md`'s matching entry for
  the call site this was added for.
- **`ProdEnv::merge_peer(id, addr)` (ADR 0037 PR3) adds/replaces a single peer
  entry without disturbing the rest of the book** — the incremental dual of
  `set_peers`'s full replace, with no `get_peers` to read-modify-write around
  by design (a full periodic rebuild from a known-good source, like
  `animusd::peer_sync_loop` does, is the intended pattern for anything that
  needs to *converge*; `merge_peer` is for a one-off "make this one id
  reachable right now" case). It updates only the *calling* env's own book,
  so its remaining live callers are deliberately narrow:
  `admin_add_control_member` calls it on the local leader's own env right
  after registering a new/promoted voter, so that voter is reachable before
  the next periodic sync tick, without waiting on it.
  **Historical scope limit, since structurally closed rather than fixed in
  place (ADR 0037 PR3 → PR4 → ADR 0040 PR1)**: PR3 shipped with a
  runtime-added control voter's address known only via this one-off
  `merge_peer` call on whichever node happened to be leader at add time — a
  *later* leader had no path to independently rediscover it. PR4's fix (a
  second periodic loop, `control_peer_sync_loop`, syncing a now-deleted
  `NodeAddrs.control` field into `ControlHandle::merge_control_peer`) is
  itself gone: ADR 0040 PR1 merged the `control`/`raftkv` address pair into
  one `internal` field, so there is no separate control-only address left
  to sync — the single, already-existing `animusd::peer_sync_loop` (which
  every node, control/data/combined alike, already runs off
  `Metadata.node_addrs[*].internal`) now closes this gap for free, with no
  dedicated control-role loop needed. See `animusd/CLAUDE.md`'s
  "Control-plane membership change" gotcha for the full historical arc and
  `docs/engineering-lessons.md` for the war story.
- **`ProdEnv` pools one outbound TCP connection per destination *address***
  (`TCP_NODELAY` set) instead of dialing per message — a Raft heartbeat no
  longer pays a handshake. Frames are unchanged and carry `from` per message,
  so one connection per addr is correct even with several ids mapping to it;
  the per-address `tokio::sync::Mutex` is held across the whole frame write
  (frame integrity) without head-of-line blocking across peers. On a write
  error (peer restarted) the stale stream is dropped and the send reconnects
  **once**, then surfaces the error — still fire-and-forget, and the frame in
  flight when a peer dies can be lost (higher layers retry, as before).
- **Every pooled outbound and accepted socket carries TCP keepalive +
  `TCP_USER_TIMEOUT` (issue #924)** — the reconnect-once path above only
  fires on a write **error**, and a peer that vanishes with no FIN/RST at
  all (a Kubernetes pod recreated at a new IP, its old network namespace
  torn down before its final FIN got out) never produces one: every write
  into the half-open connection keeps "succeeding" into this host's own
  kernel send buffer, so the OS's own TCP retransmission timer — commonly
  13–15 minutes (`tcp_retries2`) — was the only thing standing between
  this and detection. `harden_pooled_socket` (`prod.rs`) reaches through
  `socket2::SockRef` (no ownership transfer — `tokio::net::TcpStream`
  itself exposes no keepalive/user-timeout setter) to set `TCP_KEEPIDLE`/
  `TCP_KEEPINTVL`/`TCP_KEEPCNT` on every socket, plus `TCP_USER_TIMEOUT`
  on Linux/Android/Fuchsia/Cygwin (the only targets `socket2` supports it
  on) — called from both `connect_nodelay` (dial side) and `spawn_accept`
  (accept side, before any TLS handshake or frame read), so detection is
  symmetric regardless of which side of the connection this node was on,
  and identical whether or not TLS is layered on top (both operate below
  the TLS record layer). **Detection bound: 5 seconds** on Linux
  (`POOLED_SOCKET_DEAD_PEER_TIMEOUT`) — see that constant's own doc for
  the full worked-through mechanism, why keepalive alone (the fallback on
  platforms without `TCP_USER_TIMEOUT`) cannot distinguish "peer vanished"
  from "peer's kernel alive but its application never reads" (a live
  kernel always acks a keepalive probe regardless of application read
  state), and ADR 0003's ProdEnv notes / ADR 0060's issue #924 amendment
  for the incident and the rollout-budget cross-check. Best-effort: a
  platform/sandbox that rejects one of these `setsockopt` calls degrades
  to "no early detection on this socket" (logged at `warn`) rather than
  failing the connect/accept — the pre-#924 behavior is a strict subset of
  every platform's outcome here. Regression:
  `send_reconnects_after_peer_vanishes_without_fin_or_rst` (`prod::tests`)
  — see that test's own doc for why an `iptables OUTPUT -d <ip> DROP` rule
  is the one hermetic, single-host construction that actually reproduces
  "no ack, ever" (a socket close always sends FIN/RST; an application that
  merely stops reading is still kernel-acked either way). **A tempting
  companion fix was tried and reverted**: also dropping the cached
  connection whenever `SEND_TIMEOUT` merely *elapses* (not just on a
  genuine write error) sounds like harmless extra robustness, but under
  sustained host contention it is actively harmful — a `SEND_TIMEOUT`
  elapsing is routinely just scheduling latency on an otherwise-healthy
  connection, and discarding it forces the *next* chunk to pay a fresh
  connect, which can itself exceed `SEND_TIMEOUT` under the same load,
  repeating forever; this turned `animus-control`'s
  `large_metadata_catch_up_stays_live` (a ~1100-chunk streaming
  `InstallSnapshot`) from "slow" into "zero bytes ever delivered" on a
  loaded box. See `docs/lessons/code-patterns/` for the general form.
- **`Coresident`/`sibling` (ADR 0017 D) is gone (ADR 0040 PR5)**, superseded
  by multiplexed streams (ADR 0026, below): co-hosting a second protocol
  instance (a tablet's CP Raft group) rides a distinct *stream* on the node's
  own id instead of a whole second `NodeId`+inbox minted at runtime off a
  pre-bound listener pool. It was already dead code by the time it was
  removed — the per-tablet CP groups had migrated onto streams (ADR 0026
  Stage B), leaving zero live call sites — so this was a pure deletion:
  `Coresident`, `ProdEnv::bind_with_pool`/`PoolSlot`/the pool field,
  `SimEnv`'s impl, and `ProdEnv::shutdown_tasks()` (which existed only to
  spare a sibling's shared listener pool from a full `shutdown()`) all went
  together. If a future need for a second addressable identity on one
  physical node appears, prefer a stream — that is what this trait's own
  existence proved unnecessary the first time.
- `Disk` is append + explicit `sync`; bytes are not durable until `sync`
  returns. This models real crash semantics and is what `animus-sim` exploits.
  `Disk::replace` atomically swaps a file's whole contents (temp-file + rename
  in `ProdEnv`) — used for WAL compaction. In `ProdEnv`, the file-creating paths
  (`append`/`replace`) create missing parent directories, so a filename
  carrying a subdirectory prefix (e.g. `"db/wal"`) works instead of silently
  failing on a missing parent (`append` does it lazily — retry-on-`NotFound`,
  not a `create_dir_all` per call). **Namespace changes are fsynced**: `sync`
  and `replace` fsync the containing directory chain after the file
  `sync_all`/rename (POSIX requires it — without it a just-created WAL segment
  or completed manifest swap can vanish on power loss); `remove` deliberately
  does not (a resurrected orphan is harmless and cleanup handles it). The dir
  fsync runs only on the **first** `sync` of a file — creation is a one-time
  namespace change; a per-env `dir_synced` memo (invalidated by `remove`,
  refreshed by `replace`) keeps the WAL group-commit hot path at one fsync per
  commit. **`append` must `flush` before returning**: `tokio::fs::File`
  buffers, `write_all` can return with the write still in flight on the
  blocking pool, and dropping the handle completes it in the *background* — so
  without the flush two sequential `append`s (separate handles) can land in
  the file in **inverted order** (observed: an SSTable whose index preceded
  its data block, the long-standing `lsm_concurrent` flake), and a following
  `sync()` (a different fd) can fsync before the buffered write reaches the
  page cache. `read_at(file, offset, len)` /
  `size(file)` / `remove(file)` are the random-access + delete primitives an
  on-disk LSM needs (SSTable block reads, file sizing, compaction cleanup); they
  view the same durable + buffered bytes as `read`, so a crash drops an un-synced
  tail consistently across all of them.
- `ProdEnv` is *not* covered by the simulation tests (it's the nondeterministic
  side). Don't add logic here that the deterministic path needs to share.
- **`prod.rs` carries a module-level `#![allow(clippy::disallowed_methods,
  reason = "...")]`** (ADR 0061 rung B5) — this file is the one sanctioned
  place `Instant::now`/`SystemTime::now`/`tokio::spawn`/
  `tokio::time::{sleep,timeout}` are the correct call, so the workspace-wide
  `clippy.toml` `disallowed-methods` lint is exempted here at the module
  level rather than at each of its ~30 call sites. The two `OsRng` sites
  (`impl Rng for ProdEnv`/`impl Rng for PreBindRng`) are separately
  `disallowed_types`-allowed at their own `impl` blocks, not folded into
  that same module-level allow — `OsRng` is a unit struct (trips
  `disallowed-types`, not `disallowed-methods`) and keeping the two allows
  apart means an accidental future `HashMap` elsewhere in this file would
  still trip the lint. Don't widen either allow's scope without checking
  whether the new code is actually more `ProdEnv`-sanctioned real I/O, or
  just convenient to exempt.
- `ProdEnv::shutdown()` aborts every task the env owns — its inbound-connection
  accept loop plus everything spawned through `Spawner::spawn` (so the env tracks
  spawned `AbortHandle`s). `animusd`'s `Node::shutdown` calls it on each of the
  node's three role envs to tear the node down and free its listener ports for a
  restart in the same runtime. Production-edge only; determinism is unaffected.
  **`abort()` only requests cancellation — it does not wait for the task (and
  the `TcpListener` it may own) to actually be dropped**, so a bare `shutdown`
  followed immediately by a same-address rebind can race this same process's
  own not-yet-unwound accept-loop task for the port; under `cargo test
  --workspace`-level CPU contention that race can lag long enough to flake a
  restart test even behind a generous retry bound (see the "abort() is a
  request, not a guarantee" entry in `docs/engineering-lessons.md`). Use
  **`ProdEnv::shutdown_and_wait()`** (async) instead when the caller needs the
  listener genuinely gone before proceeding — it aborts the same way, then
  polls `AbortHandle::is_finished()` (bounded) before returning.
  `animusd::Node::shutdown_graceful` uses the `Node`-level dual
  (`shutdown_and_wait`) for exactly this reason.
- **`Inner::tasks` is pruned, not append-only (the ProdEnv task-handle-leak
  fix)** — a `tokio::task::AbortHandle` pins its task's `Cell` in the tokio
  runtime for as long as the handle lives, so before this fix, nothing but
  `shutdown`/`shutdown_and_wait`'s own `mem::take` of the whole vec ever
  shrank `tasks`: a *finished* task's handle sat there forever. That was
  harmless while `spawn` was only ever called from long-lived per-node
  driver loops, but `Network::send_stream`'s issue #661 fix spawns one
  connect+write task per **outbound frame** — every heartbeat, every
  `AppendEntries` — so on a long-lived node under load this vec (and the
  task `Cell`s it pinned) grew without bound. heaptrack of a live
  `animusd --cluster-control 3 --cluster-data 5` cluster under bulk-seed +
  `PutItem` load found ~94 MB of a 254 MB RSS peak in exactly these
  leaked cells — the dominant contributor to the node's ~200 MB/min RSS
  growth. **Issue #1105 corrected the trigger**: the first fix swept only
  inside `spawn`, against a high-water mark from the live count at the
  *last sweep*, so after a burst a quiet node stranded up to ~2x the peak
  live count of finished handles forever. Pruning is now *completion*-driven:
  every spawned task owns a `CompletionGuard` (created outside the async
  block so a task aborted before its first poll still drops it; its `Drop`
  runs on completion, panic and abort) that bumps `Inner::finished_unswept`
  and calls `maybe_sweep`, which does `retain(|h| !h.is_finished())` once
  `finished_unswept >= max(TASK_PRUNE_FLOOR, tasks.len() - finished_unswept)`
  — bounded at every instant with no dependence on a later spawn, amortized
  O(1). **Deadlock rule**: the guard takes the `tasks` mutex from a task's
  drop and `tokio::spawn` may drop the future inline, so `spawn` must never
  hold `tasks` across `tokio::spawn` and nothing may drop an unfinished
  task's last handle under that lock. — `shutdown`/`shutdown_and_wait`'s own
  semantics are completely unchanged, since a pruned entry was already
  finished and had nothing left to abort or wait for. Also set as
  `Metric::SpawnedTaskHandlesTracked` (a level, ADR 0015) on every spawn.
  See `docs/lessons/code-patterns/` for the general shape of this bug:
  "register every spawned handle so shutdown can abort it" is itself an
  unbounded per-spawn leak the moment `spawn` sits on a per-message path,
  not just a per-driver-loop one. Regression:
  `spawn_prunes_finished_handles_and_stays_bounded`/
  `finished_handles_are_pruned_after_a_burst_with_no_further_spawns`/
  `panicked_and_aborted_tasks_are_pruned`/
  `shutdown_still_aborts_a_long_running_task_after_pruning` (`prod::tests`).
- **A panic inside a task spawned through `Spawner::spawn`/`EnvExt::
  spawn_task` is counted on the env it was spawned from (issue #939).**
  `spawn` only ever kept the task's `AbortHandle` (needed for `shutdown`),
  never its `JoinHandle` — so a background apply/driver task's panic (the
  issue's Run-6 case: `animus_cp_data::apply_and_compact`'s split-fork
  seal-marker `.expect(..)` firing on a real `wal group-commit sync
  failed`) used to be genuinely invisible: the default panic hook printed
  it to stderr and the task just stopped running, silently, while whatever
  test happened to be driving that env kept passing. `spawn` now wraps the
  future in `futures::FutureExt::catch_unwind` (needs `AssertUnwindSafe` —
  a `BoxFuture` has no static unwind-safety guarantee, and the wrapper
  never inspects the future's state after a caught panic); on a caught
  panic it bumps an atomic counter and remembers the first message *before*
  `std::panic::resume_unwind`ing the payload, so the default panic hook's
  own stderr print/backtrace and any real `JoinHandle` a caller does keep
  are completely unaffected — this only adds an observation point.
  **Exported (issue #1220):** a panic also bumps `Metric::SpawnedTaskPanics`
  (any task). A **consensus-loop** task is spawned with `Spawner::spawn_critical`
  / `EnvExt::spawn_critical_task` (default: plain `spawn`; `ProdEnv` and
  `EncryptedEnv` override it, and any new `Spawner` wrapper must forward it) and
  additionally bumps `Metric::ConsensusTaskPanics` and `ProdEnv::consensus_task_panics()`.
  Today's critical tasks: the control `drive` and `meta_apply_loop`, the CP-data
  per-group `drive` and `apply_loop`; add a new never-restarted consensus loop here
  too. `/admin/health` 503s on a nonzero `consensus_task_panics`.
  **`ProdEnv::spawned_task_panics()`/`first_spawned_task_panic()`** read
  that counter/message; `animusd::Node` sums/picks across its role envs.
  **An `abort()`ed (cancelled) task never counts**: cancellation drops the
  task's future without resuming its poll, so `catch_unwind` — which only
  ever wraps a *poll* — never runs for it; this must stay true or every
  routine `ProdEnv::shutdown()`/simulated-kill-node test would start
  failing a teardown check that watches this counter (verified directly,
  `spawn_aborted_task_never_counts_as_a_panic`). A process-global
  `std::panic::set_hook` was considered and rejected for the same
  attribution reason `docs/engineering-lessons.md`'s entry gives: tests run
  in parallel on shared worker threads, so a global hook cannot say *which*
  test's task panicked — counting on the env the task was spawned from is
  the one attribution this seam can make correctly. See
  `crates/animusd/tests/support::TaskPanicGuard` for the test-side teardown
  check built on this, and `crates/animusd/tests/task_panic_guard.rs` for
  the end-to-end proof.
- **Metrics are additive and determinism-safe (ADR 0015).** `Env::metrics()` has
  a **default** returning a shared no-op `MetricsHandle`, so the supertrait is
  unchanged and every `E: Env` impl compiles untouched.
  Recording is a relaxed atomic add — no wall clock (a timestamped metric takes
  `Clock::now`), no I/O, no `HashMap` (a snapshot uses `BTreeMap`). `ProdEnv`
  overrides `metrics()` with a recording sink, and (2026-10-02) so does
  `SimEnv`: one recording sink per (Simulator, node), created lazily, so a sim
  test can read `env.metrics()` deltas in isolation. Never assert on the
  process-wide no-op default (concurrent tests in one binary share it). A
  component can still be handed an explicit handle (e.g.
  `RaftNode::start_with_metrics`). The storage engine
  follows the same pattern: `LsmEngine::open`/`open_with` forward
  `env.metrics()`, and the additive `LsmEngine::open_with_metrics` threads a
  recording handle in for a sim test. (The deleted AP data plane's
  `DataClient::with_metrics`/`serve_*_with_metrics` variants followed it too —
  gone with `animus-data`, ADR 0019.)
- **`SegmentStore` (ADR 0043 §A7) is a seam like `Disk`/`Network`, but
  deliberately excluded from the `Env` supertrait itself (decision F5).**
  Every call site threads an explicit handle — the same way a
  `StorageEngine` handle is threaded rather than folded into `Env` — instead
  of gaining a `env.segment_store()`-shaped accessor. This keeps `Env`
  itself free of a dependency on the stream-shard subsystem, and lets a
  component's choice of store vary independently of its `Env` (a sim test
  pairs a `SimEnv` with `animus-sim`'s fault-injecting `SimSegmentStore`;
  production pairs `ProdEnv` with the cluster-replicated default). The
  trait is five methods — `put`/`get`/`delete`/`list`/`is_empty`, all
  `io::Result`, `#[async_trait]` like `Disk` — over an opaque string `id`
  (production ids are `{table}/{label}/{tablet}/{epoch}/{attempt-suffix}`,
  ADR 0043 §A3's ledger-named-object amendment — a per-*attempt* unique id,
  not the bare per-*shard* `{table}/{label}/{tablet}/{epoch}` prefix a
  reader/sweep resolves from the catalog row instead of recomputing). Its
  **consistency contract** (read-after-put, **write-once** — an
  identical-content re-put is a safe no-op, a differing-content re-put is a
  hard `Err` — `get` after `delete` is a defined `None` not an error,
  `list` is debug/sweep-only and never load-bearing for a read) is spelled
  out on the trait's own doc. **As-built amendment**: this used to say
  "idempotent overwrite, last-write-wins," with a documented
  "superset-slice rule" reader-side exception for a crash-retried `put`'s
  late arrival — that design let two independently-computed seal attempts
  for the same shard silently overwrite each other's bytes at the shared
  deterministic id, a real data-loss bug (see `animus_cp_data::segment`'s
  own module doc for the incident). Write-once, unique-per-attempt ids
  close it structurally: two attempts can no longer share a storage key at
  all.
- **`SegmentStore::is_empty(prefix)` (issue #861) is a cheap existence
  probe, distinct from `list`** — a **default** method (`self.list(prefix)
  .await?.is_empty()`), so every existing implementor keeps compiling
  unchanged, the same "additive default" shape `Env::metrics()`/
  `Env::merge_peer()` already establish. It exists because
  `verify_or_init_segment_store_marker`'s own "does anything else exist
  here" check (below) used to answer that yes/no question by calling
  `list("")` and discarding everything but `.is_empty()` — against
  `S3SegmentStore`, whose `list` drains every page (up to
  `LIST_PAGE_CAP`), that meant a full bucket enumeration on every node's
  startup just to decide whether to refuse. `S3SegmentStore::is_empty`
  overrides the default with a genuine one-request probe: one
  `ListObjectsV2` page, answered from whatever that first page contains
  regardless of `IsTruncated`/a continuation token — never the `list`
  method's own pagination loop. `EncryptedSegmentStore::is_empty` also
  overrides: it forwards to the inner store's own `is_empty` first (free
  when the inner store is genuinely empty, the common case this checks
  guards), and only falls back to a real, marker-filtered `list` when the
  inner store reports something present — since this wrapper's own `list`
  excludes `SEGMENT_STORE_MARKER_ID`, `is_empty` must agree that a store
  holding only the marker object still reads empty. In practice this
  fallback is never reached from `verify_or_init_segment_store_marker`
  itself, which always runs against the **unwrapped** inner store before
  `EncryptedSegmentStore` exists at all — see that function's own doc.
  `SimSegmentStore`/`FsSegmentStore` keep the plain default: an in-memory
  `BTreeMap` scan and a bounded local directory walk are already cheap
  enough that a second, specialized code path buys nothing.
- **`FsSegmentStore` (single directory) is `ProdEnv`'s `SegmentStore`
  sibling, opt-in** (`--segment-store=dir:...`, wired by a later PR) for dev
  use or a shared mount, and doubles as the default
  `ClusterSegmentStore`'s own per-node local building block (ADR 0043
  §A7b — a later PR; the default replicates across `K` nodes' own
  `FsSegmentStore`-backed directories). `put` reuses `ProdEnv`'s own private
  `ensure_parent`/`sync_dir` free functions and follows the identical
  temp-write + fsync + rename + directory-fsync discipline
  `ProdEnv::replace` uses for its atomic swaps — the same "POSIX doesn't
  persist a rename until its directory is fsynced" reasoning applies here.
  Ids contain `/` separators mapped to subdirectories (created on demand by
  `put`); `resolve` rejects an empty id, an absolute id, or one with a
  `..`/`.` leading component — `Path::components()` already lexically
  normalizes away a *non-leading* `.` (e.g. `"table/./epoch"` parses as just
  `["table", "epoch"]`, no traversal risk), so the guard only needs to catch
  `ParentDir`/`RootDir`/`Prefix`/a leading `CurDir`, not scan for a literal
  `".."` substring. `list` recurses the whole tree under `root` (unlike
  `Disk::list`, deliberately non-recursive over a flat per-node data dir)
  and filters out any `.tmp` sibling a crash mid-`put` could have
  orphaned, so a debug/sweep caller never mistakes a half-written temp file
  for a real segment.
- **`assert_segment_store_contract` (`test_support.rs`) is the one place the
  `SegmentStore` trait contract is pinned**, exercised against
  `FsSegmentStore` (this crate's own `#[tokio::test]`, real temp dir),
  `animus-sim`'s `SimSegmentStore` (a `#[test]` driven through the
  simulator), and `S3SegmentStore` (below, against a fake transport — no
  network). Every id it writes is scoped under `"contract-test/"` and
  cleaned up before returning, so it composes with a store a caller has
  already put other data into.
- **`S3SegmentStore<T: animus_s3::client::Transport, E: Clock + Rng>` (`s3_store.rs`, S-04
  PR 2, ADR 0059's 2026-09-06 amendment) is `FsSegmentStore`'s S3-backed
  sibling** — opt-in via `--segment-store`/`--backup-store
  s3://bucket[/prefix]?endpoint=...` (wired by `animusd`, a later PR at the
  time this crate's own PR 1 shipped, done as of PR 2). Generic over
  `T: Transport` (not concretely typed to `animus_s3::prod::
  HyperRustlsTransport`) so the identical store type is exercised against
  `animus_s3::fake::FakeS3` in this crate's own tests and the real
  transport in production — `animusd` is the only crate that ever
  constructs the concrete `S3SegmentStore<HyperRustlsTransport>` (the real
  process boundary; this crate never touches a real S3 socket itself).
  `S3SegmentStore::new(transport, S3Config, prefix, env)` builds a path-style,
  static-credential client; `from_client(S3Client, prefix, env)` (S-08 M1) takes
  a client built with `S3Client::with_provider`/`with_addressing` (non-static
  credentials, virtual-hosted). `is_retryable` treats `CredentialsExpired`/
  `Credentials`/`InvalidConfig` as non-retryable (the client already did its
  one forced-refresh retry).
  Gated behind the **`s3` feature** (S-08 M3; `prod` implies it), which
  pulls in `animus-s3` as an optional dependency (with none of *its* own
  `fake`/`prod` features — this crate needs only `animus_s3::client`'s
  `Transport`-generic pieces; the `fake`/`prod` features are dev-dependency-
  only, for this crate's own tests). `s3` needs no tokio and no `ProdEnv`, so
  a `SimEnv` test crate builds `S3SegmentStore<FaultyTransport<FakeS3>,
  SimEnv>` (`animus-test`'s `s3_fault_corpus`); `cargo check -p animus-env
  --no-default-features --features s3` must stay green. Production passes
  its `ProdEnv` (`animusd`), tools/tests without a node pass
  `prod::ProdClockRng`. **Object layout**: `[prefix/]{id}`
  verbatim, no escaping — every character a production id can legally
  contain is already a literal-safe S3 key byte, and `animus_s3::client::
  S3Client` percent-encodes the wire/signing forms independently and
  exactly once already (see that crate's own "Encode exactly once" doc).
  **Write-once**, matching `FsSegmentStore::put`'s own shape: a `HEAD`,
  bounded ranged-`GET` compare, then `PUT` (real S3 has no built-in "put
  only if absent" this client sends; see the HEAD+ranged note below) — an
  identical-content re-put is a safe no-op skipping the network `PUT`; a differing-content re-put is a hard `Err`
  leaving the stored bytes untouched. **Retry (S-08 M3)**: one `retry_op` helper wraps every request.
  `RetryPolicy` (`with_retry_policy`; default 5 retries, base 100 ms, cap
  5 s): the sleep before retry `n` is drawn uniformly from `[0, min(cap,
  base * 2^n)]` via `env.gen_below` and slept with `env.sleep` (full
  jitter); the SigV4 timestamp / credential-provider `now` is
  `env.wall_now()` per attempt. Retried: transport errors (incl.
  `TransportError::Timeout`), 5xx, 429, 408, `SlowDown`/`RequestTimeout`;
  never other 4xx or `NotFound`. No lint allow in `s3_store.rs` any more —
  the module is `Env`-seam clean (the previous "not `Env`-generic" design
  could not be seed-tested). A lost `Complete` ack is resolved by an object
  HEAD+compare when the retry sees `NoSuchUpload`. **Multipart (S-08 M2)**: a `put` larger than `MultipartConfig::threshold`
  (default 64 MiB; parts 16 MiB, min 5 MiB, at most 10,000 parts — the part
  size grows to fit) is a multipart upload, each request through the same
  `retry_op` bounded-retry helper; a finally-failed part/complete aborts the
  upload best-effort and returns the error. Transport-only: ids/keys/bytes
  are identical to a single PUT, so no durable format changes (ADR 0073).
  Set via `S3SegmentStore::with_multipart` (builder, not an `S3Config`
  field); `MultipartConfig::new` enforces the 5 MiB minimum,
  `new_unchecked` (doc-hidden) is for `FakeS3` with a lowered minimum.
  **The write-once check is now `HEAD` + bounded ranged compares** (size
  mismatch = violation without any GET), never a whole-object download;
  `get` stays whole-object. Abandoned uploads need a bucket lifecycle rule
  `AbortIncompleteMultipartUpload`.
  `list` paginates via `ListObjectsV2`'s own continuation
  token, capped at `LIST_PAGE_CAP` (10,000 pages) as a safety backstop
  against a misbehaving endpoint, never truncating silently within that
  bound. See `crates/animusd/CLAUDE.md`'s own S-04 entry for the `s3:` URI
  shape, credential sourcing, and the insecure-HTTP gate `animusd`'s
  `main.rs` enforces before this store is ever constructed.
- **`Disk::link(src, dst)` (ADR 0058 rung 2) is a hard link, not a copy** —
  added specifically for `animus-storage`'s `LsmEngine::clone_to`, which
  needs to share an immutable SSTable file between a source engine and a
  freshly cloned one without paying a byte copy. `dst` becomes an
  independent directory entry over `src`'s current durable bytes; a later
  `remove` of either name never affects the other (real hard-link
  semantics — the underlying bytes persist until every name referencing
  them is gone). **Overwrites `dst` if it already exists** (like `replace`,
  but backed by a link) so a caller can safely relink the same `(src, dst)`
  pair on retry after a crash — this is what makes `clone_to` idempotent to
  retry. Durable on return, same as `append`/`replace`'s "namespace changes
  are fsynced" rule — no follow-up `sync` needed. `ProdEnv` implements it
  with `std::fs::hard_link` (removing any stale `dst` first, since
  `hard_link` itself errors `AlreadyExists` rather than replacing) plus the
  usual containing-directory fsync. `SimEnv` has no inode/directory model,
  so it models a link as a snapshot copy of `src`'s current `FileState` into
  `dst`'s own independent map slot — behaviorally indistinguishable from a
  real hard link for this trait's sanctioned use (an already-fully-synced,
  never-mutated-in-place file), and it participates in the disk fault model
  exactly like `append`/`sync`/`read`/`read_at`/`replace` (an injected error
  makes no state change). Only three `Disk` implementors exist
  (`ProdEnv`, `SimEnv`, and `animus-storage`'s `lsm_group_commit.rs` test
  double `CrashEnv`, which just delegates) — grep `impl Disk for` before
  assuming there might be more to update if this trait grows again.
- **`Disk::list` is per-env and non-recursive** (ADR 0024): it enumerates only
  the files this handle's own `Disk` methods could open — production reads the
  env's data dir without descending into any nested subdirectory. It exists so
  a teardown path (drop-table GC) can find every file of a prefix-named
  component; deletion stays on the seam (`remove`), so teardown is
  sim-testable.

- **Multiplexed `(node, stream)` addressing (ADR 0026).** `Network` gained a
  second addressing axis so a node can host more than one protocol instance
  without minting a whole new `NodeId`: `send_stream`/`recv_stream` are the
  primitive methods every implementor provides; `send`/`recv` are **default**
  methods over `PRIMARY_STREAM` (`= 0`), so every call site that predates this
  axis — which is nearly everything — needs no change and behaves identically.
  `SimEnv` re-keys its inbox `BTreeMap` from `NodeId` to `(NodeId, u64)` (no new
  RNG draw or timeline event, so determinism is unaffected). `ProdEnv` demuxes
  by a `Demux` (`BTreeMap<u64, VecDeque<Envelope>>` + per-stream `Waker`s)
  behind one `Arc<StdMutex<_>>` per env, fed by a background pump task that
  drains the accept loop's raw frames (now `[from][stream][len][payload]`,
  the `stream` field ADR 0026 added) and routes each into its stream's queue,
  waking a parked `recv_stream(stream)`. The staged plan in the ADR completed:
  the per-tablet CP Raft groups (`animus-cp-data`) migrated onto streams
  (Stage B), which is what made `Coresident`/the sibling pool vestigial —
  and, ADR 0040 PR5, deleted outright.
  This is the same "additive default over a well-known constant" shape the
  metrics seam (`Env::metrics()`) uses — extend the trait so nothing existing
  has to change, not by widening every implementor's required surface.

- **`Demux` inbox observability (ADR 0026 inbox-growth investigation,
  measure-first PR, `animusd` issue: unbounded per-stream growth under
  sustained splitting).** `Demux` gained a `stream_meta: BTreeMap<u64,
  StreamMeta>` alongside its pre-existing `queues`/`wakers` — per-stream
  queued-byte count, whether a receiver has ever polled/is currently
  parked, and the `Instant` of the last successful pop — maintained
  incrementally on the exact same push (`spawn_pump`) and pop
  (`RecvStream::poll`) sites, O(1) per frame, never a scan of `queues`
  itself. `ProdEnv::inbox_stats(top_n)` (`InboxStats`/`StreamInboxStats`,
  both `#[cfg(feature = "prod")]`-exported) is the point-in-time snapshot:
  total queued frames/bytes plus the `top_n` largest streams by bytes.
  `Env::refresh_inbox_metrics()` (additive default, no-op — the identical
  `metrics()`/`merge_peer()` shape) recomputes `Metric::
  DemuxQueuedFrames`/`Metric::DemuxQueuedBytes` (two new **level** gauges,
  ADR 0015) from that snapshot; `ProdEnv` overrides it, called from
  `ClientCtx::metrics_text`/`metrics_json` (`animusd`) right before each
  snapshot rather than on any hot path. `animusd`'s `GET /admin/debug/
  inboxes` (`AdminHost::debug_inboxes_view`, default body `{"available":
  false}` for a generic/`SimEnv` host) surfaces the top-N view, decoding a
  stream id as far as `Metadata` allows (`0` = `PRIMARY_STREAM`; the two
  other reserved ids, `animus_cp_data::heartbeat_batch::
  HEARTBEAT_BATCH_STREAM`/`animus_cp_data::backup::BACKUP_SEGMENT_STREAM`;
  else a `TabletId`, named/stated with its table+state if still in the
  tablet map, flagged "not in this node's current tablet map" if not).
  **This PR is measure-only — teardown and a cap are later PRs** (see
  `docs/lessons/code-patterns/2026-09-28-an-unbounded-per-stream-queue-is-
  invisible-until-it-has-its-own-observability.md` for what the live
  measurement found: the growth is a mix of small per-split teardown-
  timing residue and much larger bursts addressed to a peer whose own
  consumer never started at all, not one single mechanism).

- **Stream teardown — `Network::close_stream` (ADR 0026, 2026-09-28
  amendment — the first of the two follow-up PRs the measure-only entry
  above named).** A required `Network` method (`ProdEnv`/`SimEnv`/every
  test-double `Network` implementor), fixing the "small per-split
  teardown-timing residue" half of the live measurement above (the other
  half — a stream whose consumer never starts polling at all — is a
  separate cap, a later PR). `close_stream(stream)`: drops the stream's
  queued frames, its parked receiver's waker, and its bookkeeping
  (`ProdEnv`'s `StreamMeta` entry), and marks it **closed** in a new
  `Demux::closed`/`SimState::closed_streams` set. While closed, an
  arriving frame is discarded and counted
  (`Metric::DemuxFramesDroppedClosed`, ProdEnv; `SimEnv` traces it as
  `TraceEvent::Drop { reason: "stream-closed", .. }`) rather than queued —
  this is the actual fix. `recv_stream(stream)` unconditionally clears the
  closed mark before ever awaiting, on every call — **reopening** a closed
  stream, required because a node can be dropped from a tablet's replica
  set and later re-added, reusing the same stream id (`= tablet_id`). A
  stream that was **never** closed is completely untouched by any of
  this — it keeps the pre-existing buffer-before-first-`recv` behavior,
  which is load-bearing (`animus-cp-data/CLAUDE.md`'s "Deterministic first
  leader" split-fork mechanism depends on exactly this for a freshly-
  materialized child's very first `PreVote`) — "not yet opened" and
  "closed" are deliberately two distinct states, never conflated.
  Tombstones are bounded by tablets-ever-hosted-and-torn-down, never by
  traffic, and a restarted process starts with none (`Simulator::crash`/
  `stop` clear `closed_streams` for the restarting node alongside
  `inboxes`/`recv_wakers`, mirroring issue #841's existing node-prefix-scan
  discipline — a fresh `ProdEnv` process needs no equivalent clear, since
  `Demux` is that process's own in-memory state to begin with). Closing
  `PRIMARY_STREAM` (or any other reserved stream constant) is
  `debug_assert`ed against, never silently accepted. Caller contract: only
  close a stream whose consumer is confirmed stopped — closing one a task
  might still be `recv_stream`-ing would have that same call's own
  unconditional reopen silently undo the close. `animus-cp-data`'s
  `host::Reconciler::teardown` is the one production caller, gated on
  `RaftKvNode::is_stopped()` — see that crate's own CLAUDE.md entry. See
  ADR 0026's 2026-09-28 amendment for the full design record (including
  why an explicit close was chosen over inferring "abandoned" from a
  liveness heuristic) and
  `docs/lessons/code-patterns/2026-09-28-an-unread-per-key-inbox-needs-a-
  consumer-lifecycle-teardown-not-just-a-bound.md` for the generalized
  lesson.

- **Per-stream inbox cap — `InboxCap` (ADR 0026, 2026-09-28 amendment,
  second follow-up PR).** `close_stream` above fixes the retired-tablet-
  residue half of the live measurement that motivated both amendments; it
  does nothing for the other, larger-magnitude half: a stream whose
  consumer never started polling at all (a leader replicating to a node
  before its own reconciler ever calls `start_hosted`, then a rebalance
  reassigning the replica away before it does — nothing ever locally
  recognizes this tablet as "this node's business", so `teardown` never
  runs and `close_stream` is never called). `InboxCap { max_bytes,
  max_frames }` (this crate's `lib.rs`, unconditional — no `prod` feature
  needed, since `SimEnv` uses it too) bounds every stream independently:
  once either bound is exceeded, the **oldest** still-queued frame is
  dropped to make room for the newest one. Defaults —
  `DEFAULT_INBOX_STREAM_BYTE_CAP` (8 MiB) / `DEFAULT_INBOX_STREAM_FRAME_CAP`
  (4096) — are derived, not guessed: see those two constants' own doc
  comments for the full math (`SNAPSHOT_CHUNK_BYTES`/
  `MAX_APPEND_ENTRIES_BATCH`/`MAX_ITEM_SIZE_BYTES` bounding the largest
  legitimate single frame, the live measurement bounding legitimate
  backlog) and `docs/adr/0026-multiplexed-node-stream-addressing.md`'s
  "Per-stream inbox cap" amendment for the consumer-classification table
  proving every consumer here tolerates a dropped frame (Raft resends; a
  request/response class times out and retries) and for why a **global**
  (total-across-streams) cap was judged unnecessary on top of this one.
  **`ProdEnv`**: `Demux` gained a `cap: InboxCap` field (default via
  `InboxCap::default`), enforced by `spawn_pump`'s own `enforce_inbox_cap`
  helper on every push, incrementing the new append-only
  `Metric::DemuxFramesDroppedOverflow` counter per evicted frame;
  `ProdEnv::set_inbox_cap`/`inbox_cap` are the runtime setter/getter (no
  change to `bind`'s signature — mirrors `merge_peer`'s own "plain method,
  not a constructor parameter" shape) so a test can shrink the cap to
  provoke overflow deterministically at a small scale. **`SimEnv`**: a
  parallel `inbox_bytes: BTreeMap<(NodeId, u64), usize>` (the `stream_meta.
  bytes` twin) plus a single global `inbox_cap: InboxCap` field on
  `SimState`, enforced by a new `SimState::enforce_inbox_cap` method called
  right after `fire_event`'s `Deliver` arm pushes a frame; `Simulator::
  set_inbox_cap`/`inbox_cap` are the equivalent setter/getter (one value
  for the whole simulated world, mirroring `set_net_config`/
  `set_disk_config`'s own global-default shape, not a per-node override).
  An eviction is traced as `TraceEvent::Drop { reason: "inbox-overflow",
  .. }` — the same shape a crashed-node/partitioned-link/closed-stream drop
  already uses — and draws no RNG and schedules no timeline event, so the
  byte-identical-trace guarantee is unaffected; `crash`/`stop` clear a
  restarting node's `inbox_bytes` entries alongside `inboxes`/
  `recv_wakers` (the same node-prefix-scan discipline, issue #841).
  **`is_reserved_stream(stream)` (this crate's `lib.rs`) exempts
  `PRIMARY_STREAM` and a small reserved block of ids just below `u64::MAX`
  from enforcement entirely** — `enforce_inbox_cap` (both `ProdEnv` and
  `SimEnv`) returns immediately for them, before touching any queue. This
  was found necessary, not merely a nice-to-have: an earlier version of
  this PR capped every stream uniformly, and `cargo test --workspace`
  caught a real regression in `animusd`'s `sim_cluster_dynamo_page_size_
  cap` suite — `forward_to_tablet_leader`'s multi-hop leader-chase
  (`animusd::forwarding`) re-sends a whole forwarded `ClientRequest` (up
  to DynamoDB's own largest single-call payload) on every hop over
  `RELAY_STREAM`/the intra wire, and a still-relevant reply from an
  earlier hop was being evicted by the cap before the chase's own retry
  budget ran out, producing a real, client-visible `ServiceUnavailable`.
  Every exempt stream's own consumer is bound to the *node's* lifetime
  (starts at bind, runs forever), unlike a tablet's own stream, whose
  consumer is conditional on a reconciler tick hosting that specific
  tablet — the only class with the "never started" liveness gap this cap
  exists to bound in the first place; only ordinary per-tablet streams are
  actually capped. See `docs/adr/0026-multiplexed-node-stream-
  addressing.md`'s "Per-stream inbox cap" amendment for the full
  consumer-classification table and the regression's own account.
  **No `animusd` flag** — both defaults are generous enough for every
  production shape this codebase drives today (the whole point of deriving
  them from real frame-size/backlog measurements rather than picking a
  round number), and a config knob for a value nobody needs to tune yet is
  a surface to maintain for no benefit; revisit if an operator ever
  legitimately needs a different cap. Tests: `prod::tests::
  inbox_cap_drops_oldest_frames_past_the_cap_and_counts_them` (this crate,
  real loopback sockets) and `animus-sim`'s `tests/inbox_cap.rs` cover the
  mechanism directly; `animus-cp-data`'s `tests/
  inbox_overflow_tolerance.rs` is the seed-reproducible, fault-injecting
  end-to-end proof that a live 3-node Raft group tolerates the loss the cap
  introduces and still converges and serves a linearizable read afterward
  (deliberately over an explicit non-reserved stream id via `start_hosted`,
  not `PRIMARY_STREAM`, since the latter is now cap-exempt).

- **TLS on the intra-node wire (ADR 0064, S-01 step 1) — `tls.rs`, config-gated,
  default off, byte-for-byte unchanged when unconfigured.** `TlsConfig
  {cert_path, key_path, ca_path: Option<PathBuf>}` names three PEM files —
  file-based like `--dynamo-auth`, no inline PEM in config/CLI. `TlsConfig::
  load()` reads them once and builds `TlsMaterial{acceptor, connector}` —
  today, **always mutual TLS**: a `ServerConfig` requiring and verifying a
  peer's client cert against `ca_path`, and a `ClientConfig` presenting this
  node's own cert and verifying the peer's against the same CA. `ca_path` is
  `Option` only because a future server-only mode (the client/admin/console
  ports, commit 2) has no peer cert to verify; `load()` errors if it's
  `None` today, since the internal wire has no server-only mode. Crypto
  provider is pinned to `ring` (`rustls::crypto::ring::default_provider()`)
  — the same provider already in the graph via `kube`'s `rustls-tls`
  feature, so the workspace carries one crypto backend, not two.
  - **`MaybeTlsStream { Plain(TcpStream), Tls(Box<tokio_rustls::
    TlsStream<TcpStream>>) }`** is the transport wrapper every accept/dial
    path in `prod.rs` moves through, implementing `AsyncRead + AsyncWrite`
    by delegating to whichever variant is live. `tokio_rustls::TlsStream<T>`
    already unifies the client- and server-initiated cases, so this enum
    needs no third variant. Boxed only on the `Tls` arm (a plain `TcpStream`
    needs no heap allocation at all); chosen over a `Box<dyn ..>` for the
    whole enum because this sits on the hot path every frame — every Raft
    heartbeat included — moves through, and over a Cargo feature because a
    feature would bifurcate this crate's own build for what is a runtime
    config choice, not a compile-time one. Lives in `animus-env` (not
    `prod.rs`'s own concern folded away) specifically so `animusd` can reuse
    it verbatim for its own client/intra/admin/console listeners in commit 2.
  - **`ProdEnv::bind` is untouched — it now just calls the new, general
    `ProdEnv::bind_with_tls(node_id, listen, data_dir, tls: Option<
    TlsConfig>)` with `None`.** Every one of this workspace's ~25+ existing
    `ProdEnv::bind` call sites (across `animusd`, `animus-control`,
    `animus-cp-data`, `animus-storage`) keeps compiling and behaving
    identically with zero changes — only a caller that actually wants TLS
    reaches for `bind_with_tls` instead. `Inner` gained one field
    (`tls: Option<TlsMaterial>`, shared across the env's clones) and the
    pooled-connection map's value type changed from `Option<TcpStream>` to
    `Option<MaybeTlsStream>` — an internal representation change, invisible
    at every call site.
  - **Accept-side**: `spawn_accept` takes `Option<TlsMaterial>`; when set,
    every accepted socket runs through `TlsMaterial::acceptor.accept(..)`
    before a single frame is read. **A failed handshake — a plain-TCP dial
    into a TLS listener, or a peer presenting a cert from a different CA —
    is logged at `warn` with the peer's address and the connection is
    simply dropped**, handled exactly like a failed `accept()` itself (see
    `spawn_accept`'s own doc on why a failed accept never stops the loop):
    no panic, and the listener keeps serving every other genuine peer.
  - **Dial-side**: `connect_maybe_tls` (replacing the bare `connect_nodelay`
    at the top of the pooled-send path) runs the outbound handshake through
    `TlsMaterial::connector` when configured, presenting this node's cert
    and verifying the peer's. A handshake failure surfaces as a plain
    `io::Error` — `send_frame_pooled`'s existing reconnect-once-then-
    surface path handles it with zero special-casing, the same as any other
    dial failure.
  - **Certificate SAN requirement**: a node's cert must carry a Subject
    Alternative Name for every string a peer might dial it by — its bind
    address's IP, and, if registered by hostname (a Kubernetes pod's stable
    DNS name, ADR 0060's advertise/dial split), that DNS name too.
    `server_name_for(addr)` derives the `ServerName` the handshake verifies
    against from exactly the string `ProdEnv`'s peer book holds (a numeric
    address becomes `ServerName::IpAddress`, anything else a DNS name) — a
    cert missing the SAN the caller actually dials by fails the handshake,
    a deployment/cert-issuance concern this module's doc records rather
    than papering over.
  - **The test PKI helper** (`prod::tests::test_pki`/`write_test_pki`) —
    `rcgen` (dev-dependency only, never shipped) generates a self-signed CA
    plus one leaf cert per name, each leaf's SAN/CN set to that exact
    string (e.g. `"127.0.0.1"`, matching what `server_name_for` derives
    from a loopback dial address on any port); `write_test_pki` writes the
    PEMs to real files under a temp dir and returns one `TlsConfig` per
    leaf, so the tests exercise the real file-path `load()` path, not
    in-memory PEM strings. **`#[cfg(test)]`-private to this crate** — a
    downstream crate needing the same shape (`animusd`'s own
    `tests/support/mod.rs::tls_pki`, ADR 0064 commit 2) writes a small
    independent copy rather than reusing this one across the crate
    boundary.

- **Server-only TLS + a second `TlsMaterial` acceptor (ADR 0064 commit 2)**
  — `TlsMaterial` now carries `server_acceptor: tokio_rustls::TlsAcceptor`
  alongside the original `acceptor` (still mutual) and `connector`:
  `TlsConfig::load()` builds both `ServerConfig`s from the identical
  cert/key (`with_client_cert_verifier` for `acceptor`, `with_no_client_
  auth()` for `server_acceptor`), so `animusd`'s client/dynamo/admin/
  console listeners (server-only TLS, ADR 0064 Decision 2) get an acceptor
  from the same one `TlsConfig::load()` call the internal wire's mutual
  mode already made — no second PEM read/parse for the server-only side.
  `ca_path` stays required unconditionally in `load()` even though a
  server-only port never reads it: a node's internal wire is always
  mutual the moment TLS is configured at all, so there is no legitimate
  case where a `TlsConfig` exists with nothing to verify peers against.
  Tested directly here: `prod::tests::
  server_only_acceptor_accepts_a_client_with_no_certificate` (a raw
  loopback listener/dial, not a `ProdEnv` — proves the acceptor itself
  imposes no client-cert requirement, independent of who ends up using
  it).
- **`server_name_for` is now `pub`, not `pub(crate)`** (ADR 0064 commit
  2) — `animusd`'s own relay dialers (the intra `ClientRequest` port,
  mutual TLS just like the internal wire) need the identical `ServerName`
  derivation from the identical peer-book string, so it's shared via
  `animus_env::tls::server_name_for` rather than duplicated.

## Tests

The seam is exercised end-to-end through `animus-sim` (`cargo test -p
animus-sim`). One `ProdEnv` unit test (`prod::tests`, real temp dir) asserts a
nested `"sub/dir/file"` `append`+`sync`+`read` round-trips — i.e. the disk
creates parent directories. `cargo test -p animus-env` runs the
feature-independent tests (`lib.rs`/`metrics.rs`); `prod::tests` only exists
(and only runs) with the `prod` feature on — `cargo test -p animus-env
--features prod` (or `--all-features`, which the workspace gate already
runs). `metrics.rs::tests`
cover incr/snapshot round-trips, that clones share one sink, and that the text
export is stable + ordered. `lib.rs::tests` (ADR 0040 PR4) covers
`NodeId::mint`/`base64url_nopad`: known base64url test vectors, no padding/
non-url-safe characters ever emitted, a minted id is always exactly 22 chars
and independently passes `NodeId::propose`'s own charset check, minting is a
pure function of the `Rng` draws (same scripted draws in ⇒ same id out), and
2000 draws off a plain incrementing-fallback scripted `Rng` never collide —
via a hand-rolled `ScriptedRng` test double (atomics, not `Cell`, since `Rng`
requires `Send + Sync` even for a single-threaded test double — see
`docs/engineering-lessons.md` if this surprises you). `prod::tests` also
covers `FsSegmentStore` (ADR 0043 §A7): the shared contract via
`assert_segment_store_contract`; a nested (`{table}/{label}/{tablet}/{epoch}`-
shaped) id creates its intervening subdirectories and leaves no stray `.tmp`
sibling behind; a path-traversal/absolute/empty id is rejected by every
method (`put`/`get`/`delete`), never resolved outside `root`; and `list`
recurses every nested level, filters by prefix, and hides a crash-orphaned
`.tmp` file from the result.

**TLS (ADR 0064)**, also `prod::tests`, also real loopback sockets, no
mocking of `rustls` itself: `tls_bound_pair_frames_flow_both_ways` (a real
mutual-TLS handshake, frames flow both ways); `tls_peer_from_different_ca_
is_refused` (two independent CAs — a peer never sees a frame from a sender
whose cert its own `ClientConfig` doesn't trust, and neither side panics);
`tls_listener_rejects_plain_dial_and_keeps_serving_tls_peers` (a raw,
non-TLS `TcpStream` dial into a TLS listener fails the handshake cleanly,
and the listener keeps serving genuine TLS peers right after); and
`tls_send_reconnects_after_peer_restart` (the TLS counterpart to
`send_reconnects_after_peer_restart` — a torn-down-and-rebound peer's new
TLS material is picked up by the pooled sender's reconnect-once path).
`tls::tests` covers `server_name_for`'s IP-vs-DNS-name derivation
directly. Every plain-TCP test above this section is unmodified by ADR
0064 and stays green under the same `cargo test -p animus-env --features
prod` run.

**Commit 2** adds one more: `prod::tests::
server_only_acceptor_accepts_a_client_with_no_certificate` — a raw
loopback listener/dial (no `ProdEnv`) proving `TlsMaterial::
server_acceptor` imposes no client-cert requirement, unlike `acceptor`
(mutual) on the exact same cert/key. `animusd`'s own `tests/tls_e2e.rs` is
the real end-to-end regression net for this acceptor actually serving the
client/dynamo/admin/console ports — see that crate's `CLAUDE.md`.

**S-08 M3**: the seed-driven retry/backoff/credential-refresh tests live in
`animus-test`'s `s3_fault_corpus` (over `SimEnv`); `s3_store::tests` use a
no-op-sleep `TestEnv` and need `prod` only for `#[tokio::test]`. CI's
`s3-real-endpoint` job runs the `prod`-gated tests against RustFS.

**S-04 PR 2** adds `s3_store::tests` (also `prod`-feature-gated, also part
of the same `cargo test -p animus-env --all-features` run): the load-bearing
`contract_holds_against_the_fake_transport`/`contract_holds_with_a_
configured_prefix` (`assert_segment_store_contract` against
`S3SegmentStore<animus_s3::fake::FakeS3>` — no network at all) and
`list_paginates_across_more_than_one_page` (a `FakeS3::with_page_size(2)`
five-object list, proving this store's own `list` loop follows
`next_continuation_token` rather than truncating at the first page). **Issue
#861**: `is_empty_probes_one_page_against_a_multi_page_listing`/
`is_empty_probes_one_page_against_an_empty_store` — a `CountingTransport`
wrapper (this module's own test-only `Transport` decorator, counting
`list-type=2` requests) proves `S3SegmentStore::is_empty` issues **exactly
one** `ListObjectsV2` request and answers correctly, against both a
multi-page-if-fully-listed bucket and a fresh one — the direct regression
for the full-listing bug `verify_or_init_segment_store_marker` used to hit.
`tests/s3_segment_store_minio.rs` is the opt-in real-endpoint counterpart,
mirroring `animus-s3`'s own `tests/minio_real_endpoint.rs` down to the exact
`ANIMUS_S3_TEST_ENDPOINT`/`_BUCKET`/`_ACCESS_KEY_ID`/`_SECRET_ACCESS_KEY`
environment variables — unset, it prints a skip line and does nothing (never
`#[ignore]`d), so this crate's own gates stay green with no S3 infrastructure;
`ANIMUS_S3_REQUIRE_ENDPOINT=1` (set by CI's `s3-real-endpoint` job, RustFS)
turns that skip into a failure. The `*_minio*` file names are historical.

**S-03 PR 2** adds `EncryptedSegmentStore` coverage in three places, all
part of the same `cargo test -p animus-env --all-features` run:
`prod::tests::encrypted_fs_segment_store_satisfies_the_contract`
(`assert_segment_store_contract` against
`EncryptedSegmentStore<FsSegmentStore, DiskSaltRng>` over a real temp
directory) and `encrypted_fs_segment_store_marker_mismatch_and_ciphertext_
on_disk` (all three loud-refusal directions plus a raw-file grep proving
the plaintext value never appears on disk); `s3_store::tests::
contract_holds_through_the_encrypted_wrapper` (the identical contract
against `EncryptedSegmentStore<S3SegmentStore<FakeS3>, CounterRng>` — a
small deterministic test-only `Rng`, not `OsRng`, since this file has no
`SimEnv`/seed-reproducibility concern of its own) and `wrong_key_is_
refused_and_ciphertext_never_hits_the_bucket`. The `SimEnv`-driven
counterpart — `EncryptedSegmentStore<SimSegmentStore, SimEnv>` — lives in
`animus-sim/src/segment_store.rs`'s own test module (see that crate's
`CLAUDE.md`), and the fault-injection corpus lives in `animus-test/tests/
segment_store_encrypted_fault_corpus.rs` (depth knob
`ANIMUS_SEGMENT_STORE_ENCRYPTED_SEEDS`). `test_support::
assert_segment_store_contract` (run against every implementor above) also
asserts `is_empty` agrees with `list(prefix).is_empty()` at three points —
non-empty, a disjoint never-written prefix, and after full cleanup — so
every implementor's `is_empty` (default or overridden) is pinned by the one
shared contract, not hand-copied per impl. `animus-sim/src/
segment_store.rs::tests::
marker_absent_key_given_branch_unchanged_by_the_is_empty_switch` (issue
#861) is the dedicated regression for `verify_or_init_segment_store_
marker`'s own switch to `is_empty`: the marker-absent/key-given branch
still refuses with the identical text over a populated store and still
initializes the marker over a fresh one.

**`send_stream` ordering after #666.** Each send is its own bounded task,
so two back-to-back sends to the same destination may reach the pooled
connection in either order. That is within the `Network` contract (it may
delay, reorder, or drop) and Raft/snapshot chunking tolerates it; a
measured attribution (issue #670) found no convergence regression from it.
If a real ordering dependency ever surfaces, the fix idiom is a
per-destination bounded queue drained by one task per destination, which
keeps the head-of-line isolation without giving up FIFO on a connection.

**Network handshake preamble wired into `ProdEnv` (ADR 0073 Phase 0,
workstream D, layer 2)**, also `prod::tests`, also real loopback sockets:
`accept_refuses_mismatched_version_and_keeps_serving` (a raw dialer sends
a right-magic/wrong-version preamble; asserts the acceptor still writes
its own preamble first, then closes the connection — the raw peer's next
read is a clean EOF — counts the refusal, and keeps serving a genuine peer
right after) and `accept_refuses_bad_magic_pre_baseline_frame_and_keeps_
serving` (the pre-baseline case: a raw dialer that never sends this
preamble at all, just a plausible raw frame-length prefix — same
assertions). `dial_refused_by_mismatched_fake_acceptor_is_never_cached`
covers the dial side: a raw fake "acceptor" replies to every accepted
connection with a wrong-version preamble; two `ProdEnv::send`s each
re-dial and re-refuse (the counter reaches 2, and the fake acceptor
itself sees 2 separate connections) rather than caching anything after
the first failure. All three read `Metric::NetworkHandshakeRefused`
straight off the real `ProdEnv`'s own `Env::metrics()` handle.

## Gotcha: `read_frames` length caps (security)

`read_frames` (internal `Network` wire) reads peer-declared `u32` lengths
and must reject them *before* allocating: sender id `MAX_FROM_LEN` (1 KiB),
payload `MAX_FRAME_PAYLOAD_LEN` (64 MiB, equal to `animus_node::MAX_FRAME_LEN`,
duplicated because `animus-node` depends on this crate). Over-cap closes the
connection with an `InvalidData` error and a `warn` log (no metric). `read_frames`
is generic over `AsyncRead` so tests drive it over a `tokio::io::duplex`
(`read_frames_rejects_oversized_*`). The wire format is unchanged. See
`docs/lessons/code-patterns/2026-10-04-a-peer-supplied-length-prefix-needs-a-cap-before-the-allocation.md`.

## Gotcha: `/etc/hosts` is process-global in tests (#1107)

`HostsEntryGuard` (prod.rs tests) rewrites `/etc/hosts` non-atomically. Any
test that dials a hostname (e.g. `localhost:PORT`) must hold
`hosts_resolution_lock()` across the dial, or a torn read drops the
fire-and-forget frame. See `docs/lessons/testing/2026-09-29-tests-that-rewrite-etc-hosts-*`.

## Staged replace (issue #1116)

`Disk` has a split `replace`: `stage_replace` (write + fsync `{file}.tmp`),
`stage_extend` (append + fsync to it), `commit_staged` (rename + directory
fsync), `discard_staged`. They exist so a caller that serializes a file's
writers behind a lock (the cp-data WAL) can run the slow fsync unlocked and
hold the lock only for the swap. Trait defaults are correct for any `Disk`
(built from `remove`/`append`/`sync`/`read`/`replace`); `ProdEnv`'s plain disk
and `SimEnv` override them natively. `EncryptedDisk` deliberately uses the
defaults (its per-file frame index makes a native rename-based swap
non-trivial), so under `--encryption-key` the swap re-reads and `replace`s.

## Fuzzing (roadmap R-01 (c))

The `ADE1` encryption envelope and the handshake preamble/extension parsers are the `encryption_envelope` and `net_frames` fuzz targets; the private envelope scan/open is exposed through the off-by-default `fuzzing` feature (`encrypted::fuzzing`). See `fuzz/README.md` (stable smoke: `cd fuzz && cargo test --release --test smoke`).

**Adding a `Metric` (R-01 (f)):** append the variant, its `ALL` row and its
`name()` arm, then update every doc/alert that should reference it; the
`animusd` test `sim_cluster_admin::metric_references_exist_in_exposition`
fails if any name in `docs/`, `website/` or `deploy/observability/` is not in
the live exposition. Exported names are unprefixed (no `animus_`).

- **Overload counters (R-01 (d))**: `Metric::OverloadShed{ConnCap,Admission,AdminConnCap,PeerConnCap}` (`overload_shed_*`), appended after `CpGroupsRefusedAsVoter`, recorded by `animusd::overload` users. Known issue: `prod.rs::read_frames` allocates `vec![0; len]` from a peer-supplied `u32` with no cap (see `docs/resource-bounds.md` section 4).

## `is_storage_full` and `Metric::OverloadStorageFull` (R-01 (d), issue #1185)

`animus_env::is_storage_full(&io::Error)` is the one classifier for ENOSPC
(`ErrorKind::StorageFull`); `ProdEnv` surfaces the real errno as that kind and
`SimEnv`'s `DiskConfig::set_enospc_prob` injects it, so both exercise the same
match. Every WAL writer branches on it (persist rounds, compaction rewrites,
`SharedWal`) instead of treating it as a generic durability fault. A new
`Metric::OverloadStorageFull` (`overload_storage_full`) is appended at the END
of the enum (the ordering is a stable export contract), bumped by the wire
edge when it refuses a write for a StorageFull group. Design:
`docs/resource-bounds.md` section 3.

## Outbox, `QueuedBytes` and the bounded accept channel (ADR 0080)

- `queued_bytes.rs` (`QueuedBytes`, RAII `Reservation`, budget 0 = unlimited) and `outbox.rs`
  (`PeerOutbox`, `MsgClass`) are pure; `ProdEnv` wires them: one control writer per peer
  (Vote > Heartbeat > Replicate/Normal) and a separate `Bulk` connection with producer-blocking
  credit (waits at most `SEND_TIMEOUT`, then drops). `Network::send_stream_classed` defaults to
  `send_stream`, so `SimEnv` is unchanged and has no outbox to test: model it on `PeerOutbox`.
- `ProdEnv::set_queued_bytes` must be called before traffic. The accept channel is bounded (16384).
- Real-socket tests: `tests/outbox_prod.rs` (`--features prod`).
