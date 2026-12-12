//! The `Env` seam: the single point through which AnimusDB accesses time,
//! randomness, the network, disk, and task scheduling.
//!
//! This is the load-bearing constraint of the whole project (see
//! `docs/adr/0003-deterministic-simulation.md`). System code is written generic
//! over `E: Env` — monomorphized, never `dyn` — and *never* calls the wall
//! clock, spawns raw tasks, touches real sockets or files, or uses unseeded
//! randomness directly. In production it is instantiated with [`ProdEnv`]; under
//! test it is instantiated with the deterministic `SimEnv` from `animus-sim`.
//!
//! [`Env`] is a *supertrait*: a handle that implements [`Clock`], [`Rng`],
//! [`Network`], [`Disk`], and [`Spawner`] all at once, scoped to a single node
//! (its [`NodeId`]). Components hold an `E: Env` and call `env.now()`,
//! `env.send(..)`, `env.recv()`, `env.spawn(..)`, and so on directly.

use std::future::Future;
use std::io;
use std::pin::Pin;
use std::sync::Arc;
use std::time::Duration;

use serde::{Deserialize, Serialize};

/// Real-time/real-IO/real-RNG implementation ([`ProdEnv`], [`FsSegmentStore`],
/// `PreBindRng`) — gated behind the default-off `prod` feature (ADR 0061
/// rung C0) so a crate that depends on `animus-env` with
/// `default-features = false` genuinely cannot name `ProdEnv`: the boundary
/// `animus-node` (ADR 0061 Phase C) needs is compiler-enforced, not just a
/// convention. Every current consumer that actually constructs a `ProdEnv`
/// opts in explicitly with `features = ["prod"]`.
#[cfg(feature = "prod")]
pub mod prod;
#[cfg(feature = "prod")]
pub use prod::{FsSegmentStore, InboxStats, ProdClockRng, ProdEnv, StreamInboxStats};
/// The shared per-connection preamble-exchange primitives (ADR 0073 Phase 0,
/// workstream D, layer 3): [`prod::exchange_preamble`] (the one
/// implementation — write our own preamble, then read and check the
/// peer's, bounded by a caller-supplied timeout, generic over any `S:
/// AsyncRead + AsyncWrite + Unpin`) plus [`prod::PreambleError`],
/// [`prod::read_preamble`], and [`prod::write_own_preamble`]. This crate's
/// own [`ProdEnv`] internal-`Network` transport (`handshake::
/// NETWORK_PROTOCOL`) uses them internally via `perform_handshake`;
/// `animusd`'s client/intra port (`handshake::CLIENT_PROTOCOL`) is the
/// out-of-crate consumer they're exported for, on both its accept and dial
/// paths, so that wire's handshake reuses this exact exchange rather than
/// reimplementing it.
#[cfg(feature = "prod")]
pub use prod::{
    PreambleError, exchange_preamble, exchange_preamble_with, read_preamble, write_own_preamble,
    write_own_preamble_with,
};

/// TLS material for the intra-node wire (ADR 0064, S-01 step 1) — gated
/// alongside `prod.rs` since it exists only to serve `ProdEnv`'s real
/// sockets. See the module's own doc for `TlsConfig`/`TlsMaterial`/
/// `MaybeTlsStream` and the certificate SAN requirement.
#[cfg(feature = "prod")]
pub mod tls;
#[cfg(feature = "prod")]
pub use tls::{MaybeTlsStream, PeerTrust, TlsConfig, TlsMaterial};

/// Encryption at rest (ADR 0069): the `EncryptedDisk`/`EncryptedEnv` AEAD
/// wrapper over the `Disk` seam, the per-node `EncryptionKey`, and the
/// `verify_or_init_marker` loud-refusal check. Unconditional (no `prod`
/// feature needed) — generic over any `D: Disk`/`E: Env`, so `SimEnv`'s
/// crash/fault corpora can drive it deterministically; `ProdEnv` composes
/// the same machinery internally rather than being replaced by
/// `EncryptedEnv<ProdEnv>` (see the module doc and ADR 0069).
pub mod encrypted;
pub use encrypted::{
    EncryptedDisk, EncryptedEnv, EncryptionKey, MARKER_FILE, verify_or_init_marker,
};

/// Encryption at rest for the `SegmentStore` seam (ADR 0069, S-03 PR 2):
/// `EncryptedSegmentStore<S: SegmentStore, R: Rng>` seals each object as a
/// whole standalone frame, reusing `encrypted.rs`'s own frame codec.
/// Unconditional (no `prod` feature needed), like `encrypted` itself — so
/// `SimEnv`'s `SimSegmentStore` and the encrypted corpora can drive it
/// deterministically. See the module doc for the cluster-wide key-scope
/// decision (ADR 0069's PR 2 amendment).
pub mod encrypted_segment_store;
pub use encrypted_segment_store::{
    EncryptedSegmentStore, SEGMENT_STORE_MARKER_ID, verify_or_init_segment_store_marker,
};

/// S3-backed [`SegmentStore`] (S-04 PR 2, `docs/adr/0059-backup-restore.md`'s
/// 2026-09-06 amendment) — gated behind the `s3` feature (implied by `prod`;
/// no tokio, generic over `E: Clock + Rng` so `SimEnv` can drive it,
/// S-08 M3): it wraps `animus_s3::client::S3Client<T>`, generic over
/// `T: animus_s3::client::Transport`, so it is testable against
/// `animus_s3::fake::FakeS3` (no sockets) and driven in production by
/// `animus_s3::prod::HyperRustlsTransport`. See the module's own doc.
#[cfg(feature = "s3")]
pub mod s3_store;
#[cfg(feature = "s3")]
pub use s3_store::{MultipartConfig, RetryPolicy, S3SegmentStore};

/// The pure per-peer send queue and the sender-supplied message class (ADR 0080
/// section 3). Unconditional: `SimEnv` rigs and `ProdEnv` share it.
pub mod outbox;
pub use outbox::{MsgClass, OutFrame, OutboxLimits, PeerOutbox, PushReport};

/// The node-wide queued-bytes budget (ADR 0080 section 4).
pub mod queued_bytes;
pub use queued_bytes::{QueuedBytes, Reservation};

pub mod latency;
pub mod metrics;
pub use metrics::{Metric, MetricSink, MetricSnapshot, MetricsHandle};

/// A per-connection handshake preamble (ADR 0073 Phase 0, workstream D) —
/// prep for Phase 2's mixed-version wire compatibility, not a compatibility
/// mechanism itself yet. Unconditional (no `prod` feature needed, no new
/// dependencies): pure codec + a version-equality check, with no socket or
/// `SimEnv` type anywhere in it. See the module's own doc for the byte
/// layout and why a per-connection preamble beats a per-message field.
/// **`ProdEnv`'s real internal-`Network` transport is wired to it**
/// (`prod.rs`'s `perform_handshake`, run once per connection on both the
/// accept and dial paths), **and so is `animusd`'s client/intra port**
/// (its own accept- and dial-side wrappers over this crate's shared
/// [`prod::exchange_preamble`]) — still to come: `SimEnv`'s per-node
/// delivery check (a connectionless simulator's stand-in for the same
/// per-connection exchange).
pub mod handshake;
pub use handshake::{
    CLIENT_PROTOCOL, HandshakeError, MAX_EXTENSION_LEN, NETWORK_PROTOCOL, Preamble, ProtocolSpec,
};

pub mod test_support;

/// Stable identifier for a node in the cluster.
///
/// **ADR 0040 PR3**: `NodeId` is now a validated, opaque **string** wrapped in
/// an `Arc<str>` (dropping `Copy` — every `.copied()` over a `NodeId` became
/// `.cloned()`; the clone is one refcount bump, not a byte copy). Three ways
/// to build one:
///
/// - [`NodeId::propose`] — validates the charset (`[A-Za-z0-9._-]{1,64}`,
///   rejecting `@` — the leader-hint wire format is `leader_hint={id}@{addr}`
///   — and any other punctuation/whitespace/`/`) and is the **only** path a
///   node-supplied identity (config `id` field, `--id`, an admin `add`
///   request) may go through. Every intake boundary must call this, not
///   construct a `NodeId` some other way.
/// - [`NodeId::mint`] (ADR 0040 PR4) — self-mints a random 22-char id off the
///   `Rng` seam for a node that doesn't propose an explicit one. Never
///   trusted probabilistically unique on its own — see its own doc and
///   `animus-control`'s `MetaCommand::RegisterNode` (the registration CAS
///   that makes uniqueness structural, not statistical).
/// - [`NodeId::new_unchecked`] — bypasses validation. Reserved for
///   deserializing an id that was already validated once (wire frames, WAL
///   replay, `serde` round-trips of already-stored `Metadata`) and for the
///   test-support [`nid`] helper. Never call this on untrusted input.
///
/// `Display`/`Debug` print the raw string; `serde` is `#[serde(transparent)]`
/// (a plain JSON string) but note this means `serde`-driven deserialization
/// (e.g. `serde_json::from_str` on a whole config file) does **not** run
/// [`NodeId::propose`]'s charset check — callers that accept configuration
/// from outside this process must explicitly re-validate every parsed id
/// (see `animusd::config` for the config-load call site).
///
/// See `docs/adr/0040-self-minted-string-node-ids.md`.
#[derive(Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct NodeId(Arc<str>);

/// A proposed node id failed [`NodeId::propose`]'s charset validation.
#[derive(Clone, Debug, PartialEq, Eq, thiserror::Error)]
#[error(
    "invalid node id {raw:?}: ids must be 1-64 chars of [A-Za-z0-9._-] \
     (no '@', '/', or whitespace)"
)]
pub struct InvalidNodeId {
    /// The rejected input, for the error message.
    pub raw: String,
}

/// The accepted charset for a *proposed* node id (config/CLI/admin intake):
/// ASCII letters, digits, `.`, `_`, `-`. Deliberately excludes `@` (the
/// leader-hint wire format is `leader_hint={id}@{addr}` — `topology.rs`),
/// `/`, and whitespace.
fn is_valid_node_id_char(c: char) -> bool {
    c.is_ascii_alphanumeric() || c == '.' || c == '_' || c == '-'
}

/// Maximum length (chars) of a proposed node id.
pub const NODE_ID_MAX_LEN: usize = 64;

impl NodeId {
    /// Validate and wrap a node-proposed id. The only sanctioned entry point
    /// for an identity a human or config file chose — see the type's doc
    /// comment for why every intake boundary must go through this.
    ///
    /// # Errors
    /// Returns [`InvalidNodeId`] if `s` is empty, longer than
    /// [`NODE_ID_MAX_LEN`] chars, or contains any character outside
    /// `[A-Za-z0-9._-]`.
    pub fn propose(s: &str) -> Result<NodeId, InvalidNodeId> {
        if s.is_empty()
            || s.chars().count() > NODE_ID_MAX_LEN
            || !s.chars().all(is_valid_node_id_char)
        {
            return Err(InvalidNodeId { raw: s.to_string() });
        }
        Ok(NodeId(Arc::from(s)))
    }

    /// Wrap a string as a [`NodeId`] **without** charset validation.
    ///
    /// Reserved for: deserializing an id that was already validated once
    /// (wire frames, WAL/snapshot replay, an already-stored `Metadata`
    /// round-tripping through `serde`), and the [`nid`] test-support
    /// constructor. Never call this on a node/operator-supplied string —
    /// use [`NodeId::propose`] instead.
    #[must_use]
    pub fn new_unchecked(s: impl Into<Arc<str>>) -> Self {
        NodeId(s.into())
    }

    /// The raw string, borrowed.
    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    /// Self-mint a fresh id from 128 bits drawn off the [`Rng`] seam (ADR
    /// 0040 Decision B/C): two [`Rng::next_u64`] draws packed into 16 bytes,
    /// base64url-encoded (unpadded) into a 22-char string. Every character of
    /// the base64url alphabet (`A-Za-z0-9-_`) already lies within
    /// [`NodeId::propose`]'s accepted charset, so a minted id is always
    /// structurally valid without re-running that check — this bypasses it
    /// directly via [`NodeId::new_unchecked`], the same way the test-support
    /// [`nid`] helper does.
    ///
    /// **Never trusted probabilistically as globally unique on its own** —
    /// uniqueness is enforced by a registration compare-and-swap on the
    /// replicated cluster state (`MetaCommand::RegisterNode`, `animus-control`),
    /// not by this draw. A caller that hits a collision (astronomically
    /// unlikely, but structurally possible) re-mints and retries. See
    /// `docs/adr/0040-self-minted-string-node-ids.md` Decision C.
    ///
    /// Sim callers pass a `SimEnv` handle (its own seeded `Rng`, so minting
    /// stays a pure function of the run's seed); production join paths mint
    /// at the CLI boundary via [`prod::PreBindRng`] — the sanctioned home of
    /// real entropy for a process that has no bound `Env` yet.
    #[must_use]
    pub fn mint<R: Rng + ?Sized>(rng: &R) -> NodeId {
        let hi = rng.next_u64();
        let lo = rng.next_u64();
        let mut bytes = [0u8; 16];
        bytes[0..8].copy_from_slice(&hi.to_be_bytes());
        bytes[8..16].copy_from_slice(&lo.to_be_bytes());
        NodeId::new_unchecked(base64url_nopad(&bytes))
    }
}

/// Unpadded base64url-encode `bytes` (RFC 4648 §5 alphabet: `A-Za-z0-9-_`,
/// no `=` padding) — hand-rolled rather than a new dependency, mirroring this
/// codebase's existing hand-rolled-primitives convention (e.g. `animusd`'s
/// HTTP parser). The only caller is [`NodeId::mint`] (16 bytes in, 22 chars
/// out); kept general over the input length since there is nothing
/// `NodeId`-specific about the encoding itself.
fn base64url_nopad(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789-_";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let b0 = u32::from(chunk[0]);
        let b1 = u32::from(*chunk.get(1).unwrap_or(&0));
        let b2 = u32::from(*chunk.get(2).unwrap_or(&0));
        let n = (b0 << 16) | (b1 << 8) | b2;
        out.push(ALPHABET[((n >> 18) & 0x3F) as usize] as char);
        out.push(ALPHABET[((n >> 12) & 0x3F) as usize] as char);
        if chunk.len() > 1 {
            out.push(ALPHABET[((n >> 6) & 0x3F) as usize] as char);
        }
        if chunk.len() > 2 {
            out.push(ALPHABET[(n & 0x3F) as usize] as char);
        }
    }
    out
}

impl std::str::FromStr for NodeId {
    type Err = InvalidNodeId;

    /// Parses via [`NodeId::propose`] — CLI/config text always goes through
    /// validation.
    fn from_str(s: &str) -> Result<Self, Self::Err> {
        NodeId::propose(s)
    }
}

impl std::fmt::Display for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Display::fmt(&*self.0, f)
    }
}

impl std::fmt::Debug for NodeId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        std::fmt::Debug::fmt(&*self.0, f)
    }
}

/// Test-support constructor: `nid(n)` builds the `n`th test node id, formatted
/// `"n{n}"` (e.g. `nid(2)` is `"n2"`).
///
/// Homed here (no feature gate — it's trivial) so every crate's test code can
/// reach it without duplicating a helper. Introduced in ADR 0040 PR2 as
/// `NodeId::new(n)` (then a bare `u64` newtype) so the mechanical sweep of
/// `~195 sim.env(...)` and `~89 RaftCore::new`/`RaftNode::start` call sites
/// across the test fleet happened exactly once; ADR 0040 PR3 reformats this
/// function's body to mint the `"n{n}"` string and no test call site needed to
/// change again. Bypasses [`NodeId::propose`] validation via
/// [`NodeId::new_unchecked`] (deliberately — the `"n{n}"` shape is always
/// valid, and this must stay infallible for the ~89 call sites that use it in
/// non-`Result` contexts).
#[must_use]
pub fn nid(n: u64) -> NodeId {
    NodeId::new_unchecked(format!("n{n}"))
}

/// Whether a disk-seam error means the volume is out of space (ENOSPC, or a
/// quota exhaustion, EDQUOT) — the one I/O failure class the Raft persist
/// path treats as **recoverable** (R-01 (d) / ADR 0074 §2): the group's WAL is
/// marked suspect, rewritten from the in-memory log once space returns, and
/// writes resume without a restart. Every other disk error stays a loud
/// crash-stop. `ProdEnv` surfaces ENOSPC as `ErrorKind::StorageFull` (std maps
/// raw 28 to it) and `SimEnv`'s injector produces the same kind; the raw-errno
/// arm covers a wrapper that rebuilt the error from an OS code alone.
#[must_use]
pub fn is_storage_full(e: &std::io::Error) -> bool {
    /// Linux `ENOSPC` / `EDQUOT`.
    const ENOSPC: i32 = 28;
    const EDQUOT: i32 = 122;
    e.kind() == std::io::ErrorKind::StorageFull || matches!(e.raw_os_error(), Some(ENOSPC | EDQUOT))
}

/// A monotonic instant, measured in nanoseconds since the environment started.
///
/// Under simulation this is virtual time; under production it is measured from a
/// fixed start instant. It is deliberately *not* a wall-clock time: system code
/// must never depend on calendar time.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct Nanos(pub u64);

impl Nanos {
    /// Saturating addition of a [`Duration`].
    #[must_use]
    pub fn saturating_add(self, dur: Duration) -> Nanos {
        Nanos(
            self.0
                .saturating_add(dur.as_nanos().min(u128::from(u64::MAX)) as u64),
        )
    }

    /// Duration elapsed since an earlier instant (saturating at zero).
    #[must_use]
    pub fn duration_since(self, earlier: Nanos) -> Duration {
        Duration::from_nanos(self.0.saturating_sub(earlier.0))
    }
}

/// A boxed, `Send` future — the unit of work accepted by [`Spawner`].
pub type BoxFuture<'a, T> = Pin<Box<dyn Future<Output = T> + Send + 'a>>;

/// The well-known stream every pre-multiplexing call site is implicitly on
/// (ADR 0026). Every protocol that predates multiplexed addressing — the
/// control plane, a non-split tablet's CP group, everything that only ever
/// calls [`Network::send`]/[`Network::recv`] — sends and receives on this
/// stream, so it needs zero call-site changes when a node gains a second
/// stream for some other protocol instance.
pub const PRIMARY_STREAM: u64 = 0;

/// Default per-stream cap on payload bytes a [`Network`] implementation
/// queues for one `(node, stream)` inbox before it starts dropping the
/// **oldest** still-queued frame to make room for a newer one (ADR 0026,
/// 2026-09-28 inbox-cap amendment). Sized from two things measured live on
/// ADR 0026's stream-teardown investigation: a lagging-but-live consumer's
/// ordinary backlog (peaked at ~0.6–1.9 MB, then drained) and a stream
/// whose consumer never started polling at all — a leader replicating to a
/// node before its own reconciler ever called `start_hosted`, then a
/// rebalance moving the replica away again before it did — measured at
/// 26 MB/590 frames and 12.9 MB/343 frames for two such streams, and still
/// climbing at measurement time (`docs/lessons/code-patterns/2026-09-28-an-
/// unbounded-per-stream-queue-is-invisible-until-it-has-its-own-
/// observability.md`).
///
/// **The math**: `animus_control::raft::SNAPSHOT_CHUNK_BYTES` is 64 KiB per
/// `InstallSnapshot` chunk (ADR 0009's 2026-09-27 amendment); the largest
/// single `AppendEntries` batch this codebase ever sends is capped at
/// `animus_control::raft::MAX_APPEND_ENTRIES_BATCH` = 512 entries, each
/// ordinarily far under `animus_dynamo::limits::MAX_ITEM_SIZE_BYTES`
/// (400 KB) — even a genuinely worst-case single entry (a `KindBatch` from
/// a maxed-out 25-item `BatchWriteItem`, ~10 MB) sitting alone in an
/// otherwise-idle stream stays under this cap. 8 MiB sits comfortably above
/// the measured legitimate-lag peak (~4x its high end) while staying well
/// below where the two leaked streams above were already caught still
/// growing — an abandoned stream is now bounded to a small, fixed multiple
/// of the worst realistic backlog instead of growing without limit for the
/// life of the process. See `docs/adr/0026-multiplexed-node-stream-
/// addressing.md`'s "Per-stream inbox cap" amendment for the full account,
/// including why this is a **per-stream**, not a global, bound.
pub const DEFAULT_INBOX_STREAM_BYTE_CAP: usize = 8 * 1024 * 1024;

/// Default per-stream cap on **frame count**, alongside
/// [`DEFAULT_INBOX_STREAM_BYTE_CAP`] — a `(node, stream)` inbox drops its
/// oldest frame once either bound is exceeded. Exists because the byte cap
/// alone does not bound a burst of many small frames (a flood of
/// `AppendEntriesResp`/`RequestVote`/`ReadProbe`-shaped acks, each well
/// under a kilobyte): a stream dominated by 64 KiB `InstallSnapshot` chunks
/// already trips the byte cap first, at roughly 128 frames, so 4096 sits
/// well above that ordinary case (never the first cap to fire for
/// legitimate traffic) while still bounding a small-frame flood to a
/// fixed, modest depth regardless of how little each frame weighs.
pub const DEFAULT_INBOX_STREAM_FRAME_CAP: usize = 4096;

/// A per-stream inbox backpressure cap (ADR 0026, 2026-09-28 amendment):
/// once either bound is exceeded, the oldest still-queued frame for that
/// stream is dropped to make room for the newest one, so one stream's
/// queue can grow no larger than this — see
/// [`DEFAULT_INBOX_STREAM_BYTE_CAP`]/[`DEFAULT_INBOX_STREAM_FRAME_CAP`]'s
/// own docs for the derivation. Applies **per stream, independently** —
/// not as a total across every stream a node hosts (see the ADR's "why no
/// global cap" section). Both `ProdEnv` and `SimEnv` default to
/// [`InboxCap::default`] and expose a setter (`ProdEnv::set_inbox_cap`,
/// `animus_sim::Simulator::set_inbox_cap`) so a test can shrink it to
/// provoke overflow deterministically at a small scale without needing to
/// actually send megabytes of payload.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct InboxCap {
    /// Maximum payload bytes queued for one stream before the oldest
    /// queued frame is dropped to make room for an arriving one.
    pub max_bytes: usize,
    /// Maximum frame count queued for one stream before the oldest queued
    /// frame is dropped to make room for an arriving one.
    pub max_frames: usize,
}

impl Default for InboxCap {
    fn default() -> Self {
        Self {
            max_bytes: DEFAULT_INBOX_STREAM_BYTE_CAP,
            max_frames: DEFAULT_INBOX_STREAM_FRAME_CAP,
        }
    }
}

/// The width of the reserved, cap-exempt stream-id block just below
/// `u64::MAX` — see [`is_reserved_stream`]'s own doc.
const RESERVED_STREAM_BLOCK: u64 = 16;

/// Whether `stream` is one of this codebase's **reserved, per-node**
/// stream ids — `PRIMARY_STREAM`, or one of the small, fixed block of ids
/// just below `u64::MAX` every crate layered above this one mints its own
/// request/response or coalesced-control channel from (today:
/// `animus_cp_data::cluster_segment_store::SEGMENT_STREAM` (`u64::MAX`),
/// `animus_cp_data::backup::BACKUP_SEGMENT_STREAM` (`u64::MAX - 1`), and
/// `animus_cp_data::heartbeat_batch::HEARTBEAT_BATCH_STREAM`/
/// `animus_node::sim_relay::RELAY_STREAM` (`u64::MAX - 2` and
/// `u64::MAX - 3`; the table is `animus_node::reserved_streams`). This crate cannot name those constants directly
/// (they live in crates layered above it), so it recognizes the
/// *convention* they already all follow instead — "deliberately outside
/// any `TabletId`'s realistic range" (a tablet id is minted from a small
/// monotonic counter, never anywhere near `u64::MAX` in a real run, the
/// same assumption ADR 0026 documents for `SEGMENT_STREAM` itself). A real
/// tablet's own stream (`stream = tablet_id`, ADR 0040 Decision A) is
/// therefore never mistaken for a reserved one.
///
/// **Used only to exempt a stream from [`InboxCap`] enforcement**
/// (`ProdEnv`'s `enforce_inbox_cap`, `animus_sim`'s own
/// `SimState::enforce_inbox_cap`) — see `docs/adr/0026-multiplexed-node-
/// stream-addressing.md`'s "Per-stream inbox cap" amendment for why: every
/// one of these streams' own consumer is bound to the *node's* lifetime
/// (its serve loop starts at bind time, not conditionally on some tablet
/// happening to be hosted), so none of them has the "consumer might never
/// start" liveness gap the cap exists to bound in the first place — and
/// several legitimately carry a single frame far larger than an ordinary
/// tablet's own Raft entry (a whole forwarded client request, up to
/// DynamoDB's own largest single-call payload size; a `SegmentStore`
/// object). Capping them at the same modest default sized for ordinary
/// tablet-replication backlog produced a real, reproducible regression —
/// a multi-hop forward chase exhausting its own retry budget against
/// spuriously-evicted relay replies — before this exemption existed.
/// **An ordinary tablet's own stream (any id this function reports
/// `false` for) is untouched by this exemption** — it stays fully subject
/// to [`InboxCap`], which is the only class of stream this whole
/// mechanism was ever built to bound.
#[must_use]
pub fn is_reserved_stream(stream: u64) -> bool {
    stream == PRIMARY_STREAM || stream > u64::MAX - RESERVED_STREAM_BLOCK
}

/// A message delivered to a node over the [`Network`].
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Envelope {
    /// The node that sent this message.
    pub from: NodeId,
    /// Which logical stream on the destination node this message is for
    /// (ADR 0026). `(node, stream)` is single-consumer, generalizing the
    /// pre-multiplexing single-consumer-per-node invariant.
    pub stream: u64,
    /// The opaque payload. Higher layers define and (de)serialize their own
    /// message types; the network moves bytes.
    pub payload: Vec<u8>,
    /// The handshake `ext` bytes (ADR 0073 Phase 2, [`handshake`]) of the
    /// sending node as of the connection / send that carried this message.
    /// Empty for a Phase 1 peer, or when nothing configured an `ext`. One
    /// shared buffer per connection under `ProdEnv` (no per-frame
    /// allocation); [`Envelope::new`] defaults it to empty.
    pub peer_ext: Arc<[u8]>,
}

impl Envelope {
    /// An envelope with an empty `peer_ext`.
    #[must_use]
    pub fn new(from: NodeId, stream: u64, payload: Vec<u8>) -> Self {
        Envelope {
            from,
            stream,
            payload,
            peer_ext: Arc::from(Vec::new()),
        }
    }
}

/// A **wall-clock** instant: milliseconds since the Unix epoch (1970-01-01
/// UTC).
///
/// Deliberately a separate type from [`Nanos`], which is monotonic-only and
/// carries no calendar meaning. The two are not interchangeable and neither
/// converts into the other: `Nanos` answers "how long since this env started",
/// `UnixMillis` answers "what time is it". Reach for this **only** where a
/// calendar timestamp is part of an external contract the database does not
/// get to define — a DynamoDB TTL attribute is an absolute epoch second chosen
/// by the client (ADR 0051), so no monotonic reading can interpret it. System
/// timing (timeouts, elections, retries, backoff) must keep using
/// [`Clock::now`]: it is monotonic, and a wall clock can jump backwards.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord, Hash, Default)]
pub struct UnixMillis(pub u64);

impl UnixMillis {
    /// Whole seconds since the epoch (truncating) — the unit DynamoDB's TTL
    /// attribute itself is denominated in.
    #[must_use]
    pub fn as_secs(self) -> u64 {
        self.0 / 1_000
    }

    /// A wall-clock instant from whole epoch seconds (saturating).
    #[must_use]
    pub fn from_secs(secs: u64) -> Self {
        UnixMillis(secs.saturating_mul(1_000))
    }

    /// Saturating addition of a [`Duration`].
    #[must_use]
    pub fn saturating_add(self, dur: Duration) -> UnixMillis {
        UnixMillis(
            self.0
                .saturating_add(dur.as_millis().min(u128::from(u64::MAX)) as u64),
        )
    }
}

/// Monotonic clock and sleeping.
#[async_trait::async_trait]
pub trait Clock: Send + Sync {
    /// The current monotonic instant.
    fn now(&self) -> Nanos;

    /// The current **wall-clock** time (see [`UnixMillis`]).
    ///
    /// This is the one seam through which calendar time enters the system, and
    /// it is still a seam: under simulation it is a pure function of the run's
    /// virtual clock (a fixed epoch base plus elapsed virtual time, plus any
    /// per-node clock skew), so a TTL sweep stays as reproducible from its seed
    /// as everything else (ADR 0003). Under production it is the host's real
    /// clock and may therefore jump — forwards or backwards — with NTP.
    ///
    /// **Never** use this for timing. Deadlines, timeouts, elections, backoff,
    /// and every other interval measurement use [`now`](Clock::now); a
    /// backwards wall-clock step must never be able to stall the system.
    fn wall_now(&self) -> UnixMillis;

    /// Sleep until at least `dur` of (virtual or real) time has elapsed.
    async fn sleep(&self, dur: Duration);
}

/// Seeded pseudo-randomness. Uses interior mutability so a shared `&self` env
/// handle can advance the stream; under simulation the stream is fully
/// determined by the run's seed.
pub trait Rng: Send + Sync {
    /// Draw the next 64-bit value from the stream.
    fn next_u64(&self) -> u64;

    /// Fill `dst` with bytes from the stream.
    fn fill_bytes(&self, dst: &mut [u8]);

    /// Draw a value in `[0, n)`. Returns 0 when `n == 0`.
    ///
    /// Uses Lemire's debiased multiply-shift so the distribution is uniform, not
    /// modulo-biased. Determinism is preserved because every step is a pure
    /// function of the stream.
    fn gen_below(&self, n: u64) -> u64 {
        if n == 0 {
            return 0;
        }
        let mut x = self.next_u64();
        let mut m = u128::from(x) * u128::from(n);
        let mut low = m as u64;
        if low < n {
            let threshold = n.wrapping_neg() % n;
            while low < threshold {
                x = self.next_u64();
                m = u128::from(x) * u128::from(n);
                low = m as u64;
            }
        }
        (m >> 64) as u64
    }

    /// Draw a [`Duration`] in `[lo, hi]` nanoseconds inclusive.
    fn gen_duration(&self, lo: Duration, hi: Duration) -> Duration {
        let lo = lo.as_nanos().min(u128::from(u64::MAX)) as u64;
        let hi = hi.as_nanos().min(u128::from(u64::MAX)) as u64;
        if hi <= lo {
            return Duration::from_nanos(lo);
        }
        Duration::from_nanos(lo + self.gen_below(hi - lo + 1))
    }
}

/// Point-to-point message passing between nodes, scoped to *this* node.
///
/// `send`/`send_stream` are fire-and-forget: they never report delivery (the
/// network may delay, reorder, or drop, and under partition it silently
/// discards), matching the reality that a successful local send guarantees
/// nothing. `recv`/`recv_stream` yield the next message addressed to this node
/// (on a given stream).
///
/// **Multiplexed addressing (ADR 0026).** [`send_stream`](Network::send_stream)
/// and [`recv_stream`](Network::recv_stream) are the primitive methods a
/// `Network` implementation provides; `send`/`recv` are convenience defaults
/// over [`PRIMARY_STREAM`] so every call site written before this axis
/// existed — which is nearly all of them — needs no change and behaves
/// identically. A component that wants a *second* protocol instance
/// addressable on the same node (e.g. a per-tablet Raft group after a split,
/// ADR 0017 D) opens a second stream on the existing env instead of minting a
/// whole new `NodeId` — this superseded the old `Coresident`/`sibling`
/// escape hatch outright, which is why that trait is gone (ADR 0040 PR5).
#[async_trait::async_trait]
pub trait Network: Send + Sync {
    /// Hand a payload to the network for delivery to `to` on `stream`.
    async fn send_stream(&self, to: NodeId, stream: u64, payload: Vec<u8>);

    /// [`send_stream`](Network::send_stream) with a sender-supplied delivery
    /// [`MsgClass`] and an optional supersede key (ADR 0080 section 3). The
    /// class is **in memory only**: it never appears on the wire (a receiver
    /// cannot tell, and an older receiver is unaffected). The default ignores
    /// both and sends as before, so every implementation without a per-peer
    /// outbox (`SimEnv`, test envs) behaves exactly as it did;
    /// `ProdEnv` queues by class with strict priority, coalescing and bounds.
    async fn send_stream_classed(
        &self,
        to: NodeId,
        stream: u64,
        _class: MsgClass,
        _supersede: Option<u64>,
        payload: Vec<u8>,
    ) {
        self.send_stream(to, stream, payload).await;
    }

    /// Await the next message addressed to this node on `stream`. `(node,
    /// stream)` is single-consumer — never run two receive loops on the same
    /// node id and stream.
    ///
    /// **Reopens a closed stream** (ADR 0026, 2026-09-28 amendment): if
    /// [`close_stream`](Network::close_stream) was called for `stream` and
    /// no `recv_stream` has happened since, calling this clears the closed
    /// mark before awaiting — a node re-added to the same tablet's replica
    /// set after being dropped from it reuses the same stream id
    /// (`tablet_id`) and must not stay permanently closed. A stream that has
    /// **never** been closed is entirely unaffected by this — it keeps the
    /// pre-existing buffer-before-first-`recv` behavior, which is
    /// load-bearing (a split child's first `PreVote`/`AppendEntries` arrives
    /// and queues before its own driver's first `recv_stream` call — see
    /// `animus-cp-data`'s "Deterministic first leader" doc). Never conflate
    /// "not yet opened" with "closed": only an explicit
    /// [`close_stream`](Network::close_stream) call produces the latter.
    async fn recv_stream(&self, stream: u64) -> Envelope;

    /// Retire `stream` on this node's inbox (ADR 0026, 2026-09-28
    /// amendment): drops its queued frames, its parked receiver's waker (if
    /// any), and its observability bookkeeping, and marks it **closed**. A
    /// frame that arrives for a closed stream is discarded (and counted,
    /// see `animus-env`'s `Metric::DemuxFramesDroppedClosed`) rather than
    /// queued, until a later [`recv_stream`](Network::recv_stream) call for
    /// the same stream **reopens** it (clears the closed mark and starts
    /// fresh — see that method's own doc). This is the fix for an inbox
    /// that would otherwise grow forever for a stream nobody will ever
    /// `recv` from again — a tablet released from this node (a split
    /// parent, or a replica dropped by reconfiguration) whose peers may
    /// keep addressing it for a time during the teardown grace window.
    ///
    /// **Caller contract**: only call this once the stream's own consumer
    /// is confirmed to have stopped polling — closing a stream a task is
    /// still concurrently `recv_stream`-ing would have that same call
    /// silently reopen it right back (`recv_stream` always clears the
    /// closed mark before awaiting), racing this call's intent. This is
    /// exactly why `animus-cp-data`'s `host::Reconciler::teardown` only
    /// calls this after `RaftKvNode::is_stopped()` is confirmed true, never
    /// eagerly at the start of teardown. Closing [`PRIMARY_STREAM`] is
    /// almost certainly a bug — nothing should ever retire a node's own
    /// primary stream — so implementations `debug_assert` against it rather
    /// than silently accepting it.
    fn close_stream(&self, stream: u64);

    /// Whether this node must refuse peers that advertise no handshake `ext`
    /// (ADR 0073 Phase 2: the era-on refusal of Phase 1 binaries). Default
    /// no-op; `ProdEnv`/`SimEnv` implement it and wrappers forward it.
    fn set_require_peer_ext(&self, _on: bool) {}

    /// Send on [`PRIMARY_STREAM`] — the whole pre-multiplexing API surface.
    async fn send(&self, to: NodeId, payload: Vec<u8>) {
        self.send_stream(to, PRIMARY_STREAM, payload).await;
    }

    /// Receive on [`PRIMARY_STREAM`] — the whole pre-multiplexing API surface.
    async fn recv(&self) -> Envelope {
        self.recv_stream(PRIMARY_STREAM).await
    }
}

/// Append-structured durable storage, scoped to *this* node.
///
/// The model is intentionally minimal: named files that are appended to and
/// explicitly synced. Bytes written by [`append`](Disk::append) are *not*
/// durable until [`sync`](Disk::sync) returns; a crash loses un-synced bytes.
/// The simulator models exactly this, so durability bugs surface under test.
#[async_trait::async_trait]
pub trait Disk: Send + Sync {
    /// Append `bytes` to `file` (buffered; not yet durable).
    async fn append(&self, file: &str, bytes: &[u8]) -> std::io::Result<()>;

    /// Flush and fsync `file` so previously appended bytes become durable.
    async fn sync(&self, file: &str) -> std::io::Result<()>;

    /// Read the current contents of `file` (durable + buffered), or an empty
    /// vector if it does not exist.
    async fn read(&self, file: &str) -> std::io::Result<Vec<u8>>;

    /// Read up to `len` bytes from `file` starting at byte `offset` (over the
    /// durable + buffered view, like [`read`](Disk::read)). Returns fewer bytes
    /// at end-of-file and an empty vector if `offset` is past the end. A file
    /// that does not exist is an **error** (`ErrorKind::NotFound`), not an empty
    /// read (issue #1419): the caller reads a file it knows exists, and an empty
    /// result would surface only as a misleading short-read. This is the random-access primitive an on-disk LSM uses
    /// to fetch a single SSTable block without loading the whole file.
    async fn read_at(&self, file: &str, offset: u64, len: usize) -> std::io::Result<Vec<u8>>;

    /// The current length of `file` in bytes (durable + buffered), or 0 if it
    /// does not exist.
    async fn size(&self, file: &str) -> std::io::Result<u64>;

    /// Delete `file`. A no-op (not an error) if it does not exist. Used to drop
    /// SSTables that compaction has superseded.
    async fn remove(&self, file: &str) -> std::io::Result<()>;

    /// Atomically replace `file`'s durable contents with `bytes`. On return the
    /// new contents are durable; a crash before or after sees the whole old or
    /// whole new contents, never a mix (production does this with a temp file +
    /// rename). Used for log/WAL compaction.
    async fn replace(&self, file: &str, bytes: &[u8]) -> std::io::Result<()>;

    /// **Phase 1 of a split [`replace`](Disk::replace)** (issue #1116): write
    /// `bytes` to `file`'s staging file and make them durable (discarding any
    /// previously staged content), **without touching `file`**. This is the
    /// slow part of a replace (a whole-file write + `fsync`), exposed on its
    /// own so a caller that serializes writers of `file` behind a lock can run
    /// it *outside* that lock and take the lock only for
    /// [`commit_staged`](Disk::commit_staged). A crash at any point leaves
    /// `file` exactly as it was; the staged file is an orphan that the next
    /// `stage_replace` overwrites.
    ///
    /// The default implementation stages through ordinary `remove`/`append`/
    /// `sync` on `{file}.tmp`, so every `Disk` is correct without opting in;
    /// `ProdEnv` and `SimEnv` override the trio with their native temp-file
    /// handling.
    async fn stage_replace(&self, file: &str, bytes: &[u8]) -> std::io::Result<()> {
        let tmp = format!("{file}.tmp");
        self.remove(&tmp).await?;
        if !bytes.is_empty() {
            self.append(&tmp, bytes).await?;
        }
        self.sync(&tmp).await
    }

    /// Append `bytes` to `file`'s staging file and make them durable. A
    /// no-op for empty `bytes`. Must follow a [`stage_replace`](Disk::stage_replace).
    async fn stage_extend(&self, file: &str, bytes: &[u8]) -> std::io::Result<()> {
        if bytes.is_empty() {
            return Ok(());
        }
        let tmp = format!("{file}.tmp");
        self.append(&tmp, bytes).await?;
        self.sync(&tmp).await
    }

    /// **Phase 2 of a split [`replace`](Disk::replace)**: atomically swap the
    /// staged contents over `file` and consume the staging file. On return the
    /// new contents are durable; a crash before sees the whole old file, after
    /// sees the whole staged one. Everything staged (`stage_replace` +
    /// `stage_extend`s) is already durable, so this is only the swap (rename +
    /// directory `fsync` in production).
    async fn commit_staged(&self, file: &str) -> std::io::Result<()> {
        let tmp = format!("{file}.tmp");
        let bytes = self.read(&tmp).await?;
        self.replace(file, &bytes).await?;
        self.remove(&tmp).await
    }

    /// Drop `file`'s staging file, if any (a failed or abandoned rewrite).
    /// Best-effort cleanup: never required for correctness.
    async fn discard_staged(&self, file: &str) -> std::io::Result<()> {
        self.remove(&format!("{file}.tmp")).await
    }

    /// The names of every file on this env's disk, in lexicographic order (empty
    /// if none exist yet). Only files this handle's `Disk` methods could open —
    /// production lists the env's own data directory, non-recursively. The
    /// enumeration primitive teardown paths need to find every artifact of a
    /// prefix-named component (e.g. a dropped tablet's `db-t{id}-*` LSM files)
    /// without knowing the exact set.
    async fn list(&self) -> std::io::Result<Vec<String>>;

    /// Create a hard link at `dst` over `src`'s current durable bytes — a
    /// directory-entry-only operation, no data copy (ADR 0058 rung 2: the
    /// primitive an SSTable-granularity engine clone needs to share immutable
    /// files between the source and a new target engine instead of copying
    /// their bytes).
    ///
    /// `dst` becomes an independent name over the same durable bytes `src`
    /// names *at the moment of this call*. A later [`remove`](Disk::remove)
    /// of either name never affects the other — the underlying bytes persist
    /// as long as at least one name references them, exactly like a real
    /// filesystem hard link. This is safe to use for sharing a file between
    /// two live engines specifically *because* the caller only ever links
    /// files it treats as immutable once written (an SSTable, never mutated
    /// in place after the manifest swap that makes it live) — this trait
    /// does not itself enforce that discipline, the same way it does not
    /// enforce anything else about a caller's file-naming convention.
    ///
    /// **Overwrites `dst` if it already exists** (like
    /// [`replace`](Disk::replace), but backed by a link rather than a byte
    /// copy), so the primitive is idempotent on retry: relinking the same
    /// `(src, dst)` pair after a crash mid-clone reproduces the same durable
    /// state rather than erroring on an already-present name.
    ///
    /// On return the new directory entry is durable — production fsyncs the
    /// containing directory, mirroring [`append`](Disk::append)/
    /// [`replace`](Disk::replace)'s "namespace changes are fsynced" rule —
    /// so no follow-up [`sync`](Disk::sync) call is needed for the link
    /// itself.
    ///
    /// Returns a `NotFound` error if `src` does not exist.
    async fn link(&self, src: &str, dst: &str) -> std::io::Result<()>;
}

/// A store for immutable, content-addressed byte blobs — the stream-shard
/// subsystem's sealed segments (ADR 0043 §A7), addressed by an opaque `id`
/// (production ids are `{table}/{label}/{tablet}/{epoch}`, ADR 0043 §A3, but
/// this trait imposes no structure on `id` beyond treating it as a string a
/// filesystem-backed implementation may map to a path).
///
/// Lives beside the other seams (`Clock`/`Rng`/`Network`/`Disk`/`Spawner`)
/// but is **deliberately not** part of the [`Env`] supertrait (ADR 0043 §A7,
/// decision F5): every call site threads an explicit `SegmentStore` handle,
/// the same way a `StorageEngine` handle is threaded rather than folded into
/// `Env`. This lets a component's choice of store vary independently of its
/// `Env` (a sim test pairs a `SimEnv` with a fault-injecting store;
/// production pairs `ProdEnv` with the cluster-replicated default), and
/// keeps `Env` itself free of a dependency on the stream subsystem.
///
/// **Consistency contract** (binding on every implementation):
/// - **Read-after-put**: once [`put`](SegmentStore::put) returns `Ok`, every
///   reader's subsequent [`get`](SegmentStore::get) of that `id` sees the
///   bytes just written — never a value older than the last acknowledged
///   put.
/// - **Write-once (as-built amendment — this was originally "idempotent
///   overwrite, last-write-wins"; see below for why that changed).**
///   Putting an id that already holds **byte-identical** content is `Ok`, a
///   safe no-op (a same-attempt retry after a lost ack, or a repair sweep
///   copying the exact same bytes to a fresh replica that lacks them, land
///   here). Putting an id that already holds **different** content is a
///   hard `Err` — this trait now enforces write-once itself, rather than
///   leaving "first write wins" as a caller-owned policy on top of a
///   last-write-wins store. **Why this changed**: two independently-computed
///   seal attempts for the same catalog `(tablet, epoch)` used to derive the
///   identical deterministic id and race their physical `put`s — the
///   replicated catalog's own `SealStreamShard` apply arm correctly picked
///   one winner (first-committer-wins on content), but this store had no
///   matching adjudication, so whichever `put` physically landed *last* won
///   the bytes, independent of which attempt's *catalog proposal* won. When
///   the chronologically-later `put` carried a *smaller* range than the
///   catalog's own committed one, the gap was silently, permanently lost —
///   a real bug that shipped undetected (see
///   `docs/engineering-lessons.md` and `animus_cp_data::segment`'s own doc
///   for the full incident). The structural fix is upstream of this trait
///   (every caller now writes each attempt at its own unique id,
///   `animus_cp_data::segment::segment_object_id` — no two attempts can ever
///   collide on the same id again), but this trait's own contract is
///   tightened too: a caller that *does* accidentally reuse an id for
///   genuinely different content now gets a loud `Err` instead of a silent
///   overwrite, closing the hazard by construction rather than by every
///   caller's continued discipline.
/// - **Immutability once cataloged, as defense-in-depth.** An id recorded in
///   the replicated segment catalog (`MetaCommand::SealStreamShard`) is
///   treated as immutable by every reader. With write-once enforced by this
///   trait, a cataloged id's bytes can now never change at all after the
///   fact — the "superset-slice rule" (ADR 0042 §10 / ADR 0043 §A3, a reader
///   slicing a fetched object down to the catalog row's own committed
///   range) predates this amendment and is no longer load-bearing for the
///   race it was written for, but stays in place as cheap, harmless
///   defense-in-depth (see `animus_cp_data::segment`'s own module doc).
/// - **`get` returning `None` after a [`delete`](SegmentStore::delete)** is
///   a defined, expected outcome (surfaces to a stream consumer as
///   `TrimmedDataAccess`), never an error. `None` is also the answer for an
///   id that was never written.
/// - [`delete`](SegmentStore::delete) is idempotent: deleting an absent id
///   is `Ok`, not an error.
/// - [`list`](SegmentStore::list) is **debug/sweep-only** (retention,
///   repair, operator introspection). It is never on the read path for
///   serving a stream record, and no caller may treat its result as
///   authoritative for correctness — only the replicated catalog is.
///
/// See `docs/adr/0043-stream-shard-subsystem.md` §A7/§A7b for the full
/// design and each implementation's own contract:
/// [`FsSegmentStore`](crate::FsSegmentStore) (single directory, opt-in) and
/// `SimSegmentStore` (`animus-sim`, seeded + fault-injectable); the default
/// `ClusterSegmentStore` (K-way replicated) lands in a later PR.
#[async_trait::async_trait]
pub trait SegmentStore: Send + Sync {
    /// Write `bytes` at `id`. Durable, per this implementation's own
    /// durability contract, once this returns `Ok`. **Write-once**: `Ok` if
    /// `id` is unwritten or already holds byte-identical content (a safe
    /// no-op); `Err` if `id` already holds *different* content — see the
    /// trait's own doc for why. Every real caller should be writing each
    /// attempt at its own unique id (`animus_cp_data::segment::
    /// segment_object_id`) and never actually hit the `Err` case in
    /// practice.
    async fn put(&self, id: &str, bytes: &[u8]) -> io::Result<()>;

    /// Fetch the bytes at `id`, or `None` if `id` was never written or has
    /// since been [`delete`](SegmentStore::delete)d — a defined outcome, not
    /// an error.
    async fn get(&self, id: &str) -> io::Result<Option<Vec<u8>>>;

    /// Remove `id`. Idempotent: deleting an absent id is `Ok`.
    async fn delete(&self, id: &str) -> io::Result<()>;

    /// List every id currently starting with `prefix` — for debugging or a
    /// sweep (retention, repair), never load-bearing for serving a read.
    async fn list(&self, prefix: &str) -> io::Result<Vec<String>>;

    /// Whether **any** id currently starts with `prefix` — a cheap
    /// existence probe, distinct from [`list`](SegmentStore::list): an
    /// implementor with a paginated backing store should answer as soon as
    /// it sees one matching object (or one empty page), never materialize
    /// the whole matching set just to check it's non-empty (issue #861 —
    /// [`verify_or_init_segment_store_marker`](crate::verify_or_init_segment_store_marker)'s
    /// own "does anything else exist here" check was doing exactly that
    /// against `S3SegmentStore::list`, draining every page of an
    /// already-populated bucket before discarding all but the boolean
    /// answer).
    ///
    /// The **default** forwards to [`list`](SegmentStore::list) — correct
    /// for any implementor with no cheaper path (an in-memory listing is
    /// already O(1) to check for emptiness once materialized, e.g.
    /// `SimSegmentStore`/`FsSegmentStore`'s bounded local directory walk).
    /// A store whose `list` pages over the network overrides this with a
    /// genuine one-page probe — see [`crate::S3SegmentStore`]'s own
    /// `is_empty`: `MaxKeys=1`, returns after the first response with no
    /// regard for `IsTruncated`/a continuation token.
    async fn is_empty(&self, prefix: &str) -> io::Result<bool> {
        Ok(self.list(prefix).await?.is_empty())
    }
}

/// Task spawning. Under production this is `tokio::spawn`; under simulation it
/// enqueues the future on the cooperative, single-threaded run-queue so that
/// scheduling is deterministic.
pub trait Spawner: Send + Sync {
    /// Spawn a future to run concurrently. The future must be `Send + 'static`.
    fn spawn(&self, fut: BoxFuture<'static, ()>);

    /// Spawn a **consensus-loop** task (issue #1220): one whose death leaves
    /// a Raft group on this node silently dead (the control-plane driver and
    /// `Metadata` apply loop, a CP-data group's driver and apply loop).
    /// Identical to [`spawn`](Self::spawn) except that `ProdEnv` additionally
    /// counts a panic in it as a `Metric::ConsensusTaskPanics`, which flips
    /// `/admin/health` to 503. The default delegates to `spawn`, so an env
    /// with no panic observation (`SimEnv`, test wrappers) is unchanged.
    fn spawn_critical(&self, fut: BoxFuture<'static, ()>) {
        self.spawn(fut);
    }
}

/// The environment supertrait: a cheap-to-clone handle, scoped to one node,
/// that provides all sources of nondeterminism behind one boundary.
pub trait Env: Clock + Rng + Network + Disk + Spawner + Clone + Send + Sync + 'static {
    /// The identity of the node this handle acts as.
    fn node_id(&self) -> NodeId;

    /// The metrics sink for this env (ADR 0015). Additive with a default: an env
    /// that does not record metrics returns the shared no-op handle
    /// ([`MetricsHandle::noop`]), so every existing `E: Env` implementation
    /// keeps compiling and behaving identically without change. `ProdEnv`
    /// overrides this to return its own recording handle, and `SimEnv`
    /// overrides it with a recording sink scoped to its (simulator, node) —
    /// so a sim test can read `env.metrics()` deltas in isolation. Any other
    /// env that keeps the default shares one process-wide sink, which is
    /// write-only by contract: never assert on it, since concurrent tests in
    /// one binary all record into it. Returning a handle (not `Option`) means recording sites need
    /// no `if let Some(..)` guard.
    fn metrics(&self) -> MetricsHandle {
        MetricsHandle::noop()
    }

    /// Merge one peer's address into this env's own peer book (ADR 0037
    /// PR3's incremental control-membership-growth helper) — a **no-op
    /// default** here, overridden by [`ProdEnv`]'s real network transport
    /// (see its own inherent `merge_peer` for the actual behavior and its
    /// documented scope limit). Additive with a default for the identical
    /// reason [`metrics`](Self::metrics) is: `SimEnv` (and any other
    /// non-`ProdEnv` implementor) keeps compiling and behaving identically
    /// without change — its `send`/`recv` route by `NodeId` directly, with
    /// no address book of its own to maintain, so a no-op is the correct
    /// behavior there, not merely a stand-in.
    ///
    /// Exists on the trait (ADR 0061 rung D3 PR 2a) so a caller reaching a
    /// peer-book update through a **generic** `E: Env` handle — e.g.
    /// `animusd`'s `ClientCtx<E, R>::admin_add_control_member`, once its own
    /// `ClusterEdgeState::control` field widened from a fixed
    /// `RaftNode<ProdEnv>` to a generic `RaftNode<E>` — still type-checks
    /// for any `E`, not just `ProdEnv`.
    fn merge_peer(&self, _id: NodeId, _addr: String) {}

    /// Recompute this env's own demultiplexed-inbox observability gauges
    /// (`Metric::DemuxQueuedFrames`/`Metric::DemuxQueuedBytes`, ADR 0026)
    /// into its metrics sink — a **no-op default**, for the identical
    /// additive reason [`metrics`](Self::metrics)/[`merge_peer`](Self::
    /// merge_peer) are: `SimEnv` (and any other non-`ProdEnv` implementor)
    /// keeps compiling and behaving identically without change, since it
    /// has no multiplexed-`Demux` inbox of its own to summarize. `ProdEnv`
    /// overrides this to read its own `Demux`'s current per-stream
    /// bookkeeping and `set` the two gauges — a pure read-then-set, no
    /// wall clock, no I/O, cheap enough to call on every metrics read
    /// (`ClientCtx::metrics_text`/`metrics_json`, `animusd`) rather than
    /// on the `Demux`'s own push/pop hot path.
    fn refresh_inbox_metrics(&self) {}
}

/// Convenience extension for spawning an `async` block without writing
/// `Box::pin` at every call site.
pub trait EnvExt: Env {
    /// Spawn an `async` block as a background task on this environment.
    fn spawn_task<F>(&self, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawn(Box::pin(fut));
    }

    /// [`Spawner::spawn_critical`] for an `async` block (issue #1220).
    fn spawn_critical_task<F>(&self, fut: F)
    where
        F: Future<Output = ()> + Send + 'static,
    {
        self.spawn_critical(Box::pin(fut));
    }
}

impl<E: Env> EnvExt for E {}

#[cfg(test)]
mod tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, AtomicUsize, Ordering};

    /// A deterministic, scripted [`Rng`] for testing `mint`'s draw shape —
    /// yields a fixed sequence of `u64`s, then falls back to a trivial
    /// incrementing counter once exhausted (so a test can script only the
    /// draws it cares about and let the rest be "whatever, just distinct").
    /// Atomics, not `Cell`, since [`Rng`] requires `Send + Sync`.
    struct ScriptedRng {
        script: Vec<u64>,
        pos: AtomicUsize,
        fallback: AtomicU64,
    }

    impl ScriptedRng {
        fn new(script: Vec<u64>) -> Self {
            ScriptedRng {
                script,
                pos: AtomicUsize::new(0),
                fallback: AtomicU64::new(0xF000_0000_0000_0000),
            }
        }
    }

    impl Rng for ScriptedRng {
        fn next_u64(&self) -> u64 {
            let i = self.pos.fetch_add(1, Ordering::Relaxed);
            if i < self.script.len() {
                self.script[i]
            } else {
                self.fallback.fetch_add(1, Ordering::Relaxed)
            }
        }

        fn fill_bytes(&self, dst: &mut [u8]) {
            for b in dst {
                *b = self.next_u64() as u8;
            }
        }
    }

    #[test]
    fn base64url_nopad_matches_known_vectors() {
        // RFC 4648 test vectors (base64url is identical to base64 except for
        // the last two alphabet characters, none of which these hit).
        assert_eq!(base64url_nopad(b""), "");
        assert_eq!(base64url_nopad(b"f"), "Zg");
        assert_eq!(base64url_nopad(b"fo"), "Zm8");
        assert_eq!(base64url_nopad(b"foo"), "Zm9v");
        assert_eq!(base64url_nopad(b"foob"), "Zm9vYg");
        assert_eq!(base64url_nopad(b"fooba"), "Zm9vYmE");
        assert_eq!(base64url_nopad(b"foobar"), "Zm9vYmFy");
    }

    #[test]
    fn base64url_nopad_never_emits_padding_or_standard_base64_chars() {
        let bytes: Vec<u8> = (0..=255).collect();
        let out = base64url_nopad(&bytes);
        assert!(!out.contains('='), "must be unpadded");
        assert!(!out.contains('+') && !out.contains('/'), "must be url-safe");
    }

    #[test]
    fn mint_produces_a_22_char_id_within_the_proposed_charset() {
        let rng = ScriptedRng::new(vec![0x1234_5678_9abc_def0, 0x0fed_cba9_8765_4321]);
        let id = NodeId::mint(&rng);
        assert_eq!(id.as_str().chars().count(), 22, "id: {id}");
        // Every minted id must independently pass `propose`'s own charset
        // check — a minted id that failed this would be silently invalid
        // wherever it later round-trips through `propose` (e.g. re-parsed
        // from a config file after being written there once).
        assert!(
            NodeId::propose(id.as_str()).is_ok(),
            "minted id {id} must satisfy NodeId::propose's charset"
        );
    }

    #[test]
    fn mint_is_a_pure_function_of_the_rng_draws() {
        // Same scripted draws in, same id out — minting itself has no hidden
        // state; determinism (under `SimEnv`) rests entirely on the `Rng`
        // seam being deterministic, not on anything in `mint`.
        let a = NodeId::mint(&ScriptedRng::new(vec![1, 2]));
        let b = NodeId::mint(&ScriptedRng::new(vec![1, 2]));
        assert_eq!(a, b);

        let c = NodeId::mint(&ScriptedRng::new(vec![1, 3]));
        assert_ne!(a, c, "a different draw must mint a different id");
    }

    #[test]
    fn many_mints_never_collide() {
        // Not a uniqueness *proof* (that's the registration CAS's job, ADR
        // 0040 Decision C) — just a sanity check that ordinary draws don't
        // trivially alias each other (e.g. an off-by-one in the byte
        // packing that silently discards entropy).
        let rng = ScriptedRng::new(Vec::new()); // pure fallback-counter draws
        let mut seen = std::collections::BTreeSet::new();
        for _ in 0..2000 {
            assert!(seen.insert(NodeId::mint(&rng)), "unexpected mint collision");
        }
    }
}
