# CLAUDE.md — animusd

This file provides guidance to Claude Code (claude.ai/code) when working in this crate.

## Purpose

The runnable AnimusDB node server — a **lib + bin**. `lib.rs` assembles a node
over `ProdEnv` (the first real use of the production seam): a control-plane Raft
(`animus-control`) for cluster metadata plus the CP data plane (`animus-cp-data`,
one leaderful Raft group per tablet) for linearizable reads/writes, fronted by
three wire edges (DynamoDB JSON/HTTP, a plain length-prefixed TCP client
protocol, and an admin/debug HTTP-JSON port with a web console). `main.rs` is a
thin CLI wrapper. `animus-cli` depends on this crate for the client protocol
types. v1 (ADR 0019) is **CP-only**; the leaderless AP `data`/`coord` roles are
gone. v1 is also **DynamoDB-only** (ADR 0053) — a CQL wire edge shipped for a
time and was dropped; retrievable from git history if ever revived.
Streams implementation notes: [`docs/streams-notes.md`](../../docs/streams-notes.md).

**This crate is exempt from the `disallowed_methods` half of the
determinism lint (ADR 0061 rung B5)** — `Cargo.toml`'s own `[lints.clippy]`
turns it off package-wide (lib, bin, every `tests/*.rs`, the bench), with
the reasoning in that file's comment: real time/`tokio::spawn`/real sockets
are this crate's entire job pre-Phase-C, and ~600 real call sites across 84
files made per-site `#[allow]`s a wall nobody would read rather than a
review aid. `disallowed_types` (HashMap/HashSet) is untouched and still
enforced here. This is documented, ADR-tracked debt, not a license to add
more real-time/spawn logic carelessly, and new code here should still
prefer `Env` methods where an `Env`-generic home is plausible.

**The exemption is no longer crate-wide.** ADR 0061 Phase C's closing rung
(the seventh 2026-08-28 amendment) put an explicit
`#[deny(clippy::disallowed_methods)]` on the `mod` declarations of the five
`E: Env`-generic client-path modules in `lib.rs` — `schema`, `read_path`,
`write_path`, `txn_coordinator`, `forwarding`. A lint attribute on a `mod`
declaration applies to that module's whole body, so the package-level allow
is overridden for all five: a reintroduced `Instant::now`, `tokio::spawn`
or `tokio::time::{sleep,timeout}` in any of them is a hard **build
failure**, not a review miss. (Verified as a negative control when the rung
landed, not assumed: a temporary `Instant::now()` added to `read_path.rs`
produced `error: use of a disallowed method` without even needing
`-D warnings`.)

This deny is what makes the determinism constraint compiler-enforced for
the node's brain. ADR 0061 Decision 1 originally expected that enforcement
from a crate boundary — moving `ClientCtx` into `animus-node` — and the
orphan rule blocked it (the sixth amendment); lint scope turned out to be a
real boundary too, and a cheaper one. The package-level allow now covers
only what genuinely is the process boundary: `lib.rs` itself, `dynamo.rs`,
the wire edges, the remaining background loops, and the test/bench targets.

**Narrow it further as more of this crate becomes seam-clean; never widen
it back to make a change compile** — that is precisely the hole this rung
closes. A module that has no live `tokio`/real-clock sites left earns its
own `#[deny(...)]` line. Five more leaf background-loop wrappers earned
theirs this way: `backup_completion`, `backup_janitor`, `index_backfill`,
`pitr_janitor`, `ttl_reaper` — each had its loop body moved to
`animus_node` in rung C2 (see each module's own map entry below) and is now
a thin, logic-free wrapper with zero `Instant::now`/`SystemTime::now`/
`tokio::time::*`/`tokio::spawn` sites of its own, verified by direct
inspection before the `#[deny(...)]` line was added. `segment_janitor`
deliberately did **not** get one — its replica-repair phase is real
placement/membership orchestration (a live `tokio::time::sleep`), not a
thin delegation — and stays under the package-level allow along with
`admin`, `backup_capture`, `backup_restore`, `client_ctx_host`, `console`,
`control_handle`, `dashboard`, `dynamo`, `dynamo_streams`, `http`, and
`import` (ADR 0068 §6, S-05 PR 2 — a real per-tablet `tokio::time::sleep`
loop, `backup_restore`'s own twin, not a thin delegation either). Eleven
modules now carry the narrower `#[deny(...)]`: the original five (`schema`,
`read_path`, `write_path`, `txn_coordinator`, `forwarding`) plus the five
leaf background-loop wrappers above, plus `index_drain` (issue #993,
2026-09-19) — not a rung C2 move (its five drain/seal/backfill arms stay
genuinely in this crate), but `pitr_seal_now`'s commit-wait loop was the
last raw `tokio::time` site in the file (its structural twin `seal_now`
had already been converted by PR #759); once fixed, the whole module had
zero remaining `Instant::now`/`SystemTime::now`/`tokio::time::*`/
`tokio::spawn` sites and earned the same enforcement.

**`lib.rs` is ~11,800 lines** (down from ~17,300 before ADR 0061 rung C5
step 2 split `impl<E: Env> ClientCtx<E>` into `schema.rs`/`read_path.rs`/
`write_path.rs`/`txn_coordinator.rs`/`forwarding.rs`, below) — grep for the
symbol, don't scroll. It also holds
in-crate `#[cfg(test)] mod`s that need private handles the `tests/` tree
can't reach — e.g. `confirm_futility_tests`
(issue #268 — the confirm-loop fast-fail regression, needing a raw
`CpGroup` + the `pub(crate)` `ClientCtx::cp_kind_eval_local` (retargeted
from the now-deleted `cp_kind_local`, ADR 0054 step 4b); `split_fence_tests`
and `hot_read_latch_tests` were deleted with their fence/latch subjects in
the ADR 0050 Train B rung-7 sweep). `kind_batch_signal_tests` is the newest
of these, but for a different reason than the others — it needs no bring-up
at all, only the private `classify_kind_batch_outcome`/`KindBatchSignal`
symbols (the pure predicate `poll_probe` calls; see that method's doc and
`docs/engineering-lessons.md`'s PR #334 entry for why an index-keyed
apply-time outcome needed a term check added). `index_drain.rs` has
another, `gsi_drain_cursor_tests`, and `dynamo.rs` another,
`stream_write_path_tests` (ADR 0042), for the same reason (see each file's
own entry below).

**Every in-crate bring-up retries the port-TOCTOU race (issue #278 item
3).** Since these mods can't reach `tests/support`, each hand-rolls its own
`free_addrs`/`single_node`-shaped fixtures — and each must independently
carry the bounded fresh-config retry documented in
`docs/engineering-lessons.md` (the same idiom every surviving `tests/
*_split*.rs`'s own `bring_up`/`bring_up_inplace` uses), or it panics
`AddrInUse` under `cargo test --workspace` contention. A
same-address restart (`gsi_drain_cursor_tests::
crash_mid_reconcile_recovers_without_skipping_or_corrupting_the_gsi`) instead
retries the rebind itself on a bounded deadline, mirroring
`tests/support/mod.rs::restart_same_addrs` — it can't reallocate ports since
reusing the captured config is the point of the test. **`tests/support/
mod.rs`'s own fresh-cluster bring-ups no longer do this at all (issue
#627)** — `bring_up_deadline`/`bring_up_deadline_tls`/`start_single_node`
bind every node's listeners on `:0` and hold them open before starting
anything, closing the port-TOCTOU (and a second, partial-start-then-
teardown hazard) structurally rather than retrying around it; see
`docs/lessons/testing/2026-09-20-allocate-test-ports-by-binding-and-holding-never-probe-and-release.md`.
These in-crate `#[cfg(test)] mod`s are unaffected by that fix (they still
can't reach `tests/support` at all) and still need their own bounded retry
exactly as before. **`tests/support/mod.rs`'s explicit-`--id` join helpers
join this list of structurally-fixed callers too (issue #1042)** —
`join_fresh_deadline`/`join_data_fresh_deadline` now pass `:0` addresses
straight to `Node::bind`/`Node::bind_data` (via `run_node_join`/
`run_node_data_join`) instead of pre-allocating with `free_addrs`, because
`run_node_join_with_settings`/`run_node_data_join_with_settings`'s own
explicit-`--id` path now binds before it durably claims `--id`'s
`NodeAddrs`, closing issue #406/#450's same-id-different-addrs
self-collision at the source. **Freezing an already-picked address set
across retries (the pre-#1042 shape) is not itself a fix for a
claim-before-bind ordering** — it only relocates the TOCTOU window from
"the picked port" to "the moment between picking it and durably claiming
it"; see `docs/lessons/testing/2026-09-28-freezing-a-port-set-across-
retries-only-relocates-the-toctou-bind-and-hold-before-claim.md`. The
self-minted-id join helpers (`join_allocated_fresh_deadline`/`join_data_
allocated_fresh_deadline`) deliberately still use `free_addrs` — that
path's own production ordering is unchanged (a self-minted id is claimed
before bind, same as before, since `NodeId::mint` needs no `Env` to run at
all), so it still needs a real, already-resolvable address up front, never
a literal `:0`.

## Cargo features: `server` and `embedded` (browser build)

The crate has two builds of one library. `Cargo.toml` documents the feature
wiring; the rules:

- **`server`** (default): everything above. Sockets, TLS, `ProdEnv`, the
  `animusd` binary, OpenTelemetry, signals, `tokio` `net`/`fs`/`signal`/
  `rt-multi-thread`/`time`. `cargo build -p animusd` is unchanged by the split.
- **`embedded`**: the in-crate `SimCluster` fixture (`sim_cluster.rs`,
  `sim_cluster_lsm.rs`) compiled outside `cfg(test)` and exposed as the public
  `embedded::EmbeddedCluster` (module doc in `src/embedded.rs`): `new`/`submit`/`submit_http` (console/admin API, ADR 0082 2026-10-31)/
  `poll`/`advance`/`run_request`/`crash`/`restart`/`partition`/`heal_all`/`grow`/
  `status`. `grow` returns `Err` while a node is down or partitioned (the fixture waits for every node to see the new member and would otherwise panic; lesson `docs/lessons/testing/2026-10-30-a-browser-build-turns-every-fixture-panic-into-a-dead-page.md`). The `animus-web` crate wraps it for the browser (ADR 0082). It pulls in `animus-sim` and `animus-control/sim-versions`. It builds
  for `wasm32-unknown-unknown`:
  `cargo check -p animusd --lib --no-default-features --features embedded --target wasm32-unknown-unknown`.
  `animus-env` gets `getrandom/js` on wasm32 (its `Cargo.toml`).
- **Embedded mode of the two web UIs** (ADR 0082, second 2026-10-31 amendment): when a host
  sets `data-embedded` on the UI document's `<html>` before its scripts run (the browser demo's
  `website/assets/demo-frame.js` does), `console.css`/`dashboard.css` hide the whole top bar
  (brand, logo, theme switch, the console's scope note, the dashboard's "no auth" banner, health
  pill, refresh controls; the elements stay in the DOM), `console.html`'s inline script and
  `dashboard_core.js` (`EMBEDDED`) skip reading/writing their theme key and wiring the switch (the
  host sets `data-theme` and keeps it current), and the dashboard defaults its auto-refresh to 2 s
  and skips polls while the host sets `data-embedded-hidden`. A host may call the global `loadAll()`
  to refresh the dashboard. Every rule is keyed on the attribute, so served normally nothing
  changes; keep it that way, and put any new "own chrome" element under the `html[data-embedded]`
  rules.
- At least one must be on (`compile_error!` in `lib.rs`); the in-crate **tests
  need `server`** (they use `ProdEnv`-typed pieces and cannot build with
  `--no-default-features`). Run the embedded tests with
  `cargo test -p animusd --lib --features embedded embedded`; `--features
  embedded` is not part of the default `gates` nextest run.

How the split is done (lesson: `docs/lessons/code-patterns/2026-10-30-gate-a-process-boundary-by-feature-not-by-rewriting-the-generic-core.md`):

- Server-only code carries `#[cfg(feature = "server")]` on **whole items or
  `impl` blocks**: `Node`/`BoundNode`/`BoundControlNode`/`BoundDataNode`, the
  `run_node*`/`start_cluster*`/`bind_cluster*` family, `serve_requests`/
  `handle_connection`, the TCP `serve`/`handle_conn` of `dynamo`/`admin`/
  `console`, `control_handle` (`AnimusdRelayClient`), `otel`, `import`,
  `control_recover`, `node_labels`, `backup_capture`, `backup_restore`, the
  concrete `execute_routed*`/`run_operation` and the concrete export/import/
  restore/tagging kickoffs in `dynamo.rs`, the `Fs`/`EncryptedFs`/`Cluster`
  variants of `SegmentStoreHandle`/`BackupStoreHandle` (their `S3(dyn
  SegmentStore)` variant stays, `SimCluster` uses it), and the tablet-host/
  txn-resolver/metrics loops. The generic `impl<E: Env, R: RelayClient>
  ClientCtx<E, R>`, `dispatch_item_op`/`dispatch_table_op`/`execute_item_op_as`,
  `GenericAdminHost`, `GenericConsoleBackend` and the `E: Env`-generic modules
  are **not** gated; they are the brain both builds share.
- `DefaultEnv` / `DefaultRelay` (type aliases in `lib.rs`) are what the bare
  `ClientCtx`/`CpGroup`/`ClusterEdgeState`/`CpRoute` mean: `ProdEnv` /
  `AnimusdRelayClient` with `server`, `SimEnv` / `SimRelayClient<SimEnv>` without.
  Without `server`, `TlsMaterial` is an uninhabited stand-in, `otel` is a two-
  function no-op, and `default_export_store_factory` always answers "not
  available" (there is no S3 transport).
- The embedded-only build `allow`s `dead_code`/`unused_imports`/`unused_variables`
  crate-wide (`lib.rs`, with a reason): it reaches a subset of the client path,
  and the server build's lint run covers dead code.
- Test-only helpers `SimCluster` needs (`CpGroup::{role_term, features,
  peer_applied_index, propose_freeze, commit_index, is_halted}`,
  `ClusterEdgeState::{replace_control, downgrade_control}`,
  `VersionState::set_profile`) are `cfg(any(test, feature = "embedded"))`.
  Their doc comments still say "`#[cfg(test)]`-only"; read that as "test or
  embedded".
- `change_consumer_loop` (GSI drain, stream/PITR seal arms, change-log trim) is
  generic over `E`/`R` and sleeps with `ctx.env.sleep`. `SimCluster` never spawns
  it (its tests drive each arm on demand); `EmbeddedCluster` spawns it on every
  node at construction, after `restart` and after `grow`, so GSI queries work.
- `tests/*.rs` are an explicit `[[test]]` list with `required-features =
  ["server"]` (`autotests = false`): **a new `tests/foo.rs` must be added to
  `Cargo.toml`** or it is not built.
- `animus-sim`'s `Simulator::set_trace_cap` (default: unbounded) bounds the
  `TraceEvent` history; `EmbeddedCluster::new` turns it off so a long-lived
  tab does not grow an event log.

## Module map (`src/`)

- **`lib.rs`** (~11,800 lines) — the node assembly: `Node`/`BoundNode`/
  `BoundControlNode`/`BoundDataNode`, `ClientCtx`'s struct definition and
  its `DataRole`/`CpGroup`/`CpRoute`/`ClusterEdgeState`/`SharedEngine`
  neighbors, the tablet-host reconciler and auto-split loops, the admin/
  metrics slice of `impl ClientCtx` (below), and the `ClientRequest`/
  `ClientResponse` wire types (re-exported from `animus-node`, above).
  `ClientCtx`'s other five method clusters live in their own files, listed
  next — see the sections below for the parts worth a contract.
- **`schema.rs`**/**`read_path.rs`**/**`write_path.rs`**/
  **`txn_coordinator.rs`**/**`forwarding.rs`** (ADR 0061 rung C5 step 2) —
  `impl<E: Env> ClientCtx<E>` split by concern, each file its own inherent
  `impl` block for the same type: schema-catalog DDL + tablet provisioning
  + split trigger + force-seal (`schema.rs`), linearizable + ADR 0055
  eventually-consistent reads (`read_path.rs`), kind-scoped writes +
  `poll_probe`'s confirm loop (`write_path.rs`), the 2PC coordinator
  (`txn_coordinator.rs`), and leader routing + one-hop forwarding +
  `cp_serve_forwarded`'s top-level dispatch (`forwarding.rs`, moved last
  since it calls into every other cluster by name). See this file's own
  ADR 0061 rung C5 step 2 entry, below, for the full method-by-method
  breakdown, the visibility-widening lesson, and what deliberately stayed
  in `lib.rs` instead.
- **`main.rs`** — thin CLI wrapper; dispatches the invocation modes (below) and
  wires `otel::init_tracing` + the Ctrl-C graceful-shutdown path.
- **`config.rs`** — (ADR 0073 P1-C: `ClusterConfig::from_json` `match`es on the peeked `"v"`, which stays required with no serde default; `tests/format_fixtures.rs` is per-version.) `ClusterConfig`/`RoleAddrs` (per-process deployment
  config; every entry names its own **`id: NodeId`** rather than deriving
  it from position — `from_json` hard-errors on a duplicate) and the
  **six-port stride** (ADR 0047 + ADR 0052 + ADR 0053: `base_port + 6*i +
  {internal,client,dynamo,admin,intra,console}` — `intra` at offset 4
  (the client/intra-cluster RPC port split), `console` at offset 5 (animusd
  console, ADR 0052's "AnimusDB Data Console" — a DynamoDB-shaped data app on its own
  port, deliberately separate from the operator dashboard the admin port
  serves; bound on combined/data-only nodes, never control-only, which
  hosts no CP-data tablet). `generate`/`generate_split` mint `"n{i}"`,
  **zero-padded** once the cluster has ≥ 10 nodes so lexicographic id order
  stays == numeric index order (`"n10" < "n2"` otherwise) — below that
  threshold ids stay the plain unpadded `"n{i}"` every existing test
  already assumes. **A future 8th port**: add the field to `RoleAddrs`
  first (no default), then let `cargo build -p animusd --all-targets`'s
  `error[E0063]: missing field` output enumerate every one of the ~60
  literal construction sites across `src/`+`tests/` — don't trust a grep
  pass to have found them all (see `docs/engineering-lessons.md`'s
  2026-08-19 "Code patterns" entry on this exact port addition). **Removing
  a field is the mirror**, and a regex-driven fixup script across the
  construction sites carries its own silent-corruption risk — see the
  2026-08-22 "Code patterns" entry (ADR 0053's `cql` port removal) on a
  field-name-keyed regex mangling unrelated `admin::Type`/`console::Type`
  module-path expressions into invalid syntax; always full-build immediately
  after, not just visually diff. **`dynamo_auth: Option<DynamoAuthConfig>`
  (ADR 0057)** is the client DynamoDB port's SigV4 credential store —
  `#[serde(default)]` so an absent section (every existing config)
  deserializes as `None`, but `ClusterConfig` itself derives no `Default`,
  so adding this field hit the exact same `error[E0063]` fan-out the port
  additions above describe: every `ClusterConfig { .. }` **literal**
  (`generate`/`generate_split`, and every `src/`+`tests/` fixture that
  builds one by hand rather than through those two constructors) needed
  `dynamo_auth: None,` added by hand, compiler-enumerated. `DynamoAuthConfig
  { credentials: BTreeMap<String, String> }` (`access_key_id →
  secret_access_key`) — `ClusterConfig::from_json` calls
  `DynamoAuthConfig::validate()` on a present section (empty credentials is
  a load-time error, the same `serde_json::Error::custom` idiom the
  duplicate-node-id check uses). Threaded from there down to `ClientCtx::
  dynamo_auth` (an `Option<Arc<BTreeMap<String, String>>>`, cheap to clone
  onto each connection) via `spawn_common_tail`'s own new trailing
  parameter — every `start_with_growth`/`start_data_with_growth` /
  `start_cluster_inner` layer that assembles `ClientCtx` gained the same
  trailing `dynamo_auth` knob, mirroring the `quiesce_after`/
  `ttl_sweep_interval` layered-wrapper convention: outer wrapper methods
  default it to `None`, and a caller that needs it set
  (`run_node_with_streams_quiesce_and_ttl_sweep_interval` reading
  `ClusterConfig::dynamo_auth`, `run_node_data`/`run_node_data_join`'s data-
  only duals, `main.rs`'s `--dynamo-auth`-fed config-less paths) calls the
  innermost layer directly rather than growing every wrapper's arity.
  `BoundControlNode::start_control_with` hardcodes `None` at its own
  `spawn_common_tail` call — a control-only node never binds the dynamo
  listener, so nothing there would ever read the field.
- **`cluster_settings: Option<ClusterSettings>` (S-06)** — cluster-wide
  operational knobs (auto-split, quiesce, orphan-sweep, stream-seal)
  reachable from a config file on every real deployment shape
  (`--config`/`--node`, `animusd control`, `animusd data --config`), not
  just `--cluster N`'s dev-only in-process CLI flags — the gap the root
  `CLAUDE.md`'s auto-split entry and ADR 0034/0040/0048's amendment notes
  describe. `ClusterSettings`'s seven fields mirror their CLI flags
  field-for-field (a `_secs` field is the flag's raw seconds value, never a
  `Duration`), each independently `#[serde(default)]`, and its own doc
  comment has the full per-field applicability table (a data-only node
  ignores `orphan_sweep_after_secs`/`stream_retention_secs`; a control-only
  node acts on `orphan_sweep_after_secs` alone). `main.rs`'s
  `resolve_cluster_settings` merges this section against whatever CLI flags
  the invocation actually gave, field by field — the same "specify it one
  way, not both" hard-error contract `apply_dynamo_auth_flag` uses for
  `dynamo_auth`, not a silent precedence rule; the merge is per-field, so an
  operator may still set *different* knobs on each side. This is
  `--config`/`--node`'s and `animusd data --config`'s only route to
  auto-split at all (previously reachable solely via `--cluster N`), and
  the config-file route that finally lets `animusd data --config` reach
  quiescence too (see the Quiescence section below, and `start_data_with_
  growth`'s own new `quiesce_after` parameter). Adding this field hit the
  identical `error[E0063]` fan-out `dynamo_auth` describes just above —
  ~55 `ClusterConfig { .. }` literals across `src/`+`tests/` needed a
  `cluster_settings: None,` line, again compiler-enumerated rather than
  grepped.
- **`control_handle.rs`** — the `ControlHandle` seam (ADR 0035 PR1):
  `Local(RaftNode<ProdEnv>)` for a node with real control Raft, vs.
  `Remote(RemoteControlClient)` for a data-only node reaching a separate control
  deployment over the network. `metadata_cached()` vs. `metadata_fresh()`
  freshness contract lives here. **`ControlHandle`/`RemoteControlClient`
  themselves moved to `animus_node::control_handle` whole (ADR 0061 rung
  C3c)**, genericized over `E: Env`/`R: RelayClient` — this file is now
  just two crate-local type aliases (`ControlHandle = animus_node::
  control_handle::ControlHandle<ProdEnv, AnimusdRelayClient>`, and
  `RemoteControlClient`'s dual) plus `AnimusdRelayClient`, the zero-sized
  `animus_node::host::RelayClient` implementor `RemoteControlClient::
  metadata_fresh` relays its `Status` fetch through — a thin wrapper over
  this crate's own **unchanged** `relay_request_with_timeout` (still a
  fresh `TcpStream` dial on the `intra`/`client` ports, still
  `tokio::time::timeout`-bounded, which stays here since `animus-node`
  cannot name it at all — no `tokio` dependency, and its `disallowed_
  methods` lint would refuse the call even if there were). Every
  pre-existing `ControlHandle`/`RemoteControlClient` call site in
  `lib.rs`/`admin.rs` compiles unchanged against the aliases; the two real
  `RemoteControlClient::new`/`with_mirror` construction sites in `lib.rs`
  gained two new arguments (`AnimusdRelayClient`, `CLIENT_TIMEOUT`), since
  the constructor is now generic over the relay implementor and takes its
  own transport timeout explicitly (only this crate knows that value —
  `animus-node` doesn't duplicate the constant). See `animus-node/
  CLAUDE.md`'s own C3a/C3b/C3c entry for the full design, including why
  the move was clean (every field on both types was already plain data or
  `E`-generic) rather than a generic-ification-in-place.
- **`write_frame`/`read_frame`** keep their `TcpStream` signatures here
  (ADR 0061 rung C3a) but now call straight into `animus_node::codec`'s
  pure `encode_client_frame`/`frame_payload_len`/`decode_client_frame` for
  the length-prefix arithmetic, the `MAX_FRAME_LEN` bound check, and the
  `serde_json` encode/decode — only the actual socket reads/writes stay
  here. `MAX_FRAME_LEN` itself is now `pub use animus_node::MAX_FRAME_LEN`
  (re-exported at this crate's root, so every existing
  `crate::MAX_FRAME_LEN`/`animusd::MAX_FRAME_LEN` reference kept compiling
  unchanged).
- **`topology`/`decide` moved to `animus-node`** (ADR 0061 rung C1) — pure,
  side-effect-free routing decisions (`decide_cp_route`, `tablet_for_key`,
  `format_not_leader_refusal`/`parse_not_leader_refusal`) and decision
  predicates (`frozen_refusal`, `read_should_retry`, `align_split_key`,
  `byte_weighted_median`,
  `other_tablet_replica_addr`/`decide_forward_retry`), respectively — moved
  verbatim into the `E: Env`-generic `animus-node` crate, visibility widened
  `pub(crate)` → `pub` since a crate boundary now sits where an in-crate
  module boundary used to. `lib.rs` re-exports both at this crate's own
  root (`pub use animus_node::{decide, topology};`), so every existing
  `topology::decide_cp_route`/`decide::frozen_refusal` call site kept
  compiling unchanged. `decide`'s predicates (originally lifted out of
  `impl ClientCtx` by ADR 0061 Phase A rung A6) take primitive facts
  (`is_frozen: bool`) rather than `&CpGroup` — the caller in `lib.rs` still
  reads those fields off the real `ProdEnv`-backed handle immediately
  before calling in, since `CpGroup` can't be constructed without bring-up.
  **`decide::confirm_wait_is_futile` (moved here alongside the rest) was
  deleted by issue #971** — its `!is_leader()` clause was unsafe for every
  one of its callers (issues #911, #967, #971); the leadership-independent
  replacement, `kind_batch_confirm_superseded`, stayed in `animusd::lib`
  rather than moving to `animus-node`, since every one of its own callers
  is itself `animusd`-local. **Confirm loops decide via `kind_poll` (issue #1308): one
  `engine_applied_index` sample feeds both the confirm classification and the superseded
  proof; a second fresher sample double-applies a just-applied write.** `confirm_futility_tests`
  (in-crate here, real-socket, `#[tokio::test(flavor = "multi_thread")]`)
  proves the wired end-to-end fast-fail behavior through a real `CpGroup`
  propose/apply/poll round trip with timing assertions, not a predicate in
  isolation — `kind_batch_confirm_superseded`'s own direct truth-table
  unit tests (`kind_batch_confirm_superseded_tests`, `animusd::lib`) cover
  the predicate itself. See `animus-node/CLAUDE.md` for the full module
  docs, now maintained there instead of here.
- **`ClientRequest`/`ClientResponse`/`Surface`/`surface_of`/
  `is_relayable_command`, plus the plain-data types they embed
  (`KindWriteOp`/`PendingKindWrite`/`TxnTableWrite`/`TxnPrecondition`/
  `TxnWriteCondition`), moved to `animus-node` too** (ADR 0061 rung C1,
  same PR as the `topology`/`decide` move) — re-exported at this crate's
  root the same way, so `dynamo.rs`'s `use crate::{ClientCtx, CpGroup,
  KindWriteOp, ...}` and every other bare/`crate::`-qualified reference
  kept compiling unchanged. `is_relayable_command` was also rewritten from
  a non-exhaustive `matches!` to an exhaustive `match` in the same move —
  see `animus-node/CLAUDE.md`'s own entry on that hardening.
  `ListenerKind` (the listener-*identity* type, distinct from `Surface`'s
  reachability *classification*) stayed here — it is `ProdEnv`-adjacent
  (which real socket a connection came in on), not pure. `ClientCtx` and
  `handle_request` have **not** moved (rung C5 step 3, not yet done) —
  `cp_serve_forwarded` (now in `forwarding.rs`, see below)'s gating match
  takes a type (`ClientRequest`) defined in a different crate; see
  `animus-node/CLAUDE.md`'s note on why "grep every gating site" now spans
  that boundary until step 3. **Hardened (a small follow-on to C1, independent of
  C5)**: the match is now exhaustive — every `ClientRequest` variant that
  reaches no real handling above is named explicitly in one final arm
  (grouped by why each is never a legitimate forwarded payload), replacing
  the `_ => ClientResponse::Error("unexpected forwarded request")`
  wildcard that used to catch a missed variant with zero compiler signal,
  the exact hazard the root `CLAUDE.md`'s "grep every gating match site"
  warning describes. A future 29th `ClientRequest` variant is now a
  compile error here until someone deliberately gives it a real arm or
  adds it to that final list — the cross-crate *grep* is still required
  (nothing links the two crates' files together), only the *silent-miss*
  failure mode is gone. Regression:
  `tests/intra_port_split.rs::cp_serve_forwarded_refuses_every_never_forwarded_variant`
  (a live single-node cluster, since building a bare `ClientCtx` outside a
  real bring-up isn't practical here — see this crate's own Tests section).
- **`CpGroup`/`SharedEngine`/`ClusterEdgeState`/`CpRoute`/`ClientCtx` are now
  generic over `E: Env` (ADR 0061 rung C5 step 1)** — still entirely
  in-crate, nothing moved. Each is `<E: Env = ProdEnv>`: a **default type
  parameter**, not a rename-plus-alias, so every pre-existing bare
  reference across this crate (`spawn_common_tail`'s params, `admin.rs`,
  `dynamo.rs`, the background loops, `tests/`) keeps compiling unchanged —
  the definition-site default is this rung's analogue of the type-alias
  containment C3c used for `ControlHandle`. `ClientCtx`'s own `control:
  ControlHandle` field deliberately stays the crate's fixed `ProdEnv`-bound
  alias (not `ControlHandle<E>`) — nothing in `ClientCtx`'s two `impl`
  blocks reads it through anything `CpGroup`/`SharedEngine`-shaped, so
  genericizing it would add a second, unused generic parameter for no
  benefit. **Gotcha a reviewer will hit immediately**: a default type
  parameter resolves to its **default**, never to an enclosing generic
  scope's own parameter, in any position it is *elided* — inside `impl<E:
  Env> ClientCtx<E>`, a bare `&CpGroup` in a method signature means
  `&CpGroup<ProdEnv>`, not `&CpGroup<E>`, and produces a plain `E0308`
  mismatch against a `CpGroup<E>` value (verified empirically before
  relying on it — see `docs/engineering-lessons.md`). Every signature
  inside `ClientCtx`'s two `impl` blocks that names `CpGroup`/`CpRoute`
  explicitly is therefore spelled `<E>`; **match/pattern positions and
  value construction did not need this** (they infer from the
  already-typed scrutinee/call arguments), which is why the ~60
  `CpRoute::Local(leader)`-shaped match arms across those two `impl`
  blocks needed zero changes. Three call chains cross into sibling
  functions that also had to gain `<E: Env>` for the whole crate to
  compile: `index_drain::{seal_now, pitr_seal_now, hot_read,
  clear_backfill_cursor}`, `dynamo::{kind_write_item_at_leader,
  eval_kind_txn_write, collection_bytes_at_leader}`, and this crate's own
  `median_split_key`. Every one of these seven is a signature-only change;
  no call-site logic moved. `DataRole` (holding `rmw_lock`,
  `segment_store`/`backup_store`, etc.) needed **no** change at all — none
  of its fields are `E`-typed, so it stays fully concrete and
  `ClientCtx<E>.data: Option<DataRole>` is untouched; `kind_write_item_
  at_leader`'s `rmw_lock` acquire/release span (scoped to read+evaluate
  only, issue #285) is unchanged byte-for-byte. `handle_request` and moving
  `ClientCtx` itself out of this crate are still rung C5's remaining work
  (step 3, below the next entry).
- **`impl<E: Env> ClientCtx<E>` split into five submodules (ADR 0061 rung
  C5 step 2)** — `lib.rs`'s two `impl` blocks (6,287 lines, 97 methods per
  the ADR's fifth 2026-08-28 amendment) held every `ClientCtx` method in
  one place; each of the five clusters that amendment identified is now
  its own file, each with its own `impl<E: Env> ClientCtx<E> { .. }`
  block — Rust allows a type's inherent `impl` to be split across modules
  in the same crate, so this was a mechanical, behavior-preserving
  relocation (doc comments, attributes, and bodies moved verbatim; no
  logic changes, no merged/split methods). Moved in the ADR's suggested
  order, one commit per cluster: **`schema.rs`** (18 methods — schema-
  catalog DDL proposals, tablet provisioning/serveability wait, node
  registration, table/tablet drop, split trigger, force-seal, stream
  growth, backfill-cursor clearing: `propose_schema`, `provision_tablet`,
  `await_table_serveable`, `watch_metadata`, `register_node`,
  `drop_table*`, `trigger_split`, `force_seal_tablet`,
  `force_pitr_seal_tablet`, `grow_stream*`, `clear_backfill_cursor*`,
  `read_stream_hot_records`, plus their private helpers); **`read_path.rs`**
  (21 methods — `cp_read`, `cp_read_snapshot`, `cp_scan`/`cp_scan_kind*`,
  and the ADR 0055 eventually-consistent-read fast path:
  `cp_read_eventual*`, `cp_scan_*_eventual`, `cp_stale_local`,
  `cp_stale_forward_target`, `relay_stale_read`, `record_eventual_read`,
  `cp_get_local_resolving`, `confirm_or_push`, `cp_get_local_snapshot`,
  `cp_scan_local`, `cp_scan_kind_local`, `cp_get`); **`write_path.rs`**
  (13 methods as moved, now 11 — `seed_rows_local`/`seed_child_rows` were
  deleted with the copy-based split-build driver in the copy-split-deletion
  endgame's Layer B1: `cp_kind_write_item`, `cp_kind_write_raw*`,
  `cp_kind_local`, `poll_probe`, `cp_batch_local`/`cp_batch_propose`,
  `cp_put_local`/`cp_delete_local`);
  **`txn_coordinator.rs`** (14 methods — the 2PC coordinator:
  `txn_stage_local`, `txn_prepare*`, `txn_decide_anchor`,
  `txn_resolve_participant`, `txn_status`, `txn_record_view`,
  `txn_verify`, `recovery_resolve`, `record_recovery_metric`,
  `split_group`, `check_preconditions`, `txn_recover`, `cp_txn`); and
  **`forwarding.rs`**, moved last per the ADR's own ordering rationale
  since `cp_serve_forwarded` calls into every other cluster by name so its
  callees needed stable homes first (17 methods — `cp_route`,
  `resolve_cp_route`, `tablet_for`, `cp_leader_hint`, `cp_forward_target`,
  `not_leader_refusal`, `other_tablet_replica_addr`, `cp_forward`,
  `forward_to_tablet_leader`, `relay`, `cp_serve_forwarded`, and the
  route/intra-addr accessors `route_addr`/`route_snapshot`/
  `control_leader_hint`/`intra_addr`/`intra_route_snapshot`/
  `intra_control_leader_hint`). Per the ADR's minimal cut, the **admin/
  metrics slice stayed in `lib.rs`** (9 methods: `metrics_text`,
  `metrics_json`, `stream_change_rates`, `metrics_history`,
  `admin_drain`, `admin_add_member`, `admin_remove_member`,
  `admin_add_control_member`, `admin_remove_control_member`) — nothing in
  the DynamoDB wire path or a `SimCluster` reaches them, and they have
  their own real-socket coverage; so did a handful of small,
  genuinely-crate-wide accessors that don't belong to any one cluster
  (`effective_metadata`, `metadata_fresh`, `data` — `data_opt` also lived
  here at the time, since deleted as dead code, W-10 — and
  `not_leader_error`) — moving them into one cluster would only have
  forced the identical `pub(crate)` widening onto them with no locality
  benefit, since `admin.rs`/`dynamo.rs`/`backup_capture.rs`/
  `backup_restore.rs`/`client_ctx_host.rs`/`dynamo_streams.rs`/
  `index_drain.rs` and every one of the five new clusters all call them.
  **The visibility lesson (mechanical, not a design call)**: Rust's
  privacy rule is "visible in the defining module and its descendants,"
  never ancestors or siblings — so a method that used to be a bare `fn`
  (visible everywhere in the crate, since every module here is a
  descendant of the `lib.rs` root) had to widen to `pub(crate)` the
  moment it moved into a child module (`schema`/`read_path`/etc.) *and*
  gets called from a sibling (another one of the five, or `dynamo.rs`/
  `admin.rs`) or from code that stays in the parent (`lib.rs` itself:
  `handle_request`, the admin methods, an in-crate `#[cfg(test)] mod`,
  background-loop free functions). Conversely, a method that stays
  private and lives in `lib.rs` (`CpGroup`'s own methods, free functions,
  constants) needed **no** widening to stay callable from the five new
  child modules — a parent's private items remain visible to every
  descendant, so this direction was already free. 30 methods widened
  from private to `pub(crate)` across the five clusters for this reason
  (see each cluster's own commit message for the exact list and why);
  `docs/engineering-lessons.md` has the general-purpose version of this
  lesson. Each module's `use` list is explicit (traced via `cannot find`
  compiler errors from a temporary `use crate::*;`, then narrowed) rather
  than a blanket glob-import, per this rung's own "keep each module's use
  list tight" instruction. Two extraction-tooling gotchas worth recording
  for anyone repeating this kind of split: a multi-line attribute (e.g.
  `#[tracing::instrument(\n    name = "...",\n)]`) and a single-line
  attribute followed by a trailing `// comment` (`#[allow(clippy::
  too_many_arguments)] // mirrors ...`) both need bracket-aware scanning
  to find their true start when walking upward from a `fn` signature — a
  naive "stop at the first line not starting with `///`/`#[`" heuristic
  leaves the attribute orphaned above the *next* function once the one it
  belonged to is extracted, which compiles as a **different**,
  non-obviously-related error (`error: expected item after attributes`,
  or a phantom `too_many_arguments` clippy failure on the wrong function)
  rather than something that points at the actual mistake.
- **`ClientCtx<E, R>` gains `R: RelayClient` (ADR 0061 rung C5 step 3a, the
  sixth 2026-08-28 amendment)** — `control` was the crate's fixed
  `ProdEnv`/`AnimusdRelayClient`-bound `control_handle::ControlHandle`
  alias; it is now the *generic* `animus_node::control_handle::
  ControlHandle<E, R>`, since `schema.rs`'s `watch_metadata` and
  `forwarding.rs`'s leader routing both read `self.control` from inside a
  `ClientCtx<E, R>`-generic `impl` block. `ClientCtx<E: Env = ProdEnv, R:
  RelayClient = AnimusdRelayClient>` — the same default-type-parameter
  technique step 1 used for `E` alone, so every pre-existing bare
  `ClientCtx` reference keeps compiling unchanged. All **six** `impl`
  blocks (`lib.rs` and the five split modules) became `impl<E: Env, R:
  RelayClient> ClientCtx<E, R>`, not just the two that read `self.control`
  directly — `forwarding.rs` calls into all four siblings by name, and
  `lib.rs`'s own admin/metrics slice is called from several of them, so the
  bound has to be uniform for the call graph to typecheck generically.
  **Three things this rung had to get right that a mechanical
  find-and-replace would have missed**:
  - **The elision gotcha bites the pattern match, not just signatures.**
    `schema.rs`'s `let ControlHandle::Local(raft) = &self.control else {
    .. }` used to match against `crate::ControlHandle` (this crate's own
    concrete alias); inside a `ClientCtx<E, R>`-generic body that alias
    resolves to its own default (`ControlHandle<ProdEnv,
    AnimusdRelayClient>`) and fails to match a `ControlHandle<E, R>`
    scrutinee for generic `E`/`R` — a plain `E0308` mismatch, confirmed
    with a two-line scratch program before touching the real file (see
    `docs/engineering-lessons.md`). The fix imports `animus_node::
    control_handle::ControlHandle` directly (the *generic* enum) under the
    same name, shadowing the crate alias import in that one file — every
    other file keeps using the concrete `crate::ControlHandle` for its own
    (still-concrete) uses.
  - **`RelayClient` needed `Clone + Send + Sync + 'static` added as
    supertrait bounds** (`animus-node::host`), mirroring `Env`'s own
    supertrait shape. Without it, `ClientCtx<E, R>`'s `#[derive(Clone)]`
    and `txn_coordinator.rs`'s one `env.spawn_task` capturing a cloned
    `ClientCtx` (see step 3b below) don't typecheck for a *generic* `R` —
    only the one concrete implementor that exists today
    (`AnimusdRelayClient`, a zero-sized type that already trivially
    satisfied all four). The alternative — bounding just the one `impl`
    block that needs it — was rejected: `txn_status` (needing the bound)
    and `cp_read` (not needing it) live in different files but are called
    from each other's callers' generic scope, so the bound would have had
    to cascade through most of the five-module call graph anyway.
  - **A `Self`-free associated function breaks type inference for `R`.**
    `ClientCtx::cp_kind_local(leader, ..)` (no `&self`, called from three
    sites in `dynamo.rs`/`lib.rs`'s in-crate tests) has nothing in its
    arguments that pins down which `R` to use once `R` is a real generic
    parameter, not a `_`-inferred default — `error[E0283]: type
    annotations needed`. Fixed with an explicit turbofish
    (`ClientCtx::<E, R>::cp_kind_local(..)` inside a generic caller,
    `ClientCtx::<ProdEnv, AnimusdRelayClient>::cp_kind_local(..)` inside a
    concrete-`ProdEnv` test) at each of the three call sites — the compiler's
    own suggested fix. Any other `Self`-free `ClientCtx` associated
    function reached the same way would need the same treatment.
  Four free functions taking `ctx: &ClientCtx<E>` explicitly (mirroring
  step 1's own "three call chains cross into sibling functions" note) also
  gained the `R` parameter: `dynamo::{kind_write_item_at_leader,
  eval_kind_txn_write}`, `index_drain::{pitr_seal_now, seal_now}` — none of
  the four reads `ctx.control`, they just need the signature to match their
  now-`ClientCtx<E, R>`-generic callers in `write_path.rs`/
  `txn_coordinator.rs`/`schema.rs`/`forwarding.rs`.
- **The 91 raw `tokio` sites the sixth amendment counted are converted
  (ADR 0061 rung C5 step 3b)** — every `tokio::time::{Instant::now,sleep}`
  in `schema.rs`/`read_path.rs`/`write_path.rs`/`txn_coordinator.rs`/
  `forwarding.rs` becomes `self.env.now()`/`self.env.sleep(..)` (a bare
  `deadline = tokio::time::Instant::now() + X` becomes `self.env.now().
  saturating_add(X)` — `Nanos` has no `Add<Duration>` impl, only the
  `saturating_add`/`duration_since` shape `animus-cp-data::
  cluster_segment_store`'s own deadline loops already use). Verify with
  `grep -nE "tokio::(time|spawn|select)"` over the five files — it returns
  nothing (comments referencing the pre-conversion shape by name are the
  only remaining hits). **Four sites needed more than the mechanical
  substitution**:
  - **`schema.rs`'s `WatchMetadata` long-poll's bare `tokio::select!`**
    (racing the metadata watch against the server-side timeout) has no
    `Env` equivalent — replaced with `futures::future::select(watch.
    changed(last_seen), self.env.sleep(WATCH_METADATA_SERVER_TIMEOUT))`,
    the same shape `animus-cp-data::cluster_segment_store`'s own
    relay-correlation race already uses. Both arms are `Unpin` without
    `pin_mut!` (`MetadataChanged` is a plain, non-self-referential struct;
    `env.sleep` is `async_trait`-boxed) — whichever resolves first is
    discarded either way, preserving the exact "change or timeout,
    whichever first" semantics.
  - **`txn_coordinator.rs`'s awaited-branch `tokio::time::timeout`**
    (bounding `resolve_all_parallel` by `TXN_RESOLVE_ALL_AWAIT_BUDGET`)
    became the same `futures::future::select` shape, `Box::pin`ning the
    resolve future first since an `async move` block capturing locals
    across `.await` is not `Unpin` in general (unlike the plain-struct
    `MetadataChanged` above) and `select` requires both arms to be.
  - **`txn_coordinator.rs`'s fire-and-forget `tokio::spawn`** became
    `self.env.spawn_task(..)` (needs `use animus_env::EnvExt;` — the trait
    providing `spawn_task` must be in scope, unlike the supertrait methods
    `E: Env` already brings in). Under `ProdEnv` this is `tokio::spawn`
    underneath, so the detached, fire-and-forget lifetime is unchanged: the
    call still returns immediately and the resolve either completes or is
    dropped on process exit, with no handle kept either side of the
    conversion.
  - **Two `tokio::time::Instant::now().elapsed()` reads** (a forwarded
    2PC-recovery caller's clock-skew fallback, `txn_coordinator.rs`) had no
    literal translation — `Nanos` has no `elapsed()`. The original measured
    the near-zero gap between minting an `Instant` and immediately reading
    it back (not any real wait — `Instant::now()` then `.elapsed()` on the
    same expression), so the faithful equivalent is two back-to-back
    `self.env.now()` reads and `Nanos::duration_since`'s own saturating
    subtraction, reproducing the identical near-zero result rather than
    "fixing" what reads like a pre-existing latent bug (this comparison's
    `now_ms` ends up far below the `wall_ms`-scale threshold it's checked
    against either way) — an incidental bug gets its own PR, never a
    drive-by fix bundled into a testability rung.
  **A subtler bug this rung's own mechanical pass introduced and had to
  catch by building, not by inspection**: seven `write_path.rs` functions
  (`poll_probe`, `cp_batch_local`, `cp_batch_propose`, `cp_put_local`,
  `cp_delete_local`, `cp_kind_local`, `seed_rows_local`) take `leader:
  &CpGroup<E>` with **no `&self`** at all (per step 1's own doc, above) —
  a blind `tokio::time::Instant::now()` → `self.env.now()` regex on the
  whole file compiles only in files where *every* site happens to be
  inside a `&self` method, and silently produces `error[E0425]: cannot
  find value \`self\`` everywhere it isn't. The fix reads `leader.env()`
  instead (a private `CpGroup<E>` accessor already visible to this
  descendant module, unchanged from step 1) — every regex-driven or
  find-and-replace conversion pass over this crate needs a `cargo build`
  immediately after, function-signature-aware, not a visual diff; see
  `docs/engineering-lessons.md`.
- **`client_ctx_host.rs`** (new, ADR 0061 rung C2) — `ClientCtx`'s `impl`
  blocks for `animus-node`'s three host-capability traits
  (`ControlLeaderHost<ProdEnv>`/`BackupObjectStore`/`TtlScanHost` — see
  that crate's own `host` module doc for the shape and why three, not
  one). Every method here is a **thin, logic-free delegation** —
  `self.edge.leader_handle()`, `self.backup_store.put(..)`, one call into
  `dynamo::kind_write_item_at_leader` — nothing is decided here that
  wasn't already decided by an existing `ClientCtx`/`CpGroup`/
  `BackupStoreHandle` method. **`BackupObjectStore`'s four methods always
  answer `Some(..)` now (W-10)** — `self.backup_store` is provisioned on
  every node shape (see `ClientCtx::backup_store`'s own doc), so the
  `self.data_opt()?` early-return this impl used to open with is gone;
  the trait itself stays `Option`-returning for a genuinely store-less
  host (`animus_node::backup_janitor`'s own `ControlOnlyStore` test
  double). This is the seam that let five of
  the six leaf background loops (`ttl_reaper.rs`, `index_backfill.rs`,
  `backup_completion.rs`, `backup_janitor.rs`, `pitr_janitor.rs` — each
  now a thin wrapper into `animus-node`, see their own entries below) move
  without `ClientCtx` itself moving, which doesn't happen until rung C5.
- **`dynamo.rs`** (~59 KB) — the DynamoDB JSON-over-HTTP edge; the `GET /metrics`
  route (ADR 0015) shares this listener. `dispatch` also forwards a
  `DynamoDBStreams_20120810.*` target to `dynamo_streams::execute_as`
  (below) — the two services share one listener/port. **SigV4 enforcement
  (ADR 0057, hardened by ADR 0066 S-02 step 3) lives in `handle_conn`,
  ahead of `dispatch`** — after the `GET /metrics` special case, before
  every other request reaches `dispatch`/`execute_routed_as`: whenever
  `ctx.dynamo_auth` is `Some` **or** `ctx.has_catalog_credentials()`
  answers `true` (the replicated credential catalog's own lock-free fast
  path — see `authz.rs`'s own entry below), `ctx.env.wall_now()` supplies
  "now" (never `SystemTime::now()`, ADR 0051 discipline) and is handed
  straight into `animus_node::sigv4_gate::merged_sigv4_gate(&request,
  &catalog, ctx.dynamo_auth.as_deref(), now_epoch_ms)` — the
  build-`SigV4Request`-then-verify sequence, now merged against **both**
  credential sources (the replicated catalog first, the static bootstrap
  map only when the catalog has no row at all for that access key id,
  ADR 0066 §3/§4), still lives in `animus-node` and is still pure; this
  connection handler does only the clock read, a `Metadata::default()`
  vs. a real `ctx.effective_metadata()` clone (gated on the same fast-path
  flag, so an empty catalog costs nothing new), and the response-shaping
  on failure/metrics-bumping on success (`Metric::AuthRotatedSecretUsed`
  when the caller's previous secret matched during a rotation grace
  window; `Metric::AuthUnknownKey` on `SigV4Error::UnrecognizedClient`). A
  verification failure short-circuits straight to a `400` with the
  AWS-faithful `com.amazon.coral.service#...` body (`sigv4_error_body`,
  rendered via `serde_json` rather than `WireError::to_json`'s
  DynamoDB-namespace prefix — a different `__type` namespace entirely). A
  successful verification resolves an `authz::Principal` (`Unrestricted`
  for the static bootstrap credential or auth-disabled; `Scoped{
  access_key_id, region, policy}` for a catalog match) threaded down
  through `dispatch`/`execute_routed_as`/`execute_as`/`run_operation` to
  the allow-list check (`authz.rs`, below). This gates the item API **and**
  Streams (both flow through `execute_routed_as`), and is deliberately
  **not** inside `execute_routed_as` itself: that function is also the
  admin dashboard's `POST /admin/data/dynamo` proxy's single dispatch
  point (ADR 0021), which must stay unauthenticated (ADR 0020's
  trusted-operator-network posture) — gating inside it would silently
  re-gate that surface too, so every such internal caller instead calls
  the unrestricted-`Principal`-defaulted `execute_routed`/`dynamo_streams::
  execute` wrappers, unchanged in signature from before this ADR. Neither
  `ctx.dynamo_auth` nor the catalog fast path being set skips the whole
  block — zero-cost and behavior-identical to pre-ADR-0057. `http.rs`'s
  `HttpRequest::headers` (every header, lowercased, repeats comma-joined —
  added by ADR 0057) is what makes the `SigV4Request` buildable at all; a
  `SignedHeaders` list can name any header, not just the three this crate
  used to retain.
- **`authz.rs`** (ADR 0066 §5/§6, S-02 step 3) — the per-key allow-list
  enforcement `run_operation`/`dynamo_streams::run_operation` check after
  the SigV4 gate resolves a `Principal`, before dispatching: `classify(op:
  &Operation) -> (&'static str, OpClass)` is an **exhaustive** match (no
  wildcard) over every wire operation, pinned by `authz::tests::
  every_operation_classifies_per_adr_0066_decision_1`; `authorize_op`
  resolves each operation's table(s) the same way (also exhaustive) and
  calls `authorize`/`authorize_each_table`/`authorize_unscoped` against
  the `Principal`'s own `Policy`. `BatchGetItem`/`BatchWriteItem`/
  `TransactGetItems`/`TransactWriteItems` are deliberate no-ops in
  `authorize_op` — each checks every one of its own tables **inside its
  own handler**, before any of that request's work runs, so a request
  spanning an allowed and a denied table is rejected whole (`dynamo.rs`'s
  `BatchWriteItem` arm and `run_transact`/`run_transact_get` each call
  `authz::authorize_each_table` up front). `RestoreTableFromBackup`/
  `RestoreTableToPointInTime` check the **target** table (reusing
  `Operation::table()`'s own pre-existing convention); `DescribeBackup`/
  `DeleteBackup` (ARN-keyed) resolve the checked table from
  `BackupRow::table`; `ListBackups`/DynamoDB Streams' `ListStreams` with no
  `TableName` filter are cross-table reads, allowed only to a policy
  scoped to `TableMatch::All` (`authorize_unscoped`) — a table-restricted
  key gets `AccessDeniedException` rather than a silently-narrowed result.
  A denial is `WireError::access_denied` (`AccessDeniedException`, the
  ordinary DynamoDB-namespace `__type`, never the SigV4 auth-layer one)
  naming the operation and a synthesized `arn:aws:dynamodb:<region>:
  000000000000:table/<table>` — never the policy's own contents — and
  bumps `Metric::AuthDenied`. `Principal::Unrestricted` (the static
  bootstrap credential, or every call with no SigV4 gate at all) never
  reaches `Policy::allows` — every check in this module is a structural
  no-op for it. See ADR 0066's as-built amendment for the full design.
- **`dynamo_streams.rs`** (ADR 0042 §3/§5/§6/§7/§9/§10/§11) — the
  DynamoDB Streams read API: `ListStreams`/`DescribeStream`/
  `GetShardIterator`/`GetRecords`. Full design (label resolution, the
  sealed-vs-open serve split, `StreamHotRead`, and — since issue #859 —
  `StreamHotChangeMax`, `GetShardIterator{LATEST}`'s own O(1) primitive
  over `RaftKvNode::hot_change_max` rather than a full hot-tail scan) is
  in `docs/streams-notes.md` — this entry is just the module pointer.
- **`pitr_janitor.rs`'s two loop bodies moved to `animus_node::
  pitr_janitor`** (ADR 0061 rung C2) — this module is now a thin wrapper
  for both `pitr_snapshot_loop` and `pitr_janitor_loop`, same shape as
  `backup_completion.rs`'s own move above (`DEFAULT_PITR_RETENTION`/
  `DEFAULT_PITR_SNAPSHOT_CADENCE` re-exported from there too, so every
  existing `pitr_janitor::DEFAULT_*` call site elsewhere in this crate kept
  compiling unchanged).
- **`pitr_janitor.rs`** (ADR 0059 §9, Train 3) — PITR's two control-plane-
  leader-only background loops, mirroring `segment_janitor.rs`/
  `backup_janitor.rs`'s own shape: `pitr_snapshot_loop` (periodic
  internally-triggered `BeginBackup { pitr_base: true, .. }` for a
  PITR-enabled table, reusing Train 1's capture driver/aggregator
  completely unmodified — the `pitr_base` flag tags the row **atomically
  with the mint**, in the same apply, since issue #593's fix; there is no
  longer a separate tagging proposal or a self-healing sweep, both deleted
  along with `MetaCommand::MarkBackupPitrBase`) and `pitr_janitor_loop`
  (two-phase mark/reclaim over `Metadata::pitr_segments`, subject to the
  identical epoch-derivation guard `segment_janitor.rs` established for
  streams, plus a base-snapshot keep-anchor mark step that leaves the
  actual reclaim to the *existing* `backup_janitor_loop`, which already
  reclaims any `Expired`/`Failed` `BackupRow` regardless of a PITR tag).
  `DEFAULT_PITR_RETENTION` (35 days)/`DEFAULT_PITR_SNAPSHOT_CADENCE` (6h)
  are hardcoded production defaults — no CLI knob yet, the identical
  documented gap `ttl_reaper.rs`'s own sweep interval has. The module's own
  doc has the full design, including the incident the atomic-tag fix
  closed. **The retention loop's own
  control-only-leader scope gap is closed (W-10)**: `pitr_janitor_loop`'s
  segment-object reclaim now has a real `BackupStoreHandle`
  (`ClientCtx::backup_store`) on every node shape. `pitr_snapshot_loop`'s
  own `BeginBackup` **capture** step stays structurally inert on a
  control-only leader for an unrelated, unfixable reason — capture is
  per-tablet leader-side (`backup_capture.rs`), and a control-only node
  never hosts (so never leads) a CP-data tablet; it still correctly
  proposes `BeginBackup`/tags rows, it just never has a tablet to capture
  from. The fifth **consumer arm** itself (`pitr_tick`/`pitr_seal_now`)
  lives in `index_drain.rs`, alongside the stream seal arm it mirrors — see
  that module's doc.
- **`segment_janitor.rs` did NOT move in rung C2** (ADR 0061) — the one of
  the six leaf background loops that rung's scoping left behind, on
  purpose. Its replica-repair phase reads live bytes from whichever
  recorded replicas are still `Active` cluster members and pushes them to
  freshly-chosen targets via `SegmentStoreHandle::repair` — real placement/
  membership orchestration, not a value nameable as one narrow I/O
  delegation the way `BackupObjectStore::backup_put` captures "durably
  store these bytes somewhere." See `animus-node/CLAUDE.md`'s rung C2
  entry for the fuller reasoning; this file's design (below) is unchanged.
- **`segment_janitor.rs`** (ADR 0043 §A9) — the **segment janitor**: a
  control-plane-**leader**-only background loop (`segment_janitor_loop`)
  doing two-phase retention reclaim + replica repair over the whole
  `stream_shards` catalog. The module's own `//!` doc has the full
  design (including the load-bearing epoch-derivation guard and the
  convergent drop-table cascade); see also `docs/streams-notes.md`.
  **Retired-tablet rule (ADR 0050 rung 6)**: a cutover-removed split
  parent's shards expire by ORDINARY retention — the drop-table
  retention-zero rule keys on the table's *schema* (still live via the
  children), never tablet presence, and the max-epoch pin applies to live
  tablets only (a retired chain can never seal again) — both halves
  red-proven in `tests/stream_janitor.rs::retired_parents_*`.
  **The control-only-leader scope gap is closed (W-10, 2026-09-04, ADR
  0043 §A9)**: phases 2/3 (object deletion, replica repair) used to skip
  unconditionally on a control-only leader (`ClientCtx::data_opt() ==
  None` there — that accessor no longer exists at all, see below); every
  node shape now provisions a real `SegmentStoreHandle`
  (`ClientCtx::segment_store`), never gated on running the data role, so a
  **pure** split deployment (control-only nodes are the only control
  voters) reclaims stream segments correctly with no data-role node ever
  needing to take the lead. `segment_store`/`backup_store` moved off
  `DataRole` onto `ClientCtx` itself for this — `DataRole` now holds only
  genuinely data-role-specific fields (`raftkv_metrics`, `base_id`,
  `stream_seal_knobs`, `change_rates` — `rmw_lock` itself was later
  deleted outright, ADR 0054 step 4b); `ClientCtx::data()`
  (panicking) survives for those, but `data_opt()` (the non-panicking
  accessor this module used to be the sole caller of) was deleted as dead
  code. Regression: `tests/stream_janitor.rs::
  segment_janitor_reclaims_objects_from_a_genuinely_control_only_leader`
  — a genuine split deployment (3 control-only + 2 data-only nodes, no
  combined-mode node anywhere) whose control leader (necessarily one of
  the control-only trio) reclaims a sealed stream's segment objects,
  including the physical on-disk delete at every recorded (data-only)
  replica.
  **Publishes its own progress (roadmap U-07)**: `segment_janitor_loop`/
  `segment_janitor_tick` publish a small `SegmentJanitorProgress` (phase —
  `idle`/`listing`/`waiting_retention`/`deleting`/`sweeping`, mirroring
  this loop's own phase-1a-scan/phase-1b-delete/phase-3-orphan-reap
  structure (phase 2's replica repair publishes no phase of its own — it
  already has `/admin/metrics`' own `stream_repairs_total`/`stream_
  repair_backlog`) — plus `last_tick_at_ms`, cumulative
  `orphans_seen_total`/`orphans_deleted_total` (both cleanup paths
  combined: phase 1b's expired-row object deletes, including a dropped
  table's own immediately-due rows, and phase 3's proven-orphan deletes —
  one "objects reclaimed because nothing references them any more" total),
  `deleted_last_tick`, `pending_orphans` (live rows still awaiting
  retention), `retention_ms`, and `last_error`) at each phase transition,
  directly into `ClientCtx::segment_janitor_progress: Arc<std::sync::
  Mutex<SegmentJanitorProgress>>`. **No capability trait sits between the
  loop and this field** — unlike the backup janitor/TTL reaper (below),
  `segment_janitor.rs` never moved to `animus-node` (see that crate's own
  `CLAUDE.md`, rung C2's "segment_janitor did NOT move" entry), so the
  loop already holds a genuine `&ClientCtx` to mutate directly.
  `reap_orphans` (phase 3) now returns `(seen, deleted, last_error)`
  instead of nothing, feeding the counters above; its own in-crate
  regression tests (`orphan_reap_tests`) were extended to assert on these
  counts. `GET /admin/gc` (`admin.rs::gc_view`) reports
  `{janitor: SegmentJanitorProgress, leader: bool}` — `dropped_tables_
  pending` was deliberately NOT added: `DropTableTablets` removes a
  table's tablet rows from `Metadata` synchronously at apply time (ADR
  0024), so there is no durable "dropped table tombstone" anywhere in the
  replicated catalog for a route to count; what stays pending is each
  node's own local on-disk reclaim, a per-node diff the tablet-host
  reconciler recomputes fresh every tick — not something a single node can
  answer cheaply without a filesystem scan across the whole cluster. A
  non-leader's own progress simply stays `idle` forever, since the loop
  only ever advances it while `ctx.edge.leader_handle()` answers `Some` —
  an honest answer, not a gap. Renders on the Storage tab beside the TTL
  reaper card (`dashboard_storage.js`'s "GC (stream segment janitor)"
  card, `#gc-card`/`#gc-body`, fed from `STATE.gc` — a single SEED-only
  fetch like `/admin/backup-store`'s own card, since this janitor is
  control-plane-leader-only too, never `/admin/ttl`'s per-node fan-out).
  **A sibling route, `GET /admin/segment-store` (ADR 0043 §A7b, roadmap
  U-07's fourth and last route), reports the STORE's own state rather than
  this janitor's** — this node's configured segment store (redacted), the
  shard→replica placement every sealed `stream_shards` row was given
  (`StreamShardRow::replicas`, populated once, at seal time, by
  `ClusterSegmentStore::put_replicated`'s own placement selection — `null`
  for the single-shared-directory `fs` opt-in, which has no per-node
  replica concept), and a bounded live local object-count/byte scan
  (`SegmentStoreHandle::list_local`/`get_local`, mirroring `/admin/
  backup-store`'s own scan). No new progress type or capability trait —
  `admin.rs::segment_store_view` (`animus_node::host::AdminHost::
  segment_store_view`) reads durable replicated state plus a local scan,
  never a loop's own phase. Renders on the Storage tab beside the TTL
  reaper and GC cards (`dashboard_storage.js`'s "Segment store" card,
  `#seg-store-card`/`#seg-store-body`), fed from `dashboard_core.js`'s
  existing PER-NODE `loadAll()` fan-out (`STATE.nodes[*].segmentStore`) —
  like `/admin/ttl`, since this route's own `local_objects`/`local` fields
  are genuinely per-node facts. **This closes docs/roadmap.md's whole
  U-07 section.** Regression: `tests/admin_endpoint.rs::
  admin_segment_store_reports_shard_placement_and_local_objects` (a real
  3-node cluster with the default `cluster` store — create a streamed
  table, write, wait for the write to seal, poll converged-or-timeout
  until some node's own route shows `local_objects.count >= 1`, then until
  every node reports the identical, non-empty shard→replica placement) and
  `admin_segment_store_reports_null_shards_for_the_fs_kind`, plus
  `tests/dashboard_endpoint.rs::dashboard_u07_segment_store_card`.
  Regression: `tests/admin_endpoint.rs::
  admin_gc_reports_segment_janitor_progress_and_leader_state` (a real
  3-node streamed cluster with a generous 600s retention — proving the
  test's own reclaim is driven by the janitor's drop-table cascade, not
  retention elapsing — create a streamed table, write, seal, drop the
  table, poll converged-or-timeout until the leader's own route shows
  `orphans_deleted_total >= 1`; a follower stays `leader: false`/`idle`
  throughout) and `tests/dashboard_endpoint.rs::dashboard_u07_gc_card`.
- **`index_backfill.rs`'s loop body moved to `animus_node::
  index_backfill`** (ADR 0061 rung C2 — the first loop moved, and the only
  one needing no capability beyond `ControlLeaderHost<E>`: `metadata()`/
  `propose()` live directly on `animus_control::RaftNode<E>`, already
  `E`-generic, no `ClientCtx` in sight). This module is now a thin
  wrapper; `tests/index_backfill.rs` (below) is unchanged and still the
  real-cluster regression net, alongside a new `SimEnv`-driven corpus in
  `animus-node`'s own `tests/index_backfill_sim.rs` (a real single-voter
  `RaftNode<SimEnv>`, no sockets).
- **`index_backfill.rs`** (ADR 0045 §4) — the secondary-index
  **backfill-completion aggregator**: another control-plane-**leader**-only
  background loop (`index_backfill_loop`), same self-gating idiom as
  `segment_janitor_loop` just above, but its own distinct loop rather than a
  fourth arm of that one — one convergent concern per loop. Each tick, for
  every table with an index currently `Creating`, flips it to `Active` once
  every tablet **currently** in that table's live tablet map (a fresh read
  every tick, never cached) has a matching row in `Metadata::index_backfill`
  — the per-tablet catalog the backfill seeder (`index_drain.rs`, below)
  populates. Touches only replicated `Metadata` (no `SegmentStoreHandle`
  needed at all), so it never had a control-only-leader scope gap to begin
  with — unlike `segment_janitor.rs`'s own (since W-10, closed): a pure
  control-only leader drives the flip too. See the
  module's own doc for the full design; `tests/index_backfill.rs` proves
  convergence, the no-premature-flip property against a hand-driven
  `MarkIndexBackfilled` sequence (this file's own suite predates the
  seeder and stays hand-driven, by design — it proves the aggregator in
  isolation), a tablet that appears mid-backfill (a real `SplitTablet`)
  blocking the flip until it too reports, and the control-only-leader
  regression.
- **`index_drain.rs`** (ADR 0041 §4, ADR 0042/0043 cursor/seal/
  hot-trim rework, ADR 0045 §2 backfill seeder, ADR 0059 §9 PITR seal arm) —
  the per-node **change-consumer loop** (`change_consumer_loop`, renamed
  from `index_drain_loop` since it is no longer GSI-specific), **five**
  arms per tick per led tablet: the GSI drain, the stream seal arm, the
  **PITR seal arm** (`pitr_tick`/`pitr_seal_now`, ADR 0059 §9 Train 3 —
  the stream seal arm's twin: same trigger knobs
  (`ctx.data().stream_seal_knobs`), same ledger-named-object recovery
  argument, same `!splitting` exclusion guard mirrored into
  `inplace_split_driver_tick`'s own frozen-endgame final seal (the
  copy-based `split_driver_tick`'s identical guard was deleted with it in
  Layer B1), but writing to `crate::BackupStoreHandle`/`Metadata::
  pitr_segments` under `animus_cp_data::backup::pitr_segment_object_id`'s
  namespace rather than the streams `SegmentStoreHandle`/`stream_shards` —
  a table can have a stream, PITR, both, or neither, independently, and the
  marker-only idle fast path's own gate widens to `!pitr_enabled &&
  !ever_pitr_sealed` so a PITR-only table still gets real sealing rather
  than falling into the trim-everything marker branch), the **backfill
  seeder**, and the hot-trim arm (`trim_janitor` gained a `pitr_enabled`
  parameter alongside `stream_enabled`, folding in `Metadata::
  pitr_segment_watermark` as a third possible trim-blocking term). The
  disable-triggered final seal (`ClientRequest::ForcePitrSeal`/
  `ClientCtx::force_pitr_seal_tablet`, called from `dynamo.rs::
  update_continuous_backups`'s disable path) mirrors `ForceSeal`/
  `force_seal_tablet` exactly. The backfill seeder runs once per index
  currently `Creating` on a led tablet's table: it sweeps that tablet's own
  `KIND_BASE` scope forward from a per-index backfill cursor (a
  `KIND_CURSOR` row, tag `backfill:{index_name}`, storing a raw last-seeded
  base-key prefix rather than a packed HLC — see `animus_cp_data::cursor`'s
  module doc for the two value conventions side by side), seeding a
  synthetic change-log record per newly-discovered partition so the
  ordinary GSI drain materializes it with **zero changes to
  `drain_tablet`/`reconcile_partition`** — a seeded record is, by
  construction, indistinguishable from one a live write would have
  produced. Proposes `MetaCommand::MarkIndexBackfilled` once a tick's sweep
  reaches the tablet's *current* range end, re-derived (and re-proposed)
  every tick rather than as a one-shot side effect. Deliberately **no**
  split-lineage cursor inheritance (ADR 0045 §5 Fork A): a post-split
  right child simply restarts its own narrower sweep from scratch,
  unconditionally correct by the drain's own idempotence. See the module's
  own doc for the full per-arm design (including a documented, deliberate
  low-fidelity interaction with a table streamed while backfilling) and
  `tests/backfill_seeder.rs` for the end-to-end suite — five scenarios:
  materialization + `Active` flip, live writes racing the sweep, two
  indexes backfilling independently, a crash/restart mid-backfill, and a
  split during backfill converging to the correct final GSI; see also
  `docs/streams-notes.md`. The module's own 95-line `//!` doc predates the
  seeder section — read the doc comment in the source, not this summary,
  for the authoritative design. **The hot-trim arm's merge-residue
  cursor-row cleanup was removed** (tablets are split-only, ADR 0044) —
  `trim_janitor` only ever touches
  `KIND_CHANGE` rows now, never `KIND_CURSOR`. **`trim_janitor`'s own
  `KindBatch` deletes share `Metric::CpProposalsAccepted` with every real
  client write on the same group (issue #974)** — it runs unconditionally
  on every led tablet each `INDEX_DRAIN_INTERVAL` tick, even for a plain
  table with no GSI/stream/PITR consumer (a marker record is never itself
  consumer-visible, so it is always immediately safe to delete), and its
  `cp_kind_write_raw` call goes through the exact same
  `RaftKvNode::put_kind_batch`/`record_propose` choke point a client's own
  `KindBatch` write does — nothing below that point can tell the two apart.
  `trim_janitor` calls `ClientCtx::cp_kind_write_raw_housekeeping` (issue
  #1037, not the plain `cp_kind_write_raw` a client write uses) so that
  `Metric::CpHousekeepingProposalsAccepted` gets marked in the **same
  synchronous step** as the propose's own acceptance
  (`write_path::cp_kind_raw_local`'s `housekeeping` argument, right after
  `put_kind_batch` returns `Accepted`, before the confirm/apply wait that
  follows) — not, as #974's original fix had it, one layer up in
  `trim_janitor` itself after that whole call (confirm loop included) had
  already returned. The post-confirm shape left a real window in which
  `CpProposalsAccepted` had counted the trim's propose but
  `CpHousekeepingProposalsAccepted` had not yet, wide enough for a
  concurrent `/metrics` scrape to read the trim back as an unattributed
  client write — worse under CPU contention, since a loaded scheduler
  widens the confirm loop's own real elapsed time. A caller that needs
  "proposals a client write actually caused" over some window still
  subtracts `CpHousekeepingProposalsAccepted`'s own delta from
  `CpProposalsAccepted`'s; that arithmetic didn't change, only *when* the
  subtrahend becomes visible. See `tests/batch_write.rs`'s module doc for
  the full investigation (both #974's original finding and #1037's
  follow-up), `write_path::
  cp_kind_raw_local_housekeeping_attribution_tests` for the seeded
  regression that pins the same-step invariant directly, and `crates/
  animus-env/src/metrics.rs`'s `CpHousekeepingProposalsAccepted` doc.
  **`clear_backfill_cursor`**
  (ADR 0045 §5 step 3) is a fifth, on-demand (not per-tick) function in this
  module: an idempotent tombstone of one index's own backfill cursor row on
  one tablet, reached via the internal-only `ClientRequest::
  ClearBackfillCursor` RPC (refused bare, mirroring `ForceSeal`/
  `StreamHotRead`'s shape) and `ClientCtx::clear_backfill_cursor_for_table`
  — called (twice) by `dynamo.rs::drop_index`'s drop-index cascade so a
  later same-named `CreateTableIndex` never silently resumes the deleted
  index's own stale scan position (see the function's own doc and
  `docs/engineering-lessons.md`'s "convergent per-name cursor... can
  silently poison a same-named recreation" entry).
  **Issue #355 (2026-08-23), fixed**: the `"gsi"` cursor write in
  `drain_tablet` (`cursor::cursor_key(&group.scope_range().start,
  GSI_TAG)`) used to be token-truncated below a split right child's own
  `range.start` whenever the split key was non-token-aligned (the normal
  case — `byte_weighted_median` picks a real row's key, almost never
  `TOKEN_BYTES` long); since the write goes through `ClientCtx::
  cp_kind_write_raw`, which **routes by the write's own key**, it landed —
  successfully, not rejected — on the LEFT sibling's tablet instead of the
  right child's own. Fixed in `animus_cp_data::cursor::cursor_key`: the key
  now embeds the tablet's own `range.start` **verbatim** (never truncated),
  with a trailing 2-byte length so [`parse_cursor_key`] can still recover
  the tag unambiguously — see that module's own doc for the full scheme.
  Regression: `gsi_drain_cursor_tests::split_right_childs_gsi_cursor_
  after_a_non_token_aligned_split_issue_355` splits at a real row key and
  asserts the fixed end-state precisely: the watermark advances, the
  change log trims to zero, and the physical cursor row lives on the right
  child's own engine and nowhere else. The existing `split_right_childs_
  cold_start_re_reconciles_from_zero_without_corrupting_the_gsi` regression
  stays green throughout (its own split boundary, `BOUNDARY`, is already
  token-aligned, so it never exercised the bug either way — see
  `docs/engineering-lessons.md`'s Testing entry on this exact
  fixture-vs-production-shape gap).
- **`ttl_reaper.rs`'s loop body moved to `animus_node::ttl_reaper`** (ADR
  0061 rung C2) — the widest of this rung's five moves: the scan/cursor/
  expiry-decision control flow below is now `E: Env`-generic over a new
  `TtlScanHost` trait, but the actual delete still delegates one call
  (`TtlScanHost::ttl_delete_if_attribute_equals`) straight into this
  crate's own `dynamo::kind_write_item_at_leader` — the OCC seatbelt, GSI/
  LSI/change-log/stream side effects, and `rmw_lock` scoping described
  below are **not** duplicated or reimplemented, only reached through one
  more layer of indirection. `DEFAULT_TTL_SWEEP_INTERVAL` re-exports from
  there, so every existing `ttl_reaper::DEFAULT_TTL_SWEEP_INTERVAL` call
  site kept compiling unchanged. A new `SimEnv`-driven test
  (`animus-node`'s `tests/ttl_reaper_sim.rs`) drives the moved loop against
  a **fully synthetic** host — no `CpGroup`, no `ClientCtx`, not even a
  `RaftNode` — the first deterministic coverage this loop has ever had;
  `tests/dynamo_ttl.rs` (below) is unchanged and stays the real-cluster
  regression net for the write-path side this loop delegates to.
- **`ttl_reaper.rs`** (ADR 0051) — the DynamoDB-style **TTL reaper**: a
  per-node background loop, spawned everywhere `index_drain::
  change_consumer_loop` is (combined + data-only; see the module map
  bullets above for the two exact spawn sites), that deletes items whose
  declared TTL attribute has passed on every tablet this node **leads** of
  a TTL-enabled table. Deletes through `dynamo::kind_write_item_at_leader`
  (`KindWriteOp::Delete`) — the identical primitive `DeleteItem` uses — so
  GSI/LSI rows, the change-log record, and the stream image all fall out of
  the ADR 0049 universal kind-write path for free; this module owns only
  the scan. **Quiescence (ADR 0048)**: the scan itself
  (`CpGroup::local_scan_kind_capped`, a new thin forwarder alongside
  `local_scan_kind_bounded`) is a pure local engine read — verified against
  `animus-cp-data`'s source to never touch `RaftKvNode::wake`/
  `WakeSignal` — so a quiesced, nothing-expired tablet costs one idle LSM
  scan per sweep and stays quiesced; `group.wake()` (idempotent, cheap on
  every state) is called only once an expired item is actually found, right
  before the delete proposes. **Every delete is conditional** on the exact
  `AttributeValue` the sweep observed for the TTL attribute
  (`ConditionExpression::Equals`), so a client's concurrent TTL
  refresh/removal makes the delete no-op (`KindWriteOutcome::
  ConditionFailed`, a routine outcome, not an error) instead of racing it.
  Bounded per tick by `TTL_SCAN_BATCH` rows per led tablet via a
  **driver-local** resume cursor (`BTreeMap<TabletId, Vec<u8>>`, the same
  ownership discipline `change_consumer_loop`'s own `first_hot_seen`/
  `marker_bytes_seen` memos use) — no durable `KIND_CURSOR` row, since an
  interrupted sweep simply resumes (or, on a crash/leader change, safely
  restarts from scratch — every decision here is idempotent). Sweep
  cadence: `DEFAULT_TTL_SWEEP_INTERVAL` (a minute — see its own doc for
  why, mirroring `index_drain.rs`'s `INDEX_DRAIN_INTERVAL` doc style) is
  threaded through the same layered-wrapper convention as `quiesce_after`/
  `stream_retention`: `BoundNode::start_with_growth`'s own trailing
  parameter, defaulted by every wrapper above it, with
  `run_node_with_streams_quiesce_and_ttl_sweep_interval` as the test-facing entry point (a real minute would
  make any e2e test glacial) — **no `--ttl-sweep-interval` CLI flag exists
  yet** (a documented gap, the same shape as `quiesce_after`'s own
  not-yet-wired split-deployment paths) and the data-only spawn site has no
  override at all, always the production default. A TTL deletion's change
  record carries `ChangeRecord::ttl_expired: true` (ADR 0051 §7), threaded
  through `kind_write_item_at_leader`/`kind_writes_for_item`'s own trailing
  `ttl_expired: bool` parameter (every other caller passes `false`) —
  `streams_wire::stream_record_json` renders it as a record-level
  `userIdentity: {"PrincipalId": "dynamodb.amazonaws.com", "Type":
  "Service"}`, absent entirely for an ordinary client write. E2e:
  `tests/dynamo_ttl.rs` (enable/disable + `DescribeTimeToLive`, the
  AWS-faithful immediate-visibility-then-eventual-reap contract, future/
  wrong-type/5-year-window never-expire cases, the conditional-delete
  outcome, and the stream `userIdentity`); the follower-relay regression
  for `UpdateTimeToLive` (`MetaCommand::SetTableTtl` on the
  `is_relayable_command` allowlist) lives in `tests/schema_ddl_relay.rs`,
  alongside its sibling DDL-relay tests. **Publishes its own progress
  (roadmap U-07)**: the loop's own `animus_node::ttl_reaper::
  TtlReaperProgress` (phase — `Idle`/`Scanning`/`Deleting` — plus
  `last_tick_at_ms`, a JSON-safe hex-truncated projection of the loop's own
  driver-local resume cursor, `deleted_last_tick`/`deleted_total`,
  `expired_seen_total`, `tables_with_ttl`, and `last_error`) is published
  at each phase transition through a new capability trait,
  `animus_node::host::TtlReaperProgressHost`, into
  `ClientCtx::ttl_reaper_progress: Arc<std::sync::Mutex<
  TtlReaperProgress>>` (`client_ctx_host.rs`'s impl is the usual thin,
  logic-free delegation — a short lock/mutate/drop, never held across an
  `.await`). `GET /admin/ttl` (`admin.rs::ttl_view`) reads it back out
  alongside every TTL-enabled table in the replicated catalog and how many
  of this node's own hosted tablets it currently leads of one — see ADR
  0020's and ADR 0051's matching 2026-09-06 as-built notes for the full
  route design. **Unlike the backup janitor (control-plane-leader-only)**,
  this loop runs on every node, so every node's own progress is a
  genuinely live answer, not an honest-idle placeholder. Regression:
  `tests/admin_endpoint.rs::admin_ttl_reports_reaper_progress_and_ttl_
  tables`, `tests/dashboard_endpoint.rs::dashboard_u07_ttl_reaper_card`,
  and `animus-node`'s `tests/ttl_reaper_sim.rs` (extended with progress
  assertions).
- **`admin.rs`** (~58 KB) — the admin/debug HTTP-JSON endpoint (ADR 0020):
  read-only `GET` views + gated `POST` actions + the dashboard's data-write
  surface; also serves the SPA static assets. **The `(method, path)`
  dispatch table moved to `animus_node::admin` (ADR 0061 rung C4d)**,
  generic over a new `animus_node::host::AdminHost` trait: this file's own
  `dispatch` is now a one-line wrapper (`animus_node::admin::dispatch(ctx,
  &request.method, &request.path, &request.query, &request.body).await`),
  and `impl AdminHost for ClientCtx` (right below it) is a thin, logic-free
  delegation to every handler function this file already had — `config_view`,
  `raft_view`, `raftkv_view`, `storage_lsm`/`storage_control`/`storage_wal`/
  `storage_wal_segment`/`storage_key`/`storage_scan`, `system_table`,
  `backups_view`/`restores_view`, `metrics_view`/`metrics_history_view`,
  `member_drain_status`, `health`, every `action_*` function, and
  `control_members_view`, none of which moved or changed. **Scoping this
  rung found the trait needs a materially wider surface than the ADR's own
  starting estimate** ("a 15-method cluster-shape slice"): this file
  actually touches 19 raw `ClientCtx` members, and three of them
  (`edge`/`control`/`control_storage`) are handles hardcoded to `ProdEnv`
  whose *own* further methods (`hosted_groups`, `local_cp`, `lsm_sstables`,
  raw engine/WAL scans, …) are what most handlers actually call — so
  `AdminHost` is drawn at "one method per admin route" instead, each
  returning the exact `Value`/`(u16, Value)` the route already produced;
  see that trait's own doc in `animus-node` for the full reasoning.
  `action_data_dynamo`/`action_data_seed` still reach `dynamo::
  execute_routed`/the kind-write path exactly as before — unmoved,
  unmodified, matching this rung's exclusion of `dynamo.rs`'s own
  handlers. The `OPTIONS`/CORS preflight, the dashboard's static JS/CSS
  assets, and the dashboard shell HTML (`handle_conn`, `static_asset`,
  `is_ui_path`) stay here, checked before `dispatch` is ever reached — they
  read `crate::dashboard`-owned `include_str!` constants no `AdminHost`
  method has a reason to carry. See `animus-node/CLAUDE.md`'s own rung C4d
  entry for the full design and the finding behind the wider-than-expected
  surface.
  **`config_view` (ADR 0020, roadmap U-06)** carries, alongside the
  identity/address/`auto_split_bytes_threshold` fields `AdminInfo` already
  had: `backup_store`/`segment_store` (this node's own configured store,
  redacted to `{kind, path}` via the `StoreView` type in `lib.rs` — never a
  credential; `null` on a control-only node, which provisions neither),
  `quiesce_after_ms` (the ADR 0048 threshold this node's reconciler was
  actually started with, `null` when quiescence is off **or**
  structurally inapplicable — control-only always; a data-only node
  reports it since S-06 wired `cluster_settings.quiesce_after_secs`
  through `start_data_with_growth`, see the Quiescence section below),
  `auth_enabled`/`auth_access_key_ids` (ADR
  0057's SigV4 gate — the access key **ids** only, never the secret; both
  `null` on a control-only node, which never binds the dynamo listener,
  `Some(false)`/`null` when the role has the listener but no `dynamo_auth`
  section), and `otlp_endpoint` (`otel::resolved_endpoint()`, ADR 0027 —
  `null` when `OTEL_EXPORTER_OTLP_ENDPOINT` is unset/empty). Every field is
  computed once at each `AdminInfo` construction site (`lib.rs`'s
  `start_with_growth`/`start_control_with`/`start_data_with_growth`, plus
  the in-crate `SimEnv` test harness), the same precedent
  `auto_split_bytes_threshold` set — adding one means a compiler-driven
  fan-out across all four `AdminInfo { .. }` literals, not a config_view-only
  change. The dashboard's Node view (`dashboard_node.js::
  renderNodeIdentity`) renders all six as extra `list-row`s below the
  existing address list, skipping (not blanking) whichever ones are `null`
  for this role — the same idiom `addrRows` already uses.
  `tests/admin_endpoint.rs::admin_config_reports_auth_state_and_never_
  serves_the_secret` is the secret-never-served regression: it asserts
  against the raw serialized response body, not just the parsed
  `auth_access_key_ids` field, so a secret leaking through some other key
  would still be caught. `tests/dashboard_endpoint.rs::
  dashboard_role_gating_split_deployment` covers the control-vs-data
  null/present split.

  **The credential admin CRUD (ADR 0066 §1/§2/§6, S-02 step 2)**: `GET
  /admin/credentials` (`credentials_view`) and `POST /admin/credentials`/
  `/rotate`/`/revoke` (`action_put_credential`/`action_rotate_credential`/
  `action_revoke_credential`) — the replicated credential catalog's own
  admin surface, mirroring `dynamo.rs::update_time_to_live`'s propose-then-
  commit-wait shape exactly (`ctx.propose_schema` + a bounded
  `ctx.metadata_fresh()` poll loop, `SCHEMA_COMMIT_TIMEOUT`/
  `SCHEMA_POLL_INTERVAL` — widened to `pub(crate)` in `dynamo.rs` for this
  reuse). **Never a secret in any response**: `credential_row_redacted`
  (shared by `credentials_view` and `system_table_value_display`'s own new
  `EntityKind::Credential` arm — the generic system-keyspace browse would
  otherwise leak one via its usual JSON-passthrough convention) renders
  only `enabled`/`policy`/`created_at`/`updated_at`/`rotation` — never
  `secret`/`previous.secret`. `policy_json`/`parse_policy` are this
  surface's own small, human-readable wire shape for
  `animus_control::Policy` (`{"tables": {"kind": "all"|"names"|"prefixes",
  ...}, "ops": [...]}`) — deliberately not `Policy`'s own `#[derive(
  Serialize)]` output (externally-tagged enum JSON is a worse shape for an
  operator or the CLI to read/build by hand). `config_view` gained one more
  field, `credentials_count` — computed live from `effective_metadata()`,
  never stored on `AdminInfo` (unlike every other field there, this one
  changes at runtime through this very admin surface, not only at node
  assembly); `auth_enabled` (ADR 0057) already answered "is the static
  bootstrap map present," so this catalog needed no second boolean.
  **A real defect found by this feature's own tests, not by inspection**:
  the first cut's convergence check compared `row.updated_at == now`
  (`now` being this catalog's own epoch-**seconds** convention — see
  `animus-control/CLAUDE.md`'s matching entry for why it's seconds, not
  the millisecond `wall_ms` most of this crate's commit-waits key on) —
  coarse enough that a `Put` immediately followed by a `Rotate` in the same
  wall-clock second computed an identical `now` for both, so `Rotate`'s
  very first poll iteration could read back the **pre-rotate** row and
  return it as already-converged. Fixed to compare content instead
  (`row.secret == command_secret && row.policy == ... && row.enabled ==
  ...` for `Put`; `row.secret == command_new_secret` for `Rotate`) — see
  `docs/engineering-lessons.md`'s matching entry for the general lesson.
  `Metric::AuthRotatedSecretUsed`/`AuthDenied`/`AuthUnknownKey`
  (`animus-env`) were appended to the enum in this step so S-02 step 3
  (allow-list enforcement at dispatch) only had to wire them, not widen
  it — **now wired**, by `dynamo.rs::handle_conn` (the first two) and
  `authz.rs::record_denied` (the third); see this file's own `authz.rs`
  and `dynamo.rs` entries above. Tests: `tests/admin_endpoint.rs`'s
  `admin_credentials_view_never_serves_a_secret` (the load-bearing
  never-a-secret assertion, mirroring `admin_config_reports_auth_state_
  and_never_serves_the_secret`'s own raw-body-string-search idiom),
  `admin_credentials_put_rotate_revoke_round_trip` (the full life cycle,
  including the rotate-idempotence-bug regression above), and
  `admin_credentials_put_on_a_follower_is_relayed_to_the_leader` (the
  `is_relayable_command` allowlist regression, mirroring
  `schema_ddl_relay.rs`'s precedent for `SetTableTtl`/`TagResource`/etc.).

  **`GET /admin/ready` (issue #1274, 2026-10-10) is the Kubernetes readiness
  probe now; `/admin/health` is unchanged control-plane health.** `ready()`
  is `200` iff this node has synced `Metadata` (`last_applied() > 0` OR
  `has_synced_metadata()` OR `ctx.remote_metadata` set: the same three-way
  signal as the host reconciler's pre-recovery guard) AND
  `consensus_task_panics == 0`; it never gates on a control leader
  (`control_leader_recent` is a diagnostic), because per-tablet Raft groups
  serve through a control-plane quorum loss and the client Service only
  routes to Ready pods. Tests: `a_panicked_consensus_task_fails_health_and_counts`
  (`tests/consensus_task_panic_health.rs`, ready 503 on panic),
  `admin_endpoint.rs`'s `admin_ready_is_200_while_leaderless_with_metadata`,
  and the `sim_cluster` smoke. ADR 0020/0060 2026-10-10 amendments.

  **`GET /admin/health` — formerly the Kubernetes readiness probe (ADR 0060) — reads
  a HYSTERESIS-gated leader belief, not the raw one (issue #595, ADR 0020's
  2026-09-04 amendment).** `ctx.control.leader().is_some()` (the raw
  consensus belief, `RaftCore::leader_id`) is cleared the instant a
  follower's own election timer lapses (ADR 0009 pre-vote) — correct for
  consensus, but it gave this probe a false-negative window on every
  transient one-sided delay of one election timeout or more, even with a
  fully healthy cluster leader. `health()` now gates `200`/`503` on
  `ctx.control.leader_within(HEALTH_LEADER_GRACE_ELECTION_TIMEOUTS ×
  ctx.control.election_timeout())` (3 election timeouts, ~450ms at the
  default 150ms base) instead — see `animus_node::control_handle::
  ControlHandle::leader_within`/`animus_control::RaftCore::leader_within`'s
  own docs for the mechanism (an observational `last_leader_contact`
  timestamp, never read by any consensus decision). The JSON body's
  `control_leader_known` still reports the raw flag unchanged;
  `control_leader_recent` is the new hysteresis-gated one, and `ok`/the
  HTTP status now track the latter. Regression: `animus-control/tests/
  leader_within_hysteresis.rs` (the mechanism, at the `RaftCore` level) —
  `admin_endpoint.rs`'s own `/admin/health` assertions are unchanged
  (`ok == true`/`200` still holds on a healthy converged cluster). See
  `docs/engineering-lessons.md`'s matching entry for the general lesson.

  **`GET /admin/live` — the Kubernetes liveness probe (issue #710, ADR
  0060's 2026-09-07 amendment) — deliberately does NOT reuse `/admin/health`
  above.** `/admin/health`'s readiness signal is correct for readiness (a
  node with no recent control leader shouldn't get traffic) and wrong for
  liveness: a pod recreated by `animus-operator`'s config-hash rolling
  restart, or a fresh growth pod, has no control leader until the operator's
  own `advance_control_growth` adds it as a voter, which happens at most
  once per 30s reconcile — a healthy, correctly-joining process can
  legitimately outlast a `livenessProbe`'s failure window with
  `/admin/health` still `503`, and the kubelet's only response to a
  liveness failure is a `SIGTERM`-driven restart that only resets the join.
  `live()` returns `200` unconditionally whenever this admin server can
  answer at all — the STATUS CODE has no dependency on `ctx.control`'s
  leader belief, on `ctx.edge.hosted_groups()`, or on node role; it does
  still read `ctx.control.leader_within(..)` once, but purely to populate
  `control_leader_recent` in the body as a diagnostic (mirrors
  `/admin/health`'s own field), never to gate the status code. `animus-operator`'s
  `desired::statefulset::admin_probe` points `readinessProbe` at
  `/admin/health` and `livenessProbe` at `/admin/live` (previously both on
  `/admin/health`, differing only in threshold). Regression: `admin_
  endpoint.rs`'s `admin_live_is_200_while_a_genuinely_leaderless_admin_
  health_is_503` (a lone voter of a 3-voter config, which can never elect,
  proving `/admin/health` 503s while `/admin/live` stays `200`) and its
  companion assertion on a healthy cluster. See `docs/adr/0020-admin-
  interface.md` and `docs/adr/0060-kubernetes-operator.md`'s matching
  2026-09-07 amendments, and `docs/engineering-lessons.md`'s entry, for the
  full account.

- **`http.rs`** — thin `TcpStream` wrapper over `animus_node::http` (ADR
  0061 rung C4a): `read_http_request` does only `stream.read()`, handing
  every parsing decision (header-block framing, `Content-Length`
  validation, header lowercasing/comma-joining) to `animus_node::http::
  parse_request_head`; `write_response`/`write_response_with` do only
  `stream.write_all()`, formatting via `animus_node::http::
  format_response`. `HttpRequest` itself, `query_param`, `CORS_HEADERS`,
  and `eof` are re-exported from there (`percent_decode` isn't any more —
  its one caller moved to `animus-node` whole alongside `console.rs`, rung
  C4c, so nothing in this crate calls it directly today) — every existing
  `http::*` call site across `dynamo.rs`/`admin.rs` kept compiling
  unchanged. **`HttpRequest::headers` (ADR 0057)** retains every header
  (lowercased name → value, a repeated header's values comma-joined in
  receipt order — the SigV4 canonical form) instead of the three fields
  (`target`/`content-length` handling/`connection`) the parser used to keep
  and discard the rest of; those three keep their own derived fields (every
  existing caller untouched), `headers` is purely additive. Unit-tested
  directly in `animus-node` now (malformed request line, missing/oversized/
  non-numeric `Content-Length`, duplicate-header comma-joining,
  percent-decoding edge cases, response-formatting round trips) — this
  crate's own real-socket edge tests (`tests/dynamo_wire.rs` and friends)
  are still the regression net for the two thin wrappers themselves.
- **`otel.rs`** — OTLP/HTTP distributed-tracing seam (ADR 0027); opt-in, no-op
  unless `OTEL_EXPORTER_OTLP_ENDPOINT` is set. Scoped to this crate only.
  **`resolved_endpoint()`** (roadmap U-06) factors `init_tracing`'s own env
  lookup out into a standalone function so `AdminInfo::otlp_endpoint`
  (`config_view`, above) can report the same resolved value without
  duplicating the read.
- **`dashboard.rs`** + **`dashboard.{html,css}`** + **`dashboard_*.js`** —
  animusd admin (ADR 0021's "AnimusDB Console") SPA: `include_str!`'d and served as
  distinct static assets, vanilla JS, no bundler/CDN/build step — edit,
  `cargo build`, reload. Tabs are role-gated client-side (ADR 0035 PR7). The
  Streams tab — shown on **every** role now, including control-only; only
  its live-tail poller degrades there, a real backend gap
  (`ClientCtx::data()` panics / a routing timeout) documented rather than
  fixed — design (label resolution, live-tail poller, the
  `/admin/data/dynamo` proxy it rides, and the control-only role-gating
  details) is in `docs/streams-notes.md`. **Not the same thing as
  `console.rs`** (below) despite the naming overlap — this is the
  **operator** surface (cluster health/placement/Raft/storage) on the
  admin port; see `console.rs`'s own entry and ADR 0052's "Naming,
  deliberately addressed" for the full disambiguation. **docs/roadmap.md
  U-01 (render-only, no backend change)** added a Transactions tab
  (`dashboard_txns.js`, read-only `/admin/txns`, gated like Tablets in
  `ROLE_TABS`), full per-replica Raft detail (commit/durable/snapshot
  index/log length, plus the group's live voters/learners) in the Tablets
  tab's `renderTabletDetail`, a `believes_alive` badge (the control leader's
  own real-time failure-detector verdict, ADR 0012) next to each data member
  row in Overview, and a dependency-free inline-SVG `sparkline()` shared
  component in `dashboard_core.js`, charting the six CP read-path counters
  (`cp_read_barriers_served`/`_timed_out`,
  `cp_eventual_reads_local`/`_forwarded`/`_fell_back`,
  `cp_uncertainty_restarts`) from `/admin/metrics/history` on a new Overview
  card; and `dashboard_storage.js`'s `SYSTEM_TABLE_KINDS` extended to all 16
  `EntityKind` variants (`animus-control::syskv`), dropping a stray
  `"keyspace"` entry that never matched any real `EntityKind` segment.
  **docs/roadmap.md U-02** added a ninth tab, Backups (`dashboard_backups.js`,
  gated to control + combined exactly like Placement — no per-node fan-out,
  just replicated `Metadata` a data-only node can't read locally): a render
  of `/admin/backups`/`/admin/restores` (`admin.rs::backups_view`/
  `restores_view`) plus a per-table PITR status row derived from
  `/admin/status`'s own `schemas[*].pitr` (`TableSchema::pitr`,
  `animus-control::schema`, already fetched — no third route), and four
  gated actions, each behind `window.confirm` and posted through the
  existing `/admin/data/dynamo` proxy (ADR 0021) with the real DynamoDB op
  names/payload shapes: `CreateBackup{TableName,BackupName}`,
  `DeleteBackup{BackupArn}`, `RestoreTableFromBackup{TargetTableName,
  BackupArn}`, and `UpdateContinuousBackups{TableName,
  PointInTimeRecoverySpecification:{PointInTimeRecoveryEnabled}}`. The
  Create-backup table picker and the PITR table list both reuse
  `dashboard_browser.js`'s `dynamoTables()` rather than a second table
  fetch — `dashboard_backups.js` loads after `dashboard_browser.js` for
  this reason. **No proxy allowlist change was needed**:
  `admin.rs::action_data_dynamo` has no op allowlist beyond the bare-name
  Streams-vs-item disambiguation (`STREAMS_OPS`), and none of these four
  ops are Streams ops, so each resolves to the ordinary
  `DynamoDB_20120810.<op>` item-API target and reaches
  `animus_dynamo::wire::decode_request` unchanged — the same path every
  other Data Browser mutation already takes. `admin.rs`'s own `backup_id`
  field **is** the backup's DynamoDB ARN, not a bare id (`wire::backup_arn`
  mints the whole ARN as the catalog's opaque `BackupId` key, `animus-
  dynamo::wire`'s own doc), so the row's `backup_id` is posted directly as
  `BackupArn` with no client-side ARN construction. `RestoreTableFromBackup`
  is the only action needing input beyond confirmation (the new table's
  name) — taken via `window.prompt`, this tab's one departure from the
  Data Browser's static-form convention, since a per-row target-table
  prompt has no natural home in a persistent form the way Create-backup's
  table+name pair does.

  **docs/roadmap.md U-07** added a read-only "Backup store" card
  (`#bk-store-card`/`#bk-store-body`, `renderBackupStore`) to this same
  tab, above the backup list — store kind/location, a bounded object
  count/byte total, and the backup janitor's own live phase/counters,
  straight off `GET /admin/backup-store`'s response shape
  (`{store, objects, janitor, leader}`; see `admin.rs`'s own
  `backup_store_view` entry above and ADR 0020's matching as-built note
  for the route itself). Fetched into `STATE.backupStore` alongside
  `backups`/`restores` in `dashboard_core.js`'s existing `loadAll()`
  — no new poll timer, no per-node fan-out. `last_tick_at_ms` renders via
  `dashboard_streams.js`'s `monoDuration` (an `env.now()`-derived value,
  never wall-clock — same rendering caveat as a stream shard's own
  `seal_wall_ms`), so this file gained that one cross-file dependency,
  documented in its own header comment. Read-only — no action to gate,
  since this card mutates nothing.

  **docs/roadmap.md U-07's second route** (`dashboard_storage.js`) added a
  read-only "TTL reaper" card (`#ttl-card`/`#ttl-body`, `renderTtlReaper`,
  called from `renderStorageSelectors`) to the **Storage** tab, not
  Backups — a deliberate departure from `/admin/backup-store`'s own
  placement, since this route's semantics don't fit that tab's "one shared
  answer" shape: the TTL reaper runs on **every** node (self-gated per
  tablet), so `GET /admin/ttl` is genuinely per-node, unlike the backup
  janitor's control-leader-only progress. Fed from `dashboard_core.js`'s
  existing **per-node** `loadAll()` fan-out (`STATE.nodes[*].ttl`, a new
  entry in the same `Promise.all` that already fetches
  `config`/`raft`/`raftkv`/`txns`/`health`/`metrics` per node) rather than
  a second single-fetch-against-SEED call — no new poll timer either way.
  The card renders every TTL-enabled table (from whichever node answered
  first — the catalog is identical everywhere) plus one row per reachable
  node showing its own reaper phase, resume cursor, deleted/expired
  counters, and last error, straight off `GET /admin/ttl`'s response shape
  (`{reaper, tables, leader_tablets}`; see `admin.rs`'s own `ttl_view`
  entry below and ADR 0020's/ADR 0051's matching 2026-09-06 as-built notes
  for the route itself). `last_tick_at_ms` renders via
  `dashboard_streams.js`'s `monoDuration`, the identical cross-file
  dependency the Backup store card above already established. Read-only —
  no action to gate.

  **docs/roadmap.md U-04** (`dashboard_browser.js`) added a `#br-dy-ttl`
  row beside `#br-dy-stream` (`renderTtlRow`, called from
  `renderDynamoFields` alongside `renderStreamRow`) — same shape as the
  Stream row: current state read straight off the already-fetched
  `schema.ttl` (`/admin/status`, the identical replicated-catalog fact
  `dynamo::describe_time_to_live`'s own `meta.table_ttl(table)` read
  answers, so no extra `DescribeTimeToLive` round trip), enable/disable
  posted through the existing `/admin/data/dynamo` proxy behind
  `window.confirm` with the real `UpdateTimeToLive{TableName,
  TimeToLiveSpecification:{Enabled,AttributeName}}` shape — `AttributeName`
  is sent on **both** calls (AWS requires it even to disable, to name the
  attribute being disabled), so `disableTtl` reads it back off `schema.ttl`
  rather than asking the user to retype it. **`#br-dy-table-form`
  (`submitTableForm`) now declares GSIs, LSIs, a stream, and TTL in one
  place**, mirroring `console::ConsoleBackend::create_table`'s own request
  sequence (`lib.rs`, above): a real `CreateTable` call whose
  `AttributeDefinitions` covers every base **and** index key attribute —
  the base key's own type picker, every index-only key attribute defaulted
  to `"S"` (`declareDefault`, the same default `schema::column_type_for
  (None)` applies bridge-side — this form collects no type for an
  index-only key attribute, a deliberate scope cut inherited from the
  console's own precedent, not a mechanism gap) — followed by a
  `UpdateTimeToLive` call once the table exists, since `CreateTable`'s own
  wire shape carries no TTL field. `addCtLsiRow`/`addCtGsiRow` are dynamic
  attribute-row editors (`+ LSI`/`+ GSI`, a remove button per row), the same
  shape `addItemAttrRow` above already uses; unlike the "Add index (GSI)"
  form's own LSI-less scope (ADR 0045 §7 — an LSI can't be added to a
  populated table), this form's LSI rows **do** get a real
  `ALL`/`KEYS_ONLY`/`INCLUDE` projection control, since `wire::
  decode_index_entry` parses `Projection` identically for a `CreateTable`-
  declared GSI or LSI (`animus-dynamo/CLAUDE.md`'s own module doc) — a
  wire-supported field the console's own create-table form deliberately
  omits for LSIs (its own `CreateLsiRequest` doc), but nothing stops this
  form from offering it. Client-side validation mirrors
  `ConsoleBackend::create_table`'s own checks verbatim (every GSI/LSI needs
  a name and hash/sort attribute, an LSI needs the table's own sort key,
  an `INCLUDE` projection needs at least one non-key attribute, TTL needs
  an attribute name to enable) so a mistake is caught here rather than
  bouncing off the wire as a decode error. Tests:
  `tests/dashboard_endpoint.rs::dashboard_u04_ttl_row`/
  `dashboard_u04_create_table_form` (the same render-markers-plus-live-
  round-trip structure as U-01/U-02's own tests above) — the actual
  `UpdateTimeToLive`/`DescribeTimeToLive` wire mechanics keep their full
  end-to-end coverage in `tests/dynamo_ttl.rs`, unchanged by this item.
  **docs/roadmap.md U-05's own first slice** (`dashboard_node.js`) added a
  control-plane members panel to the Node tab, next to `#nd-mirror`
  (`#nd-control-members`, `renderNodeControlMembers`, called from
  `renderNode()`): a render of `GET /admin/control/members`
  (`admin.rs::control_members_view`, ADR 0037 PR3 — the live voter set plus
  the replicated address book), fetched alongside everything else `SELF`
  already carries (`dashboard_core.js::loadSelf`'s own `Promise.all`, so no
  extra poll timer — same `loadAll()` cadence as every other Node-tab
  panel). Per member: id, its most operator-useful address (`admin`,
  falling back to `internal`), a role pill, a voter-vs-learner pill (a
  third, neutral "unknown" state when `voters` is `null` — a `Remote`
  handle that hasn't synced yet, per `ControlHandle::config`'s own
  documented "unknown vs. genuinely empty" distinction — never conflated
  with "learner"), and a leader marker (compared against this node's own
  `/admin/raft`'s `leader` field, already fetched into `SELF.raft`). **Read-
  only in this slice, deliberately** — no add/remove/transfer buttons yet;
  those are the roadmap's own next U-05 PR, gated the same `window.confirm`
  way every other admin action already is. No new `include_str!`/`<script>`
  wiring needed — both `dashboard_node.js` and `dashboard_core.js` already
  load on every role that shows the Node tab. Test:
  `tests/dashboard_endpoint.rs::dashboard_u05_control_members_panel`.
  **docs/roadmap.md U-05's second slice** (`dashboard_tablets.js`) added a
  split-lineage/directed-placing panel to the Tablets tab, `#tb-lineage`, a
  sibling card next to the existing per-tablet detail card (`#tb-detail`),
  keyed by the same `tbSelectedId`: `renderTabletLineage` renders this
  tablet's upward ancestor chain from `GET /admin/system-table?kind=
  split_lineage` (ADR 0050 fork F9 — parent, grandparent, … as far as the
  chain goes, each hop's own cutover time and the parent's final stream
  epoch) and its downward children (the same kind's rows, walked in
  REVERSE — every row whose own `parent` field names this tablet, however
  many generations deep) plus its directed-Placing target/`done` state from
  `?kind=split_placing` (ADR 0062 §2). Explicit "no lineage (never split)"/
  "no pending placing" empty states rather than a blank card. **The
  system-table route has no per-tablet filter** (only `kind`/`after`/
  `limit`, per its own doc in `admin.rs`), and an ancestor lookup (point
  read by id) and a children lookup (the reverse — which row names this id
  as `parent`) need to see different things no single query can both
  answer — so `fetchSystemTableAll`/`loadTabletLineage` fetch the WHOLE
  kind (paginating `next_after`, `LINEAGE_FETCH_PAGE_CAP` = 20 pages of
  1000 rows each — a real cluster's total split count is normally far
  below that bound) and build both directions client-side rather than
  asking the route for a filter it doesn't have. Fetched from `SEED` (the
  node this console is attached to) — `split_lineage`/`split_placing` are
  ordinary replicated `Metadata` collections mirrored identically on every
  control-role node's own system keyspace (ADR 0038), the same "any
  control-role node answers alike" reasoning `controlMembers`
  (`dashboard_core.js`, above) already relies on, and the Tablets tab is
  itself only ever shown on a control-role node (`ROLE_TABS`). **Refreshed
  on selection change AND on this tab's existing `loadAll()` poll cadence**
  (`renderTablets()` triggers a re-fetch unconditionally on every tick a
  tablet is selected, since it already runs every tick regardless of which
  card is open) — no dedicated timer of its own, matching the task's own
  "reuse the existing poll idiom" instruction (unlike the Raft/storage
  detail card beside it, `loadTabletDetailStorage`, which fetches once per
  selection only — this panel's data can change out from under an open
  selection via a background split, so it needed the extra per-tick
  refresh the storage card didn't). No action buttons (read-only, later PRs
  per the roadmap), no new admin route. Tests:
  `tests/dashboard_endpoint.rs::dashboard_u05_lineage_panel` (shell/script
  markers plus a live round trip against both kinds on a cluster that has
  never split) and `tests/admin_endpoint.rs::
  admin_system_table_split_lineage_after_a_real_split` (a real 3-node
  cluster split through to cutover, asserting the `split_lineage` kind
  actually carries the `{id, value: {parent, ...}}` shape this panel
  parses for both children).
  **docs/roadmap.md U-05's third slice, the TABLET action family**
  (`dashboard_tablets.js`) added four gated buttons to `#tb-detail`'s own
  "Actions" section — Split, Flush, Compact, Reconfigure — over the four
  PRE-EXISTING routes (`POST /admin/tablet/split`, `POST /admin/storage/
  {flush,compact}`, `POST /admin/raftkv/reconfigure`); no new admin route.
  Each button is a `window.confirm` naming the tablet id and the action,
  posted through the same `postJSON` helper the Data Browser/Backups tabs'
  own gated mutations use (this crate's one mutation idiom — see
  `docs/roadmap.md`'s §4 Conventions note), with the route's response (or
  error) rendered in a small status line inside the card
  (`tbSetActionMsg`/`#tb-action-msg`) — never `alert()` — then the tab's
  existing `loadAll()` refresh, no new timer. **Targeting mirrors each
  route's own gating, not a uniform choice**: Split posts to `SEED` since
  `ClientCtx::trigger_split` resolves/forwards to the tablet's leader
  internally; Flush/Compact/Reconfigure post to `tbLeaderBase(tablet)` —
  the identical `lead.node.base` the pre-existing storage-detail card and
  "Open in Storage" button already resolve, re-derived nowhere else — since
  Flush/Compact need a node that locally hosts the tablet and Reconfigure
  is leader-only server-side (a `409` "retry on the leader" otherwise); a
  refusal is shown verbatim, never retried automatically. Reconfigure's
  voter-list input pre-fills from the tablet's current `replicas` and, like
  the Split-key input, survives this tab's own ~5s poll re-render via a
  module-level string kept in sync by an `input` listener (`tbSplitKeyInput`/
  `tbReconfigureVoters`) rather than being recomputed from scratch every
  tick — the same "don't clobber an in-flight edit" concern `dyTable`'s
  render-gate in `dashboard_core.js::render` already documents for the Data
  Browser. **The only gate on these four buttons is `window.confirm` plus
  this tab (and card) only ever rendering on a control-role console** — see
  ADR 0020's matching 2026-09-06 as-built note and ADR 0021's "Actions"
  amendment for why that is a deliberate, plainly-stated non-gate rather
  than an oversight: the admin port itself has no auth (ADR 0020), so
  anyone who can reach it can already call any of these four routes
  directly, button or not. `POST /admin/storage/compact` had **no**
  integration coverage anywhere in this crate before this slice (`/admin/
  storage/flush`'s own coverage predates it, `admin_endpoint.rs::
  admin_interface_surfaces_state_and_actions`) — added
  `tests/admin_endpoint.rs::admin_storage_compact_action`. Dashboard-wiring
  test: `tests/dashboard_endpoint.rs::dashboard_u05_tablet_actions`.
  **docs/roadmap.md U-05's fourth slice, the NODE action family**
  (`dashboard_node.js`) added a new card, `#nd-actions`, beside the
  control-plane members panel on the Node tab — three gated buttons over
  three PRE-EXISTING routes: Drain (`POST /admin/drain {node}`, ADR 0032
  PR3 decommission step 1), Remove (`POST /admin/member/remove {node}`,
  decommission step 2 — a refusal of a still-undrained node is shown
  verbatim, never retried), and Add member (`POST /admin/member/add
  {node}`, ADR 0030 online growth); no new admin route. **There is no
  separate "remove member" route to wire beyond Remove above** — `/admin/
  member/remove` already IS both "finish decommissioning a drained node"
  and "remove a member," the same route either way — so this family is
  three buttons, not four, over the three data-plane-membership routes
  `crates/animus-node/src/admin.rs`'s dispatch table actually has
  (`/admin/control/member/{add,remove}`, the **control-plane** counterpart,
  is the separate members-panel PR the roadmap already calls out — not this
  slice). Same house style as the tablet family: `window.confirm` naming
  the node id and the action → `postJSON` → the response/error in
  `#nd-action-msg` → the tab's existing `loadAll()` refresh on success
  only. **Targeting is NOT uniform, mirroring each route's own server-side
  gating** (the tablet family's own precedent): Drain/Remove are
  local-control-leader-only and deliberately not relayed
  (`ClientCtx::admin_drain`/`admin_remove_member`'s own doc), so both post
  to `ndControlLeaderBase()` — the control leader's admin `base`, resolved
  from the identical cross-node fan-out (`STATE.nodes`, each node's own
  `/admin/raft.is_leader`) `computeHealth()`'s own `controlLeader` already
  reads, no extra probe; Add member IS relayed (`ClientCtx::
  admin_add_member`'s own doc — "works from any reachable admin port"), so
  it posts to `SEED`, this console's own node, needing no leader lookup at
  all. **The node-id input defaults to THIS node's own id** (`SELF.config.
  node_id` — how the Node tab already identifies "this node" everywhere
  else on this view) but stays a plain editable text field, since `animus
  admin drain <admin-addr> <node-id>`'s own `<node-id>` argument is
  arbitrary — typically the node actually being decommissioned, reached
  through a DIFFERENT (healthy) node's admin port, not necessarily the
  console's own node — and persists across this tab's own poll cadence via
  a module-level string kept in sync by an `input` listener
  (`ndActionNode`), the identical "don't clobber an in-flight edit"
  discipline `tbSplitKeyInput`/`tbReconfigureVoters` already use.
  **`/admin/member/add` has no dedicated `animus-cli` one-shot subcommand**
  (only `/admin/control/member/add` does) — in production this route is
  called by a joining node's own startup code, never by an operator
  directly, but it is a real, always-live, ungated POST route like every
  other one this dashboard already wires a button to, so it gets one here
  too. All three routes already had real-cluster integration coverage
  before this slice (`tests/decommission.rs`, `tests/cluster_growth.rs`,
  `tests/seed_join*.rs`, `tests/control_membership_admin.rs`) — no new
  `admin_endpoint.rs` test was needed, only the dashboard-wiring one:
  `tests/dashboard_endpoint.rs::dashboard_u05_node_actions`.
  **docs/roadmap.md U-05's fifth and LAST slice, the CONTROL-MEMBERS action
  family (2026-09-06)** — gated add/remove/transfer buttons on the
  control-plane members panel itself: `renderNodeControlMembers`'s per-row
  template gained a **Transfer leadership here** button (hidden on a
  member's own row while it already leads) and a **Remove** button, over
  the pre-existing `POST /admin/control/transfer {to}` (fa41fcb) and
  `POST /admin/control/member/remove {node}` (ADR 0037 PR3) routes; a new
  sibling card, `#nd-control-actions`, gained an **Add** control over the
  third pre-existing route, `POST /admin/control/member/add {node?, addr}`
  — no new admin route anywhere in this slice. Same house style as every
  earlier U-05 family: `window.confirm` naming the node id and the action →
  `postJSON` → the response/error in `#nd-control-msg` → `loadAll()`
  refresh on success only; Remove's response surfaces the server's own
  `warning` field verbatim (ADR 0037 §2's quorum-loss cases), never
  swallowed and never auto-retried with `force`. **All three target
  `ndControlLeaderBase()`** (ae0ad02's own resolver, reused unchanged) —
  every one of the three routes is local-control-leader-only and
  deliberately not relayed (`ClientCtx::admin_transfer_control_leadership`/
  `admin_remove_control_member`/`admin_add_control_member`'s own docs), the
  same reasoning that already put Drain/Remove on this resolver on the
  `#nd-actions` card beside it — unlike that card's own relayed Add member,
  every control-member action here needs the leader specifically.
  **Add's body needs an address, not just an id** — unlike the data-plane
  `/admin/member/add` (a joining node registers its own address
  separately), `/admin/control/member/add`'s wire body wants the new
  voter's own **internal control-Raft** listen address directly. `animus
  admin control-add`'s CLI form (`run_control_add`, `animus-cli`) resolves
  this by fetching the new node's own `/admin/config` first and reading its
  internal address — **fixed 2026-09-06**: ADR 0040 PR1 had merged the old
  `control`/`raftkv` address pair into one `addrs.internal` field, and the
  CLI's own runtime JSON lookup was left reading the removed top-level
  `control` field, so the 3-argument (operator-supplied-id) form of
  `control-add` had been silently broken since that merge (found while
  grounding this slice against the CLI, reported at the time rather than
  fixed since it was out of this slice's own scope). The read now goes
  through a small pure helper (`internal_addr_from_admin_config`,
  `animus-cli`), unit-tested against both the current and the removed
  legacy shape, plus a real-cluster regression pinning the wire shape
  (`tests/control_membership_admin.rs::
  admin_config_reports_the_internal_addr_the_cli_resolves_control_add_through`).
  **`addr` is a `String`, not a `std::net::SocketAddr` — fixed 2026-09-16,
  issue #913 (the same underlying gap issue #662 also reported)**:
  `AddControlMemberReq.addr` used to be `SocketAddr`-typed, so it could
  only ever deserialize a literal `ip:port`, never a DNS hostname — the
  one address surface in this admin API that hadn't caught up to the
  string/hostname-typed convention every other Kubernetes-facing address
  already uses (`RoleAddrs::advertise_host`, `--seed`, the `ProdEnv::
  merge_peer` peer book, `NodeAddrs.internal` itself). Fixed by widening
  the field to `String` — never a real DNS resolution step in
  `action_add_control_member` itself, since that handler runs generic
  over `E: Env` and real I/O may only ever happen behind the `Env` seam
  (ADR 0003); resolution stays exactly where it already lived for every
  other such string, lazily at dial time via `TcpStream::connect`'s own
  `ToSocketAddrs` impl for `&str`. `animus admin control-add` needed no
  change at all — both its forms already built the request body from a
  plain `&str`/`String`, never parsed it as a `SocketAddr` (see
  `crates/animus-cli/CLAUDE.md`). This also let `animus-operator` drop its
  `ClusterApi::get_pod_ip` detour (ADR 0060's "The `SocketAddr` gap,
  closed" amendment) and hand the promoted pod's own stable DNS name
  straight to `member/add`, same as every other address it advertises.
  **Issue #662's own addition on top**: widening `addr` to a bare `String`
  also removed the free shape-checking `SocketAddr::deserialize` used to
  give for free, so the handler now runs a cheap `host:port` shape guard
  of its own (`looks_like_host_port`, a plain `400` for a garbled `addr`,
  never a `500`/panic).
  This dashboard control still sidesteps the whole problem rather than
  reproducing the CLI's own resolution step: it asks the
  operator for the new voter's internal address directly (two inputs, node
  id optional/blank-self-mints and address required, both persisted across
  this tab's poll cadence via `ndCtlAddNode`/`ndCtlAddAddr` — the same
  "don't clobber an in-flight edit" module-level-variable discipline
  `ndActionNode`/`tbReconfigureVoters` already use) rather than attempting
  a cross-origin fetch of another node's admin port, which this admin
  surface advertises no CORS support for anyway. **There is no separate
  `grow` route to wire** — `animus admin control-grow` is a purely
  client-side loop of the same `control/member/add` call, one pair at a
  time (`run_control_grow`, `animus-cli`), never a distinct server
  endpoint, so a "Grow" button would just be "Add" invoked repeatedly and
  adds no real capability this one control doesn't already offer — per the
  task's own instruction to skip and say so when a would-be second route
  turns out not to exist, this family is three actions (Transfer, Remove,
  Add), not four. **This closes docs/roadmap.md's whole U-05 section** —
  every bullet across all five PRs in the series has now landed; see ADR
  0020's and ADR 0021's own matching 2026-09-06 closing amendments.
  Regression: `tests/dashboard_endpoint.rs::
  dashboard_u05_control_member_actions`.
- **`console.rs`** + **`console.html`** + **`console.css`** + **`console.js`**
  — animusd console (ADR 0052's "AnimusDB Data Console"): a DynamoDB-shaped data app for
  application developers, on its own dedicated port (`RoleAddrs.console`) —
  never the admin port (documented no-auth, trusted-interface-only, ADR
  0020) and never a route on the DynamoDB wire listener. **The pure routing
  moved to `animus_node::console` (ADR 0061 rung C4c)** — every request/
  response type, the `ConsoleBackend` trait, and `route` itself, moved
  nearly verbatim (that module was already at this rung's target shape).
  This file is now a thin wrapper: `serve`/`handle_conn` (the real
  `TcpListener`/`TcpStream` accept loop, never under `SimEnv`), the three
  `include_str!`'d shell assets (kept here, alongside the shared
  `fonts.css`/`tokens.css` `dashboard.rs`'s operator console also
  `include_str!`s — moving them would mean duplicating or reaching across
  the crate boundary, which this rung's "no behaviour change" charter isn't
  here to buy), and re-exports of the types `lib.rs`'s `impl
  console::ConsoleBackend for ClientCtx` names by path. See
  `animus-node/CLAUDE.md`'s own rung C4c entry for the moved module's
  design. Bound on combined
  and data-only nodes only; a control-only node hosts no CP-data tablet, so
  it binds none (`BoundControlNode::start_control_with` passes `None` into
  `spawn_common_tail`'s `console_listener` parameter). **This module still
  takes no `ClientCtx` (PR2's tables-list screen, PR3's Config tab, PR4's
  Items tab, and PR5's Stream data tab)** —
  a structural enforcement, not just a documented rule, of the console's one
  defining constraint: it must never surface cluster-shaped state (nodes,
  replicas, tablets, Raft, quorum, leaders, placement, health). PR2 added
  this listener's first JSON endpoint, `GET /console/api/tables`, without
  widening that boundary: `console::serve` takes a `console::
  TableSnapshotFn` (`Arc<dyn Fn() -> Vec<console::TableSummary>>`) instead
  of a `ClientCtx`/`Metadata` reference — a closure `lib.rs::
  spawn_common_tail` builds from `ctx.effective_metadata()` and
  `lib.rs::console_table_summaries` (the **one** function in the crate that
  reads the schema catalog on the console's behalf; see ADR 0052's
  2026-08-20 amendment for why that projection exists instead of reusing
  `/admin/status`). **PR3 (the table page's Config tab) needs more than
  reads — it mutates a table's GSIs/stream/TTL and can delete the table —
  so the seam widens from one closure to a small `async_trait`
  `console::ConsoleBackend` trait** (`table_detail`/`add_gsi`/`drop_gsi`/
  `set_stream`/`set_ttl`/`delete_table`), `serve`'s second parameter
  alongside `TableSnapshotFn` (which stays exactly as PR2 left it — a
  parameterless, infallible read has no reason to move onto the new trait).
  The widening is in *shape* only, never in *kind*: every method still
  takes and returns nothing but plain owned console types (`TableDetail`,
  `GsiDetail`, `LsiDetail`, `AddGsiRequest`, `SetStreamRequest`,
  `SetTtlRequest`, `ConsoleError`) — `console.rs` imports no `Metadata`/
  `TableSchema`/`IndexKind`/`IndexDef`/any schema-catalog type before or
  after PR3; `lib.rs`'s `impl console::ConsoleBackend for ClientCtx` (built
  into an `Arc<dyn ConsoleBackend>` alongside the `TableSnapshotFn` closure
  in `spawn_common_tail`) is the trait's one implementor and the only place
  a schema-catalog type is ever in scope on the console's behalf — see ADR
  0052's second 2026-08-20 amendment for the full design, including why
  `add_gsi`/`drop_gsi`/`set_stream`/`set_ttl` build the same JSON body a
  real DynamoDB client would and call `crate::dynamo::execute_routed` (the
  identical function the real edge and `POST /admin/data/dynamo` already
  call) rather than re-deriving `MetaCommand` proposals directly — **since
  issue #319/W-05, `add_gsi` also builds an `AttributeDefinitions` entry
  for each of `AddGsiRequest`'s new optional `hash_attribute_type`/
  `sort_attribute_type` fields** (validated case-insensitively against
  `S`/`N`/`B` by `console_validate_attribute_type`, a `400` on anything
  else) so a type the console form's picker declares survives into the
  replicated catalog exactly like a real DynamoDB `UpdateTable` call's own
  `AttributeDefinitions` would — `console.js`'s Add-GSI form (`saveGsi`)
  is the only console screen with this control; the create-table form's
  `CreateGsiRequest`/`CreateLsiRequest` remain deliberately type-less (a
  console-form scope cut, not a mechanism gap — see `console.rs`'s own
  `CreateTableRequest` doc), while
  `delete_table` — not a DynamoDB wire operation at all — calls the same
  `ClientCtx::drop_table` `admin.rs::action_drop_table` does. A GSI and an
  LSI render from two distinct types/templates (`GsiDetail`/`gsiRowHtml` vs.
  `LsiDetail`/`lsiRowHtml`), never a shared shape with optional fields — an
  LSI is a scope inside the table's own storage, not a separate
  materialized table, has no lifecycle status, and can't be dropped.
  `console.rs` imports no `Metadata`/`TableSchema`/`IndexKind`/any
  schema-catalog type — only the plain owned console types both seams hand
  it. Item count/size are still deliberately absent from the tables-list
  projection (PR2's ADR amendment) pending a server-side rollup — do not
  fan out to `/admin/*` from here to backfill them. `console.js` is the
  client-side app: a `location.pathname`-based router (mirroring
  `dashboard_core.js::activateTab`'s idiom, but via real `<a href>`
  navigation rather than push-state) rendering the tables list, a table's
  own page, or the create-table form (PR6) at `/console/ui/tables/new` —
  the server serves the identical static shell for every `/console/ui/*`
  path (`is_shell_path`, unchanged since PR1) regardless of which of those
  the client then renders. **PR4 (the table
  page's Items tab) widens `ConsoleBackend` a second time — five more
  methods (`scan_items`/`query_items`/`get_item`/`put_item`/
  `delete_item`), same shape/kind discipline as PR3's own widening** —
  every one still takes/returns only plain owned console types. The one
  new type worth its own note is `console::WireItem` (`serde_json::Map`,
  DynamoDB's own `{"attr": {"S": "value"}}` shape): unlike every other type
  in this module, an item is deliberately **not** projected into a
  console-only shape — there is no fixed "console item shape" to project
  onto (a DynamoDB row is schemaless beyond its declared key attributes), so
  `WireItem` passes straight through every one of the five new methods;
  `console.rs` never interprets an attribute name or value, only moves the
  map between the wire and the HTTP body. See ADR 0052's third 2026-08-20
  amendment for the full reasoning, including why the table page's two tabs
  (Config, default; Items) are two real routes
  (`/console/ui/tables/{name}` vs. `/console/ui/tables/{name}/items`) rather
  than one shared-page pushState toggle — `console.js`'s own Settings/
  Indexes/Danger-zone jump nav (`#settings`/`#indexes`/`#danger`, now
  rendered by `renderConfigTab`, called from `renderTablePage`'s tab
  dispatch) stays a plain same-page anchor, unchanged from PR3 — and why
  `Query` (unlike `Scan`) had no "Load more" as of this PR: `animus_dynamo::
  wire::decode_query` never parsed a `Limit`/`ExclusiveStartKey` at all, a
  pre-existing gap in the underlying wire layer this PR did not attempt to
  paper over client-side. **That wire-layer gap is since closed** (`Query`
  now paginates exactly like `Scan` — see `crates/animus-dynamo/CLAUDE.md`'s
  "Still deferred" entry for the mechanism), but `console.rs`'s
  `QueryItemsRequest` still doesn't expose `limit`/`exclusive_start_key`, so
  the Items tab's "Load more" gap for `Query` remains a separate,
  not-yet-done console-side follow-up rather than a wire-layer one.
  Scanning/querying a named GSI/LSI (`index_name`,
  a real closed set from this same table's own `TableDetail.gsis`/`lsis` —
  rendered with a `<select>`, never free text) fell out cleanly: `lib.rs`'s
  `query_items` resolves the partition/sort attribute names to query by
  from the replicated catalog server-side, the same way `add_gsi`/
  `table_detail` already read it, rather than asking the client to know or
  type them. **PR5 (the table page's Stream data tab, its third and final
  tab) widens `ConsoleBackend` a third time — three more methods
  (`stream_shards`/`get_shard_iterator`/`get_stream_records`), same
  discipline again**: every one built on the real `ListStreams`/
  `DescribeStream`/`GetShardIterator`/`GetRecords` wire operations
  (`crate::dynamo::execute_routed(self, "DynamoDBStreams_20120810.<Op>",
  ..)`, the streams sibling of the `DynamoDB_20120810.*` target every
  earlier PR's mutation already routes through). **This is the PR where
  the "never show cluster state" rule gets genuinely sharp**: a DynamoDB
  Streams shard is *implemented* as a seal epoch of one tablet's own
  change log (ADR 0042/0043), so `console::ShardSummary::shard_id`
  literally embeds a tablet id and a seal epoch
  (`shardId-<tablet>-<epoch>`) as digits. It is surfaced anyway — the id is
  DynamoDB's own public wire identifier, not this console's invention; a
  real client already receives exactly this string from `DescribeStream`
  and passes it back to `GetShardIterator`, so hiding it would make the
  tab useless for the "why did my row vanish" debugging it exists for. What
  never crosses `ConsoleBackend`'s new methods, structurally (no
  `TabletId`/`NodeId`/replica-set type in any of their signatures): which
  node/replica currently serves a shard, and a seal's own storage-internal
  `object_id`/`replicas` (ADR 0042 §10). A table with no stream gets the
  same "honest empty answer, not an error" treatment PR4's `get_item`
  established for a missing key: `stream_shards` returns `enabled: false`
  with a `200`, and `console.js` renders a plain "no stream enabled"
  message pointing at the Config tab's Settings section rather than a
  grid that looks broken. The shard list paginates over `DescribeStream`'s
  own real `ExclusiveStartShardId`/`LastEvaluatedShardId` contract (a `GET`
  with a query param, since a shard id — unlike `Scan`'s `ExclusiveStartKey`
  — is a flat string); a shard's records page over `GetShardIterator`/
  `GetRecords`'s own `NextShardIterator` walk, the honest paging equivalent
  of PR4's `ExclusiveStartKey` walk. `console::StreamRecordsPage::records`
  passes DynamoDB's own `Record` wire shape straight through, unprojected —
  the same "no fixed console shape to project onto" call PR4's `WireItem`
  already made, now including a TTL-reaper delete's `userIdentity` (ADR
  0051 §7) when present, which `console.js` renders as a small "TTL expiry"
  badge next to the event pill. See ADR 0052's fourth 2026-08-20 amendment
  for the full reasoning, including the "closed set gets a real control"
  call for the iterator-type picker (`TRIM_HORIZON`/`LATEST`/
  `AT_SEQUENCE_NUMBER`/`AFTER_SEQUENCE_NUMBER`, DynamoDB's own closed set)
  and why the Stream tab scopes to a table's *current* stream only,
  deliberately not the disable-grace-window pair ADR 0042 §4/§11 lets
  coexist on the raw wire. **PR6 (the create-table form) ships the
  console's last screen and widens `ConsoleBackend` a fourth and final
  time — one more method, `create_table`** — completing the console's
  three-screen set (tables list, a table's own page with its three tabs,
  and the create-table form). `POST /console/api/tables`
  (`console::CreateTableRequest` in, `console::TableDetail` out, same
  `execute_routed`-reuse discipline as every mutation before it: a real
  `CreateTable` call, plus a follow-up `UpdateTimeToLive` call for TTL,
  since `CreateTable`'s own wire operation carries no TTL field) covers
  table name, partition key (a real `S`/`N`/`B` control — `CreateTable`
  genuinely records a **base table** key's declared type), an optional
  sort key, any LSIs, any GSIs (with a projection), a stream, and TTL.
  **LSIs are declarable *only* on this form** — `ConsoleBackend` has no
  `add_lsi`/`drop_lsi` and never will, since a DynamoDB LSI is
  create-time-only by DynamoDB's own contract, not a policy this console
  chose (`console::CreateLsiRequest`'s own doc states this). Tracing
  `CreateTable`'s own decoder for this PR found that an index's key
  attribute gets **no** recorded type even when the index is declared at
  `CreateTable` time — `schema::to_control` only ever builds a `ColumnDef`
  for the base table's own partition/sort key, and `schema::
  index_to_control` (used identically for every `CreateTable`-declared
  index) never receives `key_types` at all — correcting PR3's own ADR text,
  which had asserted the opposite without tracing it; `CreateGsiRequest`/
  `CreateLsiRequest` accordingly ask for index key attribute *names* only,
  same as the Add-GSI form. A projection genuinely *does* survive
  (`decode_index_entry` parses `Projection` for every declared index
  regardless of kind), so this PR adds a real `ALL`/`KEYS_ONLY`/`INCLUDE`
  control plus a new `console::ProjectionSummary` field on `GsiDetail`
  (rendered for every GSI, not just create-time ones). Two maintainer
  corrections from earlier drafts, both now load-bearing: the sort-key
  toggle that gates the LSI section defaults **on** (a blocked LSI section
  with no visible way to unblock it was the exact defect flagged); stream-
  enabled/TTL-enabled are `console.js`'s existing `toggleSwitch`, never a
  segmented `ENABLED`/`DISABLED` pair (segmented stays reserved for the
  form's genuinely closed sets — stream view type, GSI projection type).
  See ADR 0052's fifth 2026-08-20 amendment for the full design, and the
  fourth amendment (referenced above) plus that ADR generally for why the
  console does *not* join the replicated `NodeAddrs` book — no other node
  ever needs to resolve it.
- **`TableDetail` gains `pitr`/`backups` (roadmap U-03, ADR 0059 §3/§4/§9)**
  — no `ConsoleBackend` widening this time (unlike every PR above): both
  new fields are read-only projections `console_table_detail`
  (`lib.rs`) builds alongside the GSI/LSI/stream/TTL fields it already
  computes, so `table_detail`'s existing one method covers them for free.
  `pitr: Option<console::PitrStatus>` is `None` when continuous backups are
  disabled — an `Option` on the *outer* field replacing the `enabled: bool`
  companion-field shape `StreamSummary`/`TtlSummary` use, since there is
  nothing else to carry when disabled; `Some` reuses `dynamo::
  pitr_description` **verbatim** (widened to `pub(crate)`) rather than
  re-deriving `DescribeContinuousBackups`'s own restore-window computation
  a second way. `backups: Vec<console::BackupSummary>` (`backup_id`/
  `status`/`created_wall_ms` only — never a node/tablet/replica/object-path
  detail, ADR 0052's own rule) is `meta.backups` filtered to this table's
  own rows, excluding an `Expired`/`Failed` row (the identical filter
  `visible_backup`/`list_backups` already apply) and a PITR base snapshot
  (`meta.pitr_base_backups` — internal machinery, never a user's own
  `CreateBackup`, mirroring `ListBackups`' own default `USER`-only filter);
  `dynamo::backup_wire_status` (also widened to `pub(crate)`) supplies the
  same `CREATING`/`AVAILABLE`/`DELETED` label `DescribeBackup`/`ListBackups`
  use. **Table-scoped, not backup-scoped**: a backup outliving its dropped
  source table (ADR 0059 §3's own "scar") never appears here — this list is
  for a live table's own detail page only, reached instead via
  `DescribeBackup`/`ListBackups` directly. `console.js`'s Config tab gained
  a fourth jump-nav section, "Backups" (`renderBackupsSection`, between
  Indexes and Danger zone) — a read-only fact strip for the PITR status
  plus a plain list for on-demand backups, no new endpoint and no edit
  affordance (this item adds no way to enable PITR or create a backup from
  the console — only DynamoDB's own `UpdateContinuousBackups`/
  `CreateBackup` calls do that today). Tests:
  `tests/console_table_config.rs`'s
  `table_detail_with_no_pitr_or_backups_is_null_and_empty`/
  `table_detail_shows_pitr_status_and_backups`.

## Overload and resource bounds (R-01 (d), ADR 0074 §2)

`overload.rs` holds `CountGate` (non-blocking atomic permit counter),
`OverloadState` (on `ClientCtx::overload`) and `shed_connection` (bounded
refusal tasks). Limits come from `RoleAddrs::overload` (`config::
OverloadSection`, per node, absent = defaults; `--max-connections`/
`--max-inflight` on `--config/--node`, `data`, `join`; zero rejected). The
DynamoDB listener sheds over `max_connections` with a 503 and closes; `handle_conn`
sheds over `max_inflight_requests` with `ServiceUnavailable` around `dispatch`
(`/metrics` exempt). Admin/console and the client/intra listeners have their own
caps. Counters `overload_shed_{conn_cap,admission,admin_conn_cap,peer_conn_cap}`.
Full table, memory audit, disk-full trace and design: `docs/resource-bounds.md`.
Adding a field to `RoleAddrs` hits the usual ~80-literal `E0063` fan-out.
Real-TCP regression: `tests/overload.rs`.

## CLI reference

**Run-mode validation order (issue #1422).** `run()` derives a `Mode`
(`Config`/`Cluster`/`Split`/`Idle`) once after argument parsing, then errors
in this order: (a) mode conflicts (`--config` vs `--cluster` vs
`--cluster-control/--cluster-data`, an unpaired split flag), (b) flags that
do not fit the mode, from the single `FLAG_RULES` table (flag spellings and
the modes they are allowed in), (c) only then file loads
(`--dynamo-auth`, S3 credentials, the config file). So `--cluster 3
--cluster-control 1 --cores 4` reports the conflict, not `--cores`. In
`--cluster-control/--cluster-data` mode the flags that path never honoured
are hard errors, not silent gaps: `--label*`, `--advertise-host`, the four
throttle flags, `--stream-seal-*`/`--stream-retention`, `--segment-store`,
`--backup-store`, `--s3-credentials`, `--allow-insecure-s3`,
`--export-s3-*`, plus the already-rejected `--tls-*`, `--max-connections`/
`--max-inflight`/`--queued-bytes-budget`, `--encryption-key` and the
config-only knobs. Honoured there: `--dir`, `--ip`, `--ephemeral`,
`--auto-split-*`, `--orphan-sweep-after`, `--quiesce-after`, the
heartbeat/shared-wal toggles, `--dynamo-auth`. A new flag goes in the table
(its `seen_flags` spelling is recorded in the parse loop), with a test in
`main.rs`'s `mode_check` group.

`main.rs --help` (or the `gen-config`/`join`/`control`/`data` subcommand
help) prints the full invocation reference (durable LSM backend by
default; `--ephemeral` selects the volatile memory engine). Notes not
obvious from `--help` alone:

**`--dynamo-auth PATH` (ADR 0057)** — a JSON file of the same shape as a
`ClusterConfig`'s own `dynamo_auth` section (`{"credentials": {"AKID...":
"secret...", ...}}`), naming the client DynamoDB port's SigV4 credential
store. Accepted by `run`'s shared flag parser (so it applies to `--config
FILE --node I` and `--cluster N`) and by `data`'s own parser (`data --config
FILE --node I` and `data --seed ...`) — the config-less shapes (`--cluster
N`, `--cluster-control`/`--cluster-data`, `data --seed`) have no other way
to supply credentials; `--config`/`data --config` can instead put the
`dynamo_auth` section directly in the config file. Supplying credentials
**both** ways (a config file whose own section is present, **and** the
flag) is a hard startup error (`apply_dynamo_auth_flag`) — never a silent
precedence rule. Not accepted by `join`/`control` (a control-only node never
binds the dynamo listener). Omitted (the default), auth stays disabled —
byte-identical to pre-ADR-0057 behavior.

**`--segment-store`/`--backup-store s3://bucket[/prefix]?endpoint=...&region=...
[&path_style=true][&insecure_http=true]` (S-04 PR 2)** — an S3-compatible
bucket in place of the default `cluster`/`fs:PATH` opt-ins; see this file's
own Gotchas entry (grep "S-04 PR 2") for the full design. Needs
`--s3-credentials PATH` (a standalone JSON credentials file — never a
`ClusterConfig` field) or the `ANIMUS_S3_ACCESS_KEY_ID`/
`ANIMUS_S3_SECRET_ACCESS_KEY` environment variables; a plaintext
`insecure_http=true` endpoint needs `--allow-insecure-s3` too unless it's
loopback. Reaches `run` (`--config`/`--node` and `--cluster N`),
`run_control`, and — since issue #676 — `join` and `data --seed` too (the
two real growth paths, threaded through `run_node_join_with_settings`/
`run_node_data_join_with_settings`). **`--cluster-control`/`--cluster-data`
hard-errors on both flags (issue #1422; `start_split_cluster_with_growth`
hardcodes the default `Cluster` store for every data-role node it stands up,
so they used to be silently ignored), and `data --config` remains a
documented gap**: it has no `cluster_settings`-shaped route to either
store the way it does for `quiesce_after_secs`/`heartbeat_batch`/
`shared_wal`.

**`--tls-cert PATH --tls-key PATH --tls-ca PATH` (ADR 0064, S-01 commit
2)** — this **one process's own** TLS material: all three or none (the
internal wire is always mutual TLS the moment TLS is configured at all, so
there is never a legitimate case with a cert/key but no CA to verify peers
against). Accepted by `run`'s shared flag parser for **`--config
FILE --node I` only** (applied onto `config.nodes[index]` via
`apply_tls_flag` — the same per-node-entry shape `--advertise-host` uses,
**not** `--dynamo-auth`'s cluster-wide one, since TLS material is
inherently per-node) and by `data`'s parser for **both** `data --config
FILE --node I` (same per-node merge) and `data --seed ...` (no config file
at all on that path — the flag sets `RoleAddrs::tls` directly, no conflict
to check). Supplying a `tls` section both in the config file's own
`nodes[index]` entry and via the flag is a hard startup error, the
identical "specify it one way, not both" contract `--dynamo-auth`/
`--advertise-host` already use. **Not accepted by `--cluster N`/
`--cluster-control`/`--cluster-data`/`join`/`control`** — the two
in-process dev-cluster modes have no per-node config entries to apply the
flag to and **hard-error** rather than silently ignore it (a deliberate
departure from those paths' usual silent-gap precedent for other flags —
see `main.rs`'s own doc for why silently downgrading a requested-TLS
cluster to plaintext is a worse failure mode than an explicit rejection);
`join`/`control` simply mirror `--dynamo-auth`'s own non-acceptance there.
A real multi-node deployment wanting TLS should bake every node's `tls`
section into one shared config file up front (the shape a Kubernetes
ConfigMap naturally wants, commit 3's target) rather than relying on each
process's own `--tls-*` flags to agree — see `ClusterConfig::validate_tls`'s
own doc for exactly why the flag route can't be cross-checked at any one
process's own startup. Every port a node binds gets **mutual** TLS on
`internal`/`intra`, **server-only** TLS on `client`/`dynamo`/`admin`/
`console` (`Node::bind`/`bind_control`/`bind_data`, `TlsMaterial::
acceptor` vs `server_acceptor`) — see this file's "TLS" section below for
the full design. Omitted (the default), every listener/dialer stays plain
TCP, byte-identical to before this ADR.

**`--encryption-key PATH` (ADR 0069, S-03 PR 1 and 2)** — this node's own data
directory encryption key file (`animus_env::EncryptionKey::
load_from_file`'s format: 64 hex characters, optionally a trailing
newline; generate one with `openssl rand -hex 32 > key.hex`). Threads to
`RoleAddrs::encryption_key_path: Option<String>` — **per-node**, mirroring
`tls`'s own shape (not `dynamo_auth`'s cluster-wide one), since each
node's disk is independent. `--config FILE --node I`: merged onto that
one node's own config entry (`apply_encryption_key_flag`, the identical
"flag and config both set it is a hard error" contract `apply_tls_flag`
uses). `--cluster N`: the same path applied to every generated node
(`bind_cluster_with_advertise_host_and_key`) — each still writes to its
own distinct data directory, so one shared key just means every node's
disk is sealed under it. **Rejected outright** (a loud `Err`, matching
`--tls-*`'s own posture) by `--cluster-control`/`--cluster-data` — that
in-process dev path has no per-node config entries to apply the flag to,
the same posture `--tls-*` already has there (unchanged by issue #676:
"silently downgrading a requested-encryption cluster" is the identical
worse-failure-mode argument that path's own TLS gate already makes).
**Now also accepted by `animusd control`, `animusd join`, and `animusd
data --seed` (issue #676)** — `control` merges it onto
`config.nodes[index]` via `apply_encryption_key_flag`, identically to
`--config`/`--node`'s own combined-mode route above; `join`/`data --seed`
set `RoleAddrs::encryption_key_path` directly (no config file on either
path to conflict-check against, the same shape `--tls-*` already has
there). **`animusd data --config` remains a documented gap** — no CLI flag
of its own for this knob yet, unlike `--quiesce-after`/`--heartbeat-batch`/
`--shared-wal`'s S-06 `cluster_settings` route (a config file's own
`nodes[index].encryption_key_path` field still works there directly, since
`Node::bind_data` reads it the identical way `Node::bind`/`bind_control`
do). `Node::bind`/`bind_control`/`bind_data` each load
the key and call the new `ProdEnv::bind_with_tls_and_key` (`bind_with_
tls`'s general form, `animus-env`) instead of `bind_with_tls` — the loud
refusal (a key/directory mismatch in either direction) happens inside
that call, before any listener binds. Omitted (the default), every
node's disk stays plaintext, byte-for-byte pre-ADR-0069 behavior. See
`docs/adr/0069-encryption-at-rest.md` for the full design and
`crates/animus-env/CLAUDE.md`'s `encrypted.rs` entry for the wrapper
itself; `crates/animusd/tests/encryption_at_rest_e2e.rs` is the real
`ProdEnv`/disk/DynamoDB-wire regression.

**PR 2 also seals a `SegmentStore`, not just the `Disk` seam — and, since
the 2026-09-07 "As-built: cluster store" amendment (closing issue #680),
this now covers the DEFAULT `cluster` store too, not only the `fs:`/
`s3://` opt-ins**: the same `--encryption-key` (loaded once per
`Node::bind*`, cloned onto `BoundNode`/`BoundControlNode`/
`BoundDataNode::encryption_key`) is handed to `build_segment_store`/
`build_backup_store` (both `async`), which seal **every** variant —
`Cluster` (the default) included — under `animus_env::
EncryptedSegmentStore` when a key is configured. `Fs`/`S3` are unchanged
from PR 2 (`SegmentStoreHandle`/`BackupStoreHandle` each carry an
`EncryptedFs` variant; `S3` needed no new arm, since it already boxes
`Arc<dyn SegmentStore>`). **`Cluster`'s own local building block —
`SegmentStoreHandle::Cluster`/`BackupStoreHandle::Cluster`'s field type,
`ClusterSegmentStore<ProdEnv, LocalSegmentStore>` — is a single new
`pub(crate)` two-arm enum, `LocalSegmentStore { Plain(FsSegmentStore),
Encrypted(EncryptedSegmentStore<FsSegmentStore, ProdEnv>) }`**, occupying
`ClusterSegmentStore<E, S: SegmentStore>`'s own pre-existing generic
parameter `S` (never concretely `FsSegmentStore` inside that type to
begin with — the "widening" PR 2's own scope-cut paragraph worried about
turned out to be entirely local to `animusd`, zero changes to
`animus-cp-data`) — one variant each on `SegmentStoreHandle`/
`BackupStoreHandle`, never a fourth `EncryptedCluster` arm, so every
existing `match` on those two enums is untouched. `local_cluster_store
(env, dir, encryption_key)` is the one new helper both `build_segment_
store`/`build_backup_store`'s `Cluster` arms call — the identical
`Fs`-arm control flow (wrap in `EncryptedSegmentStore::open` when `Some`;
run `verify_or_init_segment_store_marker` directly and stay `Plain` when
`None`, the "off by default still checks" rule), factored out once rather
than duplicated a third time. **Key scope is cluster-wide for every
variant, `Cluster` included, not per-node** — unlike a `Disk` file, a
backup/PITR/stream-segment object is routinely read by a different node
than the one that wrote it, so every node sharing a store must be
configured with the identical key file; for `Cluster` this is the
existing deployment-wide `--encryption-key` convention, now load-bearing
for this store too (no second decision needed — see the ADR's
"As-built: cluster store" amendment). See `animus_env::
EncryptedSegmentStore`'s own module doc and the ADR's PR 2/"As-built:
cluster store" amendments for the full decision (including what a
mismatched-key node does: refuses loudly at its own startup, before it
ever binds a listener — never a silent half-encrypted cluster).
`crates/animusd/tests/encryption_at_rest_segment_store_e2e.rs` is the
real `ProdEnv` regression for the `fs:` opt-in store (unchanged): a
2-node cluster's `CreateBackup` on node 0 → `RestoreTableFromBackup` on
node 1 with the same key succeeds and the shared backup-store directory
never holds the plaintext value; a differently-keyed node against that
same directory, and a keyed node against an existing plaintext directory,
are both refused at startup. `crates/animusd/tests/
encryption_at_rest_default_cluster_store_e2e.rs` is its sibling for the
**default** store: the identical restore-across-nodes/no-plaintext-anywhere
proof but with every store left at its default (no `--segment-store`/
`--backup-store` at all) and covering both `<node dir>/segments` (the
streamed table's sealed shard) and `<node dir>/backups` (the on-demand
backup) at once, plus both loud-refusal directions — isolated from PR 1's
own `Disk`-seam marker (which lives at the sibling `<node dir>/internal`
directory, never scanned by the same `Disk::list()` call that guards
`<node dir>/segments`/`<node dir>/backups`) by constructing a target
directory carrying only the cluster store's own local content, never a
node's top-level marker/WAL/engine files — see that test file's own doc
and the ADR amendment's "Marker semantics" section for why that isolation
is needed at all.

**`--advertise-host NAME` (ADR 0060's advertise/dial split)** — this
node's own stable dial name, when its bind address isn't itself something a
peer can dial reliably (a Kubernetes pod's wildcard/pod-IP bind, whose IP
changes on every reschedule but whose own DNS name doesn't). Threads
`RoleAddrs::advertise_host: Option<String>` (`#[serde(default)]`, so an
absent/`None` config entry is byte-identical to pre-ADR-0060 behavior —
every self-registered address is the bind address itself, stringified via
`advertised_addr`) down to every place a bind `SocketAddr` becomes the
`host:port` string a peer actually dials: each `Bound{Node,ControlNode,
DataNode}`'s own `NodeAddrs` self-registration, its own peer-book entry
(`peer_entries`/`peer_entry`), and the **static** `ClusterConfig`-derived
seed (`ClusterConfig::peer_book`, and the `client_route`/`intra_route`
builders in `run_node_with`/`run_node_control`/`run_node_data`/
`run_node_growth`) — not just each node's own self-registered `NodeAddrs`,
since a fresh cluster's very first Raft dial happens before anything has
replicated once. One shared host for every port a `RoleAddrs` entry binds
(a real deployment advertises one pod identity, not six); bind addresses
themselves stay numeric and untouched everywhere. Accepted by `run`
(`--config`/`--node` — applied as an override onto that one node's own
config entry via `apply_advertise_host_flag`, the same both-ways-is-an-
error shape `--dynamo-auth` uses; `--cluster N` — applied uniformly to
every generated node, each still binding its own distinct ephemeral port so
`{host}:{port}` stays unique per node via
`bind_cluster_with_advertise_host`), `join`, and `data --seed`
(`run_data_join`). **Not accepted by `--cluster-control`/`--cluster-data`**
(`run_in_process_split_cluster` has no per-node-advertise-host wrapper to
call) or the standalone `control`/`data --config` subcommand paths beyond
what's listed — documented gaps, the same shape several other flags already
have on those entry points. `--seed`/`--advertise-host` together is what
lets a hostname (not just a numeric address) name a join target — see
`animus-env/CLAUDE.md`'s `ProdEnv` peer-book entry for the matching
production-seam half (`set_peers`/`merge_peer` are string-keyed end to end;
resolution happens only on the connect path). Tests: `tests/
advertise_host.rs` — a mixed-address two-node bootstrap proving a plain
node dials an advertising peer purely by its advertised name, a same-
identity restart on a different bind IP (`127.0.0.2`) that keeps
`Metadata.node_addrs` byte-identical because the advertised string never
changed (using a real, test-owned `/etc/hosts` entry to simulate the DNS
re-point a rescheduled pod would get — see `docs/engineering-lessons.md`
for why a static alias like `localhost` can't stand in for that), and a
3-node cluster whose every entry shares one advertised host, proving the
static config-derived peer book (not just self-registration) prefers it.

**The copy-based split-build driver (ADR 0050 Train B rungs 4-8) and the
`SplitMode` selector that chose between it and the in-place workflow below
were deleted whole in the copy-split-deletion endgame's Layer B1**
(`docs/adr/0058-*.md` rung 4) — `SplitBuild`/`split_driver_tick`/`ship`/
`ship_all`/`tail_pass`/`seed_row_bytes`/`packed_hlc`/`prefix_upper`/
`max_change_hlc`/`SEED_KINDS`/`SEED_CHUNK_BYTES`/`SPLIT_MAX_TAIL_PASSES`
(`index_drain.rs`), `ClientCtx::seed_rows_local`/`seed_child_rows`
(`write_path.rs`), the `SeedRows` wire RPC (`animus-node::wire`), and
`animusd::config::SplitMode`/`ClientCtx.split_mode`/`--split-mode
{copy,inplace}` are all gone; `tests/split_build.rs` was deleted earlier,
in Layer A. `ClientCtx::trigger_split` now unconditionally proposes
`MetaCommand::BeginSplitInPlace` — see its own doc, `schema.rs`.
`MetaCommand::BeginSplit` itself (and `split_child_placement`'s fork F5
placement-at-mint logic) was deleted in Layer B2. `animus_control::
select_replicas_balanced` (the placement primitive `split_child_placement`
used to call) stays in `animus-placement` — production-dead now, kept
since nothing in this layer's scope
justified touching that crate. What follows below is the **in-place**
workflow, which was always independent of the copy-based one apart from
sharing `trigger_split`'s choke point and (until Layer B1) the GSI-drain/
backfill-veto constants documented next.

**The in-place cutover driver** (`index_drain.rs::
inplace_split_driver_tick`) is `change_consumer_loop`'s in-place arm for a
`Splitting` parent this node leads — the only arm now that the copy-based
driver above it is gone, selected (still per-tablet, not per-node, though
there is no longer a second workflow to distinguish it from) by
`Tablet::inplace_split.is_some()` (a durable fact of the tablet's own
`Metadata` row, set only by `BeginSplitInPlace`). Everything upstream of
this — proposing the single-entry `KvCommand::SplitTablet` fork itself
(**since ADR 0062, immediately, with no learner-add-and-wait phase to run
first — every replica the fork touches already hosts the parent as an
ordinary voter**) and materializing both children's engines on every fork
participant — is entirely `animus_cp_data::host`'s own reconciler (ADR
0058 Train 2 rung 3; fork-first per ADR 0062 rung 5, unmodified by this
driver); this function has nothing to do until `CpGroup::pending_split()`
answers `Some` on this replica. Once forked, there is no build, no freeze,
no tail, no convergence bound — the atomic mint already fully formed both
children — so what is left is exactly the two pre-cutover vetoes the
deleted copy-based endgame used to share the constants for (GSI-drain,
accelerated via `gsi_caught_up`/`FROZEN_ENDGAME_GSI_DRAIN_MAX_PASSES`,
both of which stayed — the in-place driver is now their only caller;
backfill-seeder) run against the parent's own (now-frozen, static —
`SplitTablet` reuses `Freeze`'s exact whole-range seal discipline) change
log, plus the **streams final seal** anchored at the fork position
(`seal_now`, looped to exhaustion), before proposing
`MetaCommand::CutoverSplit` with the identical confirm-by-observation loop
(re-issued every tick until the parent vanishes from the map). Fully
idempotent across crash/re-lead with **no driver-local state at all**:
every check is a fresh read off durable/replicated state.

**Gotcha this rung found, in real `ProdEnv`, not `SimEnv`**: proposing
`CutoverSplit` the instant `pending_split()` is `Some` races
`animus_cp_data::host`'s own reconciler, which is a *different*,
independently-scheduled per-node loop (`tablet_host_reconciler_loop`).
The fork itself commits nothing on the control plane, so that reconciler's
`metadata_watch` wakes once (at `BeginSplitInPlace`'s own commit) and not
again until `CutoverSplit`'s — leaving its `RECONCILE_FALLBACK_INTERVAL`
(500ms) fallback as the only thing that can make it discover a completed
fork and run `HostAction::MaterializeSplitChild`. This driver's own
200ms-paced tick can — and, with no GSI/stream veto to wait on, routinely
does — get `CutoverSplit` committed before some replica's reconciler has
ticked even once since the fork, which then hosts the freshly-`Active`
child via the *wrong* (non-split) path once the parent's row — and with it
`Tablet::inplace_split`, the only signal that branch keys on — is gone:
permanent, silent data loss, not a transient blip. Closed by two additions,
both local to `animusd` (`lib.rs`): `tablet_host_reconciler_loop` shortens
its own fallback to `INPLACE_SPLIT_RECONCILE_INTERVAL` (50ms) for as long
as *any* tablet cluster-wide carries an in-place split intent — every fork
participant observes the identical `BeginSplitInPlace` commit and flips
into this cadence together, well before Stage 3 ever applies — and
`inplace_split_driver_tick` additionally requires
`INPLACE_SPLIT_MATERIALIZE_SETTLE_MS` (250ms, a small multiple of the new
50ms cadence) to have elapsed since the fork applied (`PendingSplit::ts`,
the same `env.now()`-derived clock `cutover_wall_ms` already uses — no
driver-local timer) **and** this replica's own `ctx.edge.hosted_groups()`
to already contain both children, before it may ever propose cutover. See
`docs/engineering-lessons.md`'s entry for the general lesson. E2e:
`tests/inplace_split_e2e.rs` — a real 3-node cluster, a paced continuous
writer riding kickoff through cutover
(asserting every acked write survives with its exact value, and observing
zero write refusals across every run once the fix landed), and a
streams-enabled variant walking a `GetRecords` iterator from the parent's
own shard 0 across the fork to both children's own shard 0s with no loss
or duplication.

`--auto-split-bytes B` (byte size), `--auto-split-change-rate RATE`
(streamed tables only, ADR 0042 §14 Fork F — bytes/sec of a tablet's own
`KIND_CHANGE` growth, `/admin/metrics`'s `stream_change_rates`), and
`--auto-split-ops-rate RATE` (W-09, ADR 0034 amendment — any table, ops/sec
of a tablet's own leader-side write rate, `/admin/metrics`'s
`request_rates`) are independent OR-gated triggers — any subset of them,
including none. (**The former key-count trigger, `--auto-split K`, was
removed** — see the root `CLAUDE.md`'s auto-split entry.)
`--auto-split-change-rate` closes the gap bytes structurally can't:
`CpGroup::approx_bytes` is base-scoped (ADR 0034), so a high-churn,
small-footprint streamed table never crosses a byte threshold regardless of
write rate — but only for a *streamed* table. `--auto-split-ops-rate`
closes the identical gap for **any** table (streamed or not): a tablet's
`RequestRateTracker` estimate is fed from every successful leader-side
write, not from the change log, so a plain table under heavy write load is
visible to it too. Neither
change-rate nor ops-rate has a production-tuned default — omitting a flag
disables that trigger entirely (zero behavior change); an operator must
pick its own `RATE` per workload. **All three flags reach every real
deployment shape, not just `--cluster N`/`--cluster-control`+
`--cluster-data`'s dev-cluster mode** — `--config`/`--node` and `animusd
data --config` reach them via a config file's `cluster_settings.
auto_split_{bytes,change_rate,ops_rate}` section instead of a CLI flag
(S-06, `config.rs`'s own module-map entry has the full mechanism and the
"CLI flag and config field both set is a hard error" contract);
`--cluster-control`/`--cluster-data` and the standalone `control`/`join`
subcommands have no route to that config-file section, a documented gap
S-06 itself names. **`--tablet-max-read-units`/`--tablet-max-write-units`
(ADR 0067, W-08b) are a fourth trigger's knobs, but not opt-in like the
three above** — they default to 3000/1000 (DynamoDB's own per-partition
ceilings) rather than to "disabled"; `0` disables one dimension. Plumbed
identically to `--throttle-read-units`/`--throttle-write-units` (CLI flag,
`cluster_settings.tablet_max_{read,write}_units` config field, same "one
way, not both" conflict check) — see this file's own "Throughput-derived
minimum tablet count" entry above for the trigger itself. **`--node I` is gone from
`join`/`data --seed` entirely** — there is no index to derive a
default port range from, so `--base-port` is **required** on both. `--id
NAME` proposes a durable identity (`NodeId::propose` validates it at the
CLI boundary); omitted, the node **self-mints** one (`NodeId::mint`) and
claims it via `MetaCommand::RegisterNode`'s registration CAS — closing ADR
0032's documented residual race (two simultaneous joiners choosing the same
identity) structurally, not just by convention. A self-minted join is
**ephemeral-identity**: a restart with a fresh dir mints a *new* id, and
the old id's `Member` entry lingers `Down`/address-less forever (never
reused, prunable via the existing `RemoveMember`/decommission path). `--id
NAME`'s durable, restart-stable identity is unaffected.

**`--seed`'s entries accept a hostname, not just a literal socket address**
— motivated directly by the Kubernetes operator deployment target (root
`CLAUDE.md`'s architecture map): a seed Service's DNS name, not a pod IP,
is the honest address to hand a joining pod. Seed entries flow through the
join chain as `host:port` strings (`main.rs::parse_seed_arg` →
`run_node_join`/`run_node_data_join`) and resolve at dial time via
`TcpStream::connect`'s own `ToSocketAddrs` handling — there is no
pre-resolution step to go stale, and a not-yet-propagating DNS record
behaves like an unreachable seed under the existing
`JOIN_RETRY_INTERVAL`/`JOIN_DISCOVERY_BUDGET` retry cadence. Regression:
`tests/seed_join_hostname.rs` (a real `localhost:<port>` seed, proven
through the same `run_node_join` entry point every other join test uses).

**`main.rs` now handles SIGTERM, not just Ctrl-C/SIGINT** (`unix`-only
`wait_for_ctrl_c`, `tokio::signal::unix::signal(SignalKind::terminate())`
raced via `select!` against `tokio::signal::ctrl_c()`) — a Kubernetes pod's
`preStop`/termination path sends SIGTERM, and without this every call
site's `shutdown_graceful()` was unreachable on pod eviction. A failure to
install the SIGTERM handler only logs a warning (Ctrl-C alone still works);
the non-`unix` build keeps the old Ctrl-C-only fallback, since this
workspace is linux-first (root `CLAUDE.md`'s env note) and SIGTERM has no
portable non-unix equivalent.

## Deployment shapes (ADR 0035)

Three shapes (combined/control-only/data-only), all built from the same
role assemblies — see ADR 0035 for the full design. **There is no
engine-less control-plane deployment shape**: `BoundControlNode::
start_control_with` **unconditionally** provisions one small dedicated
system-keyspace engine, since `Metadata` is `StateMachine::DRIVER_APPLIED`
and this engine is the durable home of the control plane's async apply
task's published cache (see `animus-control/CLAUDE.md`'s `node.rs`/
`mirror.rs` entries).

**Console binding (ADR 0052) follows the same split as `dynamo`**:
combined and data-only bind `RoleAddrs.console` (real CP-data tablets to
show); control-only does not (`Node::bind_control` never reads
`addrs.console` at all, and `BoundControlNode::start_control_with` passes
`None` for `spawn_common_tail`'s `console_listener` — `Node::console_addr()`
panics there, mirroring `dynamo_addr()`'s existing
control-only-panics contract).

## Request routing (CP)

The `ClientCtx` primitives resolve the tablet's group leader the same way via
`cp_route` (pure core: `topology::decide_cp_route`): `cp_read` (linearizable
ReadIndex), `cp_scan` (linearizable range read), and the kind-write family
(`cp_kind_write_raw`/`cp_kind_write_item`/`cp_kind_write`, all Raft-committed
and waited to durable+applied). **The plain routed write primitives
(`cp_write`/`cp_delete`/`cp_put`/`cp_batch_write`) were deleted in Train A
rung 5 (ADR 0049)** — every write surface now rides the kind path, so no
production sender of a bare/`Forwarded` plain write remains; the plain
`KvCommand::Put`/`Batch`/`Delete` variants and `cp_serve_forwarded`'s serve
arms for them stay (internal machinery + wire compat; the local halves
`cp_put_local`/`cp_delete_local`/`cp_batch_local` back those arms). The
plain client protocol's `Put`/`PutBatch`/`Delete` arms commit through
`dynamo::marker_batch_write_raw` (one `KindBatch` per tablet, one image-less
marker per mutation, full-raw-key-as-prefix; `Put`/`PutBatch` auto-provision
like the old `cp_put` did, `Delete` deliberately never does).

**`poll_probe` is the shared durable-before-ack confirm wait behind
`cp_batch_local`** (its other caller, the now-deleted `cp_kind_local`,
went with ADR 0054 step 4b; `cp_kind_eval_local`'s own confirm loop
consults `classify_kind_batch_outcome` directly rather than going through
`poll_probe` at all — see that method's own doc) — it prefers
`animus-cp-data`'s
per-`KindBatch` apply-time outcome (`RaftKvNode::kind_batch_outcome`) over a
raw value re-read, since value equality alone can't distinguish "my entry
no-op'd" from "my entry applied and a concurrent write then overwrote it"
(the second is a success). **A recorded `Applied` outcome is trusted as a
confirm only when its own term matches the term `ProposeResult::Accepted`
handed the proposer** (`classify_kind_batch_outcome`, a small pure predicate
factored
out specifically so this identity check is unit-testable in isolation —
`kind_batch_signal_tests`, above) — `ProposeResult::Accepted{index}` means
"appended to my own log," never "committed," so an *accepted but not yet
committed* entry's index can be reoccupied by a completely different
command if this node loses leadership first (Raft log-matching), and that
reoccupying entry's own `Applied` outcome would otherwise be read as a
confirm of the *original* proposer's write — the false-ack found in review
of PR #334, closed by pairing the outcome with the entry's own Raft term
(index **and** term together identify one entry, cluster-wide).
`ConditionFailed`/`Sealed` need no such check (a no-op is a no-op
regardless of whose entry occupies the index). See
`docs/engineering-lessons.md` for the full incident and
`animus-cp-data/tests/kind_batch_outcome_identity.rs` for the seed-
reproducible truncation regression that proves it end to end.

**Every confirm loop in `write_path.rs` — `cp_kind_eval_local`,
`cp_kind_eval_batch_local` (issue #996 layer 2, below), `cp_kind_raw_local`,
`cp_put_local`/`cp_delete_local`, and `poll_probe`'s
own `Inconclusive` tail — shares one wake-on-apply wait,
`write_path::wait_applied_past`.** It parks on the hosting tablet group's
`AppliedWatch` (`animus-cp-data`, a multi-waiter watch mirroring
`animus-control`'s `MetadataWatch`, ADR 0031, bumped at every site the
apply task's own `engine_applied` watermark advances) instead of sleeping
on any fixed interval, so a write whose entry commits+applies in a few ms
returns as soon as that happens rather than rounding up to a poll
checkpoint. **This replaced two earlier fixed-interval schemes in
sequence**: a flat `SCHEMA_POLL_INTERVAL` (50ms) — `cp_kind_eval_local`
regressed onto it with ADR 0054 step 3 (2026-09-05, fixed 2026-09-08) —
and, before that fix's own successor, an exponential back-off
(`CP_CONFIRM_POLL_INIT` 200µs doubling to `CP_CONFIRM_POLL_MAX` 5ms) every
loop here shared; that scheme was correct but still rounded every write up
to its own next doubling checkpoint (0.2/0.6/1.4/3.0/6.2ms), an average
half-a-step overshoot on top of real apply latency — wake-on-apply removes
the rounding entirely. `wait_applied_past` itself makes exactly ONE pass
(returns after the first wake or the `CP_CONFIRM_POLL_MAX` timeout, applied
or not; it must never loop internally: issue #1249, a confirm wait on an
index that never applies hung its request past `CLIENT_TIMEOUT` forever,
regression `wait_applied_past_deadline_tests`; see
`docs/lessons/testing/2026-10-10-a-nightly-only-corpus-failure-is-two-bugs-until-proven-one.md`)
and is thereby bounded by a
forced `CP_CONFIRM_POLL_MAX`-interval re-check, so a caller's own
`confirm_wait_is_futile`/deadline logic — which the helper never evaluates
itself — keeps firing on schedule even when the awaited index never
applies at all (a lost leadership). This is THE confirm loop for every
single-item write since ADR 0054 step 3 (`PutItem`/`UpdateItem`/
`DeleteItem`, the TTL reaper — the admin seeder rides the single-item
funnel unchanged since ADR 0021's 2026-09-09 amendment, no longer having
a per-item arm of its own) — a fixed poll
floor of any size caps sequential single-item write throughput
at however many of it fit in a second, regardless of how fast the
underlying Raft group actually commits, since the first check right after
`propose_kind_eval` is almost always `Inconclusive`. **`BatchWriteItem`'s
images-carrying arm no longer has a per-item confirm loop at all (issue
#996 layer 2, 2026-09-20)** — it now commits one `KvCommand::KindEvalBatch`
entry per tablet per chunk (`dynamo::kind_write_batch_at_leader` →
`ClientCtx::cp_kind_eval_batch_local`), so the loop above is entered once
per tablet group, not once per item; `cp_kind_eval_batch_local` reuses
this exact same `wait_applied_past`/`classify_kind_batch_outcome`/
`kind_batch_confirm_superseded` trio verbatim, never a bespoke
`!is_leader()` shortcut, and its lost-payload recovery
(`kind_eval_batch_confirmed`) is the batch-grain analogue of
`kind_eval_confirmed` below: an all-or-nothing best-effort re-read across
every item when every one is `ProbeIdentity::ValueProves`, or a whole-batch
`KIND_EVAL_CONFIRM_AMBIGUOUS` when any item is `RequiresOwnEntry` — see
that method's own doc for why the batch-grain recovery rule differs from
the singular one rather than sharing its code. Regression tests:
`write_path::kind_eval_confirm_wake_tests` (a virtual-time `SimEnv` bound,
never wall-clock, proving 20 sequential writes finish with **0ns** of
measured virtual time — see the module's own doc for the by-hand
before/after measurement) and `write_path::
wait_applied_past_futility_tests` (a three-voter `SimEnv` cluster proving
the forced re-check actually fires: an entry accepted-then-superseded by a
genuine leadership change, engineered with `Simulator::partition`/`heal`
rather than `transfer_leadership` — an armed transfer only freezes new
proposes, it does not stop an already-accepted entry from committing on a
healthy zero-latency link, so it never reproduced the never-applies
scenario this test needs). See `docs/engineering-lessons.md`'s matching
2026-09-08 entry for the copy-the-wrong-sibling root cause behind the
flat-poll regression, its very next entry for a *second*, latent bug that
same fix exposed (a fixture's `quiesce_after` shorter than
`auto_split_loop`'s own sweep period), and the later entry on the
exponential-poll-to-wake-on-apply follow-up itself — a caution for anyone
else speeding up a write-confirm path here.

**`poll_probe`'s value-equality fallback is idempotency-gated (issue #469).**
When `classify_kind_batch_outcome` is `Inconclusive` (not yet applied, aged
out of the bounded outcome map, or applied-but-not-yet-readable), `poll_probe`
used to fall back to plain value equality — "does the key already hold the
bytes I proposed?" — at both sites in its loop, unconditionally. That fallback
proves the bytes are *visible*, never that *this proposer's entry* put them
there, and for a **non-idempotent** write (a numeric `ADD`) that distinction
was load-bearing, not academic — this bug was found on the pre-ADR-0054
leader-evaluated design, where `kind_write_item_at_leader` read `old` under
`ctx.data().rmw_lock` (released *before* proposing, issue #285), so two
concurrent evaluators of the same key could read the identical stale `old`
and compute byte-identical `new` (a pure function of `(cur, delta)`) —
nothing downstream disambiguated them. Each proposed an entry carrying those
same bytes guarded by an own-key OCC seatbelt keyed to that same stale `old`;
the first to apply won the seatbelt and wrote the bytes, every later one
legitimately `ConditionFailed`ed. In the window after the winner's bytes were
visible and before a *loser* entry's own outcome was recorded, the old
ungated fallback matched on value alone and returned `Confirmed` for the
loser — acking an increment that never applied. Fixed by threading
`ProbeIdentity` (`ValueProves`/`RequiresOwnEntry`) down from whichever caller
already knows `dynamo::kind_write_is_idempotent`'s answer; `cp_batch_local`
hardcodes `ValueProves` since the raw `Batch` command only ever carries Put
semantics, never `ADD` — `poll_probe` never recomputes idempotency itself.
**`ProbeIdentity` outlived the mechanism it was built for**: ADR 0054
deleted `cp_kind_local`/`rmw_lock` and the leader-side read entirely, but
the same enum now gates `cp_kind_eval_local`'s own, analogous lost-payload
recovery (`kind_eval_confirmed`, `write_path.rs`) — whether a best-effort
re-read can stand in for a leader-local `old`/`new` slot that aged out from
under an unusually slow confirm; `kind_write_item_at_leader` still passes
the identical `kind_write_is_idempotent`-derived identity into that call. A
non-idempotent write's `Inconclusive` branch now never consults `local_get`
at all, at either site; it keeps polling `classify_kind_batch_outcome` for
its own (index, term) until that resolves or the deadline ends the wait in
`TimedOut`. Idempotent writes (Put/Delete/SET/REMOVE, a set union or
difference) keep both fallbacks exactly as they were — any entry landing
those exact bytes is a legitimate success regardless of whose entry it was.
Regression: `write_path.rs`'s in-crate `poll_probe_identity_tests` (a
`SimEnv`-driven single-voter `RaftKvNode` harness that proposes a second
`KindBatch` with the same bytes as an already-applied first entry, engineered
to legitimately `ConditionFailed`, and drives `poll_probe` directly for the
second entry's own accepted-but-unapplied window).

**`cp_kind_raw_local` did NOT go through `poll_probe` — until issue #911.**
It had its own bespoke confirm loop, value-equality-only, that trusted
`decide::confirm_wait_is_futile`'s `!is_leader()` clause as proof an
accepted entry was lost. That clause's own doc is candid that this is only
safe when "a retry is then a harmless idempotent duplicate" — true for
every OTHER caller here, false for a raw kind batch: a spurious second
accepted entry mints its own fresh HLC `ts` (ADR 0049's
`materialize_derived`), so it is a genuinely **doubled** change-log/marker
record, not just wasted work — a real duplicate DynamoDB Streams/backfill-
drain event for a write the client made once. Fixed the same way ADR 0049's
own 2026-09-16 amendment records: `cp_kind_raw_local` now checks
`classify_kind_batch_outcome`'s (index, term) identity first, and only
fails fast once that channel (or `engine_applied_index` passing the
accepted index) proves something else decided the slot — "nothing decided
yet" no longer ends the wait on `!is_leader()` alone, bounded by the same
`CLIENT_TIMEOUT` as before. Regression: `write_path.rs`'s
`cp_kind_raw_local_outcome_confirm_tests` (a three-voter group, no faults
at all — an unrelated concurrent write overwrites the probed key between
accept and confirm, reproducing the identical false-negative class
deterministically) and `cp_kind_raw_local_genuine_loss_tests` (proves the
fast-fail path for an actually-truncated entry is unchanged).

**`cp_kind_eval_local` carried the identical `!is_leader()` hazard,
unfixed, until issue #967.** Unlike `cp_kind_raw_local`, it already used
`classify_kind_batch_outcome` as its *primary* confirm channel (it has no
value-equality fallback at all — apply computes the written bytes itself),
but its `Inconclusive` fallthrough still called `decide::
confirm_wait_is_futile` verbatim before falling back to one more identity
check and giving up — so the same term-bump false negative reached the ADR
0054 single-item `PutItem`/`UpdateItem`/`DeleteItem` path too (caught by
`batch_write.rs::batched_write_beats_per_key`'s exact per-key propose-count
assertion under CI load: 200 `PutItem`s accepted 201 proposals). Fixed
identically, and the shared leadership-independent check between the two
loops is now one function, `kind_batch_confirm_superseded`
(`crates/animusd/src/lib.rs`, directly unit-tested in
`kind_batch_confirm_superseded_tests`) — both `cp_kind_raw_local` and
`cp_kind_eval_local` call it instead of re-deriving the check inline, so a
future third caller cannot reintroduce this by hand-rolling it again.
Regression: `write_path.rs`'s `cp_kind_eval_local_genuine_loss_tests`
(mirrors `cp_kind_raw_local_genuine_loss_tests` — proves the fast-fail path
for a genuinely truncated entry is unchanged for this loop too). The
literal term-bump-without-loss window (this node's `is_leader()` flipping
false while its own accepted entry is still genuinely pending) was, as for
issue #911, not itself reliably reproducible in `SimEnv` — see
`docs/lessons/code-patterns/2026-09-16-is-leader-false-is-not-proof-a-write-is-lost.md`
for why the direct unit tests of the extracted decision function, plus the
fast-fail regression above, are this fix's actual test evidence rather than
a live-race reproduction.

**`poll_probe` (the shared primitive behind `cp_batch_local`, the raw
`PutBatch` client-protocol write) and `cp_put_local`/`cp_delete_local`
(the raw `Put`/`Delete` client-protocol writes) carried the same
`!is_leader()` hazard, unfixed, until issue #971.** All three predate
`cp_kind_raw_local`/`cp_kind_eval_local`'s own fixes and share this file's
oldest confirm-loop shape: a value-equality primary channel (`local_get`/
`local_get_kind`), falling through to `decide::confirm_wait_is_futile`
verbatim once inconclusive. Fixed the same way: all three now call
`kind_batch_confirm_superseded` instead, keeping their own value-equality
fallback (and, for `poll_probe`, its `ProbeIdentity` idempotency gate)
exactly as before — only the futility signal changed, not the confirm
channel or the probe-vs-apply re-check around it (still needed here,
unlike `cp_kind_eval_local`: a value probe can race its own write becoming
visible during its own `.await`, which `kind_batch_confirm_superseded`'s
synchronous local reads cannot by themselves disambiguate from a genuine
supersession). `decide::confirm_wait_is_futile` had no remaining caller
once these three were fixed and was deleted, along with its unit tests
(`crates/animus-node/src/decide.rs`). Regression:
`write_path.rs`'s `cp_batch_local_genuine_loss_tests` (mirrors
`cp_kind_eval_local_genuine_loss_tests` for `cp_batch_local`/`poll_probe`
— proves the fast-fail path for a genuinely truncated entry is unchanged);
`cp_put_local`/`cp_delete_local` share the identical `kind_batch_
confirm_superseded` call and are covered by that function's own direct
unit tests plus `poll_probe_identity_tests`' existing live coverage of the
same confirm-loop shape.

**`cp_scan_kind` (ADR 0041)** is `cp_scan`'s single-tablet, kind-scoped
sibling — the LSI `Query` read primitive: unlike `cp_scan`'s per-table
fan-out, `start`/`end` must resolve to the *same* tablet (an LSI query is
scoped to one base partition, hence one tablet, checked rather than assumed),
served locally via `RaftKvNode::linearizable_scan_kind` or forwarded via the
internal-only `ClientRequest::KindScan` (refused bare, exactly like
`KindWrite`; handled only inside `cp_serve_forwarded`). `cp_scan_kind_table`
is its table-wide fan-out sibling — the LSI `Scan` read primitive — issuing a
kind-scoped `KindScan` per overlapping tablet instead of a base one; `end:
None` (unbounded above) is legal on `KindScan` too, resolved inside
`RaftKvNode::linearizable_scan_kind` itself for the one tablet whose own
range is open-ended, never computed by the caller (no finite byte string
could do that job — see the DynamoDB wire-edge entry above).

**Eventually-consistent reads take a second route entirely (ADR 0055).**
`cp_read`/`cp_scan`/`cp_scan_kind`/`cp_scan_kind_table` each take a
`ReadConsistency` (`Strong`/`Eventual`, built from DynamoDB's `ConsistentRead`
via `ReadConsistency::from_consistent_read`). `Eventual` tries a cheap attempt
FIRST and falls through to the untouched linearizable loop on `None`, so the
strong path's behavior is bit-for-bit what it always was and the weak one can
never fail where the strong one would have succeeded:

- `cp_stale_local(tablet)` — serve from a **local replica**, leader or not, if
  this node is a voter in the group's own durable Raft config (the same check
  `resolve_cp_route` makes), the key/range is inside the handle's live
  `scope_range()`, and `CpGroup::stale_read_ready()` passes. **Deliberately no
  `wake()`** — unlike `resolve_cp_route`'s wake-on-demand edge; an eventual
  read needs no Raft activity and a quiesced group is fully applied by
  construction (ADR 0048 fork F's "reading never wakes anything," now extended
  from diagnostics to a real client read path).
- otherwise `cp_stale_forward_target(tablet)` — **any** replica's intra
  address, and `relay_stale_read` sends ONE `Forwarded` frame with a short
  `STALE_READ_FORWARD_TIMEOUT` (2s). Deliberately **not**
  `forward_to_tablet_leader`: there is no leader to chase, a refusal
  (`STALE_READ_REFUSAL`) means "not cheaply, then", and waiting out an
  election to serve a stale read is incoherent.

**Testing gotcha this created (ADR 0055).** Two shapes in this crate's
`tests/` tree stopped being implicitly safe. (1) **A read that verifies a
write** must ask for `ConsistentRead: true` — the wire default no longer
guarantees read-your-writes, and the failure is a *race*, so one green run of
a binary proves nothing. (2) **A read loop that rotates across nodes** — the
deliberate round-robin several pagination suites do to exercise the forwarded
path — is only stable if every node it touches agrees: consecutive pages now
sample different, independently-lagging replicas. Fix by asking for the strong
read, or (a GSI rejects it) converging on *every* address first
(`sim_cluster_dynamo_query_pagination.rs::await_gsi_query_everywhere`) **and then**
`support::await_replicas_caught_up` (real-socket) or
`SimCluster::await_replicas_caught_up` (sim; reads each node's `RaftKvNode`
commit/applied directly, virtual-time poll, #1129) — polling addresses proves only that
*some* replica per address had the rows: the freshness gate is local
(`engine_applied >= the replica's own commit_index`), and a follower learns
commit only from the leader's next AppendEntries, so it can pass the gate a
whole entry behind. `/admin/raftkv` reports each group's
`engine_applied_index` for exactly this per-replica proof. Both are in
`docs/engineering-lessons.md`'s Testing section.

**Observability**: `Metric::CpEventualReadsLocal`/`CpEventualReadsForwarded`/
`CpEventualReadsFellBack` (`/metrics`'s `cp_eventual_reads_*`), recorded by
`ClientCtx::record_eventual_read` — a no-op on a control-only node, which has
no data-role sink. The fallback counter is the one that matters: a high rate
means the cheap path is silently not being taken, and **nothing a client sees
would reveal it** (the reads are still correct, just expensive). None of the
three measures *staleness* — see ADR 0055's Consequences for that named gap.

The wire carries it as `#[serde(default)] stale: bool` on `ClientRequest::
Get`/`Scan`/`KindScan` rather than three new variants — a field is caught at
every construction site by `error[E0063]`, where a new variant would need ADR
0047's exhaustive `surface_of` table and every gating allowlist updated by
hand. `cp_serve_forwarded` splits each of those three arms on `stale`
(`true` → `cp_stale_local`-or-refuse, never a re-forward or a wait; `false` →
the unchanged leader arm). `animus get-eventual` is the plain-protocol client
form. **What stays `Strong` regardless of what a client asked** is ADR 0055
§6's list — transaction preconditions/`ConditionCheck` reads,
`TransactGetItems` (`cp_read_snapshot`, which has no eventual path at all),
and `await_table_serveable`'s readiness probe; add to that list in the ADR
when adding to it here.

**`cp_kind_write_raw` does NOT auto-provision a table's first tablet** —
unlike `cp_kind_write`/`cp_kind_write_item`/`cp_txn`/`marker_batch_write_raw`
(with its provision flag set), which all do. (`cp_batch_write_patient` was
deleted in Train A rung 4 with its one caller, the admin seeder — its
poll-not-repropose retry lore lives in the seeder's own comment; the plain
`cp_write`/`cp_delete`/`cp_put`/`cp_batch_write` primitives this paragraph
used to contrast went in rung 5.) A caller
targeting a table nothing upstream has provisioned must call
`provision_tablet` itself first, or `cp_route` waits out `CLIENT_TIMEOUT` on
a tablet that will never exist and fails — every tick, forever, if the
caller is a retrying loop (the ADR 0041 GSI drain hit exactly this; see
`docs/engineering-lessons.md`).

`cp_route` serves **locally** if this node hosts the leader; **forwards** one hop
(`ClientRequest::Forwarded { request, traceparent }`) to the leader's node if a
local replica gives a hint + a `client_route` exists; otherwise **waits** for the
local group to elect (never forwards to a non-leader, including itself, during
election). **One-hop invariant**: the receiver (`cp_serve_forwarded`) never
re-forwards.

**`cp_route`/`cp_forward`/`forward_to_tablet_leader` all take a caller-minted
`deadline: Nanos`, never mint their own (issue #961, fixed).** Each used to
independently compute `now + CLIENT_TIMEOUT` (or, for a tablet-id-addressed
internal RPC, `now + SCHEMA_COMMIT_TIMEOUT`) the instant it was called — so
one logical attempt (`cp_route` resolving via the cross-replica fan-out,
immediately followed by `forward_to_tablet_leader` chasing the resolved
hint) could cost up to ~2x its caller's own nominal budget before that
caller's own outer retry loop ever got to check its deadline: `cp_route`
burning most of a 10s `CLIENT_TIMEOUT` on a slow fan-out, then handing off
to a `forward_to_tablet_leader` that mints a **fresh** 10s budget of its
own for a hop that then also stalls. Fixed by threading ONE deadline
through all three: every composing call site (`cp_read`/`cp_read_snapshot`/
`cp_scan_one`/`cp_scan_kind_one`, `cp_kind_write_item`/
`cp_kind_write_raw_bounded`, `force_seal_tablet`/`force_pitr_seal_tablet`/
`grow_stream_tablet`/`clear_backfill_cursor_tablet`/
`read_stream_hot_records`/`stream_hot_change_max`, and the six
single-shot 2PC RPCs in `txn_coordinator.rs` — `txn_prepare`/
`txn_decide_anchor`/`txn_resolve_participant`/`txn_status`/
`txn_record_view`/`txn_verify`) mints its own deadline exactly once, at
the top of its own loop (or, for a single-shot call, at the top of the
call itself), and passes that SAME value into every `cp_route`/
`cp_forward`/`forward_to_tablet_leader` call it makes. The per-hop caps
(`FORWARD_HOP_TIMEOUT`, `HINTED_FORWARD_HOP_TIMEOUT`,
`CP_ROUTE_FANOUT_PROBE_TIMEOUT`, `CP_ROUTE_LOCAL_SUB_BUDGET`) are
unchanged — they still bound one sub-step within a phase; what changed is
that a hop's own timeout is now `min(cap, deadline - now)` against the
ONE shared deadline, not a locally re-derived one. `ClientCtx::relay`
(the plain one-shot relay wrapper, used by schema-DDL relay) keeps its own
flat `CLIENT_TIMEOUT` default — it has no shared budget to spend from,
since nothing upstream of it mints one. Regression:
`sim_cluster_cp_route_fanout.rs`'s `deadline_budget_tests` module (a
`cp_route` fan-out that burns most of the budget, followed by a resolved-
but-unreachable hinted hop — the deterministic `SimEnv` stand-in for a
genuinely slow-but-live replica, since a partitioned peer and a merely
slow one are indistinguishable to `SimRelayClient`).

**Sharing one budget means `forward_to_tablet_leader` now exhausts it more
often — and its exhaustion is reported as retryable, not as the last hop's
raw error (issue #961, same day).** Before this fix, exhaustion while
still chasing a TRANSIENT condition (a timed-out hop, a confirmed-dead
transport, or a not-yet-elected leader) returned that last hop's own raw
response verbatim — a relay timeout / transport-failure / not-leader-
refusal string carrying no `"; retry"` suffix, so `decide::
read_should_retry`'s house convention (transient iff the message ends in
`"; retry"`) classified it as terminal. Under the old doubled-budget
behavior this branch was rarely reached in practice; sharing one deadline
makes it routine, so a caller's own retry loop (`cp_kind_write_raw_
bounded`, a test's own retry helper, eventually the DynamoDB wire's typed
error mapping) started seeing a merely-exhausted transient chase as a
permanent failure. Fixed: `forwarding.rs`'s `FORWARD_BUDGET_EXHAUSTED`
message (built by the small pure `format_forward_budget_exhausted`
helper, unit-tested directly) is returned instead, always suffixed
`"; retry"` and citing the last hop's own failure for diagnosis — a
caller's loop, and the DynamoDB client, see a transient condition, never
the last hop's raw transport error. A genuine application-level refusal
from a live, leading peer is unaffected — that arm still `return`s `resp`
verbatim, since it is a real answer, not an exhaustion. The top of the hop
loop also now guards against issuing a hop with zero time left at all,
returning the same exhaustion shape rather than a zero-timeout relay call.
See `docs/lessons/code-patterns/2026-09-19-shortening-a-shared-budget-
exposes-its-exhaustion-path-which-must-still-classify-as-transient.md`
for the general lesson.

**"Transient" reaching a "; retry"-suffixed `decide::read_should_retry`
message is not the end of the story — the DynamoDB wire edge must
translate it into a status code an AWS SDK's own default retry policy
already knows to retry (issue #994, same-day follow-up).** Before this
fix, once a caller's own bounded retry loop finally exhausted its budget
on a message that was transient the whole time — a split-cutover freeze
(`decide::FROZEN_REFUSAL`) that outlasted the loop, or `forward_to_
tablet_leader`'s own `FORWARD_BUDGET_EXHAUSTED` above — the terminal
`Err` still carried `WireError::internal`'s code
(`InternalServerError`), which `dynamo.rs::error_status` renders as a
bare `500`. A `500` is a terminal-looking signal for a condition that was
never permanent, and unlike a `"; retry"`-suffixed string (an internal
convention this server's own retry loops read), nothing about a `500`
by itself tells an external DynamoDB client's SDK to keep retrying.
Fixed at the two terminal-return sites, never inside a retry loop's own
condition (no retry behavior changed): `write_path.rs::
cp_kind_write_item`'s single exit — if the last error still satisfies
`decide::read_should_retry`, return `WireError::service_unavailable`
instead of the raw (`InternalServerError`-coded) error; and `dynamo.rs::
map_throttleable_error`'s `else` branch (already the single shared
mapping point for `fast_marker_write`/`paginated_kind_examine`/
`paginated_kind_examine_one`/`native_scan`/`raw_quorum_read`'s own
plain-`String` errors) — the identical `read_should_retry` check before
falling back to `internal(..)`. `WireError::service_unavailable`
(`animus-dynamo`) mints DynamoDB's own documented `ServiceUnavailable`
error (`error_status` maps it to `503`) — every AWS SDK's default retry
policy already retries a 503 with backoff, unlike a bare 500. **Not**
`ProvisionedThroughputExceededException`: a throttle refusal
(`THROTTLE_WRITE_REFUSAL`) is a capacity signal the *client* must back
off from (ADR 0065 §6, never retried inline by this server), while a
`ServiceUnavailable` here means this server's OWN retry loop already
gave up on a condition that had nothing to do with the caller's own
request rate — conflating the two would tell a client to slow down for
the wrong reason. `dynamo.rs::decode_relayed_error`'s allowlist gained
`"ServiceUnavailable"` so the typed code survives a forwarded
`KindWriteItem` hop unchanged (mirroring `ValidationException`'s own
entry) — **`ProvisionedThroughputExceededException` was deliberately
NOT added there** at the time, a pre-existing, separate defect (a throttle
refusal minted at a remote leader still degraded to `InternalServerError`
across that hop) left out of this fix's own scope. Regression:
`dynamo::relayed_error_tests::a_service_unavailable_error_round_trips_
with_its_code`, `dynamo::map_throttleable_error_tests` (frozen text →
`ServiceUnavailable`; `THROTTLE_WRITE_REFUSAL` → unchanged;
a plain non-retryable string → `InternalServerError`), and
`sim_cluster_frozen_refusal.rs`'s two scenarios: a directly-injected
freeze (`SimCluster::freeze_tablet`, a fixture-only stand-in) on both a
plain table's fast-marker path and a GSI table's evaluate-at-leader
path, from both a non-leader and the leader node, plus a `ConsistentRead:
true` read proving reads stay ungated; and a REAL in-place split's own
data-plane fork (`POST /admin/tablet/split`, this fixture's always-on
`host::Reconciler` forking on its own — no freeze injection), asserting
`503`/`ServiceUnavailable` while frozen and a `200` once the cutover
(`SimCluster::drive_inplace_split_cutover`) converges — the non-leader
(forwarded) assertions additionally require the body to preserve
`decide::FROZEN_REFUSAL`'s own text verbatim, not just a bare 503.

**Issue #1035 closed that left-out defect**: `ProvisionedThroughputExceeded
Exception` degrading to `InternalServerError` across the forwarded
`KindWriteItem` hop was exactly the gap named above, and it existed because
`decode_relayed_error`'s allowlist and the batch hop's own sibling
allowlist (`wire_error_from_batch_rejected`, below) were two separately
maintained match blocks — the batch hop had this code from the start (it
needed it immediately), the singular hop never got it ported over. Fixed
by replacing both match blocks with one shared closed-set table,
`dynamo.rs::relayable_wire_error` (the union of every code either hop's own
serve arm can mint), which both `decode_relayed_error` and
`wire_error_from_batch_rejected` now call — see that function's own doc for
the full accounting and `docs/lessons/code-patterns/2026-09-22-two-closed-
set-allowlists-for-the-same-wire-hop-drift-derive-both-from-one-table.md`
for the general lesson. **A plain, unconditioned `PutItem`/`DeleteItem` on
a plain table never exercises this hop at all** — it takes
`fast_marker_write`'s fast arm (the `dispatch_item_op` gate: no condition,
`ReturnValues::None`, no images-carrying table), whose own forwarded error
channel (`map_throttleable_error`, a bare string) is a different code path
entirely — so every regression for this hop, including every *pre-existing*
throttle-forwarding test, must use a write that is genuinely evaluated at
`kind_write_item_at_leader`: a `ConditionExpression`, a `ReturnValues`
other than `NONE`, or a table with a GSI/LSI/stream. Regression:
`dynamo::relayed_error_tests::a_provisioned_throughput_exceeded_error_
round_trips_with_its_code`/`both_forwarded_hops_share_one_allowlist`,
`sim_cluster_dynamo_throttle.rs::a_conditioned_forwarded_write_is_
throttled_on_the_leader` (a **conditioned** `PutItem`, unlike its
unconditioned sibling `a_forwarded_write_is_throttled_on_the_leader` just
above, which cannot reach this hop), and the real-socket companion
`tests/dynamo_relayed_throttle.rs`.

**Same-day follow-on: a post-sleep deadline re-check, so the loop's own
final iteration can't overwrite a real refusal with a generic one.**
Every retry loop of this shape (`write_path.rs::cp_kind_write_item`/
`cp_kind_write_batch`/`cp_kind_write_raw_bounded`; `read_path.rs::cp_read`/
`cp_read_snapshot`/`cp_scan_one`/`cp_scan_kind_one`) checked `now >=
deadline` only *before* its own `env.sleep(SCHEMA_POLL_INTERVAL)` — so the
loop's last iteration could sleep past the deadline, loop back to the top,
and start a *fresh* `cp_route`/`cp_forward` attempt with effectively zero
budget left; that attempt's own generic timeout/budget-exhausted error
(never the real, informative one — e.g. `FROZEN_REFUSAL`) then became the
value returned, even though an earlier iteration had already observed the
true cause. Fixed by re-checking `now >= deadline` immediately after the
sleep too, returning the PREVIOUS iteration's own error (mapped through the
same 503 logic where applicable) instead of looping into a doomed attempt.
**`cp_kind_write_batch` (`BatchWriteItem`'s images-carrying arm, issue #996
layer 2) was written against the pre-#994 shape of `cp_kind_write_item` and
initially shipped without either this re-check or the terminal
`service_unavailable` mapping below — a sibling loop copied from the
original before #994's fix landed on it, then merged unfixed. **Porting
just those two lines into `cp_kind_write_batch`'s own loop turned out not
to be enough**: unlike `cp_kind_write_item`'s `Local` arm (`Err(e) => e`,
which feeds a leader-side failure back into this very loop's `err`/retry
logic), `cp_kind_write_batch`'s `Local` *and* `Forward` arms both `return`
`dynamo::kind_write_batch_at_leader`'s per-item `Vec<Result<..>>`
immediately — so a frozen/superseded whole-entry propose failure (the
realistic case this fix exists for) never reaches this loop's `err` match
at all; `kind_write_batch_at_leader` (`dynamo.rs`) is the actual terminal-
return site for that case, and needed the identical
`decide::read_should_retry` → `WireError::service_unavailable` mapping
(via the shared `map_throttleable_error`) applied to its own `Err(e)` arm.
A THIRD site was needed for the non-leader (forwarded) path specifically:
`wire_error_from_batch_rejected` — the closed-set allowlist that decides
which `WireError` codes survive a forwarded `KindWriteBatch` hop's
per-item reply (`kind_write_outcome_to_reply`/its own inverse) — had no
`"ServiceUnavailable"` entry, degrading it to `InternalServerError` on the
wire exactly like `decode_relayed_error`'s allowlist would have for
`KindWriteItem` before #994 added its own entry there; ported the
identical entry. See
`docs/lessons/orchestration/2026-09-21-a-sibling-loop-copied-before-a-fix-lands-on-the-original-needs-the-fix-ported-at-merge-time.md`
for the general lesson and the full three-site account.

**Cross-replica leader-hint fan-out on a stale local view (issue #950,
fixed).** The "waits for the local group to elect" branch above used to be
**unconditional and purely local**: if this node hosts a replica of the
tablet but that replica's own `leader()` hint is unknown, `cp_route`
polled only its own local state every `SCHEMA_POLL_INTERVAL` for up to
the full `CLIENT_TIMEOUT`, even when every OTHER replica of the tablet
had known a stable leader the entire time — indistinguishable, from
purely local evidence, from a genuine election in progress, but in
practice usually this one node's own heartbeat/apply processing lagging
its peers under load (a continuously-known, stable leader confirmed by
an independent `/admin/raftkv` poll over the same window the routed
write stalled). Fixed: past `CP_ROUTE_LOCAL_SUB_BUDGET` (750ms,
comfortably above the CP-data plane's own election-timeout range), `cp_route`
asks every other known replica **concurrently** what THEIR own local
replica believes (`ClientRequest::CpLeaderHintProbe`, always wrapped in
`Forwarded`, answered by any replica — leader or follower — straight
from `cp_leader_hint`, no leader requirement, no propose/wake/block); the
first usable answer becomes a real **hinted** forward
(`CpRoute::Forward(addr, true)`), handing off to the already-hardened
`forward_to_tablet_leader` chase below. Retries every
`CP_ROUTE_FANOUT_RETRY_INTERVAL` (500ms) if a round finds nothing, still
bounded by the overall `CLIENT_TIMEOUT`. Concurrent, not serial — there
is no vouching signal to prefer one candidate replica over another here,
so racing them costs nothing over trying them one at a time (see
`docs/lessons/code-patterns/2026-09-15-a-per-hop-timeout-cap-does-not-
bound-a-serial-fallbacks-total-cost.md`). `Metric::
CpRouteFanoutRecoveredLeader`/`CpRouteFanoutExhausted` plus a
`tracing::warn!` at recovery make this class of staleness observable.
Regression: `sim_cluster_cp_route_fanout.rs`. See ADR 0017's matching
2026-09-16 amendment for the full account.

**Hinted-retry forwarding** (`ClientCtx::forward_to_tablet_leader`, the single
choke point for every forward — `cp_forward` is its (table, key)-resolving
wrapper, and every **tablet-id-addressed** internal RPC (`ForceSeal`,
`TriggerAutoSplit`, `ClearBackfillCursor`, `StreamHotRead` — `SeedRows`, the
copy-based split-build driver's own tablet-addressed RPC, was deleted in
Layer B1) calls it directly): a "not the leader here" refusal carries the
refusing node's own leader hint (`topology::format_not_leader_refusal`, a
plain string suffix so old and new binaries interoperate); the chase retries
at the hint if untried, else at another of the tablet's known replicas,
bounded to one pass over {hint} ∪ replicas within the overall
`CLIENT_TIMEOUT`. The tablet-addressed RPCs used to relay once and
re-resolve from scratch instead — which never converges when the calling
node hosts **no replica** of the target tablet (the fallback
deterministically re-picks the first metadata replica; the deleted
copy-based split driver seeding an off-node fork-F5 child spun on exactly
this forever, parking the split — see `docs/engineering-lessons.md`). A new
tablet-addressed RPC must forward through this choke point, and its test
suite needs a caller hosting no replica of the target, which only a cluster
larger than RF can produce.

**A dead candidate is chased too, not just a wrong-but-reachable one
(issue #316, fixed).** The hinted-retry fix above only helps when the
guessed candidate is alive and answers with a real refusal — a plain
**transport** failure (the candidate crashed/was killed) used to be
terminal: `relay_request_with_timeout` folds every connect/write/read
failure into one sentinel string (`RELAY_TRANSPORT_FAILURE`), which
doesn't parse as a "not the leader here" refusal, so the pre-fix chase
gave up on the very first unreachable hop instead of trying another known
replica. Since the guess itself is deterministic (the no-local-replica
fallback and a refusal's own embedded hint are both plain reads, never
liveness-checked), a caller that keeps re-resolving and re-forwarding (the
deleted copy-based split-build driver's own per-tick retry, formerly
`seed_child_rows`) kept reproducing the identical dead end forever once its
first guess or hint chase happened to land on a node that had since died —
the confirmed root cause of the deleted `tests/split_build.rs::
split_survives_losing_one_childs_leader_mid_build`'s reported hang. Fixed
by giving a transport failure the identical "no hint" treatment a
live-but-mid-election refusal already gets (try another known replica),
rather than a terminal return. Regression:
`forward_transport_failure_tests::
forward_to_tablet_leader_survives_a_dead_first_guess` (`lib.rs` — **not**
beside `forward_to_tablet_leader` in `forwarding.rs`, whose module carries
a hard `#[deny(clippy::disallowed_methods)]`, ADR 0061 Phase C's closing
rung, that a real-socket test's `tokio::time` calls would trip; probed via
`ClientCtx::clear_backfill_cursor_for_table` since Layer B1 deleted
`seed_child_rows`, the original probe — see that test's own updated doc).
See `docs/engineering-lessons.md`'s matching entry for the full incident,
including why this sandbox could never reproduce the original hang live
(fast localhost + a small dataset's bulk pass usually outracing the
test's own 30s victim-detection poll) yet the fix was still provable
red-before/green-after via a fully deterministic isolation of the exact
mechanism.

**A reachable-but-slow candidate can starve the chase too, not just a dead
one (issue #585, fixed).** Issue #316's fix above only helps once a
transport failure has actually happened; each hop's own transport timeout
used to be `remaining = deadline.duration_since(self.env.now())` — the
*entire* time left before the chase's own overall deadline — handed whole
to a single `relay_request_with_timeout` call. A candidate that accepts the
TCP connection but is merely slow (a loaded sandbox, a starved disk) or
simply never answers isn't a transport failure at all until its own
timeout fires, so it could consume the *whole* remaining `CLIENT_TIMEOUT`
budget on that one hop — the loop would then find `now >= deadline`
immediately after and give up having tried exactly **one** replica, even
with two other live replicas (one the tablet's real leader) reachable in
well under a second the whole time. Observed as a bimodal `admin_endpoint`
failure in a loaded sandbox — a different test each time, always
`RELAY_TRANSPORT_FAILURE` — never reproduced on CI. Fixed by capping every
hop's own transport timeout to `FORWARD_HOP_TIMEOUT` (2s,
`remaining.min(FORWARD_HOP_TIMEOUT)`, `lib.rs`) instead of the whole
remaining budget — see that constant's own doc for the sizing rationale
(comfortably above a healthy hop's real round trip, while still leaving
room for several more hops inside `CLIENT_TIMEOUT`). **The identical
per-candidate-gets-the-whole-timeout shape also existed in
`ClientCtx::propose_schema`'s own broadcast-to-every-known-address chase**
(the ADR 0030 growth-node fallback, `schema.rs`) — fixed the same way,
calling `relay_request_with_timeout` directly with `FORWARD_HOP_TIMEOUT`
instead of `self.relay`'s flat `CLIENT_TIMEOUT`.

**Capping each hop was not enough on its own (issue #610, fixed): a
*serial* loop over the cap can still cost `(N-1) * FORWARD_HOP_TIMEOUT`
for one call, and this chase's own callers have far less headroom than
`forward_to_tablet_leader`'s `CLIENT_TIMEOUT` (10s) gives that one.**
`dynamo.rs`'s `CreateTable` gives its whole propose-then-commit-wait loop
only `SCHEMA_COMMIT_TIMEOUT` (5s) — so on a mere 3-node cluster, two
capped hops (4s) already leave almost no room for the commit-wait that
has to follow, and the shortfall gets worse with every additional voter.
This is exactly the "first `CreateTable` after bootstrap" shape:
`await_bootstrap` (every `ProdEnv` cluster fixture's own barrier) only
guarantees *some* node is control leader and every node has non-empty
membership, never that the node a client happens to reach already knows
*who* leads — so a first `CreateTable` landing on a node whose own raw
`leader()` is transiently `None` (issue #595's `start_pre_vote`-clears-
`leader_id` mechanism, unrelated to a real partition) pays this
broadcast's full serialized worst case, worse under exactly the runner
load that makes each capped hop run closer to its cap instead of failing
fast. Fixed by racing every candidate **concurrently** instead of one at a
time (`futures::future::select_all` in a loop, retrying the survivors on
each failure until one succeeds or all are exhausted) — this chase's own
candidates carry no vouching signal over one another (unlike
`forward_to_tablet_leader`'s `Hinted`/`Guessed` split, since nothing here
has ever named a leader), so there is no preferred order worth trying
serially. `select_all` rather than a plain `join_all`: it must resolve as
soon as *any* candidate answers, not block on a dead one's own
`FORWARD_HOP_TIMEOUT` after a live one already replied. Bounds one call to
`FORWARD_HOP_TIMEOUT` regardless of cluster size. Regression:
`sim_cluster_schema_broadcast.rs`'s `propose_schema_from_a_leaderless_
follower_does_not_wait_out_an_unreachable_broadcast_candidate` — a
follower partitioned from the (pinned) leader past one election window
(`leader_within_hysteresis.rs`'s own repro shape for issue #595), whose
ascending-node-id candidate order always tries the unreachable leader
before the reachable witness; confirmed to take 2.1s pre-fix (one wasted
`FORWARD_HOP_TIMEOUT`) and under 1s post-fix on the same seed.

**Racing every candidate concurrently regressed a different resource
entirely: file descriptors, found live in CI (fixed in the same issue
#610 series).** Two assumptions this crate's own code carried elsewhere
were only ever true because the pre-fix serial broadcast was slow: (1)
`forwarding::handle_relayed_request`'s `ProposeSchema` arm called the
*full* `propose_schema` on the receiving end of a relay — the doc's own
"a single, bounded hop, never a chain" claim was false whenever the
receiving node *also* had no locally-known leader (routine cluster-wide
during a fresh cluster's pre-election window), since it then launched
its *own* further broadcast, an unbounded-depth fan-out (every control
voter already has direct connectivity to every other one, so this
recursion could never reach a candidate the original caller couldn't
have reached directly itself — pure duplicated fan-out); (2)
`propose_and_await`'s doc justified retrying a "not sent anywhere"
proposal every `SCHEMA_POLL_INTERVAL` (50ms) tick with no backoff as
"costs nothing" — true only because a total failure used to take
seconds, throttling the retry rate as a side effect. Once a total
failure started resolving almost instantly, every node's own
self-registration (which hits exactly this path pre-election) became an
unthrottled broadcast storm. Under real per-push CI load (several nodes
bootstrapping at once), the resulting socket count outpaced the kernel/
runtime's own fd reclamation and exhausted the process's whole
descriptor table — surfacing as an unrelated `RaftCore` WAL append
failing with `EMFILE`, then a bootstrap timeout. **Fixed by**: splitting
`propose_schema_local_or_hinted` out of `propose_schema` (`schema.rs`) —
`handle_relayed_request` now calls this non-recursive, single-hop-only
path, capping the relay to a true single hop; and `BROADCAST_EXHAUSTED_
BACKOFF` (`lib.rs`, 250ms), a bounded sleep the broadcast fallback takes
after every candidate has failed, restoring a sane retry-rate ceiling
without reintroducing the original per-*candidate* multiplicative cost.
Verified by fd-sampling `dynamo_index_writes` (6 tests, one process —
the exact CI shape) under a constrained `ulimit -n`: pre-fix, 256 →
243 peak fds, 5/6 tests failed with `EMFILE`; 1024 → 986 peak, 4/6
failed; post-fix, 256 → 61 peak, 6/6 passed. Regression:
`crates/animusd/tests/schema_broadcast_fd_bound.rs` — four 3-node
clusters bootstrapping concurrently in one process, asserting every
bootstrap succeeds and the process's own open-fd count returns under a
generous ceiling afterward; confirmed to fail against the concurrent-
broadcast-only intermediate state with the identical `"cluster did not
bootstrap within 20s"` signature CI reported.

`remote_metadata_watch_
loop`'s long-poll (`WATCH_METADATA_CLIENT_TIMEOUT`, deliberately *longer*
than `CLIENT_TIMEOUT` since it must outlive the serving node's own
`WATCH_METADATA_SERVER_TIMEOUT` park) is the one call site that
legitimately needs its own long single timeout and was left unchanged —
see that constant's own doc. Regression:
`forward_hop_timeout_tests::forward_to_tablet_leader_bounds_each_hop_so_a_
slow_candidate_cannot_starve_the_chase` (`lib.rs`, beside
`forward_transport_failure_tests` above and for the identical reason — a
real-socket `ProdEnv` test, since `forwarding.rs` carries the same hard
`#[deny(clippy::disallowed_methods)]`): a real raw `TcpListener` stub
rebinds the deterministic first-guess replica's own former intra address
and accepts every connection but never writes a reply, proving the fixed
chase recovers via a live replica in a few seconds rather than dead-ending
near the full `CLIENT_TIMEOUT`. **Its victim must be a non-leader (#1080):** a killed leader's re-election can outlast the 2s guess hop, adding the last-resort hinted retry of the stub, so one chase legitimately costs `FORWARD_HOP_TIMEOUT + HINTED_FORWARD_HOP_TIMEOUT` = 8s, and starvation-driven election churn after the kill can cause it even with a follower victim; the test transfers leadership away from `replicas[0]` first (requiring a 1s-stable non-victim leader), asserts the outcome (`Ok(())`) plus a floor (`elapsed >= FORWARD_HOP_TIMEOUT`), and deliberately has no ceiling — a bound equal to the sum of caps is zero margin. See `docs/engineering-lessons.md`'s
matching Testing entry for the general lesson (a hint-chasing forward's
per-candidate timeout must be a bounded slice of the overall deadline,
never the whole remaining budget). **This specific test still can't move
to `SimEnv`** even though `forward_to_tablet_leader` itself is now relay-
generic (ADR 0061 rung C3d) — what it actually proves is
`AnimusdRelayClient`'s own real-transport timeout behavior
(`relay_request_with_timeout`'s `RELAY_HOP_TIMEOUT`/
`RELAY_TRANSPORT_FAILURE` split against a real, deliberately-stalling
`TcpListener` stub), which has no `SimEnv` analogue to test against —
`SimRelayClient`'s own timeout races `env.sleep()` against a `Pending`
poll, a different mechanism with its own coverage (`animus_node::
sim_relay::tests`), not a second implementation of this one.

**The hop cap above regressed the property it was supposed to leave
intact — a genuinely slow-but-LIVE leader must still be waited out (issue
#585, continued, fixed).** Capping every hop closes the starvation hole,
but the fix's own `RELAY_TRANSPORT_FAILURE` sentinel folded two different
causes together: a candidate confirmed dead *within* budget (a fast
connect/write/read failure) and a candidate whose hop merely *ran out* of
its own `FORWARD_HOP_TIMEOUT` before any answer arrived — reachable, just
slow. `tried` treats both identically: permanently excluded from the rest
of the pass, including from ever being the target of another replica's own
hint. Under a real membership-change storm (five voters, some being
added/removed), the group's actual leader can legitimately take **several
seconds** to commit — comfortably inside `CLIENT_TIMEOUT`, past one
`FORWARD_HOP_TIMEOUT`. The first hop to that leader times out and marks it
`tried`; every other replica's own "not the leader here" refusal then
names that *same* address as its hint — filtered out every time by
`!tried.contains(a)` — so the chase falls through to the tablet's other
(non-leader) replicas over and over, burning a full round's worth of
`FORWARD_HOP_TIMEOUT`s before `ForwardRetryStep::WaitElection`'s
`tried.clear()` ever lets it circle back, routinely enough to blow the
whole `CLIENT_TIMEOUT` budget on a leader that would have answered in a
few seconds. Observed live in CI as a transient ~3s leaderless window
during a real 5-voter placing reconfiguration
(`tests/split_placing_two_replica_diff_e2e.rs`), surfacing as a
`RELAY_TRANSPORT_FAILURE` put error — the write simply ran out of
retries, having spent the whole time on real (if temporarily
non-leading) candidates.

Fixed by telling "confirmed dead" and "timed out" apart **at the
source**: `relay_request_with_timeout` (`lib.rs`) now returns one of two
distinct sentinels depending on which half of `tokio::time::timeout`'s own
result fires — `RELAY_TRANSPORT_FAILURE` when the inner connect/write/read
genuinely fails *within* budget (`Ok(None)`, fast, confirmed dead), or the
new `RELAY_HOP_TIMEOUT` when the whole attempt merely outlives `timeout`
(`Err(_)`, `tokio::time::error::Elapsed` — nothing failed, there just
wasn't an answer *yet*). `forward_to_tablet_leader` tracks
`RELAY_HOP_TIMEOUT` addresses in a second set, `timed_out`, alongside
`tried`. The actual candidate-resolution decision moved to a new pure,
unit-tested function, `decide::resolve_forward_candidate` (ADR 0061 A6,
`animus-node`): a hint naming an address in `timed_out` is retried
immediately, even though that address is also in `tried` — the strongest
possible signal that node is the live leader — ahead of exploring any
fresh replica; once every known replica is genuinely exhausted with no
hint left, the chase falls back to retrying a `timed_out` candidate
directly (its own doc has the full priority order and rationale for why
`timed_out` must be a separate set rather than folded into `tried`). This
keeps BOTH properties at once: a reachable-but-silent candidate still
cannot consume the whole budget (every other known replica is always tried
first, the original #585 property), and a genuinely slow-but-live leader
is still waited out within `CLIENT_TIMEOUT` rather than permanently
written off after one capped hop (the pre-#585 property this continuation
restores).

Regression: `forward_hop_timeout_tests::
forward_to_tablet_leader_waits_out_a_slow_but_live_leader_instead_of_giving_up`
(`lib.rs`, beside the sibling test above, for the identical reason —
`forwarding.rs` carries the hard `#[deny(clippy::disallowed_methods)]`).
**All three** of the tablet's replicas are replaced with stubs (not just
the first guess): the first-guess stub stalls its first connection past
`FORWARD_HOP_TIMEOUT` (a `RELAY_HOP_TIMEOUT`) but answers a later
connection immediately; the other two each answer — after a real ~1.8s
delay of their own, modeling a busy cluster where *every* hop costs real
time — with a refusal hinting at the first guess. A version of this test
with the other two replicas answering *instantly* still passes against
the reverted (pre-this-fix) candidate logic too, since PR #106's
pre-existing `WaitElection` backoff already self-heals a fully-exhausted
pass and an instant self-heal round costs only `FORWARD_ELECTION_BACKOFF`
(100ms) — the real ~1.8s-per-hop delay is load-bearing for making a full
extra round genuinely expensive, matching the real production failure
shape. Confirmed red-before/green-after by temporarily reverting
`forward_to_tablet_leader`'s candidate resolution to the pre-fix
`hint.filter(|(_, a)| !tried.contains(a)).map(..).or(other)` shape: the
test then fails the elapsed-time assertion deterministically, every run
(a plain unit test of the same decision — timeout vs. refusal vs. a hint
naming a timed-out node — lives in `animus-node`'s own
`decide::tests::resolve_candidate_*`, no sockets involved). See
`docs/engineering-lessons.md`'s matching entry for the sandbox-flakiness
angle this investigation surfaced (most reproduction attempts under a
heavily loaded, resource-constrained sandbox fail on unrelated causes —
FD exhaustion, connection reset/refused — not the mechanism under test).

**The second fix let the chase RETURN to a slow-but-live leader — but every
hop it's retried at, hinted or not, was still individually capped at
`FORWARD_HOP_TIMEOUT` (issue #585, a third continuation, fixed).** Fixing
*which* candidate the chase picks is not the same as fixing *how long* that
candidate's own attempt is allowed to run. Each retry is a **fresh**
proposal on the receiving leader, not a resumed wait on the original one, so
if the leader genuinely needs longer than `FORWARD_HOP_TIMEOUT` to commit on
*every* attempt (a membership-change storm serializing its proposes ahead of
this one, not just the first attempt), a capped retry can never outlast the
leader's own real commit latency no matter how many times the chase
correctly circles back to it — every attempt restarts the clock and dies at
the identical wall. Confirmed live in CI:
`tests/split_placing_two_replica_diff_e2e.rs`'s paced writer failed `put
failed: Error("no CP group leader reachable")` twice out of two runs with
the second fix already in place, during the 5-voter → 3-voter trajectory
where the leader moves n2 → m0 — the chase was demonstrably resolving to
the *right* candidate (the second fix's own property held) and still never
succeeding, because every return trip to it was capped exactly like an
ungrounded first guess.

Fixed by giving the forward-candidate decision a classification, not just
an address: `decide::ForwardCandidate::Hinted`/`Guessed` (`animus-node`).
`Hinted` means some live replica named this address as the leader — this
node's own local replica's `cp_leader_hint` for the very first hop
(`CpRoute::Forward`'s new second field), or a refusal's own embedded hint
thereafter, including the `timed_out` last-resort retry once every known
replica is exhausted (nothing else is left this pass to protect a cap
from). `Guessed` means a deterministic pick with zero liveness signal — the
no-local-replica fallback, or an untried replica the chase reaches for on
its own. `forward_to_tablet_leader` now caps a hop at `FORWARD_HOP_TIMEOUT`
only when its candidate is `Guessed`; a `Hinted` one gets the full remaining
`CLIENT_TIMEOUT` budget, exactly like every hop did before the first #585
fix. This keeps the starvation fix intact — a `Guessed` candidate is always
tried, capped, before the chase ever falls back to retrying one a second
time — while finally letting a genuinely slow-but-live leader actually
finish once the chase is pointed at it with a real vouch behind it, rather
than being retried at it forever under the same wall every time. See
`decide::ForwardCandidate`'s own doc (`animus-node`) and
`forward_to_tablet_leader`'s own doc (`forwarding.rs`) for the full
per-case reasoning.

Regression: `forward_hop_timeout_tests::
forward_to_tablet_leader_does_not_cap_a_hinted_retry_of_a_genuinely_slow_leader`
(`lib.rs`, beside the two sibling tests above, for the identical reason).
**Why the second fix's own test above didn't already catch this**: its
stub (`spawn_slow_then_ok_stub`) special-cases only the *first* connection
to stall — every later connection, retry included, answers instantly — so
whether that retry's own hop happened to be capped or not never mattered to
that fixture; it proves candidate *selection* (the chase returns to the
right address) but nothing about *how long the return trip is allowed to
run*. This test's own stub (`spawn_always_slow_ok_stub`) instead answers
**every** connection — first attempt and retry alike — only after a delay
past `FORWARD_HOP_TIMEOUT`, matching the real production shape (a standing
commit-latency cost on every attempt, not a one-time slow start), so only a
genuinely uncapped hinted retry can succeed inside `CLIENT_TIMEOUT`. See
`docs/engineering-lessons.md`'s matching entry for the general lesson (a
fixture built to prove one fix in a mechanism can stay green through a
regression in a different dimension of that same mechanism unless it
faithfully models that dimension too) and for this investigation's own
repro-loop findings (two sandbox-only `"Too many open files"` failures out
of ten post-fix runs of the flaky e2e test above, zero occurrences of the
actual pre-fix failure signature).

**A killed node's listener stayed accept()-able for a window after `shutdown()`, which masked a dead leader as merely slow (issue #1060, fixed).** `Node::shutdown`/`Node::shutdown_and_wait` used to only `task.abort()` the client/intra accept-loop tasks. `abort()` merely *requests* cancellation — the actual OS-level socket close only happens once the tokio runtime schedules that task's drop, which is **not** bounded and can legitimately take a stretch under real CPU contention. In the window before that drop runs, a **fresh** `TcpStream::connect()` to the "killed" node's intra port could still **succeed** (the kernel completes the handshake straight into the listen backlog, independent of whether any `accept()` call is currently running). So the first hop to a just-killed node resolved as [`RELAY_HOP_TIMEOUT`] (merely slow) rather than the fast, confirmed-dead [`RELAY_TRANSPORT_FAILURE`] the chase's own candidate classification depends on — costing that hop its full [`FORWARD_HOP_TIMEOUT`] instead of failing fast. Worse, a stale "not leader, try the node I just killed" hint from a surviving replica (the expected first answer right after any kill — the replica hasn't detected the loss yet either) then sent the chase right back at that same dead node for a **second** hop, this time a `Hinted` one paying the full [`HINTED_FORWARD_HOP_TIMEOUT`]. Between the two misclassified hops, a chase that should fail fast instead burned most or all of the shared 10s forward budget, intermittently reporting `FORWARD_BUDGET_EXHAUSTED` under ordinary CI-runner contention — confirmed live as `forward_transport_failure_tests::forward_to_tablet_leader_survives_a_dead_first_guess`'s own CI flake.

**Fixed at the actual source: `Node::shutdown`/`Node::shutdown_and_wait` now force the client + intra listeners' own OS sockets closed *synchronously*, before any task is even asked to cancel** — `socket2::SockRef::from(&listener).shutdown(std::net::Shutdown::Both)` on each listener's `Arc<TcpListener>` (both structs' fields, and `serve_requests`' own parameter, widened from a bare `TcpListener` to this `Arc` so `Node` can hold a second clone purely for this purpose — no `dup`, no raw fd, no `unsafe`, this crate still forbids it). A plain `shutdown(2)` on a *listening* socket is the right primitive on Linux: the kernel refuses any further `connect()` immediately rather than queuing it, and unblocks this node's own already-parked `accept()` with an error too, so the accept-loop task notices and exits on its own — ahead of, and independent of, the `task.abort()` that still follows for everything else. This closes the gap between an in-process simulated "kill" and a real process crash (which gets this property for free — the OS reclaims every fd atomically the instant the process dies) for **every** fault-injection test in this crate that kills a node this way, not just this one.

**Why the fix is a fast, faithful "kill" rather than a wider forward budget**: the flaky test asserts `elapsed < 5s` on a chase that should fail on its *first* hop once the leader is genuinely gone; widening the shared forward-chase deadline would only let a still-misclassified dead node consume more of a bigger budget before timing out; it does not make the "killed" node's listener refuse connections any faster, so it does not address the root cause and does not satisfy the test's own tight elapsed-time bound.

Regression: `forward_transport_failure_tests::shutdown_makes_a_killed_nodes_intra_port_refuse_a_fresh_connect_fast_issue_1060` (`lib.rs`) — deliberately isolates this one mechanism with no cluster, no Raft, and no forwarding chase at all: a bare `Node::bind`/`start` and `shutdown`, then an immediate (no sleep) fresh connect to its own intra port, asserting it fails within milliseconds even with every worker thread of a 2-thread runtime kept busy by a synthetic CPU-spin load for the whole window (a fully deterministic, in-process stand-in for "a loaded CI runner," needing neither an external process nor a real multi-second wait). Confirmed red-before/green-after by temporarily removing the two `hard_close_client_and_intra_sockets()` call sites: under the same synthetic load, the test then fails reliably (20/20 in one run) with `Ok(Ok(TcpStream {..}))` — the connect genuinely succeeding, exactly the mechanism above — and passes 20/20 once restored. The original flaky test itself (`forward_to_tablet_leader_survives_a_dead_first_guess`) also passed 20/20 under the identical synthetic load once this fix landed. See `docs/lessons/general/2026-09-28-task-abort-does-not-close-a-listener-fast-enough-to-simulate-a-crash.md` for the general lesson (a test's "kill" primitive is only a faithful crash simulation if it reproduces the specific property the code under test relies on a crash having).

**Election-wait backoff (PR #106)**: when *every* candidate refuses with
`leader_hint=none` (the group is mid-election — a split-child/first-provision
formation window, or a crashed leader), one exhausted pass is not a failure.
`cp_forward` backs off `FORWARD_ELECTION_BACKOFF` (100ms, ≈ one election timeout,
lib.rs:470) and re-runs the pass, still hard-bounded by `CLIENT_TIMEOUT` — the
forwarded dual of the local path's `RouteDecision::Wait`. Gated on the tablet
being resolvable so an unmappable op still fails fast. Regression:
`tests/cluster_split.rs::single_shot_first_write_through_control_node_succeeds`.

**Write fences are GONE (ADR 0050 Train B rung 7).** A tablet's declared
range is immutable from birth, so the per-entry `fence` fields, the
pre-propose `scope_range()` checks, and the `*_fenced` proposers were all
deleted; the plain `put`/`put_batch`/`put_kind_batch_conditioned`/`delete`/
`cas` proposers are the only shapes left. What replaces the fence's job:
route-time filtering (`Building` tablets unroutable, `Active`-only serving)
plus the frozen split parent's retryable refusal (`frozen_refusal` +
`KvCommand::Freeze`'s apply-time whole-range seal backstop). One cheap
pre-propose key∈declared-range guard survives in the kind-write path purely
as a routing-bug tripwire (immutable range, no lock).

**A routed operation's error policy must be identical on `CpRoute::Local`
and `CpRoute::Forward` (issue #572).** `force_seal_tablet`/
`force_pitr_seal_tablet` (`schema.rs`) resolve the tablet leader, then split
on whether that leader is this node (`Local`) or another one (`Forward`);
the `Forward` arm has always retried a transient `ClientResponse::Error`
inside its own `loop { .. deadline .. }` (`SCHEMA_COMMIT_TIMEOUT`/
`SCHEMA_POLL_INTERVAL`). The `Local` arm used to call
`index_drain::seal_now`/`pitr_seal_now` once and return the first `Err`
verbatim — but that call has a documented dueling-seal race against the
periodic `seal_tick`/`pitr_tick` arm (same tick, `INDEX_DRAIN_INTERVAL`):
when the periodic arm commits the same `(tablet, next_epoch)` slot first
with a shorter range, the call returns a transient `"; retry"`-suffixed
error (`index_drain::is_retryable_elsewhere`, made `pub(crate)` for exactly
this reuse), not a permanent one. Both `Local` arms now retry that same
error class inside their own `loop`, using the identical classifier the
periodic-arm-retry code elsewhere already relies on, so a request that used
to succeed or 500 depending on nothing but whether it happened to land on
the tablet leader's own node now behaves the same either way. When adding
or touching *any* `ClientCtx` method with a `Local`/`Forward` split, check
that a transient failure gets the same retry treatment on both arms —
"passes only when forwarded" is the same bimodal-per-process-flake family
as the missed-forwarding-allowlist lesson (see CLAUDE.md's "When adding a
variant to a replicated/forwarded command enum" note and
`docs/engineering-lessons.md`).

**The same error family shows up a third time, in a route that is neither
`Local` nor `Forward` (issue #580).** `inplace_split_driver_tick`'s own two
final-seal exhaustion loops (`while seal_now(..)?.is_some() {}` and the
`pitr_seal_now` twin, immediately inside `change_consumer_loop`'s
`Splitting` arm) call the identical `seal_now`/`pitr_seal_now` primitives
above and are exposed to the identical dueling-seal race against the
periodic `seal_tick`/`pitr_tick` arm — but used `?` to propagate *any*
`Err`, transient included, aborting the whole tick (every downstream veto
and the `CutoverSplit` propose) rather than just retrying the loop. Fixed
the same way as #572: `continue` on `index_drain::is_retryable_elsewhere`,
propagate everything else. The lesson generalizes past "Local vs. Forward"
— any two call sites that can independently invoke the same racy primitive
must classify its errors identically, however different their own control
flow looks; grep for other `seal_now`/`pitr_seal_now` (or any primitive
documented as having a dueling-write race) call sites before adding a new
one, not just the two `ClientCtx::force_*` methods this was first found in.

## Multi-participant transactions (ADR 0018 §2)

`ClientCtx::cp_txn(writes, preconditions, write_conditions) ->
Result<HlcTimestamp, String>` is the coordinator for a cross-tablet atomic
transaction, reachable via `ClientRequest::Txn`. See ADR 0018 §2 (and its
follow-up amendments) for the full 2PC-over-Raft protocol, anchor/
participant roles, and recovery semantics (prepare/decide/resolve,
`txn_resolver_loop`, in-doubt recovery) — this section states only the two
animusd-specific rules that aren't in the ADR.

**Internal-only `ClientRequest` variants — `TxnPrepare`/`TxnDecide`/
`TxnResolve`/`TxnStatus`/`TxnRecordView`/`TxnVerify` — are never sent
bare**, only wrapped in `Forwarded`; their real handling lives in
`cp_serve_forwarded`'s match only. **Since ADR 0047 all six ride the intra
port** (`Surface::Intra`) alongside `Forwarded` itself — a bare send, or a
`Forwarded`-wrapped send, on the client port is refused by the port guard.
**Routed by the actual data key** being
staged/resolved/verified (`table` + `writes[0]`/`keys[0]`/`span.start`),
**never `record_key`** for `TxnPrepare`/`TxnResolve` — a non-anchor
participant's `record_key` names the anchor's record, which lives in a
*different* tablet's (possibly a different table's) keyspace entirely.
`TxnDecide`/`TxnStatus`/`TxnRecordView` always target the anchor's own
tablet, so routing by `record_key` there is correct. These are data-plane
RPCs, not `MetaCommand`s — `is_relayable_command` does not apply to them.

**`ClientCtx::recovery_resolve` groups a decided transaction's
`intent_spans` by `(table, tablet)`, re-resolving each key's own current
tablet immediately before grouping** (ADR 0018 §2 write-loss amendment,
Bug 3) — never by table name alone, which used to bundle a split table's
two different tablets' keys into one `txn_resolve_participant` call
routed by the bundle's first key alone, silently misrouting the rest onto
the wrong tablet's shared physical key (ADR 0028). `cp_txn`'s own
`resolve_all` was never affected (it builds its own `(table, tablet)`-keyed
map directly from the per-participant stage calls it just issued, never
regrouping through `intent_spans`); only the `txn_recover`/`txn_resolver_
loop` recovery path went through the buggy grouping. `KvCommand::
TxnResolve`'s own `fence` (`animus-cp-data/CLAUDE.md`'s Key invariants
entry) is the structural seatbelt against a repeat of this specific
mistake, in this function or any future caller.

**Fixed (issue #298, confirmed 2026-08-26, closed the same day)**:
`txn_recover`'s `all_staged` loop used to fold a `txn_verify` `Err` (most
commonly a transient "no CP group leader reachable" while a participant's
tablet is mid-fork/cutover) into the same bucket as a genuine `Ok(false)`
("never staged"). Under a high split cadence this could push recovery to
Abort a transaction whose own coordinator (`cp_txn`) was concurrently
deciding, or had already decided, Commit — a live instance of the
"duelling decider" hazard ADR 0018 §2/PR5 accepts as legal only because
both deciders are assumed to reach an objectively correct decision from
independently verified state; an unconfirmed `Err` breaks that assumption.
Caught live (a captured `all_staged=false`/`Aborted` decision immediately
preceding an "acked write lost" panic) during a `SplitMode::InPlace`-
unpinned soak. **Fix**: any `Err` now makes the whole recovery push
*inconclusive* — `txn_recover` declines (`Pending`, proposes nothing)
rather than ever letting an unconfirmed span feed a decision; a
`txn_resolver_loop`-local grace tracker logs+meters a transaction stuck
inconclusive well past `RECOVERY_GRACE` (`Metric::
CpTxnRecoveryStuckInconclusive`), a pure liveness signal. A **sibling**
conflation was found and fixed in the same pass: `RaftKvNode::
txn_record_view` (the primitive the orphan-record branch reads) had the
identical shape one level up — see `animus-cp-data/CLAUDE.md`'s matching
entry and `docs/engineering-lessons.md`'s amendment for the full account,
including why an `Err`/`None` audit must cover every query a decision is
built on, not just the first one found. Regression:
`animus-cp-data/tests/txn_record_view_served.rs` (the fixed primitive's own
"served" contract) and the mirrored fix in `animus-test/tests/
txn_serializable.rs`'s own `push`/`resolver_tick`.

**`RECOVERY_GRACE` after a restart (issue #1204)**: `txn_recover`'s grace
gate compares `created_ts.wall_ms` (an HLC, re-seeded from the engine's
high-water mark at start) with `env.now()` (`ProdEnv`: process uptime until 2026-10-23, near
zero after a restart; `now()` is now calendar-anchored at boot, which also
unfroze the cluster HLC wall after a full restart rotation, see
`docs/lessons/code-patterns/2026-10-23-a-process-uptime-clock-...`), so a restarted cluster refused to recover an in-doubt
intent, and a consistent read of its key hung, until uptime caught up with the
old incarnation's. The gate now also opens once *this node* has watched the
txn in doubt for a grace on its own clock (`ClusterEdgeState::
in_doubt_grace_elapsed`; either test suffices). Regression:
`sim_cluster_dynamo_transact::coordinator_crash_recovers_when_the_survivors_
clock_restarted_behind_the_record` (a negative `set_clock_skew_for` models the
uptime reset; asserts recovery latency in virtual time). The chaos
`chaos_kill` seed-777 repro is the real-process check.

**`ClientRequestToken` idempotency for `TransactWriteItems` (ADR 0018's
2026-08-24 amendment; the 2026-08-27 amendment closing issue #298's "deep
shape A" residual)**: `dynamo.rs::run_transact` preflights a token against a
durable `token → (fingerprint, outcome)` record on a reserved internal
table (`animus_dynamo::internal_tables::TXN_IDEMPOTENCY_TABLE`) — a
conditional claim `Put` guarantees the transaction itself executes **at
most once** per token, independent of anything the outcome bookkeeping
records. The 2026-08-27 amendment fixed the bookkeeping's own remaining bug:
`run_transact`'s `cp_txn` call site used to record `TXN_IDEMPOTENCY_
CANCELLED` for **every** `cp_txn` failure, including a genuinely **ambiguous**
one (`TxnAbortReason::is_ambiguous` — a `"; retry"`-suffixed `Other`, e.g. a
leader move mid stage or a `StageOutcome::Fenced` naming a concurrent
in-doubt-recovery decision) where the transaction may in fact have committed
via a path this exact call never observed — the false-negative half of the
"an unconfirmed outcome is UNKNOWN" defect class this section's issue #298
entry above already fixed twice in `txn_recover`'s own queries, now fixed a
third time in the `ClientRequestToken` outcome cache. Fixed: `run_transact`
now retries `cp_txn` internally (bounded by `CLIENT_TIMEOUT`, a fresh `TxnId`
each attempt) ONLY for the narrow, **allowlisted** subset of ambiguous
reasons proven to occur before any propose for this transaction could have
applied (`TxnAbortReason::is_safe_to_retry_fresh` — a frozen-tablet
refusal, no route reachable, a leader-side read failure, `Fenced`'s
stage-time structural causes); every other ambiguous reason (including
every DECIDE-phase confirmation loss — a leader move during anchor commit/
abort/resolve) is never retried, since a confirmed decide, unlike a
confirmed stage, fully materializes the write. Either way, if the outcome
stays ambiguous, the idempotency record is left `PENDING` (self-healing via
the ADR 0051 TTL reaper) rather than ever recording a possibly-wrong
`CANCELLED`; the client gets a genuine, SDK-tolerated
`TransactionInProgressException`, never a false `TransactionCanceledException`.
**The allowlist shape is load-bearing, not a style choice**: an earlier
denylist-shaped version of this fix (excluding only the two known
stage-time messages) missed the decide-phase messages entirely and
reproduced the exact duplicate-delivery bug live in this amendment's own
proof-soak — see ADR 0018's 2026-08-27 amendment for the full account
(including why this didn't need the alternative "derive `TxnId` from the
token" design) and `animus-dynamo/CLAUDE.md`'s own entry for the
wire-level mechanism.

**A wire-reachable panic found (and fixed) while testing this**:
`RaftKvNode::txn_stage`'s anchor-key-length assert (ADR 0022, `TOKEN_BYTES`)
was a sound "caller invariant" before `ClientRequest::Txn` existed — no
untrusted caller could reach it with an arbitrary key. `cp_txn` now
validates every write's key length up front and returns a client-facing
error instead of ever reaching that assert. See `docs/engineering-
lessons.md` for the general lesson.

**A write against an indexed/streamed table participates too (2026-08-16,
ADR 0046 A1/U3, `TxnStage` kind-writes stack)** — `dynamo.rs::run_transact`
no longer rejects it. `TxnTableWrite` carries either an already-known
`value` (a plain table's write) or a `pending: PendingKindWrite` (a
kind-write-path table's write: the item identity + op + condition, no
coordinator-computed diff). `ClientCtx::txn_stage_local` — the ONE place a
stage actually executes on the leader's own node, shared by `txn_prepare`'s
own local branch and `cp_serve_forwarded`'s `TxnPrepare` arm — turns every
`pending_kind_writes` entry into a self-contained `TxnWrite::pending`
payload there, with no read/evaluation at all (ADR 0054 step 4a,
2026-09-05): `KvCommand::TxnStage`'s own apply arm evaluates every
pending write itself, in commit order, reusing the identical evaluator
`KvCommand::KindEval` uses. `dynamo::eval_kind_txn_write` — the original
leader-side evaluator this producer called under `ctx.data().rmw_lock`
before that step, plus the mandatory own-key OCC condition (ADR 0046
Fork C1) it used to build alongside — is deleted outright; see ADR 0054's
step 4a as-built amendment for the full design. For a
transaction touching any kind-write-path table, `cp_txn`'s post-commit
resolve is **awaited under a short bounded budget**
(`TXN_RESOLVE_ALL_AWAIT_BUDGET`) and parallelized across participants
(`resolve_all_parallel`) instead of the plain transaction's unchanged
fire-and-forget spawn (Fork D1) — LSI rows and the GSI/stream change
record only exist from resolve onward (materialize-at-resolve, ADR 0046
A1), so an unconditional async-ack window would leave a committed write
transiently absent from its own index/stream. **Two bugs found and fixed
delivering this** (see `docs/adr/0018-cross-tablet-transactions.md`'s
2026-08-16 amendment for the full incidents): a genuine self-deadlock
(`run_transact` used to hold `rmw_lock` across its own `cp_txn` call,
which now recurses into the same node-local lock the instant a write
targets a locally-led kind-write-path table); and parallelizing
`resolve_all` *universally* (not just for the new bounded-await path)
destabilized a pre-existing timing-sensitive regression
(`dynamo_txn.rs`'s torn-pair test) — fixed by keeping `resolve_all`
sequential and adding `resolve_all_parallel` as a scoped sibling.

Tests: `tests/cp_txn.rs` (real 3-process cluster). The 2PC mechanics
themselves are proven deterministically at the primitive level in
`animus-cp-data`'s `tests/txn_multi.rs`/`tests/txn_recovery.rs`, and (ADR
0046) `tests/txn_kind_writes.rs`. The kind-write-path extension's own wire-
level coverage is `tests/dynamo_index_writes.rs`/`tests/dynamo_streams.rs`
(replacing the wholesale-rejection tests they used to carry) and
`crates/animus-test/tests/txn_serializable.rs`'s corpus (a
`kind_consistency` invariant) / `tests/stream_lineage_corpus.rs`'s
`transactional_writes_exactly_once_and_ordered` cell.

## Control-plane access

`ClientCtx.control` is a `ControlHandle`, not a bare `RaftNode`. Reads split by
freshness contract:

- `metadata_cached()` — staleness-tolerant. `effective_metadata()` layers the ADR
  0030 growth-node / data-only mirror on top.
- `metadata_fresh()` — read-your-writes, never mirror-substituted; **`async`** (a
  real round trip for `Remote`). Used by schema commit-wait polls, the DynamoDB
  conditional-write existence gate, and `provision_tablet`'s initial replica-set
  read.

For `Local` the two are identical (`raft.metadata()`); `Remote` genuinely differs
(mirror vs. network fetch). **Proposing is inherently local-Raft-log-only** —
`ClusterEdgeState::leader_handle()` stays a concrete `RaftNode` registry and never
goes through `ControlHandle`; `Remote` returns inert honest values for
`is_leader()`/`term()`/etc.

**`config()` returns `Option<BTreeSet<NodeId>>`, not a bare set (ADR 0037).**
`Local` is always `Some(raft.config())`. `Remote` has no local `RaftCore`,
so it answers the last control-voter set it has *observed on the wire*
(`RemoteControlClient::control_voters`) — `None` until the first
`Status`/`WatchMetadata` reply lands. Deliberately an `Option`, not an
always-populated `BTreeSet::new()` default: "never fetched yet" and "the
control group genuinely has zero voters" must stay distinguishable to any
caller that cares (see the engineering-lessons "handle has no local
authority" entry) — most callers just `.unwrap_or_default()` it.
`ClientResponse::Status` carries `control_voters` — the wire echo of the
*live* Raft config that actually governs quorum, distinct from
`Metadata.node_addrs`' `role: "control"` bookkeeping (a node can be
registered with the control role and not currently be a live voter). It
rides the same round trip `metadata_fresh()` already makes, so `Remote`
picks it up for free — the intended reader is a caller that needs "who can
I even try talking to."

**Discipline**: a read feeding a *non-retried, permanent* decision must use
`metadata_fresh()`, not `metadata_cached()`/`effective_metadata()` — a
data-only node's routinely-stale mirror makes that window wide. The type
system can't catch this (`Remote` and `Local` both compile). Grep every
`metadata_cached()` call site when adding a `ControlHandle` consumer.
`provision_tablet` was fixed for exactly this (RF silently pinned at 1);
see the root `CLAUDE.md` engineering-lessons log. **That fix only closed
the READ side — a deeper hazard recurred later under heavy concurrent
load**: `provision_tablet`'s `SetTabletPolicy` no longer derives a
tablet's RF from `t.replicas.len()` (the observed size of its *initial*
replica set) at all — it always records the fixed target
`MAX_REPLICATION_FACTOR`, so a best-effort under-sized initial set
self-heals via `reconcile_placement` rather than the observed size
becoming a silently-permanent policy. See `tests/tablet_rf_self_heals.rs`.

**`Remote` internals** (`RemoteControlClient`): `seeds` (the control deployment's
client-API addresses), a polled `mirror`, and a `leader_hint`. `metadata_fresh()`
tries the hint first, else scans every seed. `ClientResponse::Status` carries
`leader_hint` and a `watermark: u64`; the long-poll `ClientRequest::WatchMetadata
{ last_seen }` gives a `Remote` node a real wake-on-commit signal via
`remote_metadata_watch_loop` (a genuine `Local` replica serves it, parking on
`metadata_watch().changed(last_seen)` up to an 8s server bound; a `Remote` node
rejects it outright). `RemoteControlClient` owns its own driven `MetadataWatch`.
The ADR 0030 growth-node branch of `remote_metadata_sync_loop` uses this same
long-poll mechanism rather than a fixed poll — a growth node's
`ClientCtx.control` stays `ControlHandle::Local` (a real, permanently
non-voting control-group member, not `Remote`), so it constructs a standalone
`RemoteControlClient::with_mirror` sharing `ClientCtx.remote_metadata`'s
`Arc<Mutex<Option<Metadata>>>` directly, then drives it through the same loop.

**Gotcha**: a `WatchMetadata` request already in flight to a node at the
instant it's killed via `Node::shutdown()` doesn't fail over quickly —
`shutdown()` can't abort an already-spawned `serve_clients` per-connection
handler task (fire-and-forget, no tracked `JoinHandle`), so the zombie
handler's `select! { changed(..), sleep(8s) }` always falls through to the
timeout arm and replies with stale-but-plausible cached data up to 8s late.
A fixed-sleep assertion right after a test's node-kill can be outrun by
this; poll to convergence instead (see the engineering-lessons log).
**Issue #1019 (2026-09-21) showed this hazard is real but self-healing**
(traced: the zombie replies after exactly 8.0s, the loop's next candidate
answers in ~50ms) and that the same test's 30s "leaderless/under-
replicated" timeout had a *second*, unrelated cause: a tablet group the
killed node led stayed leaderless permanently because a learner's
promotion entry had reached the other voters but not the learner itself
(fixed in `animus-control`'s vote handlers — see that crate's guide and
`docs/lessons/testing/2026-09-21-a-convergence-poll-timeout-must-dump-
each-replicas-own-raft-view.md`). A kill issued right after the
control-plane `tablet_map` converges lands on the data plane's
still-running reconfigure, so a timeout in a growth-then-kill test must
dump every survivor's own `/admin/raftkv` `role`/`term`/`voters`/
`learners`, not just leader/replica counts.
**This specific scenario is unchanged by the issue #596 cancellation**
(see the "`handle_connection` cancels an in-flight request" entry in the
module map above): #596 detects the *caller's* socket closing, and here
nothing closes it — the server process being killed doesn't touch the
already-open TCP connection or the untracked handler task sitting on it,
so the zombie still runs its full `WATCH_METADATA_SERVER_TIMEOUT`. What
#596 *does* fix is the more common case where the caller itself gives up
on the connection (a client-side timeout tearing down the socket, or a
plain disconnect) — that zombie now exits as soon as the close is
observed instead of running the full server-side budget regardless.

**`WatchMetadata`'s reply is incremental (ADR 0038).** After the long-poll
resolves, `ClientCtx::watch_metadata` tries the serving node's own
`RaftNode::watch_delta_since(last_seen)` first: if its bounded delta ring
(`animus_control::DeltaRing`) contiguously covers `(last_seen, watermark]`,
the reply is a cheap `ClientResponse::MetadataDelta { writes, watermark,
leader_hint, control_voters }` instead of a full `Status` clone. Falls back
to a full `ClientResponse::Status` whenever the ring doesn't cover the
range **or** while this node's own ADR 0030 growth-node mirror overlay is
active (that overlay serves `effective_metadata()` from a different source
than this node's own local ring). `RemoteControlClient::observe_delta` is
the **single shared consumer** for both a genuine data-only `Remote` node
and the growth-node branch above, installing each `KeyWrite` onto the
cached `Metadata` via `animus_control::mirror::apply_key_write`. **Race
guard**: since `RemoteControlClient` is `Arc`-shared between the background
watch loop and any concurrent `metadata_fresh()` caller, a delta is only
applied if the mirror's *current* watermark exactly equals the delta's own
`last_seen` basis — a concurrent full `observe()` moving the mirror in the
meantime makes sequential delta application unsafe; a stale delta is
dropped, not mis-applied, and self-heals on the loop's next iteration.
Regression: `tests/watch_metadata.rs` and `tests/cluster_growth.rs::
growth_node_observes_metadata_promptly_via_watch`.

## Tablet lifecycle

**The per-node tablet-host reconciler (ADR 0031) is the single owner of
this node's tablet lifecycle.** The pure `plan` decision + `Reconciler`
executor live in `animus_cp_data::host` (read that crate's `CLAUDE.md` for
the mechanism, including the fixed action order — tablets are split-only,
ADR 0044; merge's dual `WidenScope`/`Absorb` actions were removed). What
stays in `animusd` (`tablet_host_reconciler_loop`):

- **Trigger**: one task per node racing `ctx.control.metadata_watch().changed(..)`
  (event-driven — observes a change on the commit that made it) against a
  `RECONCILE_FALLBACK_INTERVAL` (500ms) sleep. The fallback is **load-bearing for
  growth / data-only nodes** whose local control Raft never advances (their watch
  never fires; the mirror is read via `effective_metadata()`). Coalesce to
  `watch.latest()` after a wake so a commit burst collapses to one tick.
- **Pre-recovery guard**: skip while `raft.last_applied() == 0` **and** the remote
  mirror is empty (default-empty `Metadata` would read as "everything dropped").
  A data-only node needs the third signal `has_synced_metadata()`.
- **Edge mirror**: `ClusterEdgeState`'s `raftkv` registry is a read-only mirror
  with exactly one writer — the reconciler's `on_host`/`on_teardown` hooks.
- **Formation**: `Epoch::INITIAL` (or `StorageScope::has_data` on restart) ⇒ full
  voter config; a bumped epoch ⇒ quiet non-voter until the leader adds it. Dedup
  is `LocalState::hosted`.

**Auto-split (byte-based, ADR 0034)**: `auto_split_loop` gates per-tick on
`CpGroup::approx_bytes` (either backend). The split point is always
`decide::byte_weighted_median` (`animus-node`, unit-tested in that crate's own
test module — see `animus-node/CLAUDE.md`) — which scans every achievable
key-boundary cut for the one closest to half the bytes, not a single
accumulate-and-threshold pass (subtly wrong when one key dominates; see the
root log). **The former key-count trigger (`--auto-split K`) and its plain
positional-median split point were removed** — bytes (plus, for streamed
tables, change-rate, and for any table, ops-rate — both below) cover every
use case key count did, with no key-count-specific failure mode left to
justify a fourth independent knob;
`CpGroup::approx_key_count` itself is unchanged and still backs `/admin/
raftkv`'s informational `key_count` display. **Tablets are split-only
(ADR 0044)** — there is no merge, automatic or operator-driven, to trigger;
a tablet's count only ever grows, and reversing an over-eager split is no
longer possible (see that ADR's "shrink-in-place" note).

**Change-append-rate trigger (opt-in, ADR 0042 §14 Fork F, growth PR3)**:
`--auto-split-change-rate RATE` joins the same either-fires gate above,
streamed tables only. `CpGroup::approx_bytes` is deliberately base-scoped
(ADR 0034's own fix), so it structurally cannot see change-log churn — a
high-churn, small-footprint streamed table would otherwise never gain a
second shard regardless of write rate. `ChangeRateTracker` (`lib.rs`)
closes the gap for free: `index_drain::seal_tick` already computes
`approx_bytes_kind(KIND_CHANGE)` every tick for `Metric::StreamHotBytes`,
so the tracker just EWMA-smooths each tick's own delta/elapsed into a
bytes/sec estimate — no new scan. Read via `ClientCtx::stream_change_rates`
(`/admin/metrics`'s `stream_change_rates` array) and
`ChangeRateTracker::get` (the trigger check itself). When hot, splits via
the identical `byte_weighted_median`/`trigger_split` path every other
trigger uses, so F11/Fork E apply automatically. No production-tuned
default exists — omitting the flag is a true no-op.

**Testing this trigger**: `ChangeRateTracker`'s EWMA decays by a fixed
factor on every `INDEX_DRAIN_INTERVAL` observation, not per unit wall
time, and `auto_split_loop`'s own `AUTO_SPLIT_INTERVAL` sweep runs on an
independent clock — so a real-thread test that writes a fixed one-shot
burst and only starts polling once the burst is already over can flake:
the signal only ever decays from there, and whether some earlier sweep
tick's phase happened to land while it was still hot is pure luck. Drive
the write load as a continuous task that keeps running for the whole span
of the test's own poll instead (`streams_e2e.rs`'s `auto_split_change_
rate_splits_a_high_churn_streamed_table_never_a_plain_one`, fixed this
way for issue #867 — see `docs/engineering-lessons.md`'s Testing section
for the full decay-math writeup and the deterministic
`rate_tracker_tests::change_rate_tracker_a_completed_burst_can_decay_
below_threshold_before_the_next_auto_split_sweep` pin).

**Request-rate trigger (opt-in, W-09, ADR 0034's own deferred bullet,
closed)**: `--auto-split-ops-rate RATE` joins the same any-fires gate
above, applicable to **any** table — unlike change-rate, this one needs no
change log, so it isn't streamed-tables-only. `RequestRateTracker`
(`lib.rs`, sharing `ChangeRateTracker`'s own `RateSample` EWMA shape) is
observed at **two** choke points together covering every leader-side
non-transactional write: `dynamo::kind_write_item_at_leader` (the ADR 0046
U3 evaluate-at-leader funnel — a condition, an old-image echo, or an
images-carrying table) and `dynamo::fast_marker_write` (the ADR 0049 fast
arm — an unconditioned `Put`/`Delete` on a plain, unindexed/unstreamed
table, which never reaches the funnel at all). Missing either one leaves
the signal blind to a real write shape; the fast arm in particular is the
*common* case for an ordinary plain-table write, so it is not optional.
Each successful write ticks the tablet's own tracker once, converting
inter-write timing into a smoothed ops/sec estimate — no separate counter
plumbing. Read via `ClientCtx::request_rates` (`/admin/metrics`'s
`request_rates` array) and `RequestRateTracker::get` (the trigger check
itself). **Writes only, never reads** — an eventually-consistent read (ADR
0055's wire default) is served from any replica and never reaches the
leader at all, so folding reads in would silently undercount a tablet whose
hot path is reads spread across replicas; a hot-but-small tablet under
heavy write load — the exact gap ADR 0034 deferred — is fully visible
through writes alone. When hot, splits via the identical
`byte_weighted_median`/`trigger_split` path every other trigger uses. No
production-tuned default exists — omitting the flag is a true no-op.

**Throughput-derived minimum tablet count (ADR 0067, W-08b, a direct ADR
0065 follow-up)**: a fourth trigger, `min_tablets.rs`'s pure
`min_tablets_for(throughput, ceilings) = max(1, ceil(RCU/max_rcu +
WCU/max_wcu))` — DynamoDB's own up-front partition-sizing formula.
**Unlike every trigger above, its two ceilings are on by default, not
opt-in**: `--tablet-max-read-units`/`--tablet-max-write-units` (3000/1000,
DynamoDB's own defaults; `0` disables a dimension), threaded through
`ClusterSettings`/`AdminInfo` the identical way
`throttle_read_units`/`throttle_write_units` are. `auto_split_loop` is
therefore now spawned **unconditionally** on every node shape (previously
gated on at least one of the three opt-in triggers) — a cheap lock-free
check (no opt-in trigger configured **and** `ClientCtx::
any_table_throughput` false) is the first statement of every tick, so an
unprovisioned cluster's added cost is one atomic load per
`AUTO_SPLIT_INTERVAL`, not a metadata read. Runs as a **separate, per-table**
pass after the per-tablet byte/change-rate/ops-rate pass: for every table
with its own `ProvisionedThroughput` (`Metadata::table_throughput`) whose
current `Active` tablet count sits below its derived minimum, forks the
**widest** (by approximate token range, `min_tablets::token_range_width`)
`Active` tablet of that table this node leads — at most one split per table
per tick, per node — converging in `min - 1` ticks on a single-leader
deployment (linear, since only one split happens per table per tick
regardless of tablet count), faster when a table's tablets are spread
across several leaders. A table with `>= 2`
materialized pairs splits via the same `byte_weighted_median` every other
trigger uses; a table with fewer (the common case immediately after
`CreateTable`, before any write — the byte/rate triggers above never even
reach a tablet this sparse) instead splits at `min_tablets::
midpoint_split_key`'s synthetic **token midpoint** of the tablet's own
range — a plain 8-byte token, inherently satisfying `KeyRange::split_at`'s
strict-interior requirement whenever the range spans more than one token
(a single-token range returns `None` and this tick's candidate is skipped,
never a doomed propose). Tables without their own `throughput` are never
touched. Deliberately does **not** skip a quiesced candidate (unlike the
three triggers above) — this trigger fires on a *configured* value, not
observed activity, so quiescence's "nothing could have changed" premise
doesn't apply; reading a quiesced group's local pairs is itself a safe,
wake-free scan (ADR 0048 fork F). **No cap on the derived minimum** — a
huge provisioned value legitimately means many tablets; quiescence keeps
an over-provisioned table's idle extras cheap, not a shrink mechanism
(tablets are still split-only, ADR 0044 — raising throughput mints more,
lowering it never merges back down). New metric:
`Metric::AutoSplitMinTablets`, incremented on every successful split this
arm triggers. See `docs/adr/0067-*.md` for the full design.

**Per-table throttling (ADR 0065, W-08 — all four steps landed)**: `ThrottleTracker`
(`lib.rs`, beside `ChangeRateTracker`/`RequestRateTracker`) is the
admission-control sibling of the rate trackers above — a per-tablet token
bucket in DynamoDB capacity units (`ThrottleBucket`: `tokens`/`rate`/
`capacity = 300 × rate`/`last: Nanos`, clocked exclusively on `env.now()`),
not a reporting-only estimate. **Unlike `ChangeRateTracker`/
`RequestRateTracker`, `ThrottleTracker` lives directly on `ClientCtx`, not
behind `DataRole`'s `Option`** — every `SimEnv` `ClientCtx` fixture in this
crate (`simenv_client_ctx_tests`, `two_node_relay_tests`, `sim_cluster.rs`)
constructs `data: None`, and this ADR's own testing section needs a real
`SimCluster`-driven virtual-clock corpus to exercise admission decisions, so
a `DataRole`-gated tracker could never be reached by any of them.
`ClientCtx::throttle_limits_for(meta, table) -> ThrottleLimits` resolves the
effective `read_units`/`write_units` limits: `meta.table_throughput(table)`
(the table's own replicated `TableSchema.throughput`, ADR 0065 §5(b)) when
set — **no per-field merge**, a table with its own spec ignores the cluster
default entirely, even in whichever direction (read/write) its own spec
leaves `None`-equivalent — else the cluster-wide default
(`ClientCtx::throttle_defaults`, a lock-free `AtomicU64`-backed pair —
`None`/`None` means `PAY_PER_REQUEST`, the default, byte-for-byte unchanged
from before this ADR). A tablet's own per-tablet **share** is the table's limit divided
by its current tablet count (`meta.tablets_for_table(table).count()`,
re-derived fresh on every check, never cached — a split re-divides the
budget the instant the new tablet map commits) — the identical
"re-derive from live `Metadata`, never a snapshot" discipline
`RequestRateTracker::retain_existing` already follows. Enforced strictly
*before* propose (never inside Raft apply, ADR 0054's determinism
requirement) at the same two write choke points `RequestRateTracker`
observes plus the transaction stage point, and read-side at whichever node
serves the read (leader for `ConsistentRead: true`, any replica for
`false`) — see this ADR's own Decision 2 for the full enforcement-point
list and `dynamo.rs`/`write_path.rs`/`read_path.rs`/`txn_coordinator.rs`'s
own entries below for exactly where each check lives. `ThrottledWrites`/
`ThrottledReads` (`animus-env::Metric`) count every refusal; `/admin/
metrics`'s `throttle` array (`ClientCtx::throttle_snapshot`) mirrors
`request_rates`'s own shape, one entry per currently-tracked tablet (tokens,
rate, throttled counts, read and write separately). When no limit is
configured anywhere (the overwhelming common case — no cluster-wide
default and no table anywhere with its own `throughput` set), every
enforcement point costs **at most one atomic load plus one `Option`
check: no lock, no `BTreeMap` lookup, no `Metadata` clone** (step 5, ADR
0065 §5(b), restoring the lock-free fast path step 4 had to drop). Step 4
correctly removed the step-3 fast path — a lock-free peek at
`ClientCtx::throttle_defaults` alone, before ever touching `Metadata` —
because it could only ever see the cluster-wide half of ADR 0065 §5's
two-layer configuration: a per-table override with no cluster default set
would otherwise silently never throttle. But the replacement (fetch
`Metadata` unconditionally) was more expensive than its own "the identical
cost the surrounding write/read path already pays for routing" framing let
on: `effective_metadata()` locks a `Mutex` and deep-clones the **entire**
`Metadata` — the whole tablet map, schema catalog, and backup catalog —
not a cheap `Arc` bump, so step 4 put that clone on the hot path of every
raw write and every read even on a cluster that throttles nothing at all.
Step 5 closes that gap with `ClientCtx::any_table_throughput: Arc<
AtomicBool>` — `true` iff at least one table in this node's last-observed
`Metadata` has `throughput.is_some()` — checked together with
`throttle_defaults` via `ClientCtx::throttle_maybe_configured()` **before**
`throttle_check_write_raw`/`throttle_precharge_read` ever call
`effective_metadata()`. The flag is recomputed (never guessed) at
`ClientCtx` construction (from the initial `metadata_cached()`), on every
tick of the metadata-watch loop (`index_drain::change_consumer_loop`,
alongside `self.throttle.retain_existing(&meta)`), and — so the node that
itself served the DDL doesn't wait a whole watch tick — immediately after
this node's own `CreateTable`/`UpdateTable(ProvisionedThroughput)` commit
(`dynamo::create_table`/`update_table_throughput`). `Relaxed` ordering
throughout: this is a pure hint, so a reader observing a stale value for
one more request either falls through to `effective_metadata()` one
request later than ideal (never earlier) or pays one avoidable
`effective_metadata()` call before the next recompute clears it — neither
is a correctness hazard. `kind_write_item_at_leader`/`txn_stage_local`
needed no such flag either at step 4 or since — both already had
`Metadata` in hand for other reasons (routing, schema resolution) before
ever checking throttle limits, so neither ever called
`effective_metadata()` a second time just for throttling. See
`docs/engineering-lessons.md`'s matching entry for the general lesson (a
per-request deep clone hidden behind an innocuous accessor name is a cost
to design around with a cheap invalidated flag, not to accept as
"already paid elsewhere").

**Enforcement points, as built**: `write_path.rs`'s
`cp_kind_write_raw` (the ADR 0049 fast marker arm, `throttle_check_write_raw`
— `throttle_maybe_configured()` first, then `Metadata` and
`throttle_limits_for` only if that says something might throttle);
`dynamo.rs`'s `kind_write_item_at_leader` (the evaluate-at-leader funnel —
pre-charge before propose, a post-charge correction once the real
`ConsumedCapacity` is known from the applied outcome); `read_path.rs`'s
`cp_get_local_resolving`/`cp_read_eventual*`/`cp_scan_one*`/
`cp_scan_kind_one*` (both the linearizable and ADR 0055 eventual arms — a
throttled eventual read returns the refusal directly, **never** silently
falls through to the linearizable retry path, which would defeat the whole
point of a cheap admission check); and `txn_coordinator.rs`'s
`txn_stage_local` (2× cost per pending kind-write, mirroring
`ConsumedCapacity::scaled(2.0)`'s own transactional-write accounting —
refusal surfaces as `TxnAbortReason::Throttled { table, key }`, mapped to a
`CancellationReasons[].Code == "ThrottlingError"` entry in `run_transact`'s
existing cancellation-reason match). A transactional write's pre-charge has
**no post-charge correction** (unlike the single-item funnel) — the
coordinator has no cheap point to reconcile actual `ConsumedCapacity` back
into the bucket once a transaction commits, so a transactional write's
charge is always its estimated cost, never trued up; this is a deliberate,
minor over/under-charge tolerance, not a bug (see `docs/engineering-
lessons.md` if this ever needs revisiting).

**`BatchWriteItem`'s throttle granularity depends on the table shape it
hits, and this is a real, user-visible difference, not a test artifact.**
A **plain** (unindexed, unstreamed) table's batch commits as ONE
`KindBatch` Raft entry per tablet (the ADR 0049 fast-arm batching
`marker_batch_write_raw` already does for throughput) — so a throttle
refusal there is necessarily **all-or-nothing per tablet-group**: either
the whole per-tablet group of requests fits the tablet's current token
balance, or every request in that group is shed to `UnprocessedItems`
together, even if the balance could have covered some of them individually.
An **indexed or streamed** table's batch instead runs every request through
a per-item throttle **pre-charge** check (in submission order) before any
propose — a refused item is shed straight to its own reply slot with no
propose at all — so a partially-exhausted budget still sheds only the
specific items that don't fit, exactly as before. **Since issue #996 layer
2 (2026-09-20) the admitted items no longer each commit their own Raft
entry** — every item this tablet's group admits is grouped with its
tablet-mates and proposed as ONE `KvCommand::KindEvalBatch` entry
(`dynamo::kind_write_batch_at_leader`), so the throttle *check* stays
per-item while the *commit* is per-tablet-per-chunk; a shed item never
reaches that shared entry at all. `Operation::BatchWriteItem`'s handler
(`dynamo.rs`) reflects the shedding-shape split directly: the marker arm
maps a whole shed tablet-group's base keys back to their original
`WriteRequest`s via a `BTreeMap`, while the images-carrying arm catches a
`ProvisionedThroughputExceededException` one request at a time (via
`ctx.cp_kind_write_batch`'s per-item `Result` array, in original request
order) and re-adds only that request to `UnprocessedItems`.
`BatchGetItem` has no such split — every key is always checked
individually regardless of table shape, since a read never batches into one
entry the way a marker write does.

**The config surface, in two layers (step 4, landed)**:

- **(a) Cluster-wide default** (ADR 0065 §5(a)): `ClusterSettings`
  (`config.rs`) gained `throttle_read_units`/`throttle_write_units`
  (`Option<u64>`, `#[serde(default)]`, the same shape/per-role
  applicability every other data-hosting knob there has). `main.rs`'s
  `--throttle-read-units N`/`--throttle-write-units N` CLI flags thread
  through `resolve_cluster_settings`'s identical "one way, not both"
  conflict check and, from there, `run_node_with_cluster_settings`/
  `run_node_data_with_cluster_settings`/`start_cluster_with_growth_and_
  quiesce_after` (the exact `--auto-split-ops-rate`/W-09 layered-wrapper
  precedent: widen the one real caller and the innermost layer that
  actually builds `AdminInfo`, pass `None`/`None` through every other
  wrapper). `AdminInfo` carries `throttle_read_units`/`throttle_write_units`
  too, surfaced on `/admin/config` and `/admin/metrics` beside
  `auto_split_ops_rate_threshold` — `spawn_common_tail` reads them back off
  the already-built `admin_info` to seed `ThrottleDefaults::new(..)`, rather
  than threading a second, parallel pair of parameters through that
  function. `animus-operator`'s `desired::cluster_config::ClusterSettings`
  mirrors the two fields for JSON shape parity (same as
  `auto_split_ops_rate`'s own precedent) — no `AnimusClusterSpec` field
  exposes either yet, so the operator never populates them.
  `ClientCtx::set_throttle_defaults`/`POST /admin/throttle/defaults` remain:
  a genuinely useful **live override** on top of the durable config, not
  replaced by it.
- **(b) Per-table** (ADR 0065 §5(b)): `animus_control::schema::
  ProvisionedThroughput { read_units, write_units }` (modeled on `TtlSpec`,
  no identity label) sits on a new `TableSchema.throughput: Option<..>`
  field; `MetaCommand::SetTableThroughput { table, spec }` (modeled on
  `SetTableTtl`'s idempotent-on-identical-value apply semantics) mutates it,
  and is on `is_relayable_command`'s allowlist (`animus-node/src/wire.rs`)
  and `mirror.rs`'s schema-catalog-class mirror bucket beside `SetTableTtl`.
  `animus_dynamo::wire`: `CreateTable` decodes `BillingMode`
  (`PROVISIONED`/`PAY_PER_REQUEST`, default `PAY_PER_REQUEST` — deliberately
  **not** real DynamoDB's own legacy `PROVISIONED` default, matching this
  adapter's pre-existing "never inspects `BillingMode`" behavior for the
  unthrottled case) + `ProvisionedThroughput` (required, both units `>= 1`,
  for `PROVISIONED`; rejected alongside `PAY_PER_REQUEST`); `UpdateTable`
  accepts the identical pair as a *third* mutually-exclusive change
  alongside a stream or index change (`reject_billing_mode_combined_with_
  other_change` — a bare `BillingMode: PAY_PER_REQUEST` restatement
  alongside a real stream/index change is still tolerated, the pre-existing
  precedent; `PROVISIONED` or a bare `ProvisionedThroughput` combined with
  either is rejected as "more than one change"). `CreateTable`/
  `DescribeTable`/`UpdateTable`/`DeleteTable`'s shared
  `table_description_object` renders `BillingModeSummary`/
  `ProvisionedThroughputDescription` (`PAY_PER_REQUEST` reports 0/0 units +
  `NumberOfDecreasesToday: 0`, matching real DynamoDB). `dynamo.rs`:
  `create_table` bakes `throughput` into the schema it proposes (no separate
  `SetTableThroughput` needed at create time); `update_table_throughput`
  (mirroring `update_time_to_live`'s commit-wait shape) proposes
  `SetTableThroughput` for an `UpdateTable` throughput change.
  `console_table_detail`/`console.js`'s Settings tab render a read-only
  "Capacity" fact strip (billing mode + units) — no console mutation route,
  matching the PITR section's own read-only precedent.

**Test coverage**: `sim_cluster_throttle.rs` (`#[cfg(test)] mod`, `cargo
test -p animusd --lib sim_cluster_throttle`) is the `SimEnv`-driven,
virtual-time-only corpus proving the bucket lifecycle (admit a burst,
refuse, recover after a full 300s window) through `SimCluster`'s real
route/propose/confirm and route/local-resolve loops, for both writes and
eventual/linearizable reads — see that file's own module doc for why a
per-op virtual-clock refill (`SimCluster`'s `OP_BUDGET`) means a throttle
test's per-op cost must clear that refill by a wide margin, not just the
nominal configured rate; `SimCluster::set_table_throughput` (proposing
`MetaCommand::SetTableThroughput` on the control leader and
converged-or-timeout polling every node, the identical shape
`create_table_with_replication`'s own tail uses, then a
`SimClusterHandle::recompute_any_table_throughput_all()` call so every
node's own `ClientCtx::any_table_throughput` reflects the freshly
converged catalog — this fixture never spawns
`index_drain::change_consumer_loop`, the real cluster's own recompute
site, so nothing else here would ever flip the flag) backs one dedicated
per-table-override-wins-over-a-restrictive-cluster-default cell, plus
`any_table_throughput_flag_tracks_the_catalog_through_set_and_revert`
(step 5's own flag proof: `false` on a fresh table, `true` once a
per-table `throughput` is set, `false` again once it reverts to
`PAY_PER_REQUEST`). `lib.rs`'s own `simenv_client_ctx_tests` module has a
companion unit test,
`unconfigured_throttle_checks_return_ok_from_the_default_state` — with
nothing configured on a fresh `ClientCtx`, both `throttle_check_write_raw`/
`throttle_precharge_read` return `Ok` from the guard clause alone (there is
no clean way to assert "no clone happened" directly, so this test instead
pins the default flag/defaults state the guard's correctness rests on;
the guard's placement as each function's first statement is a
code-review invariant, documented on both). `sim_cluster_dynamo_update_
table.rs` (`#[cfg(test)] mod`, `cargo test -p animusd --lib sim_cluster_
dynamo_update_table`, ADR 0061 rung D3 PR 2b) is `sim_cluster_throttle.rs`'s
own sibling for the DynamoDB-wire throughput-*config-surface* shapes
(`CreateTable`/`UpdateTable`/`DescribeTable`'s `BillingMode`/
`ProvisionedThroughput` handling), driven through `dynamo::dispatch_table_
op`'s `UpdateTable` arm rather than `sim_cluster_throttle.rs`'s own direct
`set_table_throughput`/`put`/`get` fixture bypasses: `CreateTable`'s own
declared `ProvisionedThroughput` throttling with **no** admin call at all,
`UpdateTable` to `PAY_PER_REQUEST` lifting a limit, `UpdateTable` raising
units eventually admitting more (a bounded loop of further `SimCluster::
dynamo` calls, not a one-shot assert — `ThrottleBucket::set_rate` refills
at the OLD rate through the moment of the change and only then raises the
ceiling, so the very next check after a raise still pays that reassignment
at the old rate; each further call already advances the cluster's own
virtual clock by `OP_BUDGET`, so no explicit `run_for`/sleep is needed
between attempts), `DescribeTable`'s `BillingModeSummary`/
`ProvisionedThroughputDescription` for both billing modes, and
`MetaCommand::SetTableThroughput`'s own follower-relay regression. `tests/
dynamo_throttling.rs` is now down to its **one** genuinely sim-unreachable
residual, `cluster_wide_throttle_default_is_overridden_by_a_tables_own_
throughput` — a cluster started with the `cluster_settings` config surface
(`bring_up_with_throttle_defaults`, calling `run_node_with_cluster_
settings` directly rather than `POST /admin/throttle/defaults`) throttling
a table with no per-table setting while a table with its own higher
override is not. It stays `ProdEnv` because its own subject is
`run_node_with_cluster_settings`'s **config-parse** path itself (a
node-bring-up/process-boundary shape), not a throttle-bucket check the
generic dispatch core reaches — `SimCluster::new` builds every node
in-process from its own fixed constructor, never from a `ClusterConfig` a
real `animusd` binary would parse, so there is no sim analog. Every other
test this file used to hold has moved to `SimCluster`: `ADR 0061 rung D3`
moved the single-item write/read throttling-and-recovery pair to
`sim_cluster_throttle.rs`'s `write_admits_a_burst_then_refuses_then_
recovers_after_a_full_refill`/`read_admits_a_burst_then_refuses_then_
recovers_after_a_full_refill`; PR 2b moved the five config-surface tests
just described to `sim_cluster_dynamo_update_table.rs` above (see that
module's own doc for the exact list); rung K (C-11, closed) moved
`BatchWriteItem`/`BatchGetItem` shedding, `TransactWriteItems`'
`ThrottlingError` cancellation reason, and the forwarded-write check to
`sim_cluster_dynamo_throttle.rs`, and the counter-assertion test itself,
`admin_metrics_reports_nonzero_throttled_counters`, to
`sim_cluster_admin.rs`'s own scenario (9) — `ThrottledWrites`/
`ThrottledReads`, which this file's and `sim_cluster_dynamo_update_
table.rs`'s own module docs used to claim never increment under
`SimCluster`, a claim stale since D2 PR 1 gave every node a real
`DataRole`, simply unexercised by any fixture until rung K proved it
false. See this file's own consolidated "throttle-metric counters under
SimCluster" appendix below for the full account.

**Manual growth trigger (`POST /admin/stream/grow {table}`, ADR 0042 §14,
growth PR3)**: splits *every* tablet of a streamed table at its own
byte-weighted median in one action (`ClientCtx::grow_stream` →
`grow_stream_tablet` per tablet, reusing the identical
`local_pairs`/`byte_weighted_median`/`trigger_split` primitives). A tablet
led by a different node than the one serving the admin request is reached
via the internal, relayable `ClientRequest::TriggerAutoSplit` RPC (mirrors
`ForceSeal`'s shape — addressed by tablet id, refused bare, handled only in
`cp_serve_forwarded`). A per-tablet skip (Fork E's single-token limit, an
empty/singleton tablet, or — since ADR 0050 rung 6 — a mid-split tablet:
a `Splitting` parent or `Building` child classifies up front as
`STREAM_GROW_MID_SPLIT`, never routed to and never miscounted as a split
this call performed) is reported in that tablet's own response entry,
never escalated into a whole-call failure. `animus admin stream-grow
<admin-addr> <table>` is the CLI form.

`grow_stream`'s per-tablet loop walks a `Metadata` *snapshot* taken once up
front but awaits real Raft/network activity per iteration, so a tablet
captured `Active` in that snapshot can be retired by a **cascade** split
(one tablet's cutover racing another's still-pending turn in the same
walk) before this loop reaches it — issue #454. `grow_stream_tablet`'s own
"no such tablet" lookup miss for exactly that tablet is not a real error:
it means the split this call would have triggered already happened, one
beat early. `schema::classify_grow_response` folds that exact message into
the identical `STREAM_GROW_MID_SPLIT` skip, deliberately narrow (only that
literal message, only on `grow_stream`'s own call path) so a genuinely
unknown tablet id elsewhere (e.g. `POST /admin/tablet/split`) still errors.

That classification only covers the instant between the metadata flip and
the old group's teardown. A tablet retired *earlier* has no leader anywhere,
so (issue #1345) `grow_stream_tablet` re-reads `effective_metadata()` at the
top of every pass and returns the same `"no such tablet"` once the tablet is
gone, and it bounds each forwarded chase to `GROW_FORWARD_ATTEMPT` (5 s)
rather than the whole ~35 s budget, so the re-check runs again after a
`FORWARD_BUDGET_EXHAUSTED` attempt. The retired tablet's children are
already `Active` and carry its stream lineage via `split_lineage`; the next
`grow_stream` call splits them in their own turn. Pinned by
`sim_cluster_grow_retired.rs`.

**Two PR #401 sub-bugs are pinned in `SimCluster`** (issue #298):
`sim_cluster_gsi_frozen_endgame.rs` (a base tablet and its hidden GSI index
tablet both forked and led by one node: the driver loop must not block on the
frozen index tablet, `cp_kind_write_raw_once`; the hidden index tablet only
exists after the first drain) and `sim_cluster_txn_resolver_split.rs`
(`txn_resolver_loop`'s body is `txn_resolver_pending_pass` and the decided-record
sweep is its own task, `txn_decided_sweep_loop` = `txn_resolver_decided_pass`
(issue #1369: the decided backlog must never delay in-doubt recovery, pinned by
`sim_cluster_txn_resolver_backlog.rs`); the test runs both on
every node after the anchor tablet forked; the injected-record-loss cell is the
one that fails with the recovery hint reverted to `None`). `SimCluster` still
spawns neither loop, so a new fix inside one of them splits the body out the
same way (lesson `docs/lessons/testing/2026-10-22-a-production-loop-with-no-sim-test-*`).

**Split is the ADR 0058 in-place workflow's METADATA half (Train 2 rung
3, directed by ADR 0062) — the sole split mechanism since the copy-based
workflow was deleted whole 2026-09-01** (the copy-split-deletion stack,
Layers A/B1/B2; see `docs/adr/0058-*.md`'s 2026-09-01 as-built note):
`trigger_split` — still the one choke point every surface calls — proposes
`MetaCommand::BeginSplitInPlace` (parent → `Splitting`, still fully
serving; no tablet-map rows minted for the children at all — **since ADR
0062**, both children's replicas are fixed as the parent's own CURRENT
replicas, verbatim, identical for both, never placement-chosen at this
step; a child's eventual final home is a separate directed-Placing
decision made later, at `CutoverSplit`'s own apply) and confirms by
observing the parent's own **state** become `Splitting` — never an
epoch-advance (a rebalance CAS also bumps the epoch; a stray bump re-arms
the CAS instead). Kickoff is **asynchronous and idempotent**: success
means the workflow *started*; a `Splitting` parent returns success
immediately. From there the whole workflow completes with no further
`animusd`-level proposal needed to *start* it: the CP data plane's own
host reconciler (`animus_cp_data::host`) adds learners, catches them up,
and forks the parent's group entirely on its own (ADR 0058 rung 3), and
`index_drain.rs::inplace_split_driver_tick` watches for that fork, runs
the pre-cutover GSI-drain/backfill-seeder vetoes, and proposes
`CutoverSplit` once they pass — see `animus-cp-data/CLAUDE.md`'s "In-place
split" entry for the data-plane half this bullet doesn't cover.
Per-tablet `state` rides `/admin/status`'s serialized `Metadata` (the
split-status surface — no new endpoint); placement (reconcile + rebalance)
is frozen for the whole mid-split set. Both the copy-based workflow's own
metadata command (`MetaCommand::BeginSplit`) and the older zero-copy
`MetaCommand::SplitTablet` it itself superseded (ADR 0028, deleted at
Train B rung 7) are gone — `MetaCommand::BeginSplitInPlace`/`CutoverSplit`
is the only pair a caller ever proposes. E2e: `tests/inplace_split_e2e.rs`
(a real 3-node cluster, a paced continuous writer riding the whole
fork→cutover window, every acked write readable afterward on whichever
child now owns it) and `admin_endpoint.rs::
admin_split_in_place_children_inherit_the_parents_own_replicas` (asserts
the ADR 0062 fork-first replica inheritance directly off the parent's
recorded intent, without waiting for the fork/cutover to complete).
(Merge — `MetaCommand::MergeTablets` and the reconciler's `WidenScope`/
`Absorb` reaction — was removed entirely by ADR 0044, superseding ADR
0033.)

**`ClientCtx::trigger_split` is the ONE choke point every split proposer
calls** (`auto_split_loop`, `admin::action_split`, and
`ClientRequest::SplitTablet`'s handler — nothing else ever builds a
`MetaCommand::BeginSplitInPlace`), which is where F11 (ADR 0042 §14) rounds a
streamed table's split key down to its own 8-byte token boundary
(`align_split_key`, private to `lib.rs`, unit-tested in
`align_split_key_tests`) — a manual split can no longer separate one
partition's records across sibling tablets the way it could before growth
PR2 moved the rounding out of `auto_split_loop` alone.
`MetaCommand::BeginSplitInPlace`'s own apply arm independently re-checks token
alignment on a streamed table as the ADR 0028 fence-idiom seatbelt (never
the primary enforcement). A token-rounded key that collapses onto the
target tablet's own `range.start` (a single very hot partition token owning
the whole tablet) is the accepted single-token hot-partition limit (ADR
0042 §14 Fork E): `trigger_split` returns immediately (no propose attempt)
and increments `Metric::StreamSplitSingleTokenSkipped`; `auto_split_loop`
matches that specific error to skip its own "split did not commit" warning,
which would otherwise fire every cooldown, forever. Regression:
`tests/f11_split_alignment.rs` (a follower-connected admin split with a
deliberately unaligned key, red on the pre-PR2 code).

**Drop-table GC** (ADR 0024) is the reconciler's `Reclaim` action;
**removed-replica GC** (ADR 0029) is its `Release` dual — see
`animus-cp-data`'s `host.rs`/`CLAUDE.md` for the mechanics
(`erase_scope`/`erase_bound`). Drop + GC are convergent (a restart replays
through historical map states) — test post-restart state with a poll,
never a fixed sleep. A new `MetaCommand` that must commit from a
follower-connected node must be added to `is_relayable_command` (missing
there is a bimodal per-process flake).

**`ClientCtx::drop_table` cascades to every GSI's hidden table (ADR 0041).**
A GSI's rows live in a *separate* table (`animus_dynamo::index_table_name`)
with its own tablets, so dropping only the base table's schema + tablets
would orphan it forever. The three steps run in a load-bearing order: (1)
read `metadata_fresh` and drop each **global** index's hidden table's
tablets via the same `MetaCommand::DropTableTablets` the base table itself
uses; (2) drop the base schema; (3) drop the base table's own tablets (base
+ colocated **LSI** rows + change log + footprints — every kind lives in
the tablet's own private engine, so the reconciler's `Reclaim` deleting
that engine's files reclaims every kind at once (ADR 0050 rung 1); an LSI
needs no separate cascade step). A crash between any two steps leaves a state a re-run of
`drop_table` completes, since every step is independently idempotent.
**Belt-and-suspenders second sweep**: the GSI drain (`index_drain.rs`)
provisions a hidden table's first tablet lazily and can race a drop, so
after step 3 `drop_table` re-scans the tablet map itself (not the now-gone
`IndexDef`s) for any tablet named `<table>$<index>` and drops those too —
which also mops up any orphan a pre-fix drop left behind. Regression:
`tests/drop_table_index_cascade.rs`.

**`dynamo.rs::drop_index` (ADR 0045 §5) is `drop_table`'s single-index
sibling** — `UpdateTable`'s `GlobalSecondaryIndexUpdates` `Delete` path,
not `drop_table`'s own DROP-TABLE-wide cascade. Same idempotent-steps/
belt-and-suspenders shape, one index instead of every one, plus a fourth
concern `drop_table` doesn't need: `SetIndexStatus{Deleting}` first (so the
drain/seeder stop touching the index before anything is torn down) and
`ClientCtx::clear_backfill_cursor_for_table` (run twice) to keep a stale
backfill cursor from poisoning a later same-named recreate — see
`index_drain.rs`'s own entry above and `docs/engineering-lessons.md`.
Regression: `tests/update_table_drop_index.rs` (a populated `Active`
index, an in-flight-cancellation of a still-`Creating` one, a
create-drop-recreate of the same name, and a crash/retry mid-cascade).

**`dynamo.rs::create_index` (ADR 0045 §2/§6) is `drop_index`'s add-half
sibling** — `UpdateTable`'s `GlobalSecondaryIndexUpdates` `Create` path.
Validates client-side (duplicate name; a name colliding with the reserved
namespace or containing `$`, since it becomes half of the hidden index
table's own name; `Local` kind rejected, defense-in-depth since the wire
decoder never actually produces one), then bridges via
`schema_bridge::index_to_control` **overriding `status` to `Creating`**
and proposes `CreateTableIndex` with a **presence-by-name** commit-wait
(not "status == Creating" — the completion aggregator can flip a small
table's index to `Active` before the caller's own next poll; see
`docs/engineering-lessons.md`'s entry on why a commit-wait must never pin a
transient status value). No `provision_tablet` call: the drain lazily
provisions the hidden table. `describe_table` threads each index's real
status through a side channel (`wire::describe_table_response`'s new
`index_statuses` param — kept off `SecondaryIndex` itself, mirroring
`StreamDescription`'s own separate-bridge precedent) so `DescribeTable`
reports real `CREATING`/`ACTIVE`/`DELETING` plus a per-index
`Backfilling: true` while `Creating` (AWS places it inside each
`GlobalSecondaryIndexes[]` entry, not table-level). `run_index_query`/
`run_index_scan` reject a non-`Active` index with `ValidationException`,
beside their existing `ConsistentRead`-against-a-GSI check. Regression:
`tests/update_table_create_index.rs` (populated-table backfill with a
concurrent write racing it, client-side validation, and a non-leader-node
relay convergence check).

## Quiescence (ADR 0044 phase 1 / ADR 0048)

Data-plane-only (the control plane never quiesces, fork G); the mechanism
itself (`RaftCore`'s state machine, `RaftKvNode::wake`/`enable_quiescence`/
`is_quiesced`/`set_quiesce_veto`) lives in `animus-cp-data` — see that
crate's `CLAUDE.md`. This crate's own contribution:

- **Wake-on-demand**: `resolve_cp_route` calls `wake()` on a local handle
  before deciding anything — cheap, unconditional, a no-op on every state
  except a locally-woken quiesced follower's "are you still there?" check.
  `host::Reconciler::tick`'s own proactive wake (fork H, on a `Down`
  replica) lives in `animus-cp-data`.
- **The `hot_read` scope-transition latch is GONE (ADR 0050 Train B rung
  7)** — together with the residual it narrowed: a tablet's range is
  immutable and a split retires its parent whole (its group refuses via the
  freeze, then tears down), so no scope-transition window exists for an
  open-tail read to race. `hot_read` takes only the group handle now.
- **Quiesce veto**: `change_consumer_loop` (`index_drain.rs`) computes
  `!group.pending_changes().await.is_empty()` once per led tablet per tick
  and calls `CpGroup::set_quiesce_veto(held, fresh_through)` with it — held
  while the change log is non-empty, released the instant a sweep finds it
  empty. `fresh_through` is the tablet's `engine_applied_index()`, read
  **once per tick before any of that tick's engine scans** and reused by
  every `set_quiesce_veto` call in the tick, so the observations stay
  mutually consistent and each is a valid lower bound (issue #302 — see
  `animus-cp-data/CLAUDE.md`'s fork-D bullet for why reading it afterward,
  or stamping wall-clock time instead, would both be unsound). The floor
  `MIN_QUIESCE_AFTER` — now `max(INDEX_DRAIN_INTERVAL, AUTO_SPLIT_
  INTERVAL)` = 2s, not just `INDEX_DRAIN_INTERVAL` (issue #992, ADR 0048's
  2026-09-19 amendment) — is validated on `--quiesce-after` so a nonzero
  setting can never sit below the sweep period that feeds the veto. The
  second constraint this floor now also enforces: `auto_split_loop`
  (below) skips a quiesced tablet outright for its bytes/change-rate/
  ops-rate triggers, which is only sound if `quiesce_after` is at least
  `AUTO_SPLIT_INTERVAL` — a shorter value could let a bursty tablet
  re-quiesce before the one sweep that could have observed a threshold
  crossing ever ran. The in-process `debug_assert!` belt for this second
  half is conditional on a bytes/change-rate/ops-rate trigger actually
  being configured (`BoundNode::start_with_growth`/`start_data_with_
  growth`'s own doc has the full reasoning); the `INDEX_DRAIN_INTERVAL`
  half stays unconditional.
- **Sweeper skip** (the fleet-scale CPU win — PR5's veto alone only stops
  pointless Raft timer/heartbeat/apply-poll activity, not these loops' own
  per-tablet LSM scans): `change_consumer_loop`, `txn_resolver_loop`, and
  `auto_split_loop` all skip a led tablet outright once `CpGroup::
  is_quiesced()` is true, rather than merely finding nothing to do. Sound
  by construction: the first two follow directly from the veto invariant
  above — note that soundness now rests on the veto's **freshness** clause,
  not on the sweeper's own cadence, because before issue #302's fix the
  argument was circular (a group that quiesced on a stale veto was then
  skipped by the very loop that would have refreshed it, so the bad state
  was sticky rather than self-correcting); `auto_split_loop`'s skip is sound because a quiesced group's
  bytes/key-count are provably static (no activity for `quiesce_after`
  means no write since it last quiesced) — whatever its last
  pre-quiescence tick already checked still holds. The skip is a strict,
  reversible short-circuit: any write un-quiesces the group via the
  pre-existing propose-wake plumbing, so the very next tick resumes normal
  sweeping.
- **Observability**: `Metric::CpQuiesces`/`CpUnquiesces` (counters,
  incremented by `animus-cp-data`'s own consensus loop on every genuine
  transition) and `Metric::CpGroupsQuiesced` (a level, sampled once per
  `metrics_sample_loop` tick across `ctx.edge.hosted_groups()` — the
  identical "counter slot re-purposed as a last-write-wins level"
  convention `StreamHotBytes`/`StreamSegmentsLive` already use).
  `CpRaftView.quiesced` (`/admin/raftkv`) and the Console Tablets view's
  neutral "quiesced" pill (`dashboard_tablets.js`, reusing the `.forming`
  style — informational, never a health/data-risk signal, ADR 0021 §7's
  own rule) surface it. **Fork F**: reading it never wakes anything —
  `CpGroup::is_quiesced()`/`RaftKvNode::is_quiesced()` are pure frozen
  accessors, so an open dashboard tab cannot un-quiesce a fleet.
- **Production wiring**: `--quiesce-after SECS` (`main.rs`) threads through
  `--config`/`--node` (`run_single` → `run_node_with_cluster_settings` →
  `run_node_with_streams_quiesce_and_ttl_sweep_interval` →
  `BoundNode::start_with_growth`) and `--cluster N`
  (`start_cluster_with_growth_and_quiesce_after`) — **defaults ON at 5s**
  (`main::DEFAULT_QUIESCE_AFTER_SECS`; `0` disables). See that constant's
  own doc and ADR 0048's Consequences section for the evidence behind this
  default and what was *not* separately validated (a large fleet under
  sustained mixed load with real inter-process latency) — a
  maintainer-reviewable call, not a settled fact. **Since issue #676, also
  wired for `--cluster-control`/`--cluster-data`** (`run_in_process_split_
  cluster` → `start_split_cluster_with_growth`, resolved to the identical
  on-by-default value the two real deployment paths already used) **and for
  `join`/`data --seed`** (`run_node_join_with_settings`/`run_node_data_
  join_with_settings`, the widened siblings of `run_node_join`/
  `run_node_data_join` — those two narrower functions keep their own
  original arity and now default to the same on-by-default value
  internally, so every existing caller, this crate's own test suite
  included, picks up the fix with no signature change). The standalone
  `control` subcommand still has no route to it (never a documented gap —
  a control-only node has no data plane to quiesce at all, see
  `animusd::config::ClusterSettings`'s own applicability table).
  **`animusd data --config` also reaches it (S-06)** —
  `BoundDataNode::start_data_with_growth` gained its own `quiesce_after`
  parameter and `enable_quiescence` call (mirroring the combined-mode
  reconciler's), closing what used to be a hardcoded `Duration::ZERO` on
  every data-only node; not via a CLI flag of its own, but through the same
  `ClusterConfig::cluster_settings.quiesce_after_secs` config-file section
  `--config`/`--node` also reads (`ClusterSettings`'s own doc in
  `config.rs` has the field-by-field applicability breakdown, and the root
  `CLAUDE.md`'s auto-split entry / ADR 0034/0040/0048's amendment notes
  cover the section as a whole). A CLI flag and the config section setting
  the *same* field is a hard startup error (`resolve_cluster_settings` in
  `main.rs`), the identical "one way, not both" contract `--dynamo-auth`
  already uses.
- **`/admin/config`'s `quiesce_after_ms`** (roadmap U-06) reports the actual
  threshold this node's own reconciler was started with — `null` when it's
  `0`/disabled (on a data-only node that means no
  `cluster_settings.quiesce_after_secs` in its config, since S-06 is the
  only route to the knob there — there is still no `data --config` CLI
  flag) and on a control-only node (structurally inapplicable — no CP-data
  tablet to quiesce). See `admin.rs::config_view`, above.

Tests: `index_drain.rs`'s own `stream_sealer_tests` module (in-crate, needs
private `CpGroup` access) covers the veto end to end
(`hot_backlog_holds_the_quiesce_veto_until_the_hot_tail_trims`) and the
sweeper-skip regression
(`a_rewoken_tablet_is_picked_back_up_by_every_sweeper_within_one_interval`);
 `tests/cp_quiescence.rs` is the critical
`ProdEnv` leader-kill liveness regression
(`write_after_leader_kill_of_a_quiesced_group_converges`) — the one
property `SimEnv` structurally cannot prove.

**Issue #920 (2026-09-16) — a rolling restart of every replica, quiescence
investigated and ruled out.** `src/sim_cluster_quiesced_rolling_restart.rs`
has two `SimCluster` scenarios: `quiesced_group_survives_rolling_restart_
every_order` proves the plain mechanism this section documents already
self-heals a clean rolling restart of a quiesced 3-replica group (crash +
restart every replica, every order, durable per-tablet engine reused) —
passes unmodified, converging in well under a second, since a restarted
replica's `leader_id` resets to `None` (volatile) and its own ordinary
election timeout campaigns unaided; quiescence's own wake machinery (fork
B/H) was never the blocker. `quiesced_group_survives_rolling_restart_
racing_failure_driven_repair_every_order` is the actual regression: it
reproduces the production incident by racing the SAME rolling restart
against the control plane's OWN failure-driven placement repair (ADR
0012's `DETECT_TIMEOUT`, 500ms, trips on an ordinary pod recreation just
as readily as a real failure) — fails deterministically on unmodified
`main` (every order), fixed by reordering `animus-cp-data::RaftKvNode::
reconfigure_step`'s down-voter-removal step to run after, not before, the
add-a-replacement-first learner-phase steps (see that crate's `CLAUDE.md`
and ADR 0048's 2026-09-16 amendment for the full mechanism). Both use the
same `ANIMUS_QUIESCE_SEEDS` depth knob `animus-cp-data/tests/
quiescence.rs` already defines — a new cell of that corpus, hosted here
because it needs this crate's own `ClientCtx`/forwarding machinery, not a
reason for a new `ANIMUS_*_SEEDS` variable.

## Heartbeat batching (ADR 0044 phase 2 — C-02 PR 2 shipped it off by
default; PR 3, the cutover, flips the default ON — C-02 is now complete)

Data-plane-only, **on by default since the PR 3 cutover**, the mechanism
itself (`animus_cp_data::heartbeat_batch::HeartbeatBatcher`,
`host::Reconciler::enable_heartbeat_batching`) lives in `animus-cp-data` —
see that crate's `CLAUDE.md`, unchanged by the cutover. This crate's own
contribution is purely the CLI/config-flag plumbing, threaded through the
**identical** wrapper chain `--quiesce-after` already uses, at each
function's own trailing `heartbeat_batch: bool` parameter placed right
after `quiesce_after: Duration`:

- **`--heartbeat-batch` / `--no-heartbeat-batch`** (`main.rs`, both bare
  boolean flags — no value, since the batcher's own flush cadence is fixed
  at `RaftCore::heartbeat_interval` with no independent tunable) thread
  through `--config`/`--node` (`run_single` →
  `run_node_with_cluster_settings` →
  `run_node_with_streams_quiesce_and_ttl_sweep_interval` →
  `BoundNode::start_with_growth`) and `--cluster N`
  (`start_cluster_with_growth_and_quiesce_after` →
  `start_cluster_inner`) — **on by default** (`main::
  DEFAULT_HEARTBEAT_BATCH = true`), the identical default-ON posture
  `--quiesce-after` already has (that flag's own `DEFAULT_QUIESCE_AFTER_
  SECS`), now that C-02 PR 2's own corpus/liveness proof gives this
  mechanism the same soak `--quiesce-after` had when ADR 0048 defaulted it
  on. `--heartbeat-batch` is a no-op restating the default (kept for
  explicit/scripted invocations); `--no-heartbeat-batch` is the real opt-
  out, resolving `Option<bool>` to `Some(false)` instead of `None`
  defaulting to `DEFAULT_HEARTBEAT_BATCH`. `animusd data --config` reaches
  the same knob too, via the `cluster_settings.heartbeat_batch`
  config-file field `run_node_data_with_cluster_settings` reads, mirroring
  S-06's own `quiesce_after_secs` route exactly (`ClusterSettings::
  heartbeat_batch`'s own doc in `config.rs` has the field's applicability
  — `None`/absent resolves to `DEFAULT_HEARTBEAT_BATCH`, an explicit
  `false` is the opt-out). A CLI flag and the config section setting the
  same field is the identical "one way, not both" hard-error contract
  `resolve_cluster_settings` already enforces for every other knob there.
- **Reaches every real deployment shape now (issue #676), same as
  `--quiesce-after`** — `--cluster-control`/`--cluster-data`
  (`run_in_process_split_cluster` → `start_split_cluster_with_growth`,
  resolved to `DEFAULT_HEARTBEAT_BATCH` when the flag is omitted) and
  `join`/`data --seed` (`run_node_join_with_settings`/`run_node_data_
  join_with_settings`, with `run_node_join`/`run_node_data_join` keeping
  their own arity and defaulting to `DEFAULT_HEARTBEAT_BATCH` internally —
  the identical shape `--quiesce-after`'s own reach-gap closure uses).
  **Every narrower test/convenience wrapper that doesn't expose every knob
  its own widest sibling does still hardcodes `false`**, unaffected by this
  closure (`run_node_with_streams_and_quiesce_after`, `run_node_with_
  streams_and_pitr_snapshot_cadence`, `run_node_with_streams_quiesce_and_
  backup_store`, `start_cluster_with_quiesce_after`,
  `start_cluster_with_growth`, and their own ancestors — each hardcodes
  `false` at its own call into a batching-aware layer, with a comment
  pointing at the wider sibling that does expose it). A test using one of
  these narrower wrappers gets batching OFF regardless of this cutover —
  read the wrapper's own doc, not this section, before assuming a test
  exercises the new default.
- **No `/admin/config` field yet** (unlike `--quiesce-after`'s own
  `quiesce_after_ms`) — a deliberate scope cut, unchanged by the cutover,
  named here so it isn't mistaken for an oversight; a follow-up can add
  one the same way roadmap U-06 added `quiesce_after_ms`.
- **`crates/animusd/tests/heartbeat_batch_liveness.rs` (C-02 PR 3)** is the
  real-thread `ProdEnv` liveness proof this cutover added — a 3-node
  cluster hosting three tablet groups with batching on by default (no flag
  passed), proving a stable leader/term under continuous traffic for a
  fixed wall interval, then re-election within a bounded budget after
  killing the physical node leading the most groups (the busiest batcher
  source), with reads/writes continuing to work throughout via the
  survivors. Mirrors `tests/cp_quiescence.rs`'s own role for quiescence
  (root `CLAUDE.md`'s "`SimEnv` proves logic and ordering, not real-thread
  liveness" lesson) — the `prod-liveness-animusd` CI shard now runs this
  test alongside every other real-socket integration binary. Run 5x
  locally to confirm no flake before landing any future change to this
  path.

See ADR 0044's 2026-09-06 phase-2-cutover amendment for the full design
record — the reserved stream id, response-batching decision, and
receiver-lookup-ownership decisions from PR 2 are unchanged; this
amendment only records the default flip and its measured proof.

## Shared WAL (ADR 0028's amendment — C-05 PR 2 shipped it off by default;
PR 3 flips the default ON — C-05 is now complete)

Data-plane-only, **on by default since the PR 3 cutover** (2026-09-06, same
day as PR 2). The mechanism itself (`animus_control::SharedWal`, the
per-node coordinator; the two persist-path drainer branches;
`host::Reconciler::enable_shared_wal`) lives in `animus-control`/
`animus-cp-data` — see `animus-control/CLAUDE.md`'s `shared_wal.rs` entry
and `animus-cp-data/CLAUDE.md`'s own "`SharedWal` is wired into this exact
persist path" entry for the coordinator and the persist-path wiring,
respectively, unchanged by the cutover. This crate's own contribution is
the CLI/config-flag plumbing, threaded through the **identical** wrapper
chain `--heartbeat-batch`/`--quiesce-after` already use, at each function's
own trailing `shared_wal: bool` parameter placed right after that chain's
existing trailing knobs:

- **`--shared-wal` / `--no-shared-wal`** (`main.rs`, both bare boolean
  flags — no value) thread through `--config`/`--node` (`run_single` →
  `run_node_with_cluster_settings` →
  `run_node_with_streams_quiesce_and_ttl_sweep_interval` →
  `BoundNode::start_with_growth`) and `--cluster N`
  (`start_cluster_with_growth_and_quiesce_after` → `start_cluster_inner`)
  — **on by default** (`main::DEFAULT_SHARED_WAL = true`), the identical
  default-ON posture `--heartbeat-batch`/`--quiesce-after` already have.
  `--shared-wal` is a no-op restating the default (kept for
  explicit/scripted invocations); `--no-shared-wal` is the real opt-out,
  resolving `Option<bool>` to `Some(false)` instead of `None` defaulting to
  `DEFAULT_SHARED_WAL`. `animusd data --config` reaches the same knob too,
  via the `cluster_settings.shared_wal: Option<bool>` config-file field
  (`config.rs`) that `run_node_data_with_cluster_settings` now reads — the
  identical S-06 route `--quiesce-after`/`--heartbeat-batch` already use.
  **Widened onto this path by PR 3** — PR 2 left `cluster_settings.
  shared_wal` silently ignored for a data-only node even though the
  identical config-file field already reached `heartbeat_batch` there; a
  real gap, not a documented scope cut, closed as part of this cutover
  (`BoundDataNode::start_data_with_growth` gained the matching trailing
  `shared_wal: bool` parameter and its own `check_wal_layout`/
  `SharedWal::open`/`enable_shared_wal` call sequence, byte-identical in
  shape to `BoundNode::start_with_growth`'s own below). A CLI flag and the
  config section setting the same field is the identical "one way, not
  both" hard-error contract `resolve_cluster_settings` already enforces
  for every other knob there.
- **`BoundNode::start_with_growth`'s (and, as of PR 3,
  `BoundDataNode::start_data_with_growth`'s) own `shared_wal: bool`
  parameter** is where the flag actually does something. **Before anything
  else**, it calls `animus_cp_data::host::check_wal_layout(&env,
  shared_wal)` — a directory listing checked against `shared_wal`, refusing
  to start (a named `io::Error`, propagated with `?`) if this node's data
  directory already holds the OTHER WAL layout (see `animus-cp-data/
  CLAUDE.md`'s own `check_wal_layout` entry and ADR 0028's corrected
  layout-mismatch paragraph for why this has to be a loud startup failure,
  not a silent reset: flipping the flag against an existing data dir would
  otherwise silently discard every hosted tablet's persisted Raft state).
  **Since the default is now ON, this is the check every pre-cutover data
  directory hits on a plain upgrade with no flag at all** — its error
  message says so explicitly, naming `--no-shared-wal` as the fix (see
  `check_wal_layout`'s own doc and this crate's `main.rs` module doc for
  the exact text); the reverse direction's message symmetrically says to
  *omit* `--no-shared-wal`, never to pass `--shared-wal` (a no-op restating
  the now-default value). Only once the check passes does it call
  `SharedWal::<KvCommand, KvState>::open(&env, SHARED_WAL)` **once, before
  the reconciler hosts anything**, then `reconciler.enable_shared_wal
  (shared)` — every group this node ever hosts (initial bring-up, a later
  split child, a later GC) then threads that one `Arc<SharedWal<..>>`
  through automatically (`host::Reconciler`'s own doc has the call-site
  list). A failure to open the shared WAL file itself (distinct from the
  layout-mismatch refusal above) is also a hard startup error
  (`std::io::Error::other`), not a silent fallback to the per-group path —
  the flag means "use the shared file," and a node that can't open it has
  nothing safe to fall back to mid-recovery.
- **Reaches every real deployment shape now (issue #676), same as
  `--heartbeat-batch`/`--quiesce-after`**: `--cluster-control`/
  `--cluster-data` (the in-process split-cluster dev path,
  `start_split_cluster_with_growth`) and `join`/`data --seed`
  (`run_node_join_with_settings`/`run_node_data_join_with_settings`, with
  `run_node_join`/`run_node_data_join` keeping their own arity and
  defaulting to `DEFAULT_SHARED_WAL` internally). **Every narrower test/
  convenience wrapper that doesn't expose every knob its own widest sibling
  does still hardcodes `false`**, unaffected by this closure (the narrower
  `start_cluster_with*` wrappers, `start_data_with_streams`, the narrower
  `run_node_with_streams_*` wrappers, `index_drain.rs`'s own in-crate
  bring-up helper, `run_node_data`) all
  hardcode `false` directly at their own call into a shared-WAL-aware
  layer, mirroring `--heartbeat-batch`'s own hardcoded-`false` wrapper list
  exactly (see that section's own bullet for the full enumeration and
  reasoning). A test using one of these narrower wrappers gets the shared
  WAL OFF regardless of what this section says — read the wrapper's own
  doc, not this section, before assuming a test exercises the new default.
- **No `/admin/config` field yet** (the identical, deliberate scope cut
  `--heartbeat-batch` itself still has, unchanged by the cutover) — a
  follow-up can add one the same way roadmap U-06 added `quiesce_after_ms`.
- **`crates/animusd/tests/shared_wal_e2e.rs`** is the real-`ProdEnv`/
  real-disk liveness-and-correctness proof PR 2 added, unchanged by the
  cutover except for the layout-mismatch error text it asserts (see below)
  — a single combined-mode node hosting two tables (two distinct CP-data
  tablets sharing the one node's `SharedWal` over a real `LsmEngine`),
  writes to both, a genuine process restart (same data dir/addresses,
  `run_node_with_cluster_settings` called fresh with the flag still on),
  and both tables' data — plus a fresh post-restart write — converging
  (polled, never a fixed-deadline single-shot assert — the tablet-host
  reconciler re-hosts each table's tablet asynchronously after a fresh
  process start) back to their pre-restart values. The deterministic/
  fault-injection side (cross-tablet ordering, crash mid-round, GC, a quiet
  tablet surviving a noisy sibling's compaction) is `animus-cp-data`'s own
  `sharedwal_fault_corpus.rs` (`ANIMUS_SHAREDWAL_SEEDS`) — this file is
  deliberately the smaller, real-disk complement, not a second corpus. A
  second test in this same file, `a_restart_with_shared_wal_flipped_
  refuses_to_start`, is the layout-mismatch loud-failure proof (ADR 0028's
  corrected amendment) — both directions (written shared, restarted
  per-group; written per-group, restarted shared) through the real
  `run_node_with_cluster_settings` startup surface, asserting the returned
  error names `--shared-wal`, the layout it found, "Refusing to start", and
  "persisted Raft state" — substrings that still hold under the new,
  default-aware phrasing (`check_wal_layout`'s own doc has the exact
  before/after text).
- **`crates/animusd/tests/shared_wal_liveness.rs` (C-05 PR 3)** is the
  real-thread `ProdEnv` liveness proof this cutover added — a multi-node
  cluster hosting several tables (several CP-data tablets sharing each
  node's own `SharedWal`) with the shared WAL on by default (no flag
  passed) under continuous concurrent client writes, proving: every acked
  write is `ConsistentRead: true`-readable; a leader kill/restart mid-load
  converges (converged-or-timeout poll, never a fixed-deadline one-shot
  assert); and the shared WAL's segment GC actually runs under sustained
  load without stalling writes. **The load phase itself is
  converge-or-timeout, not fixed-duration** (issue #699, fixed after a
  wall-clock-window write count flaked on a loaded runner — same shape as
  the #690 lesson: a non-vacuity count taken over a fixed wall-clock window
  is the "eventual property, one-shot assert" bug wearing a throughput
  costume): each writer task keeps going until its own table has crossed
  `TARGET_WRITES_PER_TABLE` (a margin past `COMPACT_THRESHOLD`, 64) **and**
  at least `LOAD_DURATION` (5s) has elapsed, so a fast run still gets a
  genuine sustained-load window and a slow run still gets every write it
  needs; the whole load phase is additionally bounded by
  `LOAD_PHASE_BUDGET` (120s), which fires only on a genuine stall, never on
  ordinary runner slowness. The write-count assertion that follows is now
  stated as the loop's own contract (guaranteed by its exit condition), not
  a timing bet. Mirrors `heartbeat_batch_liveness.rs`'s own role for that
  mechanism's cutover (root `CLAUDE.md`'s "`SimEnv` proves logic and
  ordering, not real-thread liveness" lesson) — the `prod-liveness-animusd`
  CI shard now runs this test alongside every other real-socket
  integration binary. Run 5x locally (and once under a concurrently
  running heavy test binary, to simulate contention) to confirm no flake
  before landing any future change to this path.

See `docs/adr/0028-shared-storage-single-command-split.md`'s C-05 PR 2
amendment for the wiring design record, and its C-05 PR 3 amendment for
the cutover itself (the default flip, the `--no-shared-wal` opt-out, the
`animusd data --config` gap closed, and the liveness proof).

## Wire edges

All edges are production-only I/O (real tokio sockets, hand-rolled framing) and
route below the edge through the same `ClientCtx` CP primitives.

- **DynamoDB** (`dynamo.rs`, `RoleAddrs.dynamo`) — decodes `X-Amz-Target` +
  AttributeValue-JSON via `animus_dynamo::wire`. `CreateTable` proposes its
  key schema **and** GSI/LSI *definitions* into the replicated catalog (ADR
  0013) and waits for commit — and, before acking, for the provisioned
  tablet's group to actually **serve** (`ClientCtx::await_table_serveable`,
  a linearizable probe read; ADR 0023's 2026-08-17 amendment — the 200 must
  not hand the client the group's formation/election window; regression:
  `tests/create_table_ready.rs`, whose readiness assertion is one-shot at
  ack time on purpose); a node reconciles its local registry from
  `Metadata::table_indexes` — the registry holds only *definition*
  bookkeeping, never index entries (there is no in-memory index at all). An
  indexed/streamed table's `PutItem`/`DeleteItem`/`UpdateItem` commits the
  base row, its **LSI rows** and a **change-log record** as one
  `KvCommand::KindBatch` Raft entry (`kind_writes_for_item`) — with the
  *diff* evaluated **inside `KvCommand::KindEval`'s own apply arm, in
  commit order** (ADR 0054, Accepted): `ClientCtx::cp_kind_write_item`
  routes a `ClientRequest::KindWriteItem { table, pk, sk, op: KindWriteOp,
  condition }` to the item's tablet leader (in-process if local, one
  forwarded hop via `cp_serve_forwarded` if not), and
  `dynamo::kind_write_item_at_leader` builds the `WriteSchema` slice
  (`write_schema_for`) and a `KindEvalOp` mirror of the client's operation,
  proposes a self-contained `KvCommand::KindEval`
  (`ClientCtx::cp_kind_eval_local`, `write_path.rs`), and reads back the
  **apply-side** confirmed decision. Apply itself — not the leader — reads
  the item's current committed value, evaluates `condition`, computes `new`
  from `op` (`Put`/`Delete`/`Update{key_item, actions}`, the last folding
  `UpdateItem`'s base-value RMW into the same mechanism), and derives the
  LSI diff and change record (`kind_writes_for_item`'s own logic, now
  called from apply rather than the leader), all against **the same fresh
  read that decides the write**, so no before-image can ever go stale
  between being read and being applied.

  **This closes the propose→apply staleness window two earlier designs each
  left open, one after the other** — see ADR 0054 for the full account of
  both and why each was a real, measured defect, not a theoretical one:
  the original edge-evaluated design (`index_aware_write`, deleted by ADR
  0046) diffed under a node-local lock two different edge nodes never
  shared, so two nodes writing the same item could both diff against the
  same stale `old`; the leader-evaluated design that replaced it (ADR 0046
  U3) closed that by serializing every write of one item on its own
  tablet's leader, but still computed the finished bytes **before** the
  log, guarded only by a byte-level OCC seatbelt
  (`KvCommand::KindBatch.conditions`) that made a losing write a hard
  refusal rather than a race the leader could resolve — measured at 2 of
  10 concurrent `ADD`s refused under a starved apply task (ADR 0054's own
  Context section). **Neither `rmw_lock`, the OCC seatbelt, nor a
  leader-side read of any kind survive in this path today** (ADR 0054 step
  4b, 2026-09-05) — `KvCommand::KindEval` carries no byte-level seatbelt at
  all, since apply's own fresh read already is the authoritative current
  state, and `DataRole` no longer has an `rmw_lock` field for anything to
  take. See ADR 0054's Decision/Sequencing sections and its closing
  amendment for the full design, every deleted mechanism (`predict_kind_
  eval_decision`, `Metric::KindEvalSeatbeltMismatch`, `cp_kind_local`, and
  more), and the `concurrent_increments_all_land_exactly_once`/
  `concurrent_conditional_add_all_land_exactly_once` regressions (ADR 0061
  rung D3 moved both to `crates/animusd/src/
  sim_cluster_dynamo_update_add_delete.rs`, `SimCluster::dynamo_concurrent`-
  driven; `dynamo_update_add_delete.rs` keeps only the one remaining test
  that needs a GSI) that prove zero refusals under contention.

  **`TransactWriteItems` evaluates the identical way (ADR 0054 step 4a)** —
  `ClientCtx::txn_stage_local` builds a self-contained `TxnWrite::pending`
  payload (the schema slice, `pk`/`sk`/`op`/`condition`, no `ts` — the
  enclosing stage entry supplies one) and appends it unevaluated, with no
  read or lock of its own; `KvCommand::TxnStage`'s own apply arm evaluates
  every pending write in commit order, reusing the identical
  `evaluate_kind_eval` core `KvCommand::KindEval` uses — no second
  evaluator, and no mandatory own-key OCC `conditions` entry for these
  writes either, for the identical reason the single-item path needs none.
  See ADR 0054's step-4a amendment for the full design, including the
  same-txn WAL-replay discipline a non-idempotent `ADD` needs when a
  transaction's own already-staged intent can be re-observed as "current
  state" on an ordinary crash restart.

  **The plain-table half of the old named gap is closed (ADR 0049)**: a
  plain table's conditioned `PutItem`/`DeleteItem` and `UpdateItem` now
  route through this same leader funnel (constant-true gate, below), so
  their conditions/RMW evaluate at the leader too.
  An **unevaluated** plain-table write (no condition, no
  old-image echo) takes the ADR 0049 **fast arm** instead
  (`dynamo::fast_marker_write`): the edge builds base row + marker record
  and proposes routed, no leader read, no `rmw_lock` — see that function's
  doc for why the funnel must NOT carry these (lock-across-commit
  serializes a batch into N sequential fsync round trips, the documented
  disk-starvation shape). `BatchWriteItem` groups a marker
  table's requests **per tablet** and commits each group as ONE
  `KindBatch` entry carrying every base row + every marker record
  (`KindBatch.change_log` is a `Vec` since codec v17) — the same
  entry-granularity the old `cp_batch_write` path had; a first cut
  proposed one entry per item (concurrently), which is ~N× the
  entries/WAL/apply work and blew `backfill_seeder`'s populate-then-
  backfill budget under load (regression + guard:
  `stream_write_path_tests::batch_write_on_a_marker_table_commits_one_
  entry_per_tablet`, which pins "one distinct apply HLC per tablet per
  batch"). **Images-carrying tables' requests are atomic per-item only
  (never across the whole `BatchWriteItem` call, DynamoDB's own contract) —
  since issue #996 layer 2 (2026-09-20) they are also grouped per tablet
  and committed as ONE `KvCommand::KindEvalBatch` entry per tablet per
  chunk**, replacing an earlier per-item-entry design: `dynamo::
  kind_write_batch_at_leader` pre-charge-checks each item's throttle share
  in submission order (a refused item is shed with no propose at all,
  preserving per-item shedding granularity — see this file's own throttle-
  granularity entry above), then proposes every admitted item of one
  tablet group in a single entry via `ClientCtx::cp_kind_eval_batch_local`
  — the batched sibling of `cp_kind_eval_local` (`write_path.rs`), reusing
  `wait_applied_past`/`classify_kind_batch_outcome`/`kind_batch_confirm_
  superseded` verbatim. Each item still evaluates its own condition/
  operation independently against the tablet's current committed state, in
  commit order, so one item's `ConditionFailed` never aborts its siblings
  (ADR 0049's 2026-09-20 layer-1 amendment, `animus-cp-data`). **`ClientRequest::
  KindWriteBatch`/`ClientResponse::KindWriteBatchOk`** (`animus-node::wire`)
  are the internal-only forwarding pair for this path — classified
  `Surface::Intra`, refused bare, handled only inside `cp_serve_forwarded`
  — the multi-item sibling of `KindWriteItem`'s own singular RPC; a
  per-item error surfaces as an explicit typed `KindWriteItemReply::
  Rejected { code, message }` slot rather than the singular path's
  `RELAYED_WIRE_ERROR_MARK` string-marker convention, since a multi-item
  response has no single top-level error channel. **`TransactWriteItems` now participates
  too (2026-08-16, ADR 0046 A1/U3, `TxnStage` kind-writes stack)** — the
  wholesale per-table rejection this paragraph used to document (a write
  action against an indexed *or* streamed table cancelling the whole
  transaction, since `TxnStage` could only ever stage the base row) is
  gone. `TxnStage`'s own `writes` element now carries an optional derived
  `kind_writes`/`change_log` payload alongside its base `key`/`value`,
  evaluated **at the item's own tablet leader at stage time**
  (`dynamo::eval_kind_txn_write`, the identical U3 shape as this
  paragraph's own non-transactional write path) and materialized by
  `TxnResolve`'s commit branch — see the "Multi-participant transactions"
  section below and `docs/adr/0018-cross-tablet-transactions.md`'s
  2026-08-16 amendment for the full mechanism. Every evaluated
  transactional write also carries an ADR 0049 §3 **stage marker**
  (`TxnWrite::stage_marker`, built by `dynamo::stage_marker_change_log` via
  the shared marker core) that `TxnStage`'s apply arm materializes at the
  stage entry's own HLC — consumer-hidden (`ChangeRecord::staged`), so the
  existing exactly-one-record-per-transactional-write streams e2e
  (`tests/dynamo_streams.rs`) doubles as its leak regression.

  **DynamoDB Streams (ADR 0042/0043).** `TableSchema.stream:
  Option<StreamSpec>` rides the same `CreateTable`/`UpdateTable` surface as
  the key schema/indexes (mint a fresh label on enable, reject a
  same-command relabel — the caller must disable first); `DescribeTable` is
  a pure read of the replicated catalog; the read path
  (`dynamo_streams.rs`, `ListStreams`/`DescribeStream`/`GetShardIterator`/
  `GetRecords`) shares the DynamoDB listener via a target-prefix dispatch
  fork in `dynamo.rs::dispatch`. Full wire-edge contracts — label minting,
  the sealed-vs-open serve split, and the iterator token shape — are in
  `docs/streams-notes.md`. The record-shape predicate
  (`table_change_records_carry_images`) stays here, next paragraph.

  **The write-path gate is structural since ADR 0049 (the universal
  kind-write path — rung 1 made the old `table_takes_kind_write_path`
  predicate constant-true; rung 5 deleted it with the plain branches it
  guarded)**: every
  Dynamo table's every mutation commits through `KindBatch`, so every
  tablet has a change log unconditionally. What *varies* per table is the
  record's shape, decided by `table_change_records_carry_images` (the old
  predicate, `!indexes.is_empty() || stream.is_some()`, renamed to what it
  now actually gates): with a stream or index the record carries both
  images exactly as before; with neither, it is an **image-less marker**
  (`ChangeRecord::marker` — the ADR 0049 §1 dirty-key signal, filtered off
  both Streams serve paths by `ChangeRecord::consumer_hidden`, exactly like
  the backfill's `seeded` records; the GSI drain additionally **skips**
  marker records outright — a marker predates every index by construction,
  so pre-index history stays the backfill seeder's job, and a marker-only
  backlog must never lazily provision a hidden table mid-`drop_index` —
  see `drain_tablet`'s ADR 0049 comment). The plain single-key fallbacks in
  the handlers, `kind_writes_for_item`'s `None` arm (it returns
  `IndexedWrite` directly now), `run_update_item`, `quorum_write`, and
  `run_transact`'s coordinator-valued write path (with its own-key
  `write_conditions` feeding — a write action's condition rides
  `PendingKindWrite::condition` + the C1 OCC instead) were all deleted in
  rung 5. Two consequences worth knowing:
  ADR 0046 §2's "a plain table's condition only has node-local `rmw_lock`
  protection" gap is **closed for the Dynamo edge** (every write now
  evaluates at the tablet leader), and a plain table's markers are
  **transient** (Train A rung 4):
  `change_consumer_loop` now visits every led tablet — a marker table gets
  a mandatory cheap idle gate (`approx_bytes_kind(KIND_CHANGE) == 0` ⇒
  nothing at all this tick), holds the quiesce veto while markers are
  pending, and runs only the trim arm, whose existing zero-expected-terms
  trim-everything rule deletes them (`Metric::ChangeLogTrimmedTotal`
  counts deletions — also the trim-safe half of the marker-emission
  tests' accounting, since a racing trim tick may erase the live
  evidence). The admin seeder and raw `ClientRequest::Txn` plain writes
  emit markers/stage-markers too (rung 4's entry-point completeness —
  the seeder routes through `dynamo::marker_batch_write`/the per-item
  funnel like `BatchWriteItem` itself). **A
  streamed-but-unindexed table**: `indexes` is empty, so the LSI loop is
  simply a no-op, and the entry commits exactly base row + change record —
  this same change record *is* the hot shard the sealer reads directly, no
  separate copier involved.
  **A real, independent correctness gap this surfaced**: `PutItem`/
  `DeleteItem` only fetched the prior item (`needs_old`) when a
  `ConditionExpression` or `ALL_OLD` was requested — an unconditional
  replace/delete on an indexed *or* streamed table therefore silently
  skipped the read `kind_writes_for_item`'s LSI diff (and now a stream's
  `OLD_IMAGE`/`NEW_AND_OLD_IMAGES` fidelity) actually needs. The fix made
  both handlers' `needs_old` check the shared kind-path gate (since rung 5
  the whole question is moot — every evaluated write reads its old image at
  the leader, and the `needs_old` sites went with the deleted plain
  fallbacks). See `docs/engineering-lessons.md` for the
  general lesson (a fast-path gate and a "do I need the old value" gate
  must be the *same* predicate, not two that happen to agree today).

  `ClientRequest::KindWrite` is the forwarding payload — **internal-only,
  refused bare** (a client could otherwise write arbitrary bytes into a table's
  LSI/change scopes and desynchronise its indexes), handled only inside
  `cp_serve_forwarded`; it is a data-plane RPC, not a `MetaCommand`, so
  `is_relayable_command` does not apply. `cp_kind_write` **verifies every key
  maps to one tablet** rather than assuming it: a batch straddling two tablets
  cannot be atomic, and committing only the first tablet's share is exactly the
  torn base-row-without-its-index-row state the mechanism exists to prevent.

  **A `Query`/`Scan` — base or index — is always a native CP range scan,
  never an in-memory lookup.** A base `Query`/`Scan` uses `cp_scan`; a GSI
  `Query`/`Scan` scans the index's own hidden table (`index_table_name`)
  directly, fanned across its tablets by ordinary `cp_scan` (its own
  GSI-shaped pagination cursor, since the hidden table's engine key isn't
  the base table's key). An LSI `Query` is a scan of the *base table's own
  tablet* over its `KIND_LSI` scope (scoped to one base partition/tablet);
  an LSI `Scan` is table-wide, via `ClientCtx::
  cp_scan_kind_table` (`cp_scan`'s kind-scoped sibling, fanning a
  `KindScan` per overlapping tablet — its tail tablet needs a genuinely
  unbounded-above scan, since no finite byte string can bound an LSI row's
  keyspace, so the primitive derives the bound from the kind scope's own
  physical prefix). `ClientRequest::KindScan` is the LSI path's forwarding
  payload — **internal-only, refused bare**, the read-side dual of
  `KindWrite`. A hidden table with no tablet yet reads as **empty**, the
  same gate `ClientCtx::cp_get` uses. A **GSI** query/scan is always
  eventually consistent (DynamoDB's own contract — the drain materializes
  asynchronously); an **LSI** one is strong iff `ConsistentRead: true` —
  eventual by default, same as a base read (ADR 0055; see below).
  `ConsistentRead: true` is accepted everywhere except a GSI `Query`/`Scan`,
  which rejects it (`ValidationException` — only `animusd`, with `Metadata`
  in hand, knows an index's kind). **Since ADR 0055 the flag selects a real
  read path** rather than only halving the reported capacity: `true` is the
  linearizable ReadIndex read; `false` — the wire default — is served from any
  replica's applied state (see "Request routing (CP)" above). Two consequences
  worth knowing when writing tests here: **a write followed by an unqualified
  read may not see it** (add `"ConsistentRead":true` to any read that is
  asserting a write landed — that is what a DynamoDB client must do, and it
  makes the test say what it depends on), and a **GSI** read is now always
  eventual, which falls out of the rejection above rather than being a special
  case (`consistent_read` is always `false` there, so the ordinary derivation
  produces `Eventual`).

  **Every `Query`/`Scan` page is also capped at `animus_dynamo::limits::
  MAX_QUERY_SCAN_PAGE_BYTES` (1 MiB) of evaluated item data — AWS's own
  pagination rule (ADR 0072 layer 3), enforced at the coordinator, not
  pushed into `animus-cp-data`.** `paginated_table_examine`/
  `paginated_kind_examine`/`paginated_kind_examine_one` (the shared
  windowed-continuation loops base/GSI `Scan`/`Query` and LSI `Scan`/`Query`
  all funnel through) sum `animus_item::item_size` over exactly the rows
  they push into `examined` — the same "evaluated" set the `Limit`/`want`
  count budget already governs, after `KeyConditionExpression`/tombstone-
  skipping but before `FilterExpression`/`ProjectionExpression` — and stop
  **before** an item would push the running total over the cap, so a page
  never exceeds 1 MiB even though real DynamoDB doesn't document the exact
  edge of this rule. That excluded item becomes the next page's first item,
  exactly like a `Limit`-truncated one; `Limit` and the byte cap compose,
  whichever stops the page first wins; and `Select: COUNT` pages by it too
  (a page can come back with zero `Items` yet still carry
  `LastEvaluatedKey`, matching AWS's well-known `FilterExpression`
  surprise). **The tablet is capped too (D-6, resource-bounds finding
  4.3):** every `Query`/`Scan` per-tablet read goes through
  `ClientCtx::cp_scan_page`/`cp_scan_kind`/`cp_scan_kind_table` with
  `max_bytes: Some(read_path::SCAN_RPC_MAX_BYTES)` (4 MiB), and the serving
  replica (`RaftKvNode::linearizable_scan_capped`/`stale_scan_capped`/
  `*_scan_kind_capped`, `ScanWindows` in `animus-cp-data`) walks the engine in
  ~1 MiB windows and stops once it holds more than the cap (the crossing row
  is included). The reply carries no flag: a total over the cap IS the
  truncation signal (`read_path::scan_page_truncated`), so the paginators
  (`paginated_*_examine`, export, `table_has_items`) treat it as "not
  exhausted" and resume after the last key, and the fan-outs stop at the
  first tablet that leaves the total above it. `Scan`/`KindScan.max_bytes` is an
  additive field skipped when `None`: an older replica ignores it (uncapped
  reply, handled by the same rule) and an older coordinator never sets it, so
  no gate (ADR 0080 amendment 2026-12-09, fixture `client-frame/
  v1-scan-max-bytes.bin`). The uncapped `cp_scan` is kept for tests only.
  `Select`/PartiQL `ExecuteStatement` `SELECT` inherit the cap for free —
  both reuse `run_query`/`run_scan`'s own response, the latter mapping
  `LastEvaluatedKey` to `NextToken` (`reshape_query_scan_response_to_
  execute_statement`). Tests: `sim_cluster_dynamo_page_size_cap.rs`.

  **`BatchGetItem`/`BatchWriteItem`/`TransactWriteItems`/`TransactGetItems`
  each carry an aggregate byte cap too (ADR 0072 layer 4), but not all at
  the same layer as the page cap above.** `BatchWriteItem`'s 16 MiB request
  cap and `TransactWriteItems`' 4 MiB request cap are enforced at **decode
  time**, in `animus_dynamo::wire` (`decode_batch_write`/
  `decode_transact_write`) — the request already carries every item's
  bytes, so there's no reason to wait for `animusd` to see it, and no way
  for `run_transact` to observe an over-cap `TransactWriteItems` at all
  (decode already refused it). `TransactGetItems`' 4 MiB cap is the mirror
  case: its request is only keys, which can never carry 4 MiB on their own,
  so `run_transact_get` checks it against the **fetched result** instead,
  right after its own quiescent read and before projection — a transaction
  has no partial result, so the whole call fails `ValidationException`
  with nothing returned. `BatchGetItem`'s own 16 MiB cap is **not an
  error**: the `Operation::BatchGetItem` arm accumulates `item_size` over
  fetched items in request order and, the moment the next one would push
  the running total over the cap, latches a `budget_exhausted` flag —
  every key from there on (the one that tipped it over, and every key
  after) goes to `UnprocessedKeys` instead, without even being read (this
  arm already fetches one key at a time, never a concurrent fan-out, so
  skipping the read costs nothing extra once the budget is spent). Tests:
  `sim_cluster_dynamo_byte_caps.rs`; wire-level decode-boundary unit tests
  live in `animus_dynamo::wire`'s `byte_cap_tests` module (deliberately
  separate from its big pre-existing `tests` module).

  Regression: `animus-dynamo`'s `wire` unit tests plus `tests/
  dynamo_index_scan.rs`/`kind_scan.rs` end to end.

  Surface also covers `UpdateItem`/`BatchWriteItem` (condition-gated,
  per-request/per-tablet atomicity only) and **atomic** `TransactWriteItems`/
  `TransactGetItems` (via `ClientCtx::cp_txn`) — see ADR 0018 §2 for the
  condition-evaluation layering, including the follow-up amendment that
  gave a write action's own `ConditionExpression` full **cross-node** OCC
  (apply-time `write_conditions`, not just same-node `rmw_lock`
  protection). `DeleteItem` writes a tombstone *value*.

  **`TransactGetItems` (`dynamo::quiescent_multi_get`) reads every key via
  `ClientCtx::cp_read_snapshot`, never plain `cp_read`** (ADR 0018 §2's
  newest amendment, torn-pair-fix stack PR2): a quiescent round's own
  correctness argument needs every key sampled at *the same instant*,
  which `cp_read`'s deliberately asymmetric intent resolution (a bounded
  blocking chase for a local intent, an immediate give-up for a foreign
  one — correct for plain `GetItem`, which this leaves untouched) breaks
  under a tight concurrent writer. `cp_read_snapshot` makes exactly one
  non-blocking attempt per key regardless of locality; any key that
  doesn't resolve reports `SnapshotRead::Unresolved` and the **whole
  round** is discarded, never partially compared. See the ADR amendment
  for the full incident and `docs/engineering-lessons.md` for a residual,
  unrelated write-side bug this investigation surfaced but did not fix.

  **DynamoDB-style TTL (ADR 0051).** `UpdateTimeToLive`/`DescribeTimeToLive`
  ride the same replicated-catalog shape as streams/indexes:
  `dynamo::update_time_to_live` proposes `MetaCommand::SetTableTtl` (`Some`
  to enable/change, `None` to disable) and commit-waits exactly like
  `enable_stream`/`disable_stream`; `dynamo::describe_time_to_live` is a
  pure `meta.table_ttl(table)` read, mirroring `describe_table`. Unlike a
  stream's minted `label`, `TtlSpec` has no identity — re-enabling with the
  same attribute is a catalog no-op and changing it in place needs no
  disable first (see `MetaCommand::SetTableTtl`'s own doc, `animus-control`)
  — so `update_time_to_live` only validates client-side that a **disable**
  call's `AttributeName` matches the *currently-enabled* one, and only when
  something is currently enabled (nothing to mismatch against otherwise).
  The actual deletion is a background loop, not this wire path — see
  `ttl_reaper.rs`'s own module-map entry above (quiescence contract,
  conditional delete, the reaper's `userIdentity` threading through
  `kind_write_item_at_leader`/`kind_writes_for_item`'s trailing
  `ttl_expired: bool`). `MetaCommand::SetTableTtl` is on the
  `is_relayable_command` allowlist beside `SetTableStream` — regression:
  `tests/schema_ddl_relay.rs`.

  **Resource tagging (roadmap W-06).** `TagResource`/`UntagResource`/
  `ListTagsOfResource` ride the same replicated-catalog shape (`dynamo::
  tag_resource`/`untag_resource` commit-wait `MetaCommand::TagResource`/
  `UntagResource` exactly like `update_time_to_live`; `list_tags_of_resource`
  is a pure `meta.table_tags(table)` read). **Gotcha, not obvious from the
  TTL precedent above**: the commit-wait convergence check is **per-key
  membership**, not whole-map equality — `TagResource`/`UntagResource`
  *merge* into `TableSchema::tags` rather than replacing it wholesale (unlike
  `TtlSpec`, which `update_time_to_live` can safely compare for exact
  equality since the whole `Option<Spec>` is what the command sets), so a
  whole-map equality check would spin past `SCHEMA_COMMIT_TIMEOUT` the
  moment a concurrent, unrelated tag mutation on the same table landed in
  between polls. See `docs/engineering-lessons.md`'s entry on this for the
  general form. `MetaCommand::TagResource`/`UntagResource` are on the
  `is_relayable_command` allowlist beside `SetTableTtl` — regression:
  `tests/dynamo_tags.rs`. `DescribeLimits`/`DescribeEndpoints` need no
  catalog at all: `dynamo::describe_limits` is a static read (four named
  constants); `dynamo::describe_endpoints` reads `ctx.admin.dynamo_addr` —
  the same field `admin.rs::config_view`'s `addrs.dynamo` already reports —
  for this node's own bound DynamoDB listen address.
  **`ExecuteStatement` (ADR 0071, W-07 PR 2 `SELECT`; PR 3 `INSERT`/
  `UPDATE`/`DELETE`)** — `dynamo::execute_statement` is a thin edge glue
  function, not a new execution path: it parses the PartiQL `Statement`
  (`animus_dynamo::partiql::parse_statement`, which has no catalog access
  and dispatches to one of the four per-kind parsers by leading keyword),
  resolves the target's key attribute **names** from `Metadata` (a
  `SELECT`'s: the base table's `TableSchema`, or the named index's
  `IndexDef.hash_attribute`/`sort_attribute` when `FROM "t"."index"` names
  one; an `INSERT`/`UPDATE`/`DELETE`'s: always the base table's own
  `TableSchema` — none of the three grammars carry an index `FROM`), and
  lowers onto the matching `Operation`. A `SELECT` lowers onto
  `Operation::Query`/`Operation::Scan` (`partiql::lower_select`) and
  dispatches to `run_query`/`run_scan` directly, unchanged from PR 2 — so
  it inherits every existing `Query`/`Scan` behavior (GSI/LSI dispatch,
  `ConsistentRead`'s ADR 0055 path selection, the leader-forwarding a
  non-hosting node needs) with zero new data-plane code. An `INSERT`/
  `UPDATE`/`DELETE` (PR 3) lowers onto a **real** `Operation::PutItem`/
  `UpdateItem`/`DeleteItem` (`partiql::lower_insert`/`lower_update`/
  `lower_delete`) and runs through `run_operation` itself — the exact
  dispatcher a client-built `PutItem`/`UpdateItem`/`DeleteItem` request
  already goes through, so conditions, LSI/GSI index maintenance, DynamoDB
  Streams change records, and per-table throttling (ADR 0065) are all
  inherited with zero new write-path code, and `run_operation`'s own
  `authz::authorize_op` call — keyed on the now-concrete, now-parsed
  operation, whose `classify` is `OpClass::Write` — is the real
  enforcement point for a mutation (`authz::classify`'s own
  `Operation::ExecuteStatement` row stays `OpClass::Read` unconditionally,
  since it can't see inside unparsed statement text; see that module's own
  doc comment on the row). `execute_statement` calls `run_operation` from
  inside one of `run_operation`'s own match arms — a genuine mutual async
  recursion, resolved with `Box::pin(run_operation(..)).await` at that one
  call site (the standard technique for a directly/mutually recursive
  `async fn`'s otherwise-infinite generated `Future` type; only one edge
  of the cycle needs boxing). Its own job beyond dispatch is small:
  `Operation::table()` returns `None` for `ExecuteStatement` (the table is
  only known once `Statement` is parsed, same as `BatchGetItem`/
  `BatchWriteItem`), so `reject_internal_table` runs once inside
  `execute_statement` itself instead of at `run_operation`'s shared
  pre-dispatch gate (a `SELECT`'s `authz::authorize` call is likewise
  explicit here, unchanged from PR 2; an `INSERT`/`UPDATE`/`DELETE`'s is
  automatic via `run_operation`, above); and reshaping each op's own
  response into `ExecuteStatement`'s own shape
  (`reshape_query_scan_response_to_execute_statement` for `Query`/`Scan` —
  `{Items, Count, ScannedCount, LastEvaluatedKey?}` → `{Items, NextToken?}`,
  `LastEvaluatedKey` becoming an opaque `partiql::encode_next_token`-minted
  `NextToken`, `Count`/`ScannedCount` dropped — no `ExecuteStatement`
  equivalent; `reshape_write_response_to_execute_statement` for `PutItem`/
  `UpdateItem`/`DeleteItem` — `{Attributes?, ConsumedCapacity?,
  ItemCollectionMetrics?}` → `{Items}`, `Attributes` becoming a
  single-element `Items` array when present, an **empty** one when absent,
  never omitted). **`INSERT`'s implicit `attribute_not_exists(pk)`
  condition failure maps to a new `WireError::duplicate_item`
  (`DuplicateItemException`)** — or is silently swallowed (empty `Items`,
  no error) when the statement carried `ON CONFLICT DO NOTHING`; every
  other `ConditionalCheckFailedException` (an `UPDATE`'s implicit
  `attribute_exists(pk)`, or a non-key `WHERE` term on `UPDATE`/`DELETE`
  evaluating false) surfaces unchanged. `ConsumedCapacity` is decoded/
  accepted but never populated for any statement kind, mirroring `Query`/
  `Scan`/`PutItem`/`UpdateItem`/`DeleteItem`'s own pre-existing gap (not a
  PartiQL-specific omission — see ADR 0071 §11).
  **`BatchExecuteStatement` (ADR 0071, W-07 PR 4)** — `dynamo::
  run_batch_execute_statement`/`execute_one_batch_statement` run 1..=25
  statements independently (no cross-statement atomicity, mirroring
  `BatchWriteItem`/`BatchGetItem`'s own per-request contract), **reusing
  `parse_statement`/the four `lower_*` functions with no new grammar**: an
  `INSERT`/`UPDATE`/`DELETE` statement calls `execute_statement` wholesale
  (the exact same lowering/`DuplicateItemException` mapping/`RETURNING`
  handling PR 3 built, dispatched through `run_operation`); a `SELECT` runs
  a **restricted** copy of `execute_statement`'s own `SELECT` arm that
  additionally requires `partiql::select_is_exact_key` — AWS limits a batch
  statement to a single-item operation, so a range/filter-bearing `SELECT`
  is a per-statement `ValidationError` entry, checked on the parsed AST
  *before* anything runs (never executes a forbidden `Scan` just to reject
  it after the fact). Never propagates an `Err` up to `run_operation`:
  every per-statement failure — parse error, denied/unknown table, a
  non-exact-key `SELECT`, a condition failure — becomes that statement's
  own `wire::BatchStatementResult` entry (`{TableName, Item}` on success,
  `{TableName?, Error: {Code, Message}}` on failure, `wire::
  WireError::batch_statement_error_code` mapping this crate's `__type`
  codes onto AWS's bare `BatchStatementErrorCodeEnum`, e.g.
  `ConditionalCheckFailedException` → `ConditionalCheckFailed`,
  `ValidationException` → `ValidationError`), never a whole-request
  failure — mirrored by `authz`: `classify`'s `BatchExecuteStatement` row
  stays `OpClass::Read` unconditionally (same "opaque statement text, no
  catalog here" reasoning as `ExecuteStatement`'s own row) and
  `authorize_op` is a no-op for it, joining `ExecuteStatement`'s
  table-unknown-until-parsed group; the real per-statement check — an
  explicit `authz::authorize` call for a `SELECT`, `run_operation`'s own
  `authorize_op` call for a lowered mutation — turns a denial into that
  statement's own `AccessDenied` entry rather than rejecting the whole
  batch, a **deliberate departure** from `BatchGetItem`/`BatchWriteItem`'s
  `authorize_each_table` whole-request rejection (justified by AWS's own
  real per-statement IAM authorization; see ADR 0071's "As-built: PR 4"
  amendment for the full account and the regression test naming). See that
  amendment for the complete response-shape table and error-code mapping.
- **`ExecuteTransaction` (ADR 0071, W-07 PR 5, closes the W-07 PartiQL
  train)** — `dynamo::execute_transaction` is, like `execute_statement`,
  edge glue rather than a new commit protocol: it parses every one of
  `TransactStatements` with the identical `partiql::parse_statement`
  `ExecuteStatement` uses (no new grammar), requires them to be **all**
  `SELECT` or **all** `INSERT`/`UPDATE`/`DELETE` (a mixed set is a
  `ValidationException` — AWS: a transaction is all-reads or all-writes),
  lowers each statement to one `TransactGet`
  (`partiql::lower_select_to_transact_get`) or one `TransactAction`
  (`partiql::lower_insert_to_transact_action`/`lower_update_to_transact_
  action`/`lower_delete_to_transact_action`), and hands the whole batch to
  the **exact same functions** a client-built `TransactGetItems`/
  `TransactWriteItems` request already goes through —
  `run_transact_get`/`run_transact`, unmodified. This is deliberate, not
  merely convenient: `run_transact`/`run_transact_get` already carry every
  guarantee this PR's own scope needed (whole-set `authz::
  authorize_each_table` before anything runs, `ClientRequestToken`
  idempotency including its ambiguous-outcome handling, per-action
  `CancellationReasons` correlated by index, duplicate-key-across-
  statements rejection), so `execute_transaction` needed to write none of
  it itself. Unlike a `SELECT`-shaped `ExecuteStatement`'s exact
  partition-key-or-scan flexibility, a `SELECT` **inside a transaction**
  must be an exact-key read — no named index, no `ORDER BY`, no non-key
  `WHERE` term — since `TransactGetItems` has no filter/index/order
  concept to lower onto at all; `lower_select_to_transact_get` reuses PR 3's
  `lower_exact_key_where` (the same exact-match rule `UPDATE`/`DELETE`
  already use), not `lower_select`'s partial-key-or-scan rule. A `RETURNING`
  clause or `ON CONFLICT DO NOTHING` on a transaction statement is rejected
  at lowering time, not honored or silently dropped — `TransactWriteItems`
  itself reports no item image on a successful action (only
  `ReturnValuesOnConditionCheckFailure`, and only on that action's own
  *cancellation*), and a per-statement conflict-swallow has no meaning once
  any statement's condition failure cancels the whole transaction anyway;
  see ADR 0071's "As-built: PR 5" amendment for the full reasoning on both.
  The wire-level `ReturnValuesOnConditionCheckFailure` field (real AWS
  `ParameterizedStatement` shape, distinct from the PartiQL `RETURNING`
  clause just rejected) **is** decoded and threaded through to each lowered
  `TransactAction`'s own `rvocf` field, so a transaction statement's
  condition failure can still echo an old image in `CancellationReasons`.
  `Operation::ExecuteTransaction::table()` is `None` (multi-table, joining
  `ExecuteStatement`'s "resolved inside its own handler" group) —
  `execute_transaction` resolves and `reject_internal_table`/`table_known`-
  checks every statement's table itself, before lowering anything, mirroring
  `execute_statement`'s own order. Response shape: an all-`SELECT`
  transaction returns `run_transact_get`'s own `{"Responses": [{"Item": ..}
  | {}, ..]}` unmodified (it already matches AWS's documented shape); a
  write transaction's `run_transact` call returns a bare `{}`
  (`TransactWriteItems`'s own success shape), reshaped into
  `wire::execute_transaction_write_response`'s `{"Responses": [{}, ..]}` —
  one empty entry per statement. `ConsumedCapacity` is decoded/accepted but
  never populated, the identical pre-existing gap `ExecuteStatement`/
  `Query`/`Scan` already have.
- **Admin / debug** (`admin.rs`, `RoleAddrs.admin`, ADR 0020) — read-only
  `GET` views + gated `POST` actions + data writes; grep `admin.rs`'s route
  table for the full endpoint inventory. Below the edge it only reads node
  state (aggregated live per request) or drives a gated action. **No
  auth — bind to a trusted interface.** The `animus admin` CLI consumes it.

  `POST /admin/data/dynamo` (`action_data_dynamo`) reaches **both**
  services on the DynamoDB listener — the item API and the Streams read
  API — by resolving `op` to a target and calling `dynamo::execute_routed`,
  the same prefix-fork function `dynamo::dispatch` itself uses; **never**
  call `dynamo::execute` from here directly, which skips that fork
  entirely (see `docs/engineering-lessons.md`'s "same-listener dispatch
  fork" entry for the bug this shortcut caused before the fix).

  `GET /admin/system-table?kind=&after=&limit=` browses the control
  plane's reserved system keyspace. **Load-bearing**: scans
  `animus_control::syskv::reserved_scan_bounds()`'s `[start, end)` via one
  `StorageEngine::scan` — **never** `StorageEngine::entries()`, which
  would scan the *whole* engine (every user table's data too, on a
  combined node sharing it with the CP data plane, ADR 0028); see the
  engineering-lessons entry before ever "simplifying" this to `entries()`.
- **Web console** (`dashboard.rs` + assets, ADR 0021) — a self-contained
  vanilla-JS SPA, a pure client of `/admin/*` JSON; tabs are role-gated
  client-side (a data-only node shows a dedicated **Node** view instead of
  the cluster-wide tabs). **Cluster health means "is the data at risk," not
  "is anything in transition"** (ADR 0021 §7): `tabletStatus`'s ladder
  (`quorum-lost` → `under-replicated` → `healthy` → `forming`) only
  degrades on an actual redundancy/quorum loss; a split-child or
  freshly-provisioned tablet forming its Raft group with every assigned
  replica's node alive renders as a neutral `forming` pill, escalating to
  degraded only if stuck past 60s. **A GSI's hidden `<base>$<index>` table
  has NO entry of its own in `status.schemas.tables`** — verified against a
  live cluster; it exists only as ordinary rows in `status.tablets[*].table`
  (and only once the drain lazily provisions its first tablet), so any
  dashboard code deriving "which tables exist" from the schema catalog
  naturally already excludes it, and code that needs to know about it must
  scan the tablet map instead (`splitHiddenTable`, `dashboard_core.js`,
  groups it under its base table in the Tablets/Overview views). The
  Streams tab's design (including its control-only role-gating, ADR 0021
  #10) is in `docs/streams-notes.md`.
- **OTel** (`otel.rs`, ADR 0027) — `init_tracing(instance_id)` from `main.rs`;
  `current_traceparent`/`set_parent_traceparent` carry W3C trace context across a
  forwarded hop (`cp_forward` injects, the receiver's `handle_client`
  re-parents), so a forwarded write is one joined trace when export is enabled.
- **`GET /metrics`** (ADR 0015) shares the DynamoDB listener; `ClientCtx::
  metrics_text` aggregates both role sinks (control + raftkv) live at request time.

## TLS (ADR 0064, S-01 commit 2)

Config-gated, default off — a node with no `tls` section anywhere behaves
byte-for-byte as before this ADR. See `crates/animus-env/CLAUDE.md`'s own
TLS entry for commit 1's `TlsConfig`/`TlsMaterial`/`MaybeTlsStream`
primitives (this section only covers what this crate adds on top) and the
ADR itself for the full design/rationale.

- **Per-port mode**: `internal` (raw Raft wire, commit 1) and `intra`
  (`ClientRequest` relay) are **mutual** TLS — every peer on those ports
  presents a cert the cluster's own CA signed, closing the membership-
  authentication gap ADR 0064 opens with. `client`/`dynamo`/`admin`/
  `console` are **server-only** — a caller verifies the node, the node
  neither requires nor verifies a caller cert (SigV4, ADR 0057, remains
  the caller-identity story on `dynamo`).
- **Config**: `RoleAddrs::tls: Option<config::TlsSection>` — **per-node**
  (mirrors `advertise_host`'s shape, not `dynamo_auth`'s cluster-wide one):
  each node presents its own cert, so there's no single cluster-wide field
  to hold it. `TlsSection{cert_path, key_path, ca_path: Option<PathBuf>}`
  mirrors `animus_env::TlsConfig` field-for-field and converts to it via
  `to_tls_config()` — kept as an independent type (not a re-export) purely
  so this crate's own config type doesn't have to assume `animus-env`'s
  `prod` feature just to round-trip through `serde_json` (`animusd` itself
  always enables that feature; see the type's own doc). `ClusterConfig::
  validate_tls` (called from `from_json`) enforces ADR 0064 Decision 3's
  all-or-none rule — every node's `tls` presence must agree across one
  config **file**; it cannot (and doesn't try to) check across separate
  processes' own `--tls-*` CLI flags — see the flag's own doc in "CLI
  reference" above for that documented gap and why the config-file route
  sidesteps it.
- **Bind time**: `Node::bind`/`bind_control`/`bind_data` each call
  `RoleAddrs::tls.map(TlsSection::to_tls_config)` once, hand it to
  `ProdEnv::bind_with_tls` for the internal port (mutual, commit 1's own
  mechanism), and separately call `TlsConfig::load()` for this node's own
  `TlsMaterial` covering every other listener — two loads of the same PEM
  files, a deliberate simplicity trade-off over threading a pre-loaded
  `TlsMaterial` into `ProdEnv::bind_with_tls` (which takes a `TlsConfig`,
  not a `TlsMaterial`, and changing that signature would touch commit 1's
  already-shipped API for a startup-time cost that doesn't matter). The
  resulting `TlsMaterial` is stored on `Bound{Node,ControlNode,DataNode}`
  and threaded into `spawn_common_tail`'s trailing `tls` parameter, which
  both stores it on the shared `ClientCtx` (`ClientCtx::tls`, cheap to
  clone onto every connection — its own doc has the full per-port
  breakdown of what each acceptor/the connector are for) and hands the
  right acceptor to each listener it spawns
  (`m.acceptor`/`m.server_acceptor` per the table above). The `dynamo`
  listener (spawned outside `spawn_common_tail`, since a control-only node
  has none) reads `ctx.tls.as_ref().map(|m| m.server_acceptor.clone())` at
  its own call site instead of taking a separate parameter.
- **One generic stream, not a fork**: `http.rs`'s helpers and every
  listener's `handle_conn`/`handle_connection` are generic over `S:
  AsyncRead + AsyncWrite + Unpin` (or, for `write_frame`/`read_frame`
  specifically, an anonymous `impl AsyncRead`/`impl AsyncWrite` **argument**
  rather than a named type parameter — seeing why matters: those two
  functions are called via explicit turbofish all over the pre-existing
  test suite (`read_frame::<ClientResponse>(..)`), and Rust does not infer
  an *unspecified trailing* explicit type parameter regardless of its
  position, so adding a second named parameter would have turned every one
  of those call sites into an arity error; an `impl Trait` argument sidesteps
  the whole problem since it never participates in turbofish at all).
  Each accept loop wraps a plain `TcpStream` in `MaybeTlsStream::Plain`
  when TLS is off, or runs it through the port's own acceptor when on; a
  failed handshake is logged at `warn` with the peer's address and the
  connection dropped — the loop keeps serving, mirroring `animus_env::
  prod::spawn_accept`'s contract at every one of this crate's own
  listeners.
- **Dialers**: `ClientCtx::tls`/`AnimusdRelayClient::tls` (the latter no
  longer zero-sized) carry `Option<TlsMaterial>`; `relay_request`/
  `relay_request_with_timeout` (the free functions every cross-node relay
  in this crate is built on — `ClientCtx::relay`, `forward_to_tablet_
  leader`, `propose_schema`'s broadcast, `AnimusdRelayClient::relay`) take
  it as an explicit parameter and dial through `TlsMaterial::connector`
  (always mutual — every relay this crate makes targets the `intra` port,
  never `client`), deriving the `ServerName` from the dialed address via
  `animus_env::tls::server_name_for` (now `pub`, widened by this commit
  specifically for this reuse). `remote_metadata_watch_loop` (a data-only
  node's `WatchMetadata`/`Status` long-poll, which drives its own round
  trips outside `RemoteControlClient::metadata_fresh`) reaches the
  identical relay path via a new `RemoteControlClient::relay()` accessor
  (`animus-node`) instead of re-dialing by hand — the one place this
  commit widened `animus-node`'s own surface.
- **What stays plain**: `cluster_bench` — a deliberate scope cut (see the
  ADR's own testing-expectation note), not an oversight.
- **Fixture + regression**: `tests/support/mod.rs::tls_pki`/
  `bring_up_deadline_tls` (a small independent copy of `animus-env`'s own
  `#[cfg(test)]`-private PKI helper — see that function's own doc for why
  it isn't reused directly across the crate boundary) and
  `tests/tls_e2e.rs` (a real 3-node combined cluster with TLS on every
  port: `CreateTable`/`PutItem`/`GetItem` across different nodes over
  server-only TLS on the dynamo port — `GetItem` deliberately uses
  `ConsistentRead: true` so the assertion isn't racing ADR 0055's
  eventually-consistent default against cross-replica propagation lag,
  independent of anything TLS-related — admin/console `GET` over TLS, a
  plain-TCP dial refused while the port keeps serving genuine TLS clients
  afterward, a different-CA client refused on the `intra` port (asserted
  by attempting a write/read after the handshake, not by asserting
  `connect()` itself errors — TLS 1.3's client-side handshake future can
  resolve `Ok` having only *sent* its own `Finished` flight, before ever
  reading back the server's verdict on the client cert it just presented;
  the rejection only surfaces on the next real I/O, the same reasoning
  `animus_env::prod::tests::tls_peer_from_different_ca_is_refused` uses
  one layer down), and the mixed-config `validate_tls` error.

## Gotchas

- **`provision_tablet` returning does not mean this node hosts the group (issue #298 fixture flake)** — it returns once the tablet is in control-plane `Metadata`; hosting is an async `tablet_host_reconciler_loop` tick. A `ProdEnv` fixture's `node.edge.local_cp(tablet).expect(..)` right after it must be a bounded poll (`local_cp` until `Some`, then `is_leader`, in one `timeout`), as `provision_and_await_leader` does. See `docs/lessons/testing/2026-09-30-provision-tablet-returning-is-not-this-node-hosts-the-group.md`.
- **Every listener accept loop must survive a single transient `accept()`
  error (issue #592, fixed 2026-09-16)** — `serve_requests` (`lib.rs`, the
  client/intra ports), `dynamo::serve`, `admin::serve`, and
  `console::serve` each used to `return` on any `Err` from
  `listener.accept()`, permanently killing that listener (closing the
  port) on the very first transient `EMFILE`/`ECONNABORTED`/similar —
  despite each one's own doc comment claiming to mirror
  `animus_env::prod::spawn_accept`'s established "log + back off + keep
  accepting" contract, which none of the four actually implemented for a
  listener-level `accept()` error (only for a per-connection TLS-handshake
  failure). This is what produced `index_backfill.rs`'s own
  `connect: Connection refused` panic against an address that had bound
  and served correctly moments earlier — a split's burst of new per-tablet
  engines/Raft groups is exactly the kind of transient fd pressure that
  can tip one `accept()` into a momentary error. All four loops now retry
  with `ACCEPT_ERROR_BACKOFF` instead of returning. See
  `docs/lessons/general/2026-09-16-an-accept-loop-must-outlive-a-single-
  transient-accept-error.md` for the full investigation (including why the
  CI log showed no diagnostic trace — this crate's test binaries install
  no `tracing_subscriber`, so the very `"accept failed"` warning that would
  have named the cause is unconditionally silent there). When adding a
  fifth listener to this crate, copy the retry shape, not the pre-fix
  `return`.
- **The DynamoDB Streams segment store + sealer knobs are wired via the
  `_with_orphan_sweep_after`-style layered-wrapper convention** (ADR
  0042/0043): `main.rs`'s `--stream-seal-bytes B`/
  `--stream-seal-age SECS`/`--segment-store dir:PATH`/`--stream-retention
  SECS` flags (`--config/--node` and `--cluster N` only, so far — the
  split-deployment and data-only CLI paths are a named follow-up) select
  the `_streams`-suffixed entry-point variants; every non-`_streams` call
  site defaults internally to `StreamSealKnobs::default()` (4 MiB / 4h) /
  `SegmentStoreConfig::default()` (`Cluster`) / `DEFAULT_STREAM_RETENTION`
  (24h). Full per-parameter/per-call-site detail: `docs/streams-notes.md`.
- **The on-demand backup subsystem's own store handle is wired the
  identical way, as a deliberately parallel (not shared) second knob** (ADR
  0059 §1, Train 1 PR②): `main.rs`'s `--backup-store cluster|fs:PATH` flag
  (same `--config/--node`-and-`--cluster N`-only scope as `--segment-store`,
  parsed by `parse_backup_store`) selects `BackupStoreConfig` — a distinct
  enum from `SegmentStoreConfig`, not a second value of the same type, kept
  separate because the ADR documents the two knobs' durability tradeoffs
  independently even though the shapes are identical today (`Cluster` |
  `Fs(PathBuf)`). `build_backup_store` mirrors `build_segment_store` exactly
  (same `ClusterSegmentStore<ProdEnv, FsSegmentStore>`/`FsSegmentStore`
  backends — this crate has no `SimEnv` dependency at all, so unlike
  `animus-cp-data`'s own sim corpus neither store handle ever constructs a
  `SimSegmentStore` here) but roots the cluster variant's local building
  block at `dir.join("backups")` instead of `dir.join("segments")` — kept
  physically separate from the streams store's own local directory even
  though the two stores' object namespaces
  (`animus_cp_data::backup::backup_manifest_object_id`/
  `backup_data_object_id` vs. `animus_cp_data::segment::segment_id`) are
  already disjoint, the same belt-and-suspenders posture the ADR itself
  takes for the namespace split. `BackupStoreHandle` (`ClientCtx::
  backup_store`, alongside `ClientCtx::segment_store` — **W-10 moved both
  off `DataRole` onto `ClientCtx` itself**, provisioned on every node
  shape) is threaded through combined (`BoundNode::start_with_growth`),
  data-only (`BoundDataNode::start_data_with_growth`), **and now
  control-only** (`BoundControlNode::start_control_with`, W-10, ADR 0043
  §A9's control-only-leader gap — closed) node assembly. **Consumed since Train 1
  PR③** (`#[allow(dead_code)]` removed from `BackupStoreHandle`/its impl/
  `DataRole::backup_store`, PR② → PR③'s own promised follow-up): the
  capture driver (`backup_capture.rs`) `put`s chunked data objects and the
  completion aggregator (`backup_completion.rs`) `put`s the manifest
  object — see both modules' own entries below. **`list_local`/`delete_local`
  consumed since Train 1 PR④** by the backup janitor's own local-only
  reclaim sweep (`backup_janitor.rs`'s own entry below has the full
  design/residual). **`get_any` (Train 2's own addition, not `get`) is the
  restore driver's own read primitive** — `get`'s explicit-`replicas`
  contract needs a recorded replica list no backup object carries (the same
  residual `backup_janitor.rs`'s doc names for `delete`), so `get_any` goes
  through the trait's own best-effort `SegmentStore::get(id)` instead
  (local copy first, then every one of the store's *current* placement
  candidates) — sound because a backup's own data objects are immutable and
  `Available`-gated, so "ask any node" always finds an already-committed
  answer. `get`/`delete` (the explicit-`replicas` pair) stay individually
  `#[allow(dead_code)]`-marked — neither gained a caller in Train 2 either
  (`delete`, unlike the janitor's own `delete_local`, still has no recorded
  `replicas` list to call it with; restore never deletes anything).
  `data --config`/`--cluster-control`+`--cluster-data` still default to
  `BackupStoreConfig::Cluster` internally — no CLI flag reaches either, the
  identical documented gap `--segment-store` has on those same entry points
  (`data --config` has no `cluster_settings`-shaped route to either store;
  `--cluster-control`/`--cluster-data`'s `start_split_cluster_with_growth`
  hardcodes the default for every data-role node it stands up). **`animusd
  control` (W-10) and, since issue #676, `join`/`data --seed` are the
  exceptions**: `--segment-store`/`--backup-store` now thread through all
  three exactly as they do through `--config`/`--node` and `--cluster N`
  (`main.rs`'s `run_control` → `run_node_control_with_stores`; `run_join`/
  `run_data_join` → `run_node_join_with_settings`/`run_node_data_join_
  with_settings`).
- **Both stores gained a real S3 backend (S-04 PR 2, ADR 0059's 2026-09-06
  amendment)** — `SegmentStoreConfig`/`BackupStoreConfig` each gained an
  `S3(S3StoreConfig)` variant (`lib.rs`), selected by `--segment-store`/
  `--backup-store s3://bucket[/prefix]?endpoint=scheme://host[:port]
  &region=region[&path_style=true][&insecure_http=true]`
  (`main.rs`'s `parse_s3_uri`, shared verbatim by `parse_segment_store`/
  `parse_backup_store`). `SegmentStoreHandle`/`BackupStoreHandle`'s own new
  `S3` variant holds `Arc<dyn animus_env::SegmentStore>` — a trait object,
  not the concrete `animus_env::S3SegmentStore<animus_s3::prod::
  HyperRustlsTransport>` production actually constructs (`s3_segment_store`,
  `lib.rs`) — specifically so an in-crate test (`s3_store_handle_tests`,
  below) can build the identical variant over `animus_s3::fake::FakeS3`
  with no change to either enum's shape; every other variant (`Cluster`/
  `Fs`) is handled identically for `S3` in every method (no per-node
  replica concept — "ask any node," the same signal `Fs` already sends).
  `build_segment_store`/`build_backup_store` became fallible
  (`std::io::Result<..>`, `?`-propagated at their 3 call sites in `lib.rs`)
  purely for the `S3` arm's own `HyperRustlsTransport::new()`/
  `new_allow_insecure_http()` construction, which can fail only if a
  *different* rustls crypto provider is already installed process-wide
  (never actually possible in this process — nothing else in `animusd`
  installs one — but propagated rather than `.expect()`ed, per this repo's
  no-panic-on-a-remote-possibility discipline). **Both functions also
  became `async` in ADR 0069 S-03 PR 2** — the `Fs`/`S3` arms' loud-refusal
  marker check (`animus_env::verify_or_init_segment_store_marker`/
  `EncryptedSegmentStore::open`) does real I/O, so this is now the
  *expected*, not just the theoretical, way either function returns
  `Err`: a key/store mismatch on `Fs`/`S3` refuses at node startup, before
  any listener binds. `Cluster` is still infallible (and, since PR 2,
  still the one variant `--encryption-key` never touches at all — see
  that ADR's PR 2 amendment for why).

  **Credentials are deliberately NOT a `ClusterConfig` field** — see this
  file's own `config.rs` entry above for why a new field there means a
  compiler-enumerated ~55-60-call-site `error[E0063]` fan-out across every
  `ClusterConfig { .. }` literal in `src/`+`tests/`; a feature whose own ADR
  already specifies "static, file/env-sourced, no cluster-wide semantics"
  credentials had no reason to pay that cost. Instead: `--s3-credentials
  PATH` (a standalone JSON file, `main.rs::S3CredentialsFile` —
  `{"access_key_id": "...", "secret_access_key_file": "..."}` or
  `{"access_key_id": "...", "secret_access_key_env": "VAR"}`, exactly one
  of the two secret sources, mirroring ADR 0064's `tls` section's own
  cert/key-**path** precedent rather than `dynamo_auth`'s in-`ClusterConfig`
  static-map one), falling back to the `ANIMUS_S3_ACCESS_KEY_ID`/
  `ANIMUS_S3_SECRET_ACCESS_KEY` environment variables
  (`main.rs::resolve_s3_credentials`) when the flag is omitted. Resolved
  **once** per process (`run`/`run_control`, before either
  `parse_segment_store`/`parse_backup_store` call) and passed to both —
  an `s3://` store with no credential resolvable anywhere is a startup
  error naming both sourcing options, never a panic; a process with
  neither store set to `s3://` never even attempts resolution's own
  fs/env reads to fail on. `--s3-credentials`/`--allow-insecure-s3` (next
  paragraph) reach `run` (`--config`/`--node` and `--cluster N`),
  `run_control`, and — since issue #676 — `run_join`/`data --seed`'s own
  `run_data` dispatch too, the identical set `--segment-store`/
  `--backup-store` themselves now reach; not `data --config`/
  `--cluster-control`+`--cluster-data`, the identical documented gap those
  two flags still have on those entry points.

  **The insecure-HTTP gate is enforced entirely inside `parse_s3_uri`,
  at parse time**: `endpoint`'s own `http://`/`https://` prefix must agree
  with the URI's `insecure_http` query key (an `http://` endpoint always
  needs `insecure_http=true` and vice versa — this never infers a TLS
  decision from the scheme string alone, so a copy-pasted `http://` can't
  silently downgrade a production config), and `insecure_http=true` against
  a non-loopback host (`is_loopback_host` — a conservative literal
  `localhost`/`127.0.0.0/8`/`::1` match, never a DNS resolution) is refused
  unless `--allow-insecure-s3` is also given. `path_style` (S-08 M1):
  omitted/`true` = path-style (unchanged default), `false` = virtual-hosted
  (`bucket.endpoint/key`) — `parse_s3_uri` runs
  `animus_s3::client::validate_virtual_hosted` (DNS endpoint, not an IP;
  DNS-compatible bucket) at parse time, `S3StoreConfig::virtual_hosted`
  carries the choice to `s3_segment_store`, which builds the client with
  `with_addressing`. Any other value is an error. The export store
  (`ExportS3Config`) stays path-style (`virtual_hosted: false`; its bucket
  is per request).

  **Non-static credentials (S-08 M1).** `S3CredentialsFile` gained
  additive, `#[serde(default)]` fields: `source` (`static` default | `env`
  | `web_identity` | `container` | `imds`), `session_token` (static only),
  `role_arn`/`web_identity_token_file` (fall back to `AWS_ROLE_ARN`/
  `AWS_WEB_IDENTITY_TOKEN_FILE`), `session_name` (default `animusd`),
  `sts_endpoint` (default `https://sts.<store region>.amazonaws.com`). An
  S-04-era file and the `ANIMUS_S3_*` env fallback resolve exactly as
  before (`S3CredentialSource::Static`). `resolve_s3_credentials` now
  returns `Option<animusd::S3CredentialSource>`; `S3StoreConfig`/
  `ExportS3Config` carry `credential_source` (+ `virtual_hosted`) instead of
  a bare `Credentials`. `lib.rs::s3_credential_provider` builds the
  `CredentialProvider` (non-static ones wrapped in `CachingProvider`;
  STS/container/IMDS each get their own `HyperRustlsTransport` — TLS for
  `https://`, plain for `http://` link-local endpoints) and
  `s3_segment_store` assembles `S3Client::with_provider` →
  `S3SegmentStore::from_client`. `StoreView`/admin never render the
  credential source (tests: `s3_view_never_exposes_a_non_static_credential_source`,
  `s3_config_debug_redacts_static_and_session_secrets`); tokens are never
  logged (provider errors carry codes/status only). Tests:
  `main.rs` `s3_credentials_file_*`/`segment_store_s3_*virtual_hosted*`,
  `lib.rs` `s3_credential_wiring_tests`; the provider mechanics are covered
  in `animus-s3`'s `tests/it/credentials.rs` over fake STS/IMDS.

  **Admin surface**: `GET /admin/segment-store`/`GET /admin/backup-store`
  render `"kind": "s3"` with a `location` of `s3://bucket[/prefix]@host`
  (host only — no query string, no credentials, ever) through the
  pre-existing `StoreView`/`redact_store_location` machinery — the `S3` arm
  of `StoreView`'s two `From` impls (`s3_store_location`/`s3_endpoint_host`,
  `lib.rs`) is the only admin-side code this needed, since both routes
  already project every store kind through that one type.

  **Testing**: `main.rs`'s own `tests` module gained the URI-shape/
  credential/insecure-http-gate matrix (accepted-well-formed, missing
  endpoint/bucket/credentials, http-without-insecure_http, insecure_http
  against loopback vs. non-loopback with/without `--allow-insecure-s3`,
  `path_style=false`, an unknown query key, and `S3CredentialsFile`'s own
  file/env resolution) directly on `parse_segment_store`/`parse_backup_store`/
  `resolve_s3_credentials`. `lib.rs`'s own `s3_store_view_tests` (in-crate,
  needs no private access — could have lived in `tests/` but sits beside
  `redact_store_location_tests` for locality) asserts the admin-surface
  rendering never leaks the credential, string-searching the rendered
  location the same way `admin_config_reports_auth_state_and_never_
  serves_the_secret` does. **`lib.rs`'s own `s3_store_handle_tests`
  is this PR's end-to-end proof, deliberately scoped smaller than a live-
  node e2e** — it needs `BackupStoreHandle`/`SegmentStoreHandle`'s
  `pub(crate)` visibility (no external `tests/*.rs` file can reach them,
  the identical reason `simenv_client_ctx_tests` lives here too), and
  builds a real `BackupStoreHandle::S3`/`SegmentStoreHandle::S3` directly
  over `animus_s3::fake::FakeS3` (no real sockets, `animus-s3`'s `fake`
  feature — this crate's own `[dev-dependencies]` entry), then drives the
  exact `put`/`put_sealed`/`list_local`/`get_local`/`get_any`/`delete_local`
  methods `backup_capture.rs`/`backup_janitor.rs`/`admin.rs` call in
  production. **What this deliberately does NOT do**: stand up a full
  running `Node` with an injected transport and drive `CreateBackup`/
  `DeleteBackup` over the real DynamoDB wire — that would need either
  widening `BackupStoreHandle`'s visibility to `pub` (a public-API change
  this PR didn't need) or a second, parallel node-construction entry point
  accepting a pre-built handle instead of a `BackupStoreConfig` (a
  materially larger change to `spawn_common_tail`'s own call chain); a
  live-node fake-transport e2e is a reasonable follow-up, not required for
  this PR's own correctness claim, which rests on the handle-level proof
  above being the identical code path the wire-level operations call
  through. See `crates/animus-env/CLAUDE.md`'s own `S3SegmentStore` entry
  for the store's own object-layout/write-once/retry design and
  `docs/adr/0059-backup-restore.md`'s "As-built: PR 2" amendment for the
  full account.
- **`backup_capture.rs`** (ADR 0059 §4/§5/§6, Train 1 PR③) — the on-demand
  backup **capture driver**: a per-tablet, leader-side, event-driven loop
  (`backup_capture_loop`, the same "run everywhere, self-gate per tablet on
  `group.is_leader()`" shape as the GSI drain/TTL reaper) that sweeps a
  `Creating` backup's `KIND_BASE`/`KIND_LSI`/`KIND_FOOTPRINT` rows into
  chunked backup-store objects (`animus_cp_data::backup::
  backup_data_object_id`/`encode_data_chunk`) via `animus_cp_data::
  RaftKvNode::local_scan_kind_snapshot`, then reports completion through
  `MetaCommand::RecordBackupTabletComplete` (on the `is_relayable_command`
  allowlist — a tablet's own leader need not be, and on a split deployment
  may not even be control-connected to, the control-plane leader).
  **Targeting is real production code, not reimplemented here**:
  `animus_control::Metadata::backup_capture_target` (directly pinned, or a
  live `split_lineage` descendant of a retired pinned tablet, ADR 0059 §6)
  is the one predicate this driver, the completion aggregator, and the
  `ANIMUS_BACKUP_SEEDS` corpus all share. The module's own doc has the full
  object-identity write-once argument (a durable `CaptureCursor`
  — `KIND_CURSOR` row, tag `format!("backup:{backup_id}")`, registered in
  `animus_cp_data::cursor::classify_tag` as
  `SplitPolicy::RestartFromScratch` — pins `cut_version` **once**, at a
  tablet's first tick for a given backup, and never re-derives it, which is
  what keeps a retried chunk's content byte-identical across a leader
  change) and the deliberately minimal quiescence posture (wakes only
  immediately before a tick that actually proposes something, mirroring
  `ttl_reaper.rs`'s "read for free, wake only to write" discipline — never
  a standing veto like the split-build driver's). Spawned on combined and
  data-only nodes only (a control-only node hosts no CP-data tablet).
- **`backup_completion.rs`'s loop body moved to `animus_node::
  backup_completion`** (ADR 0061 rung C2) — this module is now a thin
  wrapper (`ctx.env.clone()` + a call into the moved, `E: Env`-generic
  loop; `ClientCtx` implements the two capability traits it needs,
  `client_ctx_host.rs`). Design unchanged from the paragraph below, which
  now describes the moved code — see `animus-node/CLAUDE.md`'s own rung C2
  entry for the trait shapes.
- **`backup_completion.rs`** (ADR 0059 §3/§4, Train 1 PR③) — the on-demand
  backup **completion aggregator**: a control-plane-**leader**-only
  background loop (`backup_completion_loop`), the identical self-gating
  shape as `index_backfill.rs`/`segment_janitor.rs`. For every `Creating`
  backup: once `Metadata::backup_ready_to_complete` (§6-aware — every
  pinned tablet's own current live capture frontier has reported) answers
  true, assembles the manifest object from `Metadata::
  backup_manifest_tablet_progress` (never a blanket scan of every
  `backup_tablet_progress` row — that accessor's own doc, and
  `docs/engineering-lessons.md`'s entry on it, explain why a
  split-superseded stale report must never double-count into the
  manifest), `put`s it **before** proposing `MetaCommand::CompleteBackup`
  (durable-before-visible, ADR 0059 §4) — or, past a driver-local
  `STUCK_CREATING_TIMEOUT` (10 minutes, no CLI knob yet) with zero observed
  report-count growth, proposes `MetaCommand::FailBackup`. **The
  control-only-leader scope gap `segment_janitor.rs` used to document is
  closed (W-10)**: failing always needed only `Metadata` (a control-only
  leader could always do it); completing needs a `BackupStoreHandle` to
  durably `put` the manifest, which every node shape now provisions
  (`ClientCtx::backup_store`, never gated on data role) — spawned on
  combined and control-only nodes (never data-only, which never becomes
  control leader at all).
- **`backup_janitor.rs`'s loop body moved to `animus_node::backup_janitor`**
  (ADR 0061 rung C2) — this module is now a thin wrapper, same shape as
  `backup_completion.rs`'s own move above. The regression tests that used
  to live in this file's own `#[cfg(test)] mod tests` (a hand-rolled
  `FsSegmentStore` + `reclaim_one` helper) moved with the logic, now
  `animus_node::backup_janitor::tests` against a synthetic
  `BackupObjectStore` and a real single-voter `RaftNode<SimEnv>` — see
  that crate's own doc.
- **`backup_janitor.rs`** (ADR 0059 §3, Train 1 PR④) — the on-demand
  backup **janitor**: a control-plane-**leader**-only background loop
  (`backup_janitor_loop`), the identical self-gating shape as
  `segment_janitor.rs`/`backup_completion.rs`. For every `Expired` (a wire
  `DeleteBackup` call's own mark, `dynamo::delete_backup` → `MetaCommand::
  MarkBackupDeleted`) or `Failed` (the completion aggregator's own stuck-
  timeout) row: reclaims objects, then finalizes with the pre-existing,
  unmodified `MetaCommand::DeleteBackup` (row-plus-progress removal, PR①).
  **Reclaim is local-only** — a deliberate Train 1 simplification, unlike
  the segment janitor's own cataloged-`replicas` reclaim: no backup object
  carries a recorded replica list (`backup_capture.rs`/`backup_
  completion.rs` both discard `BackupStoreHandle::put`'s own returned
  replica set) and a tablet's completion record carries no chunk count
  either, so there is no way to enumerate a backup's own object ids without
  asking the store — `SegmentStore::list()`, scoped to `backup/{backup_id}/`
  on this node's own local directory (`BackupStoreHandle::list_local`/
  `delete_local`, no longer `#[allow(dead_code)]` as of this PR), exactly
  the tool ADR 0059 §3 licenses for this. **Named residual**: on a cluster
  larger than `ClusterSegmentStore::DEFAULT_K` (3) a leader that never holds
  a copy of a given backup's objects finalizes (removes the row) on its very
  first tick, before a node that does hold a copy ever sweeps its own —
  those copies become permanent, uncataloged orphans. See the module's own
  doc, the ADR's 2026-08-27 as-built amendment, and `docs/engineering-
  lessons.md` for the full note. **The control-only-leader scope gap
  `segment_janitor.rs`/`backup_completion.rs` used to document is closed
  (W-10)**: object reclaim needs a `BackupStoreHandle`, which every node
  shape now provisions (`ClientCtx::backup_store`) — spawned on combined
  and control-only nodes, never data-only. **Publishes its own progress
  (roadmap U-07)**: the loop's own `animus_node::backup_janitor::
  JanitorProgress` (phase — `Idle`/`Reclaiming`/`RemovingRow` — plus
  `last_tick_at_ms`, cumulative `backups_seen`/`objects_reclaimed`,
  `last_error`, and the backup id currently being worked) is published at
  each phase transition through a new capability trait,
  `animus_node::host::BackupJanitorProgressHost`, into
  `ClientCtx::backup_janitor_progress: Arc<std::sync::Mutex<
  JanitorProgress>>` (`client_ctx_host.rs`'s impl is the usual thin,
  logic-free delegation — a short lock/mutate/drop, never held across an
  `.await`, mirroring `metrics_history`'s own precedent). `GET
  /admin/backup-store` (`admin.rs::backup_store_view`) reads it back out
  alongside this node's own store config (redacted via the new
  `redact_store_location` helper, `lib.rs`) and a bounded live
  `list_local` scan for object count/bytes (`BackupStoreHandle::
  get_local`, a new local-only sibling of `list_local`/`delete_local`,
  capped at 200 objects with `"truncated"` past the cap) — see ADR 0020's
  and ADR 0059's matching 2026-09-06 as-built notes for the full route
  design. A non-leader's own progress simply stays `Idle` forever, since
  the loop only ever advances it while `control_leader()` answers `Some`
  — an honest answer, not a gap. Regression:
  `tests/admin_endpoint.rs::
  admin_backup_store_reports_reclaim_progress_and_leader_state`,
  `tests/dashboard_endpoint.rs::dashboard_u07_backup_store_card`, and
  `animus_node::backup_janitor::tests`' own progress assertions.
- **`backup_restore.rs`** (ADR 0059 §7, Train 2; §10, Train 3 PR②) — the **restore driver**:
  a per-tablet, leader-side, event-driven loop (`backup_restore_loop`, the
  identical "run everywhere, self-gate per tablet on `group.is_leader()`"
  shape as `backup_capture.rs`/the GSI drain/TTL reaper) that seeds a
  `Seeding` restore's single destination tablet from its backup's data
  objects, then activates it. **Deliberately no durable per-tablet cursor**
  (unlike `backup_capture.rs`'s own `CaptureCursor`) — each tick's own
  `restore_tick` call sweeps the WHOLE manifest from its first chunk, safe
  because `KvCommand::SeedBatch`'s merge-at-carried-version is idempotent
  regardless of how many times a chunk repeats; a crash/leader-change
  simply restarts the full sweep from scratch on whatever engine state a
  new leader already has. **Every captured value is re-wrapped via
  `animus_cp_data::backup::encode_restored_value`** before merging — a real
  bug found by this train's own first end-to-end test (a `SeedBatch` merge
  of a capture's already-resolved, envelope-less value corrupts the engine
  from a later read's point of view; see that function's own doc and
  `docs/engineering-lessons.md` for the full incident). Bounded liveness:
  a driver-local (non-durable) per-restore progress clock
  (`RESTORE_STUCK_TIMEOUT`, 10 minutes) proposes `MetaCommand::FailRestore`
  once a `Seeding` restore goes that long with no observed forward
  progress — embedded directly in this per-tablet driver rather than a
  separate control-plane-leader aggregator (unlike `backup_completion.rs`),
  since a restore has exactly one destination tablet, so its own leader is
  already the sole authority on its progress. Once every chunk is seeded,
  `complete_restore` proposes `MetaCommand::CompleteRestore` and then — in
  the same step, not before — declares every one of `RestoreRow::gsi_defs`
  via `MetaCommand::CreateTableIndex` (ADR 0059 §8): see
  `animus-control/CLAUDE.md`'s restore-catalog entry for why this ordering
  is load-bearing, not incidental. Spawned on combined and data-only nodes
  only (mirrors `backup_capture.rs`'s own scope — a control-only node hosts
  no CP-data tablet).

  **The chunk sweep is bounded by a recorded expected count, not "no
  object" (issue #856, fixed 2026-09-14)** — `restore_tick`'s per-tablet
  loop used to treat `Ok(None)` from the backup store as the *sole*
  end-of-sequence signal, which is genuinely ambiguous the moment anything
  else can delete a chunk out from under an in-flight restore:
  `DeleteBackup` racing this driver, with the two-phase janitor then
  reclaiming objects in whatever order its own unsorted `list` returns
  them (chunk ids aren't zero-padded, so even a sorted listing isn't
  numeric order), could delete an early chunk while later ones stayed
  physically present — the old sweep read the still-there later chunks
  first, hit the hole, and silently treated it as "done," completing the
  restore with every row from the deleted chunk onward missing. Fixed by
  bounding each tablet's own sweep to `entry.progress.chunk_count`
  (`animus_control::BackupTabletProgress`, ADR 0059 §2 — the capture
  driver's own `CaptureCursor::next_chunk` at completion, so valid chunk
  indices are exactly `0..chunk_count`): a miss strictly before that
  recorded bound is now an unambiguous hole, proposing `MetaCommand::
  FailRestore` (`RestoreTickOutcome::Failed`, a new variant) rather than
  ever returning `Completed`. See `docs/engineering-lessons.md`'s matching
  entry for the general "end-of-sequence needs a positive recorded signal,
  never inferred from absence, whenever the sequence's own items can be
  deleted out of band" lesson, and the ADR's own 2026-09-14 amendment
  (correcting its prior "never a correctness violation" wording) for the
  full account. **`DeleteBackup` itself now refuses while a restore is in
  flight, closing issue #856's own second half in a stacked follow-up
  PR** — see `dynamo.rs`'s own `delete_backup` entry below for the
  client-side `BackupInUseException` check and
  `animus-control/CLAUDE.md`'s restore-catalog entry for the apply-time
  seatbelt (`Metadata::backup_referenced_by_a_live_restore`) this short-
  read guard now works alongside, rather than as the sole line of
  defense.

  **PITR replay (Train 3 PR②) is one more phase of this same
  `restore_tick`, not a parallel driver** — a `Seeding` restore whose
  `RestoreRow.pitr` carries a `PitrRestorePlan` runs `replay_pitr_segments`
  after the ordinary base-manifest chunk sweep above: for each of the
  plan's own (already-resolved, epoch-ordered) `PitrReplaySegmentRef`s, it
  fetches + decodes the segment (`animus_cp_data::segment::
  decode_and_slice`), decodes every `ChangeRecord`, skips
  `consumer_hidden()` ones (markers/seeded/staged records — never real
  content), and re-derives `KIND_BASE`/`KIND_LSI` writes via
  `dynamo::kind_writes_for_item` — the same pure function a live write's
  own leader-side evaluation already uses, so PITR replay needs no second
  implementation of LSI derivation. `KIND_CHANGE`/`KIND_FOOTPRINT` are
  never replayed (a footprint is rebuilt fresh by the post-activation GSI
  backfill regardless of how base content arrived). Every derived value
  goes through the identical `encode_restored_value` re-wrap the base-chunk
  sweep already uses — confirmed load-bearing here too by this PR's own
  first end-to-end run, exactly as Train 2's own as-built note had
  predicted. Everything downstream (`complete_restore`'s activation +
  GSI-declare sequence) is unmodified: a PITR restore looks identical to an
  on-demand one from that point on.
- **`dynamo.rs`'s `restore_table_from_backup` (ADR 0059 §7, Train 2)** —
  `RestoreTableFromBackup`'s wire handler: validates the backup
  (`BackupNotFoundException`/`BackupInUseException`, `visible_backup`'s own
  "`Expired`/`Failed` read as not-found" convention) and the target name
  (reserved-namespace check; `ResourceInUseException` — the identical code
  `create_table`'s own duplicate-name check uses — if it already exists),
  proposes `CreateTableSchema` (the manifest's schema stripped of
  `indexes`/`stream`/`ttl` — TTL/streams are deliberately never
  re-enabled) then `CreateTableIndex` for every LSI the manifest recorded
  (LSIs are always `Active`, colocated physical data this restore is about
  to seed — no backfill involved), resolves the restore's own GSI plan
  (`GlobalSecondaryIndexOverride` or the manifest's own GSIs, forced
  `Creating`) without yet declaring it, then proposes `MetaCommand::
  BeginRestore` and returns **immediately** — unlike `create_table`'s own
  blocking `await_table_serveable` wait, this is asynchronous by design
  (the restore driver above does the seeding/activation/GSI-declare in the
  background). `dynamo::table_status` derives `DescribeTable`'s
  `TableStatus` purely from whether every one of a table's *current*
  tablets is `Active` (`CREATING` while any is `Building`) — no new
  persisted state, the identical "derive from live state" discipline an
  `IndexStatus`/`BackupStatus` already follow. **A deliberate, named AWS
  deviation**: the restore response (and any `DescribeTable` before
  completion) shows no GSIs at all, not even `CREATING` — they only appear
  once the base table activates and `CreateTableIndex` actually declares
  them (see the ADR's Train 2 amendment for the full reasoning and the
  wire-layer-only follow-up that would close this gap).
- **`dynamo.rs`'s `restore_table_to_point_in_time` (ADR 0059 §10, Train 3
  PR②)** — `RestoreTableToPointInTime`'s wire handler, sharing
  `provision_restore_target`/`finish_restore_kickoff` (factored out of
  `restore_table_from_backup` for this purpose) for the schema/LSI/GSI-plan
  resolution and `BeginRestore`-kickoff steps: only the *source selection
  and validation* half is new. Resolves `T` (`RestoreDateTime`, truncated
  to the second, or `UseLatestRestorableTime`) against
  `Metadata::pitr_restore_window(source_table_name)` — `None` there means
  either the source table has no PITR history at all
  (`TableNotFoundException`) or PITR was never enabled
  (`PointInTimeRecoveryUnavailableException`, distinguished by whether
  `Metadata::pitr_generation` has ever seen this table name); `T` outside
  `[earliest_floor_ms, latest_ms]` (the whole-second floor fix — see the
  ADR's own as-built amendment) is `InvalidRestoreTimeException`, the same
  code AWS uses for this case. Once validated, picks the newest `Available`
  row from `Metadata::pitr_base_backups_for_table` at or before the cutoff
  (`t_ms + 999` for a literal `T`, or `latest_ms` for
  `UseLatestRestorableTime`), fetches and decodes that backup's own
  manifest to build `base_tablet_progress`, and calls `Metadata::
  pitr_replay_segments` (never re-derived here) to build the
  `PitrRestorePlan` handed to `finish_restore_kickoff`. Same asynchronous-
  kickoff contract as `restore_table_from_backup`: returns as soon as
  `BeginRestore` commits, with `backup_restore.rs`'s driver doing the
  actual seed/replay/activate/GSI-declare sequence in the background.
- **`repair_settled.rs`** (ADR 0079 step 6) — every node's loop reports a
  converged repair: for each led tablet whose group voters equal the `Metadata`
  replica set with no learner and whose epoch is past `INITIAL`, it proposes
  `MetaCommand::RepairSettled` (relayed; `is_relayable_command` arm), which sets
  `Tablet::settled_epoch` and frees the control leader's repair-pacer slot.
  Gated: emits nothing while `Metadata::capacity_gate_open()` is false. Generic
  over `E`/`R` so `SimCluster` drives `repair_settled_tick` directly
  (`sim_cluster_repair_settled`); the SimCluster does not spawn the loop.
- **`split_placing_completion.rs`** (ADR 0062 §3) — the in-place split
  **directed-Placing completion loop**: a per-tablet, leader-side loop, the
  same "run everywhere, self-gate per tablet on `group.is_leader()`,
  propose a relayable completion command once local convergence is
  observed" shape as `backup_capture.rs`/`index_backfill.rs` (`RaftKvNode::
  spawn_reconfigure_loop` has zero production callers — see the ADR's own
  §3 correction to its brief's original anchor). Each tick, for every led
  tablet with an un-`done` `Metadata::split_placing` entry: if the live
  Raft group's own voter config matches `Metadata`'s current `replicas`
  with no dangling learners (`CpGroup::config()`/`CpGroup::learners()`,
  the second newly unwrapped by this rung, the first pre-existing since ADR
  0029's own release-GC use) — the identical convergence predicate
  `RaftKvNode::reconfigure_step`'s own early return already checks —
  **and that observation has held continuously for
  `SPLIT_PLACING_DONE_SETTLE`** (a small multiple of `animus-control::
  node`'s own `RECONCILE_INTERVAL`, tracked in a driver-local `BTreeMap<
  TabletId, Nanos>`), proposes `MetaCommand::MarkSplitPlacingDone` via
  `ClientCtx::propose_schema` (on the `is_relayable_command` allowlist).
  **The settle window is load-bearing, not defensive padding** — a naive
  one-shot compare marks `done` on the very first tick after cutover,
  before the control-plane's own reconcile loop has had a single chance to
  move the tablet off its fork-inherited (trivially "converged" against
  itself) replicas; see `docs/engineering-lessons.md`'s entry on this rung
  for the full incident (found via this loop's own real end-to-end test,
  not by inspection) and a separate, pre-existing `reconfigure_step`
  oscillation the same investigation surfaced (a 2-of-3-replica-swap target
  failing to converge under a real cluster) — unrelated to and unmodified
  by this loop, not fixed here. Spawned on combined and data-only nodes
  only (`start_with_growth`'s two call sites — mirrors `backup_capture.rs`/
  `backup_restore.rs`'s own scope: no control-plane-leader dependency of
  its own, so a control-only node, which hosts no CP-data tablet, gets
  nothing from spawning it). **Status surface**: no new admin/dashboard
  code — `admin.rs`'s `status_json` already serializes `effective_metadata()`
  directly, so a live `split_placing` entry (and its `done` flag) is
  visible for free, the same "derive from already-replicated state, don't
  build a bespoke view" discipline every other diagnostic here follows.
  **Issue #513 (a suspected `reconfigure_step` oscillation for a
  two-(or-more)-replica-difference target) was investigated and closed as
  not reproducible** — see `crates/animusd/tests/
  split_placing_two_replica_diff_e2e.rs`, `crates/animus-cp-data/tests/
  reconfigure_multi_replica_diff.rs`, and `docs/engineering-lessons.md`.
  This loop's own convergence predicate reaches `done` for a
  multi-replica-difference target exactly like a one-replica one; no
  known gap remains. **Issue #596**: that e2e test's own assertion that the
  swap passes through the transient 5-voter intermediate used to sample
  `/admin/raftkv` externally every 200ms and assert on the observed max —
  flaky under load (a fast-enough pair of consecutive reconciler ticks can
  remove both extras between two samples), since the intermediate's own
  *duration* was never a guarantee, only that it is logically reached. Fixed
  by reading `RaftKvNode::voter_history()` (`animus-cp-data`) — a durable
  in-process record of every distinct voter configuration adopted, not an
  external poll — instead; see that crate's `CLAUDE.md` for the mechanism
  and `docs/engineering-lessons.md`'s matching entry for the general lesson.

  **Issue #528 (this loop's own predicate never firing under sustained
  load) was root-caused and fixed entirely in `animus-control` — this
  file's own logic, settle tracker, and leader gate are unchanged.** The
  actual defect was one layer below: the §2 reconcile-loop phase this
  loop's own predicate depends on (`Metadata::split_placing_reconcile`)
  used to recompute `select_replicas` fresh every tick, which under real
  failure-detector flap moved the target itself faster than
  `reconfigure_step` could ever converge — so `group.config() ==
  t.replicas` simply never held long enough to settle, regardless of how
  correct this loop's own settle-window logic was. Fixed by making
  `split_placing[..].target` authoritative (driven toward verbatim while
  healthy, dwell-gated before a genuinely-dead member triggers a
  REPLICATED retarget) — see `crates/animus-control/CLAUDE.md`'s ADR 0062
  entry and ADR 0062's 2026-09-01 amendment for the full mechanism.
  `tests/split_placing_completion.rs` stays green, unmodified, and is now
  a stronger proof than before: it demonstrates this loop actually firing
  under the corrected upstream mechanism.
- **`dynamo.rs`'s `ExportTableToPointInTime`/`DescribeExport`/`ListExports`
  (ADR 0068, S-05 PR 1)** — a single leader-driven **export job**, run once
  on whichever node received the wire request (`create_export` proposes
  `MetaCommand::BeginExport`, mints a `CREATE_EXPORT_ID_ATTEMPTS`-bounded
  fresh `ExportId`/ARN via `wire::export_arn`, then `tokio::spawn`s
  `run_export_job` — permitted here since `dynamo.rs` is **not** one of the
  ten `#[deny(clippy::disallowed_methods)]` modules the root `CLAUDE.md`
  lists), deliberately **not** the backup catalog's per-tablet
  leader-side-capture-plus-completion-aggregator shape (ADR 0059 §4/§5) —
  see ADR 0068 §1 for the full reasoning: an export's payload is
  base-rows-only DynamoDB JSON with no restore-back-into-cluster need, and
  `ctx.cp_scan` (the same primitive `Scan` itself uses) already fans out
  across a table's tablets and tolerates a concurrent split transparently,
  so one job needs no per-tablet progress catalog at all. **Known
  residual, stated plainly rather than silently shipped**: this buys no
  crash-resumability — a node crash mid-export leaves the row `InProgress`
  forever (no janitor reclaims it in this PR; PR 2/3 territory).
  `create_export`'s `ClientRequestToken` idempotency (`Metadata::
  export_by_client_token`) returns the existing export's description on a
  retried token rather than minting a second job. `validate_export_time`
  checks an `ExportTime` request against `Metadata::pitr_restore_window`
  (reused verbatim from the PITR restore validation, `InvalidExportTimeException`
  outside the window or with no PITR history at all) — **but the export's
  own content is always current-state, never actually replayed to that
  point in time** (a true point-in-time replay would need adapting
  `backup_restore.rs`'s PITR segment-replay machinery, out of scope for
  this PR and named as ADR 0068 §9's "Known residual #2" rather than
  silently shipped as if fully correct).

  **`run_export_job_inner`'s object layout** (constants `EXPORT_MANIFEST_ROOT
  = "AWSDynamoDB"`, `EXPORT_CHUNK_ROWS = 1000`, mirroring AWS's own real
  export layout closely enough for the e2e test's own round-trip
  assertions, not byte-for-byte AWS-identical): under
  `AWSDynamoDB/<export-id-suffix>/`, a `_started` marker object (written
  first, before any data — a crash-detection breadcrumb, unused by
  anything in this PR itself), one gzip'd `data/NNNN.json.gz` object per
  `EXPORT_CHUNK_ROWS`-row chunk (`{"Item": <DynamoDB JSON>}` lines,
  `wire::encode_item`/`decode_stored_item` — a tombstone value decodes to
  `None` and is skipped, never exported as a row), `manifest-files.json`
  (one line per data file: `itemCount`/`md5Checksum`/`etag`/
  `dataFileS3Key` — `md5Checksum`/`etag` are **CRC32 stand-ins**
  (`crc32_hex`, reusing the already-present `crc32fast` workspace
  dependency rather than adding a real MD5 crate for two fields nothing in
  this PR itself re-verifies), a documented simplification, not a
  correctness claim), and `manifest-summary.json` written **last** (after
  every data file — durable-before-visible discipline: a reader should
  never see a summary pointing at data files that might not exist yet).
  **That terminal write's own error path is not plain `?`** (issue #707,
  ADR 0068's 2026-09-08 as-built amendment): a `put` error there is
  resolved by reading the object back through the same store handle first
  — present with the expected bytes means the ack alone was lost, so the
  job still succeeds; absent means it genuinely failed. Every earlier
  write in this function keeps the plain no-retry `?`.
  `gzip_bytes` uses `flate2`'s pure-Rust `rust_backend`/miniz_oxide feature
  (new workspace dependency, `Cargo.toml`'s own comment explains the
  no-C-FFI choice mirrors the `lz4_flex` precedent for this workspace's
  `unsafe_code = "forbid"` posture).

  **Customer-bucket store configuration and injection**: `ExportS3Config`
  (`endpoint`/`region`/`insecure_http`/`credentials`) is this node's own
  resolved ability to *reach* S3 at all (from `--export-s3-endpoint`/
  `--export-s3-region`, reusing the existing `--s3-credentials`/
  `ANIMUS_S3_ACCESS_KEY_ID`/`ANIMUS_S3_SECRET_ACCESS_KEY` credential
  resolution `--segment-store`/`--backup-store s3://...` already
  established, S-04) — **not** which bucket a given export targets, which
  is per-request (`S3Bucket`/`S3Prefix` on the wire call itself, the
  "distinct wire model" ADR 0059 §1 deferred this whole feature over).
  `ExportStoreFactory = Arc<dyn Fn(&str, Option<&str>) -> io::Result<
  Arc<dyn animus_env::SegmentStore>> + Send + Sync>` is the seam: given a
  bucket + optional prefix, build a store handle for it.
  `default_export_store_factory(export_s3: Option<ExportS3Config>)` is the
  production factory — `None` (no `--export-s3-endpoint`/`--export-s3-region`
  configured on this node) makes every export attempt fail immediately
  with a plain, named startup-shaped error ("S3 export is not configured on
  this node"), never a panic. Stored on `ClientCtx::export_store_factory:
  Arc<Mutex<ExportStoreFactory>>` (swappable in place, so every
  already-cloned per-connection `ClientCtx` sharing the `Arc` sees a
  replacement) and mirrored on `Node`, with a genuinely **`pub`** (not
  `#[cfg(test)]`-gated) `Node::set_export_store_factory` — needed because
  `ClientCtx` is `pub(crate)` and a `#[cfg(test)]`-gated field/method is
  invisible to an external `tests/*.rs` integration binary (which links
  against the plain, non-test-cfg library); this is the one production
  method whose sole purpose is a test injection point, mirrored on `Node`
  rather than reusing the existing `#[cfg(test)] test_ctx` pattern for
  exactly that reason. **CLI reach is deliberately narrow, the same
  documented-gap shape `--dynamo-auth`/`--segment-store` already have**:
  `--export-s3-endpoint`/`--export-s3-region` thread through
  `main.rs::resolve_export_s3` → `run_single` → `run_node_with_cluster_
  settings` → `run_node_with_streams_quiesce_and_ttl_sweep_interval` →
  `BoundNode::start_with_growth` → `spawn_common_tail`'s trailing
  `export_s3` parameter — reaching **only** `--config FILE --node I`;
  every other entry point (`--cluster N`, `--cluster-control`/
  `--cluster-data`, `animusd control`, `animusd data`, `animusd join`)
  passes `None` and never provisions export capability via CLI at all
  (`crates/animusd/tests/dynamo_export.rs` never needs the CLI path either
  way — it injects a fake store factory directly via
  `Node::set_export_store_factory`, bypassing CLI/S3 credentials
  entirely).

  Regression: `tests/dynamo_export.rs` — a shared `FakeS3` (wrapped in a
  test-local `SharedFakeS3(Arc<FakeS3>)` `Transport` newtype, since
  `animus_s3::fake::FakeS3` itself is not internally `Arc`-shared/`Clone`,
  so every node's own factory call and the test's own verification reads
  must share one externally-held `Arc` to see the same bucket) installed
  on every node of a real 3-node cluster: a full export issued against a
  **follower** node, with a real forced split mid-scan, converges to
  `COMPLETED` and every one of 30 written items round-trips through the
  gzip'd data files back to `animus_dynamo::wire::decode_item`; `ListExports`
  with/without a `TableArn` filter; `ClientRequestToken` idempotency;
  unknown-table/unknown-export errors; `ION`/`INCREMENTAL_EXPORT`
  rejection; and an `ExportTime` request against a table with no PITR
  history rejecting `InvalidExportTimeException`.
- **`dynamo.rs`'s `ImportTable`/`DescribeImport`/`ListImports` +
  `import.rs`'s driver (ADR 0068 §6, S-05 PR 2)** — the mirror-image data
  flow of the export trio just above: reads a customer S3 bucket's
  DynamoDB JSON export layout (this adapter's own, or real AWS's) back
  into a **brand-new** table. Modeled on **both** the export catalog (an
  ARN-shaped `ImportId`, no delete/reclaim command, `is_relayable_command`
  for all three `MetaCommand`s since the job may run on any node) and the
  restore driver (`crate::backup_restore`, a per-tablet leader-side
  event-driven loop, `KvCommand::SeedBatch`, a single `Building`
  destination tablet that keeps the target unroutable to an ordinary
  client write until the import completes — the same mechanism a restore
  target uses, reused rather than inventing a new tablet state, GSIs
  resolved at `IndexStatus::Creating` but declared only at completion).
  **Deliberately not folded into `backup_restore.rs` itself** — see
  `import.rs`'s own module doc for why it's a sibling module instead (a
  different source shape needing real item→row *derivation*
  (`kind_writes_for_item`, the identical primitive PITR replay uses)
  rather than restore's own "re-wrap already-physical captured bytes"
  merge, and a fixed constant seed version rather than a captured
  real one).

  `dynamo::create_import` (ADR 0068 §6): `ClientToken` idempotency first
  (`Metadata::import_by_client_token` — **not** scoped by table, unlike
  export's `(table, token)` pair, since a retried `ImportTable` names the
  same target table by construction), then `provision_import_target`
  commits the target schema through the **identical** `CreateTable`
  decode/validation helpers (`decode_key_schema`/`decode_attribute_types`/
  `decode_indexes`/`decode_create_table_throughput`/
  `check_attribute_definitions`, via the new
  `wire::TableCreationParameters` type) so schema validation, GSIs, and
  throughput behave identically to an ordinary `CreateTable` — a name
  already registered (a real pre-existing table, **or** another import
  already claiming it, since `BeginImport` proposes this same
  `CreateTableSchema` before minting its own row) is
  `ImportConflictException`, real DynamoDB's own code for both cases, and
  this is the entire "one import per target name at a time" enforcement
  (no separate concurrency check). `finish_import_kickoff` then mints the
  destination tablet + `BeginImport` row and returns immediately —
  asynchronous, like restore.

  `gunzip_bytes` (issue #1189) decompresses through `Read::take(limit + 1)` with
  `MAX_DECOMPRESSED_OBJECT_BYTES` (no ADR-documented per-object import limit exists, so it is
  `EXPORT_CHUNK_ROWS` x `MAX_ITEM_SIZE_BYTES` x 2); an overrun is a terminal
  `DecompressedObjectTooLarge` import failure, not a retry.

  `import.rs`'s `import_tick` (once per `IMPORT_TICK_INTERVAL` per led
  tablet, no durable cursor — safe to re-sweep on retry because every
  seeded row carries the fixed `IMPORT_SEED_VERSION`, and
  `SeedBatch`'s merge-at-carried-version only applies a *strictly newer*
  version, `animus-storage`'s own `merge` contract): resolves
  `manifest-summary.json` via `ctx.export_store_factory` (the identical
  seam the export job uses — kept as one shared name rather than renamed,
  a deliberate no-op decision), supporting **both** of DynamoDB's own
  `S3KeyPrefix` shapes (the level above the export's own `AWSDynamoDB/<id>/`
  folder, listed; or the export folder itself, direct — `rebase_recorded_key`
  rewrites the manifest's own recorded keys in the second case, since this
  adapter's own export writes them relative to whatever store *it* was
  built over, never a bucket-absolute key), streams each data file
  (gunzip when `GZIP`), decodes each `{"Item": ...}` line via
  `animus_dynamo::wire::decode_item`, validates key attributes against the
  target's declared `AttributeDefinitions` (presence + `S`/`N`/`B` type
  match — a mismatch increments `ErrorCount` and is skipped, up to
  `MAX_MALFORMED_ITEMS` (10,000), past which the import fails immediately
  — malformed content can't be fixed by retrying, unlike every I/O fault
  here, which is retried until `IMPORT_STUCK_TIMEOUT`, 10 minutes), derives
  `KIND_BASE`/`KIND_LSI` writes via `crate::dynamo::kind_writes_for_item`
  (never trusts captured physical bytes the way restore's base-chunk sweep
  does — an import's source is customer text, not this cluster's own
  previously-captured rows), and batches them into bounded `SeedBatch`
  proposes (`IMPORT_SEED_BATCH_ROWS`, 500) on this node's own leader
  handle. On full success: `CompleteImport` (freezing
  `ProcessedItemCount`/`ImportedItemCount`/`ErrorCount`/
  `ProcessedSizeBytes`) then declares every resolved GSI, the identical
  restore-driver ordering. **On failure — unlike a failed restore, which
  leaves its target table in place for manual cleanup — the driver also
  drops the half-created target table** (`ClientCtx::drop_table`,
  best-effort: a drop failure here is logged, not retried, since the
  target stays a clean, state-agnostic `DeleteTable` away from full
  cleanup either way), matching real DynamoDB's own "a failed
  `ImportTable` rolls back the table it was creating" contract —
  `ImportRow`/`ImportStatus::Failed`'s own doc has the full reasoning.

  Spawned on combined and data-only nodes only, both existing
  `backup_restore::backup_restore_loop` spawn sites (mirrors that driver's
  own scope exactly — no control-plane-leader dependency, and a
  control-only node hosts no CP-data tablet to seed).

  Regression: `tests/dynamo_import.rs` — reuses the S-04 `FakeS3`/
  `SharedFakeS3` harness `dynamo_export.rs` established (duplicated, not
  shared — this repo's own per-`tests/dynamo_*.rs`-file convention): a
  full export→import round trip (source table force-split, import issued
  against a follower-connected node) converging to `COMPLETED` with exact
  `ProcessedItemCount`/`ImportedItemCount`/`ErrorCount` and every item
  reading back through `GetItem`/`Scan`; a `NONE`-compressed export
  written by hand (an input shape this adapter's own export job never
  produces); two deliberately malformed items counted in `ErrorCount`
  with the rest still imported; `ImportConflictException` for both an
  existing table name and a name-collision with an in-flight import;
  `ImportNotFoundException`; `ListImports` pagination/`TableArn`
  filtering; `ION`/`ZSTD` rejection; and `ClientRequestToken` idempotency.
  **Testing gotcha found building this suite, recorded in
  `docs/engineering-lessons.md`**: a test helper's own default request
  shape (compression) silently diverging from what its paired fixture
  helper actually wrote produced no error at all — just an import stuck
  `IN_PROGRESS` forever, since every fault in this driver is deliberately
  retried rather than surfaced — until the outer test's own
  converged-or-timeout poll finally gave up.
  **A second, real production bug found the same way (CI flake,
  2026-09-06, fixed)**: `dynamo::finish_import_kickoff`'s destination-
  tablet replica pick — the identical "first `min(N, MAX_REPLICATION_
  FACTOR)` `Active` members" snapshot `ClientCtx::provision_tablet` also
  takes — had no guard against that snapshot coming back **empty** (every
  member transiently `Down`, a real-thread failure-detector false positive
  under CPU-starved contention, ADR 0012 — not a `SimEnv`-provable race).
  `provision_tablet`'s own `CreateTablet` tolerates this because its
  tablet mints `Active`, so `reconcile_placement`'s ordinary policy-driven
  self-heal can still grow an under-shot set later; this tablet mints
  `Building` and stays placement-frozen for its whole seeding lifetime
  (`reconcile_placement`'s own `TabletState::Active` gate,
  `animus-control`'s `meta.rs`) — a `Building` tablet with `replicas: []`
  can never become `Active` (hosting requires a nonempty replica set in
  the first place), so it never self-heals: `import_loop` polls "not
  hosted here yet" forever and the wire caller's own terminal-state poll
  times out. Fixed with the same guard `provision_tablet` already
  established — wait (bounded by the existing `SCHEMA_COMMIT_TIMEOUT` per
  attempt) for at least one `Active` member before computing `replicas`,
  and skip proposing `BeginImport` (retry with a fresh id) if the wait
  still ends empty. Reproduced with a foreground loop of the standalone
  test binary run under contention from three sibling `animusd`
  integration-test binaries (50-150 iterations, ~5-9% failure rate before
  the fix, 0/250+ after); see `docs/engineering-lessons.md` for the full
  diagnosis. **`dynamo::finish_restore_kickoff` (issue #657, the kickoff
  half): fixed with the identical guard.** The twin gap this entry
  originally flagged as not-yet-fixed is closed — `finish_restore_kickoff`
  (shared by both `RestoreTableFromBackup`'s and `RestoreTableToPointInTime`'s
  own wire handlers, since both route through it) now calls the same shared
  `await_active_metadata_for_new_tablet` wait/retry helper `finish_import_kickoff`
  was factored to use, so both `Building`-minting kickoffs wait (bounded by
  their own per-attempt `SCHEMA_COMMIT_TIMEOUT`) for at least one `Active`
  member before computing `replicas` via the same `active_replicas_for_new_tablet`,
  and both skip their propose (retrying with a fresh id) if the wait still
  ends empty. Regression: `active_replicas_tests` gained a restore-specific
  pin (`restore_kickoff_shares_the_import_kickoffs_selection`,
  `restore_kickoff_sees_no_replicas_when_every_member_is_down`) — the async
  wait/retry shape itself stays untested the same way `finish_import_kickoff`'s
  own is, for the identical reason (real-thread liveness only, `dynamo.rs`
  is not generic over `E: Env`, out of scope for this fix). Issue #657's
  second half — `backup_restore.rs`'s own missing propose-side patience and
  confirm-timeout logging, the `import.rs`-inherited issue #268 amplification
  shape this same investigation found but did not fix — **remains open, its
  own separate PR.**
- **`ClientRequest::ForceSeal { tablet }`** and **`ClientRequest::
  StreamHotRead { tablet, from_position, limit }`** are the two
  internal-only streams RPCs (F12-b's disable-triggered final seal, and
  the open-shard `GetRecords`/`GetShardIterator` forwarding path) — both
  addressed by tablet id directly, refused bare, handled only inside
  `cp_serve_forwarded`. **Since ADR 0047 both now ride the intra port**
  (`surface_of` classifies them `Surface::Intra`) — a bare send on the
  client port is refused by `handle_request`'s port guard before ever
  reaching their own "must be sent wrapped in `Forwarded`" match-arm
  refusal (that wording is still reachable, just only via the intra port
  now). **Every send of an internal-only variant across
  the wire must wrap it in `ClientRequest::Forwarded`, even when the
  caller already knows it isn't the leader** — a first attempt called
  `ClientCtx::relay` directly with a bare `ForceSeal`, which compiled and
  passed every single-node test (the local branch never goes through
  `relay` at all) but failed loudly the moment a real multi-node test
  exercised the forwarding branch, exactly because the receiving side's
  bare-request refusal is designed to catch precisely that mistake. See
  `docs/engineering-lessons.md`'s Testing section for the general rule
  this is now an instance of (a forwarded-command test suite needs at
  least one non-leader-issued call). Full design/call-site detail:
  `docs/streams-notes.md`.
- **A node runs one internal `ProdEnv`, on one id (ADR 0040)** — the control
  Raft rides `PRIMARY_STREAM` (stream 0, ADR 0026's default); every per-tablet
  Raft group this node hosts rides its own stream (`stream = tablet_id`, which
  floors at 1), so the two never collide on the one shared inbox (a combined
  node used to bind *two* `ProdEnv`s on two distinct ids purely because one
  inbox was single-consumer, before ADR 0026 let one id host several
  protocol instances). The client API is a plain TCP server, *not* on the
  `Network` — a non-leader forwards over a fresh client connection.
- **Two client-protocol listeners, one dispatch (ADR 0047)**: `RoleAddrs.client`
  (external, DynamoDB-adjacent callers) and `RoleAddrs.intra` (every
  node-to-node `ClientRequest` — `Forwarded`, `ProposeSchema`,
  `WatchMetadata`, `JoinInfo`, and every internal-only forwarding payload)
  are the **same** length-prefixed JSON `ClientRequest`/`ClientResponse`
  framing on two ports, not two protocols. `serve_requests`/
  `handle_connection` (`lib.rs`) are one function parameterized by
  `ListenerKind::{Client, Intra}`, never forked; `handle_request` has
  exactly one guard clause before its ~160-line match, refusing a
  `Client`-listener connection asking for a `Surface::Intra`-classified
  variant (`surface_of`, the one exhaustive table, no wildcard arm — a new
  `ClientRequest` variant is a compile error there until classified).
  `Intra` is deliberately a **superset** of `Client`, not a disjoint
  partition — neither port has auth yet, and intra is the more-trusted
  network segment (the operator's Kubernetes topology keeps it off any
  externally-reachable Service), so it transparently also serving ordinary
  client-shaped ops is intentional, not a gap. `--seed`/`animusd join`
  target the **intra** address (joining is a cluster-membership action, not
  an external-client one). Machine-relay address resolution
  (`cp_leader_hint`, `propose_schema`'s relay, `remote_metadata_watch_loop`)
  uses a parallel `intra_route`/`intra_addr`/`intra_leader_hint` — never
  `client_route`/`route_addr`/`leader_hint`, which stay reserved for
  human-facing consumers (`not_leader_error`'s admin message, the
  dashboard's leader display) — see ADR 0047 for the full design and the
  hint-field-conflation finding that shaped this split, and the standing
  rule in `docs/engineering-lessons.md` (machine relay →
  `intra_leader_hint`; anything a human reads → `leader_hint`).
- **Both listeners now open with a mandatory per-connection handshake
  preamble (ADR 0073 Phase 0, workstream D, layer 3)** — the client/intra
  wire's own instance of the same mechanism `animus_env::prod` already
  wired onto the internal `Network` transport at layer 2, reusing its one
  shared implementation, `animus_env::exchange_preamble`, rather than a
  second hand-rolled copy. **Accept side**: `serve_requests`'s per-
  connection task calls `perform_client_handshake` (`lib.rs`) right after
  TLS (if configured), before `handle_connection` ever reads a frame — it
  writes this build's own `handshake::CLIENT_PROTOCOL` preamble first (so
  a mismatched peer can name the mismatch too), then reads and checks the
  peer's, bounded by `CLIENT_HANDSHAKE_TIMEOUT` (10s, mirroring `animus_
  env::prod`'s own `HANDSHAKE_TIMEOUT`). A refusal/timeout is logged at
  `warn`, increments `Metric::ClientHandshakeRefused`, and the connection
  is dropped without ever entering `handle_connection` — never a
  `ClientResponse::Error` (a mismatched peer can't be relied on to parse
  one) and never a panic; the listener keeps serving every other peer,
  the identical contract `spawn_accept`'s own TLS-handshake-failure path
  already has. **Dial side**: every real dialer of this wire goes through
  one shared helper, `pub async fn animusd::connect_client(addr) ->
  io::Result<TcpStream>` — a plain `TcpStream::connect` plus this build's
  half of the handshake — rather than a bare `TcpStream::connect` at each
  call site: every `tests/*.rs`/in-crate test dialer, `animus-cli`'s own
  `maybe_tls_connect` (via `animus_env::exchange_preamble` directly, since
  it dials through TLS), and this crate's own `join_request`/`relay_
  request_with_timeout` (both TLS-aware, so they also call `perform_
  client_handshake` directly on the already-TLS-wrapped stream rather than
  through `connect_client`, which has no TLS parameter). A dial-side
  mismatch surfaces as a plain `io::Error` naming the handshake failure —
  handled by each caller's own existing dial-failure path (a hard `Err`
  for `connect_client`'s callers; folded into `RELAY_TRANSPORT_FAILURE`/
  the sentinel a caller already treats a failed connect as, for the two
  TLS-aware relay dialers) with no special-casing needed. See `animus-env/
  CLAUDE.md`'s matching entry for the shared exchange itself and
  `tests/client_handshake.rs` for the accept-side (mismatched version,
  and a pre-baseline peer with no preamble at all) and dial-side (a fake
  server replying with the wrong version) regressions.
- **The forwarding path pipelines the handshake instead of paying an
  extra round trip per forwarded request (same-week follow-up to the
  bullet above).** `relay_request_with_timeout`/`join_request` each open
  a **fresh, unpooled** connection per call — every intra forward,
  `propose_schema`'s broadcast fallback, `AnimusdRelayClient::relay`, and
  a joining node's own seed discovery all go through one of these two —
  so the fused dial-side shape the bullet above describes (write our own
  preamble, then **wait** to read and check the peer's, only *then* write
  the request frame) cost a full extra round trip on every single one of
  those calls, not just once per pooled connection the way the internal
  `Network` transport's own layer-2 handshake does. Fixed with a second
  dial-side helper, `client_request_pipelined` (`lib.rs`): it writes this
  build's own preamble and the request frame **back to back**, with no
  wait in between, then reads and checks the peer's preamble, then reads
  the response frame — one round trip total (this write, the peer's
  eventual reply), not two. `relay_request_with_timeout`/`join_request`
  now dial through it instead of `perform_client_handshake` + a separate
  `write_frame`/`read_frame` pair; their own sentinel/timeout semantics
  (`RELAY_TRANSPORT_FAILURE`/`RELAY_HOP_TIMEOUT`, `JOIN_ATTEMPT_TIMEOUT`)
  are unchanged, since a pipelined handshake failure still resolves (or
  times out) inside the same outer `tokio::time::timeout(..)` either
  function already wraps its whole attempt in. **Safe because the accept
  side is asymmetric, not merely agreeable**: `serve_requests`'s own
  accept-side handler still runs the fused `perform_client_handshake` to
  completion — write ours, then read-and-check theirs — **before** it
  ever calls `handle_connection` and reads a single frame, so a
  mismatched server refuses and closes the connection without ever
  processing the frame a pipelined dialer already sent; there is no
  deadlock risk either, since both sides write only a small, bounded
  amount (a preamble, plus the dialer's one request frame) before reading
  anything. `connect_client` (every one-shot dialer — the `animus` CLI,
  `animusd`'s own integration tests/benches, `remote_metadata_watch_
  loop`'s long-poll) and `animus-cli`'s own `maybe_tls_connect` are
  **deliberately left on the fused, non-pipelined path** — neither opens
  a fresh connection per forwarded request, so the extra round trip is
  harmless there, and pipelining every dialer uniformly is not worth the
  risk on a path this one doesn't need to touch. See
  `client_request_pipelined`'s own doc for the full mechanism and why
  it's safe, and `crates/animusd/src/lib.rs`'s in-crate
  `client_request_pipelining_tests` module for the regression coverage:
  a correct-peer round trip, a wrong-version peer surfacing as a fast
  `RELAY_TRANSPORT_FAILURE` (never a panic, never `RELAY_HOP_TIMEOUT`),
  and — the actual round-trip regression — a stub that reads the
  dialer's preamble **and** its request frame before ever writing its
  own preamble back, which a fused dial can never satisfy (confirmed to
  deadlock until the outer relay timeout, pre-fix) and a pipelined one
  answers almost immediately.
- **`handle_connection` cancels an in-flight request when the peer closes the
  connection (issue #596), on both listeners.** `serve_requests` used to
  spawn one untracked, fire-and-forget `tokio::spawn` per accepted
  connection — invisible to `Node::shutdown_and_wait`, so a handler
  accepted just before teardown could outlive its node with a live
  `ClientCtx` (issue #1010). It now owns every handler in a `tokio::task::
  JoinSet` local to the accept-loop future itself, so aborting that future
  (what `shutdown_and_wait` already does) cascades into the `JoinSet`'s own
  `Drop`, aborting every live handler — see `serve_requests`'s own doc for
  the full mechanism and why it isn't routed through `ProdEnv`'s own abort
  registry instead. Independent of that fix, the per-connection loop
  itself no longer runs a request to completion with nobody listening:
  `handle_connection` splits the socket
  (`TcpStream::into_split`) once, then races `handle_request(..)` against a
  `peer_closed(&mut read_half)` future in a `tokio::select! { biased; .. }`
  — `biased` so a response that finishes at the same poll as the
  peer-close observation still gets written; the peer-closed arm only wins
  when the handler has genuinely not finished. `peer_closed` **peeks**
  (`OwnedReadHalf::peek`, which never consumes what it sees) rather than
  reading, and resolves on a clean EOF (`Ok(0)`) or a transport error —
  either means the peer is definitely gone. An `Ok(n)` with `n > 0` means
  the peer is alive and has simply written ahead of reading this request's
  reply — a pipelined next frame, which this protocol doesn't forbid even
  though no client in this repo happens to do it today — and that is not
  abandonment: an earlier version of this function used a plain `read`
  here, which consumed that byte and silently ate the start of the next
  frame while dropping the *current* response on the floor even though the
  peer was still waiting for it. On `Ok(n > 0)` the future instead parks
  forever via `std::future::pending` (registers no waker, cheap to hold),
  so `select!` falls through to the handler's own completion and the next
  loop iteration's `read_frame` consumes the pipelined frame the normal
  way — never loop-and-`peek` to wait out the close either, that would
  busy-spin the task. On the peer-closed branch the in-flight response
  future is simply dropped and the connection loop returns, incrementing
  the `client_requests_abandoned` metric (ADR 0015, `/admin/metrics`) as
  the observable signal.
  `read_frame`/`write_frame` are generic over `AsyncRead`/`AsyncWrite` +
  `Unpin` (not hardcoded to `&mut TcpStream`) precisely so the split
  `OwnedReadHalf`/`OwnedWriteHalf` halves work here with no change to any
  other caller's framing.
  **Why dropping the handler future here is safe, not just convenient**:
  every CP mutation on the client path (`schema`/`read_path`/`write_path`/
  `txn_coordinator`/`forwarding`) already has to tolerate a mid-flight
  **process crash** — `ProposeResult::Accepted` means "appended to the
  local Raft log", never "committed", and every proposer already
  distinguishes never-accepted from accepted-unconfirmed (see the root
  `CLAUDE.md`'s durable-before-visible entry) — so an entry this node
  already proposed keeps living in the Raft log regardless of whether
  anything is still awaiting `poll_probe`'s confirm loop; dropping that
  await is equivalent to the process crashing right after the propose
  call, a case the whole design already has to handle. The one lock these
  modules hold across an await, `ctx.data().rmw_lock`
  (`kind_write_item_at_leader`'s/`txn_stage_local`'s read+evaluate scope,
  narrowed off the propose+confirm path since issue #285), is a
  `tokio::sync::Mutex` — its guard releases on drop exactly like an
  ordinary panic unwind, never poisoning, so a cancelled holder leaves the
  lock exactly as available as a crashed one would. `watch_metadata`'s own
  long-poll is a pure read with no lock at all, so cancelling it is
  strictly safe too — and is, incidentally, a genuine improvement for that
  path's own stale-reply gotcha below, whenever the *client's* own
  connection (not the whole server process) is what goes away. No admin/
  dashboard/DynamoDB-wire handler is reachable through this code path —
  those are separate HTTP listeners, out of scope for this mechanism.
  Regression: `client_cancellation_tests` (in-crate, grep
  `client_requests_abandoned`) — one test drives a request that blocks
  server-side for the write path's full confirm budget, closes the client
  socket shortly after sending, and asserts the metric increments well
  inside that budget; a second sends two cheap requests back to back on
  one connection with no read in between (a pipelined client) and asserts
  both responses come back in order and the metric stays at zero — the
  regression for `peer_closed`'s own peek-not-read distinction above.
- **`BoundNode::start_with_growth`/`BoundDataNode::start_data_with_growth`/
  `BoundControlNode::start_control_with` each spawn work (the control-plane
  Raft driver via `RaftNode::start_*` on `self.env`, then `spawn_common_
  tail`'s own bundle) and then still have fallible `?` steps left
  (`build_segment_store`, `build_backup_store`, `check_wal_layout`,
  `SharedWal::open`) — a private RAII guard, `StartupTasks`, owns every
  task/env spawned so far and aborts/shuts them down on `Drop` while still
  armed, so an early `?`-return can never leak them (issue #1010, layer
  2 — the spawn-before-fallible-step sibling of the fire-and-forget-spawn
  gotcha just above). It implements `DerefMut<Target =
  Vec<JoinHandle<()>>>`, so every pre-existing `tasks.push(tokio::spawn(..))`
  call site in these three methods compiles completely unchanged once the
  local `tasks` binding is the guard (`let mut tasks = startup;`, after
  `spawn_common_tail`'s own returned `Vec` is `.extend`ed in) rather than a
  bare `Vec`; `.into_parts()` disarms it once no fallible step remains,
  handing back `(tasks, envs)` for `Node`'s own construction. **`Drop`
  cannot `.await`, so it only ever *requests* the abort/shutdown** — same
  "not a guarantee" contract as `Node::shutdown` itself — a caller that
  needs the freed ports provably back needs its own bounded
  converged-or-timeout poll, not a single check right after the failing
  call returns (`tests/bring_up_allocation.rs`'s own regression for this
  does exactly that). `SharedWal::open` (`animus-control::shared_wal`) is
  effectively infallible in practice (`unwrap_or_default()` swallows a read
  error) — the WAL-layout failure this guard actually protects against in
  the wild is `check_wal_layout` refusing a mismatched data directory
  (`animus-cp-data::host`), reachable with the default `shared_wal: true`
  (`main::DEFAULT_SHARED_WAL`) against a pre-existing per-group-WAL data
  directory.
- **`ClusterEdgeState` is scoped to one NODE** (ADR 0031 PR2), created fresh per
  node — even in `--cluster N`, which previously shared one instance across the
  cluster and masked cross-process bugs. Holds this node's own control handle, its
  hosted CP group handles (keyed by tablet), and the DynamoDB `SchemaRegistry`.
  No process-global (`OnceLock`) mutable state.
- **`ClientCtx.data: Option<DataRole>`** groups the data-role-only fields
  (`raftkv_metrics`, `base_id` — `rmw_lock` was deleted, ADR 0054 step
  4b). `ClientCtx::data()` **panics** if
  absent — safe only from paths that structurally can't run on a control-only node
  (the dynamo edge, `auto_split_loop`). `resolve_cp_route` must never panic — it
  matches `self.data.as_ref()` directly (control-only node ⇒ zero local replicas).
- **`--cluster N`/`--cluster-control N --cluster-data M` without `--dir` now
  default to a fresh, unique-per-process path** (`main.rs::
  resolve_cluster_data_dir`, `$TMPDIR/animusd-cluster-<pid>` or
  `animusd-ephemeral-<pid>` under `--ephemeral`), printed at startup
  (`animusd: data dir …`). Before this, both commands defaulted `--dir` to
  ONE fixed path (`$TMPDIR/animusd`) regardless of `--ephemeral` — and
  `--ephemeral` never made the control/raftkv WALs ephemeral in the first
  place (it only selects the CP-data `StorageBackend`; `Node::bind` always
  writes the control-plane `ProdEnv` under `dir.join("internal")` on real
  disk). Two back-to-back `--cluster N` runs with no `--dir` therefore
  rehydrated the first run's control-plane WAL — stale membership/term
  state for a different node set (and different OS-assigned ports, since
  every node binds `ip:0`) — and could come up stuck/never-electing; this
  bit two separate investigations before the default was fixed. The fixed
  default was never a legitimate "resume this cluster" feature (unlike
  `--config FILE --node I`'s per-index default, which *is* one) precisely
  because these two commands re-mint every address on every invocation, so
  there is no stable prior state to legitimately resume. `--dir` still lets
  you opt into a fixed, reusable location on purpose; a genuinely
  throwaway run needs nothing extra now.
  **Follow-up (closed): an `--ephemeral` run's own auto-generated
  `animusd-ephemeral-<pid>` directory is removed on clean shutdown**
  (`main.rs::ephemeral_dir_to_remove`/`remove_ephemeral_dir_on_clean_
  shutdown`, called from both `run_in_process_cluster`/
  `run_in_process_split_cluster` right after every node's own
  `shutdown_graceful().await` has returned — so every file is closed before
  the `remove_dir_all` runs) — `--dir`'s stated "no directories left behind
  instead of reusing one" gap above is closed for the `--ephemeral` case;
  a durable (non-`--ephemeral`) default directory is still never removed
  (it holds real, restart-resumable on-disk state), and an explicit
  `--dir` is never removed either way (the caller's own chosen location).
  `ephemeral_dir_to_remove` is a small, pure, unit-tested predicate
  (belt-and-braces: it refuses to name anything whose parent isn't
  `std::env::temp_dir()` or whose final component isn't exactly
  `animusd-ephemeral-{this process's own pid}`) so the actual `remove_
  dir_all` call site can never be handed an unexpected path; a removal
  failure is logged (`eprintln!`/`tracing::warn!`) and never turns a clean
  shutdown into a non-zero exit. Deliberately an explicit call at the end
  of each of the two `run_in_process_*` functions, not a `Drop` guard — a
  `Drop` would also fire on a panic-unwind path, and "clean shutdown only"
  is the intended contract (a crashed/panicked process's own directory is
  left in place for a post-mortem, exactly like a durable run's always is).
  Regression: `tests/cluster_ephemeral_default_dir.rs`'s
  `ephemeral_cluster_removes_its_default_dir_on_clean_shutdown` (SIGTERM,
  the signal `wait_for_ctrl_c` actually listens for — poll `try_wait` to a
  bounded deadline, then assert the directory is gone and the banner
  printed `animusd: removed ephemeral data dir …`) and its mirror,
  `durable_cluster_keeps_its_default_dir_on_clean_shutdown` (no
  `--ephemeral`: the directory survives an identical clean SIGTERM
  shutdown, and the test cleans it up itself since nothing in production
  does).
- **The cluster's members are node ids** (ADR 0040 unified the control and
  raftkv id spaces into one) — `bootstrap` (leader-only, idempotent)
  registers each data-role node's own id as `Active`. Failure detection
  runs over `ProdEnv`: each node's `heartbeat_loop_live` heartbeats the
  control group *as its own member id*, so the control leader's
  `detect_loop` marks a crashed node `Down`. **`heartbeat_loop_live`'s
  destination list is live** — it re-derives the control-group target list
  from `ctx.control.config()` every tick rather than a bring-up-time
  snapshot (a `ControlHandle::Remote` data-only node falls back to a static
  list until its first live reply lands); `peer_sync_loop` (`lib.rs`) must
  independently keep merging `Metadata.node_addrs[*].internal` into the
  node's own peer book, since a live destination list alone is still inert
  if `ProdEnv::send` has no address to send to — see the engineering-lessons
  "two staleness axes" entry (a live-destination-list audit must also check
  the transport address book).
- **`bootstrap`'s idempotency key is `has_activated`, not presence (issue
  #1028).** Two decoupled writers can claim a founding member's `members`
  row: `bootstrap`'s `UpsertMember{Active}` and the node's own
  `RegisterNode` self-registration (`spawn_common_tail`), whose apply arm
  inserts `{ Down, has_activated: false }`. With the old
  `!members.contains_key(node)` guard, a self-registration that landed first
  made `bootstrap` skip that id forever, and the node only went `Active` when
  the detector promoted it after its first heartbeat — a window in which
  `provision_tablet` (first `Active` members in id order) minted the first
  tablet on an arbitrary 3 of 4 nodes (the #1028 flake) or, on a 3-node RF-3
  cluster, a genuinely under-replicated 2-replica set. The pure
  `bootstrap_active_upserts(meta, raftkv_ids)` now also promotes a declared
  id present as `Down && !has_activated` (labels preserved). The sticky flag
  is the right key: a crashed founding member keeps `has_activated == true`
  and is never resurrected here, and a never-booted phantom is upserted
  once, demoted by `detect_loop`'s synthetic first observation, and not
  re-upserted. Unit-tested in `lib.rs`'s `bootstrap_active_upserts_tests`.
- **Online growth (ADR 0030) is data-plane only** — the control group stays
  static; a grown node's control role is a permanent non-voter and mirrors
  `Metadata` via `remote_metadata_sync_loop` into `effective_metadata()` —
  long-polling `ClientRequest::WatchMetadata` (see the `ControlHandle`
  section above), not a fixed-poll. A replicated node address book
  (`Metadata.node_addrs` + `route_sync_loop`) keeps `client_route`/
  `/admin/peers` live so forwarding reaches nodes grown in later.
- **A node's deployment role rides that same replicated address book**
  (`NodeAddrs.role: String`, `#[serde(default = "combined")]` for WAL
  back-compat) — each of `BoundNode::start_with`/`BoundControlNode::
  start_control_with`/`BoundDataNode::start_data_with` stamps its own
  literal role (`"combined"`/`"control"`/`"data"`) at its `NodeAddrs`
  construction site, so `/admin/peers` can report every OTHER node's role
  straight from `Metadata.node_addrs` instead of the dashboard fanning out
  to each node's own `/admin/config`.
- **Decommission (ADR 0032)** = `drain` + `MetaCommand::RemoveMember`; check
  leadership *before* any metadata-dependent refusal (a follower's replica
  lags). Not a fence — a restarted process at the same id rejoins like a
  fresh join. `admin_remove_member`'s control-voter refusal reads
  `self.control.config()` (the live Raft config, not a static snapshot) —
  a node that is still a *live* control voter is refused, pointing the
  operator at `animus admin decommission --force-control-remove`, which
  checks `GET /admin/control/members` up front and, if the target is a
  live voter, runs `control-remove` + polls to convergence *before* the
  ordinary drain → drain-status → remove flow even starts. Regression:
  `tests/decommission.rs::
  decommission_refuses_live_control_voter_then_succeeds_after_control_remove`.
- **Self-minted member ids (ADR 0040) replace ADR 0036's monotonic
  allocator entirely.** A joining node self-mints (`NodeId::mint`, off
  `animus_env::prod::PreBindRng` at the pre-bind CLI boundary) or proposes
  an explicit `--id`, then claims it via `MetaCommand::RegisterNode`'s
  registration CAS **before ever binding a listener**: a minted collision
  re-mints and retries; a proposed-id collision fails loudly
  (`AlreadyExists`). `is_relayable_command` must allow `RegisterNode` — a
  joining process has no local control role yet, so relaying it is its
  *only* way to reach the real leader. It **never claims a `members` row
  for a control-only registration** (`NodeAddrs.role == "control"`) — a
  control-only node can never host a tablet, so appearing in `members`
  would make it a placement candidate and silently corrupt tablet
  placement the moment it's picked (caught by `tests/control_only.rs`
  going bimodal — see `docs/engineering-lessons.md`).
- **Orphan-member auto-reclaim sweep (ADR 0040)**: the mechanism itself
  lives entirely in `animus-control` — see that crate's `CLAUDE.md`. This
  crate's whole contribution is plumbing the `orphan_sweep_after: Duration`
  knob from a config/CLI flag (`--orphan-sweep-after SECS`) down to
  `RaftNode::start_with_orphan_sweep_after` — `Duration::ZERO` disables the
  sweep outright; every existing entry point keeps its exact signature,
  defaulting internally to `animus_control::node::DEFAULT_ORPHAN_SWEEP_
  AFTER` (10 minutes). Only meaningful on a mode that runs a local control
  `RaftNode` (every mode except `data`). `/admin/raft`'s per-member view
  carries a `has_activated` field alongside `believes_alive`; the Overview
  dashboard appends "(never activated)" for a `Down` member with
  `has_activated: false`.
- **Control-plane membership change (ADR 0037)**: `ClientCtx::
  admin_add_control_member`/`admin_remove_control_member` (`lib.rs`) grow/
  shrink the control group's *live* `RaftCore` config at runtime —
  local-control-leader-only, **not** relayed, **not** in
  `is_relayable_command` (the underlying primitive is `RaftNode::
  change_membership`, not a `MetaCommand` proposal, so only a genuine
  control-group voter's own in-process handle can call it). `POST
  /admin/control/member/{add,remove}` + `GET /admin/control/members`;
  `animus admin control-{add,remove,grow}`. This crate's own contribution
  on top of the `animus-control` primitive: **Remove** has a genuine
  survivor-liveness guard living here, not in the core — `admin_remove_
  control_member` refuses if the *resulting* live voter count would fall
  below a majority (via `RaftNode::control_peer_believed_alive`), pointing
  at a `force: bool` parameter (`--force`), deliberately independent of
  `decommission --force-control-remove` (which only means "run
  `control-remove` as part of decommission," never "skip its safety
  checks"). See ADR 0037 (and ADR 0040's amendment on it) for the full
  design, and `docs/engineering-lessons.md` for the id-space-mismatch and
  self-registration/admin-action-clobber war stories. **This guard's own
  post-election gap (issue #923, ADR 0037's 2026-09-16 amendment)**: right
  after a leadership transfer, the guard could refuse a removal that names
  a perfectly alive original voter "apparently dead," because `become_
  leader`'s per-peer `last_contact` seed (a courtesy timestamp, not a
  genuine ack) aged out after the same steady-state `CONTROL_PEER_
  LIVENESS_TIMEOUT` a real ack would, and a fresh leader's first real
  heartbeat round can legitimately take longer than that under the load a
  leadership change itself creates. Fixed in `animus-control` (`RaftCore::
  leader_since` + `CONTROL_LEADER_TAKEOVER_GRACE`, node.rs) — nothing in
  this crate's own guard code changed, only the liveness signal it reads.
  **`admin_add_control_
  member`'s "already registered?" gate must check `Metadata::node_addrs`,
  never `members` alone, and must bound-wait for this leader's own
  `engine_applied_index() >= commit_index()` before reading either
  (issues #406/#450)**: a control-only registration never claims `members`
  by design (the bullet above), so gating on `members` alone made the
  "genuinely unclaimed" branch run on *every* call for this node shape,
  re-deriving a `NodeAddrs` from a `metadata_cached()` snapshot that can be
  lagging this leader's own already-committed Raft log (ADR 0038's async
  apply task) — a permanent CAS collision, or worse, a durably blank
  address book if the malformed guess won the race. See
  `docs/engineering-lessons.md`'s matching entry for the full account,
  including why the `node_addrs` gate fix alone (without the wait) still
  measurably collides. **The bound-wait alone is still not sufficient
  (issue #712, fixed)**: it's a single checkpoint, so under real host
  contention the apply task can simply not have caught up by the time its
  own bound timeout expires, and the fallback branch's malformed proposal
  is then *deterministically* doomed (Raft log order guarantees the
  target's own real self-registration applies first, so the collision this
  produces is not a timing fluke to wait out — it already happened). Fixed
  by letting an operator-supplied (non-minted) id retry, at the *same* id,
  up to `MAX_CLAIM_REFRESH_ATTEMPTS` (3) on a `Collision` — a `Collision`
  verdict is itself backed by `register_node`'s own `metadata_fresh()`
  read, so the very next loop iteration's re-derive is provably no longer
  stale, and a race against the target's own now-applied self-registration
  resolves as an idempotent no-op within one extra attempt; a genuine,
  permanent conflict still fails loudly, just after a small bounded delay.
  See `docs/engineering-lessons.md`'s amendment on this same entry for the
  full before/after reproduction numbers. **Self-removal's
  leadership-transfer arm is one-shot, not auto-retried (issue #405)**:
  `admin_remove_control_member`'s `node == my_id` branch calls
  `RaftCore::transfer_leadership` exactly once — if the target's
  `peer_match` hasn't caught up to `commit_index()` at that precise
  instant (plausible right after a runtime `control/member/add`, since
  ordinary background churn — a liveness `UpsertMember`, a placement
  reconcile — can keep advancing `commit_index`, worse under load), the
  call returns a `409` indistinguishable, by status code alone, from
  "armed, but the target took the full internal poll to step up." Every
  refusal this action can return says "retry" for exactly this reason —
  a caller (a human operator, or a test standing in for one) must retry
  the **whole call**, not just wait on the side effect; see
  `crates/animus-control/CLAUDE.md`'s "Leadership transfer" entry and
  `docs/engineering-lessons.md`'s issue #405 entry for the full mechanism
  and `tests/heartbeat_live_destinations.rs`'s fix.
- **`POST /admin/control/transfer {"to": <node id>}` (ADR 0020/0037,
  roadmap U-05, 2026-09-05; contract fixed 2026-09-07, issue #688)** — a
  standalone leadership-transfer route, beside
  `admin_remove_control_member`'s own internal self-removal transfer arm
  above: `ClientCtx::admin_transfer_control_leadership` lets an operator
  move control-plane leadership without also removing a voter. Same
  local-control-leader-only, not-relayed discipline as every other
  `control/member/*` action; idempotent if `to` already leads, refused if
  `to` isn't a current voter, otherwise arms `RaftCore::transfer_leadership`
  and polls (bounded by the same `CONTROL_TRANSFER_POLL_TIMEOUT` the
  self-removal arm uses). **`200` means `to` is genuinely the observed
  leader, not merely "this node stepped down" (issue #688, a second
  failure mode #671 left standing)**: while a transfer is armed the old
  leader keeps heartbeating every peer and steps down on **any**
  higher-term vote, not only the target's — under real scheduling jitter a
  *third* voter's own election timer can lapse on the same late heartbeats
  and win the election before or instead of the named target, so
  "stepped down" alone is not proof the transfer completed. The poll now
  reads this node's own live `RaftCore::leader()` belief (which keeps
  updating after step-down) until it names `to` specifically: `200` only
  once it does; a **new, distinct `409`** naming the actual stable leader
  if this node stepped down but a *different* voter is now leading (the
  caller must retry the whole `POST` against that node's own admin port —
  this node's `RaftCore` can arm nothing once it isn't the leader); the
  original arm/timeout `409` ("did not complete within Ns; retry") if the
  poll runs out with no leader observed at all. `animus admin
  control-transfer <admin-addr> <node-id>` is the CLI form — it prints the
  server's JSON verbatim, so the new refusal text surfaces there
  unchanged, no CLI-side change needed. Regression: `tests/
  admin_endpoint.rs::admin_control_transfer_moves_leadership_to_the_named_node`/
  `admin_control_transfer_on_a_follower_is_refused` — both now retry the
  whole `POST` (re-resolving the current leader) on the new 409, per the
  fixed contract, rather than asserting on a single accepted attempt. See
  `docs/engineering-lessons.md`'s issue #688 entry for the general lesson
  (a "stepped down" signal is not "target elected"; a handoff route's
  success criterion must be the positive end state).
- **The CP group is durable by default** — and since ADR 0050 Train B rung
  1, **each hosted tablet gets its OWN private `LsmEngine`** (filename
  prefix `tablet_lsm_prefix(t)` = `db-t{t}-`; the trailing `-` keeps
  `db-t5-*` from prefix-matching `db-t51-*`), opened/probed/destroyed by
  the reconciler through `host::EngineFactory` (`LsmTabletFactory` here).
  The node's own `LSM_PREFIX = "db-"` engine now backs **only** the
  control plane's system keyspace (ADR 0038). Files use flat filename
  prefixes, not subdirectories (`ProdEnv`'s disk doesn't create
  intermediate dirs). Idle per-tablet engines cost ~1 KB RSS each and
  spawn nothing (`animus-storage/tests/idle_engine_cost.rs` — the ADR
  0050 gating measurement). Node-start entry points are async+fallible
  (`io::Result`).
- **`Node::shutdown()` is a graceful teardown** — aborts the listener tasks and
  `ProdEnv::shutdown()`s the node's one internal env, freeing all six ports
  on a combined/data-only node (ADR 0040 PR1's `internal`/`client`/`dynamo`/
  `admin` stride, plus ADR 0047's `intra` and ADR 0052's `console` — the
  pre-ADR-0040 stride was six too, but split across two role envs instead of
  one node/one port-block; a control-only node frees four, since it never
  binds `dynamo`/`console`) so a replacement can rebind
  the same addresses/dir. Dropping a `Node` without it leaves tasks running.
  **It's fire-and-forget (`abort()` then return), not a guarantee those ports are
  free the instant it returns** — see `animus-env/CLAUDE.md`'s `ProdEnv::shutdown()`
  entry. A same-address restart needs **`Node::shutdown_and_wait()`** (aborts, then
  waits for every task to actually finish) or, more commonly, just
  `shutdown_graceful()` — which now ends in `shutdown_and_wait` rather than the
  plain `shutdown` — so every existing restart test got this fix for free without
  a test-file change. This was the actual root cause of the
  `full_split_cluster_restart_recovers_metadata_and_data` flake under `cargo test
  --workspace`; see `docs/engineering-lessons.md`'s "abort() is a request, not a
  guarantee" entry.
- **Every path that abruptly stops a node's driver tasks — bare
  `shutdown()`/`shutdown_and_wait()`, and dropping a `Node` that was never
  explicitly shut down — first latches every hosted CP group's `halted`
  flag via `ClusterEdgeState::halt_hosted_cp_groups`** (issues #282/#279):
  `animus-cp-data`'s WAL/apply I/O tolerance (`persist_wal`/`flush_pending`)
  hard-panics on a live I/O error and only tolerates one while a group's
  `halted: AtomicBool` is set, and that flag used to latch **only** on the
  graceful path (`shutdown_graceful` → `shutdown_all_cp_groups`) — a bare
  kill (the doc-blessed fault-injection idiom above) or a panicking test's
  `Vec<Node>` unwind (`Node` had no `Drop` impl at all) could abort a
  driver mid-I/O with `halted` still `false`, turning a routine kill/panic
  race into an unconditional panic indistinguishable from a genuine live
  durability fault. `halt_hosted_cp_groups` is cheap and safe to call from
  anywhere, including `Drop` (it bottoms out in `RaftKvNode::shutdown`, a
  plain `AtomicBool` store plus two `Notify` wakes — no I/O, no `.await`,
  no runtime dependency). **`Drop for Node` latches and nothing else** —
  it deliberately does not abort tasks or tear down envs, so the "dropping
  a `Node` without `shutdown()` leaves tasks running" behavior two
  paragraphs up is unchanged; only the durability assert those still-live
  tasks can now safely race against an eventual abrupt stop is fixed.
  Regression: `halted_shutdown_tests` (in-crate, `cargo test -p animusd
  --lib`) and `animus-cp-data`'s
  `tests/shutdown.rs::a_halted_followers_incoming_write_tolerates_a_wal_fault_with_no_panic`.
- **A merged-across-nodes admin view must carry each item's own identity** —
  `/admin/raftkv`'s `CpRaftView::node` carries the real hosting node id because the
  dashboard merges every node's response; the answering server isn't a reliable
  attribution once combined.
- **`/admin/raftkv` is POLLED, so its default must not materialize
  (2026-08-19).** The Console fetches it from every node on its auto-refresh
  interval (5s default), so `key_count`/`byte_size` are the cheap
  `CpGroup::approx_key_count`/`approx_bytes` estimates — the very counters
  `auto_split_loop` gates on, so the Tablets view's over-threshold pills
  agree with the trigger that will fire. `?exact=1` selects the old
  materializing `local_pairs` path for one deliberate look. It used to
  materialize unconditionally: on a 20,000-row table mid-split, polling the
  route every 3s inflated the split's own build ~9x (41.8s vs 4.5s) — an
  observer that perturbs what it observes. `key_count` is `None` on the
  memory backend (no cheap counter) and `approx_bytes` is base-scoped (ADR
  0034) where the exact sum spans every kind — both documented on
  `CpRaftView`'s fields. Regression:
  `tests/admin_endpoint.rs::admin_raftkv_default_does_not_materialize_the_dataset`,
  metering `storage_sstable_block_reads` rather than wall clock. Any new
  O(dataset) admin read needs the same question asked of it (ADR 0020's
  2026-08-19 amendment).
- **`CpRaftView.voter_history` (issue #596)** — every distinct voter
  configuration this replica's group has adopted, in adoption order, each
  entry a sorted `Vec<String>` of node ids (`CpGroup::voter_history()`
  forwarding to `RaftKvNode::voter_history()`, see `animus-cp-data/
  CLAUDE.md`'s matching entry for the recording mechanism). A pure
  diagnostic like `quiesced`/`learners` above — building this view never
  wakes a quiesced group, and it costs nothing extra to poll since the
  underlying ring is already maintained per consensus-loop iteration
  regardless of who reads it. Exists so a caller doesn't have to reconstruct
  a transient intermediate configuration from an external poll that can
  race a fast reconciler shut — see `split_placing_two_replica_diff_e2e.rs`'s
  own entry below for the incident this closes.
- **CP writes need no client-assigned version — but the MVCC version is a
  packed HLC commit timestamp, NOT the Raft log index (stale text corrected
  2026-08-19).** ADR 0018 §2/PR2 (2026-08-11) retired the interim
  `version_floor`-scaled Raft-index scheme; every mutating `KvCommand`
  carries a leader-minted `ts: HlcTimestamp`, and the engine version at apply
  is `hlc::pack(ts) = (wall_ms << 20) | logical` (`animus-cp-data`'s
  `hlc.rs`, `KvCommand`'s own doc comment). Per-key LWW still reproduces the
  agreed order — commit order and HLC order coincide within one group
  (`assert_ts_monotonic`) — but **a group's `engine_applied_index()` (a Raft
  log index: single/low-thousands under any real workload) is not
  comparable to a row's packed-HLC version (wall-clock milliseconds shifted
  left 20 bits: astronomically larger) — never substitute one for the
  other as a version floor/ceiling.** Caught investigating the split
  driver's `bulk_version_floor` pre-pass (`index_drain.rs`): the tempting
  "skip the version-floor scan, read `engine_applied_index()` instead"
  optimization is unsound both ways — using a log index as the floor
  systematically under-filters (every real row's HLC version dwarfs any
  plausible index, so the final image would degenerate back into the
  unfiltered whole-table re-ship rung 8 fixed) — a known regression bought
  for no saved scan. The two are simply different value spaces and neither
  bounds the other, which is the rule to remember; note this driver still
  runs only over `ProdEnv` in production (nothing in the split-build path
  is reached by the `SimEnv` `ClientCtx` harness below — see that
  section), so simulated-clock reasoning does not apply to it either way.
  No code changed; the pre-pass scan stays.
- Several gotchas here are instances of cross-cutting lessons — port-TOCTOU
  bring-up retries (`support::restart_same_addrs`), "a flaky `ProdEnv` test is a
  real bug", restart-test discipline (poll for catch-up, not leadership),
  converged-or-timeout polls for eventual properties, retry loops distinguishing
  never-accepted from accepted-unconfirmed. See the **engineering-lessons log
  (root `CLAUDE.md`)** for the general form of each.

## SimEnv `ClientCtx` harness (ADR 0061 Phase C's closing rung)

`lib.rs`'s `simenv_client_ctx_tests` (an in-crate `#[cfg(test)] mod`, run via
`cargo test -p animusd --lib`) is this crate's **first** `SimEnv`-driven
test: it constructs a real `ClientCtx<SimEnv, _>` — the production struct
`ClientCtx<E: Env = ProdEnv, R: RelayClient = AnimusdRelayClient>`
instantiated at `E = SimEnv` — and drives a genuine write + read through its
own `cp_kind_write_raw`/`cp_get` methods, deterministically and
seed-reproducibly, with no sockets and no `ProdEnv` anywhere in the run.
This is what makes the seventh 2026-08-28 ADR 0061 amendment's claim ("a
`ClientCtx<SimEnv>` can be constructed and driven in `animusd`'s own tests")
true rather than an unverified assertion — see that amendment, and its
eighth-amendment follow-up, for the full account of what this rung found.

**What it constructs.** One `Simulator`, a one-voter control `RaftNode<
SimEnv>` (node 0), a one-voter CP data-plane `RaftKvNode<SimEnv,
MemoryEngine>` (node 1, tablet 1, a whole-ring `StorageScope`) registered
into a real `ClusterEdgeState<SimEnv>`, and a real `ClientCtx<SimEnv,
NeverRelay>` struct-literal built from those handles plus placeholder
`AdminInfo`/routing-table/metrics fields. `NeverRelay` is a zero-sized
`RelayClient` implementor whose `relay` always returns
`ClientResponse::Error(..)` — sound because this fixture is single-node and
its one tablet is always led locally, so nothing in the paths this harness
drives ever needs to relay. `data: None` (no `DataRole`) is deliberate, not
a shortcut — see "What it cannot drive" below.

**Why an in-crate `#[cfg(test)] mod`, not `tests/*.rs`.** `ClientCtx`'s own
fields, `ClusterEdgeState::register_raftkv`, `CpGroup`, and `AdminInfo` are
all private to this crate. Rust's privacy rule ("visible in the defining
module and its descendants") lets a child module of `lib.rs` construct every
one of them exactly as they already are; an external `tests/` file could
only reach them by widening several types' visibility for no reason beyond
"an external file wants to construct them once." **This rung widened no
visibility at all** — the same precedent `confirm_futility_tests`/
`kind_batch_signal_tests` already set in this file.

**What it can drive.** `cp_kind_write_raw` and `cp_get` — the *exact*
methods `handle_request`'s `ClientRequest::Put`/`Get` arms call in
production. The harness calls them directly rather than through
`handle_request` itself, because `handle_request` (and
`dynamo::marker_batch_write_raw`, the thin wrapper the real `Put` handler
goes through) are both hardcoded to `&ClientCtx` = `ClientCtx<ProdEnv,
AnimusdRelayClient>` and so cannot be called with a `SimEnv` context at all
— they simply never needed a second type parameter before this rung, and
genericizing them is not needed to prove this rung's claim (see "Not yet
generic" below). Driving `cp_kind_write_raw` exercises the real
route → propose → confirm loop, including the wake-on-apply confirm wait
(`write_path::wait_applied_past`, `CP_CONFIRM_POLL_MAX`'s forced-recheck
cap — see the confirm-loop entry above); `cp_get` exercises the real
route → local-resolve loop. Both are spawned onto `ctx.env` and driven with
`Simulator::run_for` (never `block_on` — see the gotcha below), following
the corpus's converged-or-timeout idiom rather than a fixed-deadline assert.

**What it cannot drive, and why (read before extending it) — two separate,
precisely located blockers, neither introduced by this rung:**

- **Schema DDL (`ClientCtx::propose_schema`, and therefore
  `provision_tablet`, `trigger_split`, `drop_table*` — every DDL path).**
  `propose_schema`'s local-propose fast path reads `ClusterEdgeState::
  control: Arc<Mutex<Vec<RaftNode<ProdEnv>>>>` — a field that is
  concretely, permanently `ProdEnv`-typed regardless of the enclosing
  `ClientCtx<E, R>`'s own `E` (see that field's own doc: `ControlHandle`
  in `animus-node::control_handle` deliberately carries no `propose`
  method at all, "because proposing is inherently a local-Raft-log
  operation," and every proposal instead goes through this concrete
  handle). This is a **pre-existing, deliberate design choice** the ADR's
  own C3c rung already documented, not a gap this rung introduced or could
  route around without inventing a capability trait purely to make DDL
  sim-drivable — exactly the "contorted trait" failure mode the second and
  fourth 2026-08-28 amendments warn against. The harness's fixture
  (`seed_schema`) works around it the honest way: it proposes
  `CreateTableSchema`/`CreateTablet` directly on the control `RaftNode`,
  bypassing `ClientCtx` entirely for setup — the identical thing
  `animus-node/tests/index_backfill_sim.rs` already does for the same
  reason.
- **`ClientCtx::segment_store`/`backup_store`'s `SegmentStoreHandle`/
  `BackupStoreHandle`.** Both hardcode `FsSegmentStore`/
  `ClusterSegmentStore<ProdEnv, FsSegmentStore>` regardless of the
  enclosing `ClientCtx<E, R>`'s `E` (`animus-env`'s `prod` feature is
  unconditionally on for this crate, so `FsSegmentStore` genuinely exists
  here — the blocker isn't C0's feature gate, it's that neither handle
  type takes an `E` parameter at all). **W-10 moved these two fields off
  `DataRole` onto `ClientCtx` itself** (provisioned on every node shape,
  including control-only — see `ClientCtx::segment_store`'s own doc), so
  unlike every other `DataRole` field this harness's fixture can no longer
  dodge them via `data: None` — every `ClientCtx` construction, generic
  `E` included, now needs a real value for both. The fixture (below) works
  around this the same way it already dodges the schema-DDL blocker above:
  `SegmentStoreHandle::Fs`/`BackupStoreHandle::Fs` are the one variant of
  each enum that carries no `E`-typed (or any `ProdEnv`-typed) state at
  all — `FsSegmentStore::new` doesn't touch the filesystem or any `Env`
  until `put`/`get`/`delete` is actually called — so a placeholder `Fs`
  value satisfies the field without needing `ProdEnv` or touching disk;
  `single_node_ctx`'s own doc has the detail. Only the **`Cluster`**
  variant is the genuine blocker: neither `cp_kind_write_raw` nor `cp_get`
  ever reads `ctx.segment_store`/`ctx.backup_store` at all (verified by
  reading both call chains, not assumed), so this rung never needed a real
  `Cluster`-backed handle to prove its claim. Any future extension that
  needs a genuinely working (not placeholder) store handle under `SimEnv`
  (the segment janitor, the backup/PITR capture-and-reclaim loops) hits
  this blocker first — it would need a `SimSegmentStore`-shaped
  `SegmentStoreHandle`/`BackupStoreHandle` variant, which doesn't exist in
  this crate (ADR 0043 §A7b's `SimSegmentStore` is `animus-cp-data`'s own
  sim-corpus concern, never reached from here).

**Not yet generic, also worth knowing before extending this harness**:
`handle_request` and `dynamo::marker_batch_write_raw`/
`kind_write_item_at_leader`'s *callers* in `dynamo.rs` stay hardcoded to
`&ClientCtx` (`E = ProdEnv`) — only the five split modules
(`schema`/`read_path`/`write_path`/`txn_coordinator`/`forwarding`) and a
handful of `lib.rs`-resident crate-wide accessors
(`effective_metadata`/`data`/…) are `E`-generic today (`data_opt` no
longer exists, W-10 — see this file's own entry above). Driving
the DynamoDB wire-shaped write path (`cp_kind_write_item`, which *is*
already `E`-generic in `write_path.rs`) under `SimEnv` is reachable in a
follow-on rung once a `SimEnv`-safe `DataRole`/store-handle pair exists; driving
`handle_request`/`dynamo.rs`'s handlers themselves is a larger, separate
genericization this rung did not attempt.

**Gotchas hit standing this up:**

- **`futures::executor::block_on` does not work over a `SimEnv`-driven
  future — it hangs.** `cp_kind_write_raw`/`cp_get` both potentially
  `.await` an `env.sleep()` (the confirm-poll backoff, the route-wait
  retry loop); nothing advances `SimEnv`'s virtual clock or fires its
  timers except `Simulator::run_for`/`run_until` stepping the simulator's
  own cooperative executor. The correct shape — the same one `animus-
  cp-data/CLAUDE.md`'s own "Linearizable reads are async... drive them as
  spawned tasks + `run_for`" rule already names — is `env.spawn_task(fut)`
  capturing the result into a shared `Arc<Mutex<Option<T>>>` slot, then
  `sim.run_for(bound)`, then read the slot back out
  (`spawn_and_capture`, this module's own shared helper).
- **A method call's receiver borrow and a later argument's move of the
  same struct conflict.** `ctx.env.spawn_task(async move { ...
  ctx.cp_kind_write_raw(..) })` does not compile: the receiver expression
  `ctx.env` borrows `ctx` for the call, and the `async move` block later
  in the same expression tries to move the whole `ctx` — clone `ctx.env`
  into its own local binding *before* constructing the future that moves
  `ctx`, mirroring `animus-node/tests/index_backfill_sim.rs`'s own
  `let loop_env = node.env().clone(); loop_env.spawn_task(..)` idiom.
- **`clippy::unusual_byte_groupings` fires on a hand-picked hex seed
  literal** (`0x51_4E_0001`, meant to spell "SimEnv" loosely in hex,
  grouped in 2-digit chunks) — clippy wants hex digits grouped in **fours**
  from the right (`0x514E_0001`). Caught by the full `-D warnings` gate,
  not by `cargo test` (which doesn't run clippy) — a reminder that a green
  `cargo test` does not imply a green `cargo clippy` for a freshly written
  sim test.
- **`cargo clippy -p animusd --all-targets --all-features` does not pay
  this crate's disk cost the way `cargo build`/`cargo test` with the same
  flags does.** Clippy checks every target (including the ~100 files in
  `tests/`) without linking full binaries, so it stayed under a few GB of
  target-directory growth for this whole crate — safe to run as the actual
  gate 2 command from the disk-discipline section above, unlike `cargo
  build -p animusd --all-targets`, which is exactly what fills the disk.

### C3d landed: `two_node_relay_tests`, a real two-node relay smoke (ADR 0061)

The blocker this section's own "What it cannot drive" list did **not**
name — because it wasn't a gap in this harness, it was simply the next
rung — is closed: `ClientCtx<E, R>` now carries a `relay: R` field, and
`forward_to_tablet_leader`/`ClientCtx::relay`/`read_path.rs`'s
`relay_stale_read`/`schema.rs`'s `propose_schema` broadcast fallback all
call `self.relay.relay(..)` instead of the free `relay_request`/
`relay_request_with_timeout` functions directly. `animus_node::
sim_relay::SimRelayClient<E: Env>` is the sim-only, `Network`-backed
implementor this buys — see that module's own doc (`animus-node/
CLAUDE.md`'s own entry, and ADR 0061's 2026-09-04 amendment) for the
stream allocation, the `addr == NodeId::to_string()` convention, and the
`req_id`-correlated wire shape.

`lib.rs`'s `two_node_relay_tests` (a sibling `#[cfg(test)] mod` to
`simenv_client_ctx_tests`, same in-crate-for-private-handles reason) is
the proof this actually works end to end: two `ClientCtx<SimEnv,
SimRelayClient<SimEnv>>`s on two distinct `SimEnv` node ids, sharing one
control `RaftNode<SimEnv>` (`Arc`-backed clones, so both see the identical
replicated `Metadata` with no propagation delay) but each with its own
`ClusterEdgeState` — node A hosts the sole tablet replica, node B hosts
none. Node B's `cp_kind_write_raw`/`cp_get` calls resolve `CpRoute::
Forward` and carry the request to node A over a real `SimRelayClient`
wire; node A's own relay server (`relay_a.serve(..)`, closed over a clone
of `ctx_a`) answers through `forwarding::handle_relayed_request` — the
same `E`/`R`-generic dispatcher production's own `handle_request`
delegates its `Status`/`Forwarded`/`ProposeSchema` arms to. A third,
direct `cp_get` on `ctx_a` confirms the write landed on node A's own
engine, not merely echoed back through the relay's own bookkeeping.

**What this still does not drive, unchanged from the blocker above**:
`ClientCtx::propose_schema`'s *local-propose fast path* is still
`ProdEnv`-locked (`ClusterEdgeState::control`'s own concrete typing) —
`two_node_relay_tests` seeds schema the same way `simenv_client_ctx_tests`
does, proposing directly on the shared control `RaftNode`. What changed is
that `propose_schema`'s *relay* branches are now genuinely reachable
(under `SimEnv` they're the only branches that can ever fire, since the
fast path's own field structurally can't hold a `SimEnv` handle) — this
rung's own smoke doesn't happen to call `propose_schema` at all, so it
doesn't exercise that specific path, but nothing about the relay seam
itself blocks a follow-on test that does.

### Shared `sim_*` helpers: `sim_support.rs`

`#[cfg(test)] pub(crate) mod sim_support;` (`src/sim_support.rs`) is the one
home for a helper that several `sim_*` files used to carry byte-identical
copies of: `env_seed` (the `ANIMUS_SEED` replay override), `json`,
`poll_until` (100 ms virtual-time steps; **not** the private
`SimCluster::poll_until`, a different method with a 50 ms step), the
single-hash-key `create_table`/`create_table_via_wire` pair, the
catalog-reading `first_tablet`/`tablet_of`/`tablet_of_table`/`leader_of_table`,
the GSI helpers (`index_status`, `await_gsi_query`, `converge_gsi_active`),
`spawn_driver_ticks` (with `Tick`), `panic_message`, `error_type` and
`put_body`. The older "per-file-fixture convention" (copy a small fixture into
each file rather than reach into a sibling) is **superseded for these**: import
from `sim_support`, do not re-declare. The rules for adding to it:

- Move a helper only when two or more copies are identical (diff the bodies; a
  path-only difference such as `animus_tablet::TabletId` vs `TabletId` counts as
  identical). A copy that differs in a key name, an assertion, a message or a
  step stays local to its file, because those are part of a scenario's
  seed-reproducible schedule and failure text.
- Where two differing bodies share a name, `sim_support` keeps both under
  distinct names (`create_table_pk_via_wire`, `leader_of_sole_tablet`,
  `error_type_lenient`) and the caller imports the second `as` the old name, so
  no call site changes.
- A helper that is an inherent method on a file-local type (e.g. the corpus
  recorders' `fresh_value`) is not a shared candidate.
- The corpus cell expansion (`ANIMUS_SEED` replay, depth, cell filter) lives in
  `animus_test::corpus::corpus_cells`; each corpus passes its own two env-var
  names.

### `SimCluster`: the multi-node generalization (ADR 0061 rung D1)

`sim_cluster.rs`'s `SimCluster` (declared `#[cfg(test)] mod sim_cluster;`
from `lib.rs`, kept in its own file — unlike `simenv_client_ctx_tests`/
`two_node_relay_tests` above — purely so `lib.rs` doesn't keep growing;
same descendant-of-the-crate-root privacy property, so `ClientCtx`'s
private fields are still reachable with no visibility widened) is what
those two harnesses generalize to: an N-node cluster with a real
**multi-voter** control `RaftNode<SimEnv>` quorum (every node id is a
voter, `animus-control/tests/control_raft.rs::cluster`'s own shape — not
`two_node_relay_tests`' single-voter/shared-`Arc` stand-in), a
`SimRelayClient<SimEnv>` per node with rung C3d's generic relayed-request
dispatcher installed, and a `ClientCtx<SimEnv, SimRelayClient<SimEnv>>`
per node whose `client_route`/`intra_route` name every node id up front
(the whole node set is known at construction, so no
`route_sync_loop`/`intra_route_sync_loop` equivalent is needed).

**Public surface**: `SimCluster::new(seed, nodes, replication)`;
`create_table(table)` (this cluster's own default replication factor) /
`create_table_with_replication(table, replication)`; `tablet_of(table)`;
`put`/`get`/`delete`/`scan` (each takes a plain `u64` node index — see
below — and issues the op from that node's own `ClientCtx`, returning
`Result` rather than panicking, since several scenarios expect a failure);
the fault surface `crash`/`restart`/`partition`/`heal_all`/`run_for`
(mirroring `raftkv_linearizable.rs`'s own `Nemesis::apply` shape); and
`leader_of(tablet) -> Option<NodeId>`/`leader_index_of(tablet) ->
Option<u64>`/`metadata(node)`/`node_count()`/`seed()` for assertions.

**A node is addressed by a plain `u64` index (`0..nodes`), never a
`NodeId` directly** — `nid(n)` encodes as the literal string `"n{n}"`
(`animus-env::nid`'s own implementation), so round-tripping a `NodeId`
back through `.to_string().parse::<u64>()` to recover a usable index
fails outright (found live building this rung's own tests — every
`leader_of(..).to_string().parse()` call site had to become
`leader_index_of(..)` instead, a plain accessor that never goes through
`NodeId`'s own `Display` at all). `leader_of` still hands back a real
`NodeId` (matching the ADR's own suggested signature, and useful for a
caller comparing against `Metadata`), but every other method on this
fixture takes and expects the plain index.

**Design decisions** (see the ADR's own 2026-09-05 amendment for the full
account, including what a follow-on corpus rung still needs):

- **Tablets are hosted by a real per-node `animus_cp_data::host::
  Reconciler` (ADR 0061 rung D4 PR 1, closing issue #715).** `SimCluster::
  new` builds one `Reconciler<SimEnv, MemoryEngine>` per node (its own
  `MemoryTabletEngines` engine registry, `on_host`/`on_teardown` hooks
  mirroring hosting changes into that node's `ClusterEdgeState` — the
  identical read-only-mirror discipline `animusd`'s own production node
  assembly uses) and spawns a driving task (`spawn_reconciler_loop`) that
  ticks it on `metadata_watch()` wakes plus a fixed fallback, mirroring
  `animusd::tablet_host_reconciler_loop`'s own event-driven-with-fallback
  shape. **This replaced a D1-era hand-hosting design** — `create_table`
  used to build a `RaftKvNode<SimEnv, MemoryEngine>` directly on each
  chosen replica node and register it by hand, and a D3 PR 2a-era stand-in
  watcher (`spawn_policy_tablet_host_loop`) hosted a wire-provisioned
  tablet but never tore one down (the "reconciler hazard," below) — both
  are gone; the real reconciler is now this fixture's ONLY hosting path,
  for both hand-hosted and wire-provisioned tables alike.
- **DDL is still a control-plane-Raft bypass, for hand-hosted tables** —
  `create_table_with_replication` never calls `propose_schema`, proposing
  `CreateTableSchema`/`CreateTablet`/`MetaCommand::SetTabletPolicy`
  directly on the control leader's own `RaftNode` handle instead (the
  policy attachment is new since D4 PR 1 — the signal every node's real
  reconciler hosts a tablet off of; its own recorded RF is the caller's
  `replication` argument, not the wire path's fixed
  `MAX_REPLICATION_FACTOR`, preserving the "exactly N replicas on nodes
  `0..N`" contract). **`ClientCtx::propose_schema`'s local-propose fast
  path was `ProdEnv`-locked through rung C3d (which only made its *relay*
  branches reachable) — this changed in ADR 0061 rung D3 PR 2a**:
  `ClusterEdgeState<E>::control` widened from a fixed
  `Vec<RaftNode<ProdEnv>>` to `Vec<RaftNode<E>>`, and `SimCluster::new`
  now registers every node's own control handle onto its own edge, so
  `propose_schema`'s real leader-local fast path (and its non-leader relay
  branch, now genuinely exercised rather than a leader relaying to itself)
  both work under `SimEnv` — reached by `dynamo::create_table`/
  `delete_table` via the new `dynamo::dispatch_table_op`, not by this
  method directly. See that rung's own `CLAUDE.md`/ADR entries, below and
  in `docs/adr/0061-*.md`, for the full account.
- **`restart` is a true process restart on `MemoryEngine`, no longer a
  wipe** — `Simulator::stop` then a fresh `RaftNode::start` and a fresh
  `Reconciler` on the same node id. **Since ADR 0061 rung D4 PR 1 the
  fresh reconciler reuses the SAME `MemoryTabletEngines` handle** this node
  was built with — mirroring `reconciler_corpus.rs::Cluster::
  crash_restart`'s own "a durable engine survives a process crash"
  modeling — so a restarted node's own tablet data is no longer wiped
  (a deliberate behavior change from the pre-D4 restart, which always
  built a brand-new `MemoryEngine::new()`). Recovery either way is via
  ordinary peer catch-up/chunked `InstallSnapshot`, never a local WAL
  replay (this tier has no durable engine to replay). `crash` (mute, tasks
  stay alive) is the separate, cheaper fault this restart is not a
  substitute for.
- **Always `start_hosted` with `stream = tablet.0`, never `start_scoped`**
  — a real `host::Reconciler` (see `animus-cp-data/CLAUDE.md`'s own host
  module entry) already follows this discipline in production, and this
  fixture's `create_table_with_replication` can host more than one table's
  tablet on overlapping node sets (scenario 5 does exactly this) —
  `start_scoped` pins every group to `PRIMARY_STREAM`, which would
  cross-talk two tablets sharing node ids (the exact bug `animus-test/
  CLAUDE.md`'s stream-corpus entry documents finding in its own harness).
- **Every op takes a `u64` node index and issues from that node's own
  `ClientCtx`**, so a non-hosting/non-leader node's op genuinely exercises
  `forward_to_tablet_leader`/`cp_serve_forwarded` over the real
  `SimRelayClient` wire, not merely a local call.

**Five scenarios ship with it** (`sim_cluster::tests`, seed-parameterized):
a leader write reading back consistent from every node including a
forwarding non-leader (plus a `scan`/`delete` pass); a write from a node
hosting no replica at all (RF < node count); crash-the-leader → write
through a survivor → restart → converge (a converged-or-timeout retry
loop, `poll_until_get_eq`, never a one-shot assert); a 1-node minority
partitioned off cannot ack, the majority side still succeeds, and the
minority catches up after `heal_all`; and a second `create_table` after
the first, with both tables independently writable/readable.

**Still `ProdEnv`-only**: `SegmentStoreHandle`/`BackupStoreHandle`'s
`Cluster` variant (this fixture only ever uses the `Fs` placeholder —
nothing it drives reads either field). **No longer `ProdEnv`-only, since
ADR 0061 rung D3 PR 2a**: `ClientCtx::propose_schema`'s local-propose fast
path (see the bullet above) and a real `DataRole` (`sim_cluster_dynamo.rs`,
D2 PR 1, gave every node a real one — `data: None` was this rung's own
original shape, not the current one).

**A GSI's own hidden table is materialized on demand via `SimCluster::
drain_gsi` (ADR 0061 rung D3 PR 3b) — closing the PR 3a gap this bullet
used to describe.** `create_table` proposes a declared index's
`CreateTableIndex` schema-catalog entry (since PR 3a, base table or not),
but the hidden `<base>$<index>` table's own tablet is still minted
lazily, only once something drains a row into it — in production, the
first tick of `index_drain::change_consumer_loop`'s GSI-drain arm;
`SimCluster` still never spawns that loop at all (this section's own
"hand-hosted, not reconciler-hosted" bullet). PR 3b's `drain_gsi(node,
table)` (`sim_cluster.rs`) is the fixture-side stand-in: for every tablet
`node` both hosts and leads whose `Metadata` row names `table`, it
recomputes `gsis` the identical way the production loop does and calls
`index_drain::drain_tablet` directly (widened to `<E: Env, R:
RelayClient>` for exactly this reuse — a pure signature change, no
behavior change, since every callee it and its private helper
`reconcile_partition` use was already generic), then drives the simulator
until the resulting `cp_kind_write_raw` calls commit. Two of the
production loop's own guards are replicated by hand (leader check,
hidden-table-name skip); `is_quiesced()`/`Building`-child skips are
**not** replicated — they are structurally unreachable here
(`SimCluster` never calls `enable_quiescence`, and never splits a table),
not merely untested, and a future rung that adds either capability to
this fixture would need to add the matching guard. Before a `drain_gsi`
call, `run_gsi_query`/`run_gsi_scan`'s own `!meta.has_table_tablet(&
index_table)` gate is still unconditionally true (not "the rows are
stale," "the table doesn't exist yet") — pinned by `sim_cluster_dynamo_
table_ops.rs::gsi_query_materializes_rows_after_a_drain` (renamed from
PR 3a's own `gsi_query_reads_empty_under_the_fixture_until_the_drain_
generalizes`, now a positive assertion: empty before the drain, populated
after). An LSI never needed any of this — its rows are written
synchronously in the same Raft entry as the base row (ADR 0041 §2), so
`SimCluster`'s hand-hosted/wire-provisioned tablets serve it immediately.
`SimClusterHandle::leader_index_of` also had to widen from scanning only
`create_table_with_replication`'s own hand-hosted-table bookkeeping to
scanning every node id — every `drain_gsi` caller's table is created
through the real wire, which never populates that bookkeeping at all; see
`docs/engineering-lessons.md`'s matching entry.

**Per-node roles (ADR 0061 rung L, C-12, closed).** `SimCluster` has one node
shape per index, tracked in a `roles: Vec<NodeRole>` field (`NodeRole` —
`crates/animusd/src/config.rs`, already production-shipped by ADR 0035, not
a new fixture-local type). [`SimCluster::new`]/`new_with_segment_janitor_
retention` are unchanged in signature and behavior — thin wrappers over the
role-aware [`SimCluster::new_with_roles`]/`new_with_roles_and_segment_
janitor_retention`, passing `vec![NodeRole::Both; nodes]`. `new_with_roles`
builds a `NodeRole::Control` node the way production's `BoundControlNode::
start_control_with` does: `data: None`, no `host::Reconciler`, no
`ttl_reaper_loop` (both genuinely data-role-dependent — nothing to host, no
engine to scan), and no fixture-only `heartbeat_loop` (a control-only node
is never registered into `Metadata::members` at all, so it has nothing to
heartbeat about — mirrors production's own doc for skipping that loop
verbatim). `backup_janitor_loop`/`segment_janitor_loop`/`index_backfill_
loop` and the control `RaftNode` itself still run exactly as on a combined
node, matching production (those three are control-plane-leader-gated, not
data-role-gated — W-10/ADR 0043 §A9).

**`NodeRole::Data` is first-class at construction since C-12 PR 3** —
`new_with_roles`'s own blanket "every node must run the control plane"
assert is gone, replaced by two narrower ones: at least one node must be
control-bearing (`Control`/`Both`), and `roles` must be **control-prefixed**
— every `Control`/`Both` entry before every `Data` one, so the control
voter set is always node ids `0..control_count` and `self.controls` (one
local `RaftNode<SimEnv>` per control-bearing node) stays a contiguous
prefix. A `NodeRole::Data` node is built exactly like [`SimCluster::grow`]
already builds its own grown one — the two constructors share the same
per-node loop set, factored so grow's own janitor gating stays correct
without duplicating it: `ControlHandle::Remote(RemoteControlClient::new(
control_seeds, ..))` dialing the cluster's own control-bearing node ids, a
real `host::Reconciler`, a `heartbeat_loop` targeting the control-bearing
prefix (never the whole node set — see the `all_ids`→`control_ids` fix
below), a `ttl_reaper_loop`, and `spawn_remote_mirror_sync_loop` (`SimCluster
::grow`'s own `SimEnv`-native long-poll mirror, unchanged). **Deliberately
never spawned on a `NodeRole::Data` node**: `backup_janitor_loop`/
`segment_janitor_loop`/`index_backfill_loop` — control-plane-leader-only,
and a `Remote` control handle can structurally never become control-plane
leader; verified directly against `BoundDataNode::start_data_with_growth`
(`lib.rs`), which spawns none of the three either. **This also fixed two
real, previously-latent gaps in `SimCluster::grow` itself**, found and
closed while factoring the shared construction path: `grow` used to spawn
`backup_janitor_loop` unconditionally on its own grown node (a harmless but
production-inaccurate permanent no-op) and never spawned `ttl_reaper_loop`
at all (production does, on every data-only node) — both fixed to match
`new_with_roles`'s own `NodeRole::Data` construction exactly; `grow`'s own
`segment_store` also switched from an inert per-node `Fs` placeholder to
the same shared `SimSegmentStore` every other node's `ClientCtx::
segment_store` already wraps.

**`SimCluster::restart` now dispatches purely on `node < self.controls.
len()`** (the control-bearing prefix's own length) instead of panicking
above that boundary: a node below it restarts control-bearing (`Local`
handle, unchanged from PR 2 apart from one fix below); a node at or above
it restarts data-only — whether it was minted `NodeRole::Data` at
construction or added later via `SimCluster::grow`, the two are
indistinguishable to this method, and both get a fresh `ControlHandle::
Remote`, a fresh mirror-sync loop, and every data-role loop it actually
owns (reconciler, `heartbeat_loop`, `ttl_reaper_loop` — never the three
control-plane-leader-only janitors, for the identical reason construction
skips them). **A real, previously-latent bug found and fixed along the
way**: a restarted control-bearing node's fresh `RaftNode` now takes
`control_ids` (the real control voter set) as its own membership, not
`0..self.nodes` — the old `all_ids` binding was harmless only as long as
every node ran the control plane, which stopped being guaranteed the
instant any `NodeRole::Data` node exists (at construction, since PR 3, or
via a pre-existing `grow` call); never previously exercised (no
`sim_cluster_growth.rs` scenario ever combined `grow` with a `restart` of
an original node). `SimCluster::crash` needed **no** change at all — it was
already fully role-agnostic (`self.sim.crash(nid(node))` mutes by node id,
independent of `self.controls`' own bounds or what tasks that id runs), and
`Drop for SimCluster`/`Simulator::shutdown` already tear down every node's
tasks — mirror-sync loop included — uniformly regardless of role; no new
`Weak`-handle/Drop-coverage extension was needed.

**Routing and DDL at a data-only node both needed no new code — verified by
tracing, not merely asserted.** `ClientCtx::resolve_cp_route`
(`forwarding.rs:162`) reads only `self.edge` and, on its fallback path,
`Metadata` — neither depends on `self.control` being `Local` or `Remote` —
so a `SimCluster` op issued from a data-only node's index forwards over the
real `SimRelayClient` wire exactly like any other non-replica-hosting
node's op already does, the identical "zero new rejection code" degrade
control-only nodes already established. `ClientCtx::propose_schema`
(`schema.rs:133`) is already fully `<E: Env, R: RelayClient>`-generic, and
its `Remote`-handle fallback tiers (an intra leader-address hint, then a
bounded broadcast over every known intra address) reach a control-bearing
node's own relay server the same way a genuine data-only deployment's join
dance would; `dynamo::create_table` (`dynamo.rs:4099`) never calls
`ctx.data()` at all, so DDL issued at a data-only node's own index commits
through its `Remote` handle with no widening needed either.

**`crates/animusd/src/sim_cluster_data_only.rs` is this PR's own test
module** (5 scenarios, pinned-seed + `_over_seeds`) — see its module doc
for the full account, including the two production ground-truth
corrections its own doc records against this rung's original plan
(`backup_janitor_loop`/`segment_janitor_loop`/`index_backfill_loop` do
**not** respawn on a data-only node's restart — verified against
`BoundDataNode::start_data_with_growth`, which spawns none of the three
either). **Still deferred, deliberately, by this PR**: the real ADR 0030/
0032 join dance — every data-only node here, constructed or grown, still
self-registers via the same direct control-plane-Raft-bypass propose
`SimCluster::seed_members`/`SimCluster::grow` already use, never
`ClientCtx::admin_add_member`'s real relay + failure-detector-promotion
dance; and a `"combined"` (new control-plane voter) growth shape, which
would need `self.controls` itself to grow — `SimCluster::grow` still
supports `role = "data"` only.

`crates/animusd/src/sim_cluster_control_only.rs` is C-12 PR 2's own test
module (5 scenarios, pinned-seed + `_over_seeds`) — see its module doc for
the full account, including the deterministic "force a control-only node
into the control-leader seat" trick scenario (c) needs (a bounded
crash/heal loop, since which node the control group happens to elect first
is seed-dependent). `SimCluster::role_of(node)` is the test-reachable
accessor both PRs' scenarios use.

**C-12 is closed** (2026-09-09, PRs #806/#808/#822/#823/#824/#825/#826 plus
a docs close-out) — see this file's own consolidated "control/data role
split under `SimCluster`" appendix below for the real-socket conversion
record, and ADR 0061's "Rung L closed" amendment for the full per-PR
account, the mechanism summary, and the assess-and-close verdicts on the
permanent residuals.

**C-13 (rung M) is closed** (2026-09-10 through 2026-09-13, PRs 1-7) — the
seed/join discovery dance `SimCluster::grow`/`seed_members` both bypass
(a direct two-propose self-registration on the control leader's own
in-process handle, skipping the pre-bind wire discovery/claim round trip
and the real `detect_loop`-driven `Active` promotion) now has a real,
`SimCluster`-native dial (`SimCluster::join_via_seed`/`_with_role`/
`_with_explicit_id`/`_concurrently`/`_forcing_mint_collision`) that
performs the genuine discovery+claim round trip over `SimRelayClient` and
lets the real control-leader `detect_loop` decide promotion on its own —
never a bypass propose. See this file's own consolidated "seed/join
discovery under `SimCluster`" appendix below for the fixture surface, the
residual inventory (permanent/deferred reasons), and ADR 0061's "Rung M
(post-C-12)" opener amendment through "Rung M closed" for the full
per-PR account, the mechanism summary, and the assess-and-close verdicts.

**C-14 (rung N) is closed** (2026-09-14, PRs 1-5) — `SimCluster` had no
way to add a genuinely new `RaftNode<SimEnv>` to the LIVE control-plane
voter quorum after construction (`self.controls` only ever grew at
`new_with_roles` construction time; `SimCluster::grow` only ever added a
**data**-role node). It now has one, `SimCluster::grow_control()`, plus a
combined-role composition over it, `SimCluster::grow_combined()`
(`grow("combined")`) — both admitting a fresh standalone `RaftNode<
SimEnv>` through the real `POST /admin/control/member/add` route, never a
control-plane bypass propose. Of the corrected four-consumer inventory
PR 1's own grep found, two are converted/implemented, one is deferred
with a written verdict (the seed/join dial's `NodeRole::Control` arm —
production's own `--seed`/`join` dial never produces a control voter at
all, so there is no real behavior for the arm to model), and one was
already, and remains, permanently real-socket. See this file's own
consolidated "combined control-plane voter growth under `SimCluster`"
appendix below for the fixture surface, the final residue table, and ADR
0061's "Rung N (post-C-13)" opener amendment through "Rung N closed" for
the full per-PR account, the mechanism summary, and the two gotchas PR
2/PR 4's own test authorship found (a stale crashed-leader `is_leader()`
belief; a propose-then-admit virtual-time race).


### `sim_cluster_corpus`: the SimCluster cycles/durability corpus (ADR 0061 rung D1 step 3)

`crates/animusd/src/sim_cluster_corpus.rs` (`#[cfg(test)] mod
sim_cluster_corpus;` from `lib.rs`, a sibling of `sim_cluster` for the
identical reason — same descendant-of-the-crate-root privacy property, no
visibility widened) is the first cycles/durability corpus over the
fixture above: a list-append `Recorder`/`History` model over
`SimClusterHandle::put`/`get` (see that type's own doc in `sim_cluster.rs`
for why it, not `SimCluster` itself, is what a concurrently spawned client
task calls), checked with `animus_test::check::{check_cycles,
check_durability, check_convergence}` — the identical oracle
`raftkv_linearizable.rs` (`animus-test`) uses. Run via `cargo test -p
animusd --lib sim_cluster_corpus`; depth knob `ANIMUS_SIMCLUSTER_SEEDS`
(default 1 = 8 frozen cells, ~14s; held at 25 in the nightly
`corpus-deep.yml` tier).

**`SimClusterHandle` (ADR 0061 rung D1 step 3) is what made a concurrent
workload possible at all** — `SimCluster` itself is `&mut self`
everywhere (every fault-injection method, and even its own `put`/`get`/
`delete`/`scan`, drives the simulator internally), which is fine for one
op at a time from a test's own thread but not for several overlapping
client tasks. The handle is `Clone`-able and holds only the two fields a
client-issued op ever reads/writes (`ctxs`, `tablets`) behind their own
`Mutex`es — never the whole fixture behind one coarse lock, which would
have serialized every concurrent op behind whichever one is currently
mid-`.await`. Its `put`/`get`/`delete`/`scan` are plain `&self` async
methods with **no internal simulator driving** of their own: `ClientCtx::
cp_kind_write_raw`/`cp_get`/`cp_scan` are already `CLIENT_TIMEOUT`-bounded
internally, so a client task spawned via `env.spawn_task` can `.await` one
directly while this corpus's own runner drives `Simulator::run_for`
exactly once per scenario — the identical `client_loop`/`Group::apply`
split `raftkv_linearizable.rs` uses, generalized to a whole cluster.
`SimCluster`'s own driver methods (`crash`/`restart`/`partition`/
`heal_all`/`run_for`, plus DDL) stay `&mut self`, since `Simulator` itself
isn't safely shareable that way and nothing but the driver ever needs it.

**Cells**: `baseline` (no faults), `leader_crash`, `follower_crash`,
`stop_restart` (a true process restart, not a mute), `leader_partition`
(isolate the tablet leader from the whole cluster), `split_brain`
(partition the whole cluster into two non-empty halves, not keyed to
wherever the leader lands), `forward_heavy` (RF 2 of 4 nodes — most ops
route through a node hosting no local replica), and `two_tables` (two
independently-provisioned tables, ops interleaved by the same client
tasks — see the module doc's own `Key`-space note for how two tables'
key ranges stay disjoint without a `Mop`/`History` model change). Every
op's issuing node is drawn fresh from the scenario's own seed each round
(`env.gen_below(node_count)`), so `forward_heavy` routinely forwards.

**`delete` is exercised but deliberately never fed into `check_cycles`**
— the shared `Mop`/`History` model is list-append-only (every observed
read must be a prefix of its key's one recovered order), an invariant a
tombstoning delete cannot satisfy without manufacturing a false-positive
divergence. `run_delete_probe` instead does a direct put→get(present)→
delete→get(absent) round trip from every node in the cluster in turn,
post-heal — proving a forwarded delete too, not just a forwarded put/get.

**A hang found and fixed while building this**: `run_delete_probe`'s
first draft called `SimClusterHandle::put`/`get`/`delete` via a bare
`futures::executor::block_on`, mirroring `raftkv_linearizable.rs`'s own
`final_state`'s `block_on(node.local_get(..))` — sound there because
`local_get` is a pure local read with no internal wait. `SimClusterHandle`'s
ops, unlike `local_get`, internally `.await` real `env.sleep()`-paced
poll loops; `block_on`ing one directly with nothing advancing `SimEnv`'s
virtual clock hangs forever. Fixed by driving the probe through
`SimCluster`'s own synchronous `put`/`get`/`delete` (which spawn +
`run_for` internally) instead. See `docs/engineering-lessons.md` and ADR
0061's 2026-09-05 (2) amendment for the general rule.

**Non-vacuity teeth**: `ok_writes > 0` every cell; `forward_heavy`
additionally asserts a write from a non-hosting node succeeded (tracked
per-issuing-node); `delete_probe.is_ok()` every cell. Shrink wiring
(`ANIMUS_SHRINK=1`, `sim_cluster_shrink_replay`) mirrors
`raftkv_linearizable.rs`'s own exactly. No product bug found.

### `sim_cluster_dynamo`: the DynamoDB wire edge, driven against SimCluster (ADR 0061 rung D2 PR 1)

`crates/animusd/src/sim_cluster_dynamo.rs` (`#[cfg(test)] mod
sim_cluster_dynamo;` from `lib.rs`, a sibling of `sim_cluster`/`sim_cluster_
corpus`/`sim_cluster_throttle` for the identical privacy reason) is the
first proof that a DynamoDB JSON request decoded by `animus_dynamo::
wire::decode_request` executes through the **same** generic core
`dynamo::run_operation`'s own production item-op arms call, reachable
against a `SimEnv`-backed `ClientCtx` for the first time. Run via `cargo
test -p animusd --lib sim_cluster_dynamo`. **Not yet the full nemesis
corpus** — five hand-picked, seed-parameterized scenarios today; PR 2's
plan (below) is the actual `Recorder`/`History`/`check_cycles` corpus.

**What's generic now, and how it's reached.** `dynamo::run_operation`/
`execute_as` themselves stay concrete (`ClientCtx<ProdEnv,
AnimusdRelayClient>`) — the DDL/backup/export/import/PartiQL/transact
handlers they also dispatch to are either genuinely `ProdEnv`-only or would
have pushed the signature count well past a reviewable PR (see the ADR's
own 2026-09-07 amendment for the full sizing). Instead a new function,
`dynamo::dispatch_item_op<E: Env, R: RelayClient>`, holds **six**
operations moved verbatim from `run_operation`'s own match arms — `PutItem`,
`DeleteItem`, `GetItem`, `BatchGetItem`, `UpdateItem`, `BatchWriteItem` —
calling the same `ClientCtx::cp_kind_write_item`/`cp_get`/`cp_scan` methods
those arms always called (already `E`/`R`-generic since rung C5, so no
change there at all). `run_operation`'s own arms for those six now delegate
to it (`dispatch_item_op(ctx, principal, meta, op).await`), monomorphized
at `E = ProdEnv` for production — a pure move, not a rewrite, so production
behavior is byte-identical. A new sibling entry point, `dynamo::
execute_item_op_as<E, R>`, runs `execute_as`'s own decode/prelude and is
the one `SimClusterHandle::dynamo` calls (mirroring `admin.rs::
action_data_dynamo`'s own unauthenticated `execute_routed` proxy — an
unrestricted `Principal`, since this fixture has no SigV4 listener to
resolve a scoped one from).

**`Query`/`Scan` are covered by `dispatch_item_op` for the *base-table*
case only** (`index: None` — an `index` name returns a clean
`InternalServerError` naming the gap). Genericizing the real, full
`run_query`/`run_scan` needs their own `run_index_query`/`run_gsi_query`/
`run_lsi_query`/`run_index_scan`/`run_gsi_scan`/`run_lsi_scan`/
`paginated_kind_examine`/`paginated_kind_examine_one` made generic too,
deferred to PR 2. **`run_operation`'s own `Query`/`Scan` arms are NOT in
the delegated set** — they still call the full, unmodified, concrete
`run_query`/`run_scan` with the complete GSI/LSI dispatch tree, exactly as
before this rung. This mattered live: the first cut of this PR *did* route
`run_operation`'s own `Query`/`Scan` through the narrowed
`dispatch_item_op`, and `cargo test -p animusd --lib` caught it as four
real `index_drain::gsi_drain_cursor_tests` failures (production GSI
queries returning "not yet supported") before it ever reached a committed
state. See the ADR amendment's own restatement of the general lesson: a
narrowed generic core must not become the *sole* path an unrelated,
still-full-featured production caller uses for the cases the narrowing
dropped, and the way to catch that is running the dispatcher's full
existing test suite, not just the new corpus.

**`SimCluster::new` now gives every node a real `DataRole`**, not `data:
None` — `write_path::kind_write_item_at_leader` (already generic) and
`dynamo::fast_marker_write`/`authz::record_denied` all call `ctx.data()`
(a panic on `None`, ADR 0035 PR3's guard) on their hot paths. Every
`DataRole` field is a plain, `Env`-free, `Default`-able handle
(`StreamSealKnobs::default()`, `ChangeRateTracker`/`RequestRateTracker`,
both `#[derive(Default)]`), so building a real one costs nothing and needs
no `ProdEnv` — this was the "construct a SimEnv-safe `DataRole`" branch,
not "gate the reads." **`raftkv_metrics` was `MetricsHandle::noop()` at
the time this landed; ADR 0061 rung H, C-08 PR 5 found that a real, if
latent, bug and fixed it to a private per-node `MetricsHandle::
recording()`, shared with that node's own control `RaftNode`** — see this
file's own C-08 PR 5 appendix and `docs/engineering-lessons.md`'s matching
entry for the full account (a shared `noop()` sink silently corrupts a
gauge like `is_leader`, unlike a merely-inflated-but-harmless counter).

**`SimClusterHandle::dynamo`/`SimCluster::dynamo`** mirror `put`/`get`/
`scan`'s own async-handle/sync-wrapper split, running a decoded request
against one node's own `ClientCtx`.

**Five scenarios**: PutItem → GetItem(`ConsistentRead: true`) through the
wire on a 3-node RF3 cluster, both from a non-leader node (proves the
generic path forwards over the real `SimRelayClient` wire); `UpdateItem`
with a satisfied and a failing `ConditionExpression` (proves the
evaluate-at-leader `cp_kind_write_item` path, not the fast arm); `Query`
over a composite `(pk, sk)` table (proves `dispatch_item_op`'s base-table
arm returns exactly one partition); `BatchWriteItem`; and one leader crash
+ write-through-a-survivor + restart with a converged-or-timeout wire read
from every node afterward.

**Harness gotcha found building the crash/restart scenario**: a crashed
(muted) node's own `is_leader_local` stays frozen at its last local
belief — calling `leader_index_of` again right after `crash` + an election
window can return the **crashed** node's own id, not the new leader's
(nothing tells a muted node its peers re-elected). Route the follow-up
write through any survivor node index instead, without consulting
`leader_index_of` — `cp_kind_write_item`'s own hint-chasing forward finds
the real leader internally, exactly the shape `sim_cluster.rs`'s own
scenario 3 already uses.

**PR 2's plan** (landed — see `sim_cluster_dynamo_corpus` below): generic
GSI/LSI `Query`/`Scan`; `TransactWriteItems`/`TransactGetItems` (still
blocked on a new proof — `ClientCtx::propose_schema`'s relayed path
successfully auto-provisioning the internal idempotency table against a
genuine multi-voter `SimEnv` control quorum, never yet exercised by any
fixture in this crate); `ExecuteStatement`/`BatchExecuteStatement`/
`ExecuteTransaction` (PartiQL, no new logic once the above are generic) —
all three remain unbuilt, named as PR 2's own residuals rather than
attempted; the actual corpus itself is what PR 2 delivered.

### `sim_cluster_dynamo_corpus`: the actual end-to-end DynamoDB-wire corpus (ADR 0061 rung D2 PR 2)

`crates/animusd/src/sim_cluster_dynamo_corpus.rs` (`#[cfg(test)] mod
sim_cluster_dynamo_corpus;` from `lib.rs`, a sibling of `sim_cluster_
corpus`/`sim_cluster_dynamo` for the identical privacy reason those two
already document) is `sim_cluster_dynamo.rs`'s own "PR 2's plan" delivered:
a list-append `Recorder`/`History` model over `SimClusterHandle::dynamo`
— PR 1's generic entry point — checked with the identical `animus_test::
check::{check_cycles, check_durability, check_convergence}` oracle
`sim_cluster_corpus` already uses, but with every op crossing the real
DynamoDB JSON wire codec (`animus_dynamo::wire::decode_request` →
`dynamo::dispatch_item_op`) first. Reuses `sim_cluster_corpus`'s own 8
named cells (`baseline`/`leader_crash`/`follower_crash`/`stop_restart`/
`leader_partition`/`split_brain`/`forward_heavy`/`two_tables`) and fault
matrix verbatim — the fault dimension is unchanged from D1, only the
workload riding on top moved onto the wire. Run via `cargo test -p
animusd --lib sim_cluster_dynamo_corpus`; depth knob
`ANIMUS_DYNAMO_WIRE_SEEDS` (default 1 = the 8 frozen cells, held green at
`=25` in ~10m2s wall (601s test-binary time, 200 scenarios) — see this module's own Gates entry in the ADR's matching
2026-09-07 amendment for the exact commands). **This 601s figure is now
stale** (2026-09-09, ADR 0061 rung I C-09 PR 3's follow-on, closing issue
#772's red nightly) — the corpus grew heavier after this measurement
(`run_transact_probe` alone, added by C-06 PR 4, issues many more
`OP_BUDGET`-per-call round trips than existed at this baseline) and five
later rungs each added an always-on `SimCluster` background loop; see
`SIM_FALLBACK_TICK`'s own appendix, below, for the fix and the current
measured figure (`26:56` wall at `=25`, all 200 scenarios green).

**The list-append mapping: a server-evaluated `UpdateItem`, not a
client-tracked list.** `sim_cluster_corpus`'s own write is a plain `put`
of a client-maintained, locally-extended list — sound only because a raw
`put` is an idempotent whole-value overwrite. This corpus's one write
mechanism is instead a real `UpdateItem` request whose
`UpdateExpression` is `SET items = list_append(if_not_exists(items,
:empty), :v)` — a **server-evaluated**, genuinely non-idempotent
operation (a duplicated apply of the same entry would append the same
value twice, unlike a plain `Put`), satisfying the "SET and list_append,
non-idempotent" write shape with one expression; no separate `ADD` op was
needed. `if_not_exists(items, :empty)` means the very first write to a
key needs no separate provisioning step — the checker's `info`-not-`fail`
discipline for an indeterminate `UpdateItem` response is what makes this
safe under a fault.

**The read-consistency modeling decision (ADR 0055).** `GetItem`/`Query`/
`Scan` all decode `ConsistentRead`, and this corpus issues both values —
but only `ConsistentRead: true` observations feed the shared history
`check_cycles` runs against (the same "a read that verifies a write must
ask for `ConsistentRead: true`" discipline this file's own ADR 0055
testing-gotcha entry states). `ConsistentRead: false` reads are excluded
from `check_cycles`'s history entirely (the shared, cross-crate checker
has no weaker-read flag, and feeding a replica-local un-barriered
observation into the same `wr`/`rw` graph a linearizable read builds would
manufacture false-positive "divergence" violations the instant a
stale-but-legal read landed during a fault window) — each is instead
recorded separately and checked as a **prefix of the scenario's own
converged final state** once the fault schedule has healed and drained,
sound under this corpus's single-writer-per-key discipline (a
lagging/un-barriered replica can only have observed an earlier state of
the one writer's own strictly-ordered commit sequence). The same
exclusion `sim_cluster_corpus` already made for `delete` (a workload shape
the shared checker's model doesn't fit, not a defect either side), applied
to a second dimension this corpus introduces.

**`DeleteItem`/`BatchWriteItem` are exercised but kept out of
`check_cycles`**, for the identical reason `delete` already is in
`sim_cluster_corpus`: a tombstoning delete cannot satisfy the list-append
prefix invariant, and a `BatchWriteItem` `PutRequest` is a whole-item
overwrite, not an append. Both get their own direct correctness probes
(`run_delete_probe`/`run_batch_write_probe`), run from every node in the
cluster in turn post-heal/drain, on key namespaces (`delete-probe-*`/
`batch-probe-*`) disjoint from the list-append model's own `part-*`/
`item-*` keys.

**Base-table `Query`/`Scan` feed the same history, as multiple
`Mop::Read`s per transaction.** Every table's items live under exactly two
fixed partition keys (`part-0`/`part-1`), so a `Query` (`pk = :p`) returns
a real, strict subset of what a `Scan` returns — genuinely exercising
`dispatch_item_op`'s base-table `Query` arm rather than a `Scan` synonym —
and both decode every returned item into one `Mop::Read`, all recorded as
one history entry (`Recorder::ok` already takes a `Vec<Mop>` for exactly
this shape).

**Residuals, unchanged from PR 1's own list, pushed one rung further
out**: GSI/LSI `Query`/`Scan`, `TransactWriteItems`/`TransactGetItems`,
and PartiQL are all still unreachable through the generic
`dispatch_item_op` core this corpus drives — deferred to D3/D4, not
attempted here.

**No product bug found.** Every cell held green at both the frozen and
`=25` depths on the first complete run; the `ConsistentRead: false`
prefix check and both direct probes never found a violation.

## Cluster version wiring (ADR 0073 Phase 2, P2-C)

`version_wiring.rs` (module carries `#[deny(clippy::disallowed_methods)]`) is
everything `animusd` does with `animus-control`'s cluster-version machinery.
**The era is live in production**: `apply_profile_to_raft` sets each control
`RaftNode`'s own range/build at both start sites (`BoundNode::start_with_growth`,
`BoundControlNode::start_control_with`), and `Node::bind*` gives the `ProdEnv`
its handshake `ext` (`own_ext()`, a pure function of constants; always
non-empty, presence is the Phase 2 signal). Known benign race: the accept loop
is spawned before `set_own_ext`, so a connection in those microseconds answers
with an empty `ext`; an era-on peer refuses and redials (closing it needs an
`animus-env` `bind*` parameter).

- **Per-node state**: `ClusterEdgeState::version()` -> `VersionState {
  features (ClusterFeatures), halt (VersionHalt), profile (range + build) }`.
  `Node::features()` / `wait_version_halt()` expose
  it. P2-B's emitters consult `ctx.edge.version().features`.
- **`version_wiring_loop`** (spawned from `spawn_common_tail` and every
  `SimCluster` node; one generic task, every role): feeds `ClusterFeatures`
  from `effective_metadata()` once metadata is ready, flips
  `require_peer_ext` for nodes with no local apply task (data-only), latches
  the out-of-range halt, and **self-reports `ReportNodeVersion` only once the
  node's own applied view shows the era** (never pre-era: a Phase 1 voter
  cannot decode it). `ReportNodeVersion` is on the relay allowlist; Finalize
  is not (leader-local).
- **CHS1**: dials advertise `own_ext()` and never require the peer's; the
  accept side advertises the node's profile `ext` and, era on, requires the
  peer's **on `ListenerKind::Intra` only** (CLI/external clients dial the client
  port with an empty `ext`).
- **Admin**: `GET /admin/cluster-version` (any node) and
  `POST /admin/cluster-version/finalize` (`ClientCtx::admin_finalize_cluster_version`:
  leadership first, era, one-step, `expected` CAS, blockers, propose, confirm on
  the version value). Blockers include Down/Leaving/never-activated Joining
  members strictly; `Metadata::apply` enforces that half too since issue #1168
  (the pre-check is operator-level, apply is authoritative).
  `animus cluster version|finalize` (`animus-cli`) wraps them.
- **Admission/joins**: `admin_add_control_member` refuses (era on) a voter with
  no known range or an excluding one (so the voter must be up, connected or
  self-reported, **before** the admin add once the era is on);
  `discover_join_info` refuses an
  out-of-range cluster from `JoinInfo.cluster_version` before claiming anything.
- **Halt**: `main.rs` `wait_for_shutdown` races the signal against every node's
  `wait_version_halt`; a halt prints `animusd: FATAL: <reason>` and exits 78
  (`EX_CONFIG`), no usage text.
- **Gated emit/receive sites (P2-B handoffs, closed out)**: every client frame
  is written through `write_frame_gated` (`ClientGated` + the node's
  `ClusterFeatures`; the ungated `write_frame` stays for tests and raw clients);
  `AnimusdRelayClient`/`relay_request_with_timeout` carry the handle and map an
  `InvalidInput` (closed gate) to `relay refused: ...`, never a wire write. The
  relay **receiver** (`forwarding.rs` `ProposeSchema`) calls
  `version_wiring::relay_gate_verdict` after the relayable check: it re-reads
  `effective_metadata` once before refusing, counts
  `Metric::ClusterGateRelayRefused`, and answers a named `ClientResponse::Error`
  (without it a closed-gate relayed command reaches `RaftNode::propose`, which
  debug-asserts). Both reconciler sites call `set_cluster_features` so every
  hosted `RaftKvNode` runs on the node's control-fed handle (data-only nodes
  included, fed from the mirror). `ClusterFeatures::violations` is exported as
  `Metric::ClusterGateViolations*` by the feeder loop and on every
  `/admin/metrics` scrape. **Gotcha: `SimEnv::env.metrics()` is a per-(sim,
  node) sink, NOT the exported sink** (in `ProdEnv` they coincide); anything a
  metric test must observe goes through `ClientCtx::exported_metrics()`.
  `SimCluster::control_features(n)` is the `RaftNode`'s own handle (what
  `propose` consults), distinct from `features(n)` (the node-level handle the
  wire/relay emitters use).
- **Mixed-version corpus cluster tier** (`sim_cluster_mixed_version_corpus.rs`):
  besides the rolling cells, the workload-free cells `ladder_finalize_each_gate`,
  `negative_control_ungated_{variant,field}` / `_stale_view`,
  `joiner_phase1_after_era`, `joiner_phase1_dials_data_only_node` (the data-only
  node's require-peer-ext flag comes from the feeder via
  `ControlHandle::Remote`) and `joiner_range_checks`.
  `SimCluster::try_join_via_seed_as(seed, role, range)` plays a joiner binary
  (its `ext` on the throwaway dial identity, the production `check_join_range`
  at discovery) and returns the refusal instead of panicking; a joiner range
  disjoint from the cluster's is refused earlier, by the handshake, so the
  discovery check is only reachable by a range that overlaps it.
- **Tests**: `sim_cluster_cluster_version.rs` (`SimCluster::set_node_version` /
  `set_all_node_versions` are the per-node "binary" hook; synthetic `[1, 2]`
  ranges stand in for a second release; `set_raft_own_range` switches the
  leader's own upkeep off so the relay-arm test is red without the arm) and
  `tests/cluster_version_prod.rs` (real sockets: era, view, by-name Finalize
  refusal, CHS1 client-vs-intra, data-only node learning the era). The default
  `SimCluster` node stays a Phase 1 `RaftNode`, so existing sim tests never start
  an era.

## Versioned formats (ADR 0073 Phase 0, Workstream E)

`ClusterConfig` is the config JSON file's top-level type and carries a
**required** `"v": u32` (`config::CLUSTER_CONFIG_VERSION`, field
`ClusterConfig::version`, `#[serde(rename = "v")]`, no serde default).

- **Load path**: every `--config FILE` load goes through
  `ClusterConfig::from_json`, which parses to a `serde_json::Value`, checks
  `"v"` *first*, then deserializes. It returns `config::ConfigError`
  (`Format(animus_control::format::FormatError)` | `Invalid(String)`).
  Missing `"v"` -> `FormatError::PreBaselineFormat { format:
  "cluster-config" }`; `"v": 0`/greater than the build's version ->
  `UnsupportedFormatVersion`. The Display appends what to do (add
  `"v": 1` or regenerate with `animusd gen-config`), and `main.rs` prefixes
  `parsing <path>: `. Do not bypass `from_json` with a bare
  `serde_json::from_str::<ClusterConfig>` (it would report a generic
  "missing field `v`").
- **Constructing** a `ClusterConfig` literal (tests, benches) needs
  `version: animusd::config::CLUSTER_CONFIG_VERSION`; `generate`/
  `generate_split` set it.
- **Operator mirror**: `animus-operator`'s `desired::cluster_config::
  ClusterConfig` has its own `version` (`"v"`) and constant; bump both
  together. Its golden test pins `"v": 1`.
- **Fixture**: `tests/fixtures/formats/cluster-config/v1.json`, exercised by
  `tests/format_fixtures.rs` (structural decode of every file in the dir,
  round-trip, missing/0/future `"v"` rejection). Regenerate only for a *new*
  version, via the `#[ignore]`d `generate_fixture_cluster_config` (refuses to
  overwrite). Never edit an existing fixture.

## Tests

`cargo test -p animusd` — every test in `tests/` is a real-socket `ProdEnv`
integration test that polls with timeouts, not a deterministic assertion;
`simenv_client_ctx_tests` (above) is this crate's one `SimEnv`-driven
exception, and lives in `lib.rs` rather than `tests/` for exactly the
private-handle reason its own section gives. **ADR 0061 rung D3 (C-04)
began converting the "B class" of `tests/` binaries — base-table
DynamoDB logic reachable through `dynamo::dispatch_item_op`, needing no
real-thread liveness or real-disk durability — to `SimCluster`-driven
`#[cfg(test)] mod`s in `src/` instead**, shrinking the real-thread tier's
size rather than any CI retry count (the roadmap's own success criterion
was stale — see `docs/roadmap.md`'s C-04 entry and this crate's own
`sim_cluster_dynamo`/`sim_cluster_dynamo_corpus` doc for why). PR 1 landed
eleven sibling modules — `sim_cluster_dynamo_batch_get`,
`sim_cluster_dynamo_boolean_composition`, `sim_cluster_dynamo_eventual_
read`, `sim_cluster_dynamo_expression_surface`, `sim_cluster_dynamo_
extended`, `sim_cluster_dynamo_item_size_cap`, `sim_cluster_dynamo_
parallel_scan`, `sim_cluster_dynamo_predicate_bugs`, `sim_cluster_dynamo_
update_add_delete`, `sim_cluster_dynamo_updated_return_values`, and
`sim_cluster_kind_batch_outcome` — each replacing some or all of one
`tests/dynamo_*.rs`/`tests/kind_batch_outcome.rs` binary; see each
module's own doc for exactly which tests moved and which stayed on
`ProdEnv` (a GSI/LSI query, a wire-level `CreateTable`, or
`TransactWriteItems` — none reachable through `dispatch_item_op` yet).
`SimCluster::dynamo_concurrent` (`sim_cluster.rs`) is this rung's own new
fixture primitive, letting several wire requests race the same key/tablet
before one shared `Simulator::run_for`, replacing the `tokio::spawn`-
raced-writers idiom several of the converted tests used. A parallel
redundancy audit also found two `tests/dynamo_*.rs` tests that duplicated
existing `sim_cluster_throttle.rs`/`sim_cluster_dynamo.rs` coverage outright
(no rewrite needed) — see `dynamo_wire.rs`'s and `dynamo_throttling.rs`'s
own doc comments for the removed tests and their sim citations.

**PR 2a (ADR 0061 rung D3 PR 2a) landed 2026-09-07**: base-table DDL —
`CreateTable`/`DeleteTable`/`ListTables`/`DescribeTable`, deliberately
**without** `UpdateTable` (PR 2b) — is now drivable through `SimCluster`
over the real wire, via a new `dynamo::dispatch_table_op<E, R>` (the DDL
sibling of `dispatch_item_op`; see that function's own doc for what it
covers and why `CreateTable` rejects a declared GSI/LSI or a stream).
`sim_cluster_dynamo_table_ops.rs` (new sibling module) replaces `tests/
dynamo_table_ops.rs` whole, `dynamo_schema.rs::
create_table_rejects_reserved_namespace`, and `dynamo_extended.rs::
create_table_query_and_conditional_writes` (emptying that file, since its
own sibling test had already moved in PR 1 — deleted rather than left as
an empty shell). This PR needed two `SimCluster` fixes to make wire DDL
work **at all**, both real findings from this rung's own investigation, not
part of the original design:

- **`SimCluster::seed_members`** (new): populates `Metadata::members` for
  every node (`RegisterNode{role: "combined"}` then
  `UpsertMember{status: Active}`) — closing the gap PR 1's own amendment
  left open. Confirmed harmless to every hand-hosted scenario:
  `reconcile_placement`/`rebalance_placement` iterate `Metadata::policies`,
  never `tablets` directly, and `create_table_with_replication`'s
  hand-hosted tablets never attach one.
- **`ClusterEdgeState<E>::control` widened** `Arc<Mutex<Vec<RaftNode<
  ProdEnv>>>>` → `Arc<Mutex<Vec<RaftNode<E>>>>` (`register_control`/
  `leader_handle` widened to match), with `SimCluster::new` now calling
  `register_control` for every node. Before this, `ClientCtx::
  propose_schema`'s local-propose fast path was structurally `ProdEnv`-only
  regardless of the enclosing `E`, so under `SimEnv` **every** schema
  proposal — even a leader-issued one — took the relay branch, which meant
  relaying to **itself** and recursing until timeout (D2 called this
  branch "never yet exercised"). One existing production call site
  (`ClientCtx::admin_add_control_member`'s `leader.env().merge_peer(..)`)
  needed a new `animus_env::Env::merge_peer` default no-op method (`ProdEnv`
  overrides it to delegate to the pre-existing inherent method) to keep
  compiling generically — see `animus-env/CLAUDE.md`'s own entry.

Two more real, previously-unreachable `SimCluster` bugs were found and
fixed getting these two changes to actually work end to end: (1) a member
seeded `Active` flipped back to `Down` within `DETECT_TIMEOUT` (500ms) —
`RaftNode::start`'s own `detect_loop` gives a freshly-`Active`-but-
untracked member exactly one **synthetic** liveness observation
(ADR 0030's "phantom-member hardening"), and with no *real* heartbeat ever
following (this fixture ran none), that timestamp ages out like any
other; fixed by spawning `animus_control::node::heartbeat_loop` on every
node (`SimCluster::new` and `SimCluster::restart` both); (2)
`create_table_with_replication`'s own fixture-local tablet-id counter
(`next_tablet_id`, now deleted) could collide with `Metadata::
next_free_tablet_id()` — the wire path's own live allocator — the moment
a test used both paths in one cluster (this PR's own `list_tables_*` test
was the first to); fixed by deriving `create_table_with_replication`'s id
from the same live allocator instead. See `docs/engineering-lessons.md`'s
matching entries for both.

**`spawn_policy_tablet_host_loop`** (new, private to `sim_cluster.rs` at the
time): a minimal per-node watcher, spawned in `SimCluster::new`/`restart`,
that hosted a `RaftKvNode` for any tablet carrying a placement **policy**
(`Metadata::policies`) whose replica set names this node — the signal a
wire-provisioned tablet always carries (via `SetTabletPolicy`) and a
hand-hosted one never did, keeping the two hosting paths' tablet sets
disjoint by construction. Without it, a wire `CreateTable`'s own
`await_table_serveable` probe would time out waiting for a group nobody
ever forms — this fixture ran no real `animus_cp_data::host::Reconciler`
at all at the time.

**This PR's own reconciler-hazard investigation found a real, deterministic
gap, deliberately left unfixed at the time**: this watcher only ever
*added* a replica newly named in a tablet's `Metadata.tablets[t].replicas`
— it never tore down one a `MetaCommand::CasTabletReplicas` just dropped.
On a cluster with `node_count > MAX_REPLICATION_FACTOR` (3), the control
leader's own live (and entirely correct) `rebalance_placement` pass would
rebalance a wire-provisioned tablet's replica set to spread load across
the otherwise-idle extra node(s), leaving a stale `RaftKvNode` running on
the node the CAS removed — genuinely split-brain-shaped for that one
tablet id (two different-membership groups, no fault injection needed),
reachable with a plain `CreateTable` whenever `node_count > 3`.

**Closed by ADR 0061 rung D4 PR 1 (2026-09-07, see that rung's own entry
below, in `docs/adr/0061-*.md`, and this file's own SimCluster design-
decisions section above)**: `spawn_policy_tablet_host_loop` is deleted
outright, replaced by a real per-node `animus_cp_data::host::Reconciler` —
the same mechanism that closes this exact hazard in production. The
`node_count <= 3` restriction this gap forced on every wire-`CreateTable`
test in this crate no longer applies; `sim_cluster_dynamo_table_ops.rs::
reconciler_hazard_fires_deterministically_when_node_count_exceeds_
replication` (this investigation's own characterization) is now `every_
node_hosts_exactly_its_replica_set_after_rebalance` — a convergence proof
that every node's own hosted-tablet set converges to exactly what
`Metadata` says it should host, at the identical 4-node/3-wire-table shape
plus ten more seeds.

**PR 2b (ADR 0061 rung D3 PR 2b) landed 2026-09-07**: `UpdateTable`'s own
**throughput-only** change (`BillingMode`/`ProvisionedThroughput`, ADR
0065) is now drivable through `SimCluster` too — the half PR 2a's own
`dispatch_table_op` doc named as deferred. `dynamo::update_table_
throughput` widened to `<E: Env, R: RelayClient>` (the identical
`enable_stream`/`create_table` shape PR 2a already used — its three
`tokio::time::Instant::now()`/`tokio::time::sleep` sites became
`ctx.env.now().saturating_add(..)`/`ctx.env.sleep(..)`), and
`dispatch_table_op` gained a fifth arm: `Operation::UpdateTable` proceeds
only when `stream` and `index_update` are both `None` and
`throughput_update` is `Some(spec)` (mirroring `update_table`'s own
`(None, None, Some(spec))` match arm exactly), calling `update_table_
throughput` then re-describing the table; anything else (a stream/index
change, or no change at all) falls through to the same
`unsupported_by_generic_dispatch` shape every other excluded operation
uses. `update_table` itself — the full three-way dispatch, GSI/LSI/stream
machinery included — stays completely untouched, still `ProdEnv`-only,
still the one `run_operation` calls; `dispatch_table_op` is reached only
from `execute_item_op_as` (its `matches!` gained `Operation::UpdateTable {
.. }` alongside PR 2a's four operations), the `SimCluster`-facing entry
point, mirroring PR 2a's own "never becomes the production dispatcher's
ONLY path" discipline.

`sim_cluster_dynamo_update_table.rs` (new sibling module of
`sim_cluster_dynamo_table_ops.rs`) replaces five of `tests/dynamo_
throttling.rs`'s eleven tests — `create_table_with_provisioned_throughput_
throttles_without_any_admin_call`, `update_table_to_pay_per_request_lifts_
the_limit`, `update_table_raising_units_admits_more`, `describe_table_
reports_billing_mode_and_throughput`, `update_table_throughput_on_a_
follower_is_relayed_to_the_leader` — every assertion carried over unchanged
in *kind* (an admission/refusal outcome, a rendered `DescribeTable` shape,
a converged per-table throughput spec on every node), never a metric
counter (see `sim_cluster_throttle.rs`'s own doc for why: `ThrottledWrites`/
`ThrottledReads` never increment under this fixture, since every
metric-recording site gates on `self.data.as_ref()` and this fixture's
`DataRole`, real since D2 PR 1, never populates those two specific
counters). The `ProdEnv` original's own real-wall-clock converged-or-
timeout retry for a raised-throughput admission becomes a bounded loop of
further `SimCluster::dynamo` calls here — no explicit `run_for`/sleep
needed, since each call already advances the cluster's own virtual clock
by `OP_BUDGET` (12s). The remaining six `dynamo_throttling.rs` tests (batch
shedding, `TransactWriteItems`, a forwarded-write throttle check, the
`/admin/metrics` counter regression, and the cluster-wide `cluster_
settings` config-surface test) stay on `ProdEnv` — none reachable through
`dispatch_item_op`/`dispatch_table_op` yet. **No new `SimCluster` fixture
bugs found this PR** — PR 2a's two fixes (the member-liveness heartbeat
gap, the tablet-id-allocator collision) were sufficient; `UpdateTable`'s
commit-wait shape is byte-identical to `CreateTable`'s.

`crates/animusd/tests/auto_split_min_tablets.rs` was checked and
deliberately left on `ProdEnv`: its own `UpdateTable` call raises a
table's declared throughput to grow ADR 0067's derived minimum tablet
count, but the test's real subject is that background trigger's
real-thread behavior (a live per-tick auto-split loop forking a real
CP-data tablet group) — `SimCluster` hand-hosts tablets (no real
`animus_cp_data::host::Reconciler`, no live auto-split loop), so this test
has no sim analog regardless of how far `dispatch_table_op` widens; a
D4-shaped gap, not a D3 one.

**PR 3a (ADR 0061 rung D3 PR 3a) landed 2026-09-07**: GSI/LSI `Query`/
`Scan` dispatch through `SimCluster`, plus `CreateTable` with a declared
GSI/LSI — the D2 PR 1 residual `dispatch_item_op`'s own doc named
(`run_index_query`/`run_gsi_query`/`run_lsi_query`/`run_index_scan`/`run_
gsi_scan`/`run_lsi_scan`/`paginated_kind_examine`/`paginated_kind_examine_
one`, all eight now `<E, R>`-generic) and the D3 PR 2a residual
(`dispatch_table_op`'s `CreateTable` arm no longer rejects a declared
index — only a stream declaration is rejected now). `dispatch_item_op`'s
`Query`/`Scan` arms route a named index through `run_index_query`/`run_
index_scan` instead of `unsupported_by_generic_dispatch`, mirroring `run_
query`/`run_scan`'s own dispatch exactly; `run_operation`'s own arms stay
untouched, still calling the full concrete `run_query`/`run_scan` (the D2
lesson repeated a third time). 42 new tests across nine sibling modules —
`sim_cluster_dynamo_query_filter`/`_query_pagination`/`_query_range`/
`_scan_index_forward`/`_consistent_read`/`_select`/`_consumed_capacity`/
`_item_collection_metrics`/`_indexes` — converted from `dynamo_query_
filter.rs`/`dynamo_query_pagination.rs`/`dynamo_query_range.rs`/`dynamo_
scan_index_forward.rs`/`dynamo_consistent_read.rs` (deleted whole)/`dynamo_
select.rs`/`dynamo_consumed_capacity.rs` (deleted whole)/`dynamo_item_
collection_metrics.rs` (deleted whole)/`dynamo_indexes.rs`. **A real
`SimCluster` capability gap this PR's own investigation surfaced (see this
crate's own `SimCluster` section, above, for the full account)**: a GSI's
own hidden table is never materialized at all under this fixture — no
`index_drain::change_consumer_loop` ever runs, so `run_gsi_query`/`run_gsi_
scan`'s own `!meta.has_table_tablet` gate is unconditionally true here —
pinned by `sim_cluster_dynamo_table_ops.rs::gsi_query_reads_empty_under_
the_fixture_until_the_drain_generalizes`; every GSI-*data* test therefore
stays on `ProdEnv`, and `cross_index_cursor_mismatch_is_rejected`'s
`SimCluster` version drops one of its four sub-cases for the identical
underlying reason one level earlier (the empty-page gate fires before the
`ExclusiveStartKey`'s own shape is ever checked). **No other new fixture
bugs found**. `cargo test -p animusd --lib`: 294 passed (252 before, +42,
zero regressions, ~110s wall, 3 ignored throughout).

**PR 3b (ADR 0061 rung D3 PR 3b) landed 2026-09-07, closing the GSI-drain
gap PR 3a's own investigation surfaced**: `index_drain::drain_tablet`
(now `pub(crate)`) and its private helper `reconcile_partition` widened
to `<E: Env, R: RelayClient>` — a pure signature change (every callee
each uses was already generic; the full pre-existing real-socket
regression net for both, run against the widened code before any
`ProdEnv` file was trimmed, passed unchanged) — plus a new `SimCluster::
drain_gsi(node, table)` fixture helper (`sim_cluster.rs`, see this file's
own `SimCluster` section above for the full design) that materializes a
table's hidden GSI table(s) on demand. Flips `sim_cluster_dynamo_table_
ops.rs`'s own boundary regression to a positive assertion (renamed
`gsi_query_materializes_rows_after_a_drain`) and converts every GSI-data
test PR 3a left on `ProdEnv`: `sim_cluster_dynamo_query_filter.rs`
(`filter_applies_to_a_gsi_query`), `sim_cluster_dynamo_query_
pagination.rs` (`gsi_query_paginates_with_the_scan_cursor_shape`, plus
restoring `cross_index_cursor_mismatch_is_rejected`'s dropped fourth
sub-case now that a real hidden-table tablet lets the cursor-shape check
run), `sim_cluster_dynamo_query_range.rs` (`gsi_range_queries_over_
mixed_digit_count_n_sort_keys`), `sim_cluster_dynamo_scan_index_
forward.rs` (`descending_applies_to_a_gsi_query`, `gsi_scan_index_
forward_orders_n_sort_keys_numerically`), `sim_cluster_dynamo_select.rs`
(`count_select_applies_to_a_gsi_query`) — 6 tests across 5 existing
sibling modules, each now fully converted (their own `tests/dynamo_*.rs`
source deleted whole). Three conversions needed new homes: `dynamo_
documents.rs`'s all three tests move to a new `sim_cluster_dynamo_
documents.rs` (only the middle one, `multiple_gsis_composite_gsi_and_
lsi`, actually touches a GSI); `dynamo_update_add_delete.rs`'s last test
(`an_add_that_changes_an_indexed_attribute_reindexes`) moves into the
existing `sim_cluster_dynamo_update_add_delete.rs`, draining twice (once
for the pre-update baseline, once after the reindex); `dynamo_schema.rs`'s
`create_table_index_replicates_to_second_node` moves to a new `sim_
cluster_dynamo_schema.rs` (that file's restart proof and `extended_
surface` stay — real WAL durability and `TransactWriteItems` respectively,
neither reachable here). Per this rung's explicit instruction, `dynamo_
indexes.rs::gsi_write_then_query` is **not** deleted (still D2 PR 1's
real-socket proof of `run_operation`'s independent path); `sim_cluster_
dynamo_indexes.rs` gains a sim twin, `gsi_write_then_query_sim`, proving
the identical sequence through the generic core instead. **A second, small
fixture fix was needed along the way**: `SimClusterHandle::leader_index_
of` used to scan only `create_table_with_replication`'s own hand-hosted-
table bookkeeping, which every wire-created table (every table this PR's
own tests use) never populates — widened to scan every node id instead
(strictly more general, no less correct for a hand-hosted table either).
Seven `tests/dynamo_*.rs` files deleted whole (`dynamo_query_filter.rs`/
`dynamo_query_pagination.rs`/`dynamo_query_range.rs`/`dynamo_scan_index_
forward.rs`/`dynamo_select.rs`/`dynamo_documents.rs`/`dynamo_update_add_
delete.rs`), one trimmed (`dynamo_schema.rs`). `cargo test -p animusd
--lib`: 306 passed (294 before, +12, zero regressions, ~115s wall, 3
ignored throughout; `gsi_drain_cursor_tests` stays green). See ADR 0061's
2026-09-07 "D3 PR 3b" amendment for the full account, including the
`ANIMUS_SEED` determinism replay and the before/after real-socket gate
runs.

**D4 PR 1 (ADR 0061 rung D4 PR 1) landed 2026-09-07, closing issue #715**:
`SimCluster` is now hosted by a real `animus_cp_data::host::Reconciler`,
one per node — see this file's own SimCluster "Design decisions" section
above for the full design and this section's own reconciler-hazard entry
for what it replaced. Summary of what changed, all in `sim_cluster.rs`:
`spawn_policy_tablet_host_loop` (private, hosted only *newly-named*
replicas, never tore one down) is deleted outright, replaced by
`build_reconciler`/`spawn_reconciler_loop` — one `Reconciler<SimEnv,
MemoryEngine>` per node, its own `MemoryTabletEngines` registry, `on_host`/
`on_teardown` hooks mirroring hosting into `ClusterEdgeState` exactly like
`animusd`'s own production node assembly, driven by a task racing
`metadata_watch().changed(..)` against a fixed fallback sleep (mirroring
`tablet_host_reconciler_loop`'s own shape, minus its `fork_wake()` arm and
pre-recovery guard — neither is reachable here, see that function's own
doc). `create_table_with_replication` no longer constructs a `RaftKvNode`
by hand: it proposes `CreateTableSchema`/`CreateTablet`/`SetTabletPolicy`
(the policy's RF is the caller's own `replication` argument, not
`MAX_REPLICATION_FACTOR`) and waits for the reconciler to host it, the
identical mechanism a wire `CreateTable` already used — both hosting paths
are now literally the same code. `restart` purges every one of a node's
own stale edge registrations (`ctx.edge.hosted_groups()`, not just this
fixture's own hand-hosted-table bookkeeping) and builds a fresh
`Reconciler` reusing the SAME `MemoryTabletEngines` handle — a deliberate
behavior change from the pre-D4 restart, which always built a fresh, empty
`MemoryEngine`: a restarted node's own tablet data is no longer wiped (see
this file's own SimCluster restart bullet). Production-side: zero
signature changes were needed — `ClusterEdgeState::unregister_raftkv`
already existed next to `register_raftkv` (this rung's own read-only pass
had flagged adding one as a possible need; the existing method was
sufficient as-is).

**No existing scenario changed behavior.** Every `SimCluster`/corpus cell
that provisions a table keeps its own tablet-hosting count within ADR
0029's max−min ≤ 1 balanced band (a single table's initial placement, or
`two_tables`' identical-replica-set pair) — the real reconciler's own
`reconcile_loop`/`rebalance_placement` genuinely never has anything to move
for any of them, so no fixture bookkeeping (`SimClusterHandle::
replicas_of`'s static creation-time snapshot, used by `sim_cluster_corpus.
rs`/`sim_cluster_dynamo_corpus.rs`) went stale. `every_node_hosts_exactly_
its_replica_set_after_rebalance` (renamed from `reconciler_hazard_fires_
deterministically_when_node_count_exceeds_replication`, `sim_cluster_
dynamo_table_ops.rs`) is the one scenario that *does* rebalance (by
design — it's the former hazard's own 4-node/3-table shape), now a
convergence proof instead of a documented gap, run at the pinned seed plus
ten more (`every_node_hosts_exactly_its_replica_set_after_rebalance_over_
seeds`). `create_table_issued_on_a_control_follower_relays_and_converges`
was bumped from 3 to 4 nodes as this rung's own proof the `node_count <= 3`
restriction is lifted for an ordinary (non-rebalancing) scenario too. A
new `SimClusterHandle::hosted_tablets(node)`/`SimCluster::hosted_tablets`
accessor (the tablet-id set of `ClusterEdgeState::hosted_groups()`) backs
both the renamed test's own check and a new general "no zombie groups"
invariant added to `sim_cluster_corpus.rs`'s end-of-scenario checks
(`check_no_zombie_groups`, `ScenarioResult::no_zombie_groups`) — checked
unconditionally on every cell, non-vacuous only against a future cell that
introduces a genuine rebalance (none does today). `cargo test -p animusd
--lib`: 306 passed / 118.4s wall before this rung, 307 passed / 113.4s wall
after (net +1: +2 new tests, −1 renamed away — zero regressions, and wall
time is within ordinary run-to-run noise of the baseline). **This needed
one tuning pass**: [`RECONCILER_FALLBACK`] (`sim_cluster.rs`) started at
50ms (matching `poll_until`'s own convergence-check step) and measured
~3s/scenario in `sim_cluster_corpus.rs` at `ANIMUS_SIMCLUSTER_SEEDS=3`
(vs. ~1.75s/scenario pre-D4-PR-1) — every long-running scenario (`SETTLE`/
fault-window/`DRAIN`, several seconds of virtual time) pays for a
reconciler tick every 50ms whether or not anything changed, since real
convergence is driven by `metadata_watch()`'s own near-instant wake
regardless of the fallback's own length. Widened to 200ms (still 2.5x more
responsive than production's own 500ms `RECONCILE_FALLBACK_INTERVAL`) —
~2.1s/scenario, and the full-suite wall time above reflects it. See ADR
0061's matching 2026-09-07 "D4 PR 1" amendment for the full account,
including what remains open for D4 PRs 2-5 (auto-split's own `tokio::time`
conversion, GC's `drop_table` driver, join/growth, the backup janitor's
`client_ctx_host.rs` widening).

**D3 closed 2026-09-07 (rung D3 PR 4, CI re-baseline + docs, no source
change)**: the real-thread `tests/*.rs` tier and the deterministic sim
tier now run in different CI jobs. `.github/workflows/ci.yml`'s `gates`
job runs `cargo test -p animusd --lib` — the deterministic
`sim_cluster*`/`SimCluster` corpus, plus a handful of pre-existing
real-thread `#[cfg(test)] mod`s that still live inside `--lib` and ride
along since `cargo test --lib` has no way to split one target further
(`confirm_futility_tests`/`forward_transport_failure_tests`/
`halted_shutdown_tests`/`issue_412_tests`/`issue_298_conflict_tests` in
`lib.rs`, `stream_write_path_tests` in `dynamo.rs`, `gsi_drain_cursor_
tests`/`stream_sealer_tests` in `index_drain.rs`, `orphan_reap_tests` in
`segment_janitor.rs`, `system_table_tests` in `admin.rs` — each a small
single-node bring-up, judged an acceptable blast radius for `gates`'s
2-vCPU runner) — while `prod-liveness-animusd`'s 4 nextest shards now run
`--tests` only: the 100 real-socket `tests/*.rs` integration binaries
(down from 120 pre-D3; 418 tests, down from 521). `sim_cluster*.rs` itself
grew from 5 to 29 modules and 35 to 140 tests across D3's five PRs. Net
`cargo test -p animusd --lib`: 240 → 306 (307 after D4 PR 1). The CI
shard partition count stays at 4: each shard rebuilds `-p animusd` from a
cold cache, so a compile floor sits under every shard regardless of test
count — fewer partitions raises the max shard wall time, it does not
lower it (measured: 598s → 564s at the slowest shard). See ADR 0061's
2026-09-07 "D3 closed" amendment for the full before/after numbers.

**Residual `tests/*.rs` inventory (100 files / 418 tests) by class, as of
the D3 close**: (A) real-thread liveness/timing, 10 files/13 tests —
genuine OS-thread timing (election, group commit, lock races) `SimEnv`
cannot prove, stays `ProdEnv` permanently; (B) real-disk durability/
restart, 9 files/24 tests — real fsync/crash recovery, stays `ProdEnv`
permanently; (C) real crypto/DNS/TLS/OTLP/sockets, 9 files/32 tests — TLS
handshake, DNS resolution, SigV4, OTLP export, raw framing, stays
`ProdEnv` permanently; (D) waiting on a `SimCluster` capability this
fixture doesn't have yet, 65 files/317 tests, split by what's missing —
admin/console/dashboard HTTP (10/66 — 67 by an exact `grep -c
'#\[tokio::test'` recount, owned by C-08 (ADR 0061 rung H) as of
2026-09-08), PartiQL (2/37), join/growth/
decommission (9/34), Transact (6/32), index DDL beyond plain `CreateTable`
(9/30), backup/PITR/export/import (6/29), Streams (3/28, owned by C-07
(ADR 0061 rung G) as of 2026-09-08), control/data
role split (5/21, **owned and closed** by C-12/ADR 0061 rung L as of
2026-09-09 — this figure is superseded there by the actual grep-verified
outcome: 22 scenarios/43 tests converted across 7 real-socket files by
PRs 4a-4d (`cluster_split.rs` deleted whole), plus 11 scenarios/22 tests
converted from `control_membership_admin.rs` by PR 4e (65 tests total
across 8 files), 9 tests across 4 files deferred to the seed-join
candidate — **opened** 2026-09-10 as C-13/ADR 0061 rung M (PR 1 landed),
which corrected that figure to 5 files/13 tests (`join_data_seed_
settings_reach.rs`'s 4 were missing from it; see `docs/roadmap.md`'s C-13
entry and this file's own "C-13 (rung M, opened 2026-09-10)" pointer
above) — and 7 tests across 4 files genuinely
permanent (the prior 6 across 3 files, plus `control_membership_
admin.rs`'s own permanent `ProdEnv::merge_peer` residual, `runtime_
added_voter_survives_leadership_change_to_a_different_original_voter`);
see `docs/roadmap.md`'s C-12 entry), reconciler-driven split/rebalance/GC
(7/13), TTL
(1/9, **owned and closed** by C-09/ADR 0061 rung I as of 2026-09-09 — see
`docs/roadmap.md`'s C-09 entry), node
assembly/raw `ClientRequest` (2/8, **owned and closed** by C-15/ADR 0061
rung O as of 2026-09-20 — see `docs/roadmap.md`'s C-15 entry and this
file's own consolidated closed-C-15 appendix below), throttle metric counters
(1/6, **owned and closed** by C-11/ADR 0061 rung K as of 2026-09-09 — one
file, `tests/dynamo_throttling.rs`, down to its one permanent `ProdEnv`
residual, `cluster_wide_throttle_default_is_overridden_by_a_tables_own_
throughput`, a config-parse-path/process-boundary test with no
`SimCluster` analog; the other five moved to `sim_cluster_dynamo_
throttle.rs`/`sim_cluster_admin.rs` — see this file's own consolidated
"throttle-metric counters under SimCluster" appendix), auto-split loops
(2/2), `--config` bring-up (2/2, **corrected by C-12's close-out**: only
`config_node_identity.rs` genuinely belongs here, and even its own true
reason is not literal `--config FILE` parsing but pinning the real
`Node::bind`/`bind_control`/`bind_data` identity-derivation path, which
`SimCluster` structurally bypasses; the other half of this pairing,
`control_membership_admin.rs`'s own residue test, turned out convertible
on inspection — no `--config` parsing in it either — and was converted
by PR 4e (`admin_config_reports_the_internal_addr_the_cli_resolves_
control_add_through` → `run_admin_config_reports_the_internal_addr_the_
cli_resolves_control_add_through` in `sim_cluster_control_membership_
admin.rs`); C-15's own close-out (2026-09-20) found the D3 inventory's
true, never-named second file of this original `--config` bring-up `2/2`
line was actually `per_process.rs` (`per_process_nodes_form_a_cluster_
from_shared_config`, the same `run_node`→`Node::bind` identity family as
`config_node_identity.rs`, not `control_membership_admin.rs`'s residue,
which C-12 PR 4e had already converted) — permanent, see the closed-C-15
appendix below —
reconciler-driven split/rebalance/GC, auto-split, join/growth, and the
backup janitor are D4's own scope (D4 PR 1 already supplied the real
reconciler these need next); Streams, admin/console/dashboard HTTP, TTL,
throttle metric counters, and the control/data role split are now owned
and closed (C-07, C-08, C-09, C-11, C-12 — see `docs/roadmap.md`'s C-12
entry and this file's own consolidated "throttle-metric counters under
SimCluster" and "control/data role split under SimCluster" appendices
above/below);
index DDL beyond plain `CreateTable` is **owned and closed** by C-10/ADR
0061 rung J as of 2026-09-09 (PRs 1-7 — docs opener; groundwork; `sim_
cluster_dynamo_update_table_index.rs` converting `update_table_create_
index.rs`/`update_table_drop_index.rs`/`dynamo_gsi_drain.rs` (9 tests, all
three deleted whole); `sim_cluster_backfill_seeder.rs` converting 4 of
`backfill_seeder.rs`'s 5 scenarios; `sim_cluster_stream_backfill_seed_
filter.rs` converting `stream_backfill_seed_filter.rs`'s 2 tests, file
deleted whole; `sim_cluster_console_table_config.rs`'s 3 GSI-DDL scenarios
converted from `console_table_config.rs`, file trimmed to its 1 out-of-scope
PITR test; docs close-out — see `docs/roadmap.md`'s C-10 entry and this
file's own "index DDL beyond plain `CreateTable` under SimCluster" appendix
below for the grep-verified ground truth and the full per-PR record);
node assembly/raw `ClientRequest` is **owned and closed** by C-15/ADR
0061 rung O as of 2026-09-20 (its true count had drifted to 2 files/6
tests by the time it was assessed, not the inherited 2/8 — see the
closed-C-15 appendix below and ADR 0061's "Rung O" amendment for how the
count drifted); (E) frozen behind an
open flake
issue, 7 files/32 tests (#298, #418, #592, #601, #610, #619/#622, #627) —
out of scope for C-04, tracked by their own issues.

**Transact and PartiQL — D2's own named residuals — are closed by C-06
(landed 2026-09-08, ADR 0061's "Rung F"/"Rung F closed" amendments,
`docs/roadmap.md`).** Both are now reachable through `dynamo::
dispatch_item_op<E, R>`: `TransactWriteItems`/`TransactGetItems` (C-06
PRs 2/3/4 — `sim_cluster_dynamo_transact.rs` plus the wire-corpus op mix)
and `ExecuteStatement`/`BatchExecuteStatement`/`ExecuteTransaction` (C-06
PRs 5/6 — four new `_as` generic siblings, `sim_cluster_dynamo_
partiql.rs`). `crates/animusd/tests/dynamo_partiql.rs` and `dynamo_
execute_transaction.rs` (37 tests) stay in the `tests/*.rs` tree
**deliberately, kept in full rather than trimmed or deleted**: they are the
`ProdEnv` proof that `run_operation`'s own production dispatch — never
widened or replaced, only paralleled by C-06's new generic siblings —
still matches what the generic `SimCluster` path exercises, the same
"keep the real-socket original as the equivalence regression" call D3 PR
3b already made for `dynamo_indexes.rs::gsi_write_then_query`. Two issues
this series surfaced and fixed along the way, both general control-plane
infrastructure rather than Transact-specific: #731 (`SimRelayClient`'s
nested-relay deadlock, fixed by #738) and #737 (`txn_recover`'s non-local
grace-check wall-clock bug, fixed by #740). `cargo test -p animusd --lib`
grew from 353 passed immediately before C-06 PR 3 to 438 passed / 3
ignored after PR 6 — see ADR 0061's "Rung F closed" amendment for the
full per-PR accounting, including PR #753's fix for the two
`animus-sim`/`animus-node` reference-cycle leaks the series' own gating
surfaced (previously filed, in this file's C-06 PR 4 appendix below, as
an unfixed "resource-scale finding" — now root-caused and closed).

**Streams — the residual C-06's own close-out named next in line — is
closed by C-07 (landed 2026-09-08, ADR 0061's "Rung G"/"Rung G closed"
amendments, `docs/roadmap.md`).** `dynamo_streams.rs`'s eight functions
and the segment janitor's tick/loop are now `<E, R>`-generic, reachable
through a new parallel entry point (`dynamo_streams::execute_streams_
op_as`, since `execute_routed_as` forks on the wire target prefix one
layer above `dispatch_item_op` and could never reach it otherwise) plus
`SimCluster::drive_stream_seal`/an unconditional per-node janitor spawn
(C-07 PRs 2/3/5 — `sim_cluster_dynamo_streams.rs`,
`sim_cluster_stream_janitor.rs`). `crates/animusd/tests/dynamo_
streams.rs` (2 of 15 tests) and `tests/stream_janitor.rs` (**1** of 11
tests — the second of the file's original two kept tests, needing a
genuine control-only/data-only process split, converted by ADR 0061 rung
L, C-12 PR 4d once `SimCluster` gained per-node `NodeRole` — see this
file's own C-12 PR 4d appendix) stay in the `tests/*.rs` tree
**deliberately, trimmed rather than deleted whole** — each remaining
test needs a genuine `ProdEnv` property (real-WAL restart durability, the
real periodic seal timer's own race, the production port guard, or — for
`stream_janitor.rs`'s own sole remaining test — a genuinely dead replica
node, a fault no `SimCluster` fixture can express since its shared
segment store has no per-node replica concept at all) — per the same
"keep the real-socket residual, don't force-convert or delete it" call
this file's Transact/PartiQL paragraph above already
made. `stream_backfill_seed_filter.rs` (2 tests) and `console_stream.rs`
(4 tests) were never this rung's to claim and are unaffected, filed under
"index DDL beyond plain `CreateTable`" and admin/console/dashboard HTTP
respectively; `streams_e2e.rs` (12 tests) stayed untouched throughout,
frozen behind #298/#745. Two findings this series surfaced and fixed
along the way, both scenario/fixture-local rather than product bugs
(the second) or a product bug fixed in place (the first): `index_
drain::seal_now`'s commit-wait poll read the real wall clock despite an
already-`<E, R>`-generic signature (fixed; `pitr_seal_now`'s identical
twin deliberately left as a documented open gap), and a `SimCluster` op
call's fixed 12s `OP_BUDGET` advance can retire a short-retention row
before an immediately-after-the-call assertion runs (fixed
scenario-locally). `cargo test -p animusd --lib` reached 315 passed / 2
ignored at the sim tier after PR 5, no leak trajectory — see ADR 0061's
"Rung G closed" amendment for the full per-PR accounting.

**admin/console/dashboard HTTP — the group C-07's own close-out named next
in line — is closed by C-08 (landed 2026-09-08, ADR 0061's "Rung H"/"Rung
H closed" amendments, `docs/roadmap.md`).** All eight PRs landed (#764,
#765, #766, #767, #773, #776, #777, PR 8). The admin dispatch table's pure
observers and mutating actions, the console backend's table/item/stream/
config surface, and the dashboard's card/panel/action surface are all
`SimCluster`-reachable through six new sibling modules, each named here
exactly once as this rung's own module map: `sim_cluster_console.rs`
(table/item/create-table siblings, PR 3), `sim_cluster_console_stream.rs`
(stream-tab siblings, PR 4), `sim_cluster_console_table_config.rs`
(table-config-tab siblings, PR 4), `sim_cluster_admin.rs` (admin
observer-route siblings, PR 5), `sim_cluster_admin_actions.rs` (admin
mutating-action siblings, PR 6), `sim_cluster_dashboard.rs` (dashboard
card/panel/action siblings, PR 7) — 42 of the ten files' 67 real-socket
tests converted (89 new tests with `_over_seeds`); `console_tables.rs`,
`console_create_table.rs`, and `console_items.rs` deleted whole (each
left with zero tests once its sole/all tests converted). The remaining 25
tests stayed `ProdEnv` for documented reasons spread across seven files, as
of this rung's own close (`admin_endpoint.rs` 10, `dashboard_endpoint.rs`
4, `console_endpoint.rs`
3, `console_stream.rs` 1, `console_table_config.rs` 4, `metrics_
endpoint.rs` 1, `system_table.rs` 2), none silently dropped — **five of
those 25 no longer exist**: C-09 (ADR 0061 rung I) later converted
`admin_endpoint.rs`'s TTL reaper-progress test (down to 9) and
`console_stream.rs`'s sole test (the file is now deleted); C-10 PR 6 (ADR
0061 rung J) later converted three of `console_table_config.rs`'s own four
— `add_and_drop_gsi_round_trip`, `add_gsi_records_a_declared_attribute_
type`, `add_gsi_rejects_an_unknown_attribute_type` (down to 1,
`table_detail_shows_pitr_status_and_backups`, once PR 2 closed blocker (d)
— see the "index DDL beyond plain `CreateTable`" appendix below). See this
file's own appendices, below, for each PR's mapping table and gate
numbers, and ADR 0061's "Rung H closed" amendment for the complete final
residue table with reasons, the in-scope findings (the shared `Metrics
Handle::noop()` gauge-corruption bug, the `admin_transfer_control_
leadership` seam bug, the PITR/`UpdateContinuousBackups` gap, blocker
(d)'s GSI/LSI index-DDL gap), and the six residual groups that remain
unowned after this close. **Two real, previously-latent seam bugs were
found and fixed along the way** (PR 5's metrics sink, PR 6's clock body —
see this file's own appendices) **and one same-day-corrected design
mistake** (PR 2's blanket `impl Trait for ClientCtx` narrowing production,
fixed with the `GenericAdminHost`/`GenericConsoleBackend` newtype pair).
`cargo test -p animusd --lib sim_cluster` ran 317 → 337 → 353 → 367 → 383
→ **406 passed, 0 failed, 2 ignored** (#777's own real gate run, 752.46s,
anchored-sampler RSS first ~99 MB / peak ~816 MB / last ~133 MB — see the
"C-08 closed" appendix below and ADR 0061's matching amendment). See
`docs/roadmap.md`'s C-08 entry for the full record.

**TTL — the smallest group, and the one C-08's own close-out recommended
first — is closed by C-09 (landed 2026-09-08/09, ADR 0061's "Rung I"/"Rung
I closed" amendments, `docs/roadmap.md`).** See the "TTL reaper under
`SimCluster`" appendix below for the full mechanism and residual account;
in short, `animusd::ttl_reaper::ttl_reaper_loop`'s thin
wrapper and `impl TtlReaperProgressHost for ClientCtx` were widened to
`<E: Env, R: RelayClient>`, `SimCluster` gained an always-on per-node
reaper spawn (200ms sim interval, mirroring the backup/segment janitors'
own precedent) plus `drive_ttl_sweep`, and `dynamo::dispatch_item_op`
gained a `DescribeTimeToLive` arm to close the one dispatch gap the
conversion surfaced. `tests/dynamo_ttl.rs` went from 9 tests to 1
(`expired_item_is_still_readable_immediately`, permanently `ProdEnv` — the
fixture's fixed 12s per-op budget outruns even a single wire call against
the always-on 200ms reaper); `admin_endpoint.rs`'s TTL reaper-progress
test converted (9 tests remain, none TTL-related); `console_stream.rs`'s
sole test converted and the file deleted whole. `cargo test -p animusd
--lib sim_cluster` ran 406 → 428 passed across the rung's five PRs.

**Standing rule for new `animusd` logic tests**: default to a
`sim_cluster_*` sibling module (`SimCluster::dynamo`/`dynamo_concurrent`/
`create_table_with_replication`, or the generic `dispatch_item_op`/
`dispatch_table_op`/index-query cores) — deterministic, seed-replayable,
no real socket/thread/disk. Reach for a `tests/*.rs` `ProdEnv` binary only
when the behavior under test genuinely needs class (A), (B), or (C) above:
real-thread liveness/timing, real-disk durability across a process
restart, or real crypto/DNS/TLS/socket framing.

The restart tests run both incarnations in the same runtime,
calling `Node::shutdown()` between them. In-crate `#[cfg(test)] mod`s
(`confirm_futility_tests`) live in `lib.rs` itself
because they need private handles (a raw `CpGroup`/the `pub(crate)`
`ClientCtx::cp_kind_eval_local`, retargeted from the now-deleted
`cp_kind_local`, ADR 0054 step 4b) that no external `tests/` file can reach;
`index_drain.rs`'s own `gsi_drain_cursor_tests` is a third (run via `cargo
test -p animusd --lib`, not the `tests/` tree) — the ADR 0042 §7/§8
cursor-based drain + trim janitor regressions, needing `CpGroup`'s private
`pending_changes`/`cursor_min_watermark` and the plain-client-protocol
`ClientRequest::SplitTablet` (an arbitrary binary `split_key`, unlike the
admin HTTP surface's UTF8-string one); `dynamo.rs`'s own
`stream_write_path_tests` is a fourth (ADR 0042
§1), needing `CpGroup`'s private `pending_changes`/`local_scan_kind_bounded`
(a new, non-linearizable bounded kind-scan wrapper, mirroring
`local_get_kind`'s existing shape) to prove a streamed-unindexed table's
write commits exactly base + change, no LSI/footprint row;
`index_drain.rs`'s own `stream_sealer_tests` is a fifth (round-3 sealer PR,
extended by the ADR 0042 fork G age-trigger-derivation rewrite) — the seal
arm's triggers/sequence (size, age — both the never-sealed driver-local
fallback and the catalog-derived basis a later backlog uses once a tablet
has sealed at least once — empty-hot no-seal, a real-but-below-threshold
backlog also never seals, and the exactly-at-watermark boundary), the
F10/F12-b hot-trim rework (the GSI+stream min-rule, and — reviewed hard —
the disabled-draining-does-not-block-trim rule), disable-as-final-seal with
epoch continuity across a disable/re-enable cycle, and F11's split-key
token alignment, needing `CpGroup`'s private `pending_changes`/
`approx_bytes_kind`/`cursor_min_watermark` and, to confirm a segment
genuinely landed, a second `FsSegmentStore` handle at the exact
`<node dir>/segments` path the default store roots its own local building
block at. `lib.rs`'s own `halted_shutdown_tests` is a sixth — the
issues #282/#279 regression above, needing the same private `CpGroup`
(specifically its `#[cfg(test)]`-only `is_halted`) to prove bare
`Node::shutdown()` and `Node`'s `Drop` impl both latch every hosted
group's `halted` flag. `lib.rs`'s own `simenv_client_ctx_tests` is a
seventh, and differently motivated than the other six: it needs no private
handle any of them is missing, but a real `ClientCtx<SimEnv, _>` — see the
"SimEnv `ClientCtx` harness" section above for the full design.

One binary per behavior; the file names describe them (`ls
crates/animusd/tests/`) — covering combined/control-only/data-only/split
deployment shapes and growth/decommission, control-plane and CP-data-plane
membership change, the DynamoDB/admin/dashboard wire edges (including
the ADR 0041 secondary-index and ADR 0018 transaction suites), the ADR
0042/0043 streams surface end to end (`docs/streams-notes.md` has the
streams-specific test notes), the ADR 0051 TTL surface end to end
(`dynamo_ttl.rs` — enable/disable/describe, the AWS-faithful
immediate-visibility-then-eventual-reap contract, the future/wrong-type/
5-year-safety-window never-expire cases, the conditional-delete outcome,
and the stream `userIdentity`; its own follower-relay regression for
`UpdateTimeToLive` lives beside the rest of `schema_ddl_relay.rs`'s DDL
suite, not in `dynamo_ttl.rs` itself), the ADR 0059 Train 1 PR④ on-demand
backup wire surface end to end (`dynamo_backup.rs` — `CreateBackup`/
`DescribeBackup`/`ListBackups`/`DeleteBackup`, the wire round trip through
`AVAILABLE`, `DescribeBackup`/`ListBackups(TableName)` still working after
the source table is dropped with the frozen `BackupSizeBytes` unchanged, the
janitor's own row-removal convergence, `ListBackups` pagination, and the
`TableNotFoundException`/`BackupNotFoundException`/`BackupInUseException`
error shapes; its own follower-relay regression for `DeleteBackup`
(`MetaCommand::MarkBackupDeleted` on the `is_relayable_command` allowlist)
lives beside the rest of `schema_ddl_relay.rs`'s DDL suite, mirroring
`UpdateTimeToLive`'s own precedent exactly), the ADR 0059 Train 2 restore
surface end to end (`dynamo_restore.rs` — the full `CreateBackup` →
`AVAILABLE` → write-more-data → `RestoreTableFromBackup` → converged round
trip proving the restored table serves exactly the backup-time rows with a
queryable, converged GSI; restore-after-source-drop; and the
`BackupNotFoundException`/`BackupInUseException`/`ResourceInUseException`
error shapes; its own follower-relay regression for `BeginRestore`/
`CompleteRestore` lives beside the rest of `schema_ddl_relay.rs`'s DDL
suite, the same precedent again), the ADR 0059 Train 3 PR② PITR restore
surface end to end (`dynamo_pitr_restore.rs` — enable PITR → timed writes,
each confirmed sealed via the sealed segment's own `seal_wall_ms` read off
`node.metadata()` rather than a wall-clock race → `RestoreTableToPointInTime`
to a mid-point second → exactly the rows as of `T`, both via a literal
`RestoreDateTime` and `UseLatestRestorableTime`; a deleted-table PITR
restore within the window; and the `TableNotFoundException`/
`PointInTimeRecoveryUnavailableException`/`InvalidRestoreTimeException`
error shapes — using `run_node_with_streams_and_pitr_snapshot_cadence` to
shrink the periodic base-snapshot cadence from its 6-hour production
default to a test-sized interval), restart/durability across every
deployment shape, and the `WatchMetadata`/system-table/OTel/metrics support
surfaces.
`support/mod.rs` holds the shared bring-up helpers — `bring_up_deadline`/
`bring_up_deadline_with` (a `&mut ClusterConfig` hook: `dynamo_auth`,
`cluster_settings`)/`bring_up_deadline_with_start` (also a per-node start hook,
paired with `animusd::run_bound_node_with_*`, for non-default start knobs such
as a pinned `orphan_sweep_after` or throttle defaults)/`bring_up_deadline_labeled`
(per-node labels, which are consumed at bind time so a config hook cannot set
them)/`bring_up_deadline_tls`/`start_single_node` bind-and-hold every node's
listeners before starting any of them (issue #627, no port-TOCTOU, no
retry loop; see this file's own "Every in-crate bring-up retries the
port-TOCTOU race" entry above and `docs/lessons/testing/2026-09-20-
allocate-test-ports-by-binding-and-holding-never-probe-and-release.md`),
while converting a hand-rolled `bring_up` copy must keep any readiness gate
the copy carried (`docs/lessons/testing/2026-10-30-converting-a-bring-up-copy-
keep-its-readiness-gate.md`; #1421), and `free_addrs`'s own probe-then-release allocator survives only for
the callers that need a not-yet-bound address ahead of a **joiner or
growth** path binding it itself (`grow_deadline`, the four `join_*_
deadline` helpers, `bring_up_split`) — plus split-cluster bring-up,
**and `support::PanicSafeTempDir`/
`support::panic_safe_tempdir()` (issue #511)** — the drop-in replacement
for `tempfile::tempdir().unwrap()`/`TempDir::new().unwrap()`: it leaks
its directory (`std::mem::forget`) instead of removing it on a
*panicking* drop, so a mid-test assertion failure can no longer cascade
into the control-plane WAL's unconditional `.expect("wal append"/"wal
sync")` panic (`animus-control::node::persist_wal` has no `halted`-gate at
all — see that crate's own CLAUDE.md entry — and `Drop for Node`
deliberately only latches CP-group `halted` flags, never aborting the
still-live background driver tasks a panic's own unwind can race). A
normal, non-panicking drop is byte-identical to `TempDir`. **Every one of
the 101 `tests/*.rs` files now `mod support;` and uses it** — the
migration originally scoped to the 59 files already pulling in `mod
support` (PR #533) was completed for the remaining ~42 hand-rolled-fixture
files in the issue #511 residual sweep (including the original #273 site,
`dynamo_index_scan.rs::setup()`), a purely mechanical `mod support;` +
`support::panic_safe_tempdir()` swap with no fixture restructuring. **Not
covered, and structurally can't be**: eight in-crate `#[cfg(test)] mod`s
inside `src/` construct a bare `TempDir` directly and remain exposed to
the same cascade, since `tests/support` is a separate crate (each `tests/
*.rs` file) these modules can't reach —
`dynamo.rs::stream_write_path_tests`, `index_drain.rs::{
gsi_drain_cursor_tests, stream_sealer_tests}`, `lib.rs::{
confirm_futility_tests, forward_transport_failure_tests,
halted_shutdown_tests, issue_412_tests, issue_298_conflict_tests}`,
`segment_janitor.rs::orphan_reap_tests`, and
`admin.rs::system_table_tests`. Closing this residual would need a
production-side (not test-only) panic-safe temp-dir helper shared across
`src/`, which is a separate, deliberately-not-attempted design decision —
see `docs/engineering-lessons.md`'s matching entry.
`docs/engineering-lessons.md` names the mechanism and this file's own doc
comment on `PanicSafeTempDir` has the full account. Regression
(deterministic, no ProdEnv, no timing dependency):
`tests/panic_safe_teardown.rs`. **The red (control) test's verdict is the
pinned original `wal` handle's link count (`nlink`) reaching 0 after the
panicking drop, not an inode-number comparison** — issue #1003 corrected
issue #555's own inode-number identity check, which ext4's eager inode
reuse could defeat (a freed inode number can be reused by the very `wal`
file the background writer recreates during the same race).

**`support::TaskPanicGuard`/`support::watch_task_panics`/`support::
assert_no_task_panics` (issue #939)** — the teardown check for the *other*
half of "a background task can die silently mid-test": `ProdEnv::spawn`
counts a spawned task's panic on the env (`animus-env/CLAUDE.md`'s matching
entry), and `Node::spawned_task_panics()`/`first_spawned_task_panic()` sum/
pick across a node's role envs, but neither *fails a test* on its own — a
test still has to check. `watch_task_panics(&[&node, ...])` returns a
`TaskPanicGuard` that, on a non-panicking drop, panics loudly if any
watched node counted one, naming the count and the first message — so the
issue's Run-6 shape (a leader's apply task panics on a real `wal
group-commit sync failed`, the replica quietly stops applying, and the
test's own assertions happen to pass some other way) can never again report
ok. Non-panicking-only on purpose: a genuine assertion failure already
unwinding must never also panic in `Drop` (that aborts the process instead
of reporting either failure cleanly) — same discipline as
`PanicSafeTempDir`'s own panicking-vs-not branch, just inverted (that type
acts only *while* panicking; this one only when *not*). `TaskPanicGuard`
borrows its watched `Node`s (`Vec<&'a Node>`), not clones of their envs, so
it must be dropped (`drop(guard)`, or let it fall out of an inner scope)
before a caller that needs to *consume* the node (`support::stop`'s
`shutdown_graceful().await; drop(node);` shape in `durable_restart.rs`) —
`TaskPanicGuard::extend`/`::watch` add more nodes to an already-constructed
guard (e.g. ones added later via `grow_deadline`). Adopted in
`streams_e2e.rs` (including
`cascade_split_walks_the_grandparent_chain_with_closed_shard_shape`, the
test the issue names) and `durable_restart.rs`; **not** retrofitted into
every `tests/*.rs` file that brings up a `Vec<Node>` — see
`docs/lessons/testing/`'s matching 2026-09-19 entry for the scope decision
and why a wider sweep is a separate, mechanical follow-up, not this fix's
job. Proof, end to end against a real `ProdEnv` node: `tests/
task_panic_guard.rs` (also covers the guard's own no-op-on-a-clean-node
path, so this fix provably never changes a passing test's outcome).

## Benchmark

`benches/cluster_bench.rs` (`cargo bench -p animusd`) is a hand-rolled
(no criterion, zero new dependencies), `harness = false` bench of the
DynamoDB JSON/HTTP wire over a real in-process cluster — `ProdEnv`, real
sockets/disk/clock, following `animus-storage/benches/engine_bench.rs`'s
style. It measures, per operation class, p50/p99/p99.9/mean latency and
throughput: `PutItem`, `GetItem` with `ConsistentRead: true` and `false`
**reported separately, never blended** (ADR 0055's two read paths),
`Query` within a partition, a paged `Scan`, a concurrent-`PutItem`
throughput sweep at `ANIMUS_BENCH_CLIENTS` client counts (each its own
persistent TCP connection), and a **degraded phase**: after the
healthy-cluster classes it finds and kills the bench tablet's own leader
node (`/admin/raftkv`'s `is_leader`) and re-measures `PutItem`/
`GetItem(ConsistentRead:true)` through the resulting election, via a
bounded-retry wire helper that counts (and reports) retries rather than
failing on a transient "not the leader here". Cluster bring-up follows
`tests/inplace_split_bench.rs`'s bounded-retry port-TOCTOU idiom. Workload
knobs: `ANIMUS_BENCH_NODES` (3),
`ANIMUS_BENCH_ITEMS` (2_000, preload size), `ANIMUS_BENCH_OPS` (1_000,
measured ops per class), `ANIMUS_BENCH_VALUE_BYTES` (256),
`ANIMUS_BENCH_CLIENTS` ("1,8,32"), and `ANIMUS_BENCH_JSON=<path>` to also
write a machine-readable results document. Its methodology deliberately
tracks `website/performance.html`'s stated commitments (tail percentiles
not averages, both read modes reported apart, a failure phase in every
run, no DynamoDB comparison) — see that file and this bench's own module
doc for the full mapping.

**Manual/local only — this bench does not run in CI.** Real sockets, real
disk, and real elapsed wall clock make it unsuitable for a shared runner's
noise floor (the same reason `tests/inplace_split_bench.rs`'s own bench is
`#[ignore]`d rather than part of the default `cargo test` run). Run it
locally when you need a number, not as
a gate. **Numbers are comparable only to another run on the same host, in
the same session** — never across machines or sessions, per
`docs/engineering-lessons.md`'s "a historical bench figure from a
different host is not a baseline" entry: if you need to compare against
an earlier figure, rerun the earlier configuration alongside the new one
on this same host rather than trusting a number quoted from elsewhere.

**`tests/cluster_gt_rf_split_bench.rs`** (ADR 0062's cluster>RF follow-up
amendment, 2026-09-01) is the `#[ignore]`d bench that finally answers the
"reproducing that win would need a bench cluster wider than RF" gap
rung 7 named and could not fill: a 3-node RF=3 cluster grown by one
lower-sorting-id node immediately before kickoff (mirroring `tests/
split_placing_completion.rs`'s own recipe), so the split's placement
target is provably NOT the parent's current replicas. Measures (a)
kickoff→children-Active, (b) kickoff→directed-Placing fully converged, and
(c) max write blip across the whole window, with a paced continuous
writer running throughout. **The workload's write-continuity matters more
than the node count**: an idle version of the identical scenario (no
interleaved writer) converges the pre-ADR-0062 F5-fused baseline's
learner catch-up in ~10s; add the writer, and it did not complete within a
5-minute budget in 3/3 runs on this host — see
`docs/engineering-lessons.md`'s matching entry and the ADR's own amendment
for the full numbers, including a second, separately-flagged (not fixed)
finding: fork-first's own post-cutover directed-Placing completion loop
also failed to reach `done` within a 240s budget in 2/3 runs under the
same load, despite one of those two already having live replicas matching
its target.

## `Node::abort_background_tasks_for_test` (issue #734) — isolating a mechanism from a node's own background loops in a real-thread test

`issue_298_conflict_tests` (this crate's own module map bullet above) tests
`ClientCtx::push_resolution_if_decided` by deliberately leaving a decided
transaction's intent unresolved and asserting a fresh stage observes
`StageOutcome::IntentBlocked` before the fix, `Staged` after. Its own claimed
isolation — "no dependency on `txn_resolver_loop`'s own background sweep" —
used to be a speed bet, not a guarantee: `single_node()`/`run_node()` spawns
`txn_resolver_loop` (and every other background loop) on the same node this
test drives via `ctx_for_test()`, and that loop resolves every
decided-but-unresolved anchor unconditionally, once a second, for as long as
it runs. Under real CI/sandbox contention the elapsed wall-clock time between
deciding A and probing B's stage can exceed a second, letting the sweep
resolve A's intent first — a genuine, low-probability real-time race, not a
production bug (see `docs/engineering-lessons.md`'s matching 2026-09-07
entry for the full incident, including how it was concretely reproduced with
temporary instrumentation before being fixed).

**`Node::abort_background_tasks_for_test()`** (`#[cfg(test)]`, `lib.rs`,
beside `ctx_for_test`) is the fix and the reusable pattern: it aborts every
task in `Node.tasks` (every background maintenance loop plus the client/
dynamo/admin/console listeners) while leaving every hosted CP group and this
node's own `ProdEnv`s fully live and **un-halted** — deliberately NOT
`shutdown()`/`shutdown_and_wait()`, which also call `halt_hosted_cp_groups()`
and would change how the group's own I/O-error tolerance behaves for the
rest of the test. Safe to call from any in-crate `#[cfg(test)] mod` fixture
that talks to the node purely through `ctx_for_test()`'s in-process
`ClientCtx` (never a socket) once whatever tablet the test needs is already
hosted/leader-elected (the CP group's own driver task is spawned internally
by `animus-cp-data`, never a member of `Node.tasks`, so it is untouched).
**Reach for this whenever a real-thread `#[cfg(test)] mod` fixture needs to
isolate one mechanism from a node's own periodic background sweep** — a
"this usually finishes before the sweep's own interval" comment is not an
isolation guarantee, it is exactly the real-time race the root `CLAUDE.md`'s
"a flaky test is a bug" rule exists to catch, however rarely it loses.

**`sim_cluster_txn_conflict.rs`** (a sibling of `sim_cluster_corpus`/
`sim_cluster_dynamo`/`sim_cluster_dynamo_corpus` — needs `SimCluster`'s own
`pub(crate)` surface, no further visibility widened; **not** named
`sim_cluster_dynamo_transact`, which the C-06 stack's own `TransactWriteItems`/
`TransactGetItems` wire-level scenarios already claim) is the deterministic
sibling of `issue_298_conflict_tests` this same fix added: the identical
scenario driven against a real `SimCluster`, which spawns no background
loops whatsoever (`sim_cluster.rs`'s own module doc), so the property holds
with zero real-time dependency — no `abort_background_tasks_for_test`
equivalent needed there, because there is nothing to abort. Needed five new
small `pub(crate)` wrapper methods on `SimCluster`/`SimClusterHandle`
(`txn_prepare_pushing`/`txn_prepare_once`/`txn_decide_anchor`/
`push_resolution_if_decided`/`txn_resolve_participant`), mirroring the
existing `put`/`get`/`delete`/`scan` wrapper shape exactly. When a real-
thread test's isolation claim turns out to be a race against a background
loop and a `SimCluster`/`SimEnv` fixture could express the same scenario,
prefer adding that deterministic sibling over trying to make the real-thread
test airtight against a process it cannot fully control.
## Appendix — SimCluster drop-table GC coverage (ADR 0061 rung D4 PR 3, 2026-09-07)

`sim_cluster_dynamo_drop_table.rs` is the deterministic `SimCluster`
coverage for dropped-table GC (ADR 0024), driven through the real
`DeleteTable` wire operation against every node's own real
`animus_cp_data::host::Reconciler` (D4 PR 1) — a driver-plus-assertions
PR, no `host.rs` changes. `SimCluster::storage(node, tablet) ->
MemoryEngine` (new this rung, mirroring `animus-cp-data/tests/
reconciler_corpus.rs::Cluster::storage`'s own "reads back empty"
convention) is the physical-reclaim observable: a reclaimed tablet's
engine, read back through the same `MemoryTabletEngines` registry the
node's reconciler opens from, is a fresh, empty one. Four of five
scenarios converge (base table, GSI cascade via `SimCluster::drain_gsi`,
create-then-immediately-drop, drop off a rebalanced replica set); the
fifth found a real gap — a node crashed while hosting a table, restarted
only after the drop has already converged elsewhere, never reclaims its
own leftover tablet engine, because `host::Reconciler::gather_facts`
derives every fact solely from tablets `Metadata` *currently* names, and
the dropped tablet is synchronously absent from it by the time the fresh
post-restart `LocalState` ever gets a first look — see ADR 0061's
matching 2026-09-07 "D4 PR 3" amendment for the full mechanism and the
seeds it was confirmed at. Kept as one `#[ignore]`d regression
(`scenario_4_a_node_crashed_during_the_drop_and_restarted_leaks_its_
engine`) rather than fixed here — a real fix would need a new
probe-existing-local-engines-not-in-Metadata capability on `EngineFactory`
and both its implementors, genuine new mechanism out of this PR's own
scope. `crates/animusd/tests/drop_table_gc.rs`/`drop_table_index_
cascade.rs` were left whole, unconverted — every test in both interleaves
real-disk `LsmEngine` WAL-file assertions with metadata/hosting
convergence in one body, a shape this fixture's `MemoryEngine` tier
cannot stand in for.

## Appendix — issue #722 fixed: the crashed-during-the-drop reclaim gap D4 PR 3 found (2026-09-07)

The gap the previous appendix names — `scenario_4_a_node_crashed_during_
the_drop_and_restarted_leaks_its_engine`, kept `#[ignore]`d as "not fixed
by this PR (driver+assertions scope only)" — is now closed, in
`animus-cp-data::host` (not here): `EngineFactory` gained `local_tablets(&
self) -> BTreeSet<TabletId>`, the reconciler's second fact source
alongside replicated `Metadata`, consulted exactly once (this node's very
first tick after construction, never a later one). See `crates/animus-cp-
data/CLAUDE.md`'s host-module entry for the mechanism, the `known`-set
safety argument (an engine only ever exists locally for a tablet id this
node has itself observed as real, so a locally-present id absent from both
the current tablet map and every live in-place-split intent's own children
is always a genuine leftover, never a tablet that merely hasn't appeared in
`Metadata` yet), and `docs/adr/0024-drop-table-data-gc.md`'s 2026-09-07
amendment for the full incident and its restored restart-time guarantee.

**This crate's own contribution**: the production `EngineFactory` impl,
`LsmTabletFactory` (`lib.rs`) — `local_tablets` lists this node's data
directory once (the identical `env.list()` call `probe`/`destroy` already
make) and parses each filename's own `db-t{tablet}-` prefix via the new
`parse_tablet_id_from_lsm_filename` (the inverse of `tablet_lsm_prefix`,
unit-tested in `lsm_tablet_filename_tests` — including the `db-t5-*`
vs. `db-t51-*` disambiguation `tablet_lsm_prefix`'s own doc names, and that
the bare control/syskv engine's own `db-MANIFEST`/`db-wal-*`/`db-sst-*`
files are never misread as tablet engine files). No `animus_cp_data::
host::plan`/`Reconciler` change was needed on this side — only the trait
implementation.

**The formerly-`#[ignore]`d scenario is now a positive, un-ignored
assertion**, renamed `scenario_4_a_node_crashed_during_the_drop_and_
restarted_reclaims_its_engine` (`sim_cluster_dynamo_drop_table.rs`),
replayed at the original six investigation seeds
(`0xE4AF_0004`, `0xE4AF_4000..=0xE4AF_4004`) plus ten more
(`_over_seeds`). **Two real test-harness bugs, unrelated to the fix
itself, were found and fixed delivering this positive assertion — both
worth recording as general lessons, not just this scenario's own
footnotes**:

- **The victim node must be neither the tablet's own data-plane leader NOR
  the control-plane's own leader.** The scenario's original victim
  selection only excluded the data-plane leader; crashing a victim that
  also happened to be the control-plane leader forced a control-plane
  election before `DeleteTable`'s own 10s commit-wait could ever succeed —
  an entirely different (and, empirically, not always fast enough under
  this fixture's own polling) scenario the test was never trying to
  exercise. A 200-seed scan at an unrelated fresh seed range found this
  hit roughly half the time; fixed by excluding
  `cluster.control_leader_index()` too — a 3-node cluster always has a
  node that is neither.
- **`assert_reclaimed`'s own convergence check was split across two
  passes — a metadata/hosted-set poll, then a separate, unwaited engine
  read — which is unsound for a just-restarted node specifically.** A
  freshly restarted control `RaftNode` in this fixture starts from a
  genuinely blank `Metadata` (see `sim_cluster.rs`'s own `restart` doc),
  indistinguishable at that instant from "already caught up to the table
  being dropped" — so the metadata/hosted-set half of the check could
  (and, for the pinned seed, did) converge on the very first poll, well
  before the reconciler had ticked even once, and the separate post-loop
  engine read then observed stale, pre-crash content and failed on
  otherwise-correct behavior. Fixed by folding all three observables
  (metadata absence, hosted-set absence, engine-empty) into the SAME poll
  loop — this module's own doc now states the rule directly: never split
  one converged-or-timeout property across two differently-timed checks,
  the same root `CLAUDE.md` lesson wearing a new shape (a two-stage check
  where each stage looks correct in isolation).

**A matching real-disk regression** landed in `tests/drop_table_gc.rs`:
`a_node_stopped_before_the_drop_and_restarted_after_reclaims_its_leftover_
engine` — a real 3-node, one-process-per-node cluster, node 2's whole
process stopped (`shutdown_graceful()`) before `DROP TABLE`, the drop
issued and fully converged on the two live nodes, only then node 2
restarted on the same directory/addresses
(`support::restart_same_addrs`) — its own leftover `db-t{tablet}-*` files
(`tablet_engine_present`, a new helper alongside the file's existing
`tablet_wal_present`) are gone within a bounded converge-or-timeout poll.
Run 3x locally with no flake before landing.

## Appendix — SimCluster auto-split BYTE trigger coverage (ADR 0061 rung D4 PR 2, 2026-09-07)

Closes the "auto-split's own `tokio::time` conversion" residual D4 PR 1's
own entry above names. Two widenings, one new fixture knob, one new
manual-drive method, one new scenario module — see ADR 0034's and ADR
0061's matching 2026-09-07 amendments for the full design record; this
entry is the crate-local pointer + the module's own gotchas.

**`auto_split_loop` (`lib.rs`) is now `async fn auto_split_loop<E: Env, R:
RelayClient>(ctx: ClientCtx<E, R>, thresholds: AutoSplitThresholds)`** —
previously concrete `ClientCtx` (i.e. `ProdEnv`-only). Its two per-tablet
bookkeeping maps (`last_triggered`, `last_counted`) are `BTreeMap<TabletId,
Nanos>` now, read via `ctx.env.now().duration_since(at)` instead of
`tokio::time::Instant::elapsed()` — `Nanos` has no `Add<Duration>`, the
same `saturating_add`/`duration_since` shape rung C5 step 3b's own
conversion notes already state (above). `tokio::time::sleep(AUTO_SPLIT_
INTERVAL)` became `ctx.env.sleep(..)`. One more bare `CpGroup` (inside the
min-tablets arm's own local `best: Option<(TabletId, u128, CpGroup)>`)
needed widening to `CpGroup<E>` to compile generically — the one place a
generic bound didn't automatically propagate from the function signature
alone. Both production spawn sites (`BoundNode::start_with`'s combined and
data-only branches, unchanged) still infer `E = ProdEnv, R =
AnimusdRelayClient` from `ClientCtx`'s own definition-site default with
zero call-site changes.

**`index_drain::{inplace_split_driver_tick, gsi_caught_up}` were ALSO
widened** (`<E: Env, R: RelayClient>`/`<E: Env>`, previously concrete) —
orthogonal to `auto_split_loop` itself, but necessary for the fork's own
control-plane cutover (`MetaCommand::CutoverSplit`) to be reachable under
`SimEnv` at all: the CP data plane's real `host::Reconciler` (wired in
since D4 PR 1) only *forks* an in-place split; the cutover that actually
activates both children and retires the parent is a SEPARATE per-node
loop, `index_drain::change_consumer_loop`, which `SimCluster` has never
spawned as a background task (see the SimCluster "Design decisions"
section above — it drives Streams/PITR/GSI-drain machinery this fixture
has no general need for). `inplace_split_driver_tick`'s own callees
(`seal_now`/`pitr_seal_now`/`drain_tablet`/`ClientCtx::propose_schema`)
were already generic since rung C5 step 3b, so this widening needed no
further fan-out.

**`SimCluster` (`sim_cluster.rs`) gains two members, both new this rung**:

- **`SimCluster::set_auto_split_thresholds(thresholds: AutoSplitThresholds)`**
  — spawns `auto_split_loop` on EVERY node right now, mirroring D4 PR 1's
  own `heartbeat_loop` spawn exactly, and stores `thresholds` in a new
  `SimCluster::auto_split: Option<AutoSplitThresholds>` field so
  `SimCluster::restart` respawns it identically on a restarted node (whose
  `Simulator::stop` drops the task along with everything else it owned —
  the identical reasoning `heartbeat_loop`'s own restart-respawn already
  has). **Defaulted `None` (off)**: every scenario across every other
  `sim_cluster_*` module never calls this, so it changed no existing
  scenario's behavior.
- **`SimCluster::drive_inplace_split_cutover(node: u64)`** — drives ONE
  pass of `index_drain::inplace_split_driver_tick` for every currently-
  `Splitting` tablet `node` leads, mirroring `SimCluster::drain_gsi`'s own
  pre-existing manual-drive shape for `drain_tablet`. A no-op (fast) on a
  node leading no `Splitting` tablet, so calling it on every node every
  poll tick is cheap — every scenario below does exactly that inside its
  own `run_for`-interleaved poll loop.
- **`SimCluster::is_leader_local(node, tablet) -> bool`** — a thin public
  wrapper over the pre-existing `SimClusterHandle::is_leader_local`
  (`leader_index_of` already used it internally); exposed so a scenario
  can assert the leader-gate's own precondition directly (a non-leader's
  `ctx.edge.cp_leader(tablet)` answers `None` — this predicate is that same
  fact, one layer down).

**New module: `sim_cluster_auto_split.rs`** — five scenarios (byte-
threshold crossing forks exactly once; staying below threshold never
splits; a regrown child forks again after modest writes don't; a
leadership move mid-window still yields exactly one fork; a crashed-and-
restarted node converges via the issue #722 fix), each replayed at 5
seeds. `ANIMUS_SEED=<seed> cargo test -p animusd --lib <test name>`
replays any one, per the repo convention. `cargo test -p animusd --lib`:
321 → 331 (+10, 0 regressions, 3 ignored throughout).

**Two real-behavior gotchas the module's own build found — both fixed in
the test harness, neither a production bug — worth recording as general
`SimCluster`-authoring lessons, not just this module's own footnotes:**

- **A write issued after `set_auto_split_thresholds` can genuinely land
  mid-fork and must retry through the manual cutover driver, not just
  wait.** `SimCluster::dynamo`/`put`/etc. all advance virtual time
  internally (`spawn_and_capture`'s own `run_for`), so once the loop is
  armed, a later write in the same scenario can find its target tablet
  `Splitting` (frozen for cutover) and get refused with the house `"; retry"`
  transient error (`index_drain::is_retryable_elsewhere`'s own
  convention). Since this fixture never spawns the cutover driver as a
  background loop, a plain "wait a bit and retry" helper spins forever —
  the retry helper must ALSO call `SimCluster::drive_inplace_split_
  cutover` on every node on each attempt, or the freeze never clears.
- **A crashed-but-muted node's own stale "I am still leader" belief
  breaks an unfiltered leader-index scan.** `SimCluster::leader_index_of`/
  `SimClusterHandle::leader_index_of` scan every node id unconditionally —
  a `SimCluster::crash`ed former leader's own `RaftKvNode` never receives a
  higher-term message telling it to step down (muted, not stopped), so it
  keeps reporting itself leader forever. A scenario that crashes a leader
  and polls for a NEW one must scan only the live node ids directly
  (`is_leader_local` per id), never the cluster-wide accessor, or the poll
  spins to its own timeout finding the same (crashed) leader every pass.

**ProdEnv test disposition** (`tests/cp_plane.rs`): `tablet_auto_splits_
when_it_grows` and `already_split_tablet_splits_again_once_it_regrows`
removed (replaced by scenarios (a) and (c) respectively).
`tablet_auto_splits_on_bytes_with_skewed_value_sizes` stays — its
byte-weighted-median quantitative-balance claim (correlating written keys
against their real post-split token ranges) isn't reproduced by the new
sim scenarios, which don't correlate a DynamoDB item's `pk` to its hashed
token range. `cp_tablet_splits_and_both_halves_serve` stays at this PR's
own close (a different subject: the MANUAL raw-`ClientRequest::
SplitTablet` path, not the byte trigger) — **later converted by C-15/ADR
0061 rung O (2026-09-20)** to `sim_cluster_cp_plane.rs::cp_tablet_splits_
and_both_halves_serve`, see the closed-C-15 appendix below.
`f11_split_alignment.rs` and `inplace_split_e2e.rs`'s Streams
test stay (Streams remains documented `ProdEnv`-only for this fixture);
`inplace_split_e2e.rs`'s paced-continuous-writer test stays (real-thread
timing + admin HTTP). `auto_split_min_tablets.rs`/`auto_split_ops_rate.rs`
are untouched — other triggers (ADR 0067/W-09), out of this rung's own
scope.

## Appendix — SimCluster coverage for the backup janitor's own loop (ADR 0061 rung D4 PR 5, 2026-09-07)

Closes D4's own "the backup janitor needs `client_ctx_host.rs`'s impls
widened" residual, the last item D4 PR 1/2/3's own doc entries named as
still open (D4 PR 4, join/growth, remains open — out of this PR's scope).

**Widening (`client_ctx_host.rs`, `backup_janitor.rs`)**: `ClientCtx`'s
four implementations of `animus_node::host`'s `ControlLeaderHost<E>`/
`BackupObjectStore`/`BackupJanitorProgressHost`/`TtlScanHost` traits
widened from `impl X for ClientCtx` (concrete `E = ProdEnv, R =
AnimusdRelayClient`) to `impl<E: Env, R: RelayClient> X for ClientCtx<E,
R>` — a pure signature change: every field/method each impl delegates to
(`self.edge.leader_handle()`, `self.backup_store`, `self.backup_janitor_
progress`, `edge.hosted_groups()`, `dynamo::kind_write_item_at_leader::<E,
R>`) was already `E`/`R`-agnostic or already generic since earlier rungs
(D3 PR 2a for `ClusterEdgeState::control`, C5 for `kind_write_item_at_
leader`). `TtlReaperProgressHost` (a fifth impl in the same file, sharing
`BackupJanitorProgressHost`'s exact shape) was deliberately left
concrete — nothing in this rung's own scope needs it generic, and it
coexists fine as a separate, non-overlapping impl on the same bare
`ClientCtx` default-type-parameter alias. `animusd::backup_janitor`'s own
thin wrapper widened the same way: `fn backup_janitor_loop<E: Env, R:
RelayClient>(ctx: ClientCtx<E, R>)`. Production's two real spawn sites
(`spawn_common_tail`) needed zero changes — they pass a concrete
`ClientCtx`, so `E`/`R` infer to `ProdEnv`/`AnimusdRelayClient` exactly as
before. `animus_node::host`'s own trait definitions needed **no** change.

**Store choice: `SimCluster` now builds every node's `ClientCtx::
backup_store` as `BackupStoreHandle::S3` wrapping a clone of ONE shared
`animus_sim::SimSegmentStore`** — not a per-node `Fs`-shaped placeholder
directory the way `segment_store` (still unread by anything this fixture
drives) and every other still-untouched field stays. This is the faithful
choice, not a simplification: `BackupStoreHandle::S3` already holds
`Arc<dyn animus_env::SegmentStore>` specifically so a test can substitute
a fake transport (`lib.rs`'s own `s3_store_handle_tests` does the
identical thing over `animus_s3::fake::FakeS3`), and a real `s3://`
bucket genuinely has no per-node locality — sharing one `SimSegmentStore`
is what makes this rung's leader-gating scenario meaningful at all (a
per-node-local store would make "did a follower's janitor touch the
store" trivially true by construction, since it would have its own
private copy to *not* touch). `SimCluster::new` builds the store once
(`SimSegmentStore::new(sim.env(ids[0].clone()))` — which node's handle
constructs it doesn't matter, since it draws off the `Simulator`'s one
shared RNG stream regardless) and every node's own `ClientCtx` wraps
`Arc::new(backup_store.clone())` around it; `SimCluster::restart` leaves
`ctx.backup_store` untouched (only `control`/`relay`/`edge` are
reassigned), so a restarted node's respawned janitor loop still shares
the identical store. `SimSegmentStore`'s own fault knobs (ack-lost,
unavailability windows) stay at their default-off — this rung's scenarios
test the janitor's own logic, not the store's fault-injection surface.

**`backup_janitor_loop` is spawned unconditionally on every node**, in
both `SimCluster::new` and `SimCluster::restart` — mirroring
`heartbeat_loop`'s own always-on D4 PR 1 spawn, not `auto_split_loop`'s
opt-in `set_auto_split_thresholds` shape: this loop's own leader gate
(`ControlLeaderHost::control_leader()` answering `None`) already makes a
non-leader's tick a cheap idle `Idle`-phase sleep, so there is no reason
to gate spawning it behind an opt-in the way a genuinely disruptive
background trigger (auto-split) needs to be.

**New `SimCluster` accessors** (`sim_cluster.rs`): `backup_store() ->
SimSegmentStore` (a cheap clone of the one shared store, for direct
assertions/seeding — `SimSegmentStore::stored_ids()` is a plain sync
method, so a test can inspect landed state with no simulator drive at
all); `seed_backup_object(id, bytes)` (drives a real `SegmentStore::put`
via `spawn_and_capture` on node 0's own env — the spawning node is
arbitrary, mirroring `client_env`'s own "any env will do" reasoning);
`backup_janitor_progress(node) -> JanitorProgress` (the identical `GET
/admin/backup-store` read, a plain lock/clone/drop); `propose_meta
(command: MetaCommand) -> ProposeResult` (a new, general-purpose sibling
of `set_table_throughput`'s own hand-rolled `self.controls[leader]
.propose(..)` — used by the backup-janitor corpus to drive
`BeginBackup`/`RecordBackupTabletComplete`/`CompleteBackup`/`FailBackup`/
`MarkBackupDeleted`/`DeleteBackup` the identical way `animus-control/
tests/backup_catalog.rs`'s own `propose_accepted` helper does against a
bare `RaftNode`); `transfer_control_leadership_to(target)` (a real
`RaftCore::transfer_leadership` handoff, retried — bounded — since a
single arm attempt only succeeds if `target`'s own log has already caught
up to the leader's current commit index at that precise instant, the
identical one-shot-arm caveat this file's own issue #405 entry documents
for `admin_remove_control_member`'s self-removal transfer).

**Five scenarios** (`crates/animusd/src/sim_cluster_backup_janitor.rs`,
12 tests including `_over_seeds` siblings at 5 seeds each): (a) a
completed (`Available`) backup marked deleted is reclaimed — manifest and
data-chunk objects gone, catalog row gone, the leader's own
`JanitorProgress` ending `Idle` having seen the backup and reclaimed both
objects; (b) a `Failed` backup (no `MarkBackupDeleted` involved) is
reclaimed the identical way; (c1) a follower's own `JanitorProgress`
never leaves `Idle` while the leader alone reclaims; (c2) a real
leadership transfer issued immediately after `MarkBackupDeleted` commits
still converges to exactly one reclaim with no error recorded on any
node's own progress; (d) the control-plane leader crashes right after
`MarkBackupDeleted` commits and is restarted only once the survivors have
already reclaimed the backup on their own — the restarted node's own view
converges too; (e) an `Available` backup (never marked, never failed) is
never touched over a long window. `ANIMUS_SEED=<seed> cargo test -p
animusd --lib <test name>` replays any one (repo convention) — scenarios
(a) and (c1) were replayed this way as part of this PR's own gate run.

**One real gotcha found and fixed building scenario (d), not a production
bug**: the first draft called `propose_meta(MarkBackupDeleted)` then
immediately `crash(victim)` with zero intervening virtual time —
`propose` only appends to the leader's own local log and returns
`Accepted` the instant that append happens, never "committed to a
majority," so the entry was stranded unreplicated on the log the crash
was about to mute; the two survivors never saw the backup marked at all,
and the poll spun to its own 20s timeout every run. Fixed with a short
`run_for` (well under the janitor's own 200ms tick, so the crash still
lands before the about-to-crash leader's own tick could finish the whole
reclaim itself) between the propose and the crash — see `docs/
engineering-lessons.md`'s matching entry for the general lesson.

**No janitor bug found** — all five scenarios held at every seed tried.
`dynamo_backup.rs`'s own `create_backup_round_trip_survives_table_drop_
and_janitor_reclaims` stays untouched: its own janitor-convergence
assertion (the very last one in the test) is fused into one long test
that also proves the DynamoDB wire shapes this fixture cannot reach at
all (`SimCluster` drives no backup/restore wire operations, ADR 0061 rung
D2's own named residual) — nothing to separate out. `cargo test -p
animusd --lib`: 331 → 343 (+12, 0 regressions, 3 ignored throughout, same
as every prior D4 rung).

**Gates**: `cargo fmt --all --check` (clean); `cargo clippy -p animus-node
-p animusd --all-targets --all-features -- -D warnings` (clean); `cargo
test -p animus-node` (132 lib + 3 + 2 integration = 137 passed, proving
the trait definitions are untouched); `cargo test -p animus-control --test
backup_catalog` (3 passed, the state machine this loop drives, untouched);
`cargo test -p animusd --lib` (331 passed before, 343 passed after, 0
regressions); `cargo build -p animusd --all-targets` (clean); `cargo test
-p animusd --test dynamo_backup --test dynamo_restore --test dynamo_pitr`
(before and after this change, both green — the janitor and the widened
host impls are on their real-socket path too); `ANIMUS_SEED` replay of
scenarios (a) and (c1). `Cargo.lock` unchanged.

## Appendix — SimCluster coverage for online growth and decommission (ADR 0061 rung D4 PR 4, 2026-09-07), closing D4 and C-04

Closes D4's last open item — every prior D4 PR (1, 2, 3, 5) named
join/growth as the one thing left. Unlike those four, which each widened
an *existing* production loop to the `Env` seam, this rung adds genuinely
new fixture mechanism: `SimCluster::new` fixes the whole node set at
construction (this file's own SimCluster module doc), and production's
real growth/join constructors (`run_node_join`/`BoundDataNode::
start_data_with_growth`) are real-socket `ProdEnv`-only entry points with
no generic loop underneath to widen.

**`SimCluster` gains `grow(role)`/`drain(node)`/`remove(node)`**
(`sim_cluster.rs`, five new signatures total including two private
helpers). `grow` supports `role = "data"` only — a `"combined"` growth
node (a new **control-plane voter**, joining the live Raft quorum via
`change_membership`) needs `self.controls` itself to grow, a materially
different mechanism than a data-only node's `ControlHandle::Remote`
mirror; scoped out and named as a follow-up, not attempted. `grow` builds
a fresh node exactly like `SimCluster::new` does for the initial set
(its own `ClientCtx`/reconciler/heartbeat/janitor/auto-split spawns), but
with `ControlHandle::Remote` — the fixture's first non-voter node — and
self-registers via the same `RegisterNode`+`UpsertMember{Active}`
control-plane bypass `SimCluster::seed_members` already uses for the
initial set (deliberately not the real relayed `admin_add_member`
promotion dance — see `grow`'s own doc for why). Route tables
(`client_route`/`intra_route`) are patched in one shot across every
existing node at grow time — not a `route_sync_loop`/`intra_route_
sync_loop` equivalent, since this fixture already holds every `ClientCtx`
in one process (see `grow`'s own doc). `drain`/`remove`, by contrast,
drive the REAL `ClientCtx::admin_drain`/`admin_remove_member` primitives
(already `<E, R>`-generic since rung C5 step 3a) off the control leader's
own `ClientCtx`, exactly like production's admin HTTP handler does — no
fixture bypass on the decommission side.

**The one genuinely new mechanism: `ControlHandle::Remote`'s real
mirror-sync logic, under `SimEnv` for the first time.** Production's own
`remote_metadata_watch_loop`/`remote_metadata_sync_loop` are structurally
unreachable here (a bare `ClientCtx` defaults to `ProdEnv`/
`AnimusdRelayClient`, and the retry backoff is a bare `tokio::time::
sleep`) — `spawn_remote_mirror_sync_loop` (new, private to `sim_cluster.
rs`) is a `SimEnv`-native reimplementation of the identical long-poll wire
protocol (`ClientRequest::WatchMetadata`/`Status`, `RemoteControlClient::
observe`/`observe_delta`) against the exact same `animus_node::
control_handle::RemoteControlClient<R>` type production wraps — a new
implementation of the same protocol, not a generalization of the
production function, so what's under test is the real mirror
observe/delta/leader-hint logic, only the executor/sleep primitive
differ. **Naming gotcha worth knowing before touching this code**: this
crate's own `use super::*` brings a `RemoteControlClient` type alias bound
to `R = AnimusdRelayClient` into scope, useless here — `grow` imports the
*generic* `animus_node::control_handle::RemoteControlClient` under a
distinct name (`GenericRemoteControlClient`) specifically to avoid
silently resolving to the wrong type, the identical "a bare alias resolves
to its own default, never the enclosing generic scope" gotcha rung C5 step
3a's own doc already records for `ControlHandle` in a different file.

**Five scenarios, `crates/animusd/src/sim_cluster_growth.rs`**, each
replayed at 5 seeds (`ANIMUS_SEED=<seed> cargo test -p animusd --lib
<test name>` replays any one; primary seeds `0x6706_0001`(a)/
`0x6706_0002`(b)/`0x6706_0003`(c)/`0x6706_0004`(d)/`0x6706_0005`(e)): (a)
grow 3→4 (data-only) converges and serves a genuinely forwarded write+read
(the new node hosts no replica of the table at all); (b) growth then
**three** `CreateTable`s (not one — `rebalance_step`'s own max−min ≤ 1
bound is already satisfied by a single tablet's 1,1,1,0 load, so nothing
would ever move; a real first-draft mistake caught while building this
scenario, recorded in `docs/engineering-lessons.md`) rebalances a replica
onto the new node, with `assert_no_zombie_groups` proving the displaced
replica was actually torn down; (c) grow, wait for a rebalance-placed
replica, then `drain`+`remove` — every replica re-homes onto the three
original survivors at the original RF, no zombie group, no node still
naming the removed id, and a later `grow` mints a strictly higher index,
never the removed one; (d) the control-plane leader crashes between
`grow`'s own two `MetaCommand` proposes, reproduced by hand via
`SimCluster::propose_meta` with virtual time advanced between the first
propose and the crash (the propose-then-crash lesson) — the follow-up
propose finds the new leader and still commits; (e) the new node is
partitioned from **every** control voter (not merely the leader — the
mirror's own `seeds` list is the whole pre-growth voter set, and its
long-poll falls through every seed in turn) while a schema change commits,
the partitioned mirror provably does not see it, and it catches up once
healed.

**No product bug found** — the `ControlHandle::Remote`-under-`SimEnv`
path, new surface and the likeliest place for one, held at every seed
tried; every scenario passed on its first full clean run.

**ProdEnv conversion: none.** Every one of the eight real-socket binaries
this rung's own scope named (`cluster_growth.rs`/`seed_join.rs`/
`seed_join_allocated.rs`/`data_join.rs`/`decommission.rs`/`data_only.rs`/
`tablet_rf_self_heals.rs`/`learner_reconfigure.rs`) mixes a real-socket
concern this fixture cannot reach into every one of its tests (a real
`--seed ADDR` join/CLI discovery, dashboard health over a real admin port,
genuine process role assembly, `provision_tablet`'s RF self-heal, or
learner/non-voting membership-class fault injection — a different
membership dimension than plain active-member growth/decommission) — none
is left whole-and-unconverted by omission; each was checked and is stated
here. All eight stay exactly as they were, unchanged, verified by the
real-socket sanity run in the Gates line below.

**This closes D4, and with it C-04** — see `docs/roadmap.md`'s matching
addendum and ADR 0061's "D4 PR 4" amendment for the full closing account,
including what remains unowned by any planned rung.

`cargo test -p animusd --lib`: 343 passed before, 353 passed after (+10, 0
regressions, 3 ignored throughout both, full run 301.15s).

**Gates**: `cargo fmt --all --check` (clean, after one formatting fix);
`cargo clippy -p animusd --all-targets --all-features -- -D warnings`
(clean; `animus-node` untouched by this rung, so its own clippy gate did
not apply); `cargo test -p animusd --lib` (343 passed before, 353 passed
after, 0 regressions); `cargo build -p animusd --all-targets` (clean);
real-socket sanity on the eight named binaries — `cargo test -p animusd
--test cluster_growth --test seed_join --test seed_join_allocated --test
data_join --test decommission --test data_only --test tablet_rf_self_heals
--test learner_reconfigure` (20 tests, all green); `ANIMUS_SIMCLUSTER_
SEEDS=10 cargo test -p animusd --lib sim_cluster_corpus` (3 passed, 1
ignored, 205.88s); `ANIMUS_SEED` replay of scenarios (a) and (c) at their
pinned seeds (both green). `Cargo.lock` unchanged.

## Appendix — SimCluster coverage for TransactWriteItems/TransactGetItems (ADR 0061 rung F, C-06 PR 3, 2026-09-07)

Closes the first of D2 PR 1's two named residuals (`TransactWriteItems`/
`TransactGetItems`; PartiQL is PRs 5-6's own scope). `dynamo::
dispatch_item_op` — the generic item/query core `SimClusterHandle::dynamo`
drives — gained two match arms calling `run_transact`/`run_transact_get`
(both already `<E, R>`-generic since C-06 PR 2's own signature-and-timer
widening, zero new mechanism) the identical call shape `run_operation`'s
own arms already use. `run_operation`, `execute_statement`,
`execute_transaction`, and `run_batch_execute_statement` are byte-identical
— the D2 PR 1 lesson repeated once more: this rung deliberately does not
route `run_operation`'s own production arms through the generic core.

**Two new small `SimCluster` primitives** (`sim_cluster.rs`), used only by
scenario (g) below: `txn_prepare_only(node, table, anchor,
participant_spans, key, value)` stages ONE write of a raw 2PC transaction
directly via `ClientCtx::txn_prepare` and deliberately never decides or
resolves — this fixture's own way of expressing "the coordinator crashed
right after prepare," mirroring `cp_txn.rs`'s own `prepare_via_any_node`
idiom (drive prepare, then simply stop) but via a direct in-process call
(which already resolves/forwards to the correct tablet leader) rather than
a hand-rolled per-node wire retry loop; `raw_get(node, table, key,
consistent)` is a routed read of an arbitrary physical key, the
raw-plain-KV sibling of `SimClusterHandle::get`'s item-shaped (`pk`/`sk`
`AttributeValue`-encoded) read. Every other scenario issues real DynamoDB
wire JSON through `SimClusterHandle::dynamo`.

**New module: `crates/animusd/src/sim_cluster_dynamo_transact.rs`**, 7
scenarios (`_over_seeds` at 5 seeds each, 14 tests total): (a) a commit of
two `Put`s plus a passing `ConditionCheck` across two different tables,
readable afterward with `ConsistentRead: true` from a different node; (b) a
failing `ConditionCheck` cancels the whole transaction —
`TransactionCanceledException` with per-action `CancellationReasons` and no
partial write, even though both `Put`s precede the failing check in list
order; (c) `ClientRequestToken` idempotency (a same-token retry after
commit is cached — an `ADD` counter proves no re-run; a different payload
under the same token is `IdempotentParameterMismatchException`); (d)
`TransactGetItems` never observes a torn pair under a concurrent writer,
driven as genuinely racing tasks (a sequential writer + two reader loops,
all spawned before one shared `Simulator::run_for`, mirroring `SimCluster::
dynamo_concurrent`'s own shape but with a writer issuing several sequential
calls from inside one task); (e) a transaction issued on a node hosting no
replica of either table's tablet is forwarded and commits (a 7-node cluster
with two RF-3 tables always leaves at least one idle node, found via
`SimCluster::hosted_tablets` — never by parsing a `NodeId` back into an
index, this file's own documented gotcha); (f) the internal
idempotency-table bootstrap race the ADR's own Risks section named up
front — two token-bearing transactions from two different nodes racing
`ensure_txn_idempotency_table`'s `CreateTableSchema` propose in the same
tick (`SimCluster::dynamo_concurrent`) — **no product bug found**: exactly
one proposal wins (`Metadata`'s own schema-catalog first-committer-wins
exclusivity) and both transactions commit regardless of which won; (g) the
coordinator stages both participants and never decides, with virtual time
advanced between the last prepare and a real `SimCluster::crash` of the
coordinator, then a `SimCluster::restart`.

**Two real findings, both now fixed — scenario (g) is green, not a
`dynamo.rs`/coordinator/idempotency bug at either stage.** Diagnosed, and
confirmed fixed, at both stages:

**Stage 1 (issue #731, fixed)**: every poll attempt after the crash used
to return the identical `SimRelayClient::relay`-native timeout text,
unchanging across the full budget and every seed tried, while a
same-cluster-state plain (non-transactional) forwarded `GetItem` on a
different key succeeded immediately. Root cause: `animus_node::sim_relay::
SimRelayClient::serve_loop` (a different crate) used to be one task per
node processing inbound relay requests strictly sequentially, `.await`-ing
each request's own handler *inline* before looping back to receive the
next message. Recovering an in-doubt transaction from a **forwarded** read
(`cp_get_local_resolving_inner`'s `FastRead::Foreign` arm →
`confirm_or_push` → `txn_status`/`txn_recover`/`txn_verify`) can need the
*serving* node's own handler to issue a further, nested outbound `relay()`
call to a third node (whichever leads the anchor's own tablet) before it
can answer the first request — but that nested call's own reply could only
ever be delivered by the same `serve_loop` task currently blocked awaiting
the handler: a genuine self-deadlock, resolved only by the nested call's
own timeout. This was the first `SimCluster` scenario in this crate whose
own forwarded handler needs a second hop — reachable only via a crash
forcing re-election away from whichever node originally led every touched
tablet, combined with a **forwarded** (not locally-served) read.
Production's real `AnimusdRelayClient` has no analogous bottleneck (each
inbound TCP connection is its own `tokio::spawn`ed task) — this was always
a `SimRelayClient`-only, fixture-only limitation, never reachable in a
real cluster.

**Fixed**: `SimRelayClient::serve_loop` now dispatches each inbound
`Request` onto its own `env.spawn_task`ed task rather than awaiting it
inline (`crates/animus-node/src/sim_relay.rs`), mirroring production's own
one-task-per-connection shape — see that module's own "One task per
inbound request" doc section, `docs/adr/0061-testability-node-crate-
simulator.md`'s "#731 closed" addendum, and `docs/engineering-lessons.md`'s
matching entry for the full mechanism.

**Confirmed directly**: with the fix applied, this scenario's own poll
loop no longer returns the relay timeout text at any seed tried — it
returns `Err("transaction covering this key is still pending; retry")`
instead, unchanging across the full budget, which is
`cp_get_local_resolving_inner`'s own `TxnDecisionStatus::Pending` arm,
reached only once `confirm_or_push`/`txn_recover` have both run to
completion (proof the nested relay hop now succeeds).

**Stage 2 (issue #737, fixed 2026-09-07)**: `txn_recover`
(`txn_coordinator.rs`) never used to get past its own grace check. Traced
directly: whenever `self.cp_route(record_table, record_key)` resolves to
anything other than `CpRoute::Local` — the ordinary case here, since this
on-demand push runs on the *reading* node's own leader (the participant's
tablet), not necessarily the *anchor*'s — `now_ms` used to be computed as
`self.env.now().duration_since(self.env.now())`: the elapsed gap between
two back-to-back clock reads, near-zero, not an absolute timestamp.
Checked against `now_ms < view.created_ts.wall_ms + RECOVERY_GRACE`, a
near-zero `now_ms` made that comparison true forever, so `txn_recover`
declined (`Pending`) on every call, permanently — pre-existing, introduced
by ADR 0061 rung C5 step 3b's `tokio::time::Instant::now().elapsed()` →
`Env` conversion (see that rung's own bullet above: "reproducing the
identical near-zero result rather than 'fixing' what reads like a
pre-existing latent bug — an incidental bug gets its own PR"). It was
unreachable before the #731 fix only because that deadlock intercepted
every recovery attempt before `txn_recover` was ever actually called.

**Fixed**: both `txn_recover` call sites now share one clock-read helper,
`recovery_grace_now_ms` (`txn_coordinator.rs`) — an absolute `env.now()`
read on every non-`Local` route (the pusher's own `env`), matching the
`Local` arm's existing `leader.env().now()` read and the identical
conversion `animus_cp_data::hlc::Hlc::mint` uses to produce `wall_ms` in
the first place — instead of the elapsed-duration computation above. See
that helper's own doc, its `recovery_grace_tests` unit coverage (a bare
`SimEnv`, no `ClientCtx`/`CpGroup` needed), `docs/adr/0018-cross-tablet-
transactions.md`'s matching 2026-09-07 amendment (the grace check's own
clock, stated explicitly), `docs/adr/0061-testability-node-crate-
simulator.md`'s "#737 closed" addendum, and `docs/engineering-lessons.md`'s
matching entry for the general lesson. `coordinator_never_finished_past_
prepare_recovers_atomically` and its `_over_seeds` sibling are renamed to
`coordinator_crash_after_prepare_recovers_atomically_to_commit`(`_over_
seeds`), un-ignored, and green at the pinned seed `0xC06F_0007` (=
`3228499975`) and every `_over_seeds` seed — **both issue #731 and issue
#737 are now closed**.

**ProdEnv conversion: none.** `dynamo_txn.rs`'s every test builds on
`create_table_pre_split` (a genuinely **split** table proving cross-tablet
behavior specifically via a real split boundary) — this fixture's
`SimCluster` never splits a hand/wire-created table at all (no scenario
here mints more than one tablet per table), so none of that file's tests
reproduce exactly; scenarios (a)/(b)/(d) above prove the identical
wire-level properties over two independently-created tables instead —
complementary coverage, not a byte-for-byte duplicate. `dynamo_txn_
cancellation.rs`'s own tests each cover a narrower or different specific
mechanic scenario (b) does not reach (`ReturnValuesOnConditionCheckFailure`
echo, a *write* action's own condition failing rather than a
`ConditionCheck` action, an all-`ConditionCheck` transaction, the
successful-commit "no `CancellationReasons` field" negative assertion,
`TransactionConflict`, the real split-plus-forwarding-hop case) — none is
subsumed. `dynamo_execute_transaction.rs` stays untouched (PR 5/6
territory). `txn_recovery_participant_spans.rs` stays: real wall-clock
`RECOVERY_GRACE` timing over a real 3-process cluster, a distinction this
rung's own scenario (g) inherits identically (its own recovery timing is
virtual). `cp_txn.rs`/`dynamo_txn_idempotency.rs` (issue #298) were run for
sanity only, never edited, per this series' own standing rule.

`cargo test -p animusd --lib`: 353 passed / 3 ignored before this PR → 365
passed / 5 ignored after (+12 passed, +2 ignored, 0 regressions).

**Gates**: `cargo fmt --all --check` (clean after one auto-fix); `cargo
clippy -p animusd --all-targets --all-features -- -D warnings` (clean);
`cargo build -p animusd --all-targets` (clean); real-socket sanity on
`cp_txn.rs`/`dynamo_txn.rs`/`dynamo_txn_cancellation.rs`/`dynamo_txn_
idempotency.rs`/`dynamo_execute_transaction.rs`/`txn_recovery_
participant_spans.rs` (37 tests, all green, unchanged since nothing in
these six files was edited); `ANIMUS_SEED` replay of scenario (a) (green)
and scenario (g) (reproduces the finding identically). `Cargo.lock`
unchanged.

**Issues #731 and #737 both fixed, 2026-09-07** (see this section's own
scenario-(g) paragraph above for both mechanisms): `SimRelayClient::
serve_loop` now dispatches each inbound forwarded request onto its own
task, closing the deadlock — confirmed directly, since scenario (g)'s own
poll loop no longer returns the relay-timeout text at any seed tried.
`ClientCtx::txn_recover`'s non-local grace-check now shares one clock-read
helper (`recovery_grace_now_ms`) with its `Local` branch, reading an
absolute `env.now()` on every route instead of the elapsed-duration
computation that used to decline recovery forever — `coordinator_crash_
after_prepare_recovers_atomically_to_commit` (renamed from `coordinator_
never_finished_past_prepare_recovers_atomically`) and its `_over_seeds`
sibling are un-ignored and green at the pinned seed `0xC06F_0007` (=
`3228499975`) and every `_over_seeds` seed, each replayed twice for
determinism. Both issues are closed. `cargo test -p animusd --lib`: 365
passed / 5 ignored before this fix → 367 passed / 3 ignored after (the two
tests move from ignored to passing; the three remaining `#[ignore]`d tests
are unrelated flake-issue characterizations, unmodified by this fix).

## Appendix — SimCluster coverage for Transact ops in the wire-corpus (ADR 0061 rung F, C-06 PR 4, 2026-09-08)

Closes the first of D2 PR 1's two named residuals for the actual
`Recorder`/`History`/`check_cycles` **corpus** specifically (C-06 PR 3
above closed it for the plain `SimCluster` smoke tier — this PR is the
fault-injecting corpus's own turn). `sim_cluster_dynamo_corpus.rs`'s
randomized op mix gains `TransactWriteItems` (two owned keys drawn from
the same client's own `owned` set — preserving the single-writer-per-key
discipline across both write mechanisms — two `SET items =
list_append(if_not_exists(items,:empty),:v)` `Update` actions plus an
always-passing `ConditionCheck` against a per-table `__guard__` marker,
sometimes carrying a fresh, call-unique `ClientRequestToken`) and
`TransactGetItems` (any two keys from the full modeled keyspace, always
feeding the shared history — real DynamoDB gives this op no
`ConsistentRead` parameter at all), riding the identical 8-cell fault
matrix every other op in this corpus already does. Atomicity is checked
by construction: both of a transact write's appends enter the shared
history as ONE `invoke`/`ok` entry, so `check_cycles` cannot observe one
half landing without the other. Isolation with respect to every other op
falls out for free, since a `TransactGetItems` observation lands in the
exact same `wr`/`rw` graph a plain `UpdateItem`/`GetItem(ConsistentRead:
true)`/`Query`/`Scan` already feeds. A dedicated deterministic probe,
`run_transact_probe` (run from every node in turn post-heal/drain,
mirroring `run_delete_probe`/`run_batch_write_probe`'s own placement),
proves the two shapes the randomized workload cannot safely produce: (1)
a genuinely failing `ConditionCheck` — asserts `TransactionCanceledException`
with correct per-action `CancellationReasons` and that NEITHER of the
transaction's other two actions landed; (2)/(3)/(4) a committed
`Put`+`Delete`+`Update`+passing-`ConditionCheck` transaction spanning both
tables with a `ClientRequestToken`, an identical retry under the same
token (cached outcome, no re-run), and the same token with a mismatched
payload (`IdempotentParameterMismatchException`).

**Residuals, named explicitly, not silently skipped**: a `Delete` action
inside a random transact write (would tombstone one of the same two owned
keys the list-append model tracks — the identical reason plain
`DeleteItem`/`BatchWriteItem` already stay out of `check_cycles`) and a
genuinely *reused* `ClientRequestToken` (a non-repeatable workload shape
no per-round random draw can safely produce without either undercounting
`ok_writes` on a cache hit or manufacturing a value-reuse hazard this
corpus's own global-uniqueness discipline forbids) — both proven instead,
deterministically, by `run_transact_probe`. GSI/LSI `Query`/`Scan` and
PartiQL remain out of scope (PRs 5-7's own territory), unchanged.

**Three real `SimCluster`/`ClientCtx` fixture bugs found and fixed, all
classified (b) per the task's own found-bug protocol** — a fixture/model
staleness gap, never a defect in the transact protocol itself:

- **Finding A**: a tokened `TransactWriteItems` auto-provisions the
  internal `__animus_txn_idempotency` table, shifting every node's total
  hosted-tablet count enough to trigger a real `rebalance_placement` move
  of this corpus's own modeled table on the `dynamowire_forward_heavy`
  cell (4 nodes, RF 2) — a move `SimClusterHandle::replicas_of`'s
  creation-time-frozen snapshot never reflects, so `run_scenario`'s
  durability check read an empty, no-longer-a-replica engine and reported
  every acknowledged write against it as lost. Fixed by a new
  `live_replicas` helper (a live `SimCluster::hosted_tablets` query),
  wired into every durability-check call site that used to read the stale
  snapshot, plus the analogous fix to `Nemesis::FollowerCrash`'s own
  victim selection.
- **Finding B**: `SimCluster` never spawns `animusd::txn_resolver_loop`,
  and the plain-`GetItem` local-read path (`cp_get_local_resolving_inner`)
  never calls `confirm_or_push` for a LOCAL (same-tablet) `Pending`
  intent — only a foreign one does. A `TransactWriteItems` whose anchor
  and sole participant land on the SAME tablet ("self-transaction"),
  abandoned mid-flight by a fault, therefore had no path to resolution in
  this fixture at all — `RaftKvNode::local_get`'s own documented
  "`Pending`-covered reads as absent" contract permanently masked the true
  committed value from this file's raw-`local_get`-based durability
  oracle, reported as a lost write. Fixed by issuing one covering
  `TransactGetItems` after drain (`force_resolve_all_keys`) —
  `TransactGetItems`'s own read primitive resolves a local intent exactly
  like a foreign one, so a covering read pushes any outstanding
  transaction toward its real decision as a side effect. Confirmed at
  seed `13022590114329469744` (`dynamowire_leader_crash_s22`).
- **Finding C**: `SimCluster::restart` rebuilds a restarted node's own
  `ctx.control` handle but never told that node's `ClusterEdgeState`
  about it — `ClientCtx::propose_schema`'s local-propose fast path reads
  `ctx.edge`'s own `control` registry, a *different* field with a
  different lifecycle than `ctx.control`. A restarted node's edge kept
  pointing at the OLD, `Simulator::stop`ped (dead) `RaftNode` for the rest
  of the scenario, so any NEW schema proposal issued through that node's
  fast path (`ensure_txn_idempotency_table`'s `CreateTableSchema`, needed
  by any tokened `TransactWriteItems`) spun until `SCHEMA_COMMIT_TIMEOUT`
  even with a real, healthy, reachable leader elsewhere — reproduced
  deterministically at seed `6659558302105598543`
  (`dynamowire_stop_restart_s02`), and shown to be general
  control-plane-restart infrastructure, not anything transact-specific (a
  plain, non-transactional `CreateTable` from the restarted node
  reproduced the identical failure). **A first attempt — calling the
  pre-existing, append-only `register_control` from `restart` — left the
  identical scenario failing**: the edge's registry then held BOTH the
  stale and the fresh handle, and `leader_handle()`'s `find` could return
  the stale one first, silently reproducing the exact bug the append was
  meant to fix. The real fix is a new `ClusterEdgeState::replace_control`
  (`lib.rs`, `#[cfg(test)]`-only — no production restart path reuses a
  `ClusterEdgeState` this way), which clears the registry before pushing.

**A resource-scale finding filed, not fixed**: peak process RSS for
`ANIMUS_DYNAMO_WIRE_SEEDS=25` (200 scenarios) grows with depth and was
observed OOM-killed on this rung's own 4 vCPU / 15 GiB / no-swap
development sandbox — RSS plateaued near ~13.8 GiB at both `=12` (96
scenarios) and `=25` before the kill; `=4` (32 scenarios, 460s wall) and
the default depth (8 scenarios, ~114s) both complete cleanly on the same
sandbox. `MALLOC_ARENA_MAX=1` did not visibly change the trajectory. This
is consistent with ordinary glibc allocator high-water-mark behavior
(freed memory not returned to the OS) rather than confirmed proof of a
true per-scenario leak, but was not root-caused further per this task's
own explicit scope — see `sim_cluster_dynamo_corpus.rs`'s own module-doc
"resource-scale finding" section for the full numbers. This does not
contradict the D2 PR 2 entry's own established "`=25` in ~10m2s wall"
figure — that figure predates this PR's Transact addition and was
presumably measured on a materially better-resourced CI runner.

**Gates**: `cargo test -p animusd --lib sim_cluster_dynamo_corpus --
--test-threads=2` at the default depth (3 passed, 1 ignored, ~114s, run
twice — before and after the Finding C fix, both green — the pre-fix run
failed at `dynamowire_stop_restart_s02` exactly as Finding C describes);
`ANIMUS_DYNAMO_WIRE_SEEDS=4` (3 passed, 1 ignored, 32 scenarios, 460s
wall); `cargo test -p animusd --lib -- --test-threads=2` (370 passed, 0
failed, 3 ignored — matches the established baseline); `cargo fmt --all
--check` (clean); `cargo clippy -p animusd --all-targets --all-features
-- -D warnings` (clean); `cargo build -p animusd --all-targets` (clean).
`ANIMUS_DYNAMO_WIRE_SEEDS=25` was attempted and OOM-killed on this
sandbox both before and after the Finding C fix (the resource-scale
finding above, not a correctness failure). `Cargo.lock` unchanged.

## Appendix — SimCluster coverage for the PartiQL handlers themselves (ADR 0061 rung F, C-06 PR 5, 2026-09-08)

Closes the second of D2 PR 1's two named residuals — `ExecuteStatement`/
`BatchExecuteStatement`/`ExecuteTransaction` (PartiQL, ADR 0071) — the
generic-dispatch analogue of what C-06 PR 3 did for `TransactWriteItems`/
`TransactGetItems`. Unlike Transact (PR 2's own signature-and-timer
widening, zero new mechanism), PartiQL's own blocker was structural:
`execute_statement`'s `INSERT`/`UPDATE`/`DELETE` arms recurse into the
concrete, production-only `run_operation` (`Box::pin(run_operation(ctx,
principal, op)).await`, needed because `run_operation` itself calls back
into `execute_statement` for its own `ExecuteStatement` arm — this
pre-existing cycle is untouched), so widening `execute_statement` itself
was never on the table (the D2 PR 1 lesson: a narrowed generic core must
never become the production dispatcher's only path). This PR instead adds
four new, strictly additive, `<E: Env, R: RelayClient>`-generic siblings in
`dynamo.rs`, all under a new "SimEnv-capable PartiQL siblings" section
header (that header carries the full design account; this appendix
summarizes it).

> **Superseded 2026-10-25:** the concrete twins (`execute_statement`,
> `execute_transaction`, `run_batch_execute_statement`,
> `execute_one_batch_statement`) are deleted and the `_as` siblings below
> took the plain names (`dispatch_lowered_write_as` is `dispatch_lowered_
> write`): one generic PartiQL path, called by both `run_operation` and
> `dispatch_item_op`, reusing the request's single `Metadata` snapshot for
> a lowered `INSERT`/`UPDATE`/`DELETE` (no fresh `metadata(ctx)` via
> `run_operation`). Read the `_as` names and the "byte-identical" claims in
> this appendix as history. Only the `execute_item_op_as` family remains
> a true sibling.

- **`execute_statement_as`** — copies `execute_statement`'s body verbatim.
  Its `SELECT` branch needed no new mechanism at all: `run_query`/
  `run_scan` (this PR's own pure signature widening — every one of their
  callees, `run_index_query`/`run_base_query`/`schema_for`/
  `validate_key_condition_names`/etc., was already generic or
  `Metadata`-only) call through exactly like `execute_statement`'s own
  `SELECT` branch does. Its `INSERT`/`UPDATE`/`DELETE` branches instead
  call a new helper, **`dispatch_lowered_write_as`** — the identical
  `reject_internal_table`/`authz::authorize_op` prelude `run_operation`
  runs ahead of its own dispatch to `dispatch_item_op` for these three
  operations, then `dispatch_item_op` directly.
- **`execute_transaction_as`** — a pure signature widening of
  `execute_transaction`'s identical body: every callee (`table_known`,
  `mirror_catalog_schema`, `schema_for`, `run_transact_get`, `run_transact`)
  was already generic or `Metadata`-only, so — unlike `execute_statement_as`
  — this needed no dispatch change at all.
- **`run_batch_execute_statement_as`**/**`execute_one_batch_statement_as`**
  — the identical pair, with the one load-bearing substitution the ADR's
  own Risks section named up front: `execute_one_batch_statement_as`'s
  `INSERT`/`UPDATE`/`DELETE` arm calls `execute_statement_as`, **never**
  the concrete `execute_statement` — the exact narrowed-split trap that
  would have silently kept `BatchExecuteStatement`'s own mutation arm
  `ProdEnv`-only forever under `SimCluster`, with nothing failing loudly to
  say so.

`dispatch_item_op` (the generic item/query/transact core C-06 PR 3 already
routes Transact through) gained three more match arms —
`Operation::ExecuteStatement`/`Operation::BatchExecuteStatement`/
`Operation::ExecuteTransaction` — calling `execute_statement_as`/
`run_batch_execute_statement_as`/`execute_transaction_as` the identical
call shape `run_operation`'s own arms already use. `run_operation`,
`execute_statement`, `execute_transaction`, `run_batch_execute_statement`,
and `execute_one_batch_statement` are every one of them byte-identical —
zero lines touched in any of their own bodies; `dynamo_partiql.rs`/
`dynamo_execute_transaction.rs`'s full 37-test real-socket suite ran
unchanged against the widened code and stayed green, confirming it.

**A second mutual-recursion cycle, distinct from `execute_statement`'s own,
found live by the compiler (`E0733`) rather than anticipated up front.**
`dispatch_item_op`'s own new `ExecuteStatement` arm calls
`execute_statement_as`, whose `INSERT`/`UPDATE`/`DELETE` arms call
`dispatch_lowered_write_as`, which calls back into `dispatch_item_op` — a
genuine cycle the first draft's own doc claimed didn't exist (reasoning
correctly that `execute_statement_as` itself doesn't recurse, but missing
that `dispatch_item_op` gaining the `ExecuteStatement` arm closes a cycle
one level up). Closed by boxing `dispatch_lowered_write_as`'s own call
(`Box::pin(dispatch_item_op(ctx, principal, meta, op)).await`), not
`execute_statement_as`'s three call sites — one `Box::pin`, not three,
since the cycle has exactly one edge that needs breaking. See
`docs/engineering-lessons.md`'s matching entry for the general lesson: a
new generic sibling that calls back into the SAME dispatcher its own
caller added a match arm to is a mutual-recursion cycle regardless of
whether either function *looks* recursive in isolation — checked by the
compiler, not by inspection.

**New module: `crates/animusd/src/sim_cluster_dynamo_partiql.rs`**, 5
scenarios (`_over_seeds` at 5 seeds each, 10 tests total), each issued from
a **non-leader** node of a 3-node RF3 `SimCluster` (mirroring
`sim_cluster_dynamo.rs`'s own non-leader precedent) so the forwarding path
is exercised, not just the local leader-served one: (a)
`insert_then_select_sees_it` — an `INSERT` (no `RETURNING`, empty `Items`)
then a `SELECT` with an exact-key `WHERE` sees it; (b)
`update_and_delete_with_returning` — `UPDATE ... RETURNING ALL NEW *`
echoes the post-update image, `DELETE ... RETURNING ALL OLD *` echoes the
pre-delete image and the item is gone afterward; (c)
`batch_execute_statement_mixed_batch_runs_in_order` — a mixed
`BatchExecuteStatement` (`INSERT`, `SELECT` hit, `UPDATE ... RETURNING`,
`DELETE ... RETURNING` on the SAME batch's own just-inserted item) runs
every statement in request order with no cross-statement atomicity — the
`DELETE`'s own `RETURNING` echoes a value only the batch's own earlier
`INSERT` could have written, proving genuinely sequential in-batch
execution rather than merely "eventually all ran"; (d)
`execute_transaction_commits_across_two_tables` — an all-`INSERT`
`ExecuteTransaction` commits atomically across two tables; (e)
`execute_transaction_condition_failure_cancels` — a duplicate `INSERT`
inside a transaction cancels the WHOLE transaction, with the correct
per-action `CancellationReasons` and the transaction's other statement not
landing even though it precedes the failing one in list order. Tables are
created over the real DynamoDB wire (`CreateTable`, mirroring
`sim_cluster_dynamo_transact.rs`'s own `create_table` helper), not
`SimCluster::create_table` itself — so a scenario's own `non_leader` helper
looks the tablet up via `Metadata::tablets_for_table` (the replicated
catalog), not `SimCluster::tablet_of` (which only tracks tablets its own
in-process `create_table` minted and would panic on a wire-created table —
found live while first writing this module, not anticipated: `tablet_of`'s
own doc comment says exactly this, but is easy to miss until the `expect`
actually fires).

**No product bug found.** Deeper PartiQL fault-injection coverage (GSI/LSI
`SELECT` under `SimCluster`'s own documented GSI-drain gap, a corpus
equivalence cell) is PR 6's own scope — this PR is reachability smoke
only, following C-06 PR 3's own precedent for Transact.

**Gates**: `cargo test -p animusd --lib sim_cluster_dynamo_partiql --
--test-threads=2` (10 passed); `cargo test -p animusd --lib --
--test-threads=2` (380 passed, 0 failed, 3 ignored — 370 baseline + this
PR's 10 new tests, matching the established baseline exactly); `cargo test
-p animusd --test dynamo_partiql --test dynamo_execute_transaction` (37
passed, 0 failed — the real-socket regression proving `execute_statement`/
`execute_transaction`/`run_batch_execute_statement`/
`execute_one_batch_statement` stayed byte-identical); `cargo fmt --all
--check` (clean after one auto-fix); `cargo clippy -p animusd
--all-targets --all-features -- -D warnings` (clean); `cargo build -p
animusd --all-targets` (clean). `Cargo.lock` unchanged.

## Appendix — SimCluster coverage for the PartiQL logic suites (ADR 0061 rung F, C-06 PR 6, 2026-09-08)

PR 5 (above) got the generic PartiQL dispatch path (`execute_statement_
as`/`execute_transaction_as`/`run_batch_execute_statement_as`/
`execute_one_batch_statement_as`) reachable from `SimCluster` at all, with
five smoke scenarios. This PR is pure test authorship on top of that
unchanged dispatch — no `dynamo.rs` edit of any kind — adding one
`SimCluster` sibling per named real-socket LOGIC test in `crates/animusd/
tests/dynamo_partiql.rs`/`dynamo_execute_transaction.rs`: **27 more
scenarios**, each with its own `_over_seeds` sibling at 5 seeds (54 more
tests), bringing `crates/animusd/src/sim_cluster_dynamo_partiql.rs` to 32
scenarios / 64 tests total. Every scenario is issued from a **non-leader**
node of a 3-node RF3 `SimCluster`, exercising the forwarding path, per this
module's own PR 5 precedent.

**Converted, from `tests/dynamo_partiql.rs` (20)** — `SELECT` semantics:
`select_partition_equality_matches_query`, `select_begins_with_sort_key_
matches_query`, `select_sort_comparator_and_between_match_query_numeric_
ordering`, `select_non_key_where_matches_scan_with_filter`, `select_
projection_narrows_returned_attributes`, `select_from_table_dot_index_
queries_the_gsi`, `gsi_projected_attribute_updated_via_partiql_is_visible_
through_index_query`, `order_by_desc_matches_scan_index_forward_false`,
`pagination_next_token_matches_query_last_evaluated_key_walk`, `next_
token_rejected_when_replayed_against_a_different_statement`; `INSERT`/
`UPDATE`/`DELETE` semantics and error mapping: `insert_on_conflict_do_
nothing_swallows_duplicate`, `duplicate_insert_gives_duplicate_item_
exception_and_leaves_item_unchanged`, `update_set_on_existing_item_with_
returning_all_new`, `update_of_missing_item_fails`, `update_with_non_key_
where_term_as_condition_met_and_unmet`, `update_where_missing_partition_
key_is_a_validation_exception`, `delete_where_missing_sort_key_is_a_
validation_exception`, `unknown_table_is_resource_not_found`, `malformed_
statement_is_a_validation_exception`, `literal_value_in_where_is_
rejected`.

**Converted, from `tests/dynamo_execute_transaction.rs` (7)** —
`execute_transaction_write_commits_atomically_across_two_tables` (a fresh
sibling matching the real test's own name/shape — kept alongside PR 5's
own similarly-shaped but differently-named `execute_transaction_commits_
across_two_tables`, per this PR's instruction not to touch PR 5's
scenarios), `execute_transaction_write_cancels_whole_on_duplicate_insert`,
`execute_transaction_rejects_zero_and_too_many_statements`,
`execute_transaction_mixed_select_and_insert_is_validation_exception`,
`execute_transaction_client_request_token_replay_is_cached`,
`execute_transaction_all_select_returns_items_and_misses_in_order`,
`execute_transaction_over_a_follower_connected_node` (already issued from
a non-leader node by this module's own standing construction, so no
special fixture beyond every other scenario here).

`setup_events_logs` reproduces `dynamo_partiql.rs::setup()`'s own
two-table fixture verbatim (`events`: composite `pk`(S)/`sk`(N) + `region`
+ `cat` with a `by-cat` GSI; `logs`: composite `pk`(S)/`sk`(S)), minus the
GSI backfill itself — this fixture spawns no background drain loop (this
file's own SimCluster "Design decisions" section), so a GSI-touching
scenario calls `SimCluster::drain_gsi` explicitly instead of the
real-socket suite's own `await_gsi_select` poll.

**Deliberately not converted, real-socket-only, and why**: `throttled_
table_throttles_a_partiql_insert` — throttle-window timing, out-of-scope
per this rung's own PR-series ADR amendment; `sim_cluster_throttle.rs`
already owns `SimCluster`'s `ThrottleBucket` corpus with nothing
PartiQL-specific to add. `insert_then_select_sees_it` and `delete_with_
returning_all_old` (`dynamo_partiql.rs`) — already covered by PR 5's own
scenarios (a)/(b) respectively. `delete_of_missing_key_is_a_silent_
success`, `delete_returning_all_new_is_rejected`, and every `batch_
execute_statement_*` test beyond PR 5's own scenario (c) (`one_failure_
does_not_block_the_others`, `select_rejects_a_sort_key_range`, `zero_and_
over_cap_are_top_level_validation_exceptions`, `through_a_follower_
connected_node`) — genuine distinct LOGIC tests, not blocked by any
`SimCluster` gap, simply outside this PR's own coordinator-provided
candidate list; left for a future pass. `crates/animusd/tests/dynamo_
partiql.rs`/`dynamo_execute_transaction.rs` stay byte-identical to `main`
throughout (`git diff` against the branch point is empty for both files).

**No product bug found.** Every converted scenario passed at its pinned
seed and at every `_over_seeds` seed on the first clean run — the generic
dispatch path PR 5 wired behaves identically to the concrete, real-socket-
only path for all 27 scenarios this PR adds.

**This PR's own full-suite gate was blocked on, and only became runnable
once, the `sim_cluster_*`-tier reference-cycle leak (ADR 0061's two
2026-09-08 amendments immediately preceding this rung's own PR 5
amendment) was fixed** — this module's 54 additional `sim_cluster_*` tests
were, before that fix, enough extra per-test leakage on top of the tier's
existing ~30 modules to push a full `cargo test -p animusd --lib` run's
resident memory past the sandbox ceiling before completion. A checkpoint
run of this module alone (`cargo test -p animusd --lib sim_cluster_dynamo_
partiql -- --test-threads=1`: 64 passed, 423s) proved correctness in
isolation well before the full-suite gate was runnable at all.

**Gates**: `cargo fmt --all --check` (clean); `cargo clippy -p animusd
--all-targets --all-features -- -D warnings` (clean); `cargo build -p
animusd --all-targets` (clean); `cargo test -p animusd --lib --
--test-threads=2` (438 passed, 0 failed, 3 ignored, 811.16s; peak resident
memory ~968 MB, sampled from the test binary's own `/proc/<pid>/status`
`VmRSS` with an anchored `pgrep -f '^<abs-path>/target/debug/deps/
animusd-'` pattern — see the leak-fix amendments' own sampler-bug lesson
for why an unanchored pattern is wrong); `cargo test -p animusd --test
dynamo_partiql --test dynamo_execute_transaction` (37 passed, 0 failed —
30 + 7, 11.38s + 2.36s — the real-socket suites stayed byte-identical).
`Cargo.lock` unchanged. A determinism replay (`ANIMUS_SEED=3228520449` on
`insert_then_select_sees_it`, run twice) gave identical output both times.

**C-06 closed 2026-09-08 (PR 7, docs only).** See the "Standing rule for
new `animusd` logic tests" and residual-inventory paragraphs above (Tests
section) for the closing accounting — Transact and PartiQL are no longer
D2 residuals in progress, and `dynamo_partiql.rs`/`dynamo_execute_
transaction.rs` are kept in full as the standing `ProdEnv` equivalence
regression, not a temporary artifact of the series. ADR 0061's "Rung F
closed" amendment and `docs/roadmap.md`'s C-06 entry carry the full
seven-PR account.

## Appendix — SimCluster groundwork for DynamoDB Streams dispatch (ADR 0061 rung G, C-07 PR 2, 2026-09-08)

Opens the Streams `SimCluster` series (rung G/C-07) Rung F's own close-out
named next in line. **Groundwork only** — no read API (`ListStreams`/
`DescribeStream`/`GetShardIterator`/`GetRecords`) is reachable yet (PR 3's
own scope); this PR is the four blockers (c)/(d)/(e) the rung's opener
named, plus a first end-to-end smoke.

**`dynamo.rs`**: `disable_stream` widened from `&ClientCtx` to `<E: Env, R:
RelayClient>` — its two `tokio::time` sites became `ctx.env.now()`/
`ctx.env.sleep(..)` (`Nanos` has no `Add<Duration>`, hence
`saturating_add`), the identical `enable_stream`/`update_table_throughput`
precedent (D3 PR 2b). `dispatch_table_op` gained a stream-only `UpdateTable`
sub-arm — `stream: Some(..)`, `throughput_update: None` (an index change is
still rejected) — calling `enable_stream`/`disable_stream` the exact shape
`update_table`'s own concrete arm already uses, then re-describing the
table. `CreateTable`'s own arm also stopped rejecting a declared stream:
`create_table`'s stream branch already called the (already-generic)
`enable_stream`, so there was nothing left to reject — a check that turned
out to be pure removal, no new mechanism, once actually traced (the rung's
own opener had left this an open question, "check, and if that needs more
than the rejection removal, leave it rejected"). `update_table`/
`run_operation` stay byte-identical — the D2 PR 1 lesson applied a sixth
time in this series: the generic dispatcher never becomes the production
path's only route.

**A real gap the rung's own blocker analysis missed, found running the new
smoke test, not by inspection**: `index_drain::seal_now` — the primitive
`SimCluster::drive_stream_seal` (below) calls — is `<E: Env, R:
RelayClient>`-generic in its *signature*, but its commit-wait poll still
read the wall clock via bare `tokio::time::Instant::now()`/`tokio::time::
sleep` internally. A generic signature does not imply a seam-clean body;
nothing under `SimEnv` had ever actually called `seal_now` before this PR,
so the gap was invisible to a read-only pass. `SimEnv` has no real Tokio
reactor, so `tokio::time::sleep` panics ("there is no reactor running")
the instant the commit-wait loop's first poll iteration is reached — this
PR's own new smoke test hit it immediately. Fixed with the identical
conversion `disable_stream` above got: `ctx.env.now()`/`ctx.env.sleep(..)`,
`saturating_add` for the deadline math. `ProdEnv` behavior is byte-
identical (its `env.now()`/`env.sleep` are themselves the real clock/timer).
**`pitr_seal_now` carries the identical bug, unfixed** — it is `seal_now`'s
structural twin (`SealPitrSegment` instead of `SealStreamShard`) but is not
reachable from anything this PR wires up; a future rung driving PITR
sealing under `SimCluster` will hit the identical panic and needs the
identical fix. See `docs/engineering-lessons.md`'s matching entry for the
general lesson (a function's own generic type parameters prove nothing
about whether its body actually avoids the real clock/timer — only running
it under `SimEnv` does).

**`sim_cluster.rs`**: `SimCluster::new` now builds a SECOND shared
`animus_sim::SimSegmentStore` — independent from the backup store D4 PR 5
already wired (ADR 0059 §1's own "deliberately parallel, not shared"
design for the two stores in production, kept as two distinct
`SimSegmentStore` instances here for the same reason) — and every node's
own `ClientCtx::segment_store` wraps `SegmentStoreHandle::S3` around a
clone of it, replacing the inert `SegmentStoreHandle::Fs` placeholder every
`sim_cluster_*` module used to carry. `SimCluster::restart` leaves it
untouched (never reassigned there), the identical `backup_store`
precedent. `SimCluster::segment_store()` hands a test a handle for direct
assertions (`stored_ids()`/`get`), mirroring `SimCluster::backup_store()`.
`SimCluster::grow` (D4 PR 4's growth-node constructor) still builds its own
`Fs` placeholder for `segment_store` — out of this PR's own scope (nothing
here needs a streamed table on a grown node), a documented gap for a
future PR that does.

**`SimCluster::drive_stream_seal(node)`** (new) — for every tablet `node`
both hosts and currently leads whose table has a stream enabled
(`meta.table_stream(table).is_some()`), calls the now-`SimEnv`-safe
`index_drain::seal_now` directly and unconditionally, looped to exhaustion
(`Ok(Some(_))` ⇒ more may remain, `Ok(None)` ⇒ done, a retryable
`index_drain::is_retryable_elsewhere` error ⇒ retry up to a bounded
budget, any other error ⇒ panic) — mirroring `index_drain::
inplace_split_driver_tick`'s own streams final-seal loop exactly, and
`SimCluster::drain_gsi`'s own on-demand-invocation shape for the identical
reason: this fixture never spawns `index_drain::change_consumer_loop`
(the real periodic seal arm, `seal_tick`) as a background loop at all.
**Does NOT replicate `seal_tick`'s own size/age trigger check**
(`ctx.data().stream_seal_knobs`) — `seal_now` itself is trigger-free (the
caller decides *whether*, the function only knows *how*), so an
unconditional call needs no knob. **Does NOT replicate the `is_quiesced()`/
`Building`-child guards** `change_consumer_loop` carries — both are
structurally unreachable under this fixture (`SimCluster` never calls
`RaftKvNode::enable_quiescence`, and never splits a hand/wire-created
table's own tablet through this driver's own path), the identical
documented gap `drain_gsi`'s own doc states. A future rung giving
`SimCluster` real quiescence or splitting would need to add both guards
back to this method too. No new per-node loop or closure was added —
`drive_stream_seal` is an on-demand call driven via `SimCluster::
spawn_and_capture`, exactly like `drain_gsi`/`drive_inplace_split_cutover`
— so issue #753's Drop-coverage requirement doesn't apply here; the
existing `Drop for SimCluster`/`SimCluster::restart` teardown (`Simulator::
shutdown`, `SimRelayClient::shutdown`) already covers everything this PR
holds per node, and `dropping_the_cluster_frees_every_nodes_relay_and_
edge_state` needed no `Weak`-handle extension (the new `segment_store`
field is plain `Arc<Mutex<..>>`-backed data with no captured `Env`/task
handle of its own, the identical reasoning `backup_store` — added by D4
PR 5, also with no `Weak` extension — already established).

**New module: `crates/animusd/src/sim_cluster_dynamo_streams.rs`**, one
scenario (`create_enable_write_seal_disable`, `_over_seeds` at 5 seeds):
create a table over the wire, `UpdateTable` to enable a stream through
`SimClusterHandle::dynamo` (proving the new sub-arm), write three items
from a non-leader node (`ConsistentRead: true` on the verifying read, ADR
0055), call `SimCluster::drive_stream_seal` on the tablet's leader, assert
exactly one `Metadata::stream_shards` row exists for the tablet with the
expected record count and that `segment_store().stored_ids()` is
non-empty, then disable the stream through the same sub-arm (from a
*different* node than the one that enabled it) and assert every node's
own catalog reflects it. **No product bug found beyond the `seal_now`
clock conversion above.**

**Gates**: `cargo fmt --all --check` (clean); `cargo clippy -p animusd
--all-targets --all-features -- -D warnings` (clean); `cargo build -p
animusd --all-targets` (clean); `cargo test -p animusd --lib -- --test-
threads=2` (440 passed, 0 failed, 3 ignored, 831.76s — 438 baseline + this
PR's 2 new tests, matching the established C-06-close baseline exactly;
peak resident memory ~958 MB, sampled from the test binary's own
`/proc/<pid>/status` `VmRSS` with the anchored `pgrep -f '^<abs-path>/
target/debug/deps/animusd-'` pattern); `cargo test -p animusd --test
dynamo_streams` (15 passed, 0 failed, 14.86s — the real-socket regression
proving `update_table`/`disable_stream`'s concrete path stayed
byte-identical; `--test dynamo_table_ops` no longer exists as a separate
binary, folded into `sim_cluster_dynamo_table_ops.rs` by D3 PR 2a, so the
fallback form ran). `Cargo.lock` unchanged.

## Appendix — SimCluster coverage for the Streams read API (ADR 0061 rung G, C-07 PR 3, 2026-09-08)

Closes the read-API half PR 2's own scope note left open: `ListStreams`/
`DescribeStream`/`GetShardIterator`/`GetRecords` are now reachable from
`SimCluster`, over both the sealed and open-tail serve paths.

**`dynamo_streams.rs`**: `execute_as`, `run_operation`, `list_streams`,
`describe_stream`, `get_shard_iterator`, `get_records`,
`get_records_sealed`, `get_records_open` — all eight functions the rung's
opener named — widened from `&ClientCtx` to `<E: Env, R: RelayClient>`.
Every one was already calling only generic callees
(`ctx.effective_metadata()`, `authz::authorize`/`authorize_unscoped`,
`ClientCtx::read_stream_hot_records` (`schema.rs`, already generic since
rung C5), `ctx.segment_store.get_sealed(..)` — a plain, non-`E`-typed
`SegmentStoreHandle` enum), so this was a genuine pure move, not a
rewrite — the D2 PR 1/D3 PR 2a-2b/rung G PR 2 precedent, applied once
more. `execute_as` — the production entry `dynamo.rs::execute_routed_as`
still calls — is now a thin wrapper over a new generic core,
`dynamo_streams::execute_streams_op_as<E, R>`, monomorphized at `E =
ProdEnv, R = AnimusdRelayClient` by its own concrete `&ClientCtx`
signature; `execute_streams_op_as` itself covers all four Streams
operations with **no** `unsupported_by_generic_dispatch` gap — unlike
`dispatch_item_op`, nothing in this module turned out to be genuinely
`ProdEnv`-bound (no direct socket dial, no `tokio::spawn`). `run_operation`/
`list_streams`/`describe_stream`/`get_shard_iterator`/`get_records`/
`get_records_sealed`/`get_records_open` are unchanged in body, only in
signature (`ClientCtx<E, R>` in place of the bare `ClientCtx` alias) —
production behavior is byte-identical, confirmed by the unmodified
`tests/dynamo_streams.rs` real-socket suite staying green (below).

**`sim_cluster.rs`**: `SimClusterHandle::dynamo_streams(node, target, body)
-> (u16, String)` mirrors `SimClusterHandle::dynamo` exactly — an
unrestricted `Principal` (this fixture has no SigV4 listener to gate
through), calling `dynamo_streams::execute_streams_op_as` directly rather
than through the `dynamo.rs::execute_routed_as` target-prefix fork, since a
caller here already knows the target is Streams-shaped (the identical
"call the narrower entry point directly" precedent `SimClusterHandle::
dynamo` already set for `execute_item_op_as`). `SimCluster::dynamo_streams`
is its synchronous `&mut self` wrapper, driven through `spawn_and_capture`
exactly like `SimCluster::dynamo`. No new per-node loop or closure — both
are plain async methods called on demand, so issue #753's Drop-coverage
requirement doesn't apply (the existing `Drop for SimCluster`/`SimCluster::
restart` teardown already covers everything this PR touches).

**New module content: `crates/animusd/src/sim_cluster_dynamo_streams.rs`
grows from 1 scenario (PR 2) to 9**, 8 new scenarios added this PR, each
with a pinned seed and a `_over_seeds` sibling at 5 seeds, every one issued
from a **non-leader** node of a 3-node RF3 `SimCluster` wherever the
operation has a leader to forward to (the identical `sim_cluster_dynamo.rs`/
`sim_cluster_dynamo_partiql.rs` forwarding-path precedent):

- `list_streams_and_describe_stream_after_enable` — `ListStreams`
  names the table/label; `DescribeStream` shows the one still-open
  epoch-0 shard.
- `get_records_over_the_open_tail_before_any_seal` — `GetShardIterator
  (TRIM_HORIZON)` + `GetRecords` over the OPEN tail with no
  `stream_shards` catalog row for the tablet at all — proves
  `get_records_open` → `ClientCtx::read_stream_hot_records` →
  `index_drain::hot_read`, forwarded to the tablet's own leader (ADR
  0042 §7/§8, no `ReadIndex` barrier).
- `get_records_over_the_sealed_shard_from_the_shared_store` —
  `SimCluster::drive_stream_seal` then `GetRecords` over the resulting
  SEALED shard — proves `get_records_sealed` genuinely reads
  `SegmentStoreHandle::S3` (`SimCluster::segment_store()`'s shared
  `SimSegmentStore`), asserting `stored_ids()` is non-empty afterward.
- `iterator_obtained_before_a_seal_continues_correctly_across_the_seal`
  — the sealed-vs-open handoff (ADR 0042 §2): mint against the
  still-empty open shard, write + seal underneath it with no re-mint,
  the SAME token then resolves through the sealed path with the correct
  record.
- `next_shard_iterator_pagination_with_small_limit_visits_each_record_once`
  — a `Limit: 2` walk of a 5-record sealed shard visits every record
  exactly once, no gaps or duplicates.
- `iterator_types_latest_at_and_after_sequence_number` — `LATEST` on a
  genuinely open shard (one hot read finds the current max; an empty
  poll returns the identical token; a later write becomes visible
  through it unchanged), then `AT_SEQUENCE_NUMBER`/
  `AFTER_SEQUENCE_NUMBER` on that same content once sealed (inclusive
  vs. exclusive of the named sequence number).
- `cross_node_reads_answer_the_same_records_for_the_same_iterator` — the
  identical iterator token, replayed through every node of the cluster
  in turn, answers byte-identical `(records, NextShardIterator)` every
  time.
- `disable_then_grace_window_describe_and_get_records` — F12-b's
  disable grace window (ADR 0042 §11, `docs/streams-notes.md`):
  `ListStreams` still names the `DISABLED` label, `DescribeStream`
  reports it with no open shard, its already-sealed reads keep
  working, and a genuinely never-existed label is
  `ResourceNotFoundException`.

**A real fixture gotcha found building four of the eight scenarios above
(the sealed-shard read, pagination, the AT/AFTER iterator types, and
cross-node reads), documented in `docs/engineering-lessons.md`'s matching
entry**: `DescribeStream` always appends a tablet's still-open successor
epoch behind a just-sealed one while the stream stays `enabled` — so after
a single `drive_stream_seal` call over a small backlog, `Shards.len()` is
**2** (the sealed epoch plus its fresh, empty open successor), never 1;
the sealed entry is always `shards[0]` (sorted ascending by epoch), never
the array's sole element. Every affected scenario's assertion now counts
`sealed_count + 1` and indexes the sealed entry from the front — no
`src/dynamo_streams.rs` change, this is correct, pre-existing production
behavior the module's first draft simply hadn't accounted for.

**The ninth item this PR's own brief named — a bare (non-`Forwarded`)
`ClientRequest::StreamHotRead` refusal — was deliberately skipped, not
built; the reasoning is recorded in full in `sim_cluster_dynamo_streams.
rs`'s own module doc.** In short: `animus_node::sim_relay::SimRelayClient`'s
inbound dispatch (`forwarding::handle_relayed_request`) is not the
mechanism the real regression (`tests/dynamo_streams.rs::
bare_stream_hot_read_is_refused`) proves — that test exercises
`handle_request`'s `Surface::Intra` port guard and `cp_serve_forwarded`'s
own bare-refusal match arm, neither of which exists under this fixture's
relay path at all. `handle_relayed_request`'s own match is a three-arm
allowlist (`Status`/`Forwarded`/`ProposeSchema`) with a blanket `_ =>
"not relayable under sim"` catch-all, so a bare `StreamHotRead` sent
through it would be refused for a reason that has nothing to do with the
real mechanism — proving that would be a materially different claim than
the one this PR's brief asked for, and `sim_cluster.rs` exposes no
raw-relay-send primitive to any sibling module today besides. The real
mechanism stays covered, unmodified, by the real-socket regression this
PR's own gate run re-verifies.

**No product bug found in this module's own PR-3 scope** (the
`DescribeStream` shape above is correct production behavior, not a bug).

**Gates**: `cargo fmt --all --check` (clean, after one auto-fix); `cargo
clippy -p animusd --all-targets --all-features -- -D warnings` (clean);
`cargo build -p animusd --all-targets` (clean); `cargo test -p animusd
--lib sim_cluster_dynamo_streams` (18 passed, 0 failed); `cargo test -p
animusd --lib -- --test-threads=2` (456 passed, 0 failed, 3 ignored,
862.19s — 438 baseline + this PR's 18 new tests, matching the established
C-06-close baseline exactly; resident memory sampled every 10s from the
test binary's own `/proc/<pid>/status` `VmRSS` via the anchored `pgrep -f
'^<abs-path>/target/debug/deps/animusd-'` pattern: first ~116 MB, peak
~844 MB, last ~181 MB); `cargo test -p animusd --test dynamo_streams` (15
passed, 0 failed, 14.71s — the real-socket regression proving
`execute_as`/`run_operation`'s concrete path stayed byte-identical).
`Cargo.lock` unchanged.

## Appendix — `tests/dynamo_streams.rs` siblings (ADR 0061 rung G, C-07 PR 4, 2026-09-08)

Closes the plan's own PR 4 scope: every sim-convertible test in
`tests/dynamo_streams.rs` now has a deterministic sibling in
`crates/animusd/src/sim_cluster_dynamo_streams.rs`, and that real-socket
file is trimmed to exactly the tests that must stay `ProdEnv` — mirroring
D3 PR 3b's own precedent for `dynamo_query_filter.rs` and friends. **No
`dynamo.rs`/`dynamo_streams.rs`/`sim_cluster.rs` change was needed** — PR 2
(the dispatch groundwork: `dispatch_table_op`'s stream sub-arm,
`SimCluster::drive_stream_seal`) and PR 3 (`execute_streams_op_as`, the
Streams read API) already built every primitive this PR reuses; PR 4 is
pure test authorship.

**Test-by-test disposition (12 converted, 3 kept `ProdEnv`)**:

| Real-socket test | Disposition |
|---|---|
| `set_table_stream_enable_propagates_and_survives_restart` | **KEPT** — real control-plane WAL restart (ADR 0038's durable mirror); `SimCluster` never crosses a genuine process restart with a real on-disk WAL |
| `disable_survives_concurrent_periodic_seal_on_local_route` | **KEPT** — races the real periodic `change_consumer_loop`'s own timer-driven seal arm (issue #572); `SimCluster` never spawns that loop, sealing there is always test-driven via `drive_stream_seal` |
| `bare_stream_hot_read_is_refused` | **KEPT** — the production `Surface::Intra` port guard; `SimCluster`'s relay dispatch has no port concept to reproduce it against (PR 3's own doc already stated this — PR 4 changed nothing here) |
| `update_table_stream_enable_and_disable_through_every_node` | Converted → `run_update_table_stream_enable_and_disable_through_every_node` (new scenario) |
| `describe_table_returns_stream_spec_and_arn_reenable_mints_new_label` | Converted → `run_describe_table_returns_stream_spec_and_arn_reenable_mints_new_label` (new scenario) |
| `transact_write_items_on_a_streamed_table_delivers_correct_events` | Converted → `run_transact_write_items_on_a_streamed_table_delivers_correct_events` (new scenario, reuses the C-06 PR 3 Transact dispatch) |
| `transact_write_items_abort_leaves_no_stream_event` | Converted → `run_transact_write_items_abort_leaves_no_stream_event` (new scenario) |
| `get_records_walks_the_shard_chain_and_drains_the_open_tail` | Converted → `run_get_records_walks_the_shard_chain_and_drains_the_open_tail` (new scenario, two `drive_stream_seal` calls stand in for `tiny_seal_knobs`) |
| `open_shard_iterator_survives_a_seal_and_keeps_working` | Converted, **not duplicated** — identical in kind to PR 3's own scenario (d), `iterator_obtained_before_a_seal_continues_correctly_across_the_seal` |
| `limit_pagination_drains_a_sealed_shard_exactly_once` | Converted, **not duplicated** — identical in kind to PR 3's own scenario (e), `next_shard_iterator_pagination_with_small_limit_visits_each_record_once` |
| `get_records_on_a_sealed_shard_works_from_every_node` | Converted, **not duplicated** — identical in kind to PR 3's own scenario (g), `cross_node_reads_answer_the_same_records_for_the_same_iterator` |
| `get_records_on_an_open_shard_forwards_correctly_from_every_node` | Converted → `run_get_records_on_an_open_shard_forwards_correctly_from_every_node` (new scenario — PR 3 had no every-node OPEN-shard read) |
| `disabled_stream_grace_window_lists_and_serves_sealed_reads_with_no_open_shard` | Converted, **not duplicated** — identical in kind to PR 3's own scenario (h), `disable_then_grace_window_describe_and_get_records` |
| `pre_enable_marker_records_never_surface_on_the_stream` | Converted → `run_pre_enable_marker_records_never_surface_on_the_stream` (new scenario) |
| `stream_keys_carry_n_sort_key_values_across_mixed_magnitudes_and_signs` | Converted → `run_stream_keys_carry_n_sort_key_values_across_mixed_magnitudes_and_signs` (new scenario) |

For each of the four "not duplicated" rows, every assertion the real-socket
original makes was checked line-by-line against its PR 3 counterpart before
relying on it (same shard-count/open-vs-sealed shape, same event/iterator-
exhaustion assertions, same grace-window `ListStreams`/`DescribeStream`/
bogus-ARN behavior) — `sim_cluster_dynamo_streams.rs`'s own module doc has
the full cross-reference. The eight new scenarios were each written to
carry every assertion its real-socket original made, adapted to this
fixture's own idiom (a `_over_seeds` sibling at 5 seeds, issued from a
non-leader node wherever the operation has a leader to forward to, every
verifying read asking for `ConsistentRead: true`).

**Knobs → `drive_stream_seal` mapping (stated once here, and in the sim
module's own doc)**: the real-socket file's `tiny_seal_knobs`/
`age_seal_knobs`/`never_seals_knobs` steer the *periodic* seal arm
(`change_consumer_loop`'s `seal_tick`), which `SimCluster` never spawns at
all (PR 2's own finding). A converted scenario instead calls
`SimCluster::drive_stream_seal(leader)` explicitly, which seals whatever is
currently pending into one epoch, unconditionally (trigger-free — the
caller decides *whether*, the function only knows *how*): a scenario that
relied on `tiny_seal_knobs`'s "seal almost immediately" to produce a chain
of several small closed shards calls `drive_stream_seal` once per desired
shard; one that relied on `never_seals_knobs`'s "don't race the periodic
arm" simply never calls it; one that relied on `age_seal_knobs`'s "sweep
the whole backlog together" gets the identical shape for free from a
single `drive_stream_seal` call over the whole pending backlog (already
proven by PR 3's own scenario (e), hence no new scenario needed for
`limit_pagination_drains_a_sealed_shard_exactly_once`).

**`Transact` reuses the C-06 PR 3 dispatch unmodified** — `Operation::
TransactWriteItems` already routes through `dispatch_item_op` (generic
since C-06 PR 2/3), so `run_transact_write_items_on_a_streamed_table_
delivers_correct_events`/`_abort_leaves_no_stream_event` needed no new
`dynamo.rs` mechanism, only the wire JSON bodies and the existing
`describe_stream_via_wire`/`get_shard_iterator_via_wire`/
`get_records_via_wire` helpers from PR 3. Both scenarios prove the change
record materializes on the OPEN-tail read path with no seal needed — a
streamed table's transactional write resolves before `cp_txn` acks (ADR
0046 A1), so the record is already visible.

**Before/after `--test dynamo_streams` counts**: 15 passed (untrimmed, the
D3 discipline — proved green against this branch before removing anything)
→ 3 passed (trimmed). `cargo test -p animusd --lib sim_cluster_dynamo_
streams -- --test-threads=2`: 34 passed (18 from PR 2/3 + 16 new from this
PR — 8 scenarios × {pinned seed, `_over_seeds`}).

**No product bug found.** Every converted scenario passed at its pinned
seed and every `_over_seeds` seed on the first clean run once the wire
JSON shapes matched the fixtures already established by this module's
earlier PRs.

**Gates, in the required order**: `cargo test -p animusd --test dynamo_
streams` on the untrimmed file (15 passed, 14.44s); `cargo test -p animusd
--lib sim_cluster_dynamo_streams -- --test-threads=2` (34 passed, 86.92s);
trim, then `cargo test -p animusd --test dynamo_streams` again (3 passed,
14.11s); `cargo fmt --all --check` (one auto-fix applied, then clean);
`cargo clippy -p animusd --all-targets --all-features -- -D warnings`
(clean); `cargo build -p animusd --all-targets` (clean); `cargo test -p
animusd --lib -- --test-threads=2` (472 passed, 0 failed, 3 ignored,
901.75s — 456 baseline + this PR's 16 new tests; resident memory sampled
every 10s from the test binary's own `/proc/<pid>/status` `VmRSS` via the
anchored `pgrep -f '^<abs-path>/target/debug/deps/animusd-'` pattern:
first ~129 MB, peak ~902 MB, last ~180 MB — consistent with PR 3's own
figures). `Cargo.lock` unchanged.

## Appendix — SimCluster coverage for the DynamoDB Streams segment janitor (ADR 0061 rung G, C-07 PR 5, 2026-09-08)

Closes rung G/C-07's PR 5: the segment janitor's own async loop
(`segment_janitor::segment_janitor_loop`, ADR 0043 §A9 — two-phase
retention reclaim, replica repair, the drop-table convergent cascade) is
now spawned unconditionally on every `SimCluster` node, and 9 of the 11
`tests/stream_janitor.rs` real-socket scenarios have deterministic,
seed-replayable siblings in `crates/animusd/src/sim_cluster_stream_
janitor.rs`.

**The widening (`segment_janitor.rs`)**: `segment_janitor_loop`/
`segment_janitor_tick` and their shared private helper,
`update_segment_janitor_progress`, widened from `&ClientCtx` (`E =
ProdEnv`) to `<E: Env, R: RelayClient>` — a pure signature change,
mirroring `backup_janitor_loop`'s own D4 PR 5 widening exactly. `reap_
orphans` needed no change at all (it already took only a
`&SegmentStoreHandle` and a `&Metadata`). The loop's one real-clock site
(`tokio::time::sleep(SEGMENT_JANITOR_INTERVAL)`) became `ctx.env.
sleep(..)`; every other site already read `ctx.env.now()`/`ctx.env.
metrics()` through the `E: Env` bound, so the `Clock` import became
unused and was dropped. Both production spawn sites (`spawn_common_
tail`) still hand this a concrete `ClientCtx` with zero call-site
changes — `cargo test -p animusd --test stream_janitor` on the
untrimmed 11-test file (11/11 passed) is this rung's own proof
production behavior is byte-identical.

**The spawn (`sim_cluster.rs`)**: `SimCluster::new`/`restart` spawn
`segment_janitor_loop` unconditionally on every node — mirroring
`backup_janitor_loop`'s own always-on D4 PR 5 shape, not `auto_split_
loop`'s opt-in one, since the loop's own leader gate already makes a
non-leader's tick a cheap idle sleep. The retention window is a
**constructor knob** (`SimCluster::new_with_segment_janitor_retention`,
default 3600s via `DEFAULT_SIM_SEGMENT_JANITOR_RETENTION`), not a live
setter — the production loop's own `retention: Duration` is captured by
value at spawn time, so reconfiguring after the fact would mean spawning
a second, concurrent loop rather than changing the first one's. `SimCluster::
segment_janitor_progress(node)` mirrors `backup_janitor_progress` exactly
(`GET /admin/gc`'s own read, a plain lock/clone/drop). **No `Drop for
SimCluster`/`restart` extension was needed** (issue #753's own discipline):
the spawned loop captures a plain `ClientCtx` clone, the identical shape
`backup_janitor_loop` already captures — no new `Weak`-tracked handle.

**A real, load-bearing timing gotcha, documented in the new module's own
doc and worth restating here**: every `SimCluster` op call (`dynamo`/
`put`/`drive_stream_seal`/`drive_inplace_split_cutover`/…) unconditionally
burns a full `OP_BUDGET` (12s) of virtual time via `spawn_and_capture`'s
own `self.sim.run_for(OP_BUDGET)`, regardless of how quickly the
underlying work finishes. This makes the real-socket file's own 2s `TINY_
RETENTION` unusable for **catching a row mid-sweep** through an op call —
by the time any op call that could observe the row's state *returns*,
retention has almost always already elapsed silently inside that same
opaque 12s window. Two strategies, chosen per scenario: (a) a short
retention plus a converged-or-timeout poll for scenarios that only care
about eventual convergence, and (b) for the one scenario needing to catch
the row genuinely mid-sweep (`expiry_survives_a_control_leader_kill_mid_
sweep`), a retention deliberately larger than the setup phase's own
computable cumulative op-budget cost, then a manual, small-step `run_for`
poll loop (never another op call) to observe the marked-but-not-removed
state precisely.

**A second instance of the identical gotcha, found and fixed during this
PR's own gate-8 pass**: `two_phase_expiry_removes_the_row_and_every_
replicas_object` asserts the segment OBJECT still exists **immediately**
after `drive_stream_seal` returns — but that call's own `spawn_and_
capture` burns the full `OP_BUDGET` (12s) regardless of how quickly the
seal itself lands, so with the original `retention = 2s` the janitor's
200ms tick had ample opportunity to mark-and-delete the just-sealed object
during that same call's own leftover budget, before the test ever read
`stored` back out. Fixed by raising this one scenario's own retention to
20s (comfortably clearing the 12s `OP_BUDGET` margin, still converging
well inside the scenario's own 60s final poll) — a scenario-local fix, no
change to `segment_janitor.rs`/`sim_cluster.rs`.

**Scenario-by-scenario disposition (11 real-socket tests → 9 moved, 2
kept `ProdEnv`, each with its own one-line reason in both files)**:

| Real-socket test | Disposition |
|---|---|
| `two_phase_expiry_removes_the_row_and_every_replicas_object` | Moved (adapted to this fixture's shared `S3` store — proves the empty-replicas branch, not the cataloged-replicas one) |
| `expiry_survives_a_control_leader_kill_mid_sweep` | Moved (the manual `run_for`-only poll strategy above) |
| `reader_never_sees_an_empty_success_gap_across_expiry` | Moved |
| `repair_re_replicates_to_a_fresh_target_after_a_replica_node_dies` | **KEPT** — needs a genuinely dead replica; this fixture's shared `S3` store has no per-node replica concept at all (`row.replicas` is always empty) |
| `disable_grace_lifecycle_end_to_end_with_reenable_coexistence` | Moved |
| `drop_table_cascade_converges_via_the_janitor` | Moved |
| `mid_grace_drop_removes_both_coexisting_labels` | Moved |
| `metrics_reflect_a_completed_retention_cycle` | Moved (asserts on `segment_janitor_progress`, since `Metric::*` counters were structurally unreachable from `SimCluster` at the time — no recording `MetricsHandle` was threaded in yet; ADR 0061 rung H, C-08 PR 5 later fixed `SimCluster::new`'s own control `RaftNode`s to use one, see this file's own C-08 PR 5 appendix, but this scenario's own assertion was never revisited to use it) |
| `retired_parents_shards_are_not_reaped_early` | Moved (via `SimCluster::grow_stream` + `drive_inplace_split_cutover`, this rung's own new in-place-split-cutover driving) |
| `retired_parents_final_shard_expires_by_retention` | Moved |
| `segment_janitor_reclaims_objects_from_a_genuinely_control_only_leader` | **KEPT** — needs a genuine control-only/data-only process split; `SimCluster` has no notion of node role at all |

**New `SimCluster` primitive: `grow_stream(node, table)`** — wraps
`ClientCtx::grow_stream` (the production primitive behind `POST /admin/
stream/grow`), since `SimCluster` has no admin HTTP surface to drive that
route through directly.

**Before/after `--test stream_janitor` counts**: 11 passed (untrimmed) →
2 passed (trimmed). `cargo test -p animusd --lib sim_cluster_stream_
janitor -- --test-threads=2`: 18 passed, 0 failed.

**Gates, in the required order**: `cargo test -p animusd --test stream_
janitor` on the untrimmed file (11 passed); `cargo test -p animusd --lib
sim_cluster_stream_janitor -- --test-threads=2` (18 passed, one scenario-
local retention fix applied along the way, described above); trim, then
`cargo test -p animusd --test stream_janitor` again (2 passed); `cargo
fmt --all --check` (clean after `cargo fmt --all` — the two files this
PR's own earlier turns had already edited, `sim_cluster.rs` and `sim_
cluster_stream_janitor.rs`, carried pre-existing unformatted code from
those turns; no file outside this PR's own change set was touched);
`cargo clippy -p animusd --all-targets --all-features -- -D warnings`
(clean); `cargo build -p animusd --all-targets` (clean); `cargo test -p
animusd --lib sim_cluster -- --test-threads=2` (315 passed, 0 failed, 2
ignored, 919.49s; resident memory sampled every 10s from the test
binary's own `/proc/<pid>/status` `VmRSS` via the anchored `pgrep -f
'^<abs-path>/target/debug/deps/animusd-'` pattern: first ~139 MB, peak
~880 MB, last ~166 MB — consistent with every prior rung's own
no-leak trajectory); `cargo test -p animusd --test dynamo_streams --test
stream_janitor` (5 passed, 0 failed — the real-socket regression proving
`segment_janitor_loop`/`segment_janitor_tick`'s widened signature stayed
byte-identical, and the two kept `stream_janitor.rs` tests still pass).
`Cargo.lock` unchanged.

## Appendix — C-07 closed, docs-only close-out (ADR 0061 rung G, C-07 PR 6, 2026-09-08)

No source, test, or `Cargo` change — this appendix, this file's own
"Streams — closed by C-07" residual-inventory paragraph above (Tests
section), ADR 0061's "Rung G closed" amendment, and `docs/roadmap.md`'s
C-07 entry are the entire PR. Streams is no longer a D3-closing-inventory
residual in progress: `dynamo_streams.rs` (12 of 15 converted) and
`stream_janitor.rs` (9 of 11 converted) are both closed, `stream_backfill_
seed_filter.rs`/`console_stream.rs` were never this rung's to claim and
are unaffected, and `streams_e2e.rs` stayed untouched throughout, frozen
behind #298/#745. See ADR 0061's "Rung G closed" amendment for the full
PR-by-PR account, the complete per-test `ProdEnv` residue with reasons,
and the two in-scope findings (the `seal_now` real-clock body bug fixed
in PR 2, the `OP_BUDGET`-vs-retention timing lesson from PR 5).

## Appendix — admin/console `SimCluster` dispatch groundwork (ADR 0061 rung H, C-08 PR 2, 2026-09-08, corrected same day in review)

`impl AdminHost for ClientCtx` (`admin.rs`, 43 handler functions — the
exact count once `config_view` through `action_revoke_credential` were
all enumerated, not the opener's own "~30" estimate) and `impl
console::ConsoleBackend for ClientCtx` (`lib.rs`, 14 methods) both needed
a `<E: Env, R: RelayClient>`-generic sibling reachable from `SimCluster`.
Blockers (a) (the three credential handlers' `tokio::time::Instant::
now()`/`sleep` commit-wait loops) and (b) (`action_data_seed`'s retry
sleep) converted to `ctx.env.now()`/`ctx.env.sleep(..)`, mirroring
`disable_stream`'s own precedent. `dynamo.rs::execute_routed_as_generic
<E: Env, R: RelayClient>` (blocker (c)) forks on the `X-Amz-Target`
prefix exactly like the concrete `execute_routed_as`, to `execute_item_
op_as`/`dynamo_streams::execute_streams_op_as`. `SimCluster::admin`/
`console` (`sim_cluster.rs`) call `animus_node::admin::dispatch`/
`animus_node::console::route` directly — no HTTP framing to build —
mirroring `SimClusterHandle::dynamo`'s own shape; two pinned-seed smoke
tests (`admin_status_is_reachable_from_sim_cluster`, `console_tables_
lists_a_created_table`) prove both reach live replicated state end to
end.

**A real production regression found by this rung's own required gate,
not by inspection.** A first cut widened `impl AdminHost for ClientCtx`/
`impl ConsoleBackend for ClientCtx` **in place** to `<E: Env, R:
RelayClient>` — the same shape every prior D2/D3/D4/F/G rung used for a
*free function*. Once `action_data_dynamo`/`add_gsi`/`drop_gsi`'s shared
body was forced to call the narrower `execute_routed_as_generic` (the
only way a `<E, R>`-generic body compiles at all), the untrimmed `admin_
endpoint.rs`/`console_create_table.rs`/`console_table_config.rs`/
`dashboard_endpoint.rs` suites turned up nine real failures:
`UpdateTimeToLive`/`CreateBackup`/`DeleteBackup` and `UpdateTable`-with-
an-index-change are all reachable through `/admin/data/dynamo` and the
console's own mutating endpoints, and none of the three was in
`dispatch_item_op`'s coverage — a genuine regression in shipped
functionality, not a `SimCluster`-only gap, since widening a *blanket
impl on `ClientCtx` itself* (production's own default-instantiated
concrete type) doesn't add a parallel path the way widening a free
function does — it replaces the only implementation `ClientCtx` has, for
every caller including production's own. See `docs/engineering-
lessons.md`'s two matching 2026-09-08 entries (the second rewritten in
review, see below) for the full diagnosis and the general lesson.

**Six of the nine closed correctly, by genuinely widening the underlying
operations**: `update_time_to_live`/`create_backup`/`delete_backup`
(`dynamo.rs`) had no `tokio::spawn` blocking them — only the identical
`tokio::time` → `ctx.env` conversion this whole series already does
mechanically — so widening all three to `<E: Env, R: RelayClient>` and
adding three new `Operation::UpdateTimeToLive`/`CreateBackup`/
`DeleteBackup` arms to `dispatch_item_op` was the correct fix, not a
workaround; `run_operation`'s own arms for all three are byte-for-byte
unchanged, confirmed by the untrimmed real-socket suites for backup/TTL
staying green throughout. This half of the PR was never revisited by the
review correction below.

**The remaining two (`console_table_config.rs`'s `add_gsi_records_a_
declared_attribute_type`/`add_and_drop_gsi_round_trip`) are genuinely
blocker (d)** — `UpdateTable` with an index change has no `dispatch_
table_op` sub-arm, and closing that for real needs the GSI backfill
machinery generalized too, out of this PR's scope exactly as the opener
named it. **The PR's own first fix for this compounded the original
mistake rather than correcting it**: since Rust's coherence rules forbid
a second `impl ConsoleBackend for ClientCtx` alongside the now-widened
generic one, and `route`'s own `&dyn ConsoleBackend` trait-object
dispatch has no inherent-method-priority escape hatch, the first attempt
added a concrete interception layer inside `console.rs::serve`/
`handle_conn` — special-casing the two GSI routes ahead of `route`'s own
dispatch, routing them to new concrete-only functions that called the
unmodified `execute_routed`. This compiled and passed every test, and was
still wrong: `serve`/`handle_conn` sit directly upstream of `route` in
the same production console path, so threading a concrete `ClientCtx`
into their signatures and duplicating `animus_node::console`'s own
route-parsing logic was itself a change to the production console path —
exactly what this rung's own non-goals forbid, one file removed from the
trait impl itself.

**Corrected in review**: `impl AdminHost for ClientCtx`/`impl
console::ConsoleBackend for ClientCtx` are reverted to concrete —
production, observably byte-identical to before this rung, every
dispatch call site the concrete `execute_routed`/`execute_routed_as`. A
new one-field newtype pair, `GenericAdminHost<E, R>(pub ClientCtx<E,
R>)`/`GenericConsoleBackend<E, R>(pub ClientCtx<E, R>)` (`admin.rs`/
`lib.rs`), carries its own separate `impl<E: Env, R: RelayClient> Trait
for Generic*<E, R>` reaching the generic dispatch instead — coherence
allows this because the two impls target genuinely different types, even
though one always wraps the other. `SimCluster::admin`/`console`
(`sim_cluster.rs`) wrap `self.ctx(node)` in the newtype before calling
`animus_node::admin::dispatch`/`console::route`; production's own
`spawn_common_tail` is unaware the newtype exists at all. `console.rs`
reverted to byte-identical with `git checkout HEAD~1 --
crates/animusd/src/console.rs` — `git diff` against that baseline is
empty; `console_add_gsi_concrete`/`console_drop_gsi_concrete` (the
now-dead concrete-interception functions) were deleted from `lib.rs`
along with the `spawn_common_tail` call site's extra `ctx.clone()`
argument `console::serve` never needed. Both `Generic*` impls share every
byte of request-building/response-parsing logic with their concrete
siblings (small `<E, R>`-generic or plain free functions, called via
`self`/`&self.0`) — only the dispatch-call line differs — so the two
paths cannot drift apart; `add_gsi`/`drop_gsi` on `GenericConsoleBackend`
return blocker (d)'s own `unsupported_by_generic_dispatch` error
naturally, via the unmodified `execute_routed_as_generic` →
`dispatch_table_op` fallthrough, needing no bespoke handling.
`dispatch_table_op`/`execute_item_op_as`/`execute_routed_as_generic`
(`dynamo.rs`) and the generic `action_data_dynamo` (`admin.rs`) —
reachable only through the two `Generic*` types, themselves constructed
only by `SimCluster::admin`/`console` — regained the `#[cfg_attr(not
(test), allow(dead_code))]` treatment they carried before this rung ever
gave them a real (if mistaken) production caller, mirroring
`execute_statement_as`'s own precedent for the identical shape.

**`admin.rs::action_data_dynamo` needed the identical newtype split, not
a narrower fix** — Finding A's own widening closed every *coverage* gap
`/admin/data/dynamo`'s own tests exercise, but the concrete `impl
AdminHost for ClientCtx`'s `action_data_dynamo` method still needed to
keep calling the full, unmodified `execute_routed` (via a new
concrete-only sibling, `action_data_dynamo_concrete`) rather than
`execute_routed_as_generic` — the identical reasoning as `ConsoleBackend`'s
own `add_gsi`/`drop_gsi`, since `/admin/data/dynamo` can be asked to run
**any** DynamoDB operation, not just the six Finding A widened.

**Non-goals held throughout, verified via `git diff`, not merely
asserted**: `animus_node::admin::dispatch`, `animus_node::console::route`,
`execute_routed`, `execute_routed_as`, and `execute_as` are byte-identical
— zero changed lines inside any of the three `dynamo.rs` function bodies
(only `execute_routed`'s own doc comment changed, describing its actual
remaining callers), and `crates/animus-node/` has no changes in this PR's
diff at all — confirmed both before and after the review correction.
`crates/animusd/src/console.rs` is byte-identical to this rung's own
starting point. `dynamo.rs::dispatch` (the real DynamoDB wire listener) is
untouched and still calls `execute_routed_as` directly — `execute_routed_
as_generic` never becomes its path.

**The first cut's own gate report also cited an unverified flake
attribution, corrected here.** A single transient failure of
`admin_backups_view_reflects_the_catalog` (observed once, immediately
after a `cargo build`) was attributed to "this crate's own documented
sandbox-contention flake class for `admin_endpoint.rs`, issue #585's
entries" — a citation that was never actually checked: `grep -n 585
crates/animusd/tests/admin_endpoint.rs` finds nothing. The failing run's
own output was not preserved and cannot be reproduced from this vantage
point. Post-correction, that one test was run 6 times total across two
full gate passes plus a dedicated 3x check and passed every time — see
the Gates line below. Treat this as an unattributed, unreproduced single
transient failure, not a known flake; a future recurrence should be
filed as its own issue with the full assertion output and seed, not
folded into a prior, unverified citation.

**Gates, in the required order, all foreground, run against the
corrected (newtype) code**: `cargo build -p animusd --all-targets`
(clean, no warnings — the six `dead_code` warnings the first cut's own
build had not surfaced, closed by restoring the `#[cfg_attr(not(test),
allow(dead_code))]` attributes named above); `cargo test -p animusd
--test admin_endpoint --test console_endpoint --test dashboard_endpoint
--test console_tables --test console_create_table --test console_items
--test console_stream --test console_table_config --test metrics_endpoint
--test system_table` (67 passed, 0 failed, run twice post-correction,
both clean — the 22-file untrimmed-suite discipline this rung's own
design already required); `admin_backups_view_reflects_the_catalog`
alone, 3 consecutive runs, 3/3 passed, run twice (6/6 total); `cargo test
-p animusd --lib sim_cluster -- --test-threads=2` (317 passed, 0 failed,
2 ignored, run twice post-correction — 900.80s and 904.10s;
anchored-sampler RSS first ~62-111 MB, peak ~826-862 MB, last ~128-132 MB
across the two runs, consistent with every prior rung's own no-leak
trajectory); `cargo fmt --all --check` (clean); `cargo clippy -p animusd
--all-targets --all-features -- -D warnings` (clean). `Cargo.lock`
unchanged throughout. `git diff --stat` against the pre-PR-2 baseline: 5
files changed (`admin.rs`, `console.rs` — net zero, reverted to the
identical content — `dynamo.rs`, `lib.rs`, `sim_cluster.rs`).

See ADR 0061's "Rung H, PR 2 landed" amendment (now the corrected
account) and `docs/roadmap.md`'s C-08 entry for the full record;
`docs/engineering-lessons.md`'s two matching 2026-09-08 entries for the
general lessons — why a trait-forced dispatch widening's coverage gap is
not automatically confined to `SimCluster` when the caller being widened
is a general-purpose proxy rather than the primary wire edge, and why a
**blanket generic `impl Trait for ClientCtx<E, R>`** is a materially
different move than widening a free function: it silently replaces
production's own concrete implementation rather than adding a parallel
path, and the fix is a newtype wrapper carrying its own separate impl —
never an edit inside the off-limits dispatcher's own call chain, however
"thin" or "logic-free" that edit looks.

## Appendix — `sim_cluster_console.rs` siblings (ADR 0061 rung H, C-08 PR 3, 2026-09-08)

Closes PR 3's own scope: every sim-convertible test in `tests/console_
tables.rs` (1), `tests/console_create_table.rs` (4), and `tests/console_
items.rs` (4) — 9 real-socket tests total — now has a deterministic
sibling in a new `crates/animusd/src/sim_cluster_console.rs`, and all
three source files are deleted whole. `tests/console_endpoint.rs` keeps
its own three tests unconverted (each now carrying a one-line `ProdEnv`
reason comment), plus a tenth new scenario in the sim module proving its
JSON-routing/error-mapping tail. **No `console.rs`/`dynamo.rs`/`sim_
cluster.rs` change was needed** — PR 2 already built every primitive this
PR reuses (`SimCluster::console` through `GenericConsoleBackend`,
`SimCluster::dynamo` for wire fixture setup, `SimCluster::drain_gsi` for
the one GSI-reading scenario) — pure test authorship, mirroring C-07 PR
4's own "no dispatch change needed" precedent for `dynamo_streams.rs`.

**Test-by-test disposition (9 converted, 3 kept `ProdEnv`, all in
`console_endpoint.rs`)**:

| Real-socket test (file) | Disposition |
|---|---|
| `tables_endpoint_projects_the_schema_catalog_correctly` (`console_tables.rs`) | Converted → `run_tables_endpoint_projects_the_schema_catalog_correctly` |
| `create_minimal_table_appears_in_tables_list` (`console_create_table.rs`) | Converted → `run_create_minimal_table_appears_in_tables_list` |
| `create_full_table_declares_everything_exactly` (`console_create_table.rs`) | Converted → `run_create_full_table_declares_everything_exactly` |
| `create_table_rejects_a_duplicate_name` (`console_create_table.rs`) | Converted → `run_create_table_rejects_a_duplicate_name` |
| `create_table_rejects_an_lsi_with_no_sort_key` (`console_create_table.rs`) | Converted → `run_create_table_rejects_an_lsi_with_no_sort_key` |
| `scan_paginates_and_visits_every_item_exactly_once` (`console_items.rs`) | Converted → `run_scan_paginates_and_visits_every_item_exactly_once` |
| `query_by_partition_key_and_sort_condition` (`console_items.rs`) | Converted → `run_query_by_partition_key_and_sort_condition` |
| `put_get_delete_item_round_trip` (`console_items.rs`) | Converted → `run_put_get_delete_item_round_trip` |
| `scan_and_query_a_gsi_by_name` (`console_items.rs`) | Converted → `run_scan_and_query_a_gsi_by_name` (via `SimCluster::drain_gsi`) |
| `console_serves_shell_assets_and_deep_links_on_combined_node` (`console_endpoint.rs`) | **KEPT** whole — mostly real HTTP framing `SimCluster::console` cannot reproduce; its own JSON-routing tail is covered by the new scenario below instead of trimming this test |
| `console_serves_shell_on_data_only_node` (`console_endpoint.rs`) | **KEPT** at the time — a genuine control-only/data-only process split; **ADR 0061 rung L, C-12 PR 4c** later gave `SimCluster` per-node `NodeRole` and added `sim_cluster_console.rs::console_reachable_on_a_data_only_node` for the JSON-dispatch half — the test itself stays whole, its own listener-binding/HTTP-framing half still unreachable |
| `console_addr_panics_on_control_only_node` (`console_endpoint.rs`) | **KEPT** at the time — the identical role-split reason; **ADR 0061 rung L, C-12 PR 4c** added `sim_cluster_console.rs::console_item_write_from_a_control_only_node_panics` (`#[should_panic]`, mirroring this test's own shape) for the underlying structural invariant, and found along the way that a console item mutation genuinely does panic when dispatched against a control-only node's own `ClientCtx` (`dynamo::fast_marker_write`'s unconditional `ctx.data()` read) — the test itself stays whole, its own `Node`-level listener-panic proof having no `SimCluster` analog regardless of role support |

A tenth scenario, `console_error_mapping_and_json_routing_assertions`, has
no real-socket original of its own: a freshly-booted node's tables list is
a valid, empty JSON array and an unrecognized console path 404s (the
JSON-routing slice of `console_serves_shell_assets_and_deep_links_on_
combined_node`'s own tail), extended with the console's error-mapping
contract this rung's brief named by name — a missing table's detail 404s
with a real error body, and a malformed JSON body on a mutating endpoint
is a 400 — neither a 500 either way.

**Issuing discipline**: every scenario issues a control-plane mutation
(wire `CreateTable`, the console's own `POST /console/api/tables`) from a
control follower node wherever one is picked at all
(`control_leader_and_follower`, mirroring `sim_cluster_dynamo_table_
ops.rs::create_table_issued_on_a_control_follower_relays_and_converges`'s
own idiom), and a tablet-scoped read/write from a tablet non-leader
(`non_leader_of_table`, the `sim_cluster_dynamo_streams.rs` idiom) —
except the tables-LIST endpoint itself, a pure local read off
`effective_metadata()` with no leader/forwarding concept, which uses a
fixed node. Every read that verifies a write asks for `ConsistentRead:
true` (ADR 0055).

**No product bug found.** Every scenario passed at its pinned seed and
every `_over_seeds` seed (5 per scenario) on the first clean run.

**Before/after counts**: `--test console_tables --test console_create_
table --test console_items --test console_endpoint`: 12 passed (untrimmed)
→ 3 passed (trimmed, `console_endpoint` only — the other three binaries no
longer exist). `cargo test -p animusd --lib sim_cluster_console --
--test-threads=2`: 20 passed, 0 failed.

**Gates, in the required order**: `cargo test -p animusd --test console_
tables --test console_create_table --test console_items --test console_
endpoint` on the untrimmed files (12 passed, 41.4s); `cargo test -p
animusd --lib sim_cluster_console -- --test-threads=2` (20 passed, 0
failed, 36.78s); trim (delete the three files, add reason comments to
`console_endpoint.rs`), then `cargo test -p animusd --test console_
endpoint` (3 passed, 1.8s); `cargo test -p animusd --lib sim_cluster --
--test-threads=2` (337 passed, 0 failed, 2 ignored, 938.11s — 317 baseline
+ this PR's 20 new tests; resident memory sampled every 10s from the test
binary's own `/proc/<pid>/status` `VmRSS` via the anchored `pgrep -f
'^<abs-path>/target/debug/deps/animusd-'` pattern: first ~62 MB, peak ~848
MB, last ~136 MB — consistent with every prior rung's own no-leak
trajectory); `cargo fmt --all --check` (one pass needed for the new file's
own long call sites, applied via `cargo fmt --all`, then clean); `cargo
clippy -p animusd --all-targets --all-features -- -D warnings` (clean).
`Cargo.lock` unchanged.

See ADR 0061's "Rung H, PR 3 landed" amendment and `docs/roadmap.md`'s
C-08 entry for the full record.

## Appendix — `sim_cluster_console_stream.rs`/`sim_cluster_console_table_config.rs` siblings (ADR 0061 rung H, C-08 PR 4, 2026-09-08)

Closes PR 4's own scope: `tests/console_stream.rs` (3 of 4 tests) and
`tests/console_table_config.rs` (5 of 9 tests) — 8 real-socket tests total
— now each have a deterministic sibling in two new modules,
`crates/animusd/src/sim_cluster_console_stream.rs` and `crates/animusd/
src/sim_cluster_console_table_config.rs` (named `sim_cluster_console_*` so
PR 3's own `cargo test -p animusd --lib sim_cluster_console` gate
substring reaches them with no command change). **No `console.rs`/
`dynamo.rs`/`sim_cluster.rs` change was needed** — every primitive both
modules call (`SimCluster::console` through `GenericConsoleBackend`,
`SimCluster::dynamo` for wire fixture setup, `SimCluster::drive_stream_
seal` for one bounded-pagination scenario) was already generic before
this PR — pure test authorship, mirroring PR 3's own "no dispatch change
needed" precedent. PR 3's own shared helpers in `sim_cluster_console.rs`
(`env_seed`/`json`/`assert_no_cluster_shape`/`create_table_via_wire`/
`put_item_via_wire`/`get_item_via_wire`/`tablet_of_table`/`leader_of_
table`/`non_leader_of_table`/`control_leader_and_follower`) were widened
from module-private to `pub(crate)` and reused, not duplicated.

**Test-by-test disposition (8 converted, 5 kept `ProdEnv`)**:

| Real-socket test (file) | Disposition |
|---|---|
| `table_with_no_stream_reports_the_honest_disabled_answer` (`console_stream.rs`) | Converted → `run_table_with_no_stream_reports_the_honest_disabled_answer` |
| `stream_enabled_lists_shards_and_records_reflect_real_writes` (`console_stream.rs`) | Converted → `run_stream_enabled_lists_shards_and_records_reflect_real_writes` (a single `GetRecords` call, not a converged-or-timeout poll — every write is already committed before this open-tail read runs, mirroring `sim_cluster_dynamo_streams.rs::get_records_over_the_open_tail_before_any_seal`'s own shape) |
| `walking_a_shard_with_next_shard_iterator_visits_every_record_exactly_once` (`console_stream.rs`) | Converted → `run_walking_a_shard_with_next_shard_iterator_visits_every_record_exactly_once` — seals the tablet first via `SimCluster::drive_stream_seal` rather than walking the still-open tail (an open tail returns every already-committed record in one page under this fixture, so a genuine multi-page `Limit`-bounded walk needs a sealed shard's own bounded record range — `sim_cluster_dynamo_streams.rs::next_shard_iterator_pagination_with_small_limit_visits_each_record_once`'s own reasoning) |
| `ttl_deletion_carries_the_service_user_identity_through_the_console` (`console_stream.rs`) | **KEPT** `ProdEnv` — no primitive drives `animusd::ttl_reaper::ttl_reaper_loop` under `SimEnv` (`SimCluster::new`/`restart` never spawn it), so nothing in this fixture would ever reap the item this test depends on; the TTL reaper is its own unowned residual group, deliberately not built this PR |
| `table_detail_projects_full_configuration` (`console_table_config.rs`) | Converted → `run_table_detail_projects_full_configuration` |
| `add_and_drop_gsi_round_trip` (`console_table_config.rs`) | **KEPT** `ProdEnv` — blocker (d): `UpdateTable` with an index change has no `dispatch_table_op` sub-arm |
| `add_gsi_records_a_declared_attribute_type` (`console_table_config.rs`) | **KEPT** `ProdEnv` — identical blocker (d) |
| `add_gsi_rejects_an_unknown_attribute_type` (`console_table_config.rs`) | **KEPT** `ProdEnv` — identical blocker (d) |
| `stream_toggle_round_trips` (`console_table_config.rs`) | Converted → `run_stream_toggle_round_trips` |
| `ttl_set_and_clear_round_trips` (`console_table_config.rs`) | Converted → `run_ttl_set_and_clear_round_trips` |
| `delete_table_works` (`console_table_config.rs`) | Converted → `run_delete_table_works` |
| `table_detail_with_no_pitr_or_backups_is_null_and_empty` (`console_table_config.rs`) | Converted → `run_table_detail_with_no_pitr_or_backups_is_null_and_empty` |
| `table_detail_shows_pitr_status_and_backups` (`console_table_config.rs`) | **KEPT** `ProdEnv` — deviates from the opener's own "6 convert" estimate: `Operation::UpdateContinuousBackups` has no arm in either `dispatch_item_op` or `dispatch_table_op`, so PITR-present data stays a separate residual, per the opener's own fallback reason |

**Issuing discipline**: every table is created over the real DynamoDB wire
from node 0; every write and every Stream-tab read from a **non-leader**
of the table's own tablet (`console_stream.rs` siblings); every
Config-tab mutation and the `table_detail` read that follows it from the
same **control follower** (`console_table_config.rs` siblings) —
`table_detail` is itself a pure local `effective_metadata()` read with no
leader concept, so reusing the mutation's own follower keeps each
scenario to one node.

**No product bug found.** Every scenario passed at its pinned seed and
every `_over_seeds` seed on the first clean run.

**Gates, in the required order**: `cargo test -p animusd --test console_
stream --test console_table_config` on the untrimmed files (13 passed,
34.2s); `cargo test -p animusd --lib sim_cluster_console --
--test-threads=2` (36 passed, 0 failed, 63.5s — 20 PR 3 baseline + 16 new,
reached by the unchanged gate command); trim, then `cargo test -p animusd
--test console_stream --test console_table_config` (5 passed, 8.7s — 1
kept in `console_stream.rs`, 4 kept in `console_table_config.rs`);
`cargo test -p animusd --lib sim_cluster -- --test-threads=2` (353
passed, 0 failed, 2 ignored, 962.08s — 337 baseline + this PR's 16 new
tests; anchored-sampler RSS across the sampled window: first ~776 MB,
peak ~776 MB, last ~132 MB — sampling began several minutes into the run
so the true from-launch first sample was not captured, but the observed
trajectory stayed well under the 6 GB/30 min budget throughout, consistent
with every prior rung's own no-leak pattern); `cargo fmt --all --check`
(one pass needed, applied via `cargo fmt --all`, then clean); `cargo
clippy -p animusd --all-targets --all-features -- -D warnings` (clean).
`Cargo.lock` unchanged.

See ADR 0061's "Rung H, PR 4 landed" amendment and `docs/roadmap.md`'s
C-08 entry for the full record.

## Appendix — `sim_cluster_admin.rs` observer-route siblings (ADR 0061 rung H, C-08 PR 5, 2026-09-08)

Closes PR 5's own scope: the admin HTTP-JSON interface's **observer**
routes (every mutation-free `GET`) plus a JSON-route analog of the
metrics suite. Converts 5 of `tests/admin_endpoint.rs`'s 23 tests
(`admin_credentials_view_never_serves_a_secret`, `admin_raftkv_key_
count_is_scoped_per_tablet_after_split`, `admin_backups_view_reflects_
the_catalog`, `admin_backup_store_reports_reclaim_progress_and_leader_
state`, `admin_gc_reports_segment_janitor_progress_and_leader_state`)
plus the "tables" half of `admin_ttl_reports_reaper_progress_and_ttl_
tables` (a new scenario; that test itself stays whole) into a new
`crates/animusd/src/sim_cluster_admin.rs` (7 scenarios × pinned-seed +
5-seed `_over_seeds` = 14 tests). `tests/system_table.rs`'s two tests
and `tests/metrics_endpoint.rs`'s one test stay `ProdEnv` whole — genuine
`SimCluster` capability gaps, not scenario-design difficulties. **No
`admin.rs`/`console.rs`/`dynamo.rs` dispatch change was needed** — PR 2
already built `SimCluster::admin` (through `GenericAdminHost`) and every
generic handler this module's scenarios reach.

**Three genuinely new `sim_cluster.rs` fixture changes were needed**,
surfaced by this rung's own required gate:

1. `SimCluster::put_raw`/`SimClusterHandle::put_raw` (new, test-only) —
   a literal-key write, since `SimCluster::put`'s `item_key`-encoded
   (DynamoDB composite-key, hash-token-prefixed) keys make choosing a
   literal, human-readable `POST /admin/tablet/split` split boundary
   impractical from a test.
2. **A real, previously-latent `SimCluster` fixture bug, found and
   fixed**: `SimCluster::new`/`SimCluster::grow` built every control
   `RaftNode<SimEnv>` via the plain `RaftNode::start(env, ids, engine)`
   constructor, which defaults its own metrics to `env.metrics()` —
   `SimEnv` doesn't override `Env::metrics`'s trait-default, so this
   resolved to `MetricsHandle::noop()`, **one process-wide `static`
   shared sink**. Every node's control `RaftNode`, on every `SimCluster`
   instance in the same test binary process, therefore shared one
   mutable `is_leader` gauge — the first control raft anywhere to become
   leader stamped `is_leader: 1` onto `GET /admin/metrics` for every
   node, permanently, regardless of that node's real role. A summed
   *counter* under the same sharing is merely inflated (harmless unless
   a test asserts an exact value, and none did) — only the gauge was
   corrupted outright, unnoticed through five prior rungs since none of
   them read `/admin/metrics`'s `is_leader` field specifically. Caught
   only because this PR's own metrics scenario is the first `SimCluster`
   test ever to read it. **Fixed**: both node-construction sites now
   build one private `MetricsHandle::recording()` per node and call
   `RaftNode::start_with_metrics`; `DataRole::raftkv_metrics` reuses the
   SAME per-node handle, matching production's own "one sink per
   combined node" contract. See `docs/engineering-lessons.md`'s matching
   new entry for the general lesson.
3. `admin.rs::system_table` reads `ctx.control_storage` (the per-node
   system-keyspace mirror engine ADR 0038's `DRIVER_APPLIED` apply task
   writes) — always `None` under `SimCluster`, so `GET /admin/
   system-table` unconditionally answers `{"available": false}` there.
   **Not fixed** — a new background-loop driver, out of scope.

**Two scenario-authoring bugs found and fixed, neither a product bug**:
a first draft issued a WIRE `CreateBackup` and expected `AVAILABLE` —
impossible under this fixture, since the real per-tablet
`backup_capture` driver never runs; redesigned around direct
`MetaCommand`s + `SimCluster::seed_backup_object`, mirroring
`sim_cluster_backup_janitor.rs`'s own `complete_a_backup` idiom. The GC
scenario's first draft called `drive_stream_seal` on the CONTROL-plane
leader rather than the table's own DATA-plane leader, so it silently
no-op'd; fixed via `leader_of_table`.

**Test-by-test disposition**: see ADR 0061's "Rung H, PR 5 landed"
amendment for the full table (5 converted, 1 partial-conversion +
kept-whole, 5 more kept `ProdEnv` in `admin_endpoint.rs`, both `system_
table.rs` tests and the one `metrics_endpoint.rs` test kept `ProdEnv`
whole, 12 tests untouched as PR 6's own territory).

**Before/after counts**: `admin_endpoint.rs`: 23 → 18 (5 removed; the
now-dead `bring_up_with_fs_backup_store` helper deleted alongside its
one caller). `system_table.rs`: 2 → 2. `metrics_endpoint.rs`: 1 → 1.
`sim_cluster_admin.rs`: 14 new tests (7 scenarios).

**No product bug found in the widened dispatch code itself.**

**Gates, in the required order**: `cargo test -p animusd --test admin_
endpoint --test system_table --test metrics_endpoint` on the untrimmed
files (26 passed, 15.5s); `cargo test -p animusd --lib sim_cluster_
admin -- --test-threads=2` (14 passed, 0 failed — after fixing the two
scenario-authoring bugs and the fixture bug above); trim, then the same
three-file gate again (21 passed — 18 + 2 + 1, clean build, no dead-code
warnings); `cargo test -p animusd --lib sim_cluster -- --test-threads=2`
(367 passed, 0 failed, 2 ignored, 1005.43s — 353 baseline + this PR's 14
new tests; anchored-sampler RSS: first ~62 MB, peak ~891 MB, last ~167
MB, consistent with every prior rung's own no-leak trajectory); `cargo
fmt --all --check` (one pass needed, applied via `cargo fmt --all`, then
clean); `cargo clippy -p animusd --all-targets --all-features -- -D
warnings` (clean). `Cargo.lock` unchanged.

See ADR 0061's "Rung H, PR 5 landed" amendment and `docs/roadmap.md`'s
C-08 entry for the full record.

## Appendix — `sim_cluster_admin_actions.rs` siblings (ADR 0061 rung H, C-08 PR 6, 2026-09-08)

Closes PR 6's own scope: the admin HTTP-JSON interface's **mutating**
actions, `sim_cluster_admin.rs` (PR 5)'s sibling for `POST /admin/
data/dynamo`, `/admin/data/drop-table`, `/admin/data/seed`, `/admin/
tablet/split`, `/admin/credentials`(`/rotate`/`/revoke`), and `/admin/
control/transfer`. Converts 8 of `admin_endpoint.rs`'s remaining 12
tests into a new `crates/animusd/src/sim_cluster_admin_actions.rs` (8
scenarios × pinned-seed + 5-seed `_over_seeds` = 16 tests). **No
`admin.rs`/`dynamo.rs` dispatch change was needed** — every route this
PR drives was already reachable through `GenericAdminHost` (PR 2's own
newtype), the identical seam PR 5 already established.

**One real, previously-latent seam bug found and fixed, this rung's
second (PR 5's own shared `MetricsHandle::noop()` finding was the
first)**: `ClientCtx::admin_transfer_control_leadership` (`lib.rs`)
already had a fully generic `<E: Env, R: RelayClient>` signature (rung
C5) — its own commit-wait loop, though, still read `tokio::time::
Instant::now()`/called `tokio::time::sleep(..)` directly instead of
`self.env.now()`/`self.env.sleep(..)`. A generic *signature* proves
nothing about whether a function's *body* actually avoids the real
clock/timer — the identical lesson ADR 0061 rung G, C-07 PR 2's `index_
drain::seal_now` finding already recorded, and rung F/G's own `recovery_
grace_now_ms`/`txn_recover` findings before that; this is that lesson's
**third** recurrence in this crate, recorded as such (not a new entry)
in `docs/engineering-lessons.md`. `SimEnv` has no real Tokio reactor, so
`tokio::time::sleep` panics ("there is no reactor running") the instant
this loop's first poll iteration is reached whenever the initial arm
attempt doesn't resolve on its very first pass — found immediately by
this PR's own `control_transfer_moves_leadership_to_the_named_node`
scenario, its first real exercise of the route. Fixed with the same
`self.env.now().saturating_add(..)`/`self.env.now() >= deadline`/
`self.env.sleep(..)` conversion every prior rung's own `tokio::time`
finding used — the method's documented behavioral contract (issue
#688's fixed target-must-be-the-observed-leader semantics) is unchanged.

**Test-by-test disposition**:

| Real-socket test (`admin_endpoint.rs`) | Disposition |
|---|---|
| `admin_data_write_dynamo` | Converted → `sim_cluster_admin_actions.rs::data_write_dynamo` — issued from a node hosting no replica of the table's own tablet |
| `admin_table_management_create_and_drop` | Converted → `sim_cluster_admin_actions.rs::table_management_create_and_drop` — issued from a control follower |
| `admin_seed_writes_synthetic_keys` | Converted → `sim_cluster_admin_actions.rs::seed_writes_synthetic_keys` — the full bulk-seed contract; `percent_encode` moved with its last caller |
| `admin_split_in_place_children_inherit_the_parents_own_replicas` | Converted → `sim_cluster_admin_actions.rs::split_in_place_children_inherit_the_parents_own_replicas` — a 4-node/RF-3 `SimCluster` (`create_table_with_replication`'s own deterministic `0..replication` replica set reproduces the real fixture's "n3 stays idle" premise exactly); `bring_up_with_streams_quiesce` moved with its last caller |
| `admin_credentials_put_rotate_revoke_round_trip` | Converted → `sim_cluster_admin_actions.rs::credentials_put_rotate_revoke_round_trip` |
| `admin_credentials_put_on_a_follower_is_relayed_to_the_leader` | Converted → `sim_cluster_admin_actions.rs::credentials_put_on_a_follower_is_relayed_to_the_leader` |
| `admin_control_transfer_moves_leadership_to_the_named_node` | Converted → `sim_cluster_admin_actions.rs::control_transfer_moves_leadership_to_the_named_node` — the scenario that found the seam bug above |
| `admin_control_transfer_on_a_follower_is_refused` | Converted → `sim_cluster_admin_actions.rs::control_transfer_on_a_follower_is_refused` |
| `admin_interface_surfaces_state_and_actions` | **KEPT** — its one remaining action, `/admin/storage/flush`, has the identical `MemoryEngine`-has-no-LSM-concept gap PR 5's own `admin_raftkv_default_does_not_materialize_the_dataset` KEPT reason already names; kept whole as this crate's sole remaining real-socket admin observer sweep |
| `seed_load_does_not_storm_cp_elections` | **KEPT** — real-thread election-timing liveness |
| `admin_system_table_split_lineage_after_a_real_split` | **KEPT** — `ctx.control_storage` is always `None` under `SimCluster` |
| `admin_storage_compact_action` | **KEPT** — `CpGroup::compact_now()` is `None` for the `MemoryEngine` backend |

**Before/after counts**: `admin_endpoint.rs`: 18 → 10 (8 removed, plus
two now-dead helpers deleted — `bring_up_with_streams_quiesce`,
`percent_encode`, both losing their last caller). `sim_cluster_admin_
actions.rs`: 16 new tests (8 scenarios).

**No product bug found beyond the `admin_transfer_control_leadership`
clock-conversion finding above.** Every scenario passed at its pinned
seed and every `_over_seeds` seed on the first full run once that fix
landed — no scenario-authoring bug needed a redesign this PR.

**Gates, in the required order**: `cargo build -p animusd --all-targets`
(clean; checkpoint push before the gates below); `cargo test -p animusd
--test admin_endpoint` on the untrimmed file (18 passed, 10.64s); `cargo
test -p animusd --lib sim_cluster_admin -- --test-threads=2` (30 passed,
0 failed — 14 from PR 5 + 16 from this PR, both reached by the unchanged
`sim_cluster_admin` substring filter, since this module is named `sim_
cluster_admin_actions`); trim, then `cargo test -p animusd --test admin_
endpoint` again (10 passed, 10.33s, clean build with no dead-code
warnings); `cargo test -p animusd --lib sim_cluster -- --test-threads=2`
(383 passed, 0 failed, 2 ignored, 753.07s — 367 baseline + this PR's 16
new tests; anchored-sampler RSS, sampled every 10s from the test
binary's own `/proc/<pid>/status` `VmRSS`: first ~66 MB, peak ~894 MB,
last ~171 MB, well under the 6 GB/30 min budget and consistent with
every prior rung's own no-leak trajectory); `cargo test -p animusd
--test dashboard_endpoint dashboard_u05_control_member_actions` (1
passed, 0.37s — the one other real caller of `/admin/control/transfer`
found by grepping `tests/` for "transfer"; no dedicated `admin_control_
transfer.rs` file exists); `cargo fmt --all --check` (one pass needed —
`sim_cluster_admin_actions.rs`'s own long call sites, applied via
`cargo fmt --all`, then clean); `cargo clippy -p animusd --all-targets
--all-features -- -D warnings` (one fix needed — a `nonminimal_bool`
lint on the drop-table convergence predicate, rewritten per clippy's own
suggestion; clean after). `Cargo.lock` unchanged.

See ADR 0061's "Rung H, PR 6 landed" amendment and `docs/roadmap.md`'s
C-08 entry for the full record.

## Appendix — `sim_cluster_dashboard.rs` siblings (ADR 0061 rung H, C-08 PR 7, 2026-09-08)

Closes PR 7's own scope: 12 of `tests/dashboard_endpoint.rs`'s 16 tests
(`docs/roadmap.md`'s U-01/U-02/U-04/U-05/U-07 dashboard follow-ups) now
have a deterministic sibling in a new `crates/animusd/src/sim_cluster_
dashboard.rs` (12 scenarios, 23 tests with `_over_seeds`), and
`dashboard_endpoint.rs` is trimmed to its remaining 4. `tests/console_
endpoint.rs` needed no change — its own 3 tests already reached their
final `ProdEnv` disposition in PR 3, and this PR's own read confirmed
nothing there became sim-convertible in the interim. **Landed ahead of
PR 6 in the series' own numeric order**: PR 6 (admin mutating actions) and
this PR are independent surface — this PR depends only on PR 2's
groundwork (`GenericAdminHost`, `SimCluster::admin`), not on anything
PR 6 touches. **No `admin.rs`/`console.rs`/`dynamo.rs`/`sim_cluster.rs`
change was needed** — every generic handler this PR's scenarios reach was
already built by PR 2 and widened by PR 2 (`update_time_to_live`/`create_
backup`/`delete_backup`), PR 2a/2b (`dispatch_table_op`'s `CreateTable`/
`UpdateTable`-throughput arms), and rung G/C-07 PR 2 (`CreateTable`'s own
GSI/LSI/stream acceptance) — confirmed by direct inspection of `dispatch_
table_op`'s `CreateTable` arm (`dynamo.rs`), not assumed.

**The render-marker half of every converted test reads the served
assets' own compile-time constants directly** — `crate::dashboard::{HTML,
CORE_JS, OVERVIEW_JS, TABLETS_JS, TXNS_JS, STORAGE_JS, BACKUPS_JS,
BROWSER_JS, NODE_JS}` — rather than fetching them over a socket.
`animus_node::admin`'s own module doc says the dashboard's static assets
(the shell HTML, every per-view `.js`) are served from `animusd`'s own
`handle_conn` **before** its `AdminHost` dispatch table is ever reached;
`SimCluster::admin` calls straight into `animus_node::admin::dispatch`
(through `GenericAdminHost`), never `handle_conn`, so it cannot fetch
`/admin/ui/*` at all. Since every one of these assets is a plain
`include_str!` compile-time constant with no request-time computation
whatsoever, reading the constant directly is not a narrower proof than
fetching it over a socket would have been — the exact same bytes, minus a
serving mechanism this rung has no reason to reproduce (`docs/
engineering-lessons.md`'s new matching entry). Each converted test's own
**live JSON round trip** (`/admin/txns`, `/admin/backups`, `/admin/
restores`, `/admin/status`, `/admin/control/members`, the four U-07
observability routes, and two "route exists" probes) goes through
`SimCluster::admin` instead, issued from a **control follower** for a
cluster-wide route (`sim_cluster_console::control_leader_and_follower`)
or a table's own tablet **non-leader** (`non_leader_of_table`) once a
table exists — reusing PR 3's shared helpers exactly as `sim_cluster_
admin.rs`/`sim_cluster_console_stream.rs`/`sim_cluster_console_table_
config.rs` already do, rather than duplicating them.

**Test-by-test disposition**:

| Real-socket test (`dashboard_endpoint.rs`) | Disposition |
|---|---|
| `dashboard_u01_render_only_fixes` | Converted → `sim_cluster_dashboard.rs::u01_render_only_fixes` — Transactions-tab markers + live `/admin/txns`; tablet-detail Raft-field markers; `believes_alive` marker; sparkline markers + live `/admin/metrics/history`; 16-`EntityKind` round trip |
| `dashboard_u02_backups_tab` | Converted → `u02_backups_tab` |
| `dashboard_u07_backup_store_card` | Converted → `u07_backup_store_card` |
| `dashboard_u07_ttl_reaper_card` | Converted → `u07_ttl_reaper_card` |
| `dashboard_u07_gc_card` | Converted → `u07_gc_card` |
| `dashboard_u07_segment_store_card` | Converted → `u07_segment_store_card` |
| `dashboard_u04_ttl_row` | Converted → `u04_ttl_row` — `CreateTable`/`UpdateTimeToLive` (enable+disable) via the `/admin/data/dynamo` proxy, checked against `/admin/status` |
| `dashboard_u04_create_table_form` | Converted → `u04_create_table_form` — `CreateTable` with a GSI+LSI+stream, then `UpdateTimeToLive`, checked against `/admin/status` |
| `dashboard_u05_control_members_panel` | Converted → `u05_control_members_panel`, issued from a control follower, converged-or-timeout on `/admin/control/members` |
| `dashboard_u05_tablet_actions` | Converted → `u05_tablet_actions` — a pure marker check against `TABLETS_JS`; touches no `SimCluster`, carries no seed (the four routes' own wire-level coverage is `admin_endpoint.rs`'s, PR 6's own territory) |
| `dashboard_u05_node_actions` | Converted → `u05_node_actions` — button/route markers plus a live "not 404" probe of all three routes from a control follower |
| `dashboard_u05_control_member_actions` | Converted → `u05_control_member_actions` — the identical marker-plus-"not 404" shape for the three control-member routes |
| `dashboard_serves_spa_with_cors_and_peers` | **KEPT** `ProdEnv` — real HTTP framing (status line, `Content-Type`/CORS headers, `OPTIONS` preflight) `SimCluster::admin` cannot reproduce (a bare `(status, body)` pair, no framing at all) |
| `dashboard_role_gating_split_deployment` | **KEPT** at the time — a genuine control-only/data-only process split; `SimCluster` had no node-role concept. **ADR 0061 rung L, C-12 PR 4c** later added it (`NodeRole`, C-12 PRs 2/3) and a `sim_cluster_dashboard.rs` sibling of the same name for the JSON/asset-marker half — the test itself stays whole for its own literal shell/JS-asset HTTP-framing half |
| `control_node_streams_read_path_is_ground_truth` | **KEPT** at the time — the identical stale role-split reason. **ADR 0061 rung L, C-12 PR 4c** converted it whole (no real HTTP framing in it at all) — see `sim_cluster_dashboard.rs::control_node_streams_read_path_is_ground_truth`; removed from `tests/dashboard_endpoint.rs` |
| `dashboard_u05_lineage_panel` | **KEPT** — `GET /admin/system-table` reads `ctx.control_storage`, always `None` under `SimCluster` (the identical gap PR 5's own `tests/system_table.rs` disposition documents) |

**Before/after counts (as of this PR)**: `dashboard_endpoint.rs`: 16 → 4 (12
converted). `console_endpoint.rs`: 3 → 3 (unchanged). `sim_cluster_
dashboard.rs`: 23 new tests (12 scenarios). **ADR 0061 rung L, C-12 PR 4c
later took `dashboard_endpoint.rs` to 4 → 3** (one more full conversion)
and added two more `sim_cluster_dashboard.rs`/`sim_cluster_console.rs`
scenarios covering the JSON/structural half of the file's other three
role-named tests — see that rung's own appendix, below.

**Full `ProdEnv` residue of the rung so far (PRs 3–7)** — collected so
PR 8's close-out can copy it: PR 3's `console_endpoint.rs` (3, real
framing/role-split); PR 4's `console_stream.rs` (1, no TTL-reaper-loop
primitive under `SimEnv`) and `console_table_config.rs` (4: three GSI-DDL
blocker-(d) tests + the PITR-present test, `UpdateContinuousBackups` has
no generic dispatch arm); PR 5's `admin_endpoint.rs` (6: auth-config,
`LsmEngine`-only SSTable-counter, `cluster`/`fs`-kind segment-store
placement ×2, genuinely-leaderless-node, and the TTL reaper's own
progress half) plus `system_table.rs` (2, `ctx.control_storage` always
`None`) and `metrics_endpoint.rs` (1, the raw-text `/metrics` listener has
no `SimCluster` analog — a JSON-route analog exists instead); PR 6's own
4-test `admin_endpoint.rs` residue (`admin_interface_surfaces_state_and_
actions` — its one remaining action, `/admin/storage/flush`, has the
identical `MemoryEngine`-has-no-LSM-concept gap PR 5's own `admin_raftkv_
default_does_not_materialize_the_dataset` names; `seed_load_does_not_
storm_cp_elections` — real-thread election-timing liveness; `admin_
system_table_split_lineage_after_a_real_split` — `ctx.control_storage`
always `None`; `admin_storage_compact_action` — `CpGroup::compact_now()`
is `None` for the `MemoryEngine` backend — the other 8 of PR 6's own 12
tests converted into `sim_cluster_admin_actions.rs`, `admin_endpoint.rs`
going 18 → 10 there); and PR 7's own `dashboard_endpoint.rs` (4, listed in
the disposition table above).

**This PR was written in two phases.** Phase A (design/implementation)
was a re-implementation, not the original PR 7 pass — an earlier,
fully-written version was lost to a container rebuild before it could be
pushed. It was rebuilt source-only against a checkout of PR 5's own
landed commit (`35280f23`) in a dedicated worktree, with no `cargo`
invocation available in that phase (a sibling session owned the shared
build tree); the design was checked by direct inspection of the current
source at every step that phase's own account claimed —
`dispatch_table_op`'s `CreateTable`/`UpdateTable` arms, every `AdminHost`
observer handler's `<E, R>`-generic signature, `SimCluster::admin`/
`dynamo`/`put_raw`'s exact signatures, and `sim_cluster_console.rs`'s
shared-helper signatures were all read from the live tree, not assumed
from an earlier session's memory. Phase B then rebased this PR onto PR
6's own landed commit (`02b66fd4`) — four textual doc conflicts (this
file, `lib.rs`, the ADR, `docs/roadmap.md`), each resolved by keeping
both PRs' additions in sequence, no `<<<<<<<`/`=======`/`>>>>>>>` markers
left behind — and ran every gate below for real, in the main tree.
**No product/scenario-authoring bug was found**: every one of the 23
`sim_cluster_dashboard.rs` tests passed at its pinned seed and every
`_over_seeds` seed on the very first run, with no fixture change and no
scenario rewrite needed — the design Phase A committed without being
able to compile it held up unchanged.

**Gates, in the required order, all foreground**: `cargo build -p
animusd --all-targets` (clean, 1m55s); `cargo test -p animusd --test
dashboard_endpoint` on the untrimmed file, checked out from PR 6's own
commit (16 passed, 0 failed, 1.98s); `cargo test -p animusd --lib
sim_cluster_dashboard -- --test-threads=2` (23 passed, 0 failed, 7.62s);
trim (already applied in this commit) and re-check; `cargo test -p
animusd --test dashboard_endpoint` again, trimmed (4 passed, 0 failed,
1.44s); `cargo test -p animusd --lib sim_cluster -- --test-threads=2`
(**406 passed, 0 failed, 2 ignored, 752.46s** — 383 PR 6 baseline + this
PR's 23 new tests, exactly as predicted; anchored-sampler RSS, sampled
every 10s from the test binary's own `/proc/<pid>/status` `VmRSS`: first
~99 MB, peak ~816 MB, last ~133 MB, well under the 6 GB/30 min budget and
consistent with every prior rung's own no-leak trajectory); `cargo fmt
--all --check` (one pass needed — `sim_cluster_dashboard.rs`'s own long
call sites plus a stray trailing blank line in the trimmed `dashboard_
endpoint.rs`, applied via `cargo fmt --all`, then clean; re-ran the
`sim_cluster_dashboard` suite after to confirm the reformat changed
nothing behaviorally — still 23 passed); `cargo clippy -p animusd
--all-targets --all-features -- -D warnings` (clean, no fix needed).
`Cargo.lock` unchanged (confirmed via `git diff` — no dependency
touched).

See ADR 0061's "Rung H, PR 7 landed" amendment and `docs/roadmap.md`'s
C-08 entry for the full record.

## Appendix — C-08 closed, docs-only close-out (ADR 0061 rung H, C-08 PR 8, 2026-09-08)

No source, test, or `Cargo` change — this appendix, this file's own
"admin/console/dashboard HTTP — ... closed by C-08" residual-inventory
paragraph above (Tests section), ADR 0061's "Rung H closed" amendment,
and `docs/roadmap.md`'s C-08 entry are the entire PR. Admin/console/
dashboard HTTP is no longer a D3-closing-inventory residual in progress:
`admin_endpoint.rs` (23 tests: 13 converted across PRs 5/6, 10 kept
`ProdEnv`), `dashboard_endpoint.rs` (16 tests: 12 converted, 4 kept),
`console_tables.rs`/`console_create_table.rs`/`console_items.rs` (9
tests, converted whole and deleted), `console_stream.rs` (4 tests: 3
converted, 1 kept), and `console_table_config.rs` (9 tests: 5 converted,
4 kept) are all closed — the admin dispatch table, the console backend,
and the dashboard are all `SimCluster`-reachable through the six new
sibling modules named in the residual-inventory paragraph above.
`console_endpoint.rs` (3 tests), `metrics_endpoint.rs` (1 test), and
`system_table.rs` (2 tests) stay `ProdEnv` whole, each with a documented
reason, unaffected by this close. See ADR 0061's "Rung H closed"
amendment for the full PR-by-PR account, the complete final `ProdEnv`
residue table with reasons, the in-scope findings (the shared `Metrics
Handle::noop()` gauge-corruption bug, the `admin_transfer_control_
leadership` seam bug, the PITR/`UpdateContinuousBackups` gap, blocker
(d)'s GSI/LSI index-DDL gap), the six residual groups that remain unowned
after this close with exactly which of this rung's own kept tests each
would unlock, and an advisory recommendation for the next rung ("C-09")
weighing TTL against index DDL beyond plain `CreateTable`. **#777's own
gate confirmation is real and green**: `cargo test -p animusd --lib
sim_cluster` reached **406 passed, 0 failed, 2 ignored** (752.46s,
anchored-sampler RSS first ~99 MB / peak ~816 MB / last ~133 MB) — its
own Phase A (design/implementation, an earlier attempt having been lost
to a container rebuild) was rebuilt source-only with no `cargo`
invocation available in that phase, but Phase B then rebased it onto PR
6's own landed commit and ran every gate for real, in the main tree, with
no product or scenario-authoring bug found. See this file's own PR 7
appendix, above, and ADR 0061's "Rung H, PR 7 landed" amendment for the
full gate account.


## Appendix — TTL reaper under SimCluster, C-09 closed (ADR 0061 rung I, PRs 1-6, 2026-09-08/09)

Folds the rung's own five PR-by-PR accounts (previously five separate
appendices) into one coherent record now that the rung is closed — the
mechanism facts and the final residual state, not a chronological replay
of every intermediate revert. See ADR 0061's "Rung I" amendments (PR 2
through "Rung I closed") for the full PR-by-PR narrative, including the
two scenarios PR 3 wrote then reverted before PR 5 restored them.

**Goal.** Make the DynamoDB-style TTL reaper (ADR 0051) — previously
provable only over `ProdEnv`'s real wall clock via `tests/dynamo_ttl.rs`'s
9 real-socket tests, plus one residue test apiece in `admin_endpoint.rs`
and `console_stream.rs` — deterministically fault-injectable and
seed-replayable under `SimCluster`/`SimEnv`.

**Mechanism, as it stands after the rung.**

- `animus_node::ttl_reaper::{ttl_reaper_loop, ttl_sweep_one_tablet}`
  (`crates/animus-node/src/ttl_reaper.rs`) was already `<E: Env, H:
  TtlScanHost + TtlReaperProgressHost>`-generic before this rung (rung
  C2) — it reads `TtlSpec` via `host.ttl_metadata()`, compares against
  `env.wall_now()` (ADR 0051 §1, the one place `wall_now()` exists for),
  deletes through `host.ttl_delete_if_attribute_equals` →
  `dynamo::kind_write_item_at_leader` (ADR 0049's kind-write path, so
  index/stream/change-log maintenance is inherited, never reimplemented),
  and publishes a `TtlReaperProgress` per phase transition.
  `ttl_sweep_one_tablet` was widened from private to `pub` (PR 2, a pure
  visibility change) so `SimCluster::drive_ttl_sweep` can drive the exact
  per-tablet sweep function the always-on loop calls every tick, rather
  than reimplementing the scan/expire/delete control flow a second time.
- The one remaining concrete surface, `crates/animusd/src/ttl_reaper.rs`'s
  thin wrapper (`pub(crate) async fn ttl_reaper_loop(ctx: ClientCtx,
  interval: Duration)`) and `client_ctx_host.rs`'s `impl
  TtlReaperProgressHost for ClientCtx` (a two-line mutex-update body),
  were widened to `<E: Env, R: RelayClient>` (PR 2) — a pure free-function/
  trait-impl widening, not the riskier trait-impl-on-`ClientCtx` shape C-08
  PR 2 warns against, since neither is ever called through a `dyn`
  production dispatch table. Every production spawn site (`lib.rs`'s five
  `tokio::spawn(ttl_reaper::ttl_reaper_loop(ctx.clone(), ..))` calls) keeps
  passing a bare `ctx.clone()` with zero call-site changes, inferring `E =
  ProdEnv, R = AnimusdRelayClient` from `ClientCtx`'s own definition-site
  default — confirmed, not assumed, by `tests/dynamo_ttl.rs`'s untrimmed
  suite staying green before and after (PR 2). Production's own default
  sweep cadence, `DEFAULT_TTL_SWEEP_INTERVAL` (60s), is unchanged.
- **`SimCluster` spawns the reaper always-on, on every node, unconditionally**
  (`sim_cluster.rs`, PR 2): `SIM_TTL_SWEEP_INTERVAL` (`Duration::
  from_millis(200)`) joins the janitors' own interval constants;
  `ttl_reaper::ttl_reaper_loop` is spawned in both `SimCluster::new` and
  `::restart`, mirroring the backup/segment janitors' own always-on spawns
  exactly — the loop's own per-tablet leader gate (`TtlScanHost::
  led_tablets`) already makes a node leading nothing this tick a cheap
  idle sleep, so there is no reason to gate the spawn behind an opt-in the
  way `auto_split_loop` is. `SimCluster`'s existing `Drop` (issue #753)
  needed no new code to cover this new perpetual loop — the same
  no-new-Drop-coverage finding Rung H's own opener made, restated here
  because this rung's primitive genuinely is a new perpetual loop.
- **`SimCluster::drive_ttl_sweep(node)`** (PR 2) runs one full sweep to
  exhaustion over `node`'s own led tablets, through `ttl_sweep_one_tablet`,
  with its own driver-local cursor entirely separate from the always-on
  loop's — for a scenario that must assert an intermediate, pre-cadence
  reaper state without waiting out the 200ms cadence. **`ttl_reaper_
  progress(node)`** mirrors `backup_janitor_progress`/`segment_janitor_
  progress` exactly (a plain lock/clone/drop, never held across an
  `.await`).
- **`SimEnv::wall_now()` determinism**: `Clock::wall_now` in `animus-sim`
  (`UnixMillis(SIM_WALL_EPOCH_MS.saturating_add(self.now().0 /
  1_000_000))`) is a pure function of virtual time — a `PutItem` at
  `wall_now_secs + delta`, then `run_for`/`drive_*` advancing virtual time
  past `delta`, deterministically expires an item with no real-clock
  dependency at all. No `HashMap`/`Instant::now`/`tokio::spawn`/
  `tokio::time` was found in either widened body (PR 2) — unlike a few
  `tokio::time`-body findings this same template caught in sibling rungs
  (`index_drain::seal_now`, C-07 PR 2; `ClientCtx::
  admin_transfer_control_leadership`, C-08 PR 6), confirmed by actually
  running the loop under `SimEnv`, not just by reading the source.
- **The 12s `OP_BUDGET` caveat.** Every `SimCluster` wire call's
  `spawn_and_capture` drives `self.sim.run_for(OP_BUDGET)` (12s)
  unconditionally, and `Simulator::run_until` always drains every
  scheduled event up to that deadline before returning, regardless of how
  quickly the awaited future itself resolved. With the always-on reaper
  ticking every 200ms, a single wire call already spans 60 sweep
  opportunities — so any assertion that needs to *force* an intermediate
  sweep state (mid-cursor, one-tick-before-reap) must use `drive_ttl_
  sweep`/a short `run_for`, never an ordinary op call (this rung's own
  scenario (b) in `sim_cluster_ttl.rs`), and any assertion that needs to
  *suppress* the reaper for even one wire round trip cannot be reproduced
  through this fixture at all — no "hold the reaper back between two wire
  calls" primitive exists (`drive_ttl_sweep` only ever adds sweeps on top
  of whatever the always-on loop already ran). The latter is exactly
  `expired_item_is_still_readable_immediately`'s own residual reason,
  below.
- **The `DescribeTimeToLive` dispatch gap (PR 3 found, PR 5 closed).**
  `dynamo::dispatch_item_op` — the generic (`SimEnv`-capable) dispatch
  path `SimClusterHandle::dynamo` calls through — had an arm for
  `UpdateTimeToLive` (since ADR 0061 rung H, C-08 PR 2) but none for its
  read-side sibling `DescribeTimeToLive`, so every `DescribeTimeToLive`
  call under `SimCluster` answered `500` ("this operation is not yet
  supported by the generic dispatch path") regardless of request
  validity — an asymmetry invisible from either function's own signature
  (both looked equally "already generic"), surfaced only once PR 3
  actually issued the call. PR 5 widened `dynamo::describe_time_to_live`
  to `<E: Env, R: RelayClient>` (a pure signature change — it already took
  an unused `_ctx: &ClientCtx` and isn't even `async`) and added `Operation::
  DescribeTimeToLive { table } => describe_time_to_live(ctx, meta, &table)`
  to `dispatch_item_op`, mirroring `UpdateTimeToLive`'s own precedent
  exactly. `run_operation`'s own arm is untouched, keeping production
  dispatch byte-identical (the D2 PR 1 lesson applied once more).

**New module**: `sim_cluster_ttl.rs` — 9 scenarios (a)-(i) (`_over_seeds`
×5 each), converting all 9 of `tests/dynamo_ttl.rs`'s original tests
except the one permanent residual below: `PutItem`/`UpdateTimeToLive`
issued from node 0 (a schema-catalog mutation, no tablet leader to route
around) or from a **non-leader** of the table's tablet for item writes
(mirroring every `sim_cluster_dynamo_*` sibling's own forwarding-path
convention), reap/no-reap asserted with `ConsistentRead: true` (ADR 0055).
Scenario (i) reuses C-07 PR 3's stream wire shapes as module-private local
copies (not exported across modules). `sim_cluster_admin.rs` gained
scenario (8) (the reaper-progress half of the admin residue, kept separate
from scenario (6)'s narrower tables-only regression). `sim_cluster_
console_stream.rs` gained scenario (4) (the console-side identity walk,
`console_stream.rs` deleted whole — it was the file's only test).

**The final `ProdEnv` residue — exactly one test, one file:**

| File | Kept test | Reason |
|---|---|---|
| `dynamo_ttl.rs` | `expired_item_is_still_readable_immediately` | The `OP_BUDGET`-vs-always-on-reaper gap above: no primitive can suppress the reaper for even one wire round trip, so the "expired but not yet reaped" state (ADR 0051's AWS-faithful visibility — expired items stay readable until reaped, deliberately not filtered) can never be observed through this fixture |

`admin_endpoint.rs` keeps its other 9 tests (none TTL-related — the TTL
reaper-progress test converted). `console_stream.rs` is **deleted**
(nothing left to keep `ProdEnv` for). This is the first rung in the whole
F-through-I sequence to leave only a single genuinely-permanent residual
test, not a whole class.

**Test-count trajectory** (`cargo test -p animusd --lib sim_cluster --
--test-threads=2`, whole tier): 406 (C-08 baseline) → 408 (PR 2, +2) → 420
(PR 3, +12 net — 16 written, 4 reverted with the `DescribeTimeToLive`-
blocked scenarios) → 424 (PR 4, +4) → **428 passed, 0 failed, 2 ignored**
(PR 5, +4). No leak trajectory across any PR (anchored-sampler/`/usr/bin/
time -v` RSS stayed within the same envelope every prior rung confirmed).
`Cargo.lock` unchanged throughout the rung.

**No product bug found** in any PR — the rung's only findings were the
two narrow, already-generic-signature gaps named above (the `OP_BUDGET`
caveat is a fixture-capability boundary, not a bug; the `DescribeTimeToLive`
gap was a real, narrow dispatch-table omission, fixed in PR 5). See ADR
0061's "Rung I closed" amendment for the cross-cutting mechanism lessons
this rung's own findings generalize into.

See ADR 0061's "Rung I" amendments (PR 2 through "Rung I closed") and
`docs/roadmap.md`'s C-09 entry for the full per-PR record.


## Appendix — index DDL beyond plain `CreateTable` under SimCluster, C-10 closed (ADR 0061 rung J, PRs 1-7, 2026-09-09)

Folds the rung's own five PR-by-PR accounts (previously five separate
appendices) into one coherent record now that the rung is closed — the
mechanism facts and the final residual state, not a chronological replay
of every intermediate revert. See ADR 0061's "Rung J" amendments (PR 2
through "Rung J closed") for the full PR-by-PR narrative, including the
two documented sequenced-analogue substitutions in PR 3 and the fixture
gap PR 4 found and fixed.

**Goal.** Make `UpdateTable`'s GSI add/drop half — previously provable only
over `ProdEnv`'s real wire via nine `tests/*.rs` files/33 tests — deterministically
fault-injectable and seed-replayable under `SimCluster`/`SimEnv`.
`dispatch_table_op`'s `UpdateTable` arm rejected any call carrying an index
change outright (`unsupported_by_generic_dispatch`); this was blocker (d),
named by both C-08's and C-09's own close-outs, the largest of the five
groups Rung H's close-out left unowned and the only one of those five with
a rung against it.

**Mechanism, as it stands after the rung.**

- `dynamo.rs`'s `create_index`/`drop_index`/`set_index_status`/
  `drop_table_index` widened to `<E: Env, R: RelayClient>` (`tokio::time::
  Instant::now()`/`sleep` → `ctx.env.now()`/`ctx.env.sleep(..)`) — every
  `ClientCtx` method they call (`propose_schema`/`drop_table_tablets`/
  `clear_backfill_cursor_for_table`) was already generic, so this was pure
  signature/clock-call surgery mirroring `update_table_throughput`'s own
  already-landed conversion, no new capability (PR 2). `dispatch_table_op`'s
  `UpdateTable` arm gained a fourth sub-arm, `(None, Some(update), None)`,
  mirroring its stream/throughput siblings exactly: `wire::IndexUpdate::
  Create` → `create_index`, `Delete` → `drop_index`, then the same
  re-describe-on-success every sibling arm already does. `update_table`/
  `run_operation`/`execute_routed` stayed byte-identical throughout — verified
  by `git diff` and by the untrimmed real-socket suites (20 tests across six
  files) staying identical before conversion.
- `index_drain::drain_tablet`/`reconcile_partition`/`gsi_caught_up` (the GSI
  **drain** side) were already `<E, R>`/`<E, R>`/`<E>`-generic since D3 PR
  3b, unchanged by this rung. `animus_node::index_backfill::
  index_backfill_loop` (the **control-plane-leader-only completion
  aggregator** — flips a fully-reported index from `Creating` to `Active`,
  distinct from the per-tablet seeder below) was already fully generic
  (rung C2) and its host trait (`ControlLeaderHost`) already implemented
  generically for `ClientCtx` — only `crates/animusd/src/index_backfill.rs`'s
  18-line thin wrapper was concrete, the smallest lift in the whole rung
  (PR 2).
- `index_drain::backfill_seed_tick`/`advance_backfill_cursor`/
  `seed_change_log_record` (the per-tablet **backfill seeder**, populating
  `Metadata::index_backfill` by scanning a led tablet's own base rows —
  a distinct loop from the completion aggregator, called only from
  `index_drain::change_consumer_loop`, which `SimCluster` never spawns)
  widened to the `Env` seam the same way (`&CpGroup` → `&CpGroup<E>` via
  `group.env()`, `seal_now`'s own established pattern) (PR 2). **A fourth
  recurrence of the generic-signature-does-not-imply-seam-clean-body
  lesson**: `clear_backfill_cursor<E: Env>` (used by `drop_index`'s cascade)
  already carried a generic signature but its commit-wait loop still called
  bare `tokio::time::Instant::now()`/`tokio::time::sleep`, found by the
  first sim smoke run and fixed with the identical `group.env()` conversion
  — see `docs/engineering-lessons.md`'s matching entry (this crate's fourth
  recurrence of that lesson).
- **`SimCluster::new`/`::restart` spawn `index_backfill::index_backfill_loop`
  unconditionally on every node** (PR 2), mirroring the backup/segment/TTL
  janitors' own always-on spawns — its own leader gate
  (`ControlLeaderHost::control_leader`) already makes a non-leader's tick a
  cheap no-op, so no opt-in gate is warranted. **A real fixture gap found by
  a real gate run, not by inspection** (PR 4): `SimCluster::restart`
  respawned `heartbeat_loop`/`backup_janitor_loop`/`segment_janitor_loop`/
  `ttl_reaper_loop`/(conditionally) `auto_split_loop` — every perpetual
  background task `Simulator::stop` drops for the restarted node — but not
  `index_backfill_loop`, spawned unconditionally since PR 2. Fixed by
  mirroring the `ttl_reaper_loop` respawn immediately above it; a fixture
  `restart` that respawns only *some* of a process's always-on loops
  silently weakens every crash scenario depending on the missing one (see
  Mechanism lessons below).
- **`SimCluster::drive_backfill_seed(node, table)`** (PR 2, new, mirroring
  `drain_gsi`'s exact shape) drives one `index_drain::backfill_seed_tick`
  per `Creating` GSI (never `Active`) over every tablet `node` both hosts
  and leads. A call seeds up to `BACKFILL_SEED_BATCH` (256) newly discovered
  partitions per `(tablet, index)` pair and, only once the sweep reaches the
  tablet's current range end, reports via `MetaCommand::MarkIndexBackfilled`
  — **a populated table with more partitions than that needs several
  calls**, never one call assumed to finish everything; a scenario asserting
  full backfill completion loops `drive_backfill_seed` (plus `drain_gsi` and
  a `DescribeTable`/console poll) to exhaustion, the same "several ticks, not
  one" contract the real per-node loop has in production.
- **The console's `add_gsi`/`drop_gsi` needed zero change.**
  `GenericConsoleBackend::add_gsi`/`drop_gsi` were already generic since
  C-08 PR 2, already routing through `execute_routed_as_generic` into
  `dispatch_table_op` — previously dead-ending in
  `unsupported_by_generic_dispatch`, they now fall through to PR 2's own
  index-change sub-arm and the real `create_index`/`drop_index` with **no
  `lib.rs`/`console.rs`/`dynamo.rs` change at all** (PR 6).

**New modules and mapping.**

- `sim_cluster_index_ddl.rs` (PR 2): 2 scenarios — `UpdateTable` adding a
  GSI to a populated table returns it `CREATING`/`Backfilling: true`,
  rejects a `Query` against it while backfilling, and converges to `ACTIVE`
  via `drive_backfill_seed` + `drain_gsi` (a bounded loop of further
  `DescribeTable` calls, never one call assumed to finish) with the
  expected rows queryable; deleting that GSI leaves it absent from
  `DescribeTable` and rejects a `Query` against the now-gone name.
  `converge_gsi_active`, this module's own bounded-poll helper, is the
  shape every later module's own `converge_gsi_active`-family helper
  duplicates locally (this crate's per-file-fixture convention, since
  superseded for identical helpers by `sim_support`).
- `sim_cluster_dynamo_update_table_index.rs` (PR 3): converts `tests/
  update_table_create_index.rs` (4), `tests/update_table_drop_index.rs`
  (4), and `tests/dynamo_gsi_drain.rs` (1) — 9 tests, 18 `#[test]` fns
  (pinned seed + `_over_seeds` per scenario), all three real-socket files
  deleted whole. No `dynamo.rs`/`index_drain.rs`/`sim_cluster.rs` change —
  driver-plus-assertions only, using primitives PR 2 already supplied.
  Client-side validation rejections, the `MAX_GSI_PER_TABLE` cap, a
  non-leader-issued `UpdateTable` converging on every node, a
  populated-table drop's catalog + physical reclaim, a drop racing an
  in-flight backfill, a create-drop-recreate cycle proving the backfill
  cursor is genuinely cleared, and the GSI drain itself all convert.
  **Three documented substitutions** (the module's own top-of-file doc
  has the full account): `in_flight_backfill_is_cancelled_by_a_concurrent_
  drop` issues the drop immediately after exactly one partial `drive_
  backfill_seed` tick (300 rows, past the seeder's per-tick cap, so the
  index is provably still `Creating`) rather than racing a live
  `tokio::join!`; `a_crash_and_retry_mid_cascade_still_converges` spawns
  the `Delete` by hand, drives the simulator a few milliseconds, then
  interrupts with `SimCluster::restart` — on a 3-node cluster rather than
  the original's 1-node, since `restart` rebuilds the restarted node's own
  control-plane log from scratch and relies on peer catch-up (a lone node
  has no peer to catch up from); `drop_of_an_active_index_on_a_populated_
  table_reclaims_everything` substitutes a stronger `Metadata`/
  `hosted_tablets`-absence-plus-empty-engine converged-or-timeout poll for
  the original's real-WAL-file-absence check (`MemoryEngine` has no file).
- `sim_cluster_backfill_seeder.rs` (PR 4): converts 4 of `tests/
  backfill_seeder.rs`'s 5 scenarios (ADR 0045 §2) — materializing every
  pre-existing row then flipping `Active`; live writes during backfill
  converging to the correct final GSI (issued *sequenced*, not raced — no
  automatic background sweep to race against in this fixture, proving the
  load-bearing property, not the literal concurrency); two indexes
  creating simultaneously converging independently; a crash-and-restart
  mid-backfill (300 rows exceeding `BACKFILL_SEED_BATCH`, resuming from the
  durable `KIND_CURSOR` row) — each with an `_over_seeds` sibling.
  `split_during_backfill_converges_with_correct_final_gsi` stayed `ProdEnv`,
  exercising the rung opener's own explicit license (see the residue table
  below).
- `sim_cluster_stream_backfill_seed_filter.rs` (PR 5): converts `tests/
  stream_backfill_seed_filter.rs`'s two tests 1:1 (open-tail serve path,
  sealed-shard path), file deleted whole, no residual. No new `SimCluster`
  mechanism needed — built entirely from `drive_backfill_seed` (PR 2) and
  C-07 PR 2's `drive_stream_seal` together. The original's `no_seal_knobs`/
  `tiny_seal_knobs` pair has no sim analogue and needs none (this fixture
  never spawns the periodic seal arm those knobs tune); the original's
  60s real-time convergence loops simplified to direct assertions off one
  deterministic call, since every write is already committed before the
  single seal/lineage-walk call that follows it.
- `sim_cluster_console_table_config.rs` (PR 6): converts the 3 GSI-related
  `console_table_config.rs` scenarios (`add_gsi_rejects_an_unknown_
  attribute_type`, `add_gsi_records_a_declared_attribute_type`,
  `add_and_drop_gsi_round_trip`) as (6)/(7)/(8), each pinned-seed plus
  `_over_seeds` (6 new `#[test]` fns). The first is pure client-side
  validation (never reaches dispatch); the second needs no convergence
  loop; only the third round-trips a populated table's GSI through
  `CREATING` → `ACTIVE`, gaining its own `converge_gsi_active_via_console`
  helper (mirrors `sim_cluster_index_ddl.rs`'s shape, polling the console's
  own `GET /console/api/tables/{name}` rather than `DescribeTable`). No
  `lib.rs`/`console.rs`/`dynamo.rs`/`sim_cluster.rs` change needed — pure
  test authorship on top of PR 2's own product change.

**The final `ProdEnv` residue, in full** (from the rung's own nine-file/
33-test scope; `schema_ddl_relay.rs`'s 7 tests are a separate, deliberately
unclaimed piece of work never in this scope — a real-thread bring-up
proving the aggregator loop directly via `ClientRequest::ProposeSchema`,
not through the DynamoDB wire):

| File | Kept tests | Reason |
|---|---|---|
| `dynamo_index_scan.rs` | 5 (all) | Frozen behind open flake issue #418, untouched throughout (#418 closed 2026-09-16: its mechanism was already fixed under #559, `await_gsi_scan_everywhere`) |
| `index_backfill.rs` | 3 (all) | Frozen behind open flake issue #592, untouched throughout |
| `dynamo_index_writes.rs` | 6 (all) | Frozen behind open flake issue #610, untouched throughout |
| `backfill_seeder.rs` | `split_during_backfill_converges_with_correct_final_gsi` | `SimCluster` spawns no `index_drain::change_consumer_loop`; proving it needs hand-interleaving three separately-timed on-demand primitives with no offline way to verify the aggregator can't race the cutover or that the post-cutover resweep converges — explicitly licensed by the rung's own opener |
| `console_table_config.rs` | `table_detail_shows_pitr_status_and_backups` | `UpdateContinuousBackups` has no generic-dispatch arm and the test needs the real wall-clock-timed `pitr_snapshot_loop` — a separate, pre-existing PITR residual never in this rung's own scope |

16 tests total — one more than the opener's own 15-test prediction, a
stated, pre-licensed deviation (`backfill_seeder.rs`'s own per-file table
already flagged this outcome as possible), not a new blocker. 18 tests
converted across PRs 3-6.

**Test-count trajectory** (`cargo test -p animusd --lib sim_cluster --
--test-threads=2`, whole tier): 428 (C-09 baseline) → 432 (PR 2, +4) → 450
(PR 3, +18) → 458 (PR 4, +8) → 462 (PR 5, +4) → **468 passed, 0 failed, 2
ignored** (PR 6, +6). No leak trajectory across any PR (peak RSS ~958 MB
→ ~970 MB, `/usr/bin/time -v`, consistent with every prior rung's own
envelope). `Cargo.lock` unchanged throughout the rung.

**No product bug found** beyond the two fixed in place (the `clear_
backfill_cursor` clock-body finding, PR 2; the `SimCluster::restart`
missing-respawn finding, PR 4) — both narrow, generalizable fixture/seam
findings, not product defects reachable in production. See ADR 0061's
"Rung J closed" amendment for the cross-cutting mechanism lessons this
rung's own findings generalize into.

See ADR 0061's "Rung J" amendments (PR 2 through "Rung J closed") and
`docs/roadmap.md`'s C-10 entry for the full per-PR record.

## Appendix — throttle-metric counters under SimCluster, C-11 closed (ADR 0061 rung K, PRs 1-4, 2026-09-09)

Folds the rung's own two PR-by-PR accounts (previously two separate
appendices) into one coherent record now that the rung is closed — the
mechanism facts and the final residual state, not a chronological replay.
See ADR 0061's "Rung K (post-C-10)" opener amendment through "Rung K
closed" for the full PR-by-PR narrative, including the exact line-number
corrections PR 1's own grep made against its plan draft.

**Goal.** Make `ThrottledWrites`/`ThrottledReads` (ADR 0065's own
throttling mechanism's observability surface) — previously provable only
over `ProdEnv`'s real wire via one file/6 tests — deterministically
fault-injectable and seed-replayable under `SimCluster`/`SimEnv`. This was
the smallest of the four groups Rung J's own close-out left unowned, and
the group's own documented blocker (the claim that `SimCluster`'s nodes
carry no metrics sink) turned out stale on inspection.

**Mechanism, as it stands after the rung.**

- **Zero production signature changes — this rung's own distinguishing
  property.** Every call site `ThrottledWrites`/`ThrottledReads` pass
  through was already `<E: Env>`/`<E: Env, R: RelayClient>` generic before
  this rung began: `dynamo::kind_write_item_at_leader` (`dynamo.rs:9069`),
  `write_path.rs`'s ADR 0049 fast marker arm (`:327`),
  `txn_coordinator.rs`'s per-action check (`:134`) on the write side; the
  read-path precharge site (`read_path.rs:99`, inside `ClientCtx::
  throttle_precharge_read`); and `dynamo::dispatch_item_op`, which already
  routed `BatchWriteItem`/`BatchGetItem`/`TransactWriteItems` (the last via
  `run_transact`, generic since C-06 PR 2) through the identical generic
  core production uses. This rung was pure test-fixture authorship
  throughout — no `dynamo.rs`/`lib.rs`/`admin.rs` production code touched
  by any PR.
- **The counters *do* increment under `SimCluster`, and have since rung
  D2 PR 1** — `SimCluster::new`/`::restart` build every node with a real
  `DataRole` (`data: Some(DataRole { raftkv_metrics: node_metrics[i].
  clone(), .. })`, `sim_cluster.rs:1460`) and a `ThrottleTracker`
  (`:1504`), so the metric-recording sites' `ctx.data()`/
  `self.data.as_ref()` accesses have resolved to a real sink for three
  rungs. `SimCluster::set_throttle_defaults`/`::set_throttle_defaults_all`
  (`:2121`/`:2134`) and `SimCluster::admin` (`:933`) already existed and
  already drove `GET /admin/metrics`; `metrics_view<E, R>` (`admin.rs:
  1982`) is generic, dispatched from `animus-node/src/admin.rs:52`. The
  counters simply had no `SimCluster` scenario that ever issued a real
  refusal against them until this rung wrote one.
- **The stale claim had three copies; this rung corrected all three.**
  `sim_cluster_throttle.rs`'s and `sim_cluster_dynamo_update_table.rs`'s
  own module docs both asserted the counters "never increment under
  `SimCluster`" because nodes carried `data: None` — corrected in PR 1
  (the opener), once PR 2's own scenario had proven the claim false. A
  third copy of the identical claim, `sim_cluster.rs:1427`'s own
  `AdminInfo` comment ("No `DataRole` on any node in this fixture (`data:
  None` below)"), survived two more PRs because `sim_cluster.rs` sat
  outside PRs 1-3's own allowed-edits list — corrected in PR 4 (this
  close-out), comment-only, no code change.

**New modules and mapping.**

- `sim_cluster_dynamo_throttle.rs` (PR 2, `#[cfg(test)] mod`, registered
  in `lib.rs` beside `sim_cluster_throttle`): converts four of `tests/
  dynamo_throttling.rs`'s six scenarios, same names, each with a
  pinned-seed test plus its `_over_seeds` sibling (8 `#[test]` fns):
  `batch_write_item_sheds_throttled_rows_into_unprocessed_items`,
  `batch_get_item_sheds_throttled_keys_into_unprocessed_keys`,
  `transact_write_items_cancels_with_throttling_error`,
  `a_forwarded_write_is_throttled_on_the_leader`. Every scenario mirrors
  its original's request shapes, table schema, and assertions verbatim
  (`UnprocessedItems`/`UnprocessedKeys` array contents,
  `TransactionCanceledException`'s `ThrottlingError` cancellation reason,
  `ProvisionedThroughputExceededException`'s full `__type` string).
  `batch_write_item_sheds_throttled_rows_into_unprocessed_items` keeps the
  original's **streamed**-table requirement (a plain marker table's
  `BatchWriteItem` commits one `KindBatch` entry per tablet, so only a
  streamed table's per-item evaluate-at-leader funnel gives genuinely
  partial shedding to observe). **One deliberate behavioral difference**:
  `a_forwarded_write_is_throttled_on_the_leader` issues every write from
  ONE fixed non-leader node (via `SimCluster::leader_index_of`) rather
  than the original's round-robin across all three dynamo listeners — a
  more direct proof of the same claim, that the leader's own bucket is
  what refuses regardless of which node the client dialed. `tests/
  dynamo_throttling.rs` stayed byte-identical and untrimmed after this PR
  (the D3 discipline — prove the untrimmed baseline green before removing
  anything).
- `sim_cluster_admin.rs` scenario (9) (PR 3): adds `admin_metrics_
  reports_nonzero_throttled_counters` (pinned-seed plus `_over_seeds`,
  seed prefix `0xC085_0009`/`0xC085_0900`) — the fifth and final
  conversion, the one scenario PR 2 deliberately left unconverted since it
  asserts the counter directly rather than proving the sink is merely
  live. A single-node `SimCluster` (mirroring the original's own
  `bring_up(1, ..)`): `CreateTable`, a seed `PutItem`,
  `SimCluster::set_throttle_defaults_all(Some(1), Some(1))`, a bounded
  (20-iteration) `PutItem` loop draining the write bucket and a bounded
  (40-iteration) `GetItem` loop draining the read bucket, then `GET
  /admin/metrics` on the table's own tablet leader — asserting
  `counters.throttled_writes > 0`, `counters.throttled_reads > 0`, and a
  nonempty per-tablet `throttle` array, verbatim the original's own three
  assertions. Single-node, not three, matching the original's own
  `bring_up(1, ..)` shape (with exactly one node there is exactly one
  candidate bucket to refuse) rather than reaching for the multi-node
  shape PR 2's forwarded-write scenario needed. Adds two small local
  helpers (`big_value`/`put_body`) mirroring `dynamo_throttling.rs`'s/
  `sim_cluster_dynamo_throttle.rs`'s own identically-named copies rather
  than reaching into either sibling module's `pub(crate)` surface — this
  crate's per-file-fixture convention (identical helpers now live in
  `sim_support`; `big_value` and the differing variants stay local).

**`tests/dynamo_throttling.rs` trimmed in PR 3** to its one remaining
residual — removing the five converted tests and the helpers only they
used (the plain single-node `bring_up`, the raw HTTP/1.0 `admin` client,
`set_throttle_defaults_everywhere`, `create_streamed_table`, `error_type`,
and the now-unused `use serde_json::Value;`). `create_table`,
`create_table_with_throughput`, `big_value`, `put_body`, `dynamo`, and
`await_bootstrap` all stayed — the remaining test uses every one of them.

**The final `ProdEnv` residue, in full:**

| File | Kept tests | Reason |
|---|---|---|
| `dynamo_throttling.rs` | `cluster_wide_throttle_default_is_overridden_by_a_tables_own_throughput` | Targets `run_node_with_cluster_settings`'s **config-parse** path (a node-bring-up/process-boundary shape — `ClusterSettings` read at construction time), not a throttle-bucket check the generic dispatch core reaches; `SimCluster::new` builds every node in-process from its own fixed constructor, never from a `ClusterConfig` a real `animusd` binary would parse, so there is no `SimCluster` analog |

One test — a permanent residual, not a gap, matching PR 1's own
disposition table exactly.

**Test-count trajectory** (`cargo test -p animusd --lib sim_cluster --
--test-threads=2`, whole tier): 468 (C-10 baseline) → 476 (PR 2, +8) →
**478 passed, 0 failed, 2 ignored** (PR 3, +2). No leak trajectory across
either PR (peak RSS ~983 MB → ~950 MB, `/usr/bin/time -v`, consistent with
every prior rung's own envelope). `Cargo.lock` unchanged throughout.

**No product bug found** — every PR's own gate run (PR 2/PR 3 authored
with no `cargo` access, per this crate's own engineering-lessons entry on
verifying `SimCluster` fixture code by reading the production dispatch
path directly; gated in the main tree after rebase) required no fixes
against either module as authored. See ADR 0061's "Rung K closed"
amendment for the cross-cutting mechanism lessons this rung's own
findings generalize into.

See ADR 0061's "Rung K" amendments (opener through "Rung K closed") and
`docs/roadmap.md`'s C-11 entry for the full per-PR record.

## Appendix — control/data role split under SimCluster, C-12 closed (ADR 0061 rung L, PRs 1-5 (plus 4a-4e), 2026-09-09)

Folds this rung's five conversion-PR appendices (previously separate,
PR 4a-4e) into one coherent record now that the rung is closed — the
constructor shapes, what each role runs, and the retry-helper discipline
that generalize past this rung, not a chronological PR-by-PR replay. See
ADR 0061's "Rung L (post-C-11)" opener amendment through "Rung L closed"
for the full per-PR narrative, gate figures, and — the rung's own
distinguishing finding — the assess-and-close record on `control_
membership_admin.rs`'s 12 tests, planned for conversion in the opener but
not delivered until this PR (PR 4e), the rung's final conversion PR.

**New modules and what each converts.** `sim_cluster_control_data_
split.rs` (PR 4a): `control_only.rs`/`data_only.rs`/`cluster_split.rs`'s
11 real-socket tests → 11 scenarios/22 tests; `cluster_split.rs` deleted
whole (zero residual once converted), the other two trimmed to one
bring-up smoke apiece. `sim_cluster_split_cluster.rs` (PR 4b, kept
**separate** from PR 4a's module — folding them grew that file past this
rung's own ~1800-line-per-module guidance, confirmed empirically and
reverted): 6 of `split_cluster.rs`'s 8 tests → 6 scenarios/12 tests, file
trimmed to its two class-B residuals, never deleted. `sim_cluster_
console.rs`/`sim_cluster_dashboard.rs` (PR 4c, extending the existing
modules rather than a new file): the four role-named tests in `console_
endpoint.rs`/`dashboard_endpoint.rs` → 7 new tests (one conversion is
`#[should_panic]`, so carries no `_over_seeds` sibling). `sim_cluster_
stream_janitor.rs` (PR 4d, extending the existing module): `stream_
janitor.rs`'s one role-named test → 2 tests. `sim_cluster_control_
membership_admin.rs` (PR 4e, new module): `control_membership_admin.rs`'s
11 of 12 tests → 11 scenarios/22 tests, file trimmed to its one permanent
`merge_peer` residual.

**Two new `SimCluster` accessors, both reference primitives for future
scenarios**: `control_voters(node) -> Option<BTreeSet<NodeId>>` (PR 4a,
wraps `self.shared.ctx(node).control.config()` — always `Some` for a
control-bearing node, `None` for a `NodeRole::Data` node's `Remote`
handle until at least one `Status`/`WatchMetadata` round trip has
landed) and `control_leader_index_excluding(exclude: u64) -> u64` (PR
4b, a `control_leader_index` sibling that skips a crashed former
leader's own index while polling for the new one). PR 4e needed no new
accessor: every route `control_membership_admin.rs` drives
(`control_members_view`, `action_add_control_member`,
`action_remove_control_member`, `config_view`, `action_add_member`) was
already a trait method on both the concrete and generic `AdminHost`
impls.

**The stale-self-belief gotcha generalizes past the CP-data tablet
leader it was first found for (PR 4b).** A crashed control node is
**muted, not stopped** (`SimCluster::crash`'s own doc) — nothing ever
delivers it a higher-term vote telling it to step down from a term it
already won, so its own `RaftCore::is_leader()` keeps answering `true`
forever. A plain, unfiltered `control_leader_index()` call right after
crashing the leader can therefore keep returning that same crashed
node's own index, never noticing the survivors' real election — the
identical gotcha `sim_cluster_auto_split.rs`'s own module doc already
documents for a tablet leader's `leader_index_of`, now proven to apply
to the control plane too. `control_leader_index_excluding` is the fix;
check every leader-index accessor a fault scenario calls after a crash,
not just the one the first bug report names.

**Retry-helper discipline for a converted scenario chaining a fault
directly into a write/DDL call (PR 4b, reused unmodified by PR 4e's own
leader-self-removal transfer-then-retry scenario)** — three post-fault
races found and fixed, none a product bug; the mechanism each scenario
exercises is correct, what needed fixing was giving the fixture-side
scenario the same retry discipline a real client or production caller
already has, since a converted scenario's own single-shot call has no
real-network timing buffer to hide behind:

- **DDL issued immediately after a control-plane recovery** can lose the
  race against `await_table_serveable`'s own bounded serving-wait even
  though the schema and tablet DO commit. `create_table_after_recovery`
  tolerates exactly this one failure shape (a `500` naming "did not
  become serveable", or an outright `ResourceInUseException` if a retry
  raced an earlier attempt's own already-committed schema) and retries
  once.
- **A write issued immediately after a simultaneous control+data fault**
  can need more than one relay attempt to route around the dual
  disruption. `put_retry` retries `SimCluster::put` on any error,
  bounded, advancing virtual time between attempts.
- **A write issued into a tablet's own crossover window** can hit the
  ADR 0050 split-cutover-freeze transient (`"; retry"`-suffixed) the
  instant the fork happens, since this fixture never runs the periodic
  cutover driver as a background loop. `put_raw_retry` retries
  `SimCluster::put_raw` while asserting the transient's own substring
  and driving `SimCluster::drive_inplace_split_cutover` on every
  relevant node id each attempt — mirroring `sim_cluster_auto_split.rs`'s
  own `put_item_retry` idiom exactly.

**A real finding, confirmed by running the scenario, not by inspection
(PR 4c).** A console item mutation dispatched against a control-only
node's own `ClientCtx` genuinely panics, inside `dynamo::fast_marker_
write`'s unconditional `ctx.data().request_rates.observe(..)` read on
the ISSUING node, before any routing decision — stronger than the
"forwards cleanly" shape PR 4a's own `mixed_cluster_put_via_control_
node_forwards_to_data_node` precedent suggested for the plain client
protocol. Not a product bug — the exact mechanism `Node::console_addr()`'s
own panic keeps structurally unreachable in production (a control-only
node never binds the console listener at all). Proven by `sim_cluster_
console.rs::console_item_write_from_a_control_only_node_panics`
(`#[should_panic]`, no `_over_seeds` sibling — a seed-looping variant
would only ever exercise its first seed).

**Two scenario-authoring bugs found and fixed (PR 4a), both fixture
mistakes, not product bugs**: a bare 3-control-only cluster can never
provision a wire `CreateTable` at all (no data-capable member,
`await_table_serveable` spins forever) — fixed by widening to
`[Control, Control, Control, Data]`; a crash+put scenario omitted the
`create_table` call `SimCluster::put`'s non-auto-provisioning
`cp_kind_write_raw` needs (unlike production's auto-provisioning
plain-protocol `Put`, via `marker_batch_write_raw`) — fixed by adding it
ahead of the crash.

**One real, previously-latent production bug found and fixed by PR 4e's
own required gate — this crate's fifth recorded recurrence of the
identical lesson** (generic signature ≠ seam-clean body: `index_drain::
seal_now`, C-07 PR 2; `admin_transfer_control_leadership`, C-08 PR 6; a
third named in that PR 6 appendix; a fourth this same PR 4e's own doc
comment names inline): `ClientCtx::admin_remove_control_member`
(`lib.rs`) already carried a fully generic `<E: Env, R: RelayClient>`
signature, but its own leader-self-removal transfer-wait loop still
called `tokio::time::Instant::now()`/`tokio::time::sleep(SCHEMA_POLL_
INTERVAL)` directly instead of `self.env.now()`/`self.env.sleep(..)`.
`SimEnv` has no real Tokio reactor, so the very first poll of that loop
that doesn't resolve on its first pass panicked ("there is no reactor
running") — found immediately by PR 4e's own `remove_control_voter_
refusals_transfer_and_quorum_warnings` scenario, its first real exercise
of the self-removal transfer arm under `SimCluster`. Fixed with the same
`self.env.now().saturating_add(..)`/`self.env.now() >= deadline`/
`self.env.sleep(..)` conversion every prior recurrence used — production
behavior under `ProdEnv` is unchanged (same timeout/retry semantics,
just reading the clock through the seam); re-verified by re-running
`admin_endpoint.rs`, `decommission.rs`, `control_membership_split.rs`,
and `heartbeat_live_destinations.rs` (every other real-socket caller of
this method or its own `/admin/control/member/remove` route), all green.

**A previously-mislabelled residual, corrected by PR 4e's own
re-classification, not taken on the opener's word.** `control_
membership_admin.rs`'s 12th test (`admin_config_reports_the_internal_
addr_the_cli_resolves_control_add_through`) was carried forward by the
opener and by this close-out's own first draft as a permanent `--config`
bring-up residual. Reading the test's own current body first (per this
rung's own distinguishing lesson, below) overturned that label: it never
parses a config file at all — `bring_up_combined` builds its
`ClusterConfig` in-process, no file on disk — and only asserts a `GET
/admin/config` JSON-shape fact `SimCluster::admin` already reaches, so it
converts too, along with 10 of the file's other 11 tests. The one test
that stays real-socket for good, `runtime_added_voter_survives_
leadership_change_to_a_different_original_voter`, proves `ProdEnv::
merge_peer`'s own known scope limit (a runtime-added voter's dial
address is only ever merged into whichever node happened to be leader at
add time, until the replicated `NodeAddrs.control` field +
`control_peer_sync_loop` catch every other voter up) — structurally
invisible under `SimEnv`, whose `Env::merge_peer` is a documented no-op
that `SimCluster` never overrides, and whose route table is fully seeded
at construction so every node already knows how to dial every other one
regardless of which node added it or when. `grow_control_group_
converges_everywhere` converts as a weakened substitute (remove-then-
re-add an existing control-bearing node, since `SimCluster::grow`
supports data-only growth only) — the ADD mechanism itself is exercised
identically either way; only the fresh-process growth-node bring-up
specifics go unreproduced, and those are inherently `ProdEnv`/
real-socket concerns.

**Final real-socket disposition, all 8 files this rung's own plan
named** (see ADR 0061's "Rung L closed" amendment for the full
before/after table and the class-B one-line reasons quoted from each
kept test's own doc comment):

| File | Before | After | Disposition |
|---|---|---|---|
| `control_only.rs` | 3 | 1 | 2 converted, 1 real bring-up smoke kept |
| `data_only.rs` | 5 | 1 | 4 converted, 1 `control_storage` availability contract kept |
| `cluster_split.rs` | 3 | 0 | deleted whole, zero residual |
| `split_cluster.rs` | 8 | 2 | 6 converted, 2 real-disk/config-boundary residuals kept |
| `console_endpoint.rs` | 3 | 3 | 2 gained sim siblings but stay whole (mixed — real listener/HTTP-framing half); 1 unrelated C-08 original untouched |
| `dashboard_endpoint.rs` | 4 | 3 | 1 converted whole; 1 gained a sim sibling but stays whole (mixed); 2 unrelated residuals untouched |
| `stream_janitor.rs` | 2 | 1 | 1 converted; 1 unrelated C-07 residual untouched |
| `control_membership_admin.rs` | 12 | 1 | 11 converted (PR 4e); 1 permanent `ProdEnv::merge_peer` regression kept |

**Test-count trajectory** (`cargo test -p animusd --lib -- sim_cluster
--test-threads=2`, whole tier, each figure a landed PR's own attested
gate run except the PR 2+3 combined step, which neither PR's own commit
recorded — no `cargo` access at the time; first re-confirmed by PR 4a's
own baseline check): 478 (C-11 close) → 500 (PR 2+3, +22) → 522 (PR 4a,
+22) → 534 (PR 4b, +12) → 541 (PR 4c, +7) → 543 (PR 4d, +2) → **565
passed, 0 failed, 2 ignored (567 total)** (PR 4e, +22). Two full,
unfiltered `cargo test -p animusd --lib` runs (PR 4a, PR 4b) confirmed
zero regressions crate-wide: 700 passed/0 failed/3 ignored; 712
passed/0 failed/3 ignored. PR 4e's own gate re-confirmed the 567 total
via `cargo test -p animusd --lib -- --list sim_cluster` against four
module-filter-grouped runs covering every `sim_cluster_*` module at
least once, zero failures.

**The rung's own distinguishing lesson (this close-out's own correction,
2026-09-09): a rung's own opener plan and a residual's inherited "why it
stays `ProdEnv`" reason are both predictions/citations, not evidence.**
This close-out's first draft repeated both uncritically for `control_
membership_admin.rs` — "11 of 12 convert" never attempted by any landed
PR, and the 12th test's `--config`-bring-up label never re-read against
its own current body — until PR 4e (requested as a direct follow-up
after this close-out's own re-grep caught the gap) did the actual
conversion and, in the process, corrected the 12th test's label too. A
close-out must re-grep every named file against the landed PRs' actual
diffs and re-read each kept test's own current body before citing either
as fact; see `docs/engineering-lessons.md`'s C-12 close-out entry for the
generalized form (the same failure shape ADR 0061 rung K found for a
fixture-capability claim).

See `docs/adr/0061-testability-node-crate-simulator.md`'s "Rung L
closed" amendment and `docs/roadmap.md`'s C-12 entry for the closing
record; this appendix is the crate-local pointer.

## Appendix — `SIM_FALLBACK_TICK`: one shared cadence for every `SimCluster` fallback tick, and the wire corpus's per-scenario cost pinned (ADR 0061 rung I C-09 PR 3's follow-on, closing issue #772, 2026-09-09)

Closes a red nightly: `corpus-deep`'s `dynamo_wire` step (`ANIMUS_DYNAMO_
WIRE_SEEDS=25 cargo test -p animusd --lib sim_cluster_dynamo_corpus --
--nocapture`) hit its 30-minute CI timeout at scenario 181/200, steady
progress, no hang. Root cause: five separate rungs, landed over five
weeks, each added one more always-on per-node background loop to
`SimCluster::new`/`restart` — the tablet-host reconciler's own missed-
`metadata_watch`-wake fallback (D4 PR 1, alongside the real `heartbeat_
loop` spawn), and the backup/segment/TTL/index-backfill janitors (D4 PR
5, C-07 PR 5, C-09, C-10 respectively) — each independently hardcoded to
a 200ms tick, each validated only against this crate's own depth-1 `sim_
cluster` lib tier, never against the 25-seed nightly depth.

**The fix**: `sim_cluster.rs` gains one shared constant,
`SIM_FALLBACK_TICK` (1000ms) — "the cadence of every `SimCluster`-only
periodic fallback tick; must comfortably clear `OP_BUDGET` (12s virtual)
several times per op, and its cost is measured against `ANIMUS_DYNAMO_
WIRE_SEEDS=25`, not the depth-1 tier" (the constant's own doc, verbatim).
`RECONCILER_FALLBACK`/`SIM_TTL_SWEEP_INTERVAL` become aliases of it
(kept as named constants, not deleted, so every existing doc reference
and rustdoc link stays valid) at their one already-existing spawn/sleep
site each. The backup janitor (`animus_node::backup_janitor::backup_
janitor_loop`), the segment janitor (`segment_janitor.rs`, which never
moved to `animus-node` — see that crate's own rung C2 entry), and the
index-backfill wrapper (`index_backfill.rs`) each gained an explicit
`interval: Duration` parameter — mirroring `ttl_reaper_loop`'s own
pre-existing shape exactly — since none of them previously had any way
to override their own hardcoded tick at all. Used at every always-on
spawn site in `SimCluster::new`, `restart`, and `grow` (the last only for
the one loop `grow` actually spawns, `backup_janitor_loop` — `grow`
never spawned the segment/TTL/index-backfill janitors in the first
place, a pre-existing, unrelated gap this fix does not touch).

**Every real production spawn site keeps its own unchanged constant,
verified by grep and by test, not just by inspection**: `lib.rs`'s
`spawn_common_tail` (two call sites each for `ttl_reaper_loop`/`segment_
janitor_loop`/`backup_janitor_loop`/`index_backfill_loop`) now passes
`ttl_reaper::DEFAULT_TTL_SWEEP_INTERVAL` (unchanged, already explicit),
`segment_janitor::SEGMENT_JANITOR_INTERVAL`, `backup_janitor::
BACKUP_JANITOR_INTERVAL`, and `index_backfill::INDEX_BACKFILL_LOOP_
INTERVAL` (a new `Duration`-typed re-export/const, converted once here
rather than at each call site, since the underlying `animus_node::
index_backfill::index_backfill_loop` still takes a plain `interval_ms:
u64`) explicitly — each is the exact same value the loop used to
hardcode internally, so production cadence is byte-identical. `cargo
test -p animus-node` (139 passed — 134 lib + 3 + 2 integration,
unchanged) and the real-socket `cargo test -p animusd --test index_
backfill --test dynamo_ttl` (4 passed) both confirm this; no `tests/
backup_janitor.rs`/`segment_janitor.rs` real-socket binary exists (their
own regression coverage lives in `animus_node::backup_janitor::tests`
and this crate's own `sim_cluster_backup_janitor.rs`/`sim_cluster_
stream_janitor.rs`, both part of the 480-test `sim_cluster` tier below).
`heartbeat_loop` (`animus_control::node`) was deliberately **not**
touched — its `HEARTBEAT_INTERVAL` (100ms) is a real, shared production/
fixture constant with no per-loop override mechanism at all, not a
`SimCluster`-only fallback tick, and it is the actual liveness mechanism
(failure detection), not a safety net with a `metadata_watch`-shaped
alternative to fall back from.

**A finding worth stating plainly, not just in the ADR's own amendment
(see its 2026-09-09 entry for the full account)**: a direct A/B
measurement (`animus_sim::Simulator::stats()`, new — see that crate's
own `CLAUDE.md` entry) on the corpus's cheapest cell showed these five
loops' own tick rate moves total executor cost by only ~5.6% across a
300x range of tick coarseness (200ms to 1s to 60s) — real, but a much
smaller share of a scenario's total cost than the timeline-correlated
"200ms × up to 7 nodes × ~12s virtual per op" framing implied going in.
The actual dominant cost is real per-tablet/control-plane Raft consensus
traffic accumulating across the large cumulative virtual time this
fixture's own `spawn_and_capture` design burns (every synchronous
`SimCluster` op call — including every one of `run_delete_probe`/`run_
batch_write_probe`/`run_transact_probe`'s many calls per scenario —
unconditionally drives a full `Simulator::run_for(OP_BUDGET)`, 12s
virtual, regardless of how quickly it resolves), combined with the
corpus's own growth since its ~601s/200-scenario baseline was measured
(`run_transact_probe` alone, added by a later, unrelated rung, issues
many such calls). **This fix closes the acute symptom — the corpus
completes at `=25` again instead of timing out — but does not restore
it to anywhere near that stale baseline**, and that gap is out of this
fix's own scope (the corpus's `OP_BUDGET`-per-call probe design, not an
always-on `SimCluster` loop). See `docs/engineering-lessons.md`'s
matching entry for the general lesson this leaves behind.

**Regression added**: `sim_cluster_dynamo_corpus.rs::run_scenario` reads
`SimCluster::sim_stats()` (a thin wrapper over `Simulator::stats()`) once
right after construction and once right before returning, and asserts
the `timer_fires` delta stays under `SCENARIO_TIMER_FIRES_BUDGET`
(3,300,000 — ~2x headroom over the heaviest cell's observed maximum,
`forward_heavy` at ~1.60M across 5 seeds), naming the scenario, seed,
observed count, and budget on failure — deterministic and seed-
reproducible, immune to the real-wall-clock noise a shared CI runner's
own contention would inject into a wall-clock gate. Runs at both the
depth-1 default tier and `ANIMUS_DYNAMO_WIRE_SEEDS=25` (both green,
below) — a future rung that reintroduces a fast per-loop tick, or adds a
sixth always-on `SimCluster` loop, fails this loudly long before it
could compound into another 30-minute timeout.

**Gates**: `cargo check -p animusd --all-targets` (clean, checkpoint
commit/push per this repo's own convention); `cargo fmt --all --check`
(clean); `cargo clippy --workspace --all-targets --all-features -- -D
warnings` (clean); `cargo test -p animus-node` (139 passed, unchanged);
`cargo test -p animusd --lib sim_cluster -- --test-threads=2` (**480
passed, 0 failed, 2 ignored** — unchanged from the baseline this task's
own brief named, 727.61s wall, peak RSS ~966 MB — the long run below is
not double-counted in this figure); `ANIMUS_DYNAMO_WIRE_SEEDS=25 cargo
test -p animusd --lib sim_cluster_dynamo_corpus -- --nocapture`
(**200/200 scenarios, test result: ok, 3 passed, 0 failed, 1 ignored** —
test-binary time `1608.67s`, wall clock `26:56.59` via `/usr/bin/time -v`
on this session's own sandbox — under the 30-minute CI budget, though
not "well under" with a wide margin given the finding above; a slower CI
runner narrows that margin further, a residual risk this fix does not
fully close); `cargo test -p animusd --test index_backfill --test
dynamo_ttl` (4 passed). `Cargo.lock` unchanged throughout.

## Appendix — issue #772 closed: the dominant cost (an unquiesced CP-data group + a fixed-budget probe helper) found and fixed, `ANIMUS_DYNAMO_WIRE_SEEDS=25` from 26:56 to 77.6s (2026-09-09, PR 2/2)

The appendix above closed the acute symptom and explicitly declined to
chase the stale ~601s D2 PR 2 baseline, naming the real cost ("real
per-tablet/control-plane Raft consensus traffic accumulated across the
large cumulative virtual time this fixture's own `spawn_and_capture`
design burns") but leaving it as out of scope. This PR closes that gap.

**Bisect.** Depth-1 wall time (`ANIMUS_DYNAMO_WIRE_SEEDS` unset, 8
scenarios) at each candidate commit between the stale `12e46df5` baseline
and this PR's own base found ONE commit responsible for essentially the
whole regression: `eef8a102` (C-06 PR 4, "Transact ops in the corpus"),
22.77s → 71.52s — a jump bigger than every other candidate's own
contribution combined. `5d80de25` (D4 PR 1's real-`Reconciler` hosting
cutover — the single biggest architectural change in the whole range)
moved depth-1 wall time by under 4% on its own, ruled out by direct
measurement rather than by the "surely the bigger rewrite is the culprit"
intuition that motivated checking it first. See `docs/adr/0061-
testability-node-crate-simulator.md`'s matching amendment for the full
per-commit table.

**Mechanism, counter-verified (`Simulator::stats()`, not read-and-
assumed).** `run_transact_probe` (added by `eef8a102`) issues ~11
sequential `SimCluster::dynamo` calls per node; a tokened
`TransactWriteItems` among them auto-provisions the internal
`__animus_txn_idempotency` table — a brand-new CP-data tablet group that,
since `SimCluster` never called `RaftKvNode::enable_quiescence` at all
before this PR, keeps ticking its own Raft heartbeat/election-timeout
machinery for the rest of the scenario's virtual-time span, on top of
every *pre-existing* group paying the identical cost for the full 12s
(`OP_BUDGET`) of every one of this corpus's dozens of synchronous probe
calls per scenario, whether or not that call ever touches it. Per-phase
`Simulator::stats()` deltas on `dynamowire_baseline` pinned the shape
directly: `run_delete_probe` alone (4 calls/node) added ~13.8K task_polls
even with quiescence already active and `quiesce_after` narrowed to 1s —
proving the floor cost per call comes from something quiescence cannot
touch (the control plane's own 50ms `RaftCore::heartbeat_interval`,
"the control plane never quiesces," ADR 0044 phase-1 fork G), not from
the quiesce-after window's own length; narrowing that window from 5s to
1s moved total cost by only ~5.6%, a second measured confirmation before
committing to the real fix.

**Two independent, additive fixes, entirely inside the `#[cfg(test)]`
`SimCluster` fixture — zero production code changed (verified: both
edited files, `sim_cluster.rs`/`sim_cluster_dynamo_corpus.rs`, are
`#[cfg(test)] mod`s in `lib.rs`; `git diff` touches only these two files
plus documentation):**

1. **`SimCluster::new_with_cp_quiescence`** — a new constructor sibling of
   `new`/`new_with_segment_janitor_retention`, opting every node's
   `Reconciler` into ADR 0048 quiescence (`enable_quiescence(after)`)
   right after construction, before any tablet is hosted — the only point
   this fixture can call it at all, since by the time `SimCluster::new`
   returns every reconciler has already been moved into its own driving
   task. `run_scenario` opts in at production's own default,
   `DEFAULT_QUIESCE_AFTER_SECS` (5s). Threaded through `restart`/`grow`
   too (a new `cp_quiesce_after: Option<Duration>` field, mirroring
   `segment_janitor_retention`'s own "stored so a restarted node's fresh
   loop gets re-opted-in" precedent) — a restarted node's freshly built
   `Reconciler` needs the identical opt-in its `Simulator::stop`-dropped
   predecessor had, or it silently reverts to permanently unquiesced.
   Isolated contribution: ~24% of `dynamowire_baseline`'s own cost.
2. **`SimCluster::spawn_and_capture_fast`/`SimCluster::dynamo_fast`** —
   returns the instant its op resolves instead of always burning the full
   `OP_BUDGET` (12s), polling in 100ms (`SPAWN_CAPTURE_FAST_STEP`)
   increments. Used ONLY by this corpus's own `run_delete_probe`/`run_
   batch_write_probe`/`run_transact_probe`/`force_resolve_all_keys` —
   **never** the shared `SimCluster::dynamo`/`put`/`get`/`scan` every
   other `sim_cluster_*` module in this crate still calls unchanged. This
   is the dominant lever: combined with quiescence, `dynamowire_baseline`
   fell from 785,745 → 34,681 task_polls, a ~22.7x reduction.

**Why not change `spawn_and_capture` itself — a real, checked dependency,
not a hypothetical one.** `sim_cluster_dynamo_update_table.rs`'s own
`update_table_raising_units_admits_more` relies on every `SimCluster::
dynamo` call unconditionally advancing virtual time by `OP_BUDGET` so a
`ThrottleBucket` has genuinely refilled by the next retry attempt, with no
explicit sleep between attempts (that test's own doc comment states this
explicitly). Changing the shared method would have silently broken that
(and possibly other, unaudited) reliance across the ~30 sibling
`sim_cluster_*` modules built on it. The fix is additive instead — a
second, narrower mechanism, opt-in per call site, touching only the four
functions that genuinely have no dependency on the shared method's own
timing contract.

**A second, independent bug this fix's own gate run surfaced — a corpus
measurement race, not a system defect.** At `ANIMUS_DYNAMO_WIRE_SEEDS=25`,
`dynamowire_forward_heavy`'s own `non_hosting_ok_writes > 0` non-vacuity
check failed at a specific seed, deterministically, reproducing under
`--test-threads=1` and with quiescence fully disabled — ruling out
cross-test-thread interference and quiescence's own timing before looking
anywhere else. Root cause: this cell's own randomized workload can draw a
tokened `TransactWriteItems`, auto-provisioning the idempotency table and
— via ADR 0029's own add-then-remove migration sequence — leaving the
corpus's modeled tablet's `live_replicas()` snapshot showing one MORE
member than its configured replication factor for as long as that
migration is still converging. Reading that snapshot mid-migration
narrows the "non-hosting" node set from 2-of-4 down to 1-of-4, which for
one seed's own random draws undercounted a write the sole remaining
non-hosting node had genuinely already gotten acknowledged — a
measurement race in the corpus's own checking methodology (`dynamo_fast`'s
own speed-up removed several seconds of incidental "grace time" this
snapshot used to get for free from the old `dynamo`'s unconditional
`OP_BUDGET` burn), not a forwarding defect. Fixed by polling (bounded,
converged-or-timeout — the identical `CONVERGENCE_POLL_STEP`/
`CONVERGENCE_BUDGET` idiom this same function already uses for its
durability/convergence checks, never a fixed-deadline one-shot read) until
the replica count genuinely settles back to the tablet's own configured
replication factor before computing `non_hosting_ok_writes`. See `docs/
engineering-lessons.md`'s matching entry for the general lesson.

**Result**: `SCENARIO_TIMER_FIRES_BUDGET` tightened from 3,300,000 to
110,000 (~2.1x headroom over the new measured maximum, `two_tables` at
52,273 timer fires/scenario — every other cell at or below `forward_
heavy`'s own 50,378; see that constant's own doc for the full per-cell
table). `ANIMUS_DYNAMO_WIRE_SEEDS=25 cargo test -p animusd --lib
sim_cluster_dynamo_corpus -- --nocapture`: **200/200 scenarios, test
result: ok, 3 passed, 0 failed, 1 ignored, 77.6s wall** — down from 26:56
(a ~21x reduction) and well under the stale ~601s D2 PR 2 baseline the
prior appendix declined to chase (~5.2x faster than that baseline too).
`cargo test -p animusd --lib sim_cluster -- --test-threads=2`: **480
passed, 0 failed, 2 ignored** — the exact pre-fix baseline count, zero
coverage change.

**Production behavior unchanged**: every edit is inside `crates/animusd/
src/sim_cluster.rs`/`sim_cluster_dynamo_corpus.rs`, both declared
`#[cfg(test)]` in `lib.rs` — no production code path exists in either
file. `SimCluster::new`/`new_with_segment_janitor_retention` (the
constructors every other `sim_cluster_*` module calls) are byte-for-byte
behaviorally unchanged — `new_with_cp_quiescence` is a new, additive
sibling reaching the identical inner constructor with `cp_quiesce_after:
None` on every other call path.

**Gates**: `cargo check -p animusd --all-targets` (clean, checkpoint
commit/push); `cargo fmt --all --check` (clean); `cargo clippy --workspace
--all-targets --all-features -- -D warnings` (clean); `cargo test -p
animusd --lib sim_cluster -- --test-threads=2` (480 passed, 0 failed, 2
ignored, unchanged baseline); `ANIMUS_DYNAMO_WIRE_SEEDS=25 cargo test -p
animusd --lib sim_cluster_dynamo_corpus -- --nocapture` (200/200, 77.6s
wall, run twice for determinism); `Cargo.lock` unchanged.

## Appendix — seed/join discovery under SimCluster, C-13 closed (ADR 0061 rung M, PRs 1-7, 2026-09-10/13)

Folds the rung's own opener plus five PR-by-PR narratives (previously
inline in the "SimCluster: the multi-node generalization" section above)
into one coherent record now that the rung is closed — the fixture
surface, the residual inventory with permanent/deferred reasons, and a
pointer to the ADR, not a chronological replay of every intermediate
finding. See ADR 0061's "Rung M (post-C-12)" opener amendment through
"Rung M closed" for the full per-PR narrative, gate figures, and the
forced-mint-collision/reconfigure-window findings.

**Goal.** `SimCluster::grow`/`seed_members` both bypass the real ADR
0030/0032 `--seed` discovery dance with a direct two-propose
self-registration on the control leader's own in-process handle
(`RegisterNode` + an immediate, unconditional `UpsertMember{Active}`,
never observed via a real heartbeat) — this rung gave `SimCluster` a
real, `SimEnv`-native dial that performs the genuine pre-bind discovery
+ claim round trip and lets the real control-leader `detect_loop`/
`liveness_transitions` decide promotion on its own.

**Mechanism, as it stands after the rung.**

- `forwarding::handle_relayed_request` gained a `ClientRequest::JoinInfo`
  arm (`forwarding.rs`) — the rung's one production-adjacent change,
  purely additive: this arm has no production equivalent to narrow,
  since a real joiner always dials a seed's listener directly, never
  through the `Forwarded`/relay envelope. Reachable only from
  `SimRelayClient` inbound dispatch, never real `AnimusdRelayClient`
  traffic.
- Five new `#[cfg(test)]`-only free functions in `sim_cluster.rs` —
  `join_request_via_relay`/`poll_seeds_for_via_relay`/`discover_join_
  info_via_relay`/`register_node_over_wire_via_relay`/`claim_join_
  identity_via_relay` — mirror `lib.rs`'s five pre-bind join functions
  structurally (same request/response shapes) but call `relay.
  relay(..)`/`env.now()`/`env.sleep()` instead of `TcpStream`/`tokio::
  time`, and are never called by, and never call into, any production
  function.
- `SimCluster::join_via_seed(seed_node)` — self-minted identity, combined
  mode; a thin wrapper over `join_via_seed_with_role(seed_node,
  NodeRole::Both)`. `join_via_seed_with_role(seed_node, role)` supports
  `NodeRole::{Both, Data}` (`NodeRole::Control` `panic!`s — the deferred
  residual, see below). `join_via_seed_with_explicit_id(seed_node, role,
  id) -> Result<u64, String>` claims a caller-supplied id via a single
  claim attempt (no retry-on-collision loop), returning `Err` — never
  panicking, never mutating the cluster — on a genuine collision.
  `join_via_seed_concurrently(seed_node, role, count)` spawns `count`
  independent dials (each drawing from its own throwaway mint node id's
  `SimEnv` `Rng` stream) before ONE shared `Simulator::run_for`, then
  feeds each resolved claim through the shared `finish_join` tail
  sequentially in spawn order. `join_via_seed_forcing_mint_collision`
  reuses the identical dial primitive with a `forced_first_candidate`
  parameter on `claim_join_identity_via_relay`, deterministically
  forcing attempt 0 of the self-mint retry loop to collide with an
  existing member (the colliding member must be registered under a
  DIFFERENT wire role, or the forced candidate's deterministically-
  derived addrs match and the CAS accepts it as an idempotent
  re-registration rather than a genuine collision).
- **Every one of the five entry points proposes NO `UpsertMember` at
  all** — promotion is always left to the real control leader's own
  `detect_loop`, observed only through its timing consequence: a
  non-trivial virtual-time gap (`>= 80ms`, comfortably clear of a bypass
  propose's near-zero convergence) between the dial resolving and every
  node's view of the joiner reaching `Active`.
- `SimCluster::control_raft_indices(node) -> (u64, u64)` (`commit_
  index()`/`engine_applied_index()` off a control-bearing node's own
  local handle — needed because `SimCluster::admin`'s own `spawn_and_
  capture` always burns a full 12s `OP_BUDGET` internally, which would
  blow past the millisecond-scale commit-vs-apply window a control-plane
  admin-vs-apply-task race needs to observe); `client_route_ids(node)`
  (the sim-native `GET /admin/peers` equivalent); `control_follower_
  index()`; `rejoin_same_identity(seed_node, id, addrs) -> bool` (the
  ADR 0032 same-identity CAS, proven directly against `register_node_
  over_wire_via_relay`).
- **`retry_forwarding_proof`** (PR 7, `sim_cluster_seed_join.rs`,
  test-module-local — not a `SimCluster` method) hardens the three
  single-joiner forwarding proofs (scenarios (a)/(c)/(d)) against a
  real, transient reconfigure-window race PR 5's own investigation
  flagged for the two-joiner case: a tablet can still be mid-reconfigure
  for a short window right after promotion, an ordinarily-too-short-to-
  observe margin for a single joiner, not a guarantee. Mirrors the
  fixture's own `poll_until` converged-or-timeout idiom, just over a
  fallible op instead of a boolean condition — retries a transiently-
  failing, idempotent `put`/`get`, driving a 200ms step of virtual time
  forward between attempts (20 attempts max), panicking (naming the seed
  and the exhausted step count) only if the op never succeeds.

**Six scenarios in `sim_cluster_seed_join.rs`** (12 tests, pinned seed +
5-seed `_over_seeds` each): (a) `joiner_discovers_claims_and_is_promoted_
by_the_real_detector` — combined mode, a follower seed, self-minted id,
real-detector promotion, a forwarding proof through a table the joiner
hosts no replica of, plus a trailing balance-driven-replica/peer-book
poll; (b) `rejoin_same_identity_is_a_noop` — the ADR 0032 CAS proven
directly; (c) `data_only_joiner_over_a_split_deployment_gets_a_
rebalanced_replica` — a 3-control+2-data split deployment, wire-created
tables, violation-repair (not merely balance) landing a replica the
instant the joiner is `Active`; (d) `explicit_id_joiner_gets_a_balanced_
replica_and_survives_a_restart_rejoin` — the explicit-`--id` claim
branch, a genuine collision rejected, and a `crash`+`restart` rejoin
proof; (e) `two_concurrent_self_minted_joiners_get_distinct_ids_and_
both_go_active` — two dials racing the same seed, matching the real
test's own narrow scope exactly (no tables, no forwarding proof — adding
either raced the placement reconciler against two joiners' own promotion
windows at once, the finding that shaped this scenario's own design);
(f) `forced_mint_collision_retries_and_the_colliding_member_is_
untouched` — a deterministic proof of the retry-on-collision loop the
real-socket test could only ever hit by astronomical luck. A seventh
module, `sim_cluster_control_membership_split.rs` (2 tests), proves the
one `control_membership_split.rs` test PR 6 converted — a pure
control-plane admin-vs-apply-task timing race, unrelated to the dial
itself.

**When to use which entry point**: `join_via_seed` for the common
combined-mode case; `join_via_seed_with_role` when the joiner must be
data-only (or, once built, control-only — see the deferred residual);
`join_via_seed_with_explicit_id` when the test needs a KNOWN, stable id
(the only choice that keeps `SimCluster::restart`/`crash` usable on the
joined node afterward — its `id` must be index-derived, `nid(n)`, to
match `restart`'s own `id = nid(node)` derivation); `join_via_seed_
concurrently` for a race between several simultaneous dials against one
seed; `join_via_seed_forcing_mint_collision` only to prove the
retry-on-collision loop deterministically.

**Residual inventory — every real-socket seed/join test, its final
disposition, and why:**

| File | Kept tests | Reason |
|---|---|---|
| `data_join.rs` | (deleted whole) | Every assertion has a sim sibling (scenario (c)) |
| `seed_join.rs` | (deleted whole) | Every assertion has a sim sibling (scenario (d)) |
| `seed_join_allocated.rs` | `ephemeral_identity_restart_gets_a_new_id_old_left_down_and_prunable` | **Permanent** — a fresh process on a fresh directory minting a genuinely NEW identity has no `SimCluster::restart` analogue (`restart` always resumes the SAME node index/id with its retained engine) |
| `control_membership_split.rs` | `grow_then_replace_a_voter_over_a_split_deployment_with_live_data_traffic` | **Deferred** — needs a fresh `RaftNode<SimEnv>` joining the LIVE control quorum after construction, a "combined control-plane voter growth" primitive named independently by `SimCluster::grow`'s own doc, `sim_cluster_control_membership_admin.rs`'s own module doc (C-12 PR 4e), and this rung's own PR 6 — `docs/roadmap.md`'s C-14 candidate entry |
| `join_data_seed_settings_reach.rs` | `join_defaults_to_shared_wal_matching_a_bare_config_node`, `join_no_shared_wal_writes_the_per_group_layout`, `join_threads_encryption_key` | **Permanent** (3 of 4) — real-disk WAL-layout-on-disk and plaintext-absence proofs, restarting/reading back through a genuinely separate process/engine-open |
| `join_data_seed_settings_reach.rs` | `data_seed_join_threads_quiesce_after_to_admin_config` | **Not permanent on its own merits, not worth a dedicated primitive** — the config-knob-threading assertion could in principle be answered by `SimCluster::admin`'s generic dispatch, but the test's own real subject is whether the knob survives the real `run_node_data_join_with_settings`/`Node::bind_data` assembly path specifically, which a sim sibling would either skip or have to reconstruct — no cheaper than leaving it real-socket |
| `seed_join_hostname.rs` | `node_joins_via_a_hostname_seed` | **Permanent**, already so before this rung — real `TcpStream::connect`/`ToSocketAddrs` DNS resolution; named here for completeness of the seed/join family |

**What was deferred.** The combined control-plane voter growth
primitive — see `docs/roadmap.md`'s C-14 entry and ADR 0061's "Rung M
(post-C-12), PR 6" amendment for the full scope. It would unblock
`control_membership_split.rs`'s remaining test, `SimCluster::grow`'s own
deferred `"combined"` role arm, and this rung's own dial's unimplemented
`NodeRole::Control` option — three independent uses for one primitive,
none attempted here under budget pressure (the C-08 PR 2 near-miss this
crate's own history warns against).

**Test-count trajectory** (`cargo test -p animusd --lib sim_cluster --
--test-threads=2`, whole tier): 565 (C-12 close) → 581 (PR 6, the rung's
last test-adding PR — PR 2 through 5 combined added the tests recorded in
each landed PR's own gate run) → **581 passed, 0 failed, 2 ignored** (PR
7, this close-out — 0 new tests, hardening only). `Cargo.lock` unchanged
throughout the rung.

See ADR 0061's "Rung M (post-C-12)" opener amendment through "Rung M
closed" and `docs/roadmap.md`'s C-13 entry for the full per-PR record.

## Appendix — combined control-plane voter growth under SimCluster, C-14 closed (ADR 0061 rung N, PRs 1-5, 2026-09-14)

Folds the rung's own opener plus four PR-by-PR narratives (previously
inline in the "SimCluster: the multi-node generalization" section above)
into one coherent record now that the rung is closed — the fixture
surface, the two gotchas found along the way, and the final residue
table, not a chronological replay of every intermediate finding. See ADR
0061's "Rung N (post-C-13)" opener amendment through "Rung N closed" for
the full per-PR narrative, gate figures, and both real bugs found by
these PRs' own test authorship.

**Goal.** `SimCluster::grow`/`new_with_roles` both built every
control-bearing node ONCE, at construction time, as a mutual voter from
genesis — `self.controls: Vec<RaftNode<SimEnv>>` had no way to admit a
genuinely NEW `RaftNode<SimEnv>` to the LIVE quorum afterward
(`grow`'s own `assert_eq!(role, "data", ..)` panicked on anything else).
This rung gave `SimCluster` that primitive: a fresh, lone standalone
`RaftNode<SimEnv>` self-registered over the real relayed discovery path,
then admitted through the real `POST /admin/control/member/add` route —
never a control-plane bypass propose, mirroring production's own ADR
0037 admission sequence exactly.

**Primitives, as they stand after the rung.**

- **`control_index: BTreeMap<u64, usize>`** (node id → `self.controls`-
  vec index) and its inverse **`control_node_ids: Vec<u64>`**, with
  accessors **`control_index_of(node) -> Option<usize>`** /
  **`control_node_id(index) -> u64`** — the id/index generalization every
  growth and restart site now goes through, decoupling a grown voter's
  node id from its vec position so `self.controls` only ever grows by
  pushing at the end and no existing data node's id ever shifts. At
  construction, `control_node_ids[i] == i as u64` for every `i`; PR 2's
  own site-by-site re-audit confirmed the generalization touched exactly
  the sites PR 1's opener predicted (`restart`'s and `grow`'s
  `(0..self.controls.len())` voter-set derivations, `restart`'s `node <
  self.controls.len()` dispatch boundary, `new_with_roles`'s
  control-prefix assert's own doc) — no 2a/2b split needed.
- **`SimCluster::grow_control() -> u64`** — mints the next free node id
  (`self.nodes`, never reused); builds it a lone standalone `RaftNode<
  SimEnv>` via `RaftNode::start_with_metrics` whose own starting
  membership is `control_node_ids`' CURRENT value with `self` excluded —
  mirroring `join_control_nonvoter`'s real `bind_control`/
  `start_control_with` shape as closely as in-process construction
  allows; self-registers over the relayed `ProposeSchema`/`RegisterNode`
  path BEFORE ever trying to admit; admits via the real `POST /admin/
  control/member/add` route (`ClientCtx::admin_add_control_member`) —
  never a bypass, unlike `grow`'s own data-only self-registration;
  converges on every control-bearing node's own live voter belief
  (including the new node's own) actually including the new id before
  returning. `NodeRole::Control` only (no `DataRole`, no reconciler, no
  data-plane loop, no self-heartbeat) but DOES spawn the three
  control-plane-leader-gated janitors (`backup_janitor_loop`/
  `segment_janitor_loop`/`index_backfill_loop`), since this node can
  genuinely become control-plane leader. `restart`/`crash` are usable on
  the grown node's id immediately.
- **`SimCluster::grow_combined() -> u64`** (`grow("combined")`;
  `grow("data")` stays byte-identical to before this rung) — composes
  `grow_control`'s real voter admission with `grow`'s own pre-existing
  data-role assembly (full `ClientCtx`/`DataRole`/reconciler/heartbeat/
  TTL-reaper/auto-split, the fixture's own `RegisterNode{role:
  "combined"}`+`UpsertMember{Active}` bypass self-registration).
  Registration happens first, admission second, mirroring a real
  deployment's own order — the two are structurally independent axes in
  production (`Metadata::members`/`node_addrs` registration vs. a node's
  own local `RaftCore` becoming a live voter), so composing them needed
  no new design once traced. `SimCluster::restart` needed **zero**
  changes for this — C-12 (rung L, PR 2/3) already dispatches on
  `control_index_of` and gates each background loop on `role.
  has_data()`/`role.has_control()` generically; this rung is simply the
  first caller to exercise the `NodeRole::Both` half of that pre-existing
  support.

**Two gotchas found by these PRs' own test authorship, neither a defect
in the primitives themselves:**

1. **A crashed control node's own `is_leader()` belief stays frozen**
   (PR 2) — `SimCluster::crash` mutes a node, it does not stop it, so a
   crashed FORMER leader's own stale `true` belief sits at whatever it
   was the instant it crashed. A plain `control_leader_index()` scan
   (first-match-in-order) can keep returning that dead node's own vec
   index forever, silently misrouting every subsequent admin call — the
   third recorded occurrence of this crate's stale-self-belief class
   (`sim_cluster_auto_split.rs`'s own module doc for the CP-data-plane
   shape; C-12 PR 4b's `control_leader_index_excluding` for the control
   plane's own first occurrence). Fixed by routing every post-crash
   leader lookup through the pre-existing `control_leader_index_
   excluding`, keyed on the crashed node's own (stable) vec index — no
   new mechanism.
2. **A `propose()` right before a call that reads `Metadata` back needs
   virtual time in between** (PR 4) — calling `admin_add_control_member`
   immediately after two bypass proposes, with zero virtual time
   advanced, lets its own read-your-writes barrier capture a commit
   index at the barrier's own call start that predates either just-
   proposed entry actually committing; the barrier catches up short,
   `Metadata::node_addrs` reads as not-yet-containing the node, and the
   bounded retry-on-collision loop races the real (eventually-
   committing) registration to a permanent `409`. The fourth recorded
   instance of "advance virtual time before the next thing reads back
   what was just proposed" (after `sim_cluster_growth.rs`'s own scenario
   (d), `sim_cluster_backup_janitor.rs`'s propose-then-crash finding, and
   PR 2's own crashed-leader finding above) — fixed with a single `self.
   sim.run_for(Duration::from_millis(300))` margin between the proposes
   and the admin call. No production code changed either time —
   `admin_add_control_member`'s barrier behaved exactly as designed in
   both cases; the gap was each caller's own missing virtual-time margin.

**Test modules**: `sim_cluster_control_growth.rs` (4 tests — `grown_
control_voter_joins_the_live_quorum_and_can_lead`, `grow_control_after_
metadata_has_grown`, each pinned-seed plus a 5-seed `_over_seeds`
sibling; the shared `assert_grown_voter_crash_transfer_serve_and_restart`
proof: crash the pre-growth leader, a survivor wins a new election,
transfer leadership to the grown node over the real admin route, the
grown node commits a real member-remove for the crashed voter and every
survivor converges, the crashed node restarts and rejoins); `sim_cluster_
control_membership_split.rs` (4 tests — 2 existing from C-13 PR 6 + 2 new
from this rung's own PR 3, `grow_then_replace_a_voter_over_a_split_
deployment_with_live_data_traffic`'s sibling, built on `grow_control()`,
a fixed-victim-id strengthening exercising both the transfer-away and
no-transfer-needed branches across seeds); `sim_cluster_growth.rs`
scenario (f) (2 tests, `f_grow_combined_hosts_replicas_and_can_lead` —
`grow("combined")`, a rebalance-placed replica landing on the grown
node, then the identical crash/transfer/serve/restart proof duplicated
per this crate's own per-file-fixture-helper convention, since superseded
for identical helpers by `sim_support`).

**Final residue table** — every real-socket control-voter-growth test
and its disposition:

| Consumer | Disposition |
|---|---|
| `control_membership_split.rs`'s one remaining test | **Converted** (PR 3) — real file deleted whole |
| `SimCluster::grow`'s deferred `"combined"` role arm | **Implemented** (PR 4) — `grow_combined()`, `grow("combined")` |
| Seed/join dial's `NodeRole::Control` option (3 `panic!` sites) | **Deferred, written verdict** (PR 4) — production's `--seed`/`join` dial has no `--role` flag and never produces a control voter at all; the three arms still `panic!`, messages rewritten to cite this finding |
| `heartbeat_live_destinations.rs`'s one test | **Permanent, real-socket** — `heartbeat_loop_live` is `ProdEnv`-hardcoded, `ProdEnv::merge_peer`'s peer-book scope limit is invisible under `SimEnv`, the identical structural reason `control_membership_admin.rs`'s own kept test stays real-socket — explicitly assessed and declined, not left unaddressed |

`ls crates/animusd/tests/ | grep -i 'control_membership\|heartbeat_live'`
confirms exactly two files remain: `control_membership_admin.rs` (its one
kept test, closed by C-12 PR 4e) and `heartbeat_live_destinations.rs`
(assessed by this rung) — both permanent, both with a documented reason.

**Zero production change** (confirmed via `git diff --stat origin/
main..HEAD -- crates/animusd/src/lib.rs crates/animusd/src/forwarding.rs`
across the whole rung): `forwarding.rs` untouched; `lib.rs` gained only
one additive `#[cfg(test)] mod sim_cluster_control_growth;` declaration
plus its own doc comment (PR 2's sole `lib.rs` edit). Every other new
method/field this rung added lives inside `sim_cluster.rs` behind
`#[cfg(test)]`; the only other production-adjacent touches were the
three rewritten panic messages and a doc-comment update on `grow` — no
dispatch behavior changed anywhere.

**Test-count trajectory** (`cargo test -p animusd --lib sim_cluster --
--test-threads=2`, whole tier): 581 (C-13 close) → 585 (PR 2, +4) → 587
(PR 3, +2) → **589 passed, 0 failed, 2 ignored** (PR 4, +2). PR 5 (this
close-out) adds 0 new tests. `Cargo.lock` unchanged throughout the rung.

**Next rung.** Both remaining real-socket files in this rung's own
subject area are already permanent (table above) — no further conversion
rung is identified for this consumer group. The separately-tracked "node
assembly/raw `ClientRequest`" group (2 files/8 tests, unowned since
C-08's own close-out) remains exactly that — unowned, un-opened, flagged
for an assess-and-close decision rather than a rung; this rung did not
touch it or change its status.

See ADR 0061's "Rung N (post-C-13)" opener amendment through "Rung N
closed" and `docs/roadmap.md`'s C-14 entry for the full per-PR record.

## Appendix — node assembly/raw `ClientRequest` assess-and-close, C-15 closed (ADR 0061 rung O, 2026-09-20, #997)

Assesses and closes the one class-D group C-14's own close-out confirmed
was still unowned — `crates/animusd/tests/cp_plane.rs` +
`crates/animusd/tests/cluster.rs`, never named by file anywhere in this
guide, `docs/roadmap.md`, or ADR 0061 before this appendix. See ADR
0061's "Rung O" amendment for the full ground-truth account, including
how the group's own headline count drifted from "2 files / 8 tests" to
the true "2 files / 6 tests" the day D4 PR 2 moved two tests out of
`cp_plane.rs` without restating the count.

**Disposition table:**

| Test | File | Verdict |
|---|---|---|
| `reads_and_writes_route_through_the_raft_group` | `cp_plane.rs` | **Deleted** — `cluster.rs::cluster_serves_put_get_and_status_over_tcp` drives the identical `bind_cluster`/`start_cluster` entry point and proves a strictly stronger property set (a cross-node overwrite pinning quorum-derived versioning, plus a `Status`/`control_voters` check); the deleted test's only unique property, a second table-name string, proved nothing independent once ADR 0019's 2026-08-23 amendment deleted the plane `ClientRequest::Put.table` used to select |
| `cp_member_addresses_register_and_replicate` | `cp_plane.rs` | **Converted** → `sim_cluster_cp_plane.rs::cp_member_addresses_register_and_replicate` (+ `_over_seeds`) — `SimCluster::metadata(node).node_addrs` cross-node presence/identity, not literal `SocketAddr` parseability (no sim equivalent: `seed_members` registers bare `NodeId` strings as routing keys) |
| `cp_tablet_splits_and_both_halves_serve` | `cp_plane.rs` | **Converted** → `sim_cluster_cp_plane.rs::cp_tablet_splits_and_both_halves_serve` (+ `_over_seeds`) — raw-KV `put_raw`/`raw_get` (literal byte keys, matching `trigger_split`'s own raw-byte `split_key` comparison) plus a manual split through `POST /admin/tablet/split`, the same dispatch `ClientRequest::SplitTablet` itself funnels into |
| `single_write_latency_is_low` | `cp_plane.rs` | **Permanent, class A** — a wall-clock median over 50 real TCP round trips; `SimCluster`'s single-threaded virtual-time executor has no real scheduling/IO overhead for a sim median to regress against |
| `tablet_auto_splits_on_bytes_with_skewed_value_sizes` | `cp_plane.rs` | **Permanent (kept)** as the real `auto_split_loop` proof over `ProdEnv`, but no longer sim-*unreachable*: the raw-KV path (`put_raw` + `set_auto_split_thresholds`) sidesteps the DynamoDB-wire token-correlation problem D4 PR 2 recorded, so `sim_cluster_cp_plane.rs::tablet_auto_splits_on_bytes_with_skewed_value_sizes` (+ `_over_seeds`) now proves the byte-weighted-median balance (smaller child ≥15% of the bytes, every key in exactly one routable child) deterministically — see ADR 0061's Rung O amendment |
| `cluster_serves_put_get_and_status_over_tcp` | `cluster.rs` | **Permanent** — the sole surviving real-socket proof of `bind_cluster`/`start_cluster`/`Node::bind` assembly plus a raw `ClientRequest` frame over TCP |
| `per_process_nodes_form_a_cluster_from_shared_config` | `per_process.rs` | **Permanent**, and newly named as the D3 inventory's own never-named second file of the separate "`--config` bring-up 2/2" class-D line — same `run_node`→`Node::bind(addrs.id, ..)` identity family `config_node_identity.rs` pins (`lib.rs:14981`); `grep -n 'run_node\|bind_cluster\|Node::bind\|start_cluster' crates/animusd/src/sim_cluster*.rs` returns zero call sites, so `SimCluster` is structurally incapable of reaching either file's own subject |

**`sim_cluster_cp_plane.rs` scenarios**: `cp_member_addresses_register_
and_replicate`, `cp_tablet_splits_and_both_halves_serve`, and `tablet_
auto_splits_on_bytes_with_skewed_value_sizes` (each + `_over_seeds` at 5
seeds) — six tests total, new module, declared
alongside the other small `sim_cluster_*` modules in `lib.rs`'s `#[cfg(
test)] mod` block.

**Result**: 2 files / 6 tests (the true pre-PR count, corrected from the
long-stale "2 files / 8 tests") → 2 files / 3 permanent real-socket
tests (`cp_plane.rs` down to 2, `cluster.rs` unchanged at 1), 2 converted,
1 deleted. Group closed — no further conversion candidate remains in it.

**`--config` bring-up, resolved.** With `per_process.rs` named above, the
D3 inventory's own "`--config` bring-up 2/2" class-D line is now fully
accounted for: `config_node_identity.rs` (re-labeled by C-12/rung L,
2026-09-09, into its true `Node::bind`-identity reason) and
`per_process.rs` (named by this rung) are both permanent, same family,
neither convertible.

**What remains unowned after C-15**: nothing. Every class-D group named
by the D3-closing residual inventory is now either owned-and-closed
(admin/console/dashboard HTTP, PartiQL, Transact, Streams, TTL,
control/data role split, index DDL beyond plain `CreateTable`, throttle
metric counters, seed/join discovery, combined control-plane voter
growth, and — this rung — node assembly/raw `ClientRequest`) or already
implemented as D4's own scope (reconciler-driven split/rebalance/GC,
auto-split loops, join/growth/decommission, backup/PITR/export/import —
D4 PRs 1-5, closed 2026-09-07). No further "next rung" pointer is owed
by this close-out.

**Zero production change**: this rung's own docs PR touches no Rust
source; the sibling code PR (`crates/animusd/tests/cp_plane.rs`,
`crates/animusd/src/sim_cluster_cp_plane.rs`, `crates/animusd/src/
lib.rs`) carries the conversions themselves, additive only (one new
`#[cfg(test)] mod sim_cluster_cp_plane;` declaration plus the trimmed
`cp_plane.rs`) — its own PR has the gate counts.

See ADR 0061's "Rung O (post-C-14)" amendment for the full grep-verified
ground truth (including the D4-PR-2 count-drift account) and
`docs/roadmap.md`'s C-15 entry.

- **Same-address restart tests reserve their ports (issue #1094).** `tests/support`'s `free_addrs`/`reserve_addrs` (and the `start_single_node`/`bring_up_deadline` helpers) hold a non-listening `SO_REUSEADDR` socket per port for the whole test process, so a node can still bind atop it but nobody else's `:0`/ephemeral allocation can take the port in the shutdown-to-rebind gap. Never hand-roll a bind-`:0`-drop probe in a restart test; use `support::reserve_addrs` and attach `support::port_holders` to rebind panics. `tests/port_reservation.rs` is the regression. A join helper whose node is later restarted on its bound ports (`join_data_seed_settings_reach.rs`) must reserve them too, not request `:0` (fixed 2026-10-23). See `docs/lessons/testing/2026-09-29-hold-a-reservation-socket-across-a-same-address-restart-the-node-binds-its-own-listeners.md`.

## Appendix — `sim_cluster_upgrade_corpus`: whole-cluster upgrade restart over `SimCluster`'s `LsmEngine` backend (ADR 0073 P1-D tier 2, 2026-10-01)

Tier 1 (`animus-test/tests/it/upgrade_restart_corpus.rs`) restarts one Raft group
over `LsmEngine`. This is tier 2: a **whole cluster** — control `Metadata`
(CWL1 + the system-keyspace LSM mirror, ADR 0038), the data-only node's
mirror, every per-tablet `LsmEngine`, the tablet-host reconciler, streams and
the DynamoDB wire — stopped, every node's disk run through
`animus_test::upgrade::transcode::transcode_disk` (identity while every format
is v1), restarted with **strict** engine opens, and checked. Run via
`cargo test -p animusd --lib sim_cluster_upgrade_corpus`; knob
`ANIMUS_UPGRADE_RESTART_SEEDS=K` (shared with tier 1; `ANIMUS_UPGRADE_SEEDS`
is the Phase 2 mixed-version knob, see the next appendix), `ANIMUS_SEED=<seed>` replays,
`ANIMUS_UPGRADE_RESTART_CELL=<substring>` filters. K=20 is ~150s wall (3 cells
per seed, ~2.5s each); nightly `corpus-deep.yml` runs K=50.

**The factory option (`sim_cluster_lsm.rs`, `SimEngineBackend`).**
`SimCluster::new_with_lsm_engines(seed, roles, replication, quiesce)` builds
every engine as `LsmEngine<SimEnv>` over the node's retained `SimEnv` disk:
the control `RaftNode`'s system-keyspace engine (`SYSKV_LSM_PREFIX`,
`start_control`) and one engine per tablet (`SimLsmTabletFactory`, the
`LsmTabletFactory` shape over `SimEnv`, files `db-t{tablet}-…`), behind a
`SimReconciler::{Mem, Lsm}` facade. Every pre-existing constructor still
funnels into the same workhorse with `SimEngineBackend::Memory`, whose arms are
the exact calls they replaced. **Opens are strict**: the factory *panics* on a
failed open rather than returning `Err`, because `Reconciler::ensure_engine`
answers an `Err` open with destroy-and-reopen (issue #554), which would turn a
bad transcode into a silent clean wipe; see
`docs/lessons/testing/2026-10-01-a-sim-cluster-engine-factory-must-panic-on-a-failed-open-…`.
`SimCluster::simulator()` hands the corpus the `Simulator` it needs for
`Simulator::stop` without the immediate rebuild `SimCluster::restart` does
(`SimCluster::crash` only mutes, so it cannot give a transcoder quiet disks)
and for `set_disk_config_for`.

**Cluster shape.** Roles `[Both, Both, Both, Data]`, RF 3: node 3 reaches the
control plane through its `ControlHandle::Remote` mirror, so the mirror
restarts too; the placement reconciler rebalances a replica onto it.

**In the loop.** Control `Metadata`; the mirror; tablet hosting and
rebalancing; streams (stream enabled at `CreateTable`, an optional seeded
`drive_stream_seal` into the shared `SimSegmentStore`, then
`ListStreams`/`DescribeStream`/`GetShardIterator`/`GetRecords` over sealed and
open shards after the restart, every acknowledged append must still be in some
`NewImage`); a backup *catalog* row (`BeginBackup` /
`RecordBackupTabletComplete` / `CompleteBackup` on the control leader, read
back `Available` on every node after the restart); aux items on a second table.

**Not drivable under `SimCluster` today, and not faked.** A backup whose data
is captured before the upgrade and *restored* after it:
`backup_capture::backup_capture_loop` and `backup_restore::backup_restore_loop`
take the concrete `ClientCtx<ProdEnv, AnimusdRelayClient>` and `SimCluster`
spawns only the backup *janitor*. Stream cursors: the `KIND_CURSOR` rows live in
the tablet engines and are transcoded with them, but no
`index_drain::change_consumer_loop` runs under `SimCluster`, so nothing
advances a cursor here. The sealed stream segments and the backup store live in
shared `SimSegmentStore`s outside any node's disk, so they are never
transcoded.

**Oracle.** `check_cycles` over phase 1 + probe reads + phase 2; a wire probe
that every acknowledged append reads back in order *before* any phase-2 write
(a clean cell also requires equality with a pre-stop snapshot); the control
apply frontier (`engine_applied_index` reaching `commit_index`); every node
(mirror included) agreeing on the table/tablet map and the backup row; every
tablet re-hosted on 3 replicas; the stream check above; `check_durability` and
`check_convergence` per live replica after a converged-or-timeout poll;
non-vacuity (acks in both phases).

**Faults.** Clean stop vs crash vs torn-tail crash (`torn_tail_on_crash` +
`corrupt_on_crash` armed together after bring-up and reset to default before the
restart); a seeded mid-transcode stop (`stop_after_files`) and mixed-version
fraction (`keep_current_fraction_permille`); a seeded partition of one restarted
node from one peer during catch-up. All timing comes from
`splitmix64(cell seed, tag)`, never the simulator RNG. Each cell runs on its own
OS thread under a 300s wall-clock `CELL_WATCHDOG` (diagnostic only).

**Negative controls** (clean cell, fixed seed; the identity run passes first):
logs halved and engines wiped on every node, and every disk wiped, must each
report `lost acknowledged append` (plus the table map, backup row and re-hosting
violations); a truncated LSM file on every node must fail the strict open
(`strict open of the tablet N LSM engine failed`).

**Per-format plug-ins** (P1-A / P1-C row-value formats, and any later format
bump) need no change here: they land as one `transcode::TABLE` entry and the
cells grow with `transcode::supported_back()`.


## G-01 stage G-a: node labels and the zone-spread default (2026-10-04)

- `RoleAddrs::labels` (additive, skip-if-empty) is each node's topology labels;
  `Bound{,Control,Data}Node` keep them and pass them to `register_node` /
  `admin_add_member`. Inputs and merge order: `node_labels::LabelFlags`
  (`--label`, `--labels-file`, `--labels-file-annotations`,
  `--labels-wait-secs`; flag > file > config). `--cluster N` rejects them.
  `node_labels.rs` is process-boundary startup code (real `std::fs` and a real
  bounded wait) and deliberately not a `#[deny(disallowed_methods)]` module.
- `schema.rs::default_table_policy` / `zone_aware_initial_replicas`: the
  zone-spread policy decision at table creation (see
  `animus_placement::zone_spread_policy`). Computed once at creation.
- `sim_cluster_zone_placement.rs` (`ANIMUS_ZONE_PLACEMENT_SEEDS`,
  `SimCluster::new_with_node_labels`): 6 nodes / 3 zones, RF 3, wire
  `CreateTable`, zone kill. Negative-controlled: disabling the zone-aware
  initial pick fails it at placement.

## Observability kit and the metrics-exist check (R-01 (f))

`deploy/observability/` (alert + recording rules, Grafana dashboard, SLO
README) references real exposition names only. Prometheus scrapes
`GET /metrics` on the DynamoDB port (`dynamo.rs::handle_conn`), not
`/admin/metrics` (JSON). `sim_cluster_admin::metric_references_exist_in_exposition`
(runs in the `--lib` nextest tier) renders `SimCluster::metrics_text(node)`
(the real `ClientCtx::metrics_text`), cross-checks it against `/admin/metrics`
and `Metric::ALL`, then greps `docs/`, `website/` and `deploy/observability/`.
A false positive (a backticked identifier that only looks like a metric)
goes in its `NOT_A_METRIC` allowlist with a reason. `dynamo_requests_total` /
`dynamo_responses_5xx` are bumped per dispatched request in `handle_conn`
(test: `dynamo::..::request_outcome_counters_count_requests_and_only_5xx_faults`).

## Appendix — `sim_cluster_mixed_version_corpus`: rolling Phase 1 -> B2 over `SimCluster` (ADR 0073 Phase 2, P2-D, 2026-10-04)

The cluster tier of the mixed-version corpus (the pure tier is
`animus-control/tests/it/version_mixed_corpus.rs`). Roles `[Both, Both, Both,
Data]`, RF 3, Memory backend, CP quiescence on. Run `cargo test -p animusd --lib
sim_cluster_mixed_version`; knobs `ANIMUS_UPGRADE_SEEDS=K` (default 1),
`ANIMUS_UPGRADE_CELL=<substring>`, `ANIMUS_SEED` replay; one `#[test]` per cell
family (`roll_`, `kill_`, `member_down`, `negative_control`) so nextest spreads
them. K=20 is ~2 minutes wall.

**Node profiles.** `SimCluster::set_binary_profile(node, BinaryProfile)` stores a
profile and applies it through the single `apply_profile` helper (handshake `ext`
for every role; `RaftNode::set_binary_profile` for control-bearing nodes), which
`restart` also calls, so a restarted node never reverts to Phase 1 (the
per-node-config-resets-on-restart hazard). Default is `Phase1`. **Grow/join
paths stay Phase 1** and a `Data` node gets only the `ext` (no `RaftNode`, so no
capped decode and no era-on handshake flag: that is P2-C).

**Oracle**: `check_cycles` over `ConsistentRead: true` reads, per-replica
`check_durability`/`check_convergence`, the delivery assertion (`cap_rejections()`
empty in a positive cell), era safety every 50 ms, a Phase 1 control node's
`Metadata` never showing versioning fields, the era actually starting after the
last node is B2, control replicas applying what the leader committed, and
non-vacuity (acks before the roll, during it, after the era; both a Phase 1 and a
B2 leader seen in the leader-kill cells).

**N1** acts as the buggy proposer from the test (`propose_meta(ReportNodeVersion)`
through the control leader while a Phase 1 voter exists): its verdict is a list of
*shortfalls*, so an empty list means the oracle caught the wedge as expected. The
capped-decode "never entered its log" proof lives in the pure tier (`SimCluster`
exposes no last-log-index accessor); here the wedge is read off
`control_raft_indices`.

**Not covered here (pending, not registered)**: Phase 1 *joiners* after the era and
the data-only era flag (P2-C: `ControlHandle::Remote` flips `require_peer_ext`,
`RegisterNode` joiner range checks); "gate 2 opens only after every row reports"
and the synthetic ladder (P2-B `required_gate` tables + P2-C `ClusterFeatures`
fed into emitters); `Release(N-1) -> Release(N)` cells over real gates.

**Gotcha**: the member-down cell crashes a node the shared client loop keeps
routing 1/4 of its ops to (each stalls for the wire timeout), so acks *during* its
roll are legitimately sparse; non-vacuity there is asserted after the era.

## Appendix — `sim_cluster_scale`: C-17 Tier 1 scale and density measurement (2026-10-04)

`src/sim_cluster_scale.rs` (`#[cfg(test)] mod`, run `cargo test -p animusd --lib sim_cluster_scale --
--nocapture`) is a **curve, not a threshold test**: every test prints `C17 metric=<name> tablets=<n>
nodes=<n> value=<v>` count lines (bytes, messages, proposals, timer fires, moves — never wall-clock) and
asserts only structural properties. Knobs: `ANIMUS_SCALE_SEEDS=K` (default 1) and
`ANIMUS_SCALE_MAX_TABLETS=N` (default 1000; nightly `corpus-deep.yml` fixes K=10, N=50000 — as a step env,
not a dispatch input, because the file is at GitHub's 25-input cap). Default per-push cost is ~29 s wall
at `--test-threads=2` in a debug build; the N=50000 run is ~150 s in `--release`.

- **Part A (pure, no `SimCluster`).** `build_meta(tablets, nodes)` inserts tablet rows directly (the real
  `CreateTablet` apply is O(tablets) per call) and is pinned to the real command path by
  `..._builder_matches_real_apply_path`. Tests: `..._metadata_curve` (syskv image bytes/chunks, legacy Status
  JSON bytes, 1-tablet mirror delta for a CAS and a split, `DeltaRing` capacity vs a node-drain's command count,
  `host::plan` input/output sizes at boot / steady / 1-change, and the per-wake `Metadata` clone count);
  `..._rebalance_converges` (3→9→30 nodes, moves / `rebalance_step` invocations / work units, capped at 10k
  tablets); `..._install_snapshot_catchup` (the REAL largest-size image through a bare `RaftCore` chunk
  pump: chunks, bytes, stop-and-wait rounds — not a live `RaftNode` cluster, because the counts are fixed by
  image length and the 64 KiB chunk size).
- **Part B (real `SimCluster`, `new_with_cp_quiescence`, seed-reproducible, `ANIMUS_SEED` replays one).**
  `..._density_corpus`: G tablet groups (G capped per node count by the knob), settle until every group is
  hosted on exactly RF nodes and quiesced, a 60 s idle window (executor `SimStats`, trace messages by
  stream class, control commit-index delta), then wake k groups with writes and verify the acked values.
  `..._split_storm_corpus`: concurrent in-place splits under a node restart and a control-leader transfer;
  every acked write must survive and every table's tablets must tile its ring on every compared node.
  `SimCluster::quiesced_counts(node)` (a pure local `CpGroup::is_quiesced` read, no virtual time) is the
  C-17 fixture addition.
- **Findings the curve produced** (filed as issues by the maintainer; numbers in the C-17 report): the
  per-wake `ctx.effective_metadata()` clone is O(tablets) per node per metadata-watch wake, and a one-tablet
  change wakes all N nodes (N·T tablets cloned); a single node drain (one command per tablet naming it)
  overflows the 1024-entry `DeltaRing` from 10k tablets (3 and 9 nodes), forcing every lagging mirror to the
  full Status; a quiesced group still costs 12 timer fires/s (4 Hz per RF-3 replica, `APPLY_SAFETY_POLL`);
  `rebalance_step` is O(tablets) per move, so convergence is O(moves×tablets); control heartbeat traffic is
  O(nodes²).
- Resolved (fixture artifact): a `SimCluster::restart`ed control node used to get a fresh syskv
  `MemoryEngine` over its retained, compacted WAL, so it served only the post-snapshot tail of `Metadata`
  while reporting `commit == applied`. `SimCluster` now keeps `control_syskv` per control node and re-hands
  the same engine on restart; the storm cell compares every node. Lesson:
  `docs/lessons/testing/2026-10-04-a-sim-restart-must-preserve-the-wal-and-engine-pair.md`.
- Lessons: `docs/lessons/testing/2026-10-04-quiescent-means-silent-on-the-wire-…`,
  `docs/lessons/code-patterns/2026-10-04-a-scale-fixture-built-past-an-o-n-apply-…`.
## WAN timing config and the region-aware control-voter check (ADR 0075 section 3.4)

`cluster_settings.max_region_rtt_ms` (additive, `skip_serializing_if` unset so
the frozen cluster-config v1 fixture is unchanged; default 150) and
`--max-region-rtt-ms MS` (needs `--config`) set the inter-region round-trip
bound that sizes the WAN Raft profile; `ClusterConfig::max_region_rtt()` reads
it and `Bound*Node::with_max_region_rtt` plumbs it to the control group
(`RaftNode::enable_region_timing`) and the tablet-host reconciler
(`set_max_region_rtt`). Inert unless some group's replicas span more than one
`topology.kubernetes.io/region` label. `tablet_host_reconciler_loop` and
`SimCluster` build `MetadataView::regions` from `Metadata.members` labels
(`SimCluster` does not run the control loop, to keep fixed-seed timelines).
`admin_add_control_member`/`admin_remove_control_member` call
`animus_control::timing::control_voter_change_check` (remove accepts `--force`).
**Gaps:** control-only voters' labels are not in `Metadata` (no `Member` row);
`gen-config` cannot warn about a region-concentrated control set until G-a
supplies labels.

## Election backpressure flags (ADR 0078 steps 3-5)

`cluster_settings.campaign_max_inflight` (additive, `skip_serializing_if` unset;
default 32, `0` disables) and `--campaign-max-inflight N` (needs `--config`,
same reach and both-sides-conflict rule as `--max-region-rtt-ms`) cap the
simultaneously active Raft campaigns across all data-plane groups a node hosts.
`ClusterConfig::campaign_max_inflight()` reads it; `Bound{,Data}Node::
with_campaign_max_inflight` carries it to the tablet-host reconciler start
(`Reconciler::set_election_backpressure`), which builds one
`animus_cp_data::campaign_governor::CampaignGovernor` per node beside the
heartbeat batcher. The control-plane group never uses it. Metrics
`cp_campaign_{admitted,deferred,inflight,inflight_hwm,queue_depth}`. Serde test:
`config::tests::campaign_max_inflight_is_additive_and_old_configs_parse`.

`cluster_settings.lag_stretch_max_x` (additive; default 4; `0` disables the
per-node `LoadMonitor` and the stretch) and `--lag-stretch-max N` (needs
`--config`, same conflict rule) set `S_max` as a multiple of the election base
(ADR 0078 step 4). `node_election_backpressure` builds both handles (governor
if `K > 0`, monitor if `x > 0`) once per node and the reconciler hands them to
every hosted data-plane group; the control group never sees them.
`/admin/health` shows `election_lag_ms`, `election_stretch_ms`,
`campaigns_inflight`, `campaigns_queued` (advisory, never part of `ok`).

`--cores N` / `--awake-max-per-core N` (ADR 0079 layer 2; `--config`/`--node`
only, merged with `cluster_settings.cores` / `awake_max_per_core`) turn on the
awake-group cap `A = awake_max_per_core (1500) x cores`. `--cores` is a
**configured** number, never `available_parallelism`; unset = the cap is off and
the node is byte-for-byte the pre-0079 driver; `--awake-max-per-core 0` also
disables it. `node_election_backpressure(env, k, stretch_x, awake_max)` builds
the `AwakeAdmission` beside the governor and attaches it to the monitor (no
monitor = no lag feedback). `/admin/health` adds `awake`, `awake_max_effective`
(0 = off), `wake_queue_depth`, `wake_deferred`, `overcap_wakes` (advisory).
Mechanism and corpus: `crates/animus-cp-data/CLAUDE.md`, "Awake-group admission".

`cluster_settings.host_unsettled_max` (additive; default 100; `0` disables the
stagger) and `--host-unsettled-max N`, plus `cluster_settings.
host_settle_timeout_ms` (default 600; `0` refused) and
`--host-settle-timeout-ms MS` (both need `--config`, same conflict rule), size
the staggered hosting ramp (ADR 0078 section 3). All four flags are in the
`--config FILE --node I` line of `--help`; the operator mirrors them as
`spec.campaignMaxInflight`/`lagStretchMaxX`/`hostUnsettledMax`/
`hostSettleTimeoutMs`. Since ADR 0078's Tier 2, `SimCluster` runs the governor
and monitor at their defaults.

## MRSC global tables: `global_tables.rs` and `sim_cluster_mrsc` (ADR 0075, G-01 G-c)

`global_tables.rs` is the `E: Env`-generic client/admin edge of MRSC (deny-
`disallowed_methods` on its `mod` line): `update_table_global` (the wire
conversion, shared by `run_operation` and `SimCluster`'s `dispatch_table_op`),
`global_description` (DescribeTable fields, replica status derived), the MRSC
restriction guards, and, since M4, `admin_global_tables_view`
(`GET /admin/global-tables`), `admin_set_preferred_leader`
(`POST /admin/table/preferred-leader`, relayed like a schema proposal and
confirmed by observing `schema.global`) and the **decommission guard**
`drain_strands_region` (`ClientCtx::admin_drain(node, force)` refuses the last
`Active` member of a pinned Region; `force` overrides). Both admin routes have
an `AdminHost` method (animus-node) and an arm in each of the two `impl`s in
`admin.rs`. The dashboard needs no new fetch: `schemas.tables[t].global` is in
`/admin/status`.

`sim_cluster_mrsc.rs` (`ANIMUS_MRSC_SEEDS`, shared with `animus-cp-data`'s
`preferred_leader_corpus`; `ANIMUS_MRSC_CELL`, `ANIMUS_SEED`): one `#[test]`
per cell (`sim_cluster_mrsc_corpus_<cell>`, parallel under nextest) plus three
negative controls. Harness gotchas it cost to learn:
- **Give every node a recorded profile.** `SimCluster::restart` re-applies the
  node's *recorded* binary profile (default `Phase1`); `set_all_node_versions`
  alone does not record one, so a restarted node came back as a Phase 1 binary
  that cannot decode version-2 batches and never rejoined. Call
  `set_binary_profile(n, BinaryProfile::Release(2))` for every node.
- **Use the LSM backend (`new_with_node_labels_lsm`) for any cell that
  restarts a node.** With `Memory` a restarted tablet group replays an empty
  Raft state; the issue #667 boot-time cluster check then (correctly) refuses
  to let it vote or campaign, so a leadership transfer to it silently never
  completes. That is right for a wiped disk, wrong for a process restart.
- **`SimCluster` has no background split driver:** drive
  `drive_inplace_split_cutover(node)` on every node each poll tick.
- `await_replicas_caught_up` skips crashed nodes (a dead node's stale replica
  is not progress); `group_states(node)` prints role@term/known leader per
  hosted group for a convergence-timeout dump.
- `split_under_mrsc` checks writes acked before and after the split; it found
  issue #1229 (a split child whose replicas all move lost pre-split rows),
  fixed by #1231.

## Real-process soak (R-01 (a), `docs/soak.md`)

`tests/soak.rs` (opt-in `soak` cargo feature, like `chaos`) runs the chaos
harness's cluster/workload/oracle machinery (`tests/chaos_support/`) with no
faults for hours or days, in **epochs**: each epoch has a fresh key range
(`Shared::with_base`'s `key_base`), is verified (final reads through two nodes,
the three oracles plus eventual-prefix and txn-atomicity) and its history is
dropped; the previous epoch and epoch 0 are re-read as cold data; keys two
epochs old are deleted so live data stays bounded. Per-node RSS/threads/fds
(`/proc/<pid>`), data-dir/WAL bytes, `sst-*` file count and the
`demux_*`/`spawned_task_handles_tracked` gauges feed
`animus_test::soak::evaluate`. **Gotchas**: `chaos_support` is `mod`-included by
both targets, so a helper only one uses needs `#[allow(dead_code)]` (clippy
`-D warnings` over `--all-features` builds both); `ChaosCluster::pid`/
`data_dir` exist for the soak; the soak never arms the proxy faults, so a
`[node-exit]` or `[node-panic]` there is always a finding; node logs are not
rotated, so a multi-day run needs disk for them.

## Previous-release rolling upgrade (ADR 0073 Phase 3 P3-E, D10)

`tests/upgrade_previous_release.rs` (opt-in `upgrade-from` cargo feature; CI job
`upgrade-previous-release`) starts a real multi-process cluster of the pinned
**R-1** `animusd` (`scripts/upgrade-from.txt`, built from source and cached by
SHA by `scripts/build-upgrade-from.sh`; `ANIMUS_UPGRADE_FROM_BIN`), runs the
chaos harness's recorded workload and oracles (`chaos_support`, reused as in the
soak), then rolls it onto this tree with the real `animus cluster roll
plan/wait` and `finalize` CLI (`animus` is found next to `animusd`, or
`ANIMUS_CLI_BIN`), restarts the whole cluster on the current build, and checks
durability/cycles/convergence, a bounded write stall, the era, `can_finalize`,
finalize, and that the state only grew across the whole-cluster restart. Four
variants (SIGTERM+transfer on 3 nodes; the same on 4 nodes with a restart gap
past the 5 s repair dwell, which is the **D4 repair-churn measurement**; SIGKILL
of the control leader; SIGKILL + a torn control/shared WAL tail). **Gotchas**:
with the feature on a missing R-1 binary **panics** (never skips: a skipped
cross-version job is a silent pass); `roll plan` is taken over the Phase 1
cluster and re-asked after every step (it is re-entrant: before the era no node
has a recorded range, so the CLI probes each node's own `cluster-version`; the
test asserts the re-plan lists exactly the remaining nodes, and is empty after
finalize); a node restarted
for less than the repair dwell causes no churn even with a spare node, so the
measurement needs `ANIMUS_UPGRADE_FROM_RESTART_GAP_SECS`; a write the client
timed out on can commit after the workload stopped, so "unchanged after a
restart" is wrong, "grew, in order, only by writes this workload issued" is
right; **Transactions** (module doc, #1238 closed 2026-10-10): the pin
(`scripts/upgrade-from.txt`) is `f97451d58` (since 2026-10-23, #1355; it contains #1251 and so `efcaa6cb`, and runs a
version era of its own, cluster version 6, which the roll handles like any R-1 -> R), so the
old `ac57d56a` defects (its own abort-tombstone bug, legacy v1 intents aborted by
the new binary, the ungated v2 intent that panicked an R-1 replica) do not apply
and the workload runs multi-key transactions by default (`ANIMUS_UPGRADE_FROM_TXN=0`
turns them off). Never pin a ref older than #1251 while transactions are on (the old `f6709564` diverged a
restarted replica, #1355); that
ref loses acked writes with no upgrade at all (`_CONTROL=same-binary`);
`ANIMUS_UPGRADE_FROM_CONTROL=same-binary|current-only` runs the same
roll with no binary change, to tell a mixed-version defect from a restart/repair
defect; a failure writes history, op trace, violations and node logs under
`$ANIMUS_UPGRADE_FROM_REPORT_DIR/<variant>-failure/`.

## StorageFull on the client path and in `/admin/health` (R-01 (d), issue #1185)

`CpGroup::is_storage_full` + `refuse_if_storage_full` (`lib.rs`) refuse a write
before it is proposed when the hosted group's WAL is suspect; `write_path.rs`
and `txn_coordinator.rs` call it and stop their retry loops on
`is_storage_full_refusal`. `dynamo::map_throttleable_error` maps the refusal to
a 503 `ServiceUnavailable` whose message starts `StorageFull:` and ends
`; retry` (test: `map_throttleable_error_tests`), counted as
`overload_storage_full`. `/admin/health` adds `storage_full`,
`storage_full_control`, `storage_full_tablets` without flipping the status code
(readiness would also pull reads); `/admin/raftkv` gets a per-group
`storage_full` field. `sim_cluster_admin`'s NOT_A_METRIC list no longer holds
`overload_storage_full`; `storage_full` stays (it is a JSON field, not a metric)
and `spawned_task_panics` no longer does (exported since #1220, below).

## Panicked consensus task fails `/admin/health` (issue #1220)

`/admin/health` (`admin::health`) reads `Metric::ConsensusTaskPanics` from
`ctx.env.metrics()` and returns 503 with `consensus_task_panics: N` once it is
nonzero (unlike `storage_full`, this DOES flip the status: a dead Raft driver or
apply loop is never restarted, only a restart repairs it; `/admin/live` is
unchanged so the kubelet can still restart the pod). The counter is bumped by
`ProdEnv::spawn_counted` for tasks spawned with `spawn_critical_task` (control
`drive` + `meta_apply_loop`, CP-data `drive` + `apply_loop`); `Metric::
SpawnedTaskPanics` counts every task. `SimEnv`'s `spawn_critical` is a plain
spawn, so sim tests cannot see a panic; the real-task proof is
`tests/consensus_task_panic_health.rs` (its own `ProdEnv` target; injects an
ordinary then a critical panic and polls `/admin/health` + `/admin/metrics`).
Both metrics are in the exposition (`sim_cluster_admin`'s metrics-exist check),
alerts `AnimusConsensusTaskPanicked`/`AnimusBackgroundTaskPanicked` are in
`deploy/observability/animus-alerts.yml`. **Gotcha:** a new `Spawner` wrapper
must forward `spawn_critical` or the flag is silently lost (the default
delegates to `spawn`).

## Real-filesystem disk-full chaos scenario (issue #1221)

`chaos_disk_full` (`tests/chaos.rs`, helpers `chaos_support/diskfull.rs`, `ChaosCluster::set_data_dir`)
mounts one 64 MiB tmpfs per node (`sudo -n mount` unless root), fills them with a
ballast file and asserts refusal, step-down write continuity and no-restart
recovery; see `docs/chaos.md` ("Disk full on real filesystems") for the phases,
knobs, and the two open findings (F-1 reads while every node is full, F-2 an
unresolved 2PC intent, which is why 2PC ops are off by default here). It skips
with a message when it cannot mount (`ANIMUS_CHAOS_REQUIRE_MOUNT=1` fails
instead; the CI job `chaos-disk-full` sets it). **Gotcha:** a leaked mount on a
crashed run is `mount | grep animus-chaos` + `sudo umount -l`; `Tmpfs`'s `Drop`
unmounts after the nodes are killed, so drop the cluster before the mounts.

and `spawned_task_panics` stays (still not exported).

## Clock-skew and slow-disk chaos scenarios (B-1)

`chaos_clock_skew` preloads `libfaketime` per node (`ChaosCluster::enable_faketime` /
`set_clock_offset`, locator `chaos_support/clock.rs`, plan `Scenario::ClockSkew` with
`Fault::ClockStep` / `Fault::ClockBoot` in `nemesis.rs`): live steps move `wall_now()`
only; a boot-time offset also skews the HLC anchor (`ProdEnv::now()` = boot calendar time
+ elapsed). `chaos_slow_disk` is ext4 on dm-delay over a loop device per node
(`chaos_support/slowdisk.rs`, `DelayedDisk::set_delay_ms` = `dmsetup suspend --nolockfs`,
`reload`, `resume`). Both skip with a message where they cannot run
(`ANIMUS_CHAOS_REQUIRE_FAKETIME=1` / `ANIMUS_CHAOS_REQUIRE_DMDELAY=1` fail instead; CI sets
them). See `docs/chaos.md`. **Gotcha:** a leaked delayed disk is `sudo dmsetup ls`,
`mount | grep animus-chaos`, `sudo losetup -a`; drop the cluster before the disks.

## `sim_cluster_split_relocation` (issue #1229)

`sim_cluster_split_relocation.rs`: 6-node RF 3 `SimCluster`, auto-split, child moved
wholesale off the parent's replicas by directed Placing; every pre-split key must
read back (`ConsistentRead`). Two cells (`MemoryEngine`; `LsmEngine` + rotating
crash/restart). `ANIMUS_SPLIT_RELOCATION_SEEDS=K`, `ANIMUS_SEED=<s>`. Nightly at 20.
See `crates/animus-cp-data/CLAUDE.md` for the root cause.

- **TxnId uniqueness (R-01 F-2).** `TxnId.node` is the node qualified by the group stream (`n0#100`; primary stream = bare node id), because `ts` is per-group `Hlc` state and one node leads many groups. `txn_stage_local` (animusd) also refuses, before proposing, a stage group with any key outside the leader range (stale grouping across a split). See `docs/lessons/testing/2026-10-05-a-txn-id-must-be-unique-per-group-not-per-node.md`.

- **Decide on a frozen group re-routes (R-01 F-2).** `txn_decide_anchor` returns the retryable `FROZEN_REFUSAL` when the record is still `Pending` on a group that is now frozen (the decision applied as a sealed no-op); `txn_decide_anchor_retrying` then re-routes the SAME decision to the record's new owner. The sealed no-op exists only for the seal-checked decision variants, which `animus-cp-data` proposes once `Gate::TxnSealChecked` (cluster version 4) is open (below it the legacy seal-blind variants apply and the record reads back decided, never `Pending`, so this arm is naturally gated). A SimCluster/chaos run that wants the fix must finalize to version 4 first (the real-process chaos harness does it at bring-up: `ChaosCluster::finalize_cluster_version`). Cell: `sim_cluster_mixed_version_corpus` `release3_to_release4_txn_seal_gate` (`SimCluster::txn_decide_on_group`/`txn_record_bytes_on` propose a decision straight onto a frozen group).
- **A single-token tablet is never split (R-01).** `align_split_key` reports `viable == false` for a range holding one token for every table, so `trigger_split` skips (metered, `SPLIT_KEY_NOT_TOKEN_VIABLE`) instead of cutting mid-token; `Metadata::apply` of `BeginSplitInPlace` is intentionally unchanged (an older binary's committed splits replay as before). Tests that need a non-token-aligned range (the issue #355 cursor test in `index_drain.rs`) propose `BeginSplitInPlace` directly via `Node::propose_meta`. Regression: `sim_cluster_auto_split` scenario `j_*`.

## Startup self-registration is retried (issue #1230)

`spawn_common_tail`'s `RegisterNode` and the growth/data-only `admin_add_member`
claims run `ClientCtx::register_node_until_settled` /
`admin_add_member_until_settled` (`schema.rs`): bounded-backoff retry via
`env.sleep`, a log line per failure, stops on `Registered`/`Collision` or on
first sight of the node's own entry in its local view (so a retry can never
resurrect a node `RemoveMember` just removed; a replicated tombstone would be
needed to close the residual mirror-lag window). Never reintroduce
`let _ = ctx.register_node(..)`. Regression: `sim_cluster_register_retry.rs`
(partition a follower from the control quorum for 25 s > `SCHEMA_COMMIT_TIMEOUT`;
`ANIMUS_SEED=<seed>` replays). Lesson: `docs/lessons/code-patterns/2026-10-05-a-fire-and-forget-let-underscore-turns-a-bounded-timeout-into-a-permanent-silent-failure.md`.

## Roll health and the `roll` object (ADR 0073 Phase 3, P3-A)

`roll_health.rs` is the one server-side definition of "safe to touch the next node":
`GET /admin/roll-health` (`AdminHost::roll_health_view`, route in `animus-node`),
the `roll.health` summary inside `GET /admin/cluster-version`, and the dashboard Version
card all read it. It is **pure** (`Metadata` + `ControlView` + `LocalView` in, verdict
out); `ClientCtx::roll_health_verdict` snapshots the inputs (`CpGroup::roll_group` is the
cheap, no-byte-estimate group read; control reachability is observable only on the control
leader, elsewhere a recent leader is the evidence). `version_wiring::roll_view` derives the
`roll` object (phase/total/on_new/remaining/down/blockers/health) from `Metadata` alone:
**never stored**, so a leader change loses nothing. `tablet_status` is a line-for-line
port of `dashboard_core.js::tabletStatus`; `roll_health::tests::
ladder_equals_the_dashboard_tablet_status` runs the real JS under `node` over an enumerated
state table and fails if they diverge (it skips loudly without a `node` binary): change the
ladder in both places or the test fails. Adding an `ok` clause means a new `Reason` kind, a
one-clause unit test, and a line in `docs/runbook/upgrade.md`. Not a readiness probe, by
design (issues #595/#710).

## `sim_cluster_roll_orchestrator`: the roll driver over `SimCluster` (ADR 0073 Phase 3, P3-C)

`sim_cluster_roll_orchestrator.rs` drives `animus_roll::decide` (the pure roll state
machine the CLI and operator share, see `crates/animus-roll/CLAUDE.md`) over a 4-node
`SimCluster` (`[Both, Both, Both, Data]`, RF 3) under the linearizable DynamoDB workload.
The harness is "the platform": it executes `Restart` (crash, a seeded 0.3-2 s of
downtime, then the new binary), the real `POST /admin/control/transfer` and `POST
/admin/cluster-version/finalize`, and observes through the same bodies the endpoints serve
(`SimCluster::{cluster_version_view, roll_health_view}`, synchronous, no simulated time).
The oracle re-derives the truth at each decision (independent `roll-health` on every other
node, members `Active`, one node below the gate, not the leader, data before control,
`roll.remaining[0]` parity in clean cells) and then runs the mixed corpus's end checks.
Cells, knobs and replay: `ANIMUS_UPGRADE_SEEDS`, `ANIMUS_UPGRADE_CELL`, `ANIMUS_SEED`; a
failing cell prints its last 40 decisions. Four things that cost time:

- **Faults land between ticks, before the observation**, never between a decision and its
  execution: a fault injected after `decide` makes the oracle blame a decision for state it
  never saw.
- **LSM backend, not Memory.** A roll restarts every node; the `Memory` backend's restart is
  a wiped disk (the control system-keyspace mirror comes back empty, so a restarted control
  node with a compacted log serves a partial `Metadata` at the leader's applied index).
  `lsm_setup` uses `SimCluster::new_with_lsm_engines`.
- **Client ops are capped on the client's own env** (`bounded_dynamo`): a request issued to a
  node the harness has stopped never completes in the simulator (its timers die with the old
  process), so the shared `client_loop` hangs. The copy here records a capped op as
  indeterminate. Do not "fix" it by sharing the loop with the other corpora (it perturbs
  their schedules).
- The soak clock and the stall clock are the *caller's*: a "restarted driver" restarts them
  (`driver_restarts` drops them every 13 ticks, so its soak is 2 s < 2.6 s).

Mixed-version `Watch`, `setup`, `wedged_control` and friends are `pub(super)` for this reuse.
Lessons: `docs/lessons/testing/2026-10-05-a-restart-heavy-simcluster-corpus-needs-the-lsm-backend-and-client-side-op-caps.md`.

## `SimWorld` (multi-cluster sim, G-01 stage G-d M0)

`src/sim_world.rs` (+ `sim_world_tests.rs`, `cargo test -p animusd --lib
sim_world`, `ANIMUS_SIMWORLD_SEEDS=K`): N independent `SimCluster`s, each its own
`Simulator`, advanced in lockstep by `SimWorld::run_for`, plus `PeerBridge`
(per-link latency/jitter/loss/duplicate, partition/heal incl. one-way) behind the
`PeerClient` trait seam. Drive it only through `SimWorld` methods (`dynamo`,
`peer_call`, `drive`, `run_for`), never a member cluster's own `run_for`/`dynamo`.
See `docs/lessons/testing/2026-10-05-multi-cluster-sim-is-two-simulators-in-lockstep.md`.

## MREC writer guards (G-01 stage G-d M2)

An MREC table's base row is stamped at apply, so no edge-valued writer may touch it:
`dynamo::table_change_records_carry_images` is `true` for an MREC table (the
`fast_marker_write`/`marker_batch_write` arms are never taken), `marker_batch_write_raw`
refuses one, and `cp_txn` refuses its non-`pending` writes (the raw client `Put`/
`PutBatch`/`Delete`/`Txn`). **Every `write_schema_for` call site (3 in `dynamo.rs`, 1 in
`txn_coordinator.rs`) must set `mrec` once M4 emits it**, and the TTL reaper's must carry
the expiry instant as `wall_ms`. `KindEvalApplied::Superseded` is the replicate's lost-LWW
result (unused until the M3 receiver handler). Pinned by `mrec_writer_guard_tests.rs`.


### MREC peer transport and receiver (ADR 0075 M3, G-01 stage G-d)

`mrec_peer.rs`: `MrecConfig` (the node-local view of `cluster_settings.{region, peers,
allow_insecure_peers, mrec_max_clock_skew_ms}`, installed by `with_mrec` on every `run_node*`
path **and** the bound-node start half, via `apply_cluster_settings_to_bound`, which also
applies `with_max_region_rtt` — issue #1241), the `PeerClient` seam (bytes in/out, `to` = index
into the peer list) and `ProdPeerClient` (intra dial with mutual TLS, per-peer `tls_ca`).
`mrec_receiver.rs`: `handle_mrec_apply`, `E: Env`-generic, reached from the intra
`ClientRequest::MrecApply` arm; order of checks is proto, transport (TLS or
`allow_insecure_peers`), `MrecReplication` gate, region, peer, in-flight cap, table. Gotchas:
a replicate is `ProbeIdentity::RequiresOwnEntry` (never `ValueProves`); `ConditionFailed` on a
replicate means a foreign intent and is `Retry`; a whole-batch `Refused` reply is gate
**Base** (a class-G reply could not be emitted by a node whose gate is closed, and a debug build
panics on that); a lost confirm is `Retry`, not an error. `tests/mrec_peer_transport.rs`
drives two real one-node clusters through `mrec_peer::probe_peer_for_test`; it cannot apply
data until M4's replica-create saga. Never drive a `SimWorld` member cluster directly.

**MREC global tables, as built (ADR 0075 "G-d as built", G-01 G-d M4-M6).** Modules:
`mrec_peer` (config, `PeerClient`, `ProdPeerClient`, node-local `PeerHealth` shipper memo and the separate `SagaMemo` map),
`mrec_receiver` (`handle_mrec_apply`, routed from `ClientRequest::MrecApply`),
`mrec_shipper` (module doc = design: per `(led tablet, peer)` tick, dirty keys above
`mrec:<region>`, scan under `mrecscan:<region>`; cursor advances only after the peer's
ack; loop prevention is state-based, a foreign-region-stamped row is never shipped;
split child = unfiltered rescan), `mrec_saga` (`UpdateTable ReplicaUpdates`, driver =
leader of the table's lowest active tablet, peer-side `handle_control`, `SetTtl`). Both
loops (`mrec_ship_loop` calls saga then ship tick) are spawned beside
`change_consumer_loop` at the two `lib.rs` assembly sites and are inert until a table
is MREC. Every base-row writer of an MREC table must stamp `schema.mrec`
(`mrec_write_stamp`); `kind_writes_for_item` deliberately does not (restore/import
create regional tables). `/admin/global-tables` shows MREC tables via
`admin_mrec_table_view` (shipper health is node-local, in memory). Tests:
`sim_world_mrec_{shipper,saga,edge,e2e}_tests.rs` (>=20 seeds each), the corpus
`sim_world_mrec_corpus.rs` (`ANIMUS_MREC_SEEDS`; `cargo test -p animusd --lib
sim_world_mrec`), and real sockets in `tests/mrec_peer_transport.rs`
(`two_real_clusters_replicate_a_table_both_ways_over_mutual_tls`: finalize to version 3
over the TLS admin port, TLS DynamoDB wire, converged-or-timeout polls). Gotcha: the
saga tests' `S` harness needs a `pad` peer so peer index == bridge cluster index.

- **Peer trust class (issue #1253, ADR 0075 amendment).** `TlsSection.peer_ca_path` (optional) holds peer-region CAs; `ca_path` is the own CA. The intra acceptor admits both, `serve_requests` calls `TlsMaterial::classify_peer` after the accept and passes `PeerTrust` to `handle_connection`, which refuses anything but `MrecApply` for `PeerRegionOnly` (`animus_node::peer_region_may_send`, exhaustive, no `_` arm; `ClientResponse::Error` + `peer_region_request_refused` metric). The internal Raft wire (`animus-env` `spawn_accept`) drops such connections. No `peer_ca_path` = everything `Own` (old behaviour). Plaintext `allow_insecure_peers` stays unauthenticated. Test hook `mrec_peer::probe_peer_request_for_test` sends any `ClientRequest` with a chosen certificate; with the own-CA-only `ca_path` a dialer needs the peer's CA as `extra_ca` (`tls_ca` per peer) to trust the server certificate.

- **Engines are opened with `LsmOptions::production()` (#1196).** Flush and
  L0->L1 compaction run in a background task, not inline on the apply task;
  inline maintenance froze every op on a tablet for 200-700 ms. Any new
  `LsmEngine::open*` call in this crate must pass `LsmOptions::production()`.

- A single-item write blocked by another transaction's write intent answers `TransactionConflictException` (`KindBatchOutcome::IntentBlocked` -> `KindEvalApplied::IntentBlocked` -> `WireError::transaction_conflict_exception`), never `ConditionalCheckFailedException`; the code is in `RELAYABLE_WIRE_ERROR_CODES`. See `docs/lessons/code-patterns/2026-10-10-a-no-op-label-shared-by-two-causes-hides-the-wire-error.md`.

## `animusd recover-control` (`control_recover.rs`, ADR 0077, issue #1178)

Offline force-new-configuration of the control plane: process boundary around
`animus_control::recover`. Prints the plan; only `--acknowledge-data-loss` writes.
`animusd` has no data-dir lock, so "is a node running here?" is answered by binding
the node's own internal listen address (held for the whole run). Refuses a data-only
node, a bad index, a missing/empty WAL, and a node that is not a voter in its own
WAL. WAL path is `<dir>/internal/raft.wal` (`--encryption-key` as for the node).
Tests: `cargo test -p animusd --lib control_recover`. Runbook:
`docs/runbook/control-plane-quorum-loss.md`.

`SimCluster` keeps each control node's syskv `MemoryEngine` across `restart` (a real
restart reopens the same disk); a fresh engine over a compacted control WAL now makes
the control node halt (ADR 0038 2026-10-10, issues #1194/#1235). Test:
`cargo test -p animusd --lib sim_cluster_control_restart_compacted`.

- **`backup_capture.rs` holds its cut (#1206).** `backup_capture_loop` keeps a
  `VersionHold` per `(backup, tablet)` at `cut_version` for the whole capture,
  rebuilt each pass from the pairs it still drives (so completion, failure,
  cancel, loss of leadership and task drop all release it). ADR 0059's 2026-10-10
  amendment.

## PITR retention and seal age (issue #1275, ADR 0059 amendment 2026-10-10)

`cluster_settings.pitr_retention_days` (default 35, `1..=35`) and
`cluster_settings.pitr_seal_age_secs` (default 300) are config-file-only,
node-local (ADR 0073 class L) knobs. `ClusterSettings::validate_pitr` runs at
config load and in `resolve_cluster_settings`. Seal age rides in
`StreamSealKnobs::pitr_seal_age` (read by `index_drain::pitr_tick`, not the
Streams `seal_age`); retention rides in `StreamSealKnobs::pitr_retention` into
`AdminInfo::pitr_retention`, which `dynamo.rs` reads (`ctx.admin`) and the two
`pitr_janitor_loop` spawn sites use; `start_control_with` /
`run_node_control_with_stores` take it as a parameter (control-only has no
seal knobs). A new `StreamSealKnobs { .. }` literal needs `..Default::default()`
(or all four fields in a `const`).

## Per-node capacity (ADR 0079 step 3, `Gate::NodeCapacity`, cluster version 5)

- Settings: `--node-weight N` / `--node-max-replicas N` (`--config`/`--node` only,
  merged with `cluster_settings.node_weight` / `node_max_replicas`, a both-sides
  set is a conflict; `0` weight is refused) -> `ClusterConfig::node_capacity()` ->
  `Bound{,Data}Node::with_node_capacity` -> `spawn_common_tail`.
- **Advertising is a loop, not a registration field.** After the self-registration
  task settles it runs `ClientCtx::sync_node_capacity` (`schema.rs`): returns at
  once if `Metadata` already holds the configured value (always, for a cluster
  that declares nothing); otherwise polls (`CAPACITY_SYNC_INTERVAL`) until the
  node is a member and `Gate::NodeCapacity` is open on this node's features, then
  `propose_and_await(SetNodeCapacity)`. Never propose through a closed gate
  (`RaftNode::propose` debug-asserts). `register_node` still sends `capacity: None`.
- `GET /admin/capacity` (`admin.rs::capacity_view`, `AdminHost::capacity_view`)
  shows declared vs effective capacity and replica counts; `animus cluster capacity`.
- Cells: `sim_cluster_mixed_version_corpus` `release4_to_release5_node_capacity_gate`
  (the sync task is running before the gate opens mid-run) and
  `negative_control_node_capacity_gate_emitted_early`; `SimClusterHandle::sync_node_capacity`
  runs the production loop on a simulated node.

## Capacity refusal and the Tier 2 density lines (ADR 0079 step 7)

- `schema::zone_aware_initial_replicas` returns `Result<_, CapacityExhausted>` and
  tries `Metadata::capacity_initial_replicas` first. `CreateTable` checks it
  **before** committing the schema (no schema-without-tablet on refusal);
  `provision_tablet` returns the `schema::CAPACITY_EXHAUSTED_REFUSAL` error at
  once. `dynamo::internal` maps that prefix to `ServiceUnavailable` (503), so every
  `internal(&e)` provisioning site is covered. `ImportTable`/`RestoreTable`
  destinations still use `active_replicas_for_new_tablet` (first-N).
- `sim_cluster::SimDensity::install()` turns the awake cap and the background pools
  on for the current thread's `SimCluster` (nine constructors, six reconciler
  sites, so no constructor parameter); the guard removes it. `sim_cluster_scale`'s
  density / split-storm / node-loss cells use it and print `awake_hwm`,
  `wake_deferred_total`, `bg_{snapshot,split,compaction}_hwm`,
  `capacity_blocked_tablets`. The `DataRole` split pool is a separate
  `BackgroundBudget` from the reconciler's (fixture simplification).
- **Split pool: explicit splits wait, the sweeps skip (ADR 0079 step 5).**
  `ClientCtx::trigger_split` (admin endpoint, `SplitTablet`, stream grow) queues FIFO on
  `SplitPermits::admit_wait` for up to `SPLIT_WAIT_BOUND` (3 x `CLIENT_TIMEOUT`) before
  `SPLIT_BUSY`; `trigger_split_nowait` (the two auto-split sweeps) never waits. The forwarded
  `TriggerAutoSplit` arm waits only `FORWARDED_SPLIT_WAIT` (inside one relay hop) and
  `grow_stream_tablet` re-asks on `SPLIT_BUSY`. Tests: `animus-cp-data` `split_permit_wait::`.
- `auto_split_loop`'s bytes sweep carries a `pool_deferred` set: a tablet skipped
  on a full split pool is evaluated later even if it has quiesced.
- Wire test: `sim_cluster_cluster_version::create_table_is_refused_retryably_when_every_node_is_at_max_replicas`
  (era -> finalize to 5 -> ceilings of 0 -> 503 -> raise -> 200).

## Overload admission and residual bounds (ADR 0080)

- `overload.rs` holds the edge state: `OverloadState` (node gate, `forwarded`,
  `group_inflight`, `leaderless`, `admin_inflight`, and `admission`, the
  `NodeAdmission` the tablet-host reconciler shares). Refusal strings come from
  `animus_node::decide` (`busy_refusal`, `no_leader_refusal`, ...) and are mapped to wire
  errors only at the terminal return (`dynamo.rs` `map_overload`); never map earlier,
  and keep new overload strings out of `read_should_retry` so an inline loop cannot spin.
- `cp_route` (`forwarding.rs`) owns the leaderless fast-fail; every client-path
  `cp_*` call site takes a `group_permit`. The housekeeping `cp_kind_write_raw` takes none by design.
- `http.rs`: `HEADER_READ_TIMEOUT` 10 s / `KEEPALIVE_IDLE_TIMEOUT` 120 s are applied inside
  `read_http_request` for the dynamo, admin and console listeners. `read_frame_capped` +
  `CLIENT_LISTENER_FRAME_CAP` (16 MiB) apply to the client listener only.
- `SimOverload` (`sim_cluster.rs`) is the thread-local knob for Tier 2 (`sim_cluster_overload`).
- `/admin/health` gained advisory `queued_bytes*` fields; they never affect `ok`.

- `SimCluster::put` returns as soon as the write resolves (`spawn_and_capture_fast`); the full-`OP_BUDGET` `spawn_and_capture` retains ~5 MB of `Simulator` trace per call (issue #1305, `docs/lessons/testing/2026-10-18-a-sim-fixture-op-that-burns-a-fixed-virtual-time-budget-retains-trace-per-call.md`).

## LSM write stall wiring (ADR 0081)

`LsmTabletFactory::install_node_seams` gives every engine it opens or clones the node's
compaction gate and the shared `StallLedger`; the ledger feeds the `storage_engines_*` and
`storage_l0_tables_*` gauges and `/admin/health`'s advisory `lsm_stall` object (never fails
a probe or the roll gate). `--compaction-io-bytes-per-sec` / `cluster_settings.
bg_compaction_io_bytes_per_sec` (0 = off, node-local class L: no Gate, no format) set the
node bucket; the operator exposes only the explicit `spec.background.compactionIoMiBPerSec`.
`sim_cluster_lsm_stall.rs` is the Tier 2 wire cell (`SimStall` thread-local in
`sim_cluster_lsm.rs` installs the engine options and a shared compaction wedge).

**Dashboard/console skin (2026-10-18):** both apps follow the shared tokens (Archivo UI, `--font-display` 75%/800 uppercase headings, accent-filled primary buttons, outlined quiet status pills, no black blocks). Archivo is embedded as base64 in `fonts.css` (`fonts/archivo-latin.woff2`); Work Sans was dropped. See `docs/lessons/general/2026-10-18-app-skin-follows-shared-tokens-and-fonts-are-base64.md`.

## MRSC replica removal (ADR 0075 amendment 2026-10-21, `Gate::MrscReplicaRemoval`)

`global_tables::update_table_global` routes an `UpdateTable` carrying any `Delete` on an MRSC
table to `revert_table_global` (AWS: delete two replicas, or one replica plus the witness, which
converts the remaining replica to a single-Region table): `GlobalTableUpdate::validate_revert`,
the gate check (closed gate answers with the old `ReplicaUpdates Delete is not supported` text),
one `MetaCommand::RevertGlobalToRegional`, then a poll until `schema.global` is gone (a racing
request that kept another Region is detected from `Metadata::table_pinned_region`). Everything
else follows `schema.global`: `DescribeTable`/`/admin/global-tables`, `leader_preferences`
(preferred-leader and witness flag), `drain_strands_region` and the TTL/transaction restrictions
all stop applying at once; the replicas converge through ordinary repair. Cluster-tier cells:
`sim_cluster_mrsc` `revert_*` (they boot at cluster version 7 via `Run::boot_at`, below the later version-8 MREC overrides gate; the old cells
stay at version 2) and the gate cells in `sim_cluster_mixed_version_corpus`.

## MREC per-replica read overrides (ADR 0075's 2026-10-21 amendment, `Gate::MrecReplicaOverrides`)

`mrec_saga::update_table_mrec` accepts `ReplicaUpdates` `Update` and `ProvisionedThroughputOverride`
(table and per-GSI) behind the gate (closed: the pre-amendment refusal text), validates against the
receiving cluster's table (PROVISIONED, GSI names), commits `SetMrecReplicaOverrides` (stamp = max(now,
stored+1), origin = this region's id) and `push_overrides` (saga driver) sends each replica's record to
every Active peer as `MrecControl::SetOverrides` until acknowledged (memo `SagaMemo.overrides_pushed`;
the peer applies last-writer-wins, so repeats are no-ops). Enforcement is only
`ClientCtx::throttle_limits_for` -> `Metadata::local_read_override` (read units only). A node that
applies a push calls `recompute_any_table_throughput`; the `SimCluster` fixture never spawns the
`index_drain` watch, so sim tests call `SimCluster::recompute_throttle_flags()` before reading.
MRSC and KMS/OnDemand/TableClass overrides stay refused (see the ADR). Sim test:
`sim_world_mrec_overrides_tests`. In a sim cluster, a long idle finalize ladder *after* the table exists
makes the first client calls time out (quiesced groups): open the gates before creating the table.

## Legacy 2017.11.29 global tables (ADR 0075's 2026-10-21 legacy-API amendment, `Gate::LegacyGlobalTables`)

`legacy_global::execute` serves the six operations (gate closed: `legacy_global_table_operation_error`,
the pre-gate text). A legacy table is an MREC table with `GlobalTableSpec.legacy`; the replicas are the
operator's pre-created empty tables, so the saga sends `MrecControl::LegacyReplica` (verify + adopt)
instead of `CreateReplica`. `CreateGlobalTable` / `UpdateGlobalTable Create` verify every other Region
**synchronously** through `MrecConfig.edge_client` (an `EdgePeerClient` the shipper loop installs; the
edge otherwise has no peer client; sim worlds call `cfg.edge_client.install(Arc::new(w.peer_client(c)))`,
and `MrecConfig` struct literals need `edge_client: Default::default()`), 5 s per Region; unreachable is a
retryable `InternalServerError` with nothing changed. Settings: `SetLegacyGlobalSettings` LWW record pushed
by `push_settings` (`MrecControl::SetLegacySettings`); per-Region read capacity reuses the overrides.
Removal: `LegacyRemovePeer` goes to every other replica first and the departing Region last; a receiver
ignores it from a sender that is `Deleting`/absent in its spec (a dissolving cluster must not dissolve the others);
removing several Regions in one call drops every link between them. The saga promotes a replica to
`Active` only after `SagaMemo.create_acked` (an empty table's copy needs no peer contact). 2019 edges
(`update_table_mrec`, `update_table_throughput`) refuse a legacy table. Sim test:
`sim_world_mrec_legacy_tests` (three clusters; reuses `mesh_cfg` and `open_overrides_gate`).

**Sim regressions for a walk over a changing set (issue #1345):** hold the
walk open with a partition on its first call and assert the window is open
before healing; see
`docs/lessons/testing/2026-10-21-a-stuck-first-call-is-the-reliable-way-to-hold-a-walk-open.md`.

- **Console backend dispatch (2026-10-27):** `lib.rs`'s `ConsoleBackend` bodies live once in `console_op_*` helpers generic over the private `ConsoleDispatch` trait; `ProductionDispatch` (concrete `execute_routed`) and `GenericDispatch` (`execute_routed_as_generic`) must stay distinct. See `docs/lessons/code-patterns/2026-10-27-share-a-body-across-prod-and-sim-impls-by-passing-the-dispatch.md`. `admin.rs`'s two `AdminHost` impls are already one-line forwards and differ in `action_data_dynamo` and `debug_inboxes_view`; leave them.

## Settling decided txn records (issue #1380, `Gate::TxnSettled`)

- `txn_resolver_decided_pass` is paged (`TXN_DECIDED_BATCH`/`TXN_REAP_BATCH` = 128, per-tablet `decided_cursor`). Gate open: verify (`txn_participants_clear`), `txn_settle` the clear batch, grace-delayed resolve then re-verify for the rest, then the reaper (`settled_reapable` + `txn_reap`). Gate closed: the old resolve-and-keep path.
- The reap age (`TXN_SETTLED_REAP_AGE`) is tied to `TXN_IDEMPOTENCY_TTL_SECS + 2 * CLIENT_TIMEOUT` by a compile-time assertion in `dynamo.rs`; the safety argument is in ADR 0018's 2026-10-27 amendment.
- `/admin/txns?limit=` (default 200, max 5000) plus `*_total` fields; `sim_cluster_txn_settled.rs` is the regression (seeded, restart, negative control); a restarted `SimCluster` group never re-quiesces, so it asserts the tracker, not quiescence (`docs/lessons/testing/2026-10-27-...`). Mixed-version cell `release9_to_release10_txn_settle_gate`.

## Corpus-oracle gotchas from issue #1271 (2026-10-30)

- `sim_cluster_mixed_version_corpus` negative controls assert "the old replica never
  appended the bad entry" as `last_log_index(OLD) < ProposeResult::Accepted.index`
  (`old_appended_bad_entry`), never a before/after length delta (an unrelated entry
  can land between), and move leadership with `move_leadership_off_old` (retried,
  bounded). Positive cells that compare `post_log != pre_log` over a refused relay
  are the same hazard if they ever flake.
- `sim_world_mrec_corpus`: a plan with `conflict_round` ends with one round where
  every region writes `k0` before anything ships, so `mrec_negative_lww_by_arrival`
  has a conflicting pair on every seed.
- `sim_cluster_mrsc` `revert_*`: with a KEPT-Region node down the removed replicas
  deliberately keep their voter seats and may still lead
  (`RaftKvNode::reconfigure_step` steps 5/6 need every desired member caught up),
  so those cells check the metadata revert and availability, not full convergence,
  until the node returns (`revert_kept_region_node_kill` pins this). `SimCluster`
  drops not-leader hints (addresses have no `:port`, issue #1431), so a client on a
  non-hosting node cannot reach such a leader in the sim.

- **Eventual reads (issues #1419/#1424):** the three forwarded `stale: true`
  arms share `ClientCtx::serve_stale_read` (`forwarding.rs`); a read that serves
  nothing refunds its pre-charge (`throttle_refund_read`), locally too; a failed
  scan is a `"; retry"` error, never an empty page. Pinned by
  `sim_cluster_eventual_reads`.

## `POST /admin/tablet/force-new-config` (`admin.rs`, ADR 0077 phase 2, issue #1273)

Tablet-group force-new-configuration recovery on the SURVIVOR's node. The handler
sends a `TabletRecoveryRequest` through `ClusterEdgeState::install_tablet_recovery`'s
mailbox to the reconciler loop (`tablet_host_reconciler_loop`, and
`spawn_reconciler_loop` in `SimCluster`: both `select` on it and answer before the
next `tick`), then commits `CasTabletReplicas [survivor]` itself (re-reading the epoch
each attempt, 15 s). Plan unless `acknowledge_data_loss`; `expect_last_log_index`
refuses a moved log; `409` = refused (nothing written), `202` = WAL done, CAS pending
(re-send). `CasTabletReplicas` is on the relay allowlist for this (`animus-node` `wire`).
CLI: `animus admin tablet-force-new-config`. Runbook `docs/runbook/tablet-quorum-loss.md`.
Corpus `sim_cluster_tablet_recovery` (knob `ANIMUS_TABLET_RECOVERY_SEEDS`). Test gotchas:
in `SimCluster`, `heal_all()` also restarts crashed nodes and lets a cut-off survivor
catch up (do not heal before killing the pair); a client write to a quorum-less
leader is appended and moves `last_log_index`, so re-plan right before the ack.
