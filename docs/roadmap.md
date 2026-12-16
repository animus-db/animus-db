# Roadmap: every known feature gap, with a plan

**Status: living document.** Produced 2026-09-02 from an audit of the code
against the ADRs, the per-crate guides, the website, and the issue tracker.
Each item below is a gap that was **verified against the code**, not just
against prose (the audit found several "gaps" the docs still describe that
the code has long since closed — those are listed first, as doc fixes).

How to maintain this file:

- When an item lands, delete it here and record the decision where it
  belongs (the ADR, the crate guide, `website/`). This file is a queue, not
  a changelog.
- When a new gap is found, add it with the same fields: **Gap**, **Plan**,
  **Reuse**, **Files**, **Tests**, **ADR**, **PRs**, **Size**, **Depends**.
- Sizes are S (hours), M (a day or two), L (a week), XL (multi-week). They
  are estimates for one workstream delivered per `CLAUDE.md`'s session
  operating mode, gates green throughout.
- "PRs" is the internal milestones (commits) of that **one bigger PR per
  workstream** (Session operating mode item 3 — no `gh-stack` series for
  new work). An entry lists several PRs only where it is genuinely too big
  for one, as independently mergeable workstream PRs, and says why.
- ID prefixes: `W` wire, `S` security/storage/deploy, `C` core design,
  `U` operator surfaces, `D` docs, `B` benchmarks, `R` release/readiness,
  `G` global/geo.

The next free ADR number at the time of writing is **0077** (0076 is
[Published benchmarks](adr/0076-published-benchmarks.md), B-01's design of
record — the load generator and methodology landed 2026-10-04 and its
roadmap section is removed the same way; 0075 is
[Global tables](adr/0075-global-tables.md), G-01's stage G-b; 0074 is
[Production-readiness exit criteria](adr/0074-production-readiness-exit-criteria.md),
R-01's; 0073 is
[Upgrade compatibility](adr/0073-upgrade-compatibility.md); 0065 is
[Per-table throttling](adr/0065-per-table-throttling.md), W-08's design of
record; 0066 is [SigV4 hardening](adr/0066-sigv4-hardening.md), S-02's;
0067 is [Throughput-derived minimum tablet count](adr/0067-throughput-derived-minimum-tablet-count.md),
W-08b's — all three landed 2026-09-05 and their roadmap sections are removed
per this document's own maintenance rule above; 0068 is
[S3 export and import](adr/0068-s3-export-import.md), S-05's design of
record — all three PRs (export trio, import trio, the `SimEnv` corpus)
landed 2026-09-06 and its roadmap section is removed the same way).

---

## 0. Corrections: the docs say "missing", the code says "built"

These are not feature gaps. They are prose that lags the code. Most of the
rows this section used to carry were fixed by the stale-prose sweep.

| Prose claim | Where | Reality |
|---|---|---|
| Read-path counters for ReadIndex vs eventual reads "missing" | Fixed in [`docs/getting-started.md`](getting-started.md#where-metrics-surface) (issue #851) | `CpReadBarriersServed/TimedOut`, `CpEventualReads{Local,Forwarded,FellBack}` exist and surface in `/admin/metrics` |

---

## 1. Wire surface (DynamoDB API)

W-07 (PartiQL) is complete: all five PRs landed; the decision of record is
[ADR 0071](adr/0071-partiql-subset.md) and its as-built amendments. Nothing
outstanding on the wire surface at present.

---

## 2. Security, storage, and deployment

### S-03 Encryption at rest

- **Status: complete — all 3 PRs landed** ([ADR 0069](adr/0069-encryption-at-rest.md),
  PR 1/2 2026-09-06, PR 3 2026-09-07) — key loading + a generic AEAD `Disk`-seam wrapper
  (`EncryptedDisk<D: Disk, R: Rng>`/`EncryptedEnv<E: Env>`,
  `crates/animus-env/src/encrypted.rs`), a per-node `--encryption-key
  PATH`/`RoleAddrs::encryption_key_path` key file (the `--dynamo-auth`/
  `--tls-cert` pattern), and a marker-file loud refusal on a key/directory
  mismatch. `ProdEnv` composes the same primitives internally rather than
  becoming `EncryptedEnv<ProdEnv>` — see the ADR's "Crate placement"
  section for why. **PR 2** adds the `SegmentStore`-seam sibling
  (`EncryptedSegmentStore<S: SegmentStore, R: Rng>`,
  `crates/animus-env/src/encrypted_segment_store.rs`), sealing each
  object as a whole standalone frame (reusing PR 1's frame codec) rather
  than an `EncryptedDisk`-style incremental one, wired into
  `--backup-store`/`--segment-store fs:PATH`/`s3://...` via `animusd`'s
  `build_segment_store`/`build_backup_store` — but under a
  **cluster-wide, not per-node, key** (every node sharing a `fs:`/`s3://`
  store must configure the identical key file), since a backup/PITR/
  stream-segment object is routinely read by a *different* node than the
  one that wrote it, unlike a `Disk` file. Both PRs reach `--config FILE
  --node I` and `--cluster N`; `--cluster-control`/`--cluster-data`,
  `animusd control`, `animusd data`, and `animusd join` do not yet accept
  the flag (a documented reach gap, the same shape several other per-node
  flags already have on those entry points).
- **PR 3 — operator key-secret mount, landed 2026-09-07**:
  `spec.encryptionKeySecretName: Option<String>` (`crates/animus-operator`)
  names a pre-existing `Secret` holding the raw key under one well-known
  data key (`"key"`), mounted read-only (`defaultMode` restricted) at
  `/etc/animus/encryption` on every pod and threaded into every node's
  `cluster.json` as `RoleAddrs::encryption_key_path` — mirroring
  `spec.tls`'s own `RoleAddrs.tls` wiring. Checked live against the API
  server (a `Secret` reference can't be validated from the spec alone,
  unlike `spec.tls`/`spec.s3`); a missing/malformed `Secret` surfaces an
  `EncryptionKeySecretInvalid` condition without stripping the field —
  see ADR 0069's own "As-built: PR 3" amendment for why falling back to
  "as if unset" here would be actively dangerous, not merely inert. No
  key rotation support (matching ADR 0069's own v1 scope): the config-hash
  restart annotation rolls pods on the field's *presence* changing, never
  on the same-named `Secret`'s content changing. **S-03 is now complete.**
- **Issue #680 — closed 2026-09-07** (ADR 0069's "As-built: cluster
  store" amendment): the default replicated `cluster` segment/backup
  store — left uncovered by PR 2, since its per-node local building block
  did its own raw filesystem I/O outside the `Disk` seam — is now sealed
  under `--encryption-key` too, under the identical cluster-wide key PR 2
  already established. The widening PR 2's own scope-cut paragraph
  expected (a second generic parameter threaded through
  `animus-cp-data`'s own `cluster_segment_store` module) turned out
  unnecessary: `ClusterSegmentStore<E, S: SegmentStore>` was already
  generic over its local building block, so closing this was a single new
  `animusd`-local type (`LocalSegmentStore`) occupying that existing
  parameter, with zero changes to `animus-cp-data`. Tests: `crates/
  animusd/tests/encryption_at_rest_default_cluster_store_e2e.rs` (real
  `ProdEnv`, mirroring the `fs:` store's own e2e — a restore across
  nodes with no plaintext anywhere, and both loud-refusal directions).
- **Issue #676 — closed 2026-09-07** — `animusd join`/`data --seed` now
  thread `--encryption-key` (plus `--shared-wal`/`--heartbeat-batch`/
  `--quiesce-after`/`--segment-store`/`--backup-store`), and `animusd
  control` now threads `--encryption-key` too; `--cluster-control`+
  `--cluster-data` now threads `--quiesce-after`/`--heartbeat-batch`/
  `--shared-wal` (still rejects `--encryption-key` outright, the same
  posture `--tls-*` already has there — a real gap for a hand-run cluster
  using it, irrelevant to the operator, which never generates that
  invocation). See ADR 0028/0044/0048/0069's own 2026-09-07 amendments and
  `crates/animusd/CLAUDE.md`'s CLI reference for the full per-entry-point
  account.
- **Tests (PR 1):** `crates/animus-sim/tests/encrypted_disk.rs` (14 direct
  unit tests over `SimEnv`); `crates/animus-storage/tests/
  lsm_crash_encrypted.rs` (the crash/fault corpus sibling of
  `lsm_crash.rs`, depth knob `ANIMUS_LSM_ENCRYPTED_SEEDS`); `crates/
  animusd/tests/encryption_at_rest_e2e.rs` (real `ProdEnv`/disk/DynamoDB
  wire); `crates/animus-env/src/prod.rs`'s own real-filesystem unit tests.
- **Tests (PR 2):** the shared `SegmentStore` contract against
  `EncryptedSegmentStore<SimSegmentStore, SimEnv>`
  (`crates/animus-sim/src/segment_store.rs`),
  `EncryptedSegmentStore<FsSegmentStore, DiskSaltRng>`
  (`crates/animus-env/src/prod.rs`), and
  `EncryptedSegmentStore<S3SegmentStore<FakeS3>, R>`
  (`crates/animus-env/src/s3_store.rs`); a new fault-injection corpus,
  `crates/animus-test/tests/segment_store_encrypted_fault_corpus.rs`
  (depth knob `ANIMUS_SEGMENT_STORE_ENCRYPTED_SEEDS`, held at 20 — proves
  the wrapper tolerates every fault the backup/PITR/export-import domain
  corpora already inject through `SimSegmentStore`, without converting
  those three ~2,400-line corpora themselves, a named follow-up); and
  `crates/animusd/tests/encryption_at_rest_segment_store_e2e.rs` (real
  `ProdEnv`, a real 2-node cluster, `CreateBackup` on node 0 →
  `RestoreTableFromBackup` on node 1 with the same key, plus both
  mismatch directions refused at node startup).
- **Tests (PR 3):** unit tests over the operator's own fakes, mirroring the
  `dynamo_auth`/`tls` precedents (`crates/animus-operator/src/desired/
  cluster_config.rs`, `desired/statefulset.rs`, `controller.rs`); the
  `scripts/e2e-kind.sh` `E2E_ENCRYPTION=1` leg
  (`.github/workflows/e2e-kind.yml`'s `e2e-kind-encryption` job) — see
  ADR 0069's "As-built: PR 3" amendment for the full list and its own
  unverified-in-this-sandbox note.
- **ADR:** [0069](adr/0069-encryption-at-rest.md) — seam choice, key
  management, threat model, the positional torn-tail-vs-corruption rule,
  (PR 2 amendment) the cluster-wide key-scope decision, and (PR 3
  amendment) the operator's CRD field shape, mount, and failure semantics.
- **PRs:** (1) key loading + `Disk` wrapper for WAL/engine — **landed**;
  (2) `SegmentStore` — **landed**; (3) operator key secret mount —
  **landed 2026-09-07**. **Size:** XL (interacts with the `Disk` seam's
  fsync/durability contract). **S-03 is complete.**

- **Open: encryption key rotation (issue #1276, not built).** Unsupported;
  the replace-the-replica path in ADR 0069's decision section no longer applies
  since the cluster store shares one cluster-wide key. Plan in ADR 0069's
  2026-10-10 amendment: key id in a v2 envelope header, keyring (active +
  retired keys), gated cluster-wide key flip, background re-seal, ADR 0073
  fixture and `legacy` decoder. Interim: key change = new cluster
  (`docs/runbook/encryption-key-rotation.md`).

### S-07 Operator hardening (ADR 0060 deferred list) — landed 2026-09-07, complete

- **e. Admission webhook** validating the CRD — landed 2026-09-07: a pure,
  shared validator (`crate::validate::validate_spec`) the reconciler's own
  condition-based fallback and a new opt-in `ValidatingWebhookConfiguration`
  both call, an HTTPS webhook server in the same `animus-operator` binary
  (`--webhook-addr`/`--webhook-cert`/`--webhook-key`), and its own TLS cert
  via a generalized cert-manager `Certificate` builder (`animus-operator
  webhook-cert`) or a hand-issued `Secret` — see [ADR 0070](
  adr/0070-operator-admission-webhook.md).
- **ADR:** e got its own number, [ADR 0070](
  adr/0070-operator-admission-webhook.md), per this section's own "or a new
  number if the webhook design grows" allowance — a shared validator, a
  TLS server, two cert paths, and a static manifest was more than a
  section-in-0060 could carry cleanly. (Item b — `backupStore`/
  `segmentStore` CRD fields for the non-S3 `cluster`/`fs:`/`dir:` forms —
  landed 2026-09-06, see ADR 0060's own "Amendment (2026-09-06): S-07b"
  section; `spec.s3` already covers the `s3://...` form, ADR 0060's S-04
  PR 3 amendment. Item c — quorum-derived `PodDisruptionBudget` builder, no
  CRD field added — landed 2026-09-06, see ADR 0060's own "Amendment
  (2026-09-06): S-07c" section. Item d — `controlNodes` growth via the
  CRD, driving ADR 0037 `control/member/add` one voter at a time and a
  config-hash pod-template restart mechanism — landed 2026-09-06, see ADR
  0060's own "Amendment (2026-09-06): S-07d" section.) **This closes
  S-07's whole item list (b/c/d/e all landed).**

### S-08 S3 store credentials and large-object hardening — landed 2026-10-04, complete (PR #1175)

- **Landed** (ADR 0059's "Amendment (2026-10-04): S-08 as-built" is the
  design of record): `animus-s3` `CredentialProvider` with static, env,
  web-identity (STS `AssumeRoleWithWebIdentity`), container (ECS / EKS Pod
  Identity) and IMDSv2 sources, session-token signing and single-flight
  refresh 5 minutes before expiry; `animusd --s3-credentials` `source`
  field; operator `spec.s3.webIdentity`; virtual-hosted addressing
  (`path_style=false`); multipart upload (over 64 MiB, 16 MiB parts) and a
  `HEAD` + ranged-`GET` write-once check; `S3SegmentStore<T, E: Clock +
  Rng>` over the `Env` seam with a jittered exponential `RetryPolicy`
  (module-level lint allow removed); transport connect/request timeouts;
  `FaultyTransport` plus the `s3_fault_corpus` at `ANIMUS_S3_FAULT_SEEDS`
  (nightly 100); and the `s3-real-endpoint` CI job running the real-endpoint
  tests against RustFS (never vacuously). No durable format changed
  (ADR 0073).
- **Residuals** (accepted, documented): a lost `CreateMultipartUpload` ack
  orphans an upload id (the bucket lifecycle rule
  `AbortIncompleteMultipartUpload` reaps it); an expired token on `HEAD` is
  not detectable (no response body); operator `Secret` rotation needs a pod
  restart; `spec.s3.webIdentity` reaches combined-role pods only, like all
  of `spec.s3`; an `http://` STS endpoint is accepted as a test knob.
- **Files:** `crates/animus-s3/src/{creds,creds_prod,sigv4,client,fake,prod}.rs`,
  `crates/animus-env/src/s3_store.rs`, `crates/animusd/src/{main,lib}.rs`,
  `crates/animus-operator/src/{crd.rs,desired/}`,
  `crates/animus-test/tests/it/s3_fault_corpus.rs`, `.github/workflows/ci.yml`.

---

## 3. Core design items still proposed

### C-03 Log-only replicas (ADR 0044 phase 3) — assessed 2026-09-07: defer, not sized

- **Assessed 2026-09-07, recommendation: defer** (ADR 0044's matching
  2026-09-07 amendment has the full evidence). C-02 (heartbeat
  amortization) and C-05 (`SharedWal`) both landed and defaulted on
  2026-09-06, closing two of phase 3's three named per-group costs
  (heartbeat timers/frames, one WAL file per group) outright. The third —
  a per-tablet storage engine's idle footprint (ADR 0050) — measured at
  ~8.1 KB/engine this session (`cargo test -p animus-storage --test
  idle_engine_cost --features prod-heavy -- --ignored --nocapture`),
  under 0.4% of that test's own 2 MiB/engine gating ceiling: already
  negligible. The one unmeasured piece (per-group `RaftCore`/`RaftKvNode`
  in-memory bookkeeping and its one `drive` task, no RSS/CPU harness
  exists) is sized at roughly a day (M) to build and was not built here.
- **Not a "no," a design mismatch**: [ADR 0055](adr/0055-eventually-consistent-reads.md)
  (2026-08-23, after this ADR's original text) depends on *every* replica
  of a tablet carrying a full applied engine to serve `ConsistentRead:
  false` reads locally — the fix for v1's own "no read scaling at all"
  gap. A log-only replica, converted from an ordinary RF3 voter as phase
  3's own "asymmetric replicas" framing implies, would shrink exactly that
  read-scaling fan-out. If ever revisited, phase 3 needs re-scoping as
  extra log-only voters added *beyond* a full-copy read-serving quorum
  (RF > 3 for failure-domain spread, not a conversion of an existing
  replica), plus an ADR 0055 amendment excluding log-only members from its
  "any replica" read fan-out by construction.
- **Reopens on**: (a) the unmeasured per-group `RaftCore`/task cost, once
  measured, showing a real bite at a realistic per-node tablet density
  (hundreds to thousands of hosted groups — untested at that scale
  anywhere in this codebase); or (b) a deployment need for RF > 3 driven
  by failure-domain spread rather than read scaling. Neither holds today.
  No PRs planned. **C-17 now owns the measurement** (proposed
  thresholds for reopening this item are stated there).
- **C-17 outcome, 2026-10-04 (quiesced half), recorded in ADR 0044's C-17
  outcome amendment:**
  - At 1,000 groups/node, quiesced RSS is 22–39 KB per replica, under the
    threshold.
  - Steady CPU is nonzero (20–26 ms/s at RF1), so the "any nonzero steady
    CPU" rule **formally reopens this item**. The whole cost is one
    quiescence-unaware 250 ms apply safety poll (#1180), not the per-group
    `RaftCore` bookkeeping phase 3 would remove.
  - Recommended: fix #1180, re-run `group_density_cost`, and return this
    item to deferred if quiesced CPU then measures zero.
  - The active half (1 MB/group, 2x hot p99) waits on B-01's load
    generator.
- **Re-measured 2026-10-09 after #1207: stays deferred.** Quiesced steady CPU
  is now zero net at RF1 (1,000 and 10,000 groups; was 20 and 167 ms/s) and
  1 ms/s (one clock tick, the measurement resolution) at RF3 (was 70), and
  quiesced RSS is 22-34 KB per replica. Both quiesced thresholds are met; no
  residual per-group wake was found. Only the active half remains open
  (ADR 0044's 2026-10-09 amendment).

### C-04 Testability phases D and E (ADR 0061)

- **D1 landed 2026-09-05** (`SimCluster`, a multi-node `ClientCtx<SimEnv,
  SimRelayClient<SimEnv>>` fixture with a real fault surface, plus
  `sim_cluster_corpus`, its first cycles/durability corpus over
  `animus-test`'s `check_cycles`/`check_durability`/`check_convergence`
  oracle, depth knob `ANIMUS_SIMCLUSTER_SEEDS`; ADR 0061's 2026-09-05
  amendments). **D2 landed 2026-09-07 (both PRs)**: PR 1 put six item
  operations (`PutItem`/`DeleteItem`/`GetItem`/`BatchGetItem`/`UpdateItem`/
  `BatchWriteItem`) plus a base-table-only `Query`/`Scan` through a new
  generic `dynamo::dispatch_item_op<E, R>` core, reachable against
  `SimCluster` via `SimClusterHandle::dynamo`/`SimCluster::dynamo`
  (`animus_dynamo::wire::decode_request` in, the same production dispatch
  handlers out) — proven by a first small `sim_cluster_dynamo.rs` smoke
  (five seed-parameterized scenarios). PR 2 built the actual corpus on top:
  `sim_cluster_dynamo_corpus.rs`, the same `Recorder`/`History`/
  `check_cycles`/`check_durability`/`check_convergence` model
  `sim_cluster_corpus` uses, driven entirely through the real DynamoDB JSON
  wire (list-append via `UpdateItem`'s `list_append`, `ConsistentRead:
  true`/`false` both exercised — only `true` feeds `check_cycles`, `false`
  is checked as a prefix of the converged final state — `DeleteItem`/
  `BatchWriteItem` via their own direct probes, base-table `Query`/`Scan`
  feeding multi-key reads into the same history), an `ANIMUS_DYNAMO_
  WIRE_SEEDS` depth knob (held green at `=25`), and a `corpus-deep.yml`
  tier (ADR 0061's 2026-09-07 amendments — see the second amendment for
  the full design and the read-consistency modeling decision). GSI/LSI
  `Query`/`Scan`, `TransactWriteItems`/`TransactGetItems`, and PartiQL
  remain out of scope, named as D2's own residuals for whichever rung
  generalizes those operations next. **D3 (the `animusd` integration-suite
  migration) is in progress: PR 1 landed 2026-09-07** — a planning pass
  classified `crates/animusd/tests/`'s 120 real-socket `ProdEnv` binaries
  (524 tests); this PR converted the "B class" (base-table DynamoDB logic
  reachable through `dispatch_item_op`, ~30 tests across ten
  `tests/dynamo_*.rs` binaries plus `kind_batch_outcome.rs`) to eleven
  `SimCluster`-driven `sim_cluster_dynamo_*`/`sim_cluster_kind_batch_
  outcome` modules in `src/` (`SimCluster::dynamo_concurrent` is this PR's
  own new fixture primitive, for racing several wire requests at one key —
  see `crates/animusd/CLAUDE.md`'s Tests section for the full module list
  and what stayed on `ProdEnv`). **The roadmap's own success criterion
  above ("the `prod-liveness` job shrinks enough to drop its 2-attempt
  retry") is stale and corrected here**: `.github/workflows/ci.yml`'s own
  comments show the retry loop was already replaced by nextest sharding
  (`prod-liveness-animusd` 4 partitions, plus `prod-liveness-hammer-pair`/
  `prod-liveness-scattered`) before this rung started — there is no retry
  left to drop. D3's real goal, and the one this and future PRs measure
  against, is shrinking the real-thread tier's own test count / wall time /
  flake surface. A parallel redundancy audit folded in two more removals
  from `dynamo_wire.rs`/`dynamo_throttling.rs` whose tests duplicated
  existing sim coverage outright (see those files' own doc comments).
  **PR 2a landed 2026-09-07**: base-table DDL (`CreateTable`/`DeleteTable`/
  `ListTables`/`DescribeTable`, still without `UpdateTable` — PR 2b) is now
  drivable through `SimCluster` over the real wire, via a new `dynamo::
  dispatch_table_op<E, R>` generic core (`dispatch_item_op`'s DDL sibling)
  and two `SimCluster` fixes this PR needed to make it actually work:
  `Metadata::members` population (`SimCluster::seed_members`, closing the
  gap PR 1's own amendment named) and `ClusterEdgeState::control` widened
  from a fixed `RaftNode<ProdEnv>` to `RaftNode<E>` (restoring
  `propose_schema`'s real leader-local fast path, and for the first time
  genuinely exercising its non-leader relay branch — see `animus-env`'s new
  `Env::merge_peer` default method, added to keep one existing `animusd`
  call site compiling generically). Two real, previously-unreachable fixture
  bugs were found and fixed along the way (a member seeded `Active` was
  flipping back to `Down` within 500ms with no heartbeat loop running; two
  independent tablet-id allocators could collide once both the hand-hosted
  and wire-provisioned paths were used in the same cluster) — see ADR
  0061's 2026-09-07 "D3 PR 2a" amendment for both incidents and `docs/
  engineering-lessons.md`'s matching entries. The reconciler-hazard
  investigation this PR's own task named found a **real, deterministic,
  documented gap**, left open rather than fixed: on a cluster with more
  nodes than `MAX_REPLICATION_FACTOR` (3), the control plane's own
  (correct) `rebalance_placement` can move a wire-provisioned tablet's
  replica set out from under `SimCluster`'s own minimal tablet-hosting
  watcher, which only ever adds a newly-named replica's own hosting and
  never tears down one a rebalance dropped — genuinely split-brain-shaped,
  reachable with a plain `CreateTable`, no fault injection needed, whenever
  `node_count > 3`. Every test added by this PR stays at `node_count <= 3`
  to avoid it; a proper fix needs `SimCluster` to grow real
  `Reconciler`-shaped teardown, named as this PR's own follow-up rather
  than attempted here. **PR 2b landed 2026-09-07**: `UpdateTable`'s own
  **throughput-only** change (`BillingMode`/`ProvisionedThroughput`, ADR
  0065) is now drivable through `SimCluster` too, via a widened
  `dynamo::update_table_throughput<E, R>` and a new `UpdateTable` arm on
  `dispatch_table_op` (still deliberately narrow — a stream/index change
  stays `unsupported_by_generic_dispatch`, exactly as PR 2a left it;
  `update_table`'s own production dispatch, and its stream/index-carrying
  callees, are untouched). Five of `dynamo_throttling.rs`'s eleven tests
  moved to a new `sim_cluster_dynamo_update_table.rs` (`CreateTable`/
  `UpdateTable` provisioning and lifting a throttle limit, raising units,
  `DescribeTable`'s `BillingMode`/`ProvisionedThroughput` rendering, and
  the follower-relay regression for `MetaCommand::SetTableThroughput`); the
  other six (batch shedding, `TransactWriteItems`, a forwarded-write
  throttle check, the `/admin/metrics` counter regression, and the
  cluster-wide `cluster_settings` config-surface test) stay on `ProdEnv` —
  none is reachable through `dispatch_item_op`/`dispatch_table_op` yet, and
  the metric-counter tests specifically need real counters this fixture's
  own `sim_cluster_throttle.rs` module doc already documents as never
  incrementing under `SimCluster` (every metric-recording site gates on
  `self.data.as_ref()`). No new fixture bugs found this time — both
  `SimCluster` fixes PR 2a needed (member-liveness heartbeating, the
  tablet-id-allocator collision) were sufficient. `crates/animusd/tests/
  auto_split_min_tablets.rs` was checked and deliberately left on `ProdEnv`
  — its `UpdateTable` call feeds the real auto-split-min-tablets
  background loop and tablet-forking reconciler, neither of which
  `SimCluster` has (it hand-hosts tablets, ADR 0061 rung D1's own design
  choice), so it is real-thread-liveness-shaped, not base-table-DDL-shaped.
  **PR 3a landed 2026-09-07**: GSI/LSI `Query`/`Scan` dispatch through
  `SimCluster`, plus `CreateTable` with a declared GSI/LSI. Eight functions
  (`run_index_query`/`run_gsi_query`/`run_lsi_query`/`run_index_scan`/
  `run_gsi_scan`/`run_lsi_scan`/`paginated_kind_examine`/`paginated_kind_
  examine_one`) widened to `<E, R>` — their only `ProdEnv`-binding was the
  concrete `&ClientCtx` parameter, every callee already generic;
  `dispatch_item_op`'s `Query`/`Scan` arms now route a named index through
  them instead of rejecting it, and `dispatch_table_op`'s `CreateTable` arm
  drops its GSI/LSI rejection (`create_table`/`index_to_control` already
  mint a declared index `Active` generically, nothing to backfill at create
  time; a stream declaration is still rejected). 42 new tests across nine
  `sim_cluster_dynamo_*` sibling modules — base/LSI `Query`/`Scan` filter,
  pagination, range comparators, `ScanIndexForward`, `Select`,
  `ConsistentRead` fidelity, consumed-capacity, item-collection-metrics —
  converted from `dynamo_query_filter.rs`/`dynamo_query_pagination.rs`/
  `dynamo_query_range.rs`/`dynamo_scan_index_forward.rs`/`dynamo_
  consistent_read.rs`/`dynamo_select.rs`/`dynamo_consumed_capacity.rs`/
  `dynamo_item_collection_metrics.rs`/`dynamo_indexes.rs`. **A GSI row is
  still never materialized under `SimCluster`** (no `index_drain::
  change_consumer_loop`), pinned by a new regression
  (`sim_cluster_dynamo_table_ops.rs::gsi_query_reads_empty_under_the_
  fixture_until_the_drain_generalizes`); every GSI-data test named above
  stays on `ProdEnv`, and `cross_index_cursor_mismatch_is_rejected`'s own
  `SimCluster` version drops one of its four sub-cases for the identical
  underlying reason one level earlier (`run_gsi_query`'s own empty-page
  gate fires before cursor validation and is unconditionally true here) —
  see ADR 0061's 2026-09-07 "D3 PR 3a" amendment and `crates/animusd/
  CLAUDE.md`'s Tests section.
  **PR 3b landed 2026-09-07, closing the GSI-drain gap PR 3a left
  open**: `index_drain::drain_tablet`/`reconcile_partition` widened to
  `<E, R>` (a pure signature change — every callee was already generic;
  proven behavior-identical by running the full pre-existing real-socket
  regression net against the widened code before trimming anything), plus
  a new `SimCluster::drain_gsi` fixture helper (`sim_cluster.rs`) that
  materializes a GSI's hidden table on demand by replicating `change_
  consumer_loop`'s own per-tablet guard sequence by hand (its `is_
  quiesced()`/`Building`-child skips are structurally unreachable under
  this fixture and are documented as such rather than replicated). Flips
  PR 3a's own boundary regression (`gsi_query_reads_empty_under_the_
  fixture_until_the_drain_generalizes` → `gsi_query_materializes_rows_
  after_a_drain`) and converts every GSI-data test PR 3a had to leave on
  `ProdEnv` — 12 tests across nine sibling modules (two new: `sim_cluster_
  dynamo_documents.rs`, `sim_cluster_dynamo_schema.rs`), plus a sim twin of
  `dynamo_indexes.rs::gsi_write_then_query` that does not replace the
  original (D2 PR 1's own real-socket proof of `run_operation`'s
  independent path). Seven `tests/dynamo_*.rs` files deleted whole
  (`dynamo_query_filter.rs`/`dynamo_query_pagination.rs`/`dynamo_query_
  range.rs`/`dynamo_scan_index_forward.rs`/`dynamo_select.rs`/`dynamo_
  documents.rs`/`dynamo_update_add_delete.rs`), one trimmed (`dynamo_
  schema.rs`, one of three tests removed). A small, unplanned fixture fix
  was needed too: `SimClusterHandle::leader_index_of` used to scan only
  the hand-hosted-table bookkeeping `SimCluster::create_table_with_
  replication` populates, which every wire-created table (every table this
  PR's own tests use) never gets an entry in — fixed to scan every node id
  instead. See ADR 0061's 2026-09-07 "D3 PR 3b" amendment and `crates/
  animusd/CLAUDE.md`'s SimCluster/Tests sections.
  D3's remaining classes (`UpdateTable`'s stream/index changes, Transact,
  PartiQL, Streams, TTL, admin/console/dashboard HTTP, TLS, SigV4,
  restart-durability, wall-clock timing) remain open. The GSI-drain gap
  specifically is closed as of PR 3b.
  **D3 closed 2026-09-07** (PRs #711, #716, #717, #718, #719, plus this
  CI/docs closing PR): the real-thread `tests/*.rs` tier shrank from 120
  files/521 tests to 100 files/418 tests while the deterministic
  `SimCluster` sim tier it fed grew from 5 to 29 modules (35 to 140
  tests); CI's `prod-liveness-animusd` sharding stays at 4 partitions (a
  per-shard cold-compile floor of roughly five minutes means fewer
  partitions would raise, not lower, the max shard wall time) and the sim
  tier now runs inside `gates` instead of riding along in the real-thread
  shards. See ADR 0061's 2026-09-07 "D3 closed" amendment for the full
  before/after numbers and the residual `tests/*.rs` inventory by class.
- **D4 PR 1 landed 2026-09-07, closing issue #715**: `SimCluster` is now
  hosted by a real per-node `animus_cp_data::host::Reconciler` — the exact
  gap D3 PR 2a found and left open (a rebalanced-away replica's
  `RaftKvNode` was never torn down, genuinely split-brain-shaped for
  `node_count > MAX_REPLICATION_FACTOR`). `spawn_policy_tablet_host_loop`
  (the add-only stand-in watcher) is deleted outright; `SimCluster::
  create_table_with_replication` no longer builds a `RaftKvNode` by hand
  either — both the hand-hosted and wire-provisioned paths now provision a
  tablet (`CreateTableSchema`/`CreateTablet`/`SetTabletPolicy`) and let the
  same real reconciler discover and host it, exactly like production.
  `SimCluster::restart` reuses the same node's own `MemoryTabletEngines`
  handle across a restart rather than wiping it, mirroring `reconciler_
  corpus.rs`'s own "durable engine survives a process crash" modeling — a
  deliberate behavior change from the pre-D4 restart. Zero production
  signature changes were needed (`ClusterEdgeState::unregister_raftkv`
  already existed). The former hazard test (`reconciler_hazard_fires_
  deterministically_when_node_count_exceeds_replication`) is now `every_
  node_hosts_exactly_its_replica_set_after_rebalance`, a convergence proof
  run at the original pinned seed plus ten more; one existing DDL test
  (`create_table_issued_on_a_control_follower_relays_and_converges`) was
  bumped from 3 to 4 nodes to prove the `node_count <= 3` restriction no
  longer applies; a general "no zombie groups" invariant was added to
  `sim_cluster_corpus.rs`'s end-of-scenario checks. No existing scenario
  changed behavior — every pre-existing cell's own tablet-hosting counts
  already stayed within ADR 0029's max−min ≤ 1 balanced band, so the real
  reconciler's own rebalance pass never had anything to move for them.
  `cargo test -p animusd --lib`: 306 passed / 118.4s before this rung, 307
  passed / 113.4s after (net +1: +2 new, −1 renamed, zero regressions — wall
  time within ordinary run-to-run noise of the baseline, once the
  reconciler's own fallback poll interval was tuned from an initial 50ms to
  200ms after a corpus-level measurement — see the ADR amendment).
  What remains for D4 (PRs 2-5): auto-split's own byte trigger needs
  `auto_split_loop`'s `tokio::time` conversion to run under `SimEnv`; GC
  reclaim is already a reconciler action, awaiting only a `drop_table`
  driver reachable from this fixture; join/growth needs an add-node
  capability; the backup janitor needs `client_ctx_host.rs`'s impls
  widened. **PR 1 landed 2026-09-07, closing issue #715; PRs 2-5 remain
  pending.** See ADR 0061's matching 2026-09-07 "D4 PR 1" amendment and
  `crates/animusd/CLAUDE.md`'s own entry for the full account.
- **E1 landed 2026-09-04** (`ClusterApi`/`AdminOps` seams in
  `animus-operator`, fake-driven `controller::tests`; ADR 0061's
  2026-09-04 amendment). **E2 landed 2026-09-07**: the seven pre-existing
  one-shot mutating arms predating both U-08(i) and U-08(ii) —
  `drain`/`drain-status`/`remove`/`reconfigure`/`flush`/`compact`/
  `stream-grow` — now each have their own `admin_request` unit tests
  (happy path + the argument-error paths the parser already has, same
  shape as every test U-08 already added); all seven already built their
  request through `admin_request`, so no dispatch refactor was needed.
  `cargo test -p animus-cli` went from 61 to 78 passing (ADR 0061's
  2026-09-07 amendment).
- **ADR:** amendment notes on 0061.

### C-06 Transact/PartiQL SimCluster dispatch

- **Gap:** the two named D2 residuals — `TransactWriteItems`/
  `TransactGetItems` and `ExecuteStatement`/`BatchExecuteStatement`/
  `ExecuteTransaction` (PartiQL) — are unreachable through the generic
  `dispatch_item_op`/`dispatch_table_op` core `SimCluster` drives, so their
  own `crates/animusd/tests/` binaries stay real-socket `ProdEnv` forever
  unless a future rung generalizes them. Per the D3-closing residual
  inventory (`docs/adr/0061-*.md`), that's 6 files/32 tests for Transact
  and 2 files/37 tests for PartiQL — the largest and third-largest of
  Class D's thirteen unowned groups, and, unlike the other eight groups
  D4 left open, both were named as out-of-scope *by design* from D2 PR 1
  onward rather than newly discovered.
- **Plan:** the identical widen-to-`<E: Env, R: RelayClient>`-then-add-a-
  parallel-generic-entry-point template D3/D4 already validated four times
  (D3 PR 2a/2b/3a, D4 PR 2/5), applied to Transact's handlers/idempotency
  helpers and to new PartiQL siblings of `execute_statement`/
  `execute_transaction`/`run_batch_execute_statement`. See
  [ADR 0061](adr/0061-testability-node-crate-simulator.md)'s 2026-09-07
  "Rung F" amendment for the full account, including the two real
  wrinkles (`ensure_txn_idempotency_table`'s six wall-clock sites; the
  PartiQL write path's recursion into concrete production dispatchers,
  which forces new parallel `_as` siblings rather than a widening of
  `run_operation` itself).
- **PRs:** a seven-PR series — (1) this docs opener; (2) Transact
  groundwork (widen nine functions, convert the six wall-clock sites);
  (3) Transact reachable from `SimCluster` (`execute_item_op_as` routes
  both operations; a new `sim_cluster_dynamo_transact.rs`, ~6-8 scenarios
  including the idempotency-table bootstrap race between two first
  callers); (4) Transact in the wire corpus (`sim_cluster_dynamo_corpus.rs`
  gains a list-append `TransactWriteItems` op and a `TransactGetItems`
  probe, `ANIMUS_DYNAMO_WIRE_SEEDS=25` once); (5) PartiQL siblings
  (`execute_statement_as`/`execute_transaction_as`/
  `run_batch_execute_statement_as` over the pure lowering + generic
  dispatch, ~4 signatures); (6) PartiQL sim tests (~8-10 scenarios,
  SELECT/INSERT/UPDATE/DELETE/batch/ExecuteTransaction, plus an optional
  corpus equivalence cell); (7) docs close-out. Every production dispatch
  path (`run_operation`, `execute_statement`, `execute_transaction`,
  `run_batch_execute_statement`, `execute_one_batch_statement`) stays
  byte-identical throughout — strictly additive, parallel new paths only,
  per the D2 PR 1 lesson (`docs/engineering-lessons.md`).
- **Status:** PR 1 (docs) and PR 2 (Transact groundwork) landed
  2026-09-07. **PR 3 (Transact reachable from `SimCluster`) landed
  2026-09-07**: `dispatch_item_op` gained the two match arms, and a new
  `sim_cluster_dynamo_transact.rs` covers 7 scenarios (12 of 14 tests
  green — commit + `ConditionCheck` across two tables, cancellation
  reasons, `ClientRequestToken` idempotency, a `TransactGetItems` snapshot
  against a concurrent writer, forwarding from a non-participant node, and
  the idempotency-table bootstrap race this section's own Plan named up
  front, all with no product bug found). **One real finding**: the
  scenario proving atomic recovery after a coordinator crash
  (`coordinator_never_finished_past_prepare_recovers_atomically`) found a
  structural deadlock in `animus_node::sim_relay::SimRelayClient` (a
  shared testing primitive, a different crate) when a forwarded request's
  own handler needs a nested outbound relay call, not a bug in the
  Transact dispatch or coordinator logic itself. See ADR 0061's matching
  2026-09-07 "C-06 PR 3" amendment for the full diagnosis. **Issue #731,
  fixed 2026-09-07**: `SimRelayClient::serve_loop` now dispatches each
  inbound forwarded request onto its own task instead of awaiting it
  inline (`crates/animus-node/src/sim_relay.rs`, mirroring
  `AnimusdRelayClient`'s own one-task-per-connection shape) — confirmed
  directly: the scenario's own poll loop no longer returns the relay
  timeout text at any seed tried. **A second, distinct, pre-existing bug
  the fix itself uncovered — in `ClientCtx::txn_recover`'s non-local
  grace-check, unrelated to and unmodified by the relay fix — used to
  still block the scenario from converging; filed as issue #737 and fixed
  2026-09-07**: both `txn_recover` call sites now share one clock-read
  helper (`recovery_grace_now_ms`, `crates/animusd/src/txn_coordinator.rs`)
  that reads an absolute `env.now()` on every route, never the near-zero
  elapsed-duration read the non-local branch used to compute. `coordinator_
  crash_after_prepare_recovers_atomically_to_commit` (renamed from
  `coordinator_never_finished_past_prepare_recovers_atomically`) and its
  `_over_seeds` sibling are un-ignored and green at the pinned seed
  `0xC06F_0007` (= `3228499975`) and the five-seed loop. See ADR 0061's
  "#731 closed" and "#737 closed" addenda and `docs/engineering-lessons.md`'s
  matching entries. Both issues #731 and #737 are now closed. **PR 4
  (Transact in the wire corpus) landed 2026-09-08**: `sim_cluster_dynamo_
  corpus.rs`'s randomized op mix gained `TransactWriteItems` (two owned
  keys, `Update`+`list_append`, plus an always-passing `ConditionCheck`,
  sometimes tokened) and `TransactGetItems` (any two keys, always feeding
  the shared history — real DynamoDB gives it no `ConsistentRead`), riding
  the identical 8-cell fault matrix every other op already does; atomicity
  is checked by construction (both appends enter history as one atomic
  entry) and isolation with single-item ops falls out of the shared
  history for free. A dedicated deterministic probe
  (`run_transact_probe`) proves the two shapes the randomized workload
  can't safely produce: a genuinely failing `ConditionCheck` (all-or-
  nothing) and `ClientRequestToken` idempotency/mismatch. **Three real
  `SimCluster`/`ClientCtx` fixture bugs found and fixed, all classified
  (b) — a fixture/model gap, never a defect in the transact protocol**:
  (A) a stale `SimClusterHandle::replicas_of` snapshot going stale the
  moment a tokened transact write's idempotency-table bootstrap shifts
  global tablet rebalance, fixed via a live `hosted_tablets`-backed
  `live_replicas` query; (B) a same-tablet ("self-transaction") abandoned
  transact write permanently masked under `local_get`'s raw-peek
  semantics with no resolver loop in this fixture, fixed by issuing one
  covering `TransactGetItems` after drain (`force_resolve_all_keys`,
  which resolves a local intent the same way `TransactGetItems`'s own
  read path resolves a foreign one); (C) `SimCluster::restart` never
  updating a restarted node's own `ClusterEdgeState::control` registry,
  permanently breaking that node's `propose_schema` fast path for any
  *new* schema after a restart — fixed via a new `replace_control` (not
  `register_control`, which only appends and, tried first, left the
  identical scenario failing with a stale handle shadowing the fresh one).
  See `sim_cluster_dynamo_corpus.rs`'s own new "Corpus-fixture findings"
  module-doc section for the full account of each, including the exact
  seeds. **A resource-scale finding was filed here as "not fixed, not
  investigated further"; it has since been root-caused and fixed by PR
  #753, outside this PR's own scope at the time.** The OOM was never
  glibc allocator retention (this PR's own original framing) — it was a
  genuine per-test reference-cycle leak in `animus-sim`'s task queue plus a
  second, independent one in `animus-node`'s `SimRelayClient` handler slot,
  both fixed 2026-09-08 (PR #753) ahead of PR 6's own full-suite gate,
  which depended on them. See ADR 0061's two 2026-09-08 leak-fix
  amendments and this section's own PR 7 close-out below for the fix and
  its measured numbers. **PR 5 (PartiQL siblings) landed 2026-09-08**:
  four new `<E: Env, R: RelayClient>`-generic siblings —
  `execute_statement_as`/`execute_transaction_as`/
  `run_batch_execute_statement_as`/`execute_one_batch_statement_as` — plus
  three new `dispatch_item_op` match arms routing
  `ExecuteStatement`/`BatchExecuteStatement`/`ExecuteTransaction` to them.
  `run_operation`, `execute_statement`, `execute_transaction`,
  `run_batch_execute_statement`, and `execute_one_batch_statement` stayed
  byte-identical throughout (confirmed by the unmodified 37-test
  `dynamo_partiql.rs`/`dynamo_execute_transaction.rs` real-socket suite
  staying green against the widened code). A second mutual-recursion
  cycle, distinct from `execute_statement`'s own pre-existing one, was
  found by the compiler once `dispatch_item_op` gained its new
  `ExecuteStatement` arm — closed with one `Box::pin` in the new
  `dispatch_lowered_write_as` helper. A new `sim_cluster_dynamo_partiql.rs`
  covers 5 reachability scenarios (10 tests): `INSERT` then `SELECT`,
  `UPDATE`/`DELETE` with `RETURNING`, a mixed `BatchExecuteStatement`
  running in order, an `ExecuteTransaction` commit across two tables, and
  a condition-failed cancel — each issued from a non-leader node. No
  product bug found. See ADR 0061's matching 2026-09-08 "Rung F, PR 5"
  amendment for the full account. **PR 6 (PartiQL sim tests) landed
  2026-09-08**: 27 more `SimCluster` siblings, one per named real-socket
  LOGIC test in `dynamo_partiql.rs`/`dynamo_execute_transaction.rs`
  (statement semantics, error mapping, pagination shape, index routing,
  cancellation reasons), each issued from a non-leader node of a 3-node
  RF3 `SimCluster` with an `_over_seeds` sibling at 5 seeds (54 tests
  total) — pure test authorship over PR 5's own dispatch, no new
  `dynamo.rs` mechanism. No product bug found; the real-socket 37-test
  suite stays untouched and green throughout. Deliberately not converted:
  `throttled_table_throttles_a_partiql_insert` (throttle-window timing),
  two tests already subsumed by PR 5's own scenarios (`insert_then_
  select_sees_it`, `delete_with_returning_all_old`), and every
  `batch_execute_statement_*`/`delete_*` test beyond PR 5's own scenario
  (c) — not named in this PR's own candidate list, left for a future pass.
  See ADR 0061's matching 2026-09-08 "Rung F, PR 6" amendment for the full
  account.

  **PR 7 (this docs close-out) landed 2026-09-08, closing C-06.** The full
  seven-PR series: PR 1 docs opener (#728); PR 2 Transact groundwork
  (#729); PR 3 Transact reachable from `SimCluster` (#732), which surfaced
  and closed two issues of its own — the `SimRelayClient` nested-relay
  deadlock (#731, fixed by #738) and `txn_recover`'s non-local grace-check
  wall-clock bug (#737, fixed by #740); PR 4 Transact in the wire corpus
  (#748); PR 5 PartiQL siblings (#750); PR 6 PartiQL sim tests (#756); PR 7
  this close-out. Across PRs 3-6, `cargo test -p animusd --lib` grew from
  353 passed (pre-PR-3 baseline) to 438 passed / 3 ignored (post-PR-6),
  entirely additive `SimCluster` coverage with zero regressions at any
  step. Every production dispatch path (`run_operation`, `execute_
  statement`, `execute_transaction`, `run_batch_execute_statement`,
  `execute_one_batch_statement`) stayed byte-identical throughout, per this
  section's own non-goals — confirmed the whole way by running the
  unmodified real-socket suites against the widened code.

  **`crates/animusd/tests/dynamo_partiql.rs` and `dynamo_execute_
  transaction.rs` are kept in full, not trimmed or deleted.** They remain
  the `ProdEnv` proof that `run_operation`'s own production dispatch path —
  never replaced, only paralleled by the new generic siblings — actually
  matches what the generic `SimCluster` siblings exercise; deleting them
  would leave the byte-identical claim above unverifiable on every future
  change. This mirrors D3 PR 3b's own decision to keep `dynamo_indexes.
  rs::gsi_write_then_query` whole rather than convert or delete it. See ADR
  0061's "Rung F closed" amendment for the full account.

  **What remains unowned after C-06**, per the D3-closing residual
  inventory (`crates/animusd/CLAUDE.md`'s Tests section) with Transact and
  PartiQL now removed from it: admin/console/dashboard HTTP (closed in
  turn by C-08, 2026-09-08 — see that entry below), Streams
  (closed in turn by C-07, 2026-09-08 — see that entry below), TTL, the
  control/data role split, `--config` bring-up, index DDL beyond plain
  `CreateTable`, node assembly/raw `ClientRequest`, and the throttle-metric
  counters. None of the other seven groups has a rung against it today.
- **ADR:** [0061](adr/0061-testability-node-crate-simulator.md) — the
  2026-09-07 "Rung F" amendment (see its 2026-09-08 "Rung F, PR 4"/"Rung F,
  PR 5"/"Rung F, PR 6" addenda for PR 4/5/6's own accounts, and its "Rung F
  closed" amendment for PR 7's own close-out).
- **Size:** L (seven PRs, two real production functions' worth of
  `ProdEnv`-only surface to widen plus two new fault-injecting sim
  suites).
- **Depends:** C-04 (closed 2026-09-07 — D4 PR 1's real per-node
  `Reconciler` and D3's `dispatch_item_op`/`dispatch_table_op` cores are
  both load-bearing prerequisites this rung builds directly on).
- **Status (2026-09-08):** closed. All seven PRs landed; see the PR 7
  close-out above for the full accounting.

### C-07 Streams SimCluster dispatch

- **Gap:** Streams is the residual the D3-closing inventory and the C-06
  close-out both name as next in line — the largest remaining unowned
  group after admin/console/dashboard HTTP. A read-only pass over this
  tree finds four real-socket `crates/animusd/tests/*.rs` files touching
  it: `dynamo_streams.rs` (15 tests), `stream_janitor.rs` (11 tests),
  `console_stream.rs` (4 tests), and `stream_backfill_seed_filter.rs` (2
  tests). The D3-closing inventory's own "Streams (3/28)" figure is three
  of these four (`dynamo_streams.rs` + `stream_janitor.rs` +
  `stream_backfill_seed_filter.rs` = 28); `console_stream.rs`'s 4 tests
  are already filed under the separate admin/console/dashboard HTTP
  group. `tests/streams_e2e.rs` (12 tests) is explicitly out of scope
  throughout — frozen behind the open flake issue #298 (joined by #745
  for this file), owned by whichever agent/issue closes those, never this
  series.
- **Plan:** the identical widen-to-`<E: Env, R: RelayClient>`-then-add-a-
  parallel-generic-entry-point template D3/D4/C-06 already validated five
  times, applied to `dynamo_streams.rs`'s eight read-path functions, the
  stream-only `UpdateTable` sub-arm of `dispatch_table_op`, on-demand
  shard sealing, and the segment janitor's tick/loop. The key reachability
  finding: `dynamo.rs::execute_routed_as` forks on the `X-Amz-Target`
  prefix *before* decoding into an `Operation` at all, so the generic
  `execute_item_op_as`/`dispatch_item_op` core `SimCluster` already drives
  can never reach a `DynamoDBStreams_20120810.*` target — a parallel
  `dynamo_streams::execute_streams_op_as`/`SimClusterHandle::
  dynamo_streams` pair is needed, mirroring the existing
  `SimClusterHandle::dynamo`. See
  [ADR 0061](adr/0061-testability-node-crate-simulator.md)'s 2026-09-08
  "Rung G" amendment for the full account, including the precise
  file/function blockers and the per-file scenario disposition (what
  converts, what stays `ProdEnv` and why).
- **PRs:** a six-PR series — (1) this docs opener; (2) groundwork (widen
  `disable_stream`, a stream-only `UpdateTable` arm on
  `dispatch_table_op`, `SegmentStoreHandle::S3` over a shared
  `SimSegmentStore` in `SimCluster`, a new `SimCluster::
  drive_stream_seal(node)`); (3) the Streams read API reachable (widen
  `dynamo_streams.rs`'s eight functions, `execute_streams_op_as` +
  `SimClusterHandle::dynamo_streams`, a new `sim_cluster_dynamo_
  streams.rs` with ~8 scenarios); (4) `dynamo_streams.rs`'s 12
  sim-convertible tests converted to `sim_cluster_dynamo_streams*.rs`
  siblings, source trimmed to the two that stay `ProdEnv`; (5) the
  segment janitor widened to `<E, R>` and spawned unconditionally under
  `SimCluster` (the D4 PR 5 backup-janitor shape), covered by
  `SimCluster`'s own `Drop`/`restart` shutdown path per issue #753, a new
  `sim_cluster_stream_janitor.rs` with ~9 scenarios; (6) docs close-out.
  Every production dispatch path (`execute_routed_as`, `execute_as`,
  `run_operation`, `dynamo_streams::execute_as`) stays byte-identical
  throughout — strictly additive, parallel new paths only, per the D2
  PR 1 lesson (`docs/engineering-lessons.md`).
- **Size:** M (six PRs, one real production dispatcher's worth of
  `ProdEnv`-only surface to widen plus two new fault-injecting sim
  suites).
- **Depends:** C-04 (closed), C-06 (closed) — the D3/D4 generic dispatch
  cores this rung builds directly on, plus C-06's own Transact widening,
  which is what makes `dynamo_streams.rs`'s Transact-on-a-streamed-table
  pair convertible at all.
- **Status (2026-09-08):** closed. All six PRs landed (#758-#762, plus
  PR 6). `dynamo_streams.rs` (15 tests: 12 converted, 3 kept `ProdEnv`)
  and `stream_janitor.rs` (11 tests: 9 converted, 2 kept `ProdEnv`) are
  both closed — the Streams read API, stream enable/disable, on-demand
  shard sealing, and the segment janitor's two-phase retention sweep are
  all `SimCluster`-reachable, 26 tests converted across two new modules
  (`sim_cluster_dynamo_streams.rs`, `sim_cluster_stream_janitor.rs`).
  `stream_backfill_seed_filter.rs` (2 tests, filed under the separate
  "index DDL beyond plain `CreateTable`" residual) and `console_stream.rs`
  (4 tests, filed under admin/console/dashboard HTTP) were never this
  rung's to claim and stay `ProdEnv`, unaffected; `tests/streams_e2e.rs`
  (12 tests) stayed untouched throughout, frozen behind #298/#745. Two
  in-scope findings along the way, both scenario/fixture-local (not
  product bugs beyond the first, and both already recorded in
  `docs/engineering-lessons.md`): `index_drain::seal_now`'s commit-wait
  poll read the real wall clock despite an already-`<E, R>`-generic
  signature (fixed, `pitr_seal_now`'s identical twin left as a documented
  open gap for a future rung); and a `SimCluster` op call's fixed 12s
  `OP_BUDGET` advance can retire a short-retention row before an
  immediately-after-the-call assertion runs (fixed scenario-locally by
  widening retention past the budget). What remains unowned after C-07:
  admin/console/dashboard HTTP (closed in turn by C-08, 2026-09-08 — see
  that entry below), TTL, the control/data role split, `--config`
  bring-up, index DDL beyond plain `CreateTable`, node assembly/raw
  `ClientRequest`, and the throttle-metric counters — six groups, none
  with a rung against it today. See ADR 0061's "Rung G closed" amendment
  for the full account.

---

### C-08 admin/console/dashboard HTTP SimCluster dispatch

- **Gap:** admin/console/dashboard HTTP is the residual every rung back
  through the D3-closing inventory has named as "the largest remaining
  unowned group" without claiming it — C-07's own close-out names it next
  in line. A read-only pass over this tree finds ten real-socket
  `crates/animusd/tests/*.rs` files touching it: `admin_endpoint.rs` (23
  tests), `dashboard_endpoint.rs` (16), `console_endpoint.rs` (3),
  `console_create_table.rs` (4), `console_items.rs` (4), `console_
  stream.rs` (4), `console_table_config.rs` (9), `console_tables.rs` (1),
  `metrics_endpoint.rs` (1), `system_table.rs` (2) — 67 tests total,
  counts taken directly with `grep -c '#\[tokio::test' <file>`. This
  matches the D3-closing residual inventory's own "admin/console/dashboard
  HTTP (10/66)" figure to within one test — a pre-existing minor staleness
  in that older count, not something this entry's own grep-verified
  numbers propagate. `console_stream.rs`'s four tests are counted here,
  not under Streams, per C-07's own opener. `control_membership_admin.rs`
  (12 tests) is a genuine control-plane role-split bring-up and is filed
  under the separate "control/data role split" residual, not this group.
- **Plan:** the identical widen-to-`<E: Env, R: RelayClient>`-then-add-a-
  parallel-generic-entry-point template D3/D4/C-06/C-07 already validated
  six times, applied to `impl AdminHost for ClientCtx`'s ~30 handlers and
  `impl ConsoleBackend for ClientCtx`'s 14 methods. The key finding: both
  impls are already mostly pure signature widening — `ClientCtx<E, R>`'s
  own field types (`ClusterEdgeState<E>`, `ControlHandle<E, R>`,
  `SharedEngine<E>`) and most of the methods they call have been generic
  since ADR 0061 rung C5, so `crates/animus-node/CLAUDE.md`'s "hardcoded
  to `ProdEnv`" note describing an earlier rung is now stale (corrected by
  this entry's own PR 1). The remaining gaps: three `tokio::time`
  commit-wait loops in the credential handlers plus one in the seed
  handler (convert to `ctx.env`); no generic sibling of `execute_routed_
  as` exists yet, since `ConsoleBackend` calls the concrete `execute_
  routed` (add `execute_routed_as_generic`); and `dispatch_table_op`'s
  `UpdateTable` arm has no sub-arm for an index change (out of scope,
  filed under "index DDL beyond plain `CreateTable`", the same call C-07
  made for `stream_backfill_seed_filter.rs`). See
  [ADR 0061](adr/0061-testability-node-crate-simulator.md)'s 2026-09-08
  "Rung H" amendment for the full account, including the precise
  file/line blockers and the per-PR gate lines.
- **PRs:** an eight-PR series — (1) this docs opener; (2) groundwork
  (widen `AdminHost`/`ConsoleBackend` impls, fix the four `tokio::time`
  sites, add `execute_routed_as_generic`, add `SimCluster::admin`/
  `console`); **(3) console reachable + first siblings — landed
  2026-09-08** (`console_tables.rs`,
  `console_create_table.rs`, `console_items.rs` converted whole and
  deleted; `console_endpoint.rs`'s own three tests stay `ProdEnv`, with a
  new tenth scenario covering its JSON-routing/error-mapping tail);
  **(4) `console_stream.rs` + `console_table_config.rs` siblings — landed
  2026-09-08** (3 of `console_stream.rs`'s 4 tests, 5 of `console_table_
  config.rs`'s 9 — see the Status bullet below for the full disposition);
  **(5) admin dispatch pure observers — landed 2026-09-08** (`sim_cluster_
  admin.rs`, 7 scenarios/14 tests; `system_table.rs`/`metrics_endpoint.rs`
  stay `ProdEnv` whole); **(6) admin
  mutating actions — landed 2026-09-08** (8 of `admin_endpoint.rs`'s
  remaining 12 tests converted into a new `sim_cluster_admin_actions.rs`;
  the other 4 stay `ProdEnv` — see the Status bullet below for the full
  disposition); **(7) `dashboard_endpoint.rs`
  siblings + `console_endpoint.rs` close-out — landed** (12 of `dashboard_
  endpoint.rs`'s 16 tests converted into a new `sim_cluster_dashboard.rs`,
  12 scenarios/23 tests; `console_endpoint.rs` needed no change — its own
  three tests already reached their final `ProdEnv` disposition in PR 3 —
  see the Status bullet below for the full account); (8) docs close-out. Every production
  dispatch path (`admin::dispatch`, `console::route`, `execute_routed`,
  `execute_routed_as`, `execute_as`) stays byte-identical throughout —
  strictly additive, parallel new paths only, per the D2 PR 1 lesson
  (`docs/engineering-lessons.md`).
- **Size:** L (eight PRs, two production dispatch implementations' worth
  of `ProdEnv`-only surface to widen plus new fault-injecting sim suites
  across admin and console).
- **Depends:** C-04 (closed), C-06 (closed), C-07 (closed) — the D3/D4
  generic dispatch cores this rung builds directly on, plus rung C5's own
  widening of `ClientCtx`'s field types, which is what makes this rung
  mostly signature widening rather than new mechanism.
- **Status (2026-09-08):** closed. All eight PRs landed: #764 (PR 1,
  docs opener), #765 (PR 2, groundwork — corrected the same day in
  review), #766 (PR 3, console reachable + first siblings), #767 (PR 4,
  `console_stream.rs`/`console_table_config.rs` siblings), #773 (PR 5,
  admin dispatch pure observers), #776 (PR 6, admin dispatch mutating
  actions), #777 (PR 7, `dashboard_endpoint.rs` siblings + `console_
  endpoint.rs` close-out — landed ahead of PR 6 in the series' own
  numeric order, since it depended only on PR 2's groundwork), and this
  entry's own PR 8 (docs close-out). 42 of the ten files' 67 real-socket
  tests now have a deterministic `SimCluster` sibling across six new
  modules (`sim_cluster_console.rs`, `sim_cluster_console_stream.rs`,
  `sim_cluster_console_table_config.rs`, `sim_cluster_admin.rs`,
  `sim_cluster_admin_actions.rs`, `sim_cluster_dashboard.rs`; 89 tests
  with `_over_seeds`); `console_tables.rs`/`console_create_table.rs`/
  `console_items.rs` are deleted whole. The remaining 25 tests stay
  `ProdEnv` with a documented reason each — real HTTP framing (class C,
  permanent), a genuine control-only/data-only role split, real-thread
  election timing (class A, permanent), the TTL-reaper-loop gap, blocker
  (d)'s GSI/LSI index-DDL gap, the `UpdateContinuousBackups`/PITR gap, the
  ADR 0038 control-storage mirror gap, and a `MemoryEngine`-has-no-LSM-
  concept gap — none silently dropped. PR 2's first cut widened `impl
  AdminHost for ClientCtx`/`impl ConsoleBackend for ClientCtx` **in
  place**, which silently narrowed every production caller of those
  traits to whatever the generic dispatch core covers rather than adding
  a parallel path; corrected the same day with a `GenericAdminHost<E,
  R>`/`GenericConsoleBackend<E, R>` newtype pair that keeps both impls
  concrete and production-only. Two further real, previously-latent seam
  bugs were found and fixed along the way: a shared `MetricsHandle::
  noop()` sink corrupting `/admin/metrics`'s `is_leader` gauge
  cluster-wide (PR 5), and `ClientCtx::admin_transfer_control_leadership`'s
  commit-wait loop still reading the real clock despite an already-generic
  signature (PR 6, the third recorded recurrence of that lesson).
  `cargo test -p animusd --lib sim_cluster` ran 317 → 337 (PR 3) → 353
  (PR 4) → 367 (PR 5) → 383 (PR 6) → **406 passed, 0 failed, 2 ignored**
  (#777, 752.46s, anchored-sampler RSS first ~99 MB / peak ~816 MB / last
  ~133 MB) — a real, confirmed gate run: #777's own Phase B rebased its
  design (written source-only after an earlier attempt was lost to a
  container rebuild) onto PR 6's landed commit and ran every gate for
  real, in the main tree, with no product or scenario-authoring bug
  found. What remains unowned
  after C-08: TTL, the control/data role split, `--config` bring-up,
  index DDL beyond plain `CreateTable`, node assembly/raw `ClientRequest`,
  and the throttle-metric counters — six groups, none with a rung against
  it today. See ADR 0061's "Rung H closed" amendment for the full
  per-test residue table, the in-scope findings, and an advisory
  recommendation for the next rung; `crates/animusd/CLAUDE.md`'s matching
  "C-08 closed" appendix for the crate-level pointer.

---

### C-09 TTL reaper SimCluster dispatch

- **Problem:** the DynamoDB-style TTL reaper (ADR 0051) is only provable
  over `ProdEnv`'s real wall clock today — `tests/dynamo_ttl.rs`'s 9
  real-socket tests, plus one residue test apiece in `admin_endpoint.rs`
  and `console_stream.rs` whose own doc comments already say why: "no
  primitive drives `animusd::ttl_reaper::ttl_reaper_loop` under `SimEnv`."
  This is the `TTL (1/9)` entry in C-08's own "what remains unowned"
  residual list, and the one Rung H's own close-out recommended tackling
  first of the six groups it left behind.
- **What:** the identical widen-then-add-a-generic-entry-point template
  D3/D4/C-06/C-07/C-08 have already validated, applied to the smallest
  remaining surface in the sequence: `animus_node::ttl_reaper::
  ttl_reaper_loop` is **already** `<E: Env, H: TtlScanHost +
  TtlReaperProgressHost>`-generic (rung C2); the one concrete surface left
  to widen is `crates/animusd/src/ttl_reaper.rs`'s thin wrapper plus
  `impl TtlReaperProgressHost for ClientCtx` in `client_ctx_host.rs:98`
  (`TtlScanHost` is already `<E, R>`-generic there, D4 PR 5). `SimCluster`
  gets an always-on per-node TTL-reaper spawn at a 200ms sim interval,
  beside the segment/backup janitors it already spawns the same way, plus
  a `drive_ttl_sweep` convenience mirroring `drive_stream_seal`. See
  [ADR 0061](adr/0061-testability-node-crate-simulator.md)'s 2026-09-08
  "Rung I (post-C-08)" amendment for the full grep-verified ground truth,
  the file/line anchors, the 11-test unlock table, and the per-PR gates.
- **ADR:** [0061](adr/0061-testability-node-crate-simulator.md) (rung I,
  open), [0051](adr/0051-dynamodb-ttl.md) (the reaper itself).
- **Size:** S, 4-5 PRs — the smallest rung in the F-through-I sequence, no
  new capability trait/newtype/store concept, since the reaper loop is
  already generic.
- **Depends:** C-08 (closed) — this rung is C-08's own close-out
  recommendation, stacked directly on it.
- **Status (2026-09-09):** closed — PR 1 (docs opener), PR 2 (groundwork:
  `TtlReaperProgressHost`/the `ttl_reaper.rs` wrapper widened to `<E: Env,
  R: RelayClient>`, `SimCluster`'s always-on per-node reaper spawn at a
  200ms sim interval, `SimCluster::drive_ttl_sweep`, and the first
  `sim_cluster_ttl.rs` smoke pair), and PR 3 (`sim_cluster_ttl.rs` extended
  with 5 more scenarios, 5/8 of the remaining `tests/dynamo_ttl.rs` tests —
  three stay real-socket: `expired_item_is_still_readable_immediately`
  (the fixture's `OP_BUDGET`-per-call granularity cannot suppress the
  always-on reaper for even one wire round trip), and
  `update_time_to_live_enable_and_disable_round_trip`/`disable_with_a_
  mismatched_attribute_name_is_rejected` (both need `DescribeTimeToLive`,
  which has no arm in `dynamo::dispatch_item_op` yet — a
  `crates/animusd/src/dynamo.rs` gap outside this PR's edit scope, not a
  scenario-design defect) landed, 420 `sim_cluster` tests green, then PR 4
  (admin/console residue: `sim_cluster_admin.rs::admin_ttl_reports_reaper_
  progress_and_ttl_tables` and `sim_cluster_console_stream.rs::ttl_
  deletion_carries_the_service_user_identity_through_the_console`,
  replacing their real-socket originals — `tests/admin_endpoint.rs` down
  to 9 tests, `tests/console_stream.rs` deleted whole) landed, 424
  `sim_cluster` tests green, and finally PR 5 (`crates/animusd/src/
  dynamo.rs` widened — `describe_time_to_live` to `<E: Env, R:
  RelayClient>`, plus a `DescribeTimeToLive` arm on `dispatch_item_op` —
  closing that exact gap; `sim_cluster_ttl.rs` gains scenarios (c)/(d)
  restored from PR 3's own reverted first draft; `tests/dynamo_ttl.rs`
  trimmed to its one true residual, `expired_item_is_still_readable_
  immediately`) landed — a code PR rather than the docs-only close-out
  PR 1's own plan had originally named for this slot (see ADR 0061's "Rung
  I, PR 5" amendment's own scope note). This rung's own `Tests unlocked`
  table predicted **zero** residue after this rung, and both PR 4 and PR 5
  confirm it: nothing TTL-related is left in `tests/*.rs`, and
  `DescribeTimeToLive` now dispatches under `SimCluster` the same as every
  other TTL operation. **Closed 2026-09-09** by PR 6, the docs-only
  close-out PR 5 displaced (this ADR's own scope note above) — no source,
  test, or `Cargo` change; `cargo test -p animusd --lib sim_cluster` ran
  406 → 408 → 420 → 424 → **428 passed, 0 failed, 2 ignored** across the
  rung, with exactly one permanent residual left anywhere in `tests/*.rs`:
  `dynamo_ttl.rs::expired_item_is_still_readable_immediately` (the
  fixture's fixed 12s per-op budget outruns even a single wire call
  against the always-on 200ms reaper, so the "expired but not yet reaped"
  state this test asserts can never be observed through it). See ADR
  0061's "Rung I, PR 3", "Rung I, PR 4", "Rung I, PR 5", and "Rung I
  closed" amendments and `crates/animusd/CLAUDE.md`'s matching
  consolidated TTL section for the full record.

---

### C-10 index DDL beyond plain `CreateTable` SimCluster dispatch

- **Problem:** `dispatch_table_op`'s `UpdateTable` arm rejects any call
  carrying an index change (`unsupported_by_generic_dispatch`), so adding
  or dropping a GSI on an already-populated table is provable only over
  `ProdEnv`'s real wire today. This is blocker (d) named by both C-08's
  and C-09's own close-outs — the largest of the five groups left unowned
  after C-09 (TTL closed), and the only one of the five with a rung
  against it as of this entry.
- **What:** the same widen-then-add-a-generic-entry-point template every
  rung since D3 has already validated, applied to `dispatch_table_op`'s
  one remaining gap. `create_index`/`drop_index`/`set_index_status`/
  `drop_table_index` (`crates/animusd/src/dynamo.rs`) widen to `<E: Env,
  R: RelayClient>` — every `ClientCtx` method they call is already
  generic, so this is pure signature/clock-call surgery, no new
  capability. `index_drain::drain_tablet`/`reconcile_partition`/
  `gsi_caught_up` (the GSI **drain** side) are already generic since D3 PR
  3b; `animus_node::index_backfill::index_backfill_loop` (the backfill
  **completion aggregator**) is already fully generic and its host trait
  (`ControlLeaderHost`) is already implemented generically for
  `ClientCtx` — only its 18-line `animusd` wrapper is concrete, the
  smallest lift in the whole series. The backfill **seeder**
  (`index_drain::backfill_seed_tick`/`advance_backfill_cursor`/
  `seed_change_log_record`) stays concrete and needs its own new
  `SimCluster::drive_backfill_seed(node, table)` primitive, mirroring
  `drain_gsi`'s existing shape, since `SimCluster` never spawns
  `change_consumer_loop` (the real loop these three run inside). The
  console's `add_gsi`/`drop_gsi` already route through
  `execute_routed_as_generic`, so no console/`lib.rs` change is needed
  once the `UpdateTable` index sub-arm lands. Three files
  (`dynamo_index_scan.rs`, `index_backfill.rs`, `dynamo_index_writes.rs`)
  stay frozen behind open flake issues #418/#592/#610 and are untouched
  by this series; `console_table_config.rs`'s PITR test is a separate,
  out-of-scope residual. See [ADR 0061](adr/0061-testability-node-crate-simulator.md)'s
  2026-09-09 "Rung J (post-C-09)" amendment for the full grep-verified
  ground truth, the file/line anchors, the per-file test-unlock table,
  and the 7-PR plan with gates.
- **ADR:** [0061](adr/0061-testability-node-crate-simulator.md) (rung J,
  open), [0045](adr/0045-updatetable-gsi-backfill.md) (the GSI
  add/drop-on-populated-table lifecycle and backfill mechanism itself).
- **Size:** M, 7 PRs — PR 1 this docs opener; PR 2 groundwork (the four
  `dynamo.rs` functions, the `dispatch_table_op` sub-arm, the
  `index_backfill` wrapper, the three `index_drain` seeder functions, the
  always-on `SimCluster` `index_backfill_loop` spawn, and
  `drive_backfill_seed`); PR 3
  `sim_cluster_dynamo_update_table_index.rs` (9 tests, 3 files deleted);
  PR 4 `sim_cluster_backfill_seeder.rs` (4 of 5 scenarios converted, 8
  tests with their `_over_seeds` siblings; `split_during_backfill_
  converges_with_correct_final_gsi` licensed to stay `ProdEnv` and did —
  `SimCluster` has no per-tick driver loop to hand-interleave three
  primitives against with no way, offline, to verify convergence); PR 5
  `sim_cluster_stream_backfill_seed_filter.rs` (2 tests); PR 6 console
  residue into `sim_cluster_console_table_config.rs` (3 tests,
  `console_table_config.rs` trimmed to its 1 out-of-scope PITR test); PR
  7 docs close-out.
- **Depends:** C-09 (closed) — the next unowned residual group per C-08's
  and C-09's own close-outs, sequenced by the maintainer 2026-09-08.
- **Status (2026-09-09):** closed — PR 1 (docs opener), PR 2 (groundwork:
  the four `dynamo.rs` functions and the `index_drain` seeder trio widened,
  the `UpdateTable` index sub-arm, the always-on `index_backfill_loop`
  spawn, `drive_backfill_seed`, a fourth `tokio::time`-body-in-an-already-
  generic-signature fix in `clear_backfill_cursor`), PR 3
  (`sim_cluster_dynamo_update_table_index.rs`, 9 tests from
  `update_table_create_index.rs`/`update_table_drop_index.rs`/
  `dynamo_gsi_drain.rs`, all three files deleted whole), PR 4
  (`sim_cluster_backfill_seeder.rs`, 4 of `tests/backfill_seeder.rs`'s 5
  scenarios converted, `split_during_backfill_converges_with_correct_
  final_gsi` kept `ProdEnv` per its own license, `restart` now respawns
  `index_backfill::index_backfill_loop`), PR 5
  (`sim_cluster_stream_backfill_seed_filter.rs`, 2 tests, 1 file deleted
  whole), PR 6 (`sim_cluster_console_table_config.rs`, 3 GSI-DDL scenarios
  converted, `console_table_config.rs` trimmed to its 1 out-of-scope PITR
  test) all landed. `cargo test -p animusd --lib sim_cluster` ran 428 → 432
  → 450 → 458 → 462 → **468 passed, 0 failed, 2 ignored**. **Closed
  2026-09-09** by PR 7, the docs-only close-out — no source, test, or
  `Cargo` change. Final residue: 16 tests (the three frozen files'
  14 tests — `dynamo_index_scan.rs` #418, `index_backfill.rs` #592,
  `dynamo_index_writes.rs` #610, untouched throughout — plus
  `backfill_seeder.rs`'s one licensed residual and `console_table_config.rs`'s
  one pre-excluded PITR residual), one more than the opener's own 15-test
  prediction — a stated, pre-licensed deviation (the opener's own per-file
  table already flagged `split_during_backfill`'s possible non-convergence),
  not a new blocker. See ADR 0061's "Rung J" amendments (PR 2 through "Rung
  J closed") and `crates/animusd/CLAUDE.md`'s matching consolidated index-DDL
  section for the full record.

---

### C-11 throttle-metric counters `SimCluster` dispatch

- **Problem:** per-table throttle-metric counters (ADR 0065's throttling
  mechanism's own observability surface) are provable only over `ProdEnv`
  today — the smallest of the four groups left unowned after C-10 (1
  file/6 tests per the D3-closing class-D breakdown, unchanged since). The
  group's own documented blocker (the claim that `SimCluster`'s nodes
  carry no metrics sink) turned out stale on inspection: they have carried
  a real one since rung D2 PR 1.
- **What:** `dynamo::kind_write_item_at_leader`/`run_transact`/
  `dispatch_item_op` and the read-path precharge site are all already
  generic and already increment `Metric::ThrottledWrites`/`ThrottledReads`
  via `ctx.data().raftkv_metrics`/`data.raftkv_metrics` — zero production
  signature changes needed, this rung's own distinguishing property.
  4 PRs: PR 1 the docs opener (also corrects the first two of the stale
  claim's three copies — the module docs saying the counters never
  increment under `SimCluster`); PR 2 `sim_cluster_dynamo_throttle.rs`
  converting the four wire-shape tests (`BatchWriteItem`/`BatchGetItem`
  shedding, `TransactWriteItems` cancellation, a forwarded-write throttle
  check), each calling `SimCluster::set_throttle_defaults_all` before the
  burst that trips the limit — `tests/dynamo_throttling.rs` stayed
  untrimmed until PR 3; PR 3 added `admin_metrics_reports_nonzero_
  throttled_counters` into `sim_cluster_admin.rs`, trimming
  `dynamo_throttling.rs` to its one residual
  (`cluster_wide_throttle_default_is_overridden_by_a_tables_own_
  throughput`, a `run_node_with_cluster_settings`-only config-parse test
  that stays permanent); PR 4 the docs close-out, plus the third copy of
  the stale claim (`sim_cluster.rs:1427`'s own `AdminInfo` comment,
  comment-only). This rung proceeded without an explicit maintainer
  sequencing instruction — it followed Rung J's own close-out
  recommendation as a stated assumption, restated rather than resolved by
  this close-out. See ADR 0061's 2026-09-09 "Rung K (post-C-10)" opener
  amendment through "Rung K closed" for the full grep-verified ground
  truth, the per-PR gates, and the binding rules.
- **ADR:** [0061](adr/0061-testability-node-crate-simulator.md) (rung K,
  closed), [0065](adr/0065-per-table-throttling.md) (the throttling
  mechanism itself).
- **Size:** S, 4 PRs.
- **Depends:** C-10 (closed) — the next unowned residual group per C-08's,
  C-09's, and C-10's own close-outs.
- **Status (2026-09-09):** closed — all four PRs landed (#796, #797, #799,
  plus PR 4, the docs close-out). `cargo test -p animusd --lib
  sim_cluster` ran 468 → 476 → **478 passed, 0 failed, 2 ignored**. Final
  residue: one test (`cluster_wide_throttle_default_is_overridden_by_a_
  tables_own_throughput`), a permanent `ProdEnv` config-parse/process-
  boundary residual with no `SimCluster` analog. Zero production signature
  changes across the whole rung. See ADR 0061's "Rung K closed" amendment
  and `crates/animusd/CLAUDE.md`'s consolidated throttle-metric-counters
  appendix for the full record, including the recommendations (not
  decisions) this close-out carries forward to the maintainer: C-12 below
  as the next candidate, the seed-join-dependent tests as a possible
  follow-on once C-12 lands, and an assess-and-close pass on `--config`
  bring-up/node assembly/the named real-disk restart tests/
  `seed_join_hostname.rs` as likely-permanent process-boundary residue.

---

### C-12 control/data role split SimCluster dispatch

- **Problem:** the control/data role split (ADR 0035 — `NodeRole::
  {Control, Data, Both}`) is the one group named, unclaimed, in every
  "what remains unowned" list since C-08's own close-out; C-11's own
  opener names it again, explicitly, as the one remaining group needing a
  genuinely new `SimCluster` deployment-shape fixture rather than a
  dispatch-arm widening.
- **What:** production already had the whole role split —
  `NodeRole::{Control, Data, Both}` (`config.rs:74`), the three real
  assemblies (`Node::start_with`/`BoundControlNode::start_control_with`/
  `BoundDataNode::start_data_with`, `lib.rs:4886`/`:6421`/`:6814`), and
  `ControlHandle<E, R>::{Local, Remote}` + `RemoteControlClient<R>`
  (`animus-node/src/control_handle.rs:92`/`:146`) — all already generic,
  so this rung needed zero production widening throughout. PR 2 gave
  `SimCluster` a control-only node variant (`data: None`, no reconciler/
  janitors/mirror loop) and role-aware `restart`/`crash`; PR 3 made
  `NodeRole::Data` first-class at construction (control-prefixed roles,
  not only via `SimCluster::grow`), fixing two real latent gaps in `grow`
  itself along the way. PR 4a-4d converted 22 scenarios (43 tests) across
  7 real-socket files (one, `cluster_split.rs`, deleted whole); PR 4e
  converted a further 11 scenarios (22 tests) from `control_membership_
  admin.rs`, the rung's own distinguishing finding — this close-out's own
  first draft found the file's "11 of 12 convert" plan had never been
  attempted by any landed PR, and PR 4e both closed that gap and
  corrected the opener's "permanent `--config` residue" label for the
  file's 12th test (also convertible, also converted). See
  [ADR 0061](adr/0061-testability-node-crate-simulator.md)'s 2026-09-09
  "Rung L closed" amendment for the full per-PR record, the mechanism as
  it stands, and the assess-and-close verdict on every permanent residual.
- **ADR:** [0061](adr/0061-testability-node-crate-simulator.md) (rung L,
  closed), [0035](adr/0035-control-plane-separate-deployment.md) (the
  role-split deployment shapes themselves).
- **Size:** L, 9 PRs (two more than the 6-7 planned — PR 4b landed as its
  own module rather than folding into PR 4a's, per that PR's own line-
  budget finding, and PR 4e closed a shortfall this close-out's own first
  draft found against the opener's plan).
- **Depends:** C-11 (closed) — the next unowned residual group per C-08's,
  C-09's, C-10's, and C-11's own close-outs.
- **Status (2026-09-09):** closed — all nine PRs landed (#806, #808,
  #822, #823, #824, #825, #826, #827, plus PR 5, the docs close-out).
  `cargo test -p animusd --lib -- sim_cluster --test-threads=2` ran 478
  (C-11 close) → 500 (PR 2+3 combined) → 522 (PR 4a) → 534 (PR 4b) → 541
  (PR 4c) → 543 (PR 4d) → **565 passed, 0 failed, 2 ignored (567 total)**
  (PR 4e). Real-socket tests across all 8 files this rung's own plan
  named: 40 → 12 (28 removed; `cluster_split.rs` deleted whole). Zero
  production signature changes across the whole rung except one real,
  previously-latent bug PR 4e's own gate found and fixed:
  `ClientCtx::admin_remove_control_member`'s leader-self-removal
  transfer-wait loop read `tokio::time::Instant::now()`/`tokio::time::
  sleep` directly despite an already-generic `<E, R>` signature — this
  crate's fifth recorded recurrence of the "generic signature ≠
  seam-clean body" lesson, fixed with `self.env.now()`/`self.env.sleep`.
  Every other real-socket conversion was pure test-fixture authorship
  over an already-generic production surface, the identical
  distinguishing property C-11 established for its own group. Deferred
  to a follow-on rung (the real ADR 0030/0032 seed/join dance
  `SimCluster::grow` itself bypasses): `data_join.rs` (1), `seed_join.rs`
  (1), `seed_join_allocated.rs` (5), `control_membership_split.rs` (2) —
  9 tests across 4 files, see C-13 below. Genuinely permanent, assessed
  against each test's own body rather than its inherited label:
  `control_mirror_restart.rs`/`control_metadata_restart.rs` (2+2,
  real-disk restart), `seed_join_hostname.rs` (1, real DNS), `config_
  node_identity.rs` (1, the real `Node::bind` identity path — re-labeled
  from "`--config` bring-up," which named the wrong mechanism),
  `control_membership_admin.rs` (1, `runtime_added_voter_survives_
  leadership_change_to_a_different_original_voter`, `ProdEnv::merge_
  peer`'s scope-limit behaviour — invisible under `SimEnv`, found by PR
  4e). See ADR 0061's "Rung L closed" amendment and `crates/animusd/
  CLAUDE.md`'s consolidated appendix for the full record.

---

### C-13 seed/join discovery SimCluster dispatch (closed, ADR 0061 rung M)

- **Problem:** `SimCluster::grow` and C-12's own `NodeRole::Data`-at-
  construction path both self-register a node directly against the
  control leader (`MetaCommand::RegisterNode` + `MetaCommand::
  UpsertMember{Active}`), bypassing the real ADR 0030/0032 `--seed`
  discovery dance every genuine `animusd data --seed`/`animusd join`
  deployment uses. C-12's own close-out names this as the next candidate
  — a real capability gap, not process-boundary residue, but one that
  needs its own new fixture primitive (a `SimCluster`-native seed/join
  dial + the failure-detector promotion path), not just the role-split
  machinery C-12 already built.
- **Inventory, corrected by the opener PR's own grep**: 5 files/13 tests,
  not the 4 files/9 tests this entry previously carried —
  `join_data_seed_settings_reach.rs` (4 tests) was omitted from the
  original inventory even though it genuinely calls the real join entry
  points (`run_node_join`/`run_node_join_with_settings`/`run_node_data_
  join_with_settings`); its own asserted subject is per-node knob
  threading through the join path (shared-WAL layout, `quiesce_after`,
  encryption-key-at-rest), not discovery/claim itself, and 3 of its 4
  tests are genuinely permanent (real-disk proofs). The other four files:
  `data_join.rs` (1, data-only `--seed` discovery of a pre-existing split
  deployment), `seed_join.rs` (1, combined-mode `--seed` discovery, ADR
  0032 PR2), `seed_join_allocated.rs` (5, self-minted member ids over
  `--seed`, ADR 0040 — 4 convertible, 1 genuinely permanent, a fresh-
  process/fresh-directory restart structurally mismatched with
  `SimCluster::restart`'s own "same node, same retained engine"
  contract), `control_membership_split.rs` (2, runtime control-quorum
  growth/voter-replace over a genuine split deployment, an **open
  question** — it never calls the discovery/claim path at all, so the new
  dial does not by itself unblock it; two candidate resolutions are
  flagged for the PR that attempts conversion, deliberately not decided
  by the opener).
- **What:** the opener PR (PR 1) produced the grep-verified ground truth —
  the real ADR 0030/0032 joiner sequence, the split between what's
  already `<E, R>`-generic and what's raw-socket-only, a newly-found
  missing `ClientRequest::JoinInfo` arm on `handle_relayed_request`'s
  allowlist (a small additive production fix), and resolved two open
  questions: `NodeId::mint` is already generic over any `Rng`-seam type
  (no widening needed), and the real `JoinInfo` serve arm's fields are
  already reachable through `handle_relayed_request`'s existing generic
  accessors (no new `ClientCtx` plumbing needed). See ADR 0061's
  "Rung M (post-C-12)" opener amendment for the full account.
- **The ladder (7 PRs)**: PR 1 (S, this opener, landed) → PR 2 (M, the
  dial groundwork — the `JoinInfo` relay arm, `RelayClient`-generic
  discovery/claim siblings, `SimCluster::join_via_seed` self-minted/
  combined-only, its own sim smoke, **landed**) → PR 3 (M, `data_join.rs`
  conversion, `join_via_seed_with_role`'s new data-role arm, **landed** —
  `tests/data_join.rs` deleted whole) → PR 4 (M, `seed_join.rs` +
  `seed_join_allocated.rs` tests 1/3/5, **landed** — the explicit-`--id`
  claim branch (`SimCluster::join_via_seed_with_explicit_id`), `tests/
  seed_join.rs` deleted whole, `seed_join_allocated.rs` trimmed to its two
  residuals) → PR 5 (S, the concurrent-mint scenario, **landed** —
  `SimCluster::join_via_seed_concurrently`/`join_via_seed_forcing_mint_
  collision`, `seed_join_allocated.rs`'s test 2 deleted, two new sim
  scenarios (one a strictly stronger deterministic collision proof test 2
  itself never attempted), trimming that file to its one permanent
  residual) → PR 6 (M/assess-and-close mix, `control_membership_split.rs`'s
  open question, **landed** — one of its two tests converts cleanly
  (a pure admin-vs-apply-task timing race, already fully generic, one new
  `SimCluster::control_raft_indices` accessor); the other stays real-socket,
  its own real subject needing a "combined control-plane-voter growth"
  primitive that both `SimCluster::grow`'s own doc and C-12 PR 4e's own
  module doc independently name as deferred, separately-budgeted
  machinery, not a small additive extension) → PR 7 (S, close-out).
- **ADR:** [0061](adr/0061-testability-node-crate-simulator.md), rung M
  (closed) — see its "Rung M (post-C-12)" opener amendment through the
  "Rung M closed" amendment,
  [0030](adr/0030-online-cluster-growth.md)/[0032](adr/0032-decommission-and-join.md)
  (the join dance itself).
- **Size:** M to L, 7 PRs (S for PR 1/5/7, M for PR 2/3/4/6, no PR sized
  XL — matched the opener's own estimate).
- **Depends:** C-12 (closed) — the next unowned residual group per C-08's
  through C-12's own close-outs.
- **Status (2026-09-13):** closed — all seven PRs landed. PR 2 built the
  dial (`SimCluster::join_via_seed`, self-minted/combined-only, the
  `_via_relay` siblings, the `JoinInfo` relay arm on `handle_relayed_
  request`'s allowlist); PR 3 converted `data_join.rs` (deleted whole —
  `join_via_seed_with_role`'s new data-role arm); PR 4 converted `seed_
  join.rs` (deleted whole — the explicit-`--id` claim branch, `SimCluster
  ::join_via_seed_with_explicit_id`) and trimmed `seed_join_allocated.rs`
  from five tests to two (tests 1/3/5 removed as strict subsets of the
  new sim scenarios); PR 5 converted `seed_join_allocated.rs`'s
  remaining concurrent-mint test (`SimCluster::join_via_seed_
  concurrently`) and added a deterministic forced-mint-collision proof
  that test could only ever hit by luck, trimming the file to its one
  permanent residual (test 4); PR 6 resolved `control_membership_split.
  rs`'s open question as a mixed disposition — one test converts with
  full fidelity (a pure admin-vs-apply-task timing race, one new
  `SimCluster::control_raft_indices` accessor, zero other production
  change), the other is assessed and stays real-socket (its own real
  subject needs a genuinely new `RaftNode<SimEnv>` joining the LIVE
  control quorum — a "combined control-plane voter growth" primitive
  both `SimCluster::grow`'s own doc and C-12 PR 4e's own module doc
  independently name as deferred, separately-budgeted machinery, not a
  small additive extension — see C-14 below); PR 7 (this close-out)
  hardened the three single-joiner forwarding proofs (scenarios (a)/(c)/
  (d) in `sim_cluster_seed_join.rs`) against the reconfigure-window race
  PR 5's own investigation flagged (a tablet can still be mid-reconfigure
  for a short window right after promotion, even for a single joiner
  where that window is ordinarily too short to observe) — wrapped in the
  fixture's converged-or-timeout retry idiom, assertions unchanged in
  meaning — and recorded the final assess-and-close verdicts below. The
  two facts the opener's plan left unresolved (`NodeId::mint`'s `Rng`
  bound, the `JoinInfo` serve arm's field reachability) both resolved in
  the opener's own favor (no widening needed for either).
  `cargo test -p animusd --lib sim_cluster -- --test-threads=2` ran
  543 (C-12 close) → 565 (PR 2-5 combined per ADR 0061's own per-PR
  record) → **581 passed, 0 failed, 2 ignored** (PR 6, +2; PR 7 adds 0 new
  tests — hardening only). Real-socket tests across the five files this
  rung's own corrected inventory named (13 total): `data_join.rs` and
  `seed_join.rs` deleted whole (2 files, 2 tests removed); `seed_join_
  allocated.rs` trimmed from 5 to 1 (test 4, permanent — a fresh-process/
  fresh-directory restart minting a genuinely new identity has no
  `SimCluster::restart` analogue); `control_membership_split.rs` trimmed
  from 2 to 1 (deferred pending the combined-voter-growth primitive);
  `join_data_seed_settings_reach.rs` unchanged at 4 (never touched by
  this rung's own dial work — 3 of its 4 tests are genuinely permanent
  real-disk/process-boundary proofs (shared-WAL layout-on-disk, and
  plaintext-absence for `--encryption-key`); the 4th
  (`data_seed_join_threads_quiesce_after_to_admin_config`) is not
  permanent on its own knob-threading merits, but has no independent
  reason to be built ahead of the other three — it still needs the real
  `run_node_data_join_with_settings`/`Node::bind_data` entry point either
  way, so a dedicated primitive would buy nothing a `SimCluster` sibling
  couldn't already prove via the other converted scenarios). Final
  residue across the whole rung: 4 files/7 tests (`seed_join_
  allocated.rs` 1, `control_membership_split.rs` 1, `join_data_seed_
  settings_reach.rs` 4, plus the already-permanent `seed_join_hostname.
  rs` 1 for completeness of the seed/join family) — none silently
  dropped. Zero production signature changes across PRs 3-7 (PR 2's own
  `JoinInfo` relay arm was the rung's one production-adjacent addition,
  purely additive with no existing production behavior to narrow). See
  ADR 0061's "Rung M closed" amendment and `crates/animusd/CLAUDE.md`'s
  consolidated seed/join appendix for the full record.

---

### C-14 combined control-plane voter growth under SimCluster (closed, ADR 0061 rung N)

- **Problem:** `SimCluster` has no way to add a genuinely new, previously
  non-existent `RaftNode<SimEnv>` to the LIVE control-plane voter quorum
  after construction — `self.controls` (the `Vec<RaftNode<SimEnv>>`
  backing every control-bearing node) only ever grows at construction
  time (`new_with_roles`); `SimCluster::grow` only ever adds a **data**-
  role node (a `ControlHandle::Remote` mirror, never a new local voter).
  Named as deferred, independently, by two separately-landed PRs before
  this rung ever needed it (`SimCluster::grow`'s own doc comment, and
  `sim_cluster_control_membership_admin.rs`'s own module doc, C-12 PR
  4e) — C-13 PR 6 is the third independent confirmation, not a new
  finding.
- **What it would unblock — corrected to four consumers, not three (PR
  1's own grep found a fourth file no prior scoping document had named)**:
  `control_membership_split.rs`'s one remaining real-socket test
  (`grow_then_replace_a_voter_over_a_split_deployment_with_live_data_
  traffic`) — **converted by PR 3, the real file deleted whole**;
  `SimCluster::grow`'s own deferred `"combined"`
  role arm — **implemented by PR 4** as `SimCluster::grow_combined()`
  (`grow("combined")`), a straightforward composition of `grow_control`
  with `grow`'s own existing data-role assembly, no new design needed;
  C-13's own seed/join dial's unimplemented `NodeRole::Control` option
  (`join_via_seed_with_role`/`join_via_seed_with_explicit_id`/`join_via_
  seed_concurrently`/`join_via_seed_forcing_mint_collision` all `panic!`
  on it today) — **DEFERRED by PR 4, a written verdict**: production's
  own `--seed`/`join` dial has no `--role` flag at all and never
  produces a control voter (a control-only node is built from a static
  config file and admitted as a voter by a wholly separate, later
  operator action, `admin control-add`/`control-grow` — never joined via
  `--seed`), so implementing this arm would test a path production does
  not have; the mechanism it would have needed is already fully covered
  by `grow_control`/`grow_combined`. The three `panic!` arms stay
  panics, their messages rewritten to cite this finding. And `heartbeat_
  live_destinations.rs::heartbeat_reaches_a_runtime_added_voter_after_it_
  becomes_leader` — uses the identical `join_control_nonvoter` helper but
  **NOT unblocked by this primitive**, since its own real subject
  (`heartbeat_loop_live`, `ProdEnv`-hardcoded, plus `ProdEnv::merge_peer`'s
  peer-book scope limit) is the identical structural reason `control_
  membership_admin.rs`'s own kept test stays permanently real-socket.
- **The actual mechanism**: a fresh `RaftNode<SimEnv>` sharing the
  fixture's one `Simulator` (so `env.send`/`env.recv` already reach it
  the moment `change_membership` admits it — Raft-level messaging under
  `SimEnv` needs no route-table dialing, unlike the `ClientCtx`/relay
  layer `grow`'s data-only arm patches), with its own genuinely-excluded-
  from-config bring-up sequencing (it must start life OUTSIDE the live
  group's config entirely, then be admitted as a voter via `change_
  membership`/`POST /admin/control/member/add`, mirroring `join_control_
  nonvoter`'s real shape). **Two decisions taken by the PR 1 opener**: (1)
  id/index mapping — a `BTreeMap<u64, usize>` (node id → `self.controls`-
  vec index) decouples a grown control voter's id from its vec position,
  so `self.controls` only ever grows by pushing at the end and no
  existing data node's id shifts (audit: 16 `self.controls[..]` sites, 11
  `self.controls.len()` sites in `sim_cluster.rs`); (2) PR 2's own scope
  is `NodeRole::Control` growth only (`grow_control() -> u64`) — no full
  `ClientCtx`/reconciler assembly, no route-table patch — with combined-
  role (`NodeRole::Both`) growth deferred to PR 4 or an honest defer.
- **ADR:** [0061](adr/0061-testability-node-crate-simulator.md) (rung N's
  own PR 1 opener amendment has the full grep-verified ground truth, the
  per-test inventory, and both decisions),
  [0037](adr/0037-control-plane-membership-change.md) (the runtime
  voter-change mechanism this primitive lets `SimCluster` exercise with a
  genuinely fresh participant).
- **Size:** M — a materially new fixture primitive, not a small additive
  `#[cfg(test)]` extension of an existing one (per C-13 PR 6's own
  assess-and-close reasoning) — but narrow: the ADD/REMOVE admin-plane
  mechanics themselves already have substantial `SimCluster` coverage
  (C-12 PR 4e's 11 conversions, plus C-13 PR 6's own conversion), so this
  primitive's own job is only the fresh-voter bring-up/admission
  sequencing, not the membership-change protocol. PR 2 may split into 2a
  (id/index refactor)/2b (the growth primitive) if the refactor alone
  proves wider than PR 1's own audit suggests.
- **Depends:** C-13 (closed) — the one residual C-13 PR 6 named precisely.
- **Status (2026-09-14):** closed — all five PRs landed (#876, #884,
  #886, #887, plus PR 5, the docs close-out). PR 1 (docs opener) produced
  the grep-verified ground truth and took the two decisions above; PR 2
  built `SimCluster::grow_control()` (`sim_cluster_control_growth.rs`'s
  own two scenarios, plus a real crashed-leader stale-`is_leader()`-
  belief gotcha found and fixed — the third recorded occurrence of that
  class); PR 3 converted `control_membership_split.rs`'s own remaining
  test to a `grow_control()`-driven sim sibling, the real file deleted
  whole; PR 4 landed both remaining halves — `SimCluster::grow_combined()`
  implemented (finding and fixing a propose-then-admit virtual-time race,
  the fourth recorded instance of that lesson) and the seed/join dial's
  `NodeRole::Control` arm deferred with a written verdict (production's
  own `--seed`/`join` dial has no `--role` flag and never produces a
  control voter at all, so there was no real behavior for the arm to
  model); PR 5 (this close-out) recorded the final disposition — no new
  test, no production file touched. `cargo test -p animusd --lib sim_
  cluster -- --test-threads=2` ran 581 (C-13 close) → 585 (PR 2, +4) → 587
  (PR 3, +2) → **589 passed, 0 failed, 2 ignored** (PR 4, +2; PR 5 adds 0
  new tests). Final residue: `heartbeat_live_destinations.rs`'s one test
  and `control_membership_admin.rs`'s one kept test (C-12 PR 4e), both
  permanently real-socket for the identical `ProdEnv`-hardcoded-
  `heartbeat_loop_live`/`merge_peer`-scope-limit reason — no further
  conversion candidate in this consumer group. Zero production lines
  changed across the whole rung except one additive `#[cfg(test)] mod`
  declaration in `lib.rs` (`git diff --stat origin/main..HEAD -- crates/
  animusd/src/lib.rs crates/animusd/src/forwarding.rs`: `forwarding.rs`
  unchanged, `lib.rs` +12 lines, all one module declaration plus its doc
  comment). See ADR 0061's "Rung N (post-C-13)" opener amendment through
  "Rung N closed" for the full grep-verified ground truth, the corrected
  four-consumer inventory, the primitive sketch, both gotchas, and the
  final residue table; `crates/animusd/CLAUDE.md`'s consolidated
  closed-C-14 appendix for the fixture surface. No C-15 candidate was
  identified — the two remaining real-socket files in this rung's own
  subject area are both already recorded permanent; the separately-
  tracked "node assembly/raw `ClientRequest`" group (2 files/8 tests,
  unowned since C-08's own close-out) remains unowned and un-opened,
  unchanged by this rung (taken up and closed as C-15, 2026-09-20 — see
  below).

### C-15 node assembly/raw ClientRequest assess-and-close (closed, ADR 0061 rung O)

- **Problem:** the one class-D group C-14's own close-out confirmed was
  still unowned — `crates/animusd/tests/cp_plane.rs` +
  `crates/animusd/tests/cluster.rs` — had never been named by file in
  this roadmap, `crates/animusd/CLAUDE.md`, or ADR 0061; every prior
  mention carried only a bare count, "2 files / 8 tests," which had
  itself gone stale the same day it was published (D4 PR 2, 2026-09-07,
  moved two tests out of `cp_plane.rs` without restating it — the true
  count by the time this rung assessed it was 2 files/6 tests) and was
  repeated unread by four later close-outs. This is inventory hygiene,
  not a coverage gap: no new `SimCluster` capability was needed to
  resolve it.
- **Disposition** (verified against the D3 snapshot commit and the
  current tree): `reads_and_writes_route_through_the_raft_group`
  **deleted** — strictly subsumed by `cluster.rs::cluster_serves_put_
  get_and_status_over_tcp`'s stronger cross-node-overwrite/`Status`
  proof over the identical `bind_cluster`/`start_cluster` entry point;
  `cp_member_addresses_register_and_replicate` and `cp_tablet_splits_
  and_both_halves_serve` **converted** to `sim_cluster_cp_plane.rs`
  (member-address replication via `SimCluster::metadata(node).
  node_addrs`; manual split via raw-KV `put_raw`/`raw_get` plus the real
  `POST /admin/tablet/split` dispatch); `single_write_latency_is_low`
  **permanent** (a real-TCP wall-clock median, class A); `tablet_auto_
  splits_on_bytes_with_skewed_value_sizes` **permanent (kept) but no
  longer sim-unreachable** — this rung's bounded spike found the raw-KV
  path (`put_raw` + `set_auto_split_thresholds`) sidesteps the
  DynamoDB-wire token-correlation problem D4 PR 2 recorded, so a
  deterministic sibling now proves the byte-weighted-median balance too
  (`sim_cluster_cp_plane.rs`, three scenarios/six tests in all; see ADR
  0061's "Rung O" amendment); `cluster_serves_put_get_
  and_status_over_tcp` **permanent** (the sole surviving real-socket
  proof of the `bind_cluster`/`start_cluster` assembly). A second finding
  along the way: `per_process.rs::per_process_nodes_form_a_cluster_
  from_shared_config`, never previously named anywhere, is the D3
  inventory's own unnamed second file of the separate "`--config`
  bring-up 2/2" class-D line — permanent, same `Node::bind` identity
  family as `config_node_identity.rs` (re-labeled by C-12/rung L).
- **ADR:** [0061](adr/0061-testability-node-crate-simulator.md) (rung O's
  own amendment has the full grep-verified ground truth, the count-drift
  account, and the per-test disposition table).
- **Size:** S — an assess-and-close decision over a small, already-
  identified group, not a new fixture primitive.
- **Depends:** C-14 (closed) — the close-out that reconfirmed this was
  the one remaining unowned group.
- **Status (2026-09-20):** closed. Result: 2 files / 6 tests (the true
  pre-PR count) → 2 files / 3 permanent real-socket tests, 2 converted,
  1 deleted; the `--config` bring-up 2/2 line is now fully named and
  accounted for. Zero production code changed by the docs side of this
  PR; the sibling code PR carries the conversions. No class-D residual
  group remains unowned after this rung — see ADR 0061's "Rung O"
  amendment's own "what remains unowned" accounting and `crates/animusd/
  CLAUDE.md`'s consolidated closed-C-15 appendix.

### C-16 Upgrade compatibility (ADR 0073) — Phases 0-3 done (Phase 3, rolling-upgrade orchestration, 2026-10-05); open: rolling with transactions, the D4(b) decision

- **Phase 3 design (PROPOSED, 2026-10-05):** rolling-upgrade orchestration (`animus cluster roll`, a server-side `roll-health` signal, operator `spec.image` roll via StatefulSet `partition`, opt-in auto-finalize, previous-release cross-version CI) is designed in [ADR 0073's "Phase 3 design" amendment](adr/0073-upgrade-compatibility.md); workstreams P3-A..P3-G, open questions for the maintainer listed there.

- **Gap (closed):** `website/index.html` listed "On-disk format stability,
  then rolling upgrades" as Planned with no ADR, roadmap entry, or issue
  behind it. [ADR 0073](adr/0073-upgrade-compatibility.md) is now
  **Accepted** (2026-09-27 maintainer decision: "you can reset format now,
  there is no production cluster yet. But from now on we operate as if
  there was one. Start phases.") — a full inventory of every
  persisted/wire format, a majority of which carried **no version tag at
  all** before this decision (the LSM WAL, the control-plane Raft
  WAL/snapshot, `Metadata`'s own schema, `SharedWal`'s tagging envelope,
  the per-tablet key layout, the hash-ring token/key encoding, every
  internal `Network` message enum, `ClusterConfig`, the operator CRD's real
  schema, and the backup manifest body), and four phases, the first of
  which is now funded and running.
- **Plan:** Phase 0 — version-tag everything, add golden fixtures, and take
  the **one last permitted incompatible reset** (every version counter
  restarts at 1; pre-baseline legacy-compat fields like ADR 0032/0040's
  `cp_member_addrs` are dropped) — is **done**: the baseline is
  `9a9f972f` (merge of #1104, 2026-09-29; full SHA in ADR 0073). It was split into five
  independent Phase 0 workstreams, each its own session/PR series (see
  ADR 0073's "Phase 0 workstreams" table for the full dependency graph and
  do-not-touch lists):
  - **A** — `animus-storage`: LSM WAL record tag, SSTable/manifest
    re-baseline, encryption envelope fixture. No dependencies.
  - **B** — `animus-control`: Raft WAL `Line` envelope tag,
    snapshot/`InstallSnapshot` envelope tag, `Metadata` schema version,
    drop the legacy WAL back-compat fields. No dependencies.
  - **C** — `animus-cp-data`: RaftKV codec re-baseline to v1 (from
    `VERSION = 31`), `SharedWal` outer envelope tag, segment codec
    re-baseline to v1 (from `VERSION = 2`), per-tablet key-layout version
    marker. Depends on B (shared envelope-tagging convention).
  - **D** — wire (`animus-node`, `RaftMsg`, `ClientRequest`/
    `ClientResponse`): a version field in the connection handshake/
    envelope, prep for Phase 2. No dependencies.
  - **E** — `animusd`/`animus-operator`: `ClusterConfig` version field,
    operator CRD schema version marker, backup manifest JSON body version.
    Depends on C (segment codec reset feeds PITR/export).
  Phase 1 (on-disk N-1 stability, backups/PITR first), Phase 2 (replicated
  cluster-version/feature-gate for wire compatibility), and Phase 3
  (rolling-upgrade orchestration including operator `spec.image` support)
  remain planned. **Phase 1 is done (2026-10-03)** (design accepted 2026-09-30:
  the support window is **every post-baseline format version, forever**;
  see ADR 0073's "Phase 1 design" amendment for the audit, the
  upgrade-on-read decoder pattern, the format-change checklist and the
  harness design). Its workstreams, one session/PR series each, no format
  changes: **P1-A** `animus-cp-data` + `animus-item` (backups/PITR/segment
  first; dispatch seam; golden fixtures for the row values the inventory
  missed: stored item, `ChangeRecord`, key-encoding vectors); **P1-B**
  `animus-storage` + `animus-env` (per-version expected values for the LSM
  formats, encryption envelope, handshakes); **P1-C** `animus-control` +
  `animusd` + `animus-operator` (use the returned version in the Raft
  WAL/snapshot callers, `Metadata`/`ClusterConfig`/CRD per-version tests,
  mirror entity fixtures); **P1-D** `animus-test` + `animusd` (the
  upgrade-restart corpus: test-only legacy encoders + transcode-at-rest,
  tiers 0-2, knob `ANIMUS_UPGRADE_RESTART_SEEDS`). Waves: A/B/C concurrent,
  then D. All four workstreams have merged; ADR 0073's "Phase 1 as built
  (2026-10-03)" states the resulting contract: a **whole-cluster stop →
  upgrade → restart across post-baseline versions is supported and
  tested** (per-version fixture tests, `legacy` decoders, the format-change
  checklist, the upgrade-restart harness tiers 0-2 per-push at K=1 and
  nightly at K=100/K=50). **Not supported yet:** mixed-version wire and
  rolling upgrades. The first real format bumps have landed
  (CWL/SWL v2 WAL sync markers, #1140/#1141, plus `raftkv-wal` v2), and the
  harness transcodes them to v1 for real; every other format is still v1. **Next: Phase 2** (replicated cluster version /
  feature gate; design accepted in ADR 0073's "Phase 2 design"
  amendment, **P2-A and P2-C landed**: workstreams P2-A..P2-D, knob `ANIMUS_UPGRADE_SEEDS`, no rollback
  once a node has run the new binary; rolling-installable from today's
  Phase 1 binaries, never a stop-the-world step), then Phase 3. Phase 4 (lifting/rewriting root `CLAUDE.md`'s
  no-back-compat rule) is **already done** by this same maintainer
  decision — root `CLAUDE.md` now states the staged ratchet directly.
- **Reuse:** the magic (4-byte ASCII) + `u8` version + loud named error
  pattern already proven by the LSM manifest, the RaftKV command codec
  (`codec.rs`), the segment codec (`segment.rs`), the backup data-chunk
  codec, and the encryption envelope (`encrypted.rs`) — generalized by ADR
  0073's Phase 0 conventions section (tag shape, fixture layout at
  `tests/fixtures/formats/<format>/v<N>.<ext>`, the `check-format-
  fixtures.sh` CI guard); ADR 0035's additive-`#[serde(default)]`
  discipline for config/wire structs, already proven for a real
  mixed-version window (used by Phase 0 workstream D as wire prep).
- **Tests:** ADR 0073's Testing section — golden fixtures per format (a
  decode test iterating every checked-in fixture, plus a round-trip test,
  per Phase 0 workstream); a new `SimCluster`-based upgrade/restart/
  finalize corpus with a per-node selectable version knob (proposed depth
  knob `ANIMUS_UPGRADE_SEEDS`, Phase 2/3 work); a `kind` e2e for the
  operator's rolling-restart path (done as the nightly `E2E_UPGRADE=1` leg, unverified).
- **ADR:** [0073](adr/0073-upgrade-compatibility.md) (Accepted, 2026-09-27
  — Phases 0-3 done, baseline `9a9f972f`; Phase 3 as built 2026-10-05).
- **Size:** XL overall across all four phases; Phase 0 alone is roughly M
  (mechanical, one format at a time, no design risk), now split five ways
  across independent sessions.
- **Depends:** none to *start* Phase 0 (done). Phase 2 depends
  on `Metadata` already being the natural home for a cluster version (ADR
  0038). Phase 3 depends on ADR 0032 (drain) and ADR 0037 (admin API) for
  its orchestration primitives, and on ADR 0060 for the operator's own
  `spec.image` handling.
- **Status:** Phase 0 done (workstreams A-E merged, baseline `9a9f972f`);
  Phase 1 done (2026-10-03); **Phase 2 (history; now done): P2-A had merged on
  `main` and P2-C (node wiring, era live, `/admin/cluster-version` and
  `animus cluster version|finalize`) has landed** (`c4948113` version module + `Metadata` `node_versions`/
  `cluster_version` + `ReportNodeVersion`/`FinalizeClusterVersion`,
  `54c6c81a` handshake extension TLV and era-on refusal hook,
  `04c2bef4` leader-local version observation / precondition P / era
  start, `acf54d7f` era-on refusal of Phase 1 peers and the startup
  cluster-version range check; `crates/animus-control/src/version.rs`,
  `version_observe.rs`). **P2-B and P2-D have not landed** (P2-C's Finalize apply-level status check is tracked in #1168) — no
  `required_gate` exists in the code yet (ADR 0073 designs it as an
  exhaustive match on the wire enums). Open issue #1168: the
  `FinalizeClusterVersion` apply does not block on Down/Leaving/
  never-activated Joining members (Decision 6) — closed by the P2
  close-out. **Phase 2 is done (2026-10-04) and Phase 3 is done
  (2026-10-05)**; see ADR 0073's two 2026-10-05 Phase 3 amendments (design,
  then as built).
- **Phase 3 as built (P3-A..P3-F):** `GET /admin/roll-health` (one
  server-side verdict), the `roll` object in `/admin/cluster-version` and a
  dashboard Version card (P3-A); `animus cluster roll plan|wait|status`
  (+ `wait --finalize --yes`; `plan` is re-entrant mid-roll) (P3-B); the new
  pure `animus-roll` crate and the `sim_cluster_roll_orchestrator` corpus
  (P3-C); the operator's gated `spec.image` roll behind an operator-owned
  `StatefulSet` partition, `spec.upgrade`/`status.upgrade` (P3-D); the
  `upgrade-previous-release` `ProdEnv` CI job (R-1 pinned in
  `scripts/upgrade-from.txt`, `f97451d58` until a `v*` tag exists) and the
  nightly `kind` leg `E2E_UPGRADE=1` (P3-E); docs close-out (P3-F). Supported:
  a manual or operator-driven rolling upgrade R-1 -> R of a cluster of at
  least three nodes, ending in an explicit (or opted-in automatic) finalize;
  no rollback once a node ran the new binary. **Open items:** #1237
  (ungated `txn-envelope` v2 intent panics an N-1 replica) is fixed (#1240);
  #1238 is the previous release's own abort-lookback bug (closed 2026-10-10;
  rolling from a release older than `efcaa6cb` with transactions carries it);
  #1355 (closed 2026-10-23): R-1 moved to `f97451d58`, past the durable resolved
  marker, and transactional rolls from older trees are unsupported; #1235 (a `SimCluster` Memory
  backend restart oddity); the nightly `kind` leg has not had a verified run;
  **D4(b)** (a replicated, expiring per-node maintenance mark that suppresses
  repair churn during a roll, a `Gate::Era` command) is a **pending
  maintainer decision** now that the D4 measurement exists (ADR 0073 as-built
  amendment); `roll run --exec` is deferred (maintainer decision 8).

### C-17 Scale and density testing (per-node tablet density, metadata growth)

- **Gap:** two documented decisions are waiting on measurements nobody has
  taken. (1) **C-03** (log-only replicas, ADR 0044 phase 3) is deferred
  because the per-group `RaftCore`/`RaftKvNode` in-memory bookkeeping and
  its one `drive` task are unmeasured, and "hundreds to thousands of
  hosted groups per node" has been produced nowhere in the repo (ADR 0044
  2026-09-07 amendment). Only the per-engine idle footprint is measured
  (`crates/animus-storage/tests/idle_engine_cost.rs`, ~8.1 KB/engine) and
  the WAL fsync sweep (`wal_fsync_bench`, `ANIMUS_BENCH_GROUPS`
  1/8/32/128 by default). (2) **ADR 0039** (Metadata as a tablet, section
  6 "not planned") names two revisit criteria in its section 5 — control
  voter `InstallSnapshot` catch-up taking multi-seconds-to-minutes
  (`snapshot_installs`, `Metric::SnapshotInstalls`/`CpSnapshotInstalls` in
  `crates/animus-env/src/metrics.rs`), and control-leader proposal-queue
  growth (`append_entries_sent` plus control-WAL fsync) — and estimates
  that only happens at tens of thousands of tablet+member+schema entities.
  No test grows `Metadata` anywhere near that.
- **Plan:** two tiers, because the tools prove different things.
  **Tier 1 — `SimEnv`/`SimCluster` (logical scale, ordering, sizes; in
  CI at small K, deep nightly).** Create N tables / force N tablets via
  provisioned-throughput minimum tablet count (ADR 0067) and in-place
  splits, then assert: control `Metadata` snapshot size and encode time vs
  entity count (curve, not a threshold test), reconciler tick cost
  (`host::Reconciler::plan` input/outputs per tick), `reconfigure_step`/
  rebalance convergence in virtual time at 100/1k/10k tablets over 3/9/30
  nodes, split storms, the mirror long-poll delta size on a 1-tablet change
  at 10k tablets (`watch_deltas`), and quiesced-vs-active group counts
  (ADR 0048). Knob `ANIMUS_SCALE_SEEDS=K`. `SimEnv` virtual time proves
  *operation counts and message volume per tick*, not wall-clock CPU or
  RSS — report counts (messages, proposals, bytes), never "it took X ms".
  **Tier 2 — `ProdEnv` multi-process (RSS, CPU, fds, tasks, latency;
  manual/scheduled, never a per-push gate).** Reuse `crates/animus-bench`'s generator
  (ADR 0076) and topology: one data node hosting G groups for G in 100/500/1k/5k/10k,
  each quiesced and each active at a fixed per-group write rate; record
  RSS, CPU, open fds, tokio task count (add a metric if none exists),
  heartbeat frames/s (`heartbeat_batch`), WAL fsync/s (`SharedWal`), idle
  wake latency (quiesced group first-write), restart time (recover G
  groups), and p99 client latency for a hot tablet while the other G-1 are
  idle vs active. Then cluster node-count scaling 3/6/12/24 with data
  proportional.
- **Decisions this produces (proposed thresholds, to be ratified in the
  ADR before the run, so results cannot move the goalposts):**
  - **Reopens C-03** if, at 1,000 hosted groups per node, *quiesced*
    per-group overhead exceeds 64 KB RSS or any nonzero steady CPU, or
    *active* per-group overhead (excluding engine memtables) exceeds
    1 MB RSS or a hot tablet's p99 degrades by more than 2x versus the
    1-group baseline — i.e. the per-group `RaftCore`/task cost bites at a
    realistic density. Below that, C-03 stays deferred and ADR 0044's
    amendment is updated with the measured numbers (also a valid outcome).
    Condition (b) of C-03 (RF > 3 for failure-domain spread) is
    independent and not tested here.
  - **Reopens ADR 0039** only if a Tier 1 or Tier 2 run shows either (i) a
    control voter's `InstallSnapshot` catch-up above 10 s at the largest
    entity count a plausible deployment reaches (propose 50k tablets), or
    (ii) control-leader proposal queue growing without bound under the
    steady `reconcile_loop`/`detect_loop`/heartbeat cadence at the same
    count; and ADR 0018 stability still gates it. Otherwise ADR 0039 stays
    section 6 and gains the measured curve as its evidence.
  - Any other cliff found (a loop whose cost is O(tablets) per tick, an
    unbounded per-group task) is filed as an issue with the seed or run
    config, not folded in (CLAUDE.md conventions).
- **Reuse:** `SimCluster` (`crates/animusd/src/sim_cluster.rs`,
  `grow`/`drain`/`remove`, the auto-split harness), `idle_engine_cost`'s
  per-engine method, `wal_fsync_bench`, `heartbeat_batch_corpus` (groups
  per node), the metrics seam, `crates/animus-bench`'s generator and topology (ADR 0076).
- **Files:** new `crates/animusd/src/sim_cluster_scale.rs` (Tier 1),
  `crates/animus-bench/` scale scenarios (Tier 2), possibly one new gauge
  for hosted-group/task counts in `crates/animus-env/src/metrics.rs`,
  `docs/adr/0044` and `docs/adr/0039` amendments, `docs/roadmap.md`
  (C-03 and section 6 updated with the outcome).
- **Tests:** the Tier 1 corpus is itself a seed-reproducible
  fault-injecting simulation (node kill and leader transfer during a split
  storm); Tier 2 asserts nothing about timing, it records.
- **ADR:** an amendment to ADR 0044 (C-03 outcome) and ADR 0039 (evidence),
  or a new ADR (next free number, **0077** at time of writing) if the
  threshold set itself needs a home.
- **PRs:** one workstream PR: (1) Tier 1 corpus + thresholds ADR text,
  (2) Tier 2 scenarios on `animus-bench`'s generator, (3) the first recorded run and
  the C-03/ADR 0039 outcome amendments (needs a real host, so it may land
  as a follow-up commit after a manual run).
- **Size:** L (Tier 1 is M; Tier 2 is mostly harness reuse plus the
  operations time to run it on real hardware).
- **Status (2026-10-04):** Tier 1 and the no-load-generator half of Tier 2
  have landed (PR #1195).
  - **Tier 1:** `sim_cluster_scale.rs`, knobs `ANIMUS_SCALE_SEEDS` and
    `ANIMUS_SCALE_MAX_TABLETS`; nightly runs 50k tablets.
  - **Tier 2, quiesced density:** `animus-cp-data`
    `tests/group_density_cost.rs`, prod-heavy and ignored.
  - **Thresholds** were ratified in the ADR 0044 and ADR 0039 amendments
    before the runs; the outcomes are in their 2026-10-04 outcome
    amendments.
  - **Cliffs filed:** #1180 (fixed by #1207), #1190, #1191, #1192, #1194, #1199 (election-storm cliff: fixed by ADR 0078, implemented 2026-10-11; the G=3000 RF3 acceptance run led all groups in 11 s and held them for 120 s with `max_term` 3, recorded in ADR 0044's 2026-10-11 amendment; the `sim_cluster_scale` density cells now print the `election_*`/`campaign_*` C-17 metrics).
  - **Per-node density and background work (#1295, implemented 2026-10-14):** ADR 0079 is done: declared placement capacity (`Gate::NodeCapacity`, cluster version 5), an awake-group cap with a wake queue, a background permit budget and repair pacing, with corpora and C-17 Tier 2 lines; measurements in `docs/density-measurements.md`. Remaining: #1303, #1304, #1305, #1306, and the operator `nofile` term. #1297 was resolved as overload. Client-path and transport admission is #1296. The L0 write stall and the compaction write budget (#1300) are ADR 0081, implemented 2026-10-18 (the budget ships default-off; follow-up: flush starvation by in-flight applies under concurrent writers).
  - **Re-run 2026-10-09 after #1207 (ADR 0044's amendment of that date):**
    quiesced steady CPU is zero net at RF1 and at the 1 ms/s measurement
    floor at RF3, so C-03 stays deferred.
  - **Remaining (`animus-bench`, B-01, has landed; these runs need dedicated
    hardware, the load-dependent numbers are not meaningful on the colocated
    4-core dev container):** active groups at a fixed write rate, hot-tablet
    p99, WAL fsync/s under load, cluster node-count scaling 3/6/12/24, and a
    `ProdEnv` wall-clock control InstallSnapshot catch-up at 50k tablets
    (ADR 0039 criterion 1).
- **Depends:** `animus-bench` (ADR 0076; landed: the Tier 2 harness and topology; Tier 1 can start now).

### ADR 0080 overload admission (issue #1296): built

The propose bound (`ProposeResult::Busy`), group-state-aware edge admission, bounded
per-peer transport queues with message classes, the node `QueuedBytes` budget and the
residual HTTP bounds landed together (ADR 0080 "As built"). Open: the 150 s density-rig
RSS run with the budget on, a config knob for the HTTP timeouts, a `spec.nodeCapacity`
budget override, console in-flight gate, and 4.3 (scan byte cap pushed into the per-tablet
RPC; adds a request field, needs its own classification).

### R-01 Production-readiness pass: exit criteria for leaving pre-alpha

- **Gap:** the project is "pre-alpha" (root `CLAUDE.md`, `website/index.html`
  meta description) with no written definition of what would end that.
  **Historical text, as checked 2026-10-04: most of the absences below have since
  been filled; the current per-criterion state is `docs/production-readiness.md`
  (re-verified 2026-11-14).**
  Correctness is strong in simulation (ADR 0003 and the corpora) but the
  following were checked absent by grep/ls this session: no `cargo-fuzz`
  target or `fuzz/` directory (the word appears only in in-crate
  decoder tests such as `crates/animus-cp-data/src/codec.rs` and
  `crates/animus-env/src/handshake.rs`); no `CHANGELOG`, `SECURITY.md`,
  SBOM, image signing or attestation (`.github/workflows/image.yml` builds
  and pushes to GHCR on `main` and `v*` tags, nothing more; workspace
  version is `0.0.0`); no operations runbook (`docs/` has only
  `getting-started.md`, `wal.md`, `streams-notes.md`, ADRs and design
  notes; quorum-loss appears only as lesson files); no chaos or
  multi-day soak tooling (grep for chaos/toxiproxy/netem: none outside
  simulation); no connection cap or admission control found on the
  DynamoDB edge beyond the 1 MiB `MAX_BODY` request cap
  (`crates/animus-node/src/http.rs`) and per-table throttling (ADR 0065).
  Disk-full is injected in simulation (`animus-sim` `DiskConfig`,
  `StorageFull`); handling landed with (d) (issue #1185) and is exercised on real
  nodes by `chaos_disk_full` (#1221).
- **Plan:** define **beta exit criteria** as a checklist in a new
  `docs/production-readiness.md` (ratified by the ADR), each item
  checkable and owned by a sub-track below. Beta means: every criterion
  is green or has an explicit, signed-off waiver listed in the doc.
  Sub-tracks, with independence marked:
  - **(a) Soak (independent; builds on `animus-bench`'s generator, ADR 0076; M-L).** A
    multi-day run on real processes (`animusd` per node, the operator on
    `kind` or bare multi-process) with a continuous recorded workload;
    record the client history and run the existing `animus-test` oracles
    (`check_cycles`, `check_durability`, `check_convergence`,
    `crates/animus-test/src/check.rs`) over it; add resource-trend
    assertions (RSS, fds, disk, WAL/compaction backlog stay bounded).
    Exit: 7 consecutive days, zero oracle violations, no monotone growth.
    **Harness landed 2026-10-05** ([`docs/soak.md`](soak.md)): bare
    multi-process leg (`crates/animusd/tests/soak.rs`, opt-in `soak`
    feature, reusing `chaos_support/`), epoch-bounded history with the three
    oracles plus cold-data re-verification per epoch, per-node RSS/fd/
    thread/disk/WAL/SSTable-count/queue-gauge sampling with the pure
    `animus_test::soak` trend detector (unit-tested), and
    `.github/workflows/soak.yml` (short leg; non-required). **Not done:**
    the 7-day run itself (dedicated hardware), a first verified run of the
    operator-on-`kind` leg (written 2026-12: `scripts/soak-kind.sh`, the
    `kind` backend of the same driver; never run), reuse of `animus-bench`'s generator (it records latency, not an
    oracle-checkable history; the chaos recorder is used instead).
  - **(b) Real-cluster chaos (independent; L).** Process kill,
    network partition, clock skew, disk full, slow disk. On k8s via the
    operator (Chaos Mesh `PodChaos`/`NetworkChaos`/`IOChaos`/`TimeChaos`
    as a pinned dev dependency of a new e2e leg beside
    `scripts/e2e-kind.sh`) and/or bare multi-process with `tc netem` and
    a loopback fault proxy. Each scenario records a history and runs the
    oracles; the sim corpora remain the correctness proof, this checks
    the `ProdEnv` seams the sim cannot (ADR 0003: sim proves logic and
    ordering, not real-thread liveness).
    **First PR landed 2026-10-04** ([`docs/chaos.md`](chaos.md)): the bare
    multi-process leg only (no root needed: a userspace loopback fault
    proxy instead of `tc netem`), `crates/animusd/tests/chaos.rs` +
    `chaos_support/` behind the opt-in `chaos` feature, scenarios `smoke`/
    `kill`/`partition`/`pause`/`delay`/`mixed` (process `kill -9` incl. the
    control leader and a full power cut, per-link partitions incl. one-way,
    SIGSTOP, delay), the recorded DynamoDB-wire history fed unchanged to
    `check_cycles`/`check_durability`/`check_convergence` plus eventual-read
    prefix and transaction-atomicity checks, `.github/workflows/chaos.yml`
    (non-required). **Not done:** clock skew, slow disk and packet loss
    (Kubernetes-only designs in `deploy/chaos/`, pinned and unvalidated),
    real-process disk full (the node-side handling landed with (d), #1185;
    the real size-limited-filesystem leg is still open). **Its first runs found a real
    violation** (acknowledged writes lost on keys touched by an aborted
    cross-tablet transaction; see `docs/chaos.md`, "Findings").
  - **(c) Fuzzing (independent; M).** `cargo-fuzz` targets for every
    untrusted parser: DynamoDB JSON request decode and expression
    parsers (`animus-dynamo`: UpdateExpression, ConditionExpression,
    projection), the PartiQL lexer/parser (ADR 0071), SigV4
    header/credential parsing, the HTTP request parser
    (`animus-node/src/http.rs`), and each durable-format decoder with a
    `legacy` seam (ADR 0073: LSM WAL/SSTable/manifest, Raft WAL/snapshot,
    RaftKV codec, segment and backup chunk codecs, encryption envelope),
    seeded from the golden fixtures (`tests/fixtures/formats/`). Property:
    never panic, never allocate unboundedly, decode-or-named-error. CI:
    a short smoke (e.g. 60 s per target) per push, long runs nightly in
    `corpus-deep.yml`; crashes become regression tests (and, for
    format decoders, are filed as bugs under the green invariant).
  - **(d) Resource bounds and overload (independent; L).** Audit and
    bound memory (per-connection buffers, scan/batch result sizes,
    streaming snapshot buffers, unbounded channels), add connection
    limits and admission control with a defined overload response (a DynamoDB-shaped throttling/unavailable error code as W-08 already
    does per table, never unbounded queuing), and define disk-full behaviour (the node goes
    read-only or refuses writes with a named error and recovers when
    space returns; never corrupts or acks a write it cannot fsync).
    **Disk-full landed (issue #1185, 2026-10-05):** ENOSPC marks the WAL suspect,
    writes are refused with a named 503 `StorageFull`, and the WAL is rewritten
    from the in-memory log onto free space without a restart (sim corpus
    `ANIMUS_DISK_FULL_SEEDS`; `docs/resource-bounds.md` section 3). LSM-engine ENOSPC (#1218), leader step-down (#1219),
    the panic export (#1220) and the real-tmpfs test (`chaos_disk_full`, #1221)
    have since landed. Each
    bound gets a sim test with fault injection where possible and a
    `ProdEnv` test where not.
  - **(e) Operations runbook (independent; M).** `docs/runbook/`: node
    replace and decommission (ADR 0032 drain), control-plane quorum
    loss and the unsafe-recovery procedure (tool built for the control plane:
    `animusd recover-control`, ADR 0077; tablet groups: `animus admin tablet-force-new-config`, ADR 0077 phase 2, issue #1273), backup/restore and PITR drill (ADR 0059),
    cert rotation (ADR 0064 section on restart-time `TlsConfig::load()`),
    encryption key rotation (ADR 0069), upgrade procedure per ADR 0073
    (whole-cluster and rolling, C-16 Phase 3 done), capacity planning
    (numbers from `animus-bench` (ADR 0076) and C-17), disk sizing, and a game-day drill
    checklist actually executed once on `kind`.
  - **(f) Observability completeness (independent; M).** SLO definitions
    (availability, p99 latency per op class from `animus-bench`) and alert rules as
    shipped YAML (Prometheus rules) plus a dashboard JSON; a test that
    every metric name referenced in `docs/` and `website/` exists in
    `crates/animus-env/src/metrics.rs` and appears in `/admin/metrics`
    output (grep-driven, in CI); runbook alerts link to runbook pages.
  - **(g) Release engineering (independent; M).** Real versioning (SemVer
    for the binary plus the ADR 0073 format versions, bump policy
    documented), a changelog generated per release, signed multi-arch
    images and binaries (cosign keyless) with SBOM (`cargo cyclonedx` or
    syft) and provenance attestation in `image.yml`, a supported-platform
    matrix (OS, kernel, filesystem — ext4/xfs and fsync semantics —
    architectures, Kubernetes versions via the `kind` matrix), a
    `SECURITY.md` with a disclosure process, and a deprecation policy for
    wire/format changes. **Mechanism landed** (`docs/release.md`,
    `CHANGELOG.md` + `cliff.toml`, `SECURITY.md`, `.github/workflows/
    release.yml`, multi-arch signed `image.yml`, `animusd --version`, the
    `e2e-kind-k8s-compat` job); unvalidated until the first real `v*` tag
    push, and third-party actions are still pinned by major tag, not SHA.
- **Reuse:** `animus-test` oracles and `History`; `corpus-deep.yml`;
  `scripts/e2e-kind.sh`; golden fixtures as fuzz seeds; `cargo deny`;
  metrics seam (ADR 0015); the operator's admin-port drain sequence.
- **Files:** new `fuzz/` (excluded from the workspace build),
  `docs/production-readiness.md`, `docs/runbook/`, `deploy/observability/`,
  `.github/workflows/{fuzz,soak,release}.yml`, `SECURITY.md`,
  `CHANGELOG.md`, plus targeted hardening edits in `animus-node`/`animusd`
  from (d).
- **Tests:** each sub-track is its own test artifact (oracle-checked soak
  histories, chaos e2e legs, fuzz targets, the metrics-exist check, an
  overload test that asserts bounded queueing, a disk-full test).
- **ADR:** [ADR 0074](adr/0074-production-readiness-exit-criteria.md)
  fixes the beta criteria, overload semantics (d) and the release policy
  (g). **Landed 2026-10-04**, together with the checklist
  [`docs/production-readiness.md`](production-readiness.md) (first R-01
  PR; docs only). Verified then: the "absent" claims in **Gap** hold
  (the DynamoDB accept loop in `crates/animusd/src/dynamo.rs` is also
  uncapped, and `ThrottlingException` is not emitted anywhere);
  `ServiceUnavailable` (503) already exists on the wire. Sub-tracks a-g
  remain open; each flips its rows in that doc.
- **PRs:** XL overall and genuinely too large for one reviewable PR, so
  **one workstream PR per independent sub-track, each separately
  mergeable and each in its own session** (the sub-tracks share no code):
  R-01 criteria doc + ADR first (small, unblocks the rest), then c, g, f,
  d, e, a, b in whatever order owners are free. Splitting here is by
  independent change, which `CLAUDE.md` Session operating mode item 3
  allows; it is not a stack.
- **Size:** XL in total (c, e, f, g are M each; a, b, d are L).
- **Depends:** (e) upgrade chapter needs C-16 Phase 3 (rolling upgrades, done);
  (e) capacity planning and (a) need `animus-bench` (ADR 0076; its first curated run is pending); (e)/(d) sizing use C-17;
  (b) real-cluster chaos benefits from the operator e2e leg staying
  green. (c), (f), (g) depend on nothing.

### G-01 Global tables (multi-region) and a topology-aware operator

- **Gap:** multi-region replication is absent, and until this entry it was
  filed under section 6 "Deliberately not planned" (as "a property of the
  managed service"). That framing is no longer right: DynamoDB global
  tables are an **API-visible** feature with two modes, and a self-hosted
  multi-region deployment is a legitimate residency/DR need (ADR 0005's
  motivation). Verified state today: `UpdateTable` with `ReplicaUpdates`
  is rejected by name (`crates/animus-dynamo/src/wire.rs`,
  `UNSUPPORTED_UPDATE_TABLE_KEYS`, error "ReplicaUpdates is not
  supported"); no `CreateGlobalTable`/`UpdateGlobalTable`/
  `DescribeGlobalTable` handlers and no `MultiRegionConsistency` handling
  (grep of `crates/animus-dynamo/src` and `crates/animusd/src`);
  `website/compatibility.html` and `docs.html` say "no global tables".
- **Design observations to carry into the ADR (verified where marked):**
  1. **ADR 0019's 2026-08-23 amendment closed AP because "DynamoDB's wire
     cannot express a per-table replication mode"** (verified in the ADR
     text). That premise needs revisiting, not just ignoring: as I recall
     AWS's global tables v2 (version 2019.11.21) expose
     `MultiRegionConsistency` (`EVENTUAL` for MREC, `STRONG` for MRSC) via
     `CreateTable`/`UpdateTable` `ReplicaUpdates`, which *is* a wire-level
     per-table replication mode (the legacy 2017.11.29 API,
     `CreateGlobalTable`/`UpdateGlobalTable`, also exists). **Verified
     in ADR 0075 section 0 (via AWS doc search extracts; direct page fetches
     were blocked, so a re-read is listed as open): exact parameter names,
     MRSC = exactly three regions or two plus a witness, and MRSC's
     restrictions (no TTL, LSI or transactions).** The ADR must state that each region stays CP *locally*
     (per-tablet Raft), that MRSC is a CP cross-region mode, and that MREC
     is the one place the system becomes AP-shaped (async, multi-active,
     last-writer-wins per item) — a per-table property now reachable from
     the wire, which is the precise thing ADR 0019 said could not happen.
     It does not revive the old `ReplicationMode`/Accord machinery (deleted;
     see git history), it scopes a new cross-region layer on top of the
     CP tablets.
  2. **What the existing code gives us.** Placement has residency
     `required_labels` and `SpreadPolicy` failure-domain spread
     (`crates/animus-placement/src/lib.rs`, ADR 0005); members carry
     `labels` in replicated `Metadata` (`crates/animus-control/src/meta.rs`,
     `Member.labels`); `HlcTimestamp` exists (`crates/animus-cp-data/src/
     hlc.rs`) and every row version carries one; the per-tablet change log
     records old/new images (`animus_item::index::ChangeRecord`) and feeds
     Streams, GSIs, TTL, backup and PITR consumers (ADR 0041-0043).
  3. **But nothing sets labels or policies in production today**
     (verified): self-registration passes `BTreeMap::new()`
     (`crates/animusd/src/lib.rs`, the `register_node` call in the node
     startup tail); the only label inputs are the admin
     `/admin/member/add` / `admin_add_control_member` calls; and table
     creation always installs `PlacementPolicy::simple("cp-rf", ..)` with
     no residency and no spread (`crates/animusd/src/schema.rs`
     `SetTabletPolicy`). `ClusterConfig` has no labels field. The
     operator emits no pod anti-affinity, topology spread constraints or
     node selectors (grep of `crates/animus-operator/src`: only the
     `NetworkPolicy` and resource `Quantity` hits). So even single-cluster
     zone spreading is not wired end to end, regardless of the placement
     engine's capability.
  4. **MRSC cost (design constraint, quantify in the ADR).** One Raft
     group spanning regions means every write waits for the nearest-peer
     RTT (tens of ms between nearby regions, ~70-100 ms transatlantic),
     and every `ConsistentRead: true` read pays a ReadIndex quorum
     confirmation across regions, because the ReadIndex path needs a
     majority round trip (ADR 0016/0017). `ConsistentRead: false` reads
     stay local (ADR 0055). Leader placement matters: no leader-locality
     preference was found in the tree by grep, so leadership lands where an
     election timeout fires first; the ADR must decide on a preferred-
     leader/transfer mechanism and on election timeouts tuned for WAN RTT.
  5. **MREC design sketch.** Per-region cluster (full CP locally);
     per-table, per-tablet replication agent reads the change log (the
     same consumer shape as the backup/PITR sealer), ships records to peer
     regions' clusters over the wire/TLS (ADR 0064), applies them with
     last-writer-wins on `(HLC, region id)` as the deterministic
     tiebreak, never re-replicating a replicated write (origin-region
     stamp), replicates TTL deletes (as AWS does; verified, ADR 0075 V15), and defines
     stream records for replicated writes to match AWS (verified, ADR 0075 section 4.7 and V13/V15). Transactions are region-local in AWS global tables
     (verified, ADR 0075 V14): do not replicate atomically. HLC skew across
     regions bounds LWW fairness; document it. Deterministic simulation
     applies: a multi-cluster `SimCluster` with a WAN partition/latency
     model is part of the work.
- **Plan (staged, each stage independently valuable and mergeable):**
  - **G-a Topology-aware single-cluster operator (S-M, independent, do
    now). LANDED 2026-10-04 (branch `g01-a-topology-placement`; see the ADR 0005/0060
    2026-10-04 amendments): labels input (`--label`/`--labels-file`/config
    `labels`), operator node-topology annotations + spread hints, zone-spread
    default policy, `sim_cluster_zone_placement` corpus. Known limits: policy
    fixed at table creation; labels fixed at first registration.** Add a labels input to `ClusterConfig`/`animusd` flags
    (additive `#[serde(default)]`, ADR 0035 discipline, ADR 0073 format
    rules) so a node self-registers with labels; have the operator inject
    the pod's node `topology.kubernetes.io/region` and `/zone` labels
    (downward API cannot read node labels directly — use an init
    container or the operator resolving pod-to-node after scheduling;
    decide in the ADR) and emit `topologySpreadConstraints` /
    pod anti-affinity on the `StatefulSet`; make table creation use a
    policy with `SpreadPolicy` over the zone key when the cluster has
    >= RF distinct zones (best-effort otherwise, as `replan_repair`
    already is). Tests: `desired::statefulset` unit tests, a placement
    corpus over `SimCluster` with labelled nodes (kill a zone), and the
    `kind` smoke with zone-labelled nodes.
  - **G-b The ADR (S) — WRITTEN 2026-10-04 as
    [ADR 0075](adr/0075-global-tables.md) (Proposed).** Revisit ADR 0019's premise as above, choose the
    MRSC/MREC scope, the wire surface (`ReplicaUpdates`,
    `DescribeTable` replica fields, `MultiRegionConsistency`), the ADR 0072
    limits catalogue entries (compiled-in, AWS-faithful), and gate every
    new `Metadata`/wire surface behind the ADR 0073 Phase 2 cluster-version
    gate. Next free ADR number: **0075** at time of writing.
  - **G-c MRSC as a geo-distributed per-tablet Raft group — LANDED
    2026-10-05 (ADR 0075 "G-c as built"; one PR, #1225).** `UpdateTable`
    `ReplicaUpdates` + `MultiRegionConsistency: STRONG` (3 regions, or 2 +
    a witness) on an empty table converts it; behind `Gate::GlobalTables`
    (cluster version 2, `animus cluster finalize`). Region-pinned one-per-
    region placement with in-region repair, the preferred-leader mechanism,
    witness hiding, MRSC restrictions (no TTL/LSI/transactions), the
    `DescribeTable` fields, `/admin/global-tables`, `animus table
    preferred-leader`, the decommission guard, `spec.maxRegionRttMs`, and the
    `sim_cluster_mrsc` + `preferred_leader_corpus` corpora (nightly in
    `corpus-deep.yml`). **Residuals:** witness may transiently lead (no campaign
    suppression); control-voter region placement is not enforced (only
    warned about); AWS field names/error texts unverified against the live
    API; no WAN cost numbers (`animus-bench` cross-region variant); no lease
    reads. The original design notes follow.
  - **(Design notes) G-c MRSC as a geo-distributed per-tablet Raft group (L, likely the
    cheapest wire-visible mode).** Reuses the CP machinery: a table whose
    replicas are placed across regions by residency/failure-domain labels
    (region key), WAN-tuned election and heartbeat timeouts per group,
    preferred-leader placement, `ReplicaUpdates` on `UpdateTable` mapping
    to replica additions via the existing `CasTabletReplicas` /
    `reconfigure_step` path. Needs one logical cluster spanning regions
    (control plane included: quorum placement across at least 3 regions);
    this is "stretch cluster", not federation. Measured cost goes into
    `animus-bench`'s results (ADR 0076; cross-region topology variant).
    **Groundwork landed (branch `g01-c-wan-groundwork`, ADR 0075's
    2026-10-04 amendment):** the per-group WAN Raft timing profile
    (`animus_control::timing`, `RaftCore::set_timing`, wired into the cp-data
    reconciler and the control group, `max_region_rtt_ms` /
    `--max-region-rtt-ms`), the region-aware control-voter admin check, and the
    `ANIMUS_WAN_TIMING_SEEDS` corpus with a LAN-forced negative control. It is
    node-local and derived from existing `Member.labels`: no replicated field,
    command or format change. **Still gated on P2-B/P2-C:** preferred-leader
    placement, `ReplicaUpdates` mapping, the MRSC table mode and wire surface;
    **still open independent of the gate:** control-only voters' labels (need
    G-a's config-borne labels) and the `gen-config` warning.
  - **G-d MREC async replication with LWW (XL).** The agent in item 5
    above, plus replicated-TTL, stream parity and a multi-cluster
    `SimCluster` WAN corpus (seeded partitions, duplicate/reordered
    delivery, region failure and heal, concurrent conflicting writes from
    both regions: convergence and LWW determinism asserted by
    `check_convergence`-style oracles).
    **Landed 2026-10-06 (ADR 0075 "G-d as built (M0-M6)"), simulation-proven**
    behind `Gate::MrecReplication` (cluster version 3): `UpdateTable
    ReplicaUpdates` create/delete saga, stamped LWW apply, per-(tablet, peer)
    shipper, TTL sync, split lineage by unfiltered scan, the `SimWorld`
    multi-cluster corpus (`ANIMUS_MREC_SEEDS`, nightly), the `/admin/global-tables`
    MREC rows and one real-process two-cluster test over mutual TLS. **Residuals:**
    no WAN cost or latency number (the `animus-bench` cross-region variant is
    still owed); cluster-wide lag
    aggregation and alerting; AWS wire
    names unverified (ADR 0075 section 0); the other gaps are listed at the end
    of the ADR's amendment.
  - **G-e Operator multi-cluster federation (L) - MREC half built
    2026-10-06** (`spec.region`/`spec.peers`, peer CA trust (MREC-only via `peer_ca_path`, issue #1253), NetworkPolicy,
    `PeerReachable`; ADR 0075 "G-e as built"). **Residuals:** the two-cluster
    `kind` e2e is unwritten and nothing is verified against a real API server;
    stretch-segment federation (MRSC over several Kubernetes clusters), peer
    endpoint auto-discovery and a source-address peer NetworkPolicy stay
    deferred. Original scope: One `AnimusCluster` per
    Kubernetes cluster/region plus a federating resource or peer spec
    (cross-cluster endpoint discovery, peer TLS trust per ADR 0064,
    NetworkPolicy/egress for the peer ports, ordered replica-add on
    `ReplicaUpdates`); only needed for G-d (G-c's stretch cluster could be
    one `AnimusCluster` over a mesh, but multi-k8s-cluster pod networking
    is the same problem — decide in the ADR).
- **Reuse:** placement `required_labels`/`SpreadPolicy`; `Member.labels`;
  `CasTabletReplicas`/`reconfigure_step`; `HlcTimestamp`; the change log
  and its consumer pattern; `SimCluster` fault model; operator
  `desired::*` builders; ADR 0073 Phase 2 gate; `limits` (ADR 0072).
- **Files:** `crates/animus-operator/src/{crd.rs,desired/}`,
  `crates/animusd/src/{config.rs,schema.rs,main.rs}`,
  `crates/animus-dynamo/src/wire.rs` (the `ReplicaUpdates` rejection),
  `crates/animus-placement`, `crates/animus-control/src/meta.rs`, a new
  replication-agent module (G-d), `website/compatibility.html`,
  `docs.html`, `index.html`.
- **Tests:** per stage as above; every distributed stage lands with a
  seeded fault-injecting simulation (CLAUDE.md conventions), G-c/G-d with
  region-level partitions; `kind` e2e for G-a and G-e.
- **ADR:** G-b is the new ADR; amend ADR 0019 (the AP-closure premise),
  ADR 0005 (labels become populated), ADR 0060 (operator), ADR 0072.
- **PRs:** **multi-PR, one workstream PR per stage** (G-a, G-b, G-c, G-d,
  G-e), each independently mergeable and delivered in its own session.
  This is not a stack: the stages are separable by value (G-a is useful to
  every multi-AZ deployment, G-c alone gives a strongly-consistent
  multi-region table), and a single PR would span the operator, the
  control plane, the data plane and the wire.
- **Size:** XL in total (G-a S-M, G-b S, G-c L, G-d XL, G-e L).
- **Depends:** G-a and G-b: none, start now. G-c, G-d, G-e: ADR 0073
  Phase 2 (C-16: a replicated cluster version / feature gate, so the new
  `Metadata` and wire surfaces are not unguarded; P2-A and P2-C have landed, P2-B and
  P2-D have not), G-b, and ADR 0072 limits. G-c benefits from `animus-bench` (ADR 0076) to quantify
  WAN cost. Reverses the global-tables clause of section 6.

## 4. Operator surfaces: admin API, dashboard, console, CLI

Conventions (verified): a new admin route needs a match arm in
`crates/animus-node/src/admin.rs:36-79`, an `AdminHost` trait method, the
`FakeHost` stub in that file's tests, and a handler in
`crates/animusd/src/admin.rs`. A new dashboard tab needs a section in
`dashboard.html`, a `dashboard_X.js`, an `include_str!` in `dashboard.rs`,
a `<script>` tag, and a `ROLE_TABS` entry (`dashboard_core.js:538`).
Dashboard tests: `crates/animusd/tests/dashboard_endpoint.rs`; admin
tests: `admin_endpoint.rs`. CLI arg parsing is unit-tested via `admin_request`
(`crates/animus-cli/src/main.rs`); nothing opens a socket. Console widening:
`ConsoleBackend` in `crates/animus-node/src/console.rs` plus the
`animusd` impl, tests in `tests/console_*.rs`. The dashboard's only
mutation idiom is `postJSON("/admin/data/dynamo", {op, payload})` with a
`window.confirm` guard.

U-08 CLI parity landed in full 2026-09-06: (i) landed 2026-09-04
(`admin_request` pure arg parser + eight flat GET arms in `animus-cli`);
(ii) landed 2026-09-06 (six dynamo-proxy wrappers — `backup-create`/
`backup-delete`/`restore`/`pitr-enable`/`pitr-disable`/`ttl`/`stream`,
each an `admin_request` arm posting `{op, payload}` to `/admin/data/dynamo`
with the exact wire shapes the dashboard already sends for these actions;
see ADR 0020's matching 2026-09-06 as-built note). Nothing outstanding
here.

---

## 5. Documentation

D-01 (the stale-prose sweep) and S-07a landed 2026-09-02; waves 1 and 2
landed 2026-09-04; S-01's own website update (moving its "Planned" pill to
"Works today" and correcting the "no TLS"/"trusted network" statements
across `index.html`, `architecture.html`, `how-it-works.html`, `docs.html`,
`install.html`) landed 2026-09-05 alongside ADR 0064's closing amendment.
Nothing outstanding here at present — add a row when the next
documentation-lagging-code gap turns up.

---

## 6. Deliberately not planned

- **Shrink / dilution of tablet count.** ADR 0044 records this as an
  accepted permanent cost; any fix is a from-scratch redesign that must
  first re-litigate the merge rejection in a new ADR. No PR without that.
- **Metadata as a real tablet (ADR 0039).** Gated on operational evidence
  that control-plane scale is the bottleneck and on ADR 0018 stability.
  Not a sizing question yet; C-17 proposes the measured thresholds that
  would reopen it.
- **On-demand/provisioned billing, Lambda triggers, DAX, CloudWatch,
  Kinesis destinations, Contributor Insights, replica auto-scaling.**
  Properties of the managed service, declared out of scope on
  `website/compatibility.html`. (**Global tables were removed from this
  list 2026-10-04** — they are API-visible, not a billing property; see
  G-01.) W-08 (landed 2026-09-05, ADR 0065) gives
  real per-table throttling in DynamoDB capacity units without a billing
  meter — `BillingMode`/`ProvisionedThroughput` are supported and enforced,
  but nothing here meters or invoices.

---

## 7. Sequencing

Waves are ordered by risk and dependency, not importance. Items within a
wave are independent and can run in parallel.

| Wave | Items | Why here |
|---|---|---|
| 1 | *landed 2026-09-04* (W-02, W-04, W-05, W-06, U-01, U-08(i), C-04 E1) | Small, ADR-free, no cross-deps |
| 2 | *landed 2026-09-04* (W-01, W-10, W-11, S-06, U-02, U-03, U-04, U-06) | Depends only on wave 1 |
| 2.5 | *landed 2026-09-05* (C-04 D1) | No cross-deps; run before C-01 |
| — | *landed 2026-09-05* (W-09) | Closed ADR 0034's deferred bullet ahead of wave 3 |
| — | *landed 2026-09-05* (W-08) | Per-table throttling (ADR 0065), all four steps |
| — | *landed 2026-09-05* (W-08b) | Throughput-derived minimum tablet count (ADR 0067), a direct W-08 follow-up |
| 3 | *U-05, U-07, U-08(ii) landed 2026-09-06* | No ordering constraint remains |
| 4 | *landed 2026-09-05* (S-02) | Highest blast radius (C-01 landed 2026-09-05 — see ADR 0054; S-01 landed 2026-09-05 — see ADR 0064; S-02 — see ADR 0066) |
| 5 | *S-04, S-05, S-07b–d, C-02, C-05 all landed 2026-09-06* | S-05 strictly after S-04 |
| 6 | *S-03 complete 2026-09-07 (all 3 PRs, ADR 0069)*; *S-07e/S-07 complete 2026-09-07 (ADR 0070)*; *C-03 assessed 2026-09-07 — deferred, no PRs planned (see ADR 0044's matching amendment; reopen thresholds now in C-17)*; *W-07 landed (PRs 1-5, ADR 0071)* | XL or gated on earlier waves |
| 7 | C-06 (closed 2026-09-08 — all seven PRs landed: #728, #729, #732, #748, #750, #756, plus this PR; issues #731 and #737 both fixed 2026-09-07) | Gated on C-04 (closed 2026-09-07) — the D4 `Reconciler` and D3 generic dispatch cores it builds on |
| 8 | C-07 (closed 2026-09-08 — all six PRs landed: #758, #759, #760, #761, #762, plus PR 6) | Gated on C-04 (closed) and C-06 (closed) — the same generic dispatch cores, plus C-06's own Transact widening |
| 9 | C-08 (closed 2026-09-08 — all eight PRs landed: #764, #765, #766, #767, #773, #776, #777, PR 8) | Gated on C-04 (closed), C-06 (closed), and C-07 (closed) — the same generic dispatch cores, plus rung C5's own widening of `ClientCtx`'s field types |
| 10 | C-09 (closed 2026-09-09 — all six PRs landed: #780, #782, #785, #786, #787, plus PR 6) | Gated on C-08 (closed) — C-08's own close-out recommendation, stacked directly on it |
| 11 | C-10 (closed 2026-09-09 — all seven PRs landed: #789, #790, #791, #792, #793, #794, plus PR 7) | Gated on C-09 (closed) — the next unowned residual group per C-08's and C-09's own close-outs |
| 12 | C-11 (closed 2026-09-09 — all four PRs landed: #796, #797, #799, plus PR 4) | Gated on C-10 (closed) — the next unowned residual group per C-08's, C-09's, and C-10's own close-outs; proceeded without an explicit maintainer sequencing instruction, per Rung J's own close-out recommendation (see the C-11 entry's own note) |
| 13 | C-12 (closed 2026-09-09 — all nine PRs landed: #806, #808, #822, #823, #824, #825, #826, #827, plus PR 5) | Gated on C-11 (closed) — the next unowned residual group per C-08's, C-09's, C-10's, and C-11's own close-outs; taken up per Rung K's own close-out recommendation |
| 14 | C-13 (closed 2026-09-13 — all seven PRs landed — seed/join discovery under `SimCluster`, ADR 0061 rung M) | Gated on C-12 (closed) — the next unowned residual group per C-08's through C-12's own close-outs |
| 15 | C-14 (closed 2026-09-14 — all five PRs landed: #876, #884, #886, #887, plus PR 5 — combined control-plane voter growth under `SimCluster`, ADR 0061 rung N) | Gated on C-13 (closed) — the one residual C-13 PR 6 named precisely: a fresh `RaftNode<SimEnv>` joining the live control quorum after construction |
| 16 | C-15 (closed 2026-09-20 — node assembly/raw `ClientRequest` assess-and-close, ADR 0061 rung O, #997) | Gated on C-14 (closed) — the last class-D group C-14's own close-out confirmed still unowned |
| 17 | S-08 (S3 credentials/multipart; landed 2026-10-04); G-01 stage G-a + G-b (topology-aware operator, global-tables ADR); R-01 sub-tracks c (fuzzing), f (observability), g (release engineering) | All independent of each other and of the open C-16 phases; no ordering constraint |
| 18 | C-17 (scale/density), R-01 sub-tracks a (soak), b (chaos), d (resource bounds), e (runbook) | C-17 Tier 2 and R-01 (a)/(e) capacity planning need `animus-bench`'s generator (landed, ADR 0076); C-17 Tier 1 and R-01 (b)/(d) can start earlier |
| 19 | G-01 stage G-e (federation); G-c (MRSC stretch) landed 2026-10-05, G-d (MREC) 2026-10-06 | G-c: done (ADR 0075 "G-c as built"; residuals under G-01 above). G-d: done 2026-10-06, simulation-proven (ADR 0075 "G-d as built"; gate `MrecReplication`, version 3; residuals under G-01 above). G-e: still open (C-16 Phase 2 is done; it adds its own gate if it needs one). `animus-bench` (ADR 0076) cross-region variant still owed to quantify WAN cost |
| 20 | R-01 runbook upgrade chapter | C-16 Phase 3 (rolling upgrades) is done: `docs/runbook/upgrade.md` carries the rolling and operator procedures |

Open issues mapped: none left (#375 closed by W-01, #319 by W-05). Filed
from wave 2's own findings: #590 (the operator still emits the deleted
`--split-mode` flag) and #591 (a `control_only` relay-budget flake). The flaky-test issues
(#280, #298, #418, #447, #539) are correctness work under the green
invariant, not roadmap items, and take precedence over any wave.

---

**Addendum, 2026-09-07 (C-04 D4 PR 3 landed)**: dropped-table GC (ADR 0024)
now has deterministic `SimCluster` coverage —
`crates/animusd/src/sim_cluster_dynamo_drop_table.rs`, driven through the
real `DeleteTable` wire operation (already `<E, R>`-generic since D3 PR 2a,
no new widening needed). Four of five scenarios converge cleanly (base
table, GSI cascade, create-then-immediately-drop race, drop off a
rebalanced replica set); the fifth (a node crashed while hosting the table,
restarted after the drop) found a real, previously-uncharacterized reclaim
gap — `host::Reconciler::gather_facts` derives every fact solely from
`Metadata`'s current tablet map, so a node offline across a drop's whole
commit-and-converge window can never rediscover, and therefore never
reclaims, its own leftover tablet engine on restart. Kept as one
`#[ignore]`d regression rather than fixed (out of this PR's own
driver-plus-assertions scope); see ADR 0061's matching 2026-09-07 "D4 PR 3"
amendment for the full account and `crates/animusd/CLAUDE.md`'s SimCluster
section for the pointer. `crates/animusd/tests/drop_table_gc.rs` and
`drop_table_index_cascade.rs` stay whole and unconverted — every test in
both interleaves real-disk WAL-file assertions with metadata/hosting
convergence in one body, which this fixture's `MemoryEngine` tier cannot
stand in for. What remains open for D4 (PRs 2, 4, 5, unchanged): auto-split
needs `auto_split_loop`'s own `tokio::time` conversion; join/growth needs
an add-node capability; the backup janitor needs `client_ctx_host.rs`'s
impls widened.

---

**Addendum, 2026-09-07 (issue #722 closed, D4 PR 3's own finding fixed)**:
the crashed-during-the-drop reclaim gap the addendum above reports (a node
offline across a table drop's whole commit-and-converge window never
rediscovering, and therefore never reclaiming, its own leftover tablet
engine on restart) is fixed — `animus_cp_data::host::EngineFactory` gained
`local_tablets()`, a second, restart-surviving fact source the reconciler
consults exactly once per process lifetime (its very first tick), folded
into `plan`'s existing reclaim path via a `known`-set safety argument (an
engine only ever exists locally for a tablet id this node has itself
observed as real, so an id absent from both the current tablet map and
every live in-place-split intent's own children is always a genuine
leftover). The formerly-`#[ignore]`d `SimCluster` regression is now a
positive assertion, and a matching real-disk regression landed in
`crates/animusd/tests/drop_table_gc.rs`. See ADR 0024's and ADR 0061's
matching 2026-09-07 amendments for the full account, and
`crates/animus-cp-data/CLAUDE.md`'s host-module entry for the mechanism as
shipped. This closes the one open item D4 PR 3 itself deliberately left
outstanding; D4 PRs 2, 4, 5 remain open, unchanged by this fix.

---

**Addendum, 2026-09-07 (C-04 D4 PR 2 landed)**: the auto-split BYTE
trigger's own `tokio::time` residual D4 PR 1 named is closed —
`auto_split_loop` is now `<E: Env, R: RelayClient>`-generic (`Nanos`-keyed
cooldown/confirm maps instead of `tokio::time::Instant`), `index_drain::
{inplace_split_driver_tick, gsi_caught_up}` widened the same way so
`SimCluster::drive_inplace_split_cutover` can manually drive the fork's
own `MetaCommand::CutoverSplit` (this fixture still never spawns
`change_consumer_loop` as a background loop), and `SimCluster::
set_auto_split_thresholds` (defaulted off, mirroring D4 PR 1's own
`heartbeat_loop` spawn) is the new opt-in knob. Five deterministic
scenarios in the new `sim_cluster_auto_split.rs`, replayed at 5 seeds each
(10 tests): a byte-threshold crossing forking exactly once with every
pre-split key still wire-readable; staying below threshold over a long
window; a regrown child forking again after modest writes don't; a
leadership move mid-window still yielding exactly one fork; a crashed-and-
restarted node converging via the issue #722 fix. `cargo test -p animusd
--lib`: 321 → 331 (+10, 0 regressions). Two `cp_plane.rs` tests removed in
favor of the new sim scenarios (`tablet_auto_splits_when_it_grows`,
`already_split_tablet_splits_again_once_it_regrows`); four ProdEnv
tests/files stay for stated reasons (a skewed-value-size quantitative-
balance claim the sim scenarios don't reproduce, the manual raw-key split
path, two Streams-specific tests, one real-thread-paced-writer-timing
test) — see ADR 0034's and ADR 0061's matching 2026-09-07 amendments for
the full account. What remains open for D4: PR 4 (join/growth needs an
add-node capability) and PR 5 (the backup janitor needs `client_ctx_
host.rs`'s impls widened).

---

**Addendum, 2026-09-07 (C-04 D4 PR 5 landed)**: the backup janitor's own
async loop (`animus_node::backup_janitor::backup_janitor_loop`) now has
deterministic `SimCluster` coverage — `client_ctx_host.rs`'s four
`ClientCtx` host-capability impls and `backup_janitor.rs`'s own thin
wrapper widened to `<E: Env, R: RelayClient>` (previously concrete
`ClientCtx` = `ClientCtx<ProdEnv, AnimusdRelayClient>`), zero new
mechanism (every field/method each impl delegates to was already
`E`/`R`-agnostic or already generic). `SimCluster` now builds every node's
`backup_store` as a `BackupStoreHandle::S3` wrapping a clone of ONE shared
`SimSegmentStore` (a real S3 bucket has no per-node locality, so this is
the faithful choice, not a placeholder) and spawns the janitor loop
unconditionally on every node, mirroring D4 PR 1's own `heartbeat_loop`
spawn. Five scenarios in the new `sim_cluster_backup_janitor.rs` (12 tests
including `_over_seeds` siblings): a deleted backup reclaimed, a failed
backup reclaimed, leader gating (a follower never touches the store) plus
a real leadership-transfer handoff mid-reclaim converging cleanly, a
crashed-and-restarted control leader converging via the survivors' own
reclaim, and an untouched `Available` backup left alone. `cargo test -p
animusd --lib`: 331 → 343 (+12, 0 regressions). No janitor bug found —
one harness-only gotcha was found and fixed (a `propose`-then-immediate-
`crash` scenario must let the entry replicate before crashing its own
proposer, or the entry is stranded and lost rather than inherited by the
survivors; see ADR 0061's and `docs/engineering-lessons.md`'s matching
entries). `dynamo_backup.rs`'s own janitor-convergence assertion stays on
`ProdEnv`, fused into one long wire-shape test `SimCluster` cannot
reach — nothing separable to move. **This closes D4 PR 5. What remains
open for D4: PR 4 (join/growth needs an add-node capability).**

---

**Addendum, 2026-09-07 (C-04 D4 PR 4 landed, closing D4 and C-04)**: the
last of the four D4 rungs — join/growth/decommission sequencing (ADR
0030/0032) — now has deterministic `SimCluster` coverage. `SimCluster`
gains a `grow(role)`/`drain(node)`/`remove(node)` fixture surface (five new
signatures total, `crates/animusd/src/sim_cluster.rs`): `grow` adds a
data-only node after construction, installing `ControlHandle::Remote`
(a `RemoteControlClient` mirroring against the existing control quorum) for
the first time under `SimEnv` — a new `SimEnv`-native reimplementation of
`animusd`'s own `remote_metadata_watch_loop`'s long-poll protocol
(`spawn_remote_mirror_sync_loop`, since the production function's own
`ClientCtx<ProdEnv>`-bound signature and real `tokio::time::sleep` can't run
under `SimEnv` at all) drives the identical wire round trip against the
identical `RemoteControlClient` type production uses; `drain`/`remove` drive
the REAL `ClientCtx::admin_drain`/`admin_remove_member` primitives, already
`<E, R>`-generic since rung C5. `role = "combined"` (a new control-plane
voter) was scoped and deferred — it needs `self.controls` itself to grow, a
materially different mechanism than a data-only node's mirror; documented
as a named follow-up, not attempted. Five scenarios in the new
`crates/animusd/src/sim_cluster_growth.rs`, replayed at 5 seeds each: grow
converges and serves a genuinely forwarded write/read; growth then a real
rebalance places (and tears down the moved-away replica of) a table onto
the new node; grow-then-drain-then-remove re-homes every replica with no
zombie group and never reuses the removed node's id; a control-plane leader
crash between `grow`'s own two registration proposes still converges once a
new leader takes over; and the mirror's long-poll recovers from a full
partition of the new node from every control voter. No product bug found —
the `ControlHandle::Remote`-under-`SimEnv` path (new surface, and the
likeliest place for one) held at every seed tried. See ADR 0061's "D4 PR 4"
amendment, and ADR 0030's/ADR 0032's matching 2026-09-07 amendments, for
the full account.

**This closes D4, and with it C-04.** All four D4 rungs (auto-split byte
trigger, dropped-table GC, the backup janitor, and this PR's join/growth/
decommission) now have deterministic `SimCluster` coverage; issues #715 and
#722 (found and fixed along the way) are both closed. What remains
unowned by C-04 or any other planned rung, per the D3-closing residual
inventory above: Transact/PartiQL (D2's own named residuals), Streams, TTL,
admin/console/dashboard HTTP, the control/data role split, and `--config`
bring-up — none scoped to a future C-04 rung as of this close.
