#!/usr/bin/env bash
# End-to-end smoke test for the animus-operator + AnimusCluster CRD against a
# real `kind` cluster (ADR 0060). Not a substitute for `cargo test -p
# animus-operator`'s pure-builder unit suite (`deploy/operator/README.md`'s
# "what the operator does not do yet" list before this script existed) — this
# is the thing that suite structurally cannot prove: that the operator's YAML
# actually schedules a real 3-node AnimusDB cluster that bootstraps, serves
# the DynamoDB wire, and survives a scale-up.
#
# The operator itself runs OUT of the kind cluster for this smoke (built with
# `cargo build -p animus-operator`, then run directly — `animus-operator
# run` — against the kind cluster's own API server via a scoped kubeconfig)
# — in-cluster deployment of the operator's own container
# image (`deploy/operator/deployment.yaml`) is exercised in production, not
# here; this script only proves the reconcile logic against a real API
# server + real kubelets/kube-controller-manager, which is the part no unit
# test can reach.
#
# Assumes: docker, kind, kubectl on PATH, and a docker daemon reachable.
#
# S-07b: the AnimusCluster manifest always sets `spec.segmentStore:
# dir:<data-mount>/segments` (the non-S3 store CRD surface), and the plain
# path checks `GET /admin/segment-store` reports `store.kind: "fs"` right
# after the pod readiness wait — no separate CI job, no gating env var,
# since a `dir:` path needs no external dependency the way MinIO (E2E_S3)
# or cert-manager (E2E_TLS) do. `segmentStore`, not `backupStore`, so this
# composes with the pre-existing E2E_S3=1 leg below (which sets
# `spec.s3.backupStore` — the two backup-store fields together would be a
# rejected conflict).
#
# S-07c: the operator applies a `{name}-pdb` PodDisruptionBudget for every
# cluster now (`crate::desired::poddisruptionbudget`), with `maxUnavailable`
# derived from `nodes`/`controlNodes` rather than a constant. This manifest's
# own 3-node/3-controlNodes shape computes exactly 1
# (floor((3-1)/2) for both the control-plane and RF-capped data-plane
# terms) — checked once right after the initial 3/3-ready wait, and again
# after the scale-up to 4 nodes below (pinning that the value is
# scale-invariant once nodes/controlNodes each reach the replication
# factor, see ADR 0060's own "Amendment (2026-09-06): S-07c" section).
#
# S-07d: right after the nodes:3->4 scale-up, `spec.controlNodes` is grown
# 3 -> 4 too (promoting the already-Ready ordinal-3 pod the scale-up just
# added into a real control voter via the operator's own ADR 0037
# `control/member/add` automation), polling `GET /admin/control/members`
# for the new voter count, re-checking the PDB, and re-resolving/re-
# forwarding the serving pod (the config-hash-triggered rolling restart may
# have recycled it) before a final GetItem proves the wire still serves.
# See ADR 0060's own "Control-voter growth (S-07d, 2026-09-06)" section.
#
# Issue #595: this smoke flaked twice with the identical signature — the
# first `CreateTable` (issued once, immediately after the statefulset
# reported 3/3 ready) failing with a 500 whose message is "CreateTable did
# not commit to the control plane in time (no leader reachable?)", the
# diagnostics dump showing one of the three pods `Ready: False` at that
# instant even though every pod had been ready moments earlier:
#   - run 10, https://github.com/animus-db/animus-db/actions/runs/33802730477
#     (main @ ec940df, 2026-09-03, the #573 merge) — pod e2e-1 not ready.
#   - run 13, https://github.com/animus-db/animus-db/actions/runs/33907718968
#     (PR #594 @ 1673f25, 2026-09-04) — pod e2e-0 not ready.
# The root cause (an ADR 0009 pre-vote follower's own `leader_id` clearing
# on a transient one-sided delay, which `/admin/health`'s readiness probe
# read raw) is fixed at the source in `animus-control`/`animusd::admin`
# (see ADR 0020's 2026-09-04 amendment and `docs/engineering-lessons.md`).
# This script carries two independent, complementary hardenings on top of
# that fix, per the issue's own "Ask" (root-cause the leader loss, AND
# treat the first post-bootstrap write as an eventual property): (1) an
# explicit readiness wait on the SAME pod the DynamoDB wire calls will hit,
# not just the statefulset's aggregate 3/3 count, before ever calling
# `CreateTable`; (2) a bounded converged-or-timeout retry of `CreateTable`
# itself, scoped narrowly to the one transient 500 this issue is about —
# every other error class still fails the run immediately, unchanged.
#
# Env overrides:
#   KIND_NODE_IMAGE  - `kind create cluster --image` value. Unset (CI default)
#                       lets kind pick its own pinned node image; locally,
#                       pass e.g. mirror.gcr.io/kindest/node:v1.34.0 when
#                       Docker Hub's blob CDN is unreachable.
#   ANIMUSD_IMAGE    - the animusd image tag to load into kind and run.
#                       Default: animusd:e2e (built separately, e.g. `docker
#                       build -t animusd:e2e .`).
#   E2E_TLS          - "1" runs the ADR 0064 commit 3 TLS path instead of
#                       plain TCP: installs cert-manager, creates a
#                       self-signed ClusterIssuer, sets spec.tls.certManager
#                       on the AnimusCluster, waits for the Certificate to
#                       be issued, and drives the DynamoDB wire over
#                       `curl --cacert` instead of plain HTTP. Default "0"
#                       (unset) is the pre-existing plain-TCP path, byte-
#                       for-byte unchanged. UNVERIFIED in this sandbox: kind
#                       itself cannot come up here at all (see this repo's
#                       crates/animus-operator/CLAUDE.md e2e section, the
#                       CAP_SYS_RESOURCE note) — this path is new, careful,
#                       `bash -n`-checked code that has not been run end to
#                       end anywhere yet. Treat a first real CI failure here
#                       as "the TLS e2e found its first bug," not as this
#                       comment lying.
#   E2E_S3           - "1" adds an S-04 PR 3 leg on top of the plain-TCP
#                       path (mutually independent of E2E_TLS — either, both,
#                       or neither may be set): deploys a single-pod RustFS
#                       (`rustfs/rustfs`, an Apache-2.0 S3-compatible store)
#                       + Service into the kind cluster, creates its bucket
#                       via a throwaway `amazon/aws-cli` pod, creates the
#                       `access_key_id`/`secret_access_key` credentials Secret
#                       `spec.s3.credentialsSecretName` names, applies the
#                       AnimusCluster with `spec.s3.backupStore` pointing at
#                       `http://rustfs.<ns>.svc:9000` (`allowInsecureHttp:
#                       true` — a loopback-to-the-cluster dev target, never
#                       a real deployment shape), then exercises
#                       `CreateBackup`/`DescribeBackup` over the DynamoDB
#                       wire and checks `GET /admin/backup-store` reports
#                       `"kind":"s3"`. Default "0" (unset) leaves the smoke
#                       byte-for-byte unchanged. UNVERIFIED in this sandbox,
#                       same `CAP_SYS_RESOURCE` reason `E2E_TLS` is above —
#                       written carefully and `bash -n`-checked, never run
#                       end to end anywhere; treat a first real CI failure
#                       on the `e2e-kind-s3` job as this leg finding its
#                       first real bug.
#   E2E_S3_TLS       - "1" adds an https:// leg on top of E2E_S3 (issue
#                       #991): implies E2E_S3=1 even if left unset (forced
#                       inside the script, right after both are read).
#                       `animus-s3`'s outbound TLS path
#                       (`prod::build_tls_connector`, root store from
#                       `rustls_native_certs::load_native_certs`, i.e. only
#                       the runtime image's own `ca-certificates` package)
#                       was, before this leg, proven PRESENT (the package
#                       is installed) but never proven SUFFICIENT (nothing
#                       drove a real `https://` handshake through it).
#                       RustFS gets a second, TLS-terminating container in
#                       front of its own plaintext port (a pinned nginx
#                       sidecar, NGINX_IMAGE, reverse-proxying 9443 -> local
#                       9000), fronted by a cert-manager Certificate off the
#                       same CA hierarchy E2E_TLS installs (that hierarchy
#                       is shared between the two flags — gated on
#                       `E2E_TLS=1 || E2E_S3_TLS=1` — even though each flag
#                       still issues its own leaf certificate), and
#                       `spec.s3.backupStore` points at `https://rustfs.<ns>
#                       .svc:9443` with no `insecure_http`/
#                       `allowInsecureHttp` anywhere. Because the runtime
#                       image runs as a non-root user (Dockerfile's `USER
#                       animus:animus`), the trust anchor cannot be added to
#                       a running pod's OS store the way a root image could
#                       (`kubectl exec` + `update-ca-certificates` needs
#                       root, and there is no product hook either —
#                       `spec.tls`'s CA feeds rustls's own mTLS config
#                       directly and is never merged into the OS store the
#                       S3 path reads) — this leg instead builds a DERIVED
#                       image (`FROM $ANIMUSD_IMAGE`, `USER root`, `COPY`
#                       the e2e CA in, `RUN update-ca-certificates`, back to
#                       `USER animus:animus`), `kind load`s it, and points
#                       the AnimusCluster's own `spec.image` at it instead
#                       of the untrusted base — which is what makes the
#                       positive case (every pod goes Ready, and the
#                       existing CreateBackup/DescribeBackup round trip
#                       succeeds over TLS) prove sufficiency, not mere
#                       presence. Before the AnimusCluster is even applied,
#                       a NEGATIVE check runs a one-off pod on the
#                       UNTRUSTED base image (`animusd --cluster 1
#                       --ephemeral --backup-store 's3://...?
#                       endpoint=https://...'`, credentials via the
#                       `ANIMUS_S3_ACCESS_KEY_ID`/`ANIMUS_S3_SECRET_
#                       ACCESS_KEY` env fallback — `animusd` probes an S3
#                       backup store at startup, so a TLS failure there
#                       fails the process) and asserts it reaches pod phase
#                       `Failed` with both `TLS handshake with rustfs.<ns>
#                       .svc:9443` and `UnknownIssuer` in its logs — proving
#                       the positive case is not vacuously permissive (a
#                       wrong cert/sidecar would fail this negative check
#                       too, differently, which is exactly why it runs
#                       first). An independent `aws --ca-bundle` TLS
#                       pre-check from the bucket-creation pod isolates a
#                       sidecar/cert problem from an animusd trust-store
#                       problem before either matters. Default "0" (unset)
#                       leaves the smoke byte-for-byte unchanged; setting
#                       only E2E_S3_TLS (leaving E2E_S3 unset) still runs
#                       the whole S3 leg, forced on. UNVERIFIED in this
#                       sandbox, same `CAP_SYS_RESOURCE` reason every leg
#                       above is — written carefully and `bash -n`-checked,
#                       never run end to end anywhere; treat a first real
#                       CI failure on the `e2e-kind-s3-tls` job as this leg
#                       finding its first real bug.
#   E2E_UPGRADE      - "1" adds the ADR 0073 Phase 3 (D10) operator-driven
#                       rolling-upgrade leg at the END of the plain-TCP smoke
#                       (mutually exclusive with E2E_TLS/E2E_S3_TLS: the
#                       in-cluster client below speaks plain http). The
#                       cluster is bootstrapped on the PREVIOUS-release image
#                       (ANIMUSD_IMAGE_PREV, default animusd:e2e-prev, built
#                       from the ref pinned in scripts/upgrade-from.txt — see
#                       .github/workflows/upgrade-kind-nightly.yml) with
#                       spec.upgrade.finalize: Auto; after the usual smoke
#                       phases an in-cluster curl client starts a continuous
#                       write loop (retrying each write up to 60s, then
#                       recording a stall), `spec.image` is edited to
#                       ANIMUSD_IMAGE (the current build), and the script
#                       asserts the operator rolls through the gated
#                       partition (never more than one pod unavailable), the
#                       roll reaches status.upgrade.phase=Complete with the
#                       cluster version finalized, and — once the client is
#                       stopped — that every acknowledged write is readable
#                       (ConsistentRead) and no write stalled past its retry
#                       budget. Nightly only (a previous-release image build
#                       plus a full roll is too heavy per push). UNVERIFIED in
#                       this sandbox (kind cannot come up here, see
#                       crates/animus-operator/CLAUDE.md's e2e section):
#                       `bash -n`/shellcheck-checked, never run end to end;
#                       treat a first real nightly failure as this leg finding
#                       its first bug. Also: ANIMUSD_IMAGE_PREV,
#                       E2E_UPGRADE_ROLL_TIMEOUT (default 1500s),
#                       UPGRADE_CLIENT_IMAGE (default curlimages/curl:8.10.1).
#   E2E_ENCRYPTION   - "1" adds an ADR 0069 S-03 PR 3 leg on top of the
#                       plain-TCP path (mutually independent of E2E_TLS/
#                       E2E_S3 — any combination may be set): creates a
#                       `Secret` holding a freshly generated 64-hex-character
#                       key under the operator's one well-known data key
#                       (`crate::desired::cluster_config::
#                       ENCRYPTION_KEY_SECRET_DATA_KEY`, `"key"`), sets
#                       `spec.encryptionKeySecretName` on the AnimusCluster,
#                       then — after the ordinary PutItem below — execs into
#                       the serving pod and greps its own data directory
#                       recursively for the plaintext item value written
#                       earlier (must be ABSENT) and checks `GET
#                       /admin/config` never contains the raw key hex either
#                       (this operator never puts key material in the
#                       generated `ConfigMap`, so this is a belt-and-
#                       suspenders proof, not a documented risk). Default "0"
#                       (unset) leaves the smoke byte-for-byte unchanged.
#                       UNVERIFIED in this sandbox, same `CAP_SYS_RESOURCE`
#                       reason `E2E_TLS`/`E2E_S3` are above — written
#                       carefully and `bash -n`-checked, never run end to end
#                       anywhere; treat a first real CI failure on the
#                       `e2e-kind-encryption` job as this leg finding its
#                       first real bug.
#   E2E_WEBHOOK      - "1" adds an S-07e (ADR 0070) leg on top of the
#                       plain-TCP path (mutually independent of E2E_TLS/
#                       E2E_S3/E2E_ENCRYPTION — any combination may be set):
#                       proves the validating admission webhook actually
#                       rejects a bad AnimusCluster write at the API server,
#                       not merely as a reconciler-side status condition.
#                       Unlike every other leg above, this one needs the
#                       operator running IN-CLUSTER — the API server must be
#                       able to dial the webhook, which an out-of-cluster
#                       `cargo run` process (what every leg, this one
#                       included, still uses for the ordinary reconcile
#                       loop) structurally cannot serve. Rather than moving
#                       the WHOLE operator in-cluster (a materially larger
#                       change — real RBAC/ServiceAccount wiring against a
#                       live API server, and a second controller instance
#                       racing the existing out-of-cluster one over the same
#                       objects), this leg deploys a SECOND, minimal
#                       in-cluster Deployment running `--webhook-only`
#                       (main.rs's own opt-in mode: no reconcile loop, no
#                       Kubernetes client ever built at all — `validate_spec`
#                       is pure, so the webhook itself never touches the
#                       API) — see `crates/animus-operator/CLAUDE.md`'s e2e
#                       section for why this is the deliberately smaller,
#                       honest scope for this PR rather than a full
#                       in-cluster reconciler. Builds the `animus-operator`
#                       image from the same Dockerfile the ANIMUSD_IMAGE
#                       build already warmed (`docker build --target
#                       runtime-operator`, BuildKit cache-mount-shared with
#                       the animusd build above — see the Dockerfile's own
#                       "single cache-mounted compile" comment), generates a
#                       self-signed webhook cert via `openssl` (the
#                       hand-issued-`Secret` path `deploy/operator/
#                       README.md` documents — no cert-manager dependency
#                       for this leg, independent of whatever E2E_TLS did),
#                       deploys it plus a `Service` and a
#                       `ValidatingWebhookConfiguration` scoped to this
#                       leg's own namespace via `namespaceSelector` (so a
#                       webhook outage here can't affect anything outside
#                       this smoke's own objects), then asserts an invalid
#                       `spec.controlNodes` decrease is rejected by the API
#                       server itself (not merely surfaced as a status
#                       condition — this is the property no `cargo test`
#                       run can prove) and a valid edit is still admitted.
#                       Default "0" (unset) leaves the smoke byte-for-byte
#                       unchanged. UNVERIFIED in this sandbox, same
#                       `CAP_SYS_RESOURCE` reason every other leg above is —
#                       written carefully and `bash -n`-checked, never run
#                       end to end anywhere; treat a first real CI failure
#                       on the `e2e-kind-webhook` job as this leg finding
#                       its first real bug.
#
#   E2E_KEEP_CLUSTER - "1" keeps the kind cluster (and the AnimusCluster in it)
#                       alive on exit, for the game-day drill
#                       (docs/runbook/game-day.md) to reuse. On exit it still
#                       stops the background processes it started (port
#                       forwards and the out-of-cluster operator, so nothing
#                       leaks and a rerun is not blocked on ports), but does
#                       NOT delete the kind cluster, and the final "delete
#                       AnimusCluster and verify GC" phase is SKIPPED, so the
#                       3-node cluster is left running. It applies on pass
#                       and on failure (a failed cluster is kept for
#                       debugging). The operator is not kept: restart it with
#                       `KUBECONFIG=<workdir>/kubeconfig cargo run -p
#                       animus-operator -- run` (or apply
#                       deploy/operator/{rbac,deployment}.yaml) before a drill
#                       step that needs reconciliation. The exit message
#                       prints the kubeconfig path, context and the delete
#                       command. A rerun deletes a stale same-named cluster
#                       first, as always.
#
# Exit non-zero on any failure; a trap dumps cluster/operator diagnostics and
# tears down the kind cluster (unless E2E_KEEP_CLUSTER=1) and the background
# processes it started, whether the run passed or failed.

set -euo pipefail

ANIMUSD_IMAGE="${ANIMUSD_IMAGE:-animusd:e2e}"
# The image the AnimusCluster manifest actually uses — plain `$ANIMUSD_IMAGE`
# on every path except E2E_S3_TLS=1, which points this at a derived image
# (built below) that trusts the e2e CA. Keeping `ANIMUSD_IMAGE` itself
# unmodified is deliberate: it is also the untrusted base the E2E_S3_TLS
# negative check runs directly, and reused by E2E_WEBHOOK's own build.
AC_IMAGE="$ANIMUSD_IMAGE"
KIND_NODE_IMAGE="${KIND_NODE_IMAGE:-}"
E2E_TLS="${E2E_TLS:-0}"
CERT_MANAGER_VERSION="v1.16.2"
# Two-step CA hierarchy (issue #913): a bare `selfSigned: {}` ClusterIssuer
# mints exactly one CA Certificate, once, at cluster bring-up — it is never
# referenced by the AnimusCluster's own spec.tls.certManager.issuerRef.
# That CA's Secret then backs a second ClusterIssuer (`ca: {secretName}`)
# which is what actually signs the cluster's leaf certificate. Any future
# reissuance of that leaf (a duration/renewBefore rollover — never a scale
# event, since the SAN list is now node-count-invariant, see
# desired::certificate::dns_names) stays under the same CA key, so pods
# that booted on either side of a reissue still trust each other. See
# docs/adr/0064-tls-on-every-port.md's issue #913 amendment for why a bare
# self-signed issuer, used directly as the leaf issuer, is unsafe for any
# multi-peer mTLS deployment.
BOOTSTRAP_ISSUER_NAME="e2e-selfsigned-bootstrap"
CA_CERT_NAME="e2e-ca"
CA_SECRET_NAME="e2e-ca-secret"
CLUSTER_ISSUER_NAME="e2e-ca-issuer"
E2E_S3="${E2E_S3:-0}"
# Issue #991: an https:// leg on top of E2E_S3 implies E2E_S3=1 even when
# the caller left it unset — see this script's own header doc for E2E_S3_TLS.
E2E_S3_TLS="${E2E_S3_TLS:-0}"
if [ "$E2E_S3_TLS" = "1" ]; then
    E2E_S3="1"
fi
# Pinned on purpose: an unpinned `:latest` on a third-party registry is a
# dependency on someone else's publishing decisions, and #863 is what that
# costs — `minio/minio` and `minio/mc` both stopped resolving on Docker Hub
# and took this leg red on every branch at once. Bump these deliberately.
RUSTFS_IMAGE="${RUSTFS_IMAGE:-rustfs/rustfs:1.0.0-rc.6}"
AWSCLI_IMAGE="${AWSCLI_IMAGE:-amazon/aws-cli:2.36.44}"
# Same pinning discipline, for E2E_S3_TLS=1's own TLS-terminating sidecar in
# front of RustFS (issue #991) — verified to exist on Docker Hub.
NGINX_IMAGE="${NGINX_IMAGE:-nginx:1.28.0-alpine}"
# The UID/GID the rustfs container runs as; its data directory has to be
# writable by that user or startup fails with permission denied.
RUSTFS_UID="10001"
# Throwaway kind-cluster-local credentials — never anything real, and never
# reused outside this one ephemeral cluster's lifetime.
S3_ACCESS_KEY="e2eaccesskey"
S3_SECRET_KEY="e2esecretkey123"
S3_BUCKET="e2e-backups"
S3_CREDS_SECRET_NAME="e2e-s3-creds"
# E2E_S3_TLS=1 object names (issue #991) — see the "deploy RustFS" phase and
# the derived-image/negative-check phases below.
RUSTFS_CERT_NAME="rustfs-tls"
RUSTFS_TLS_SECRET_NAME="rustfs-tls"
RUSTFS_NGINX_CONFIGMAP_NAME="rustfs-nginx-tls-proxy"
TRUSTED_IMAGE_TAG="animusd-e2e:s3-tls-trusted"
S3_TLS_NEGATIVE_POD_NAME="s3-tls-untrusted-check"
E2E_ENCRYPTION="${E2E_ENCRYPTION:-0}"
E2E_UPGRADE="${E2E_UPGRADE:-0}"
E2E_KEEP_CLUSTER="${E2E_KEEP_CLUSTER:-0}"
ANIMUSD_IMAGE_PREV="${ANIMUSD_IMAGE_PREV:-animusd:e2e-prev}"
E2E_UPGRADE_ROLL_TIMEOUT="${E2E_UPGRADE_ROLL_TIMEOUT:-1500}"
UPGRADE_CLIENT_IMAGE="${UPGRADE_CLIENT_IMAGE:-curlimages/curl:8.10.1}"
UPGRADE_CLIENT_POD="upgrade-client"
ENCRYPTION_KEY_SECRET_NAME="e2e-encryption-key"
E2E_WEBHOOK="${E2E_WEBHOOK:-0}"
OPERATOR_IMAGE="${OPERATOR_IMAGE:-animus-operator:e2e}"
WEBHOOK_DEPLOYMENT_NAME="e2e-operator-webhook"
WEBHOOK_SERVICE_NAME="e2e-operator-webhook"
WEBHOOK_SECRET_NAME="e2e-operator-webhook-tls"
WEBHOOK_CONFIG_NAME="e2e-animuscluster-validating-webhook"

CLUSTER_NAME="animus-e2e"
NAMESPACE="animus-e2e"
AC_NAME="e2e"
# S-07b: the pod's own data volume mount path — must match
# crates/animus-operator/src/desired/cluster_config.rs's DATA_DIR constant.
# spec.segmentStore's dir:<path> below is required (AnimusClusterSpec::
# validate_store_spec) to live under this exact prefix.
DATA_MOUNT_DIR="/var/lib/animus"
DYNAMO_LOCAL_PORT="18100"
DYNAMO_REMOTE_PORT="14002" # base_port(14000) + PORT_DYNAMO(2), the CRD's own default base port.
ADMIN_LOCAL_PORT="18101"
ADMIN_REMOTE_PORT="14003" # base_port(14000) + PORT_ADMIN(3) — same numeric port on every
                           # pod (crates/animus-operator/src/desired/cluster_config.rs's own
                           # doc: unlike the local-dev `--cluster N` port stride, a k8s pod
                           # gets its own IP, so every pod binds the identical six ports).

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/animus-e2e-kind.XXXXXX")"
KIND_KUBECONFIG="${WORKDIR}/kubeconfig"
OPERATOR_LOG="${WORKDIR}/operator.log"
PORT_FORWARD_LOG="${WORKDIR}/port-forward.log"
# The current port-forward's own PID, on disk rather than only in the
# `$PORT_FORWARD_PID` shell variable (issue #913, webhook leg): a file
# survives a subshell boundary a variable assignment does not.
# `resolve_and_forward_dynamo_pod` is called both directly (a plain
# top-level statement) and from inside a `$(...)` command substitution
# (`control_voters_reading`'s own self-heal, itself invoked from a
# `wait_for_progress` probe) — a `PORT_FORWARD_PID=$!` made *inside* that
# substitution's subshell vanishes the instant the subshell exits, so the
# parent shell's own copy of the variable stays stale while the actual
# `kubectl port-forward` process it just spawned keeps running,
# untracked, holding the two local ports open forever (an orphan the next
# `resolve_and_forward_dynamo_pod` call can never kill because it only
# ever looks at its own now-wrong `$PORT_FORWARD_PID`).
PORT_FORWARD_PID_FILE="${WORKDIR}/port-forward.pid"
MANIFEST_FILE="${WORKDIR}/animuscluster.yaml"
CA_FILE="${WORKDIR}/ca.crt"
# E2E_S3_TLS=1 only (issue #991): the e2e CA's own PEM bytes, extracted
# directly from cert-manager's `$CA_SECRET_NAME` (not from `$CA_FILE` above,
# which is only ever populated under E2E_TLS=1 and reads a *different*
# Secret — the AnimusCluster's own leaf's copy of `ca.crt`). Used to build
# the derived trusted image and to hand the bucket-creation pod's own TLS
# pre-check a `--ca-bundle` file.
E2E_CA_FILE="${WORKDIR}/e2e-rustfs-ca.crt"
# Every `curl` hitting the dynamo OR the admin port, plain or TLS — kept as
# arrays so "no extra args" (plain path) and "--cacert ... --resolve ..."
# (TLS path) compose the same call sites without a second, near-duplicate
# function. `spec.tls` turns TLS on for every port this cluster binds, not
# just dynamo (ADR 0064) — the admin-port readiness probes below
# (`admin_port_forward_ready`/`admin_health_ready`) need the identical
# treatment, or they'd TLS-handshake-fail against a server-only-TLS admin
# port under `E2E_TLS=1`. `ADMIN_HOST` reuses the same hostname as
# `DYNAMO_HOST` (a name already covered by the issued cert's SAN list,
# `desired::certificate::dns_names`) — SAN coverage doesn't depend on which
# port that name is dialed on, only `--resolve` naming a different port.
DYNAMO_SCHEME="http"
ADMIN_SCHEME="http"
CURL_TLS_ARGS=()
DYNAMO_HOST="127.0.0.1"
ADMIN_HOST="127.0.0.1"

OPERATOR_PID=""
PORT_FORWARD_PID=""
# Background `kubectl get -w` of the StatefulSet partition (upgrade leg); see
# the "upgrade: edit spec.image" phase.
PART_WATCH_PID=""
KIND_CLUSTER_UP="false"
PHASE="setup"

log() {
    printf '[e2e %s] %s\n' "$(date -u '+%H:%M:%S')" "$1" >&2
}

phase() {
    PHASE="$1"
    log "=== phase: $1 ==="
}

# Issue #864/#913: curl one pod's own `/admin/health`, `/admin/raft` (control-
# plane Raft state), and `/admin/raftkv` (issue #913: per-hosted-tablet CP
# Raft state — which tablets this pod hosts, whether it leads each, term,
# voters) directly — a fresh, throwaway port-forward straight to it, never
# the pinned `$DYNAMO_POD`/`$PORT_FORWARD_PID` pair the rest of this script
# uses, so this never disturbs an in-flight wait or another phase's own
# connection — and print the status code + full body of each. Originally
# just the growth target's own `/admin/health`+`/admin/raft` (issue #864: a
# stalled growth left this script's diagnostics with nothing more specific
# than "readinessProbe: false", `kubectl describe pods`, and a stdout log
# showing only "ready" — no visibility into WHY). Issue #913's own
# `e2e-kind-webhook` leg needed more: after `spec.controlNodes` growth rolls
# every pod (S-07d), a post-growth `ConsistentRead: true` GetItem can fail
# with "no CP group leader reachable" while the *data-plane* tablet group
# (not the control-plane one `/admin/raft` reports on) is mid-re-election —
# `/admin/raftkv` is the one place that shows which pod(s) actually host
# the table's tablet and whether any of them currently leads it, so this
# now dumps every currently-existing pod, not just the growth target, and
# `raftkv` alongside `raft`. The runtime image has no `curl`
# (`Dockerfile`'s `runtime` stage installs only `ca-certificates`), so this
# dials from the script's own host over a dedicated port-forward rather
# than `kubectl exec`ing a curl inside the pod. Best-effort throughout
# (`|| true` on every step) — a diagnostics dump must never itself fail the
# run or mask the original failure.
#
# **Under `E2E_TLS=1`, `$CURL_TLS_ARGS` cannot be reused as-is** (issue
# #864, commit e8f9145, ported here): its own `--resolve` entries are bound
# to `$DYNAMO_LOCAL_PORT`/`$ADMIN_LOCAL_PORT` specifically (the *primary*
# port-forward's fixed local ports), so they never match this function's
# own `$local_port` (18102) and curl falls through to real DNS resolution
# of a cluster-internal name from outside the cluster — which fails,
# indistinguishable from the pod itself being down (a real occurrence: a
# TLS-leg run reported every pod `<unreachable>` for `/admin/health`,
# `/admin/raft`, *and* `/admin/raftkv` while every pod was actually
# healthy, per `kubectl describe pods`). Every pod presents the identical
# shared leaf certificate (ADR 0064 commit 3), so `$ADMIN_HOST` — already
# a name that certificate covers (`$DYNAMO_HOST`, an exact SAN entry via
# `desired::certificate::dns_names`) — just needs a fresh `--resolve`
# naming *this* function's own local port instead. Also captures curl's
# own error text (via the "redirect stdout to /dev/null, swap stderr onto
# the command substitution's stdout" trick) whenever the status-code probe
# comes back empty, so `<unreachable>` is never bare — it always carries
# curl's own diagnostic, distinguishing a diagnostics-pipeline failure
# from a real pod failure without a second, ambiguous pass next time.
dump_per_pod_admin_state() {
    local pods
    pods="$(kubectl get pods -n "$NAMESPACE" -o name 2>/dev/null || true)"
    if [ -z "$pods" ]; then
        log "per-pod admin-state dump: no pods found, skipping"
        return 0
    fi
    local local_port=18102
    local dump_curl_args=()
    if [ "$E2E_TLS" = "1" ]; then
        dump_curl_args=(--cacert "$CA_FILE" --resolve "${ADMIN_HOST}:${local_port}:127.0.0.1")
    fi
    local pod
    for pod_ref in $pods; do
        pod="${pod_ref#pod/}"
        log "per-pod admin-state dump: pod ${pod}'s own /admin/health + /admin/raft + /admin/raftkv"
        local fwd_log="${WORKDIR}/growth-target-port-forward.log"
        local fwd_pid=""
        kubectl port-forward "pod/${pod}" -n "$NAMESPACE" \
            "${local_port}:${ADMIN_REMOTE_PORT}" >"$fwd_log" 2>&1 &
        fwd_pid=$!
        # A plain fixed sleep, not `wait_for` — this is a best-effort
        # diagnostic dump running from inside a failure handler (possibly
        # `on_err`'s trap), not a correctness-gating wait, so it must never
        # itself risk `fail` recursing or a `wait_for` timeout eating into
        # the trap's own budget.
        sleep 2
        local code body curl_err url
        for path in health raft raftkv; do
            url="${ADMIN_SCHEME}://${ADMIN_HOST}:${local_port}/admin/${path}"
            body="$(curl -sS -m 3 "${dump_curl_args[@]}" "$url" 2>/dev/null)" || body=""
            code="$(curl -sS -o /dev/null -m 3 -w '%{http_code}' "${dump_curl_args[@]}" "$url" 2>/dev/null)" || code=""
            if [ -z "$code" ]; then
                curl_err="$(curl -sS -o /dev/null -m 3 -w '%{http_code}' "${dump_curl_args[@]}" "$url" 2>&1 >/dev/null | head -c 300)" || true
                log "  GET /admin/${path} -> <unreachable> (curl: ${curl_err:-<no error output>})"
            else
                log "  GET /admin/${path} -> ${code}"
            fi
            log "  body: ${body:-<empty>}"
        done
        if [ -n "$fwd_pid" ]; then
            kill "$fwd_pid" >/dev/null 2>&1 || true
            wait "$fwd_pid" 2>/dev/null || true
        fi
    done
}

dump_diagnostics() {
    log "--- diagnostics (phase: ${PHASE}) ---"
    if [ "$KIND_CLUSTER_UP" = "true" ]; then
        export KUBECONFIG="$KIND_KUBECONFIG"
        log "kubectl get all -n ${NAMESPACE} -o wide"
        kubectl get all -n "$NAMESPACE" -o wide 2>&1 | sed 's/^/  /' || true
        log "kubectl get animuscluster -n ${NAMESPACE} -o yaml"
        kubectl get animuscluster -n "$NAMESPACE" -o yaml 2>&1 | sed 's/^/  /' || true
        log "kubectl describe statefulset ${AC_NAME} -n ${NAMESPACE}"
        kubectl describe statefulset "$AC_NAME" -n "$NAMESPACE" 2>&1 | sed 's/^/  /' || true
        log "kubectl describe pods -n ${NAMESPACE}"
        kubectl describe pods -n "$NAMESPACE" 2>&1 | sed 's/^/  /' || true
        if [ "$E2E_TLS" = "1" ]; then
            # Issue #913 (round 2): a fresh-head run still hit BadCertificate
            # on the recreated controlNodes-growth pod even with a
            # node-count-invariant SAN set and a CA-backed issuer, so
            # whether the leaf's own Secret was reissued mid-run — and
            # whether the trust anchor (ca.crt) moved with it — needs to be
            # directly observable, not inferred. Never dumps tls.key or
            # tls.crt/ca.crt's raw bytes (a throwaway e2e cert, but no
            # reason to spam CI logs with key material): openssl
            # fingerprints/serials/validity only, so two runs — or two pods
            # within one run — are trivially diffable without a decode step.
            log "kubectl get certificate,secret -n ${NAMESPACE} (issue #913 diagnostics)"
            kubectl get certificate,secret -n "$NAMESPACE" -o wide 2>&1 | sed 's/^/  /' || true
            log "certificate.cert-manager.io/${AC_NAME}-tls -o yaml (status + conditions only)"
            kubectl get "certificate.cert-manager.io/${AC_NAME}-tls" -n "$NAMESPACE" \
                -o jsonpath='{"resourceVersion="}{.metadata.resourceVersion}{"\ngeneration="}{.metadata.generation}{"\nstatus="}{.status}{"\n"}' \
                2>&1 | sed 's/^/  /' || true
            log "secret/${AC_NAME}-tls metadata (resourceVersion/creationTimestamp only, never its data)"
            kubectl get secret "${AC_NAME}-tls" -n "$NAMESPACE" \
                -o jsonpath='{"resourceVersion="}{.metadata.resourceVersion}{"\ncreationTimestamp="}{.metadata.creationTimestamp}{"\n"}' \
                2>&1 | sed 's/^/  /' || true
            log "secret/${AC_NAME}-tls: tls.crt / ca.crt fingerprints, serials, validity (never the private key)"
            for key in tls.crt ca.crt; do
                # kubectl's own jsonpath tokenizes on `.`, so a literal dot in
                # a key name (`data`'s own `tls.crt`/`ca.crt` keys) must be
                # backslash-escaped or it's read as two levels of nesting
                # (`.data.tls.crt` -> `.data["tls"]["crt"]`, which doesn't
                # exist) — `{.data.tls\.crt}`, not `{.data.tls.crt}`. Without
                # this the lookup silently returns empty and every run
                # printed "<missing>" for both keys regardless of the
                # Secret's real content.
                key_escaped="${key//./\\.}"
                cert_pem="$(kubectl get secret "${AC_NAME}-tls" -n "$NAMESPACE" \
                    -o jsonpath="{.data.${key_escaped}}" 2>/dev/null | base64 -d 2>/dev/null || true)"
                if [ -n "$cert_pem" ]; then
                    log "  ${key}:"
                    openssl x509 -noout -subject -issuer -serial -fingerprint -sha256 -dates \
                        <<<"$cert_pem" 2>&1 | sed 's/^/    /' || true
                else
                    log "  ${key}: <missing>"
                fi
            done
            log "kubectl get events -n ${NAMESPACE} --field-selector involvedObject.kind=Certificate"
            kubectl get events -n "$NAMESPACE" --field-selector involvedObject.kind=Certificate \
                --sort-by=.lastTimestamp 2>&1 | sed 's/^/  /' || true
            log "kubectl get events -n ${NAMESPACE} --field-selector involvedObject.kind=CertificateRequest"
            kubectl get events -n "$NAMESPACE" --field-selector involvedObject.kind=CertificateRequest \
                --sort-by=.lastTimestamp 2>&1 | sed 's/^/  /' || true
            log "kubectl get certificaterequests -n ${NAMESPACE} -o wide"
            kubectl get certificaterequests -n "$NAMESPACE" -o wide 2>&1 | sed 's/^/  /' || true
        fi
        if [ "$E2E_S3_TLS" = "1" ]; then
            # Issue #991: this leg's own three moving parts, dumped
            # independently of the E2E_TLS block above (a different
            # Certificate/leaf, and a sidecar container the AnimusCluster's
            # own pods don't have) — best-effort throughout, same as every
            # other diagnostics step in this function.
            log "kubectl get certificate ${RUSTFS_CERT_NAME} -n ${NAMESPACE} -o wide (issue #991)"
            kubectl get certificate "$RUSTFS_CERT_NAME" -n "$NAMESPACE" -o wide 2>&1 | sed 's/^/  /' || true
            log "kubectl describe certificate ${RUSTFS_CERT_NAME} -n ${NAMESPACE}"
            kubectl describe certificate "$RUSTFS_CERT_NAME" -n "$NAMESPACE" 2>&1 | sed 's/^/  /' || true
            log "kubectl logs deployment/rustfs -c tls-proxy -n ${NAMESPACE} (tail 200)"
            kubectl logs deployment/rustfs -c tls-proxy -n "$NAMESPACE" --tail=200 2>&1 | sed 's/^/  /' || true
            if kubectl get pod "$S3_TLS_NEGATIVE_POD_NAME" -n "$NAMESPACE" >/dev/null 2>&1; then
                log "kubectl logs ${S3_TLS_NEGATIVE_POD_NAME} -n ${NAMESPACE} (negative check, still present)"
                kubectl logs "$S3_TLS_NEGATIVE_POD_NAME" -n "$NAMESPACE" 2>&1 | sed 's/^/  /' || true
            fi
        fi
        # Issue #913 round 2: the tail alone cannot show *when* a
        # BadCertificate storm started relative to the pod's own boot — a
        # pod recreated by the controlNodes config-hash roll could log a
        # handful of clean lines before the storm begins (evidence for a
        # boot-time race, hypothesis (d)) or open with BadCertificate
        # immediately (evidence the cert it mounted was already wrong at
        # container start). `--tail=-1` is `kubectl logs`' own documented
        # spelling for "the whole log," piped through `head` for just the
        # first lines — cheap for a fresh pod's short log either way.
        log "pod logs (first 40 lines, per pod)"
        for pod in $(kubectl get pods -n "$NAMESPACE" -o name 2>/dev/null || true); do
            log "  logs (head): ${pod}"
            kubectl logs -n "$NAMESPACE" "$pod" --tail=-1 2>&1 | head -n 40 | sed 's/^/    /' || true
        done
        log "pod logs (tail 100, per pod)"
        for pod in $(kubectl get pods -n "$NAMESPACE" -o name 2>/dev/null || true); do
            log "  logs: ${pod}"
            kubectl logs -n "$NAMESPACE" "$pod" --tail=100 2>&1 | sed 's/^/    /' || true
        done
        # Issue #705: a container's OWN restart count/last-state, and —
        # whenever that count is > 0 — its previous instance's own log
        # output (`kubectl logs --previous`), which is the only place the
        # reason a since-restarted container exited actually lives; the
        # `--tail=100` current-instance logs above only ever show the
        # CURRENT (already-restarted) instance's own output, never the
        # crashed one's. Without this, a restart-storm like the one #705's
        # own job log traced (pod e2e-3 exiting cleanly three times before
        # stabilizing) is unrecoverable after the fact: nothing else this
        # script captures says WHY each instance exited.
        log "pod restart counts + previous-instance logs (per container, when restarted)"
        for pod in $(kubectl get pods -n "$NAMESPACE" -o name 2>/dev/null || true); do
            pod_name="${pod#pod/}"
            for container in $(kubectl get "$pod" -n "$NAMESPACE" \
                -o jsonpath='{.spec.containers[*].name}' 2>/dev/null || true); do
                restart_count="$(kubectl get "$pod" -n "$NAMESPACE" \
                    -o jsonpath="{.status.containerStatuses[?(@.name==\"${container}\")].restartCount}" \
                    2>/dev/null || true)"
                last_state="$(kubectl get "$pod" -n "$NAMESPACE" \
                    -o jsonpath="{.status.containerStatuses[?(@.name==\"${container}\")].lastState}" \
                    2>/dev/null || true)"
                log "  ${pod_name}/${container}: restartCount=${restart_count:-0} lastState=${last_state:-<none>}"
                if [ -n "$restart_count" ] && [ "$restart_count" -gt 0 ] 2>/dev/null; then
                    log "  logs --previous: ${pod_name}/${container} (tail 200)"
                    kubectl logs -n "$NAMESPACE" "$pod_name" -c "$container" --previous --tail=200 \
                        2>&1 | sed 's/^/    /' || true
                fi
            done
        done
    fi
    if [ -f "$OPERATOR_LOG" ]; then
        # Issue #864 (third recurrence): a `tail -n 200` cap here silently
        # discarded the exact reconcile(s) that mattered on at least one
        # real occurrence — this operator's own `owns()` watches on five
        # child kinds mean `apply_children`'s per-reconcile re-apply can
        # itself trigger a burst of "related object updated" reconciles,
        # and a multi-minute stall accumulates far more than 200 lines
        # long before the interesting part of the timeline. `wc -l` and an
        # explicit liveness check make the *next* recurrence's diagnostics
        # answer, rather than raise, "is this log actually complete, and
        # is the process that wrote it still alive?" — ruled out here as
        # an operator-process restart (a single `exec` at launch, no
        # re-exec/truncation anywhere else in this script) or a buffered
        # writer (`tracing_subscriber::fmt::init()` uses the plain,
        # synchronous, line-flushing `Stdout` writer, never `tracing-
        # appender`'s non-blocking one) — but both are cheap enough to
        # keep confirming on every run rather than trusting that finding
        # to still hold after a future change to either.
        log "operator log: ${OPERATOR_LOG} ($(wc -l <"$OPERATOR_LOG") lines total)"
        if [ -n "$OPERATOR_PID" ] && kill -0 "$OPERATOR_PID" 2>/dev/null; then
            log "operator process (PID ${OPERATOR_PID}) is still alive"
        else
            log "operator process (PID ${OPERATOR_PID:-<unknown>}) is NOT running"
        fi
        log "operator log (tail 1000): ${OPERATOR_LOG}"
        tail -n 1000 "$OPERATOR_LOG" 2>&1 | sed 's/^/  /' || true
    fi
    if [ -f "$PORT_FORWARD_LOG" ]; then
        log "port-forward log: ${PORT_FORWARD_LOG}"
        cat "$PORT_FORWARD_LOG" 2>&1 | sed 's/^/  /' || true
    fi
    if [ "$KIND_CLUSTER_UP" = "true" ]; then
        dump_per_pod_admin_state
    fi
    log "--- end diagnostics ---"
}

on_err() {
    local line="$1"
    log "FAILED at line ${line} during phase '${PHASE}'"
    if [ "${GITHUB_ACTIONS:-}" = "true" ]; then
        echo "::error title=e2e-kind failed (phase ${PHASE//[:,]/ })::command failed at scripts/e2e-kind.sh line ${line}"
    fi
    dump_diagnostics
}

# A directed, "we checked and it's wrong" failure (a non-200 status, a
# mismatched item) skips straight past `set -e`/the ERR trap via `exit`, so
# it must dump diagnostics itself before exiting — this is the one place
# every such check funnels through.
fail() {
    log "FAILED (phase '${PHASE}'): $1"
    # On GitHub Actions also surface the reason as an annotation: annotations
    # are readable through the checks API even where the job log and the
    # artifacts are not (e.g. a sandbox whose egress blocks blob storage).
    if [ "${GITHUB_ACTIONS:-}" = "true" ]; then
        local msg="${1//'%'/'%25'}"
        msg="${msg//$'\n'/'%0A'}"
        echo "::error title=e2e-kind failed (phase ${PHASE//[:,]/ })::${msg}"
    fi
    dump_diagnostics
    exit 1
}

cleanup() {
    local status=$?
    if [ -n "$PART_WATCH_PID" ]; then
        kill "$PART_WATCH_PID" >/dev/null 2>&1 || true
        wait "$PART_WATCH_PID" 2>/dev/null || true
    fi
    if [ -n "$PORT_FORWARD_PID" ]; then
        kill "$PORT_FORWARD_PID" >/dev/null 2>&1 || true
        wait "$PORT_FORWARD_PID" 2>/dev/null || true
    fi
    # Issue #913 (webhook leg): the last-established forward may have been
    # made from inside a `resolve_and_forward_dynamo_pod` call that itself
    # ran in a `$(...)` subshell (the growth wait's own self-heal probe),
    # in which case this top-level `$PORT_FORWARD_PID` was never updated —
    # the PID file is the one place that call could actually leave a
    # record. Kill by pattern too, as a last resort: cheap, and correct
    # even if both the variable and the file are somehow stale.
    if [ -f "$PORT_FORWARD_PID_FILE" ]; then
        local file_pid=""
        file_pid="$(cat "$PORT_FORWARD_PID_FILE" 2>/dev/null || true)"
        if [ -n "$file_pid" ]; then
            kill "$file_pid" >/dev/null 2>&1 || true
            wait "$file_pid" 2>/dev/null || true
        fi
    fi
    pkill -f "port-forward pod/.* ${DYNAMO_LOCAL_PORT}:${DYNAMO_REMOTE_PORT} ${ADMIN_LOCAL_PORT}:${ADMIN_REMOTE_PORT}" >/dev/null 2>&1 || true
    if [ -n "$OPERATOR_PID" ]; then
        kill "$OPERATOR_PID" >/dev/null 2>&1 || true
        wait "$OPERATOR_PID" 2>/dev/null || true
        # `$OPERATOR_PID` is the already-built binary's own PID directly
        # (execed in place of a `cargo run` supervisor — see the "run
        # operator out-of-cluster" phase's own doc), so the `kill` above
        # already reaches the real process; kept as belt-and-suspenders
        # against a stray survivor rather than leak a background
        # `animus-operator run`.
        pkill -9 -f "target/[^ ]*/animus-operator run" >/dev/null 2>&1 || true
    fi
    if [ "$KIND_CLUSTER_UP" = "true" ] && [ "$E2E_KEEP_CLUSTER" = "1" ]; then
        log "E2E_KEEP_CLUSTER=1: keeping kind cluster ${CLUSTER_NAME} (the operator and port-forwards were stopped)"
        log "  use it:    export KUBECONFIG=${KIND_KUBECONFIG}   (context: kind-${CLUSTER_NAME}, namespace: ${NAMESPACE})"
        log "  delete it: kind delete cluster --name ${CLUSTER_NAME}"
    elif [ "$KIND_CLUSTER_UP" = "true" ]; then
        log "deleting kind cluster ${CLUSTER_NAME}"
        KUBECONFIG="$KIND_KUBECONFIG" kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
    fi
    log "workdir preserved for inspection: ${WORKDIR}"
    if [ "$status" -eq 0 ]; then
        log "e2e smoke PASSED"
    else
        log "e2e smoke FAILED (exit ${status})"
    fi
    exit "$status"
}

trap 'on_err $LINENO' ERR
trap cleanup EXIT

# True once the StatefulSet has no roll left in flight: the operator-owned
# partition is back at 0, the controller has observed the latest generation,
# every replica is on the update revision (current == update) and ready.
statefulset_fully_rolled() {
    local j
    j="$(kubectl get statefulset "$AC_NAME" -n "$NAMESPACE" -o json 2>/dev/null)" || return 1
    jq -e '
        ((.spec.updateStrategy.rollingUpdate.partition // 0) == 0)
        and ((.status.observedGeneration // 0) >= .metadata.generation)
        and (.status.currentRevision == .status.updateRevision)
        and ((.status.updatedReplicas // 0) == .spec.replicas)
        and ((.status.readyReplicas // 0) == .spec.replicas)
    ' <<<"$j" >/dev/null
}

wait_for() {
    # wait_for DESCRIPTION TIMEOUT_SECS INTERVAL_SECS -- CMD...
    local desc="$1" timeout_secs="$2" interval="$3"
    shift 3
    [ "$1" = "--" ] && shift
    local waited=0
    while true; do
        if "$@"; then
            log "${desc}: converged after ${waited}s"
            return 0
        fi
        if [ "$waited" -ge "$timeout_secs" ]; then
            log "${desc}: TIMED OUT after ${waited}s"
            return 1
        fi
        sleep "$interval"
        waited=$((waited + interval))
    done
}

sts_ready_replicas() {
    kubectl get statefulset "$AC_NAME" -n "$NAMESPACE" \
        -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true
}

sts_ready_equals() {
    local want="$1"
    local got
    got="$(sts_ready_replicas)"
    [ -n "$got" ] && [ "$got" -eq "$want" ]
}

sts_gone() {
    ! kubectl get statefulset "$AC_NAME" -n "$NAMESPACE" >/dev/null 2>&1
}

dynamo_endpoint_pod() {
    kubectl get endpoints "${AC_NAME}-dynamo" -n "$NAMESPACE" \
        -o jsonpath='{.subsets[0].addresses[0].targetRef.name}' 2>/dev/null || true
}

has_dynamo_endpoint() {
    [ -n "$(dynamo_endpoint_pod)" ]
}

# Issue #704: the webhook Service's own Endpoints (or EndpointSlice — the
# addresses are the same set either way; Endpoints is the older, simpler
# API and this cluster's version has both) becoming non-empty is the
# earliest observable signal that a webhook Service is actually routable —
# a Deployment reporting Ready only proves the pod passed its (absent, for
# --webhook-only) readiness probe, not that kube-proxy has programmed the
# Service's ClusterIP rule yet. Used by the S-07e leg below.
webhook_endpoint_ready() {
    local ips
    ips="$(kubectl get endpoints "$WEBHOOK_SERVICE_NAME" -n "$NAMESPACE" \
        -o jsonpath='{.subsets[*].addresses[*].ip}' 2>/dev/null || true)"
    [ -n "$ips" ]
}

port_forward_ready() {
    # Any real HTTP response (even a 4xx from an unrecognized bare GET)
    # proves the forwarded port is accepting and relaying connections;
    # curl exit 52 (empty reply, server accepted then closed) still proves
    # the same. Connection-refused (7) or timeout (28) means not yet. Over
    # TLS a handshake failure surfaces as a curl error too (35/60) — those
    # are real failures, not "not ready yet", but this check only needs to
    # know the port is listening at all, so it isn't split further.
    local rc=0
    curl -sS -o /dev/null -m 2 "${CURL_TLS_ARGS[@]}" \
        "${DYNAMO_SCHEME}://${DYNAMO_HOST}:${DYNAMO_LOCAL_PORT}/" >/dev/null 2>&1 || rc=$?
    [ "$rc" -eq 0 ] || [ "$rc" -eq 52 ]
}

admin_port_forward_ready() {
    local rc=0
    curl -sS -o /dev/null -m 2 "${CURL_TLS_ARGS[@]}" \
        "${ADMIN_SCHEME}://${ADMIN_HOST}:${ADMIN_LOCAL_PORT}/" >/dev/null 2>&1 || rc=$?
    [ "$rc" -eq 0 ] || [ "$rc" -eq 52 ]
}

# Issue #595: the actual precondition `CreateTable` needs is not "the
# statefulset reported 3/3 ready a moment ago" (a point-in-time count that
# says nothing about the SPECIFIC pod the port-forward below will send the
# wire call to) — it is "that specific pod's own `/admin/health` is 200
# right now". Polled through the same pod-direct port-forward the dynamo
# call itself uses (see the "port-forward the serving pod directly" phase),
# so this checks the exact precondition, not a proxy for it.
admin_health_ready() {
    local code
    code="$(curl -sS -o /dev/null -m 2 -w '%{http_code}' "${CURL_TLS_ARGS[@]}" \
        "${ADMIN_SCHEME}://${ADMIN_HOST}:${ADMIN_LOCAL_PORT}/admin/health" 2>/dev/null)" || code=""
    [ "$code" = "200" ]
}

# Resolves whichever pod svc/${AC_NAME}-dynamo currently routes to and
# port-forwards it directly on both the dynamo and admin ports — the exact
# sequence the "port-forward that pod directly" and "re-resolve and
# re-forward the serving pod" phases below each ran inline before issue
# #705/#703, now shared so the S-07d growth wait's own self-heal (see
# `control_voters_reading` below) can call it too.
#
# `fatal=1` (the two call sites below, both one-shot setups where a failure
# genuinely means the run cannot proceed) calls `fail` and never returns on
# an error, matching those call sites' original behavior byte-for-byte.
# `fatal=0` (the growth wait's own self-heal) instead just returns 1 — a
# transient miss mid-rolling-restart (the Service briefly has no endpoint,
# or the freshly-resolved pod's port-forward isn't up yet) should not abort
# the whole run, only this one reading.
resolve_and_forward_dynamo_pod() {
    local fatal="$1"
    # Kill whatever the PID file says is the current forward — never the
    # `$PORT_FORWARD_PID` variable alone (see this function's own PID-file
    # doc above: a self-heal call made from inside a `$(...)` substitution
    # can only ever update the file, since its own variable assignment
    # dies with the subshell). `kill` works by PID regardless of which
    # shell/subshell originally spawned the process; `wait` only works on
    # the *calling* shell's own direct children, so it's expected to do
    # nothing (silently) for a PID some other, already-exited subshell
    # spawned — the `kill` above is what actually matters for freeing the
    # port.
    if [ -f "$PORT_FORWARD_PID_FILE" ]; then
        local old_pid=""
        old_pid="$(cat "$PORT_FORWARD_PID_FILE" 2>/dev/null || true)"
        if [ -n "$old_pid" ]; then
            kill "$old_pid" >/dev/null 2>&1 || true
            wait "$old_pid" 2>/dev/null || true
        fi
        rm -f "$PORT_FORWARD_PID_FILE"
    fi
    PORT_FORWARD_PID=""
    # Belt-and-suspenders on top of the PID-file kill above: a leaked
    # `kubectl port-forward` targeting these exact local ports, from any
    # source (this function's own historical bug, a prior run's stray
    # process, anything), must never be left standing in for a genuinely
    # fresh forward — kill by pattern before ever trying to bind.
    pkill -f "port-forward pod/.* ${DYNAMO_LOCAL_PORT}:${DYNAMO_REMOTE_PORT} ${ADMIN_LOCAL_PORT}:${ADMIN_REMOTE_PORT}" >/dev/null 2>&1 || true
    if ! wait_for "svc/${AC_NAME}-dynamo has a resolved endpoint" 30 1 -- has_dynamo_endpoint; then
        [ "$fatal" = "1" ] && fail "svc/${AC_NAME}-dynamo never resolved an endpoint"
        return 1
    fi
    DYNAMO_POD="$(dynamo_endpoint_pod)"
    if [ -z "$DYNAMO_POD" ]; then
        [ "$fatal" = "1" ] && fail "could not resolve a pod backing svc/${AC_NAME}-dynamo"
        return 1
    fi
    log "svc/${AC_NAME}-dynamo routes to pod ${DYNAMO_POD}"
    kubectl port-forward "pod/${DYNAMO_POD}" -n "$NAMESPACE" \
        "${DYNAMO_LOCAL_PORT}:${DYNAMO_REMOTE_PORT}" "${ADMIN_LOCAL_PORT}:${ADMIN_REMOTE_PORT}" \
        >"$PORT_FORWARD_LOG" 2>&1 &
    PORT_FORWARD_PID=$!
    echo "$PORT_FORWARD_PID" >"$PORT_FORWARD_PID_FILE"
    if ! wait_for "dynamo port-forward listening" 30 1 -- port_forward_ready; then
        [ "$fatal" = "1" ] && fail "dynamo port-forward against pod ${DYNAMO_POD} never became ready"
        return 1
    fi
    if ! wait_for "admin port-forward listening" 30 1 -- admin_port_forward_ready; then
        [ "$fatal" = "1" ] && fail "admin port-forward against pod ${DYNAMO_POD} never became ready"
        return 1
    fi
    # The two waits above only prove *some* listener answers on these
    # ports — exactly the gap that let a leaked, unrelated forward from an
    # earlier call satisfy both checks while this call's own
    # `kubectl port-forward` had already failed to bind
    # ("address already in use") and exited. Confirm the process this
    # call itself just spawned (`$PORT_FORWARD_PID`, always correct here —
    # this is the same shell invocation that set it, subshell or not)
    # is still alive, and that its own log never reported a bind failure.
    if ! kill -0 "$PORT_FORWARD_PID" 2>/dev/null; then
        [ "$fatal" = "1" ] && fail "dynamo port-forward against pod ${DYNAMO_POD} exited immediately after appearing ready (pid ${PORT_FORWARD_PID} is gone) — see ${PORT_FORWARD_LOG}"
        return 1
    fi
    if grep -qi "address already in use" "$PORT_FORWARD_LOG" 2>/dev/null; then
        [ "$fatal" = "1" ] && fail "dynamo port-forward against pod ${DYNAMO_POD} failed to bind (address already in use) — a stale forward was still answering the readiness checks; see ${PORT_FORWARD_LOG}"
        return 1
    fi
    return 0
}

# S-07d: the number of control voters the group itself currently reports —
# `GET /admin/control/members` is served by any node (`admin.rs`'s own
# doc), so this can be polled through whichever pod the dynamo port-forward
# currently targets, control-role or not.
#
# Issue #703: prints the live count on stdout, or NOTHING when the reading
# genuinely could not be taken — callers must never treat empty output as
# "0 voters". A first curl failure self-heals the port-forward once (the
# S-07d rolling restart may have recycled the exact pod this script's
# forward is pinned to — `kubectl port-forward pod/...` dies silently the
# moment its target pod is deleted) and retries once before giving up.
control_voters_reading() {
    local body=""
    body="$(curl -sS -m 5 "${CURL_TLS_ARGS[@]}" \
        "${ADMIN_SCHEME}://${ADMIN_HOST}:${ADMIN_LOCAL_PORT}/admin/control/members" 2>/dev/null)" || body=""
    if [ -z "$body" ]; then
        if resolve_and_forward_dynamo_pod 0; then
            body="$(curl -sS -m 5 "${CURL_TLS_ARGS[@]}" \
                "${ADMIN_SCHEME}://${ADMIN_HOST}:${ADMIN_LOCAL_PORT}/admin/control/members" 2>/dev/null)" || return 1
        else
            return 1
        fi
    fi
    [ -n "$body" ] || return 1
    jq -r '(.voters // []) | length' <<<"$body" 2>/dev/null || return 1
}

control_voters_equals() {
    local want="$1" got
    got="$(control_voters_reading || true)"
    [ -n "$got" ] && [ "$got" -eq "$want" ]
}

# Issue #705: a small progress fingerprint for the S-07d growth wait below,
# combining signals the pinned port-forward can never lose (the
# statefulset's own readyReplicas, and the promoted ordinal's own restart
# count/ready condition/phase — all read straight off the API server) with
# the live voter count when a reading is actually obtainable
# (`control_voters_reading`, "NA" otherwise). Any change from one poll to
# the next — a restart count ticking up, readiness flapping, the voter
# count moving — counts as progress and resets `wait_for_progress`'s own
# stall clock; see that function's own doc.
control_growth_progress_signal() {
    local ord="$1" pod="${AC_NAME}-${1}"
    local ready_replicas restart_count container_ready phase voters
    ready_replicas="$(sts_ready_replicas)"
    restart_count="$(kubectl get pod "$pod" -n "$NAMESPACE" \
        -o jsonpath='{.status.containerStatuses[0].restartCount}' 2>/dev/null || true)"
    container_ready="$(kubectl get pod "$pod" -n "$NAMESPACE" \
        -o jsonpath='{.status.containerStatuses[0].ready}' 2>/dev/null || true)"
    phase="$(kubectl get pod "$pod" -n "$NAMESPACE" \
        -o jsonpath='{.status.phase}' 2>/dev/null || true)"
    voters="$(control_voters_reading || true)"
    printf 'ord=%s ready=%s restarts=%s containerReady=%s phase=%s voters=%s' \
        "$ord" "${ready_replicas:-?}" "${restart_count:-?}" "${container_ready:-?}" "${phase:-?}" \
        "${voters:-NA}"
}

# wait_for_progress DESC HARD_CAP_SECS STALL_SECS INTERVAL_SECS \
#   -- CONVERGED_CMD... -- PROGRESS_CMD...
#
# Issue #705: a converge-or-STALL wait, for a condition whose own path to
# converging can legitimately take a while AND legitimately keep restarting
# things along the way (the S-07d control-voter-growth wait below is the
# one case in this script that needs this — see its own call site). Polls
# CONVERGED_CMD every INTERVAL_SECS, succeeding the moment it does.
# Otherwise evaluates PROGRESS_CMD each iteration (expected to print a
# fingerprint string to stdout): any change from the previous iteration's
# fingerprint resets the stall clock, exactly like a human watching the
# dashboard would keep waiting as long as *something* is still visibly
# happening. Fails only once STALL_SECS pass with an unchanged fingerprint
# (nothing is happening any more) OR HARD_CAP_SECS pass in total, whichever
# comes first — the hard cap is what keeps this bounded even if
# CONVERGED_CMD never converges but PROGRESS_CMD keeps innocuously
# fluctuating forever.
wait_for_progress() {
    local desc="$1" hard_cap="$2" stall_secs="$3" interval="$4"
    shift 4
    [ "$1" = "--" ] && shift
    local converged_cmd=()
    while [ "$1" != "--" ]; do
        converged_cmd+=("$1")
        shift
    done
    shift
    local progress_cmd=("$@")

    local waited=0 stalled=0 prev_progress="__wait_for_progress_unset__" cur_progress=""
    while true; do
        if "${converged_cmd[@]}"; then
            log "${desc}: converged after ${waited}s"
            return 0
        fi
        cur_progress="$("${progress_cmd[@]}")"
        if [ "$cur_progress" != "$prev_progress" ]; then
            log "${desc}: progress at ${waited}s (${cur_progress})"
            stalled=0
            prev_progress="$cur_progress"
        else
            stalled=$((stalled + interval))
        fi
        if [ "$waited" -ge "$hard_cap" ]; then
            log "${desc}: TIMED OUT after ${waited}s (hard cap)"
            return 1
        fi
        if [ "$stalled" -ge "$stall_secs" ]; then
            log "${desc}: STALLED for ${stalled}s with no observable progress (${cur_progress}) — \
giving up after ${waited}s total"
            return 1
        fi
        sleep "$interval"
        waited=$((waited + interval))
    done
}

dynamo_call() {
    # dynamo_call TARGET BODY -> prints "STATUS\nRESPONSE_BODY"
    local target="$1" body="$2"
    curl -sS -w '\n%{http_code}' "${CURL_TLS_ARGS[@]}" \
        -X POST "${DYNAMO_SCHEME}://${DYNAMO_HOST}:${DYNAMO_LOCAL_PORT}/" \
        -H "X-Amz-Target: ${target}" \
        -H "Content-Type: application/x-amz-json-1.0" \
        -d "$body"
}

# dynamo_call's stdout is "<json body>\n<status code>"; split it.
dynamo_status() { tail -n1 <<<"$1"; }
dynamo_body() { sed '$d' <<<"$1"; }

phase "preflight"
for bin in docker kind kubectl curl jq; do
    command -v "$bin" >/dev/null 2>&1 || fail "missing required tool: ${bin}"
done
if [ "$E2E_ENCRYPTION" = "1" ] || [ "$E2E_WEBHOOK" = "1" ]; then
    command -v openssl >/dev/null 2>&1 ||
        fail "missing required tool: openssl (needed by E2E_ENCRYPTION=1/E2E_WEBHOOK=1)"
fi
log "repo root: ${REPO_ROOT}"
log "workdir: ${WORKDIR}"
log "ANIMUSD_IMAGE=${ANIMUSD_IMAGE} KIND_NODE_IMAGE=${KIND_NODE_IMAGE:-<default>}"
docker image inspect "$ANIMUSD_IMAGE" >/dev/null 2>&1 ||
    fail "docker image ${ANIMUSD_IMAGE} not found locally — build it first (see script header)"
if [ "$E2E_UPGRADE" = "1" ]; then
    if [ "$E2E_TLS" = "1" ] || [ "$E2E_S3_TLS" = "1" ]; then
        fail "E2E_UPGRADE=1 is plain-TCP only (its in-cluster client speaks http): unset E2E_TLS/E2E_S3_TLS"
    fi
    docker image inspect "$ANIMUSD_IMAGE_PREV" >/dev/null 2>&1 ||
        fail "docker image ${ANIMUSD_IMAGE_PREV} (the previous release, E2E_UPGRADE=1) not found locally"
    [ "$ANIMUSD_IMAGE_PREV" != "$ANIMUSD_IMAGE" ] ||
        fail "E2E_UPGRADE=1 needs two different images (ANIMUSD_IMAGE_PREV == ANIMUSD_IMAGE)"
    AC_IMAGE="$ANIMUSD_IMAGE_PREV"
fi

phase "kind cluster create"
# Idempotent local reruns: a stale same-named cluster from a prior failed
# run is deleted first rather than erroring out.
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    log "a stale kind cluster named ${CLUSTER_NAME} already exists — deleting it first"
    kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
fi
KIND_CREATE_ARGS=(--name "$CLUSTER_NAME" --kubeconfig "$KIND_KUBECONFIG" --wait 120s)
if [ -n "$KIND_NODE_IMAGE" ]; then
    KIND_CREATE_ARGS+=(--image "$KIND_NODE_IMAGE")
fi
kind create cluster "${KIND_CREATE_ARGS[@]}"
KIND_CLUSTER_UP="true"
export KUBECONFIG="$KIND_KUBECONFIG"
kubectl cluster-info >/dev/null

phase "label the kind node(s) with a region/zone (G-01 stage G-a)"
# The operator resolves each scheduled pod's node topology labels onto the
# pod as `animus.io/topology-*` annotations (animusd reads them back through
# a downward-API volume, `--labels-file`) — so the node must carry some. A
# single-node kind cluster has one zone by construction; this proves the
# label-resolution + registration plumbing end to end, NOT cross-zone
# placement (that is the `sim_cluster_zone_placement` corpus). The operator
# runs out-of-cluster here with the kind admin kubeconfig, so the
# `nodes`/`pods patch` RBAC of deploy/operator/rbac.yaml is not exercised.
E2E_TOPOLOGY_REGION="e2e-region"
E2E_TOPOLOGY_ZONE="e2e-zone-a"
kubectl label node --all --overwrite \
    "topology.kubernetes.io/region=${E2E_TOPOLOGY_REGION}" \
    "topology.kubernetes.io/zone=${E2E_TOPOLOGY_ZONE}"

phase "load image"
kind load docker-image "$ANIMUSD_IMAGE" --name "$CLUSTER_NAME"
if [ "$E2E_UPGRADE" = "1" ]; then
    kind load docker-image "$ANIMUSD_IMAGE_PREV" --name "$CLUSTER_NAME"
fi

phase "apply CRD + namespace"
kubectl apply -f "${REPO_ROOT}/deploy/operator/crd.yaml"
kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -

TLS_SPEC_YAML=""
if [ "$E2E_TLS" = "1" ] || [ "$E2E_S3_TLS" = "1" ]; then
    phase "install cert-manager"
    kubectl apply -f "https://github.com/cert-manager/cert-manager/releases/download/${CERT_MANAGER_VERSION}/cert-manager.yaml"
    for deploy in cert-manager cert-manager-webhook cert-manager-cainjector; do
        kubectl -n cert-manager rollout status "deployment/${deploy}" --timeout=180s
    done

    phase "create self-signed CA hierarchy (issue #913)"
    # Do NOT hand a bare `selfSigned: {}` ClusterIssuer to the cluster's own
    # spec.tls.certManager.issuerRef: every Certificate that issuer signs is
    # its own independent root, so any reissuance of the cluster's leaf
    # (mounted identically on every pod) replaces the trust anchor every pod
    # validates its peers against, not just the leaf's own SAN list. Pods
    # that booted on either side of such a reissue then reject each other's
    # handshake permanently, since animusd reads its TLS material once at
    # startup and never reloads it. Instead: a bootstrap self-signed issuer
    # mints one CA certificate, once, and a second ClusterIssuer signs the
    # cluster's actual leaf off that stable CA key.
    kubectl apply -f - <<EOF
apiVersion: cert-manager.io/v1
kind: ClusterIssuer
metadata:
  name: ${BOOTSTRAP_ISSUER_NAME}
spec:
  selfSigned: {}
EOF
    kubectl wait "clusterissuer/${BOOTSTRAP_ISSUER_NAME}" --for=condition=Ready --timeout=60s

    kubectl apply -f - <<EOF
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: ${CA_CERT_NAME}
  namespace: cert-manager
spec:
  isCA: true
  commonName: animus-e2e-root-ca
  secretName: ${CA_SECRET_NAME}
  privateKey:
    algorithm: ECDSA
    size: 256
  issuerRef:
    name: ${BOOTSTRAP_ISSUER_NAME}
    kind: ClusterIssuer
EOF
    kubectl -n cert-manager wait "certificate/${CA_CERT_NAME}" --for=condition=Ready --timeout=60s

    kubectl apply -f - <<EOF
apiVersion: cert-manager.io/v1
kind: ClusterIssuer
metadata:
  name: ${CLUSTER_ISSUER_NAME}
spec:
  ca:
    secretName: ${CA_SECRET_NAME}
EOF
    kubectl wait "clusterissuer/${CLUSTER_ISSUER_NAME}" --for=condition=Ready --timeout=60s

    if [ "$E2E_TLS" = "1" ]; then
        TLS_SPEC_YAML="  tls:
    certManager:
      issuerRef:
        name: ${CLUSTER_ISSUER_NAME}
        kind: ClusterIssuer"
    fi
fi

S3_SPEC_YAML=""
if [ "$E2E_S3" = "1" ]; then
    RUSTFS_TLS_PROXY_CONTAINER=""
    RUSTFS_TLS_PROXY_VOLUMES=""
    # A Service with more than one port must name EVERY port (a hard
    # Kubernetes API validation rule) — the plain E2E_S3=1 path's single
    # port stays unnamed (unchanged), and E2E_S3_TLS=1 replaces the whole
    # ports list with two named entries, never just appending an extra
    # named port next to an unnamed one (which the API server would reject).
    RUSTFS_SERVICE_PORTS="    - port: 9000
      targetPort: 9000"
    if [ "$E2E_S3_TLS" = "1" ]; then
        phase "extract the e2e CA for RustFS trust (issue #991)"
        # The bootstrap self-signed issuer's own CA Certificate (`isCA:
        # true`, created in the shared cert-manager block above) writes its
        # OWN certificate into `tls.crt` of its output Secret — for an
        # `isCA` leaf off a self-signed issuer, `tls.crt` IS the CA
        # certificate, not a leaf signed by something else (cert-manager
        # also mirrors it into `ca.crt` on the same Secret; either key
        # works here, `tls.crt` is used since it is the one every other
        # Certificate/Secret pair in this script already reads for its own
        # leaf). This is deliberately independent of `$CA_FILE` above,
        # which only exists under E2E_TLS=1 and reads a different Secret
        # (the AnimusCluster's own leaf's copy of `ca.crt`).
        kubectl -n cert-manager get secret "$CA_SECRET_NAME" \
            -o jsonpath='{.data.tls\.crt}' | base64 -d >"$E2E_CA_FILE"
        [ -s "$E2E_CA_FILE" ] || fail "extracted e2e CA file is empty: ${E2E_CA_FILE}"
        grep -q "BEGIN CERTIFICATE" "$E2E_CA_FILE" ||
            fail "extracted e2e CA file does not look like a PEM certificate: ${E2E_CA_FILE}"

        phase "issue the RustFS server certificate (issue #991)"
        kubectl apply -f - <<EOF
apiVersion: cert-manager.io/v1
kind: Certificate
metadata:
  name: ${RUSTFS_CERT_NAME}
  namespace: ${NAMESPACE}
spec:
  secretName: ${RUSTFS_TLS_SECRET_NAME}
  dnsNames:
    - rustfs
    - rustfs.${NAMESPACE}
    - rustfs.${NAMESPACE}.svc
    - rustfs.${NAMESPACE}.svc.cluster.local
  # Explicit, like the operator's own Certificate (crate::desired::
  # certificate sets "server auth"/"client auth"): cert-manager's default
  # usages carry no extended-key-usage at all, and the point of this leg is
  # to leave the trust chain nothing to be lenient about.
  usages:
    - server auth
    - digital signature
    - key encipherment
  issuerRef:
    name: ${CLUSTER_ISSUER_NAME}
    kind: ClusterIssuer
EOF
        kubectl -n "$NAMESPACE" wait "certificate/${RUSTFS_CERT_NAME}" \
            --for=condition=Ready --timeout=120s

        phase "create the nginx TLS-proxy ConfigMap (issue #991)"
        # A separate file + `--from-file`, not an inline heredoc: the config
        # needs a literal `$http_host` (nginx's own variable syntax), which
        # an unquoted heredoc interpolating ${NAMESPACE} etc. elsewhere in
        # this script would instead try to expand as a shell variable.
        # `client_max_body_size 0`/`proxy_request_buffering off`/
        # `proxy_buffering off` matter for more than large objects: SigV4
        # signs the exact bytes sent, and buffering/re-chunking here would
        # risk the signature no longer matching what RustFS receives.
        # `proxy_pass http://127.0.0.1:9000;` carries NO path component
        # deliberately — SigV4 also signs the canonical URI and the `host`
        # header verbatim, so nginx must forward the request URI and Host
        # unmodified, never rewrite it.
        RUSTFS_NGINX_CONF_FILE="${WORKDIR}/rustfs-nginx.conf"
        cat >"$RUSTFS_NGINX_CONF_FILE" <<'NGINXCONF'
worker_processes 1;
events {
    worker_connections 128;
}
http {
    server {
        listen 9443 ssl;
        ssl_certificate     /etc/nginx/tls/tls.crt;
        ssl_certificate_key /etc/nginx/tls/tls.key;
        client_max_body_size 0;
        proxy_request_buffering off;
        proxy_buffering off;

        location / {
            proxy_http_version 1.1;
            proxy_set_header Host $http_host;
            proxy_set_header Connection "";
            proxy_pass http://127.0.0.1:9000;
        }
    }
}
NGINXCONF
        kubectl create configmap "$RUSTFS_NGINX_CONFIGMAP_NAME" -n "$NAMESPACE" \
            --from-file=nginx.conf="$RUSTFS_NGINX_CONF_FILE" \
            --dry-run=client -o yaml | kubectl apply -f -

        # Composed into the Deployment/Service heredoc below, mirroring how
        # TLS_SPEC_YAML/S3_SPEC_YAML themselves compose into the
        # AnimusCluster manifest — an empty string here just leaves a blank
        # line, which is valid YAML, so the E2E_S3=1-without-TLS path below
        # is untouched byte-for-byte.
        RUSTFS_TLS_PROXY_CONTAINER="        - name: tls-proxy
          image: ${NGINX_IMAGE}
          ports:
            - containerPort: 9443
          volumeMounts:
            - {name: rustfs-tls, mountPath: /etc/nginx/tls, readOnly: true}
            - {name: nginx-conf, mountPath: /etc/nginx/nginx.conf, subPath: nginx.conf, readOnly: true}
          readinessProbe:
            tcpSocket: {port: 9443}
            periodSeconds: 2
            failureThreshold: 30"
        RUSTFS_TLS_PROXY_VOLUMES="        - name: rustfs-tls
          secret: {secretName: ${RUSTFS_TLS_SECRET_NAME}}
        - name: nginx-conf
          configMap: {name: ${RUSTFS_NGINX_CONFIGMAP_NAME}}"
        # Replaces (not appends to) the plain path's single unnamed port —
        # see this block's own comment above on why both must be named once
        # there is more than one.
        RUSTFS_SERVICE_PORTS="    - name: http
      port: 9000
      targetPort: 9000
    - name: https
      port: 9443
      targetPort: 9443"
    fi

    phase "deploy RustFS (S-04 PR 3)"
    # `fsGroup` is load-bearing, not boilerplate: the image runs as non-root
    # UID/GID ${RUSTFS_UID}, and an emptyDir is created root-owned, so without it
    # rustfs cannot write its data directory and the pod never goes ready.
    # `rustfs-tls`/`nginx-conf` (E2E_S3_TLS=1 only) mount as world-readable
    # (Secret/ConfigMap default file mode), so the nginx sidecar — which
    # runs as its own image default, not this pod-level fsGroup — can read
    # them regardless.
    kubectl apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: rustfs
  namespace: ${NAMESPACE}
spec:
  replicas: 1
  selector:
    matchLabels: {app: rustfs}
  template:
    metadata:
      labels: {app: rustfs}
    spec:
      securityContext:
        fsGroup: ${RUSTFS_UID}
      containers:
        - name: rustfs
          image: ${RUSTFS_IMAGE}
          env:
            - name: RUSTFS_VOLUMES
              value: "/data"
            - name: RUSTFS_ADDRESS
              value: "0.0.0.0:9000"
            - name: RUSTFS_ACCESS_KEY
              value: "${S3_ACCESS_KEY}"
            - name: RUSTFS_SECRET_KEY
              value: "${S3_SECRET_KEY}"
          ports:
            - containerPort: 9000
          volumeMounts:
            - {name: data, mountPath: /data}
          readinessProbe:
            httpGet: {path: /health, port: 9000}
            periodSeconds: 2
            failureThreshold: 30
${RUSTFS_TLS_PROXY_CONTAINER}
      volumes:
        - name: data
          emptyDir: {}
${RUSTFS_TLS_PROXY_VOLUMES}
---
apiVersion: v1
kind: Service
metadata:
  name: rustfs
  namespace: ${NAMESPACE}
spec:
  selector: {app: rustfs}
  ports:
${RUSTFS_SERVICE_PORTS}
EOF
    kubectl -n "$NAMESPACE" rollout status deployment/rustfs --timeout=120s

    phase "create the bucket"
    # A throwaway in-cluster pod is the simplest way to reach the ClusterIP
    # Service without a port-forward of its own — no S3 implementation
    # auto-creates a bucket on first PUT, so this has to happen before any
    # backup capture can succeed.
    #
    # `addressing_style = path` is required, not cosmetic: the CLI defaults to
    # virtual-host addressing, which would resolve the bucket as a hostname
    # (`${S3_BUCKET}.rustfs.${NAMESPACE}.svc`) and fail DNS. A region must be
    # set for `mb` to sign at all, and is otherwise meaningless here.
    #
    # Issue #991 (E2E_S3_TLS=1 only): an independent TLS pre-check, in the
    # SAME pod's own script, right after `mb` succeeds over plain http —
    # `aws --ca-bundle` against `https://rustfs.${NAMESPACE}.svc:9443`
    # isolates "the sidecar/cert is wrong" from "animusd's own trust store
    # is wrong" before either question reaches an actual AnimusCluster pod.
    # The CA is handed in as a base64 env var (`--env`, a literal string the
    # Kubernetes API stores verbatim — never shell-interpreted) and decoded
    # to a file inside the pod, since this image has no way to mount
    # `$E2E_CA_FILE` from the host.
    S3_MB_ENV_ARGS=(
        --env="AWS_ACCESS_KEY_ID=${S3_ACCESS_KEY}"
        --env="AWS_SECRET_ACCESS_KEY=${S3_SECRET_KEY}"
        --env="AWS_DEFAULT_REGION=us-east-1"
    )
    S3_MB_SCRIPT="aws configure set default.s3.addressing_style path && \
                aws --endpoint-url http://rustfs.${NAMESPACE}.svc:9000 \
                    s3 mb s3://${S3_BUCKET}"
    if [ "$E2E_S3_TLS" = "1" ]; then
        S3_MB_ENV_ARGS+=(--env="E2E_CA_B64=$(base64 -w0 "$E2E_CA_FILE")")
        S3_MB_SCRIPT="${S3_MB_SCRIPT} && \
                echo \"\$E2E_CA_B64\" | base64 -d >/tmp/e2e-ca.crt && \
                aws --endpoint-url https://rustfs.${NAMESPACE}.svc:9443 --ca-bundle /tmp/e2e-ca.crt \
                    s3 ls s3://${S3_BUCKET}"
    fi
    kubectl run s3-mb --rm -i --restart=Never -n "$NAMESPACE" \
        --image="$AWSCLI_IMAGE" \
        "${S3_MB_ENV_ARGS[@]}" \
        --command -- \
        sh -ec "$S3_MB_SCRIPT"

    phase "create the S3 credentials Secret"
    # access_key_id/secret_access_key are the two keys crate::desired::
    # statefulset::build mounts at /etc/animus/s3 and entrypoint.sh reads at
    # container-start time (crate::desired::cluster_config::
    # entrypoint_script) — never written into the ConfigMap/cluster.json.
    kubectl create secret generic "$S3_CREDS_SECRET_NAME" -n "$NAMESPACE" \
        --from-literal=access_key_id="$S3_ACCESS_KEY" \
        --from-literal=secret_access_key="$S3_SECRET_KEY" \
        --dry-run=client -o yaml | kubectl apply -f -

    if [ "$E2E_S3_TLS" = "1" ]; then
        phase "build the trusted animusd image (issue #991)"
        # A derived image, not `kubectl exec` + `update-ca-certificates`
        # into a running pod: the runtime image runs as non-root
        # `USER animus:animus` (Dockerfile), and writing
        # /etc/ssl/certs needs root. This is also the honest production
        # shape for a private-CA S3 endpoint — see
        # crates/animus-operator/CLAUDE.md's own S3 section and
        # deploy/operator/README.md.
        TRUSTED_IMAGE_DIR="${WORKDIR}/trusted-image"
        mkdir -p "$TRUSTED_IMAGE_DIR"
        cp "$E2E_CA_FILE" "${TRUSTED_IMAGE_DIR}/e2e-ca.crt"
        cat >"${TRUSTED_IMAGE_DIR}/Dockerfile" <<EOF
FROM ${ANIMUSD_IMAGE}
USER root
COPY e2e-ca.crt /usr/local/share/ca-certificates/animus-e2e-ca.crt
RUN update-ca-certificates
USER animus:animus
EOF
        docker build -t "$TRUSTED_IMAGE_TAG" "$TRUSTED_IMAGE_DIR"
        kind load docker-image "$TRUSTED_IMAGE_TAG" --name "$CLUSTER_NAME"
        AC_IMAGE="$TRUSTED_IMAGE_TAG"

        phase "negative check: untrusted image must fail the handshake (issue #991)"
        # The whole point of this leg: proving the trust store is what
        # makes the positive case pass, not merely present. `animusd`
        # probes its configured S3 backup store at startup
        # (`build_backup_store` -> `verify_or_init_segment_store_marker`),
        # so a TLS failure here fails the process before it ever starts
        # serving — `--restart=Never` means the pod goes `Failed`, not
        # `CrashLoopBackOff`. Deliberately the UNTRUSTED `$ANIMUSD_IMAGE`,
        # never the derived `$TRUSTED_IMAGE_TAG` above.
        kubectl delete pod "$S3_TLS_NEGATIVE_POD_NAME" -n "$NAMESPACE" \
            --ignore-not-found >/dev/null 2>&1 || true
        kubectl run "$S3_TLS_NEGATIVE_POD_NAME" --restart=Never -n "$NAMESPACE" \
            --image="$ANIMUSD_IMAGE" \
            --env="ANIMUS_S3_ACCESS_KEY_ID=${S3_ACCESS_KEY}" \
            --env="ANIMUS_S3_SECRET_ACCESS_KEY=${S3_SECRET_KEY}" \
            -- --cluster 1 --ephemeral \
            --backup-store "s3://${S3_BUCKET}?endpoint=https://rustfs.${NAMESPACE}.svc:9443"

        s3_tls_negative_pod_failed() {
            local phase
            phase="$(kubectl get pod "$S3_TLS_NEGATIVE_POD_NAME" -n "$NAMESPACE" \
                -o jsonpath='{.status.phase}' 2>/dev/null || true)"
            [ "$phase" = "Failed" ]
        }
        if ! wait_for "pod ${S3_TLS_NEGATIVE_POD_NAME} reaches phase Failed (issue #991)" \
            120 3 -- s3_tls_negative_pod_failed; then
            S3_TLS_NEGATIVE_LOGS="$(kubectl logs "$S3_TLS_NEGATIVE_POD_NAME" -n "$NAMESPACE" 2>&1 || true)"
            kubectl delete pod "$S3_TLS_NEGATIVE_POD_NAME" -n "$NAMESPACE" \
                --ignore-not-found >/dev/null 2>&1 || true
            fail "untrusted image's pod ${S3_TLS_NEGATIVE_POD_NAME} never reached phase \
Failed (this leg's whole point is that it must fail the TLS handshake against the \
trusted-CA-only RustFS endpoint): ${S3_TLS_NEGATIVE_LOGS:-<no logs>}"
        fi
        # Logged unconditionally, not only on failure below — this leg's
        # first real run is on the PR, so its own evidence belongs in the
        # log even when every assertion passes.
        S3_TLS_NEGATIVE_LOGS="$(kubectl logs "$S3_TLS_NEGATIVE_POD_NAME" -n "$NAMESPACE" 2>&1 || true)"
        log "negative check pod logs (untrusted image, expected to fail the handshake): ${S3_TLS_NEGATIVE_LOGS}"
        if ! grep -qF "TLS handshake with rustfs.${NAMESPACE}.svc:9443" <<<"$S3_TLS_NEGATIVE_LOGS"; then
            kubectl delete pod "$S3_TLS_NEGATIVE_POD_NAME" -n "$NAMESPACE" \
                --ignore-not-found >/dev/null 2>&1 || true
            fail "negative check pod logs did not mention the expected TLS-handshake \
target (rustfs.${NAMESPACE}.svc:9443): ${S3_TLS_NEGATIVE_LOGS}"
        fi
        if ! grep -qF "UnknownIssuer" <<<"$S3_TLS_NEGATIVE_LOGS"; then
            kubectl delete pod "$S3_TLS_NEGATIVE_POD_NAME" -n "$NAMESPACE" \
                --ignore-not-found >/dev/null 2>&1 || true
            fail "negative check pod logs did not mention UnknownIssuer (the untrusted \
base image's own OS trust store should reject the e2e CA): ${S3_TLS_NEGATIVE_LOGS}"
        fi
        log "negative check ok — the untrusted base image's pod failed the TLS \
handshake as expected (UnknownIssuer)"
        kubectl delete pod "$S3_TLS_NEGATIVE_POD_NAME" -n "$NAMESPACE" \
            --ignore-not-found >/dev/null 2>&1 || true

        S3_SPEC_YAML="  s3:
    backupStore: \"s3://${S3_BUCKET}?endpoint=https://rustfs.${NAMESPACE}.svc:9443\"
    credentialsSecretName: ${S3_CREDS_SECRET_NAME}"
    else
        S3_SPEC_YAML="  s3:
    backupStore: \"s3://${S3_BUCKET}?endpoint=http://rustfs.${NAMESPACE}.svc:9000&insecure_http=true\"
    credentialsSecretName: ${S3_CREDS_SECRET_NAME}
    allowInsecureHttp: true"
    fi
fi

ENCRYPTION_SPEC_YAML=""
if [ "$E2E_ENCRYPTION" = "1" ]; then
    phase "create the encryption key Secret (ADR 0069, S-03 PR 3)"
    # A fresh 64-hex-character key, the exact format `animus_env::
    # EncryptionKey::load_from_file` parses — this operator never generates
    # or inspects the key itself, only mounts whatever's under the one
    # well-known data key `crate::desired::cluster_config::
    # ENCRYPTION_KEY_SECRET_DATA_KEY` ("key") names. Never logged or echoed
    # anywhere below.
    ENCRYPTION_KEY_HEX="$(openssl rand -hex 32)"
    kubectl create secret generic "$ENCRYPTION_KEY_SECRET_NAME" -n "$NAMESPACE" \
        --from-literal=key="$ENCRYPTION_KEY_HEX" \
        --dry-run=client -o yaml | kubectl apply -f -

    ENCRYPTION_SPEC_YAML="  encryptionKeySecretName: ${ENCRYPTION_KEY_SECRET_NAME}"
fi

# Issue #864: the manifest below deliberately omits `storage:` (the CRD's own
# default is a durable PersistentVolumeClaim per pod), never
# `storage: {ephemeral: true}`. This explanation lives OUTSIDE the heredoc on
# purpose: the heredoc is unquoted (it expands ${AC_NAME} and friends), so a
# backtick or $(...) inside it is executed by the shell and corrupts the
# generated YAML, and `bash -n` cannot catch that.
# Durable (PersistentVolumeClaim-backed) storage, deliberately NOT
# `storage: {ephemeral: true}` (issue #864): every control voter's own
# Raft WAL lives under this volume, and `spec.controlNodes` growth
# (S-07d) unconditionally rolls EVERY pod's own container, not just the
# newly promoted ordinal — `restart_relevant_projection`'s config-hash
# bakes in the raw `controlNodes` threshold itself, so an already-correct
# ordinal (unaffected by the role-split boundary moving) is rolled too;
# see `crates/animus-operator/CLAUDE.md`'s own S-07d section. A
# StatefulSet's rolling update deletes and recreates each Pod object
# (never just restarts a container in place), which wipes an `emptyDir`
# along with it. ADR 0060 already documents `ephemeral: true` as "a real
# Raft safety hazard for any voter pod, not just a durability
# trade-off" — issue #667's boot-time check (ADR 0009's 2026-09-15
# amendment) then does exactly what it is designed to do with a wiped
# EXISTING voter whose peers still name it in their own committed
# config with real history: it refuses that identity PERMANENTLY, on
# purpose, to avoid an unsafe double vote. Refuse enough of the
# pre-growth voters this way (the growth phase's own roll can reach all
# of them) and the group loses quorum for good — not a stall, a
# deadlock indistinguishable from one until `/admin/raft` is inspected.
# `kind` ships a default `standard` StorageClass (`rancher.io/
# local-path`), so omitting `storage` entirely (the CRD's own `false`
# default, a 10Gi PVC per pod) needs no further configuration here.
UPGRADE_SPEC_YAML=""
if [ "$E2E_UPGRADE" = "1" ]; then
    # Auto finalize, no soak: the leg asserts the whole path including the
    # operator raising the cluster version (the irreversible step).
    UPGRADE_SPEC_YAML="  upgrade:
    finalize: Auto
    soakSeconds: 0"
fi

phase "apply AnimusCluster"
cat >"$MANIFEST_FILE" <<EOF
apiVersion: animusdb.io/v1alpha1
kind: AnimusCluster
metadata:
  name: ${AC_NAME}
  namespace: ${NAMESPACE}
spec:
  schemaVersion: 1
  image: ${AC_IMAGE}
  nodes: 3
  controlNodes: 3
  # Storage deliberately omitted: durable PVC per pod (CRD default), never
  # ephemeral; see the comment above this heredoc (issue #864).
  # S-07b: the non-S3 store CRD surface, exercised unconditionally (not
  # gated on E2E_S3) — segmentStore rather than backupStore specifically so
  # this composes with the E2E_S3=1 leg below, which already sets
  # spec.s3.backupStore (spec.backupStore/spec.s3.backupStore both set is a
  # rejected conflict; segmentStore has no such overlap here).
  segmentStore: "dir:${DATA_MOUNT_DIR}/segments"
${TLS_SPEC_YAML}
${S3_SPEC_YAML}
${ENCRYPTION_SPEC_YAML}
${UPGRADE_SPEC_YAML}
EOF
kubectl apply -f "$MANIFEST_FILE"
kubectl get animuscluster "$AC_NAME" -n "$NAMESPACE" -o wide

phase "build operator (out-of-cluster)"
(
    cd "$REPO_ROOT"
    # A caller-provided CARGO_TARGET_DIR is respected; otherwise cargo's own
    # default applies. Incremental compilation and debuginfo are off — a
    # smoke run never reuses this build, so smaller/faster wins.
    export CARGO_INCREMENTAL=0 CARGO_PROFILE_DEV_DEBUG=0 CARGO_PROFILE_TEST_DEBUG=0
    cargo build -p animus-operator --bin animus-operator
)
# Resolve the just-built binary's path the same way cargo itself would
# (`$CARGO_TARGET_DIR/debug/animus-operator`, or `target/debug/animus-operator`
# under the repo root when that env var is unset — cargo's own default).
OPERATOR_BIN="${CARGO_TARGET_DIR:-$REPO_ROOT/target}/debug/animus-operator"
[ -x "$OPERATOR_BIN" ] || {
    log "FATAL: expected operator binary at ${OPERATOR_BIN} after the build above"
    exit 1
}

phase "run operator out-of-cluster"
# Built synchronously above (not `cargo run` backgrounded directly): kube-rs's
# own dependency tree (rustls/hyper/k8s-openapi and friends) is compiled here
# for the very first time in this script, nothing else warms the cache first,
# and a cold build of it is easily minutes long. `cargo run` in the
# background used to fold that entire compile into `$OPERATOR_LOG` itself —
# every reconcile/growth `info!`/`warn!` this script's diagnostics rely on
# ("operator log (tail 200): ...") could genuinely not have been logged yet
# by the time anything went looking, making a merely-still-compiling process
# indistinguishable from a stuck one. Building first, then execing the
# already-compiled binary directly, means every line that ever lands in
# `$OPERATOR_LOG` is real runtime tracing output, and — as a side benefit —
# removes the `cargo run` supervisor indirection `cleanup()`'s own comment
# above already had to work around with a belt-and-suspenders `pkill`.
(
    export KUBECONFIG="$KIND_KUBECONFIG"
    # `animus-operator run`'s `tracing_subscriber::fmt::init()` uses
    # `EnvFilter::from_default_env()`, which defaults to ERROR-only when
    # `RUST_LOG` is unset — every `reconcile`/growth `info!`/`warn!` this
    # script's own diagnostics rely on was silently dropped, making a stuck
    # reconcile indistinguishable from a hung process. `RUST_LOG=info`
    # surfaces both without `kube`/`hyper`'s own `debug`-level noise. (This
    # alone does not make the log useful if the operator hasn't started
    # running yet — see the "build first" comment above.)
    export RUST_LOG=info
    exec "$OPERATOR_BIN" run
) >"$OPERATOR_LOG" 2>&1 &
OPERATOR_PID=$!
log "operator running as PID ${OPERATOR_PID}, logging to ${OPERATOR_LOG}"

phase "wait for 3/3 ready replicas"
wait_for "statefulset readyReplicas==3" 300 5 -- sts_ready_equals 3

phase "check the quorum-derived PodDisruptionBudget (S-07c)"
PDB_MAX_UNAVAIL="$(kubectl get pdb "${AC_NAME}-pdb" -n "$NAMESPACE" \
    -o jsonpath='{.spec.maxUnavailable}' 2>/dev/null || true)"
[ "$PDB_MAX_UNAVAIL" = "1" ] || fail "expected PodDisruptionBudget ${AC_NAME}-pdb maxUnavailable=1 \
for nodes=3/controlNodes=3, got ${PDB_MAX_UNAVAIL:-<empty>}"
log "PodDisruptionBudget ${AC_NAME}-pdb reports maxUnavailable=1"

if [ "$E2E_TLS" = "1" ]; then
    phase "wait for the cert-manager Certificate to be issued"
    kubectl wait "certificate/${AC_NAME}-tls" -n "$NAMESPACE" \
        --for=condition=Ready --timeout=120s

    phase "extract the cluster CA for curl"
    kubectl get secret "${AC_NAME}-tls" -n "$NAMESPACE" \
        -o jsonpath='{.data.ca\.crt}' | base64 -d >"$CA_FILE"
    [ -s "$CA_FILE" ] || fail "extracted CA file is empty: ${CA_FILE}"

    # The dynamo Service's cluster-DNS name is one of the Certificate's own
    # SANs (crate::desired::certificate::dns_names), so TLS hostname
    # verification passes when curl is told (via --resolve) to dial that
    # name at the locally-forwarded port instead of the port-forward's own
    # 127.0.0.1 — the port-forward still tunnels the actual bytes to
    # 127.0.0.1:${DYNAMO_LOCAL_PORT}, this only changes what curl verifies
    # the presented certificate against.
    DYNAMO_SCHEME="https"
    ADMIN_SCHEME="https"
    DYNAMO_HOST="${AC_NAME}-dynamo.${NAMESPACE}.svc.cluster.local"
    ADMIN_HOST="$DYNAMO_HOST"
    CURL_TLS_ARGS=(
        --cacert "$CA_FILE"
        --resolve "${DYNAMO_HOST}:${DYNAMO_LOCAL_PORT}:127.0.0.1"
        --resolve "${ADMIN_HOST}:${ADMIN_LOCAL_PORT}:127.0.0.1"
    )
    log "TLS e2e path: curl will dial https://${DYNAMO_HOST}:${DYNAMO_LOCAL_PORT} (dynamo) and https://${ADMIN_HOST}:${ADMIN_LOCAL_PORT} (admin) (--cacert ${CA_FILE})"
fi

phase "resolve which pod svc/${AC_NAME}-dynamo currently routes to, and port-forward it directly"
# `kubectl port-forward svc/...` resolves to exactly one backing pod for the
# life of the forward — read that same resolution off the Service's own
# Endpoints so the readiness check below and the actual wire calls are
# guaranteed to hit the SAME pod, not merely "a" ready pod (issue #595: a
# statefulset-wide 3/3 count says nothing about this one pod's own current
# state a few seconds later). Forwarding the POD (not the Service) on both
# its dynamo and admin ports in one call is what lets the readiness check
# below and every subsequent dynamo_call in this script provably hit the
# identical pod — every pod binds the same numeric ports in the Kubernetes
# deployment shape (no per-pod port striping, unlike the local-dev
# `--cluster N` shape), so this is a straight substitution of
# `pod/${DYNAMO_POD}` for `svc/${AC_NAME}-dynamo`.
# `fatal=1`: this one-shot setup fails the whole run if it can't resolve or
# forward the pod (see `resolve_and_forward_dynamo_pod`'s own doc).
resolve_and_forward_dynamo_pod 1

phase "wait for that pod's own readiness (GET /admin/health == 200)"
# Issue #595: the precondition the original one-shot CreateTable actually
# needed — this SPECIFIC pod (the one the dynamo wire calls below will hit)
# reports itself ready, not merely "the statefulset was 3/3 a moment ago".
# `/admin/health` itself now has hysteresis over a follower's own transient
# pre-vote `leader_id` clear (ADR 0020's 2026-09-04 amendment) — this wait
# is a second, independent line of defense on top of that root-cause fix,
# not a replacement for it.
wait_for "pod ${DYNAMO_POD}'s /admin/health is 200" 60 2 -- admin_health_ready

phase "check the operator annotated every pod with its node's topology and animusd registered it (G-01 stage G-a)"
# The operator patches `animus.io/topology-{region,zone,resolved}` onto each
# scheduled pod; animusd's `--labels-wait-secs` gates its own registration on
# `resolved`, so the member row carries the labels once that registration
# commits (eventually after Ready, hence the poll below). `RegisterNode` also
# fills labels into an already-present but unlabelled row, so bootstrap's own
# `UpsertMember` winning the race does not lose them.
for pod in $(kubectl get pods -n "$NAMESPACE" \
    -l "app.kubernetes.io/instance=${AC_NAME}" -o jsonpath='{.items[*].metadata.name}'); do
    POD_ZONE="$(kubectl get pod "$pod" -n "$NAMESPACE" \
        -o jsonpath='{.metadata.annotations.animus\.io/topology-zone}')"
    [ "$POD_ZONE" = "$E2E_TOPOLOGY_ZONE" ] || fail "pod ${pod} annotation animus.io/topology-zone is \
'${POD_ZONE:-<empty>}', expected ${E2E_TOPOLOGY_ZONE} (operator node-label resolution did not run — RBAC for nodes/pods patch?)"
done
log "every pod carries animus.io/topology-zone=${E2E_TOPOLOGY_ZONE}"
# Eventual property, so converged-or-timeout (never one-shot): a pod being
# Ready does NOT mean its `RegisterNode` has committed and reached the replica
# serving this /admin/status (registration is a background task after the
# listeners are up, and a follower's metadata view lags the leader's). CI run
# 37201459207 saw e2e-0 still `labels: {}` right after readiness while e2e-1/2
# were labelled.
count_labelled_members() {
    STATUS_BODY="$(curl -sS -m 5 "${CURL_TLS_ARGS[@]}" \
        "${ADMIN_SCHEME}://${ADMIN_HOST}:${ADMIN_LOCAL_PORT}/admin/status" 2>/dev/null)" || return 1
    LABELLED_MEMBERS="$(jq '[.members[]? | .labels["topology.kubernetes.io/zone"]? | select(. == "'"$E2E_TOPOLOGY_ZONE"'")] | length' <<<"$STATUS_BODY" 2>/dev/null)" || return 1
    [ "${LABELLED_MEMBERS:-0}" -ge 3 ]
}
STATUS_BODY=""
LABELLED_MEMBERS=0
wait_for ">=3 members labelled topology.kubernetes.io/zone=${E2E_TOPOLOGY_ZONE} in /admin/status" 90 3 -- \
    count_labelled_members || fail "expected >=3 members registered with \
topology.kubernetes.io/zone=${E2E_TOPOLOGY_ZONE} in /admin/status, found ${LABELLED_MEMBERS:-0}: ${STATUS_BODY}"
log "/admin/status reports ${LABELLED_MEMBERS} members labelled topology.kubernetes.io/zone=${E2E_TOPOLOGY_ZONE}"

phase "check GET /admin/segment-store reports the S-07b dir: store (kind: fs)"
RESULT="$(curl -sS -m 5 "${CURL_TLS_ARGS[@]}" \
    "${ADMIN_SCHEME}://${ADMIN_HOST}:${ADMIN_LOCAL_PORT}/admin/segment-store")"
KIND="$(jq -r '.store.kind // empty' <<<"$RESULT")"
[ "$KIND" = "fs" ] || fail "GET /admin/segment-store did not report store.kind \"fs\": ${RESULT}"
log "admin/segment-store reports store.kind=fs (spec.segmentStore: dir:${DATA_MOUNT_DIR}/segments)"

phase "exercise DynamoDB wire: CreateTable"
# Issue #595: a bounded converged-or-timeout retry, scoped narrowly to the
# one transient failure this issue is about (the control-plane commit-wait
# timing out right after bootstrap) — CreateTable is idempotent server-side
# (dynamo.rs's pre-check, ~2301-2333: a repeated CreateTable for a
# now-existing table returns the AWS-shaped ResourceInUseException, which
# this loop treats as success), so retrying is safe. Every OTHER error
# class (a validation failure, a genuinely reserved/duplicate name from a
# prior *different* run, ...) still fails the whole script immediately, on
# the very first attempt, exactly as before.
CREATE_TABLE_RETRYABLE="did not commit to the control plane in time"
CREATE_TABLE_TIMEOUT=60
CREATE_TABLE_INTERVAL=3
waited=0
while true; do
    RESULT="$(dynamo_call "DynamoDB_20120810.CreateTable" \
        '{"TableName":"E2EItems","AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}]}')"
    STATUS="$(dynamo_status "$RESULT")"
    BODY="$(dynamo_body "$RESULT")"
    if [ "$STATUS" = "200" ]; then
        log "CreateTable ok"
        break
    fi
    if [ "$STATUS" = "400" ] && grep -q "ResourceInUseException" <<<"$BODY"; then
        log "CreateTable: the table already exists (a prior attempt's propose \
committed even though that attempt's own commit-wait timed out) — idempotent, treating as success"
        break
    fi
    if [ "$STATUS" = "500" ] && grep -qF "$CREATE_TABLE_RETRYABLE" <<<"$BODY"; then
        if [ "$waited" -ge "$CREATE_TABLE_TIMEOUT" ]; then
            fail "CreateTable kept timing out waiting on the control plane after ${waited}s: status=${STATUS} body=${BODY}"
        fi
        log "CreateTable: control-plane commit-wait timed out at ${waited}s — retrying (issue #595)"
        sleep "$CREATE_TABLE_INTERVAL"
        waited=$((waited + CREATE_TABLE_INTERVAL))
        continue
    fi
    fail "CreateTable failed: status=${STATUS} body=${BODY}"
done

phase "exercise DynamoDB wire: PutItem"
RESULT="$(dynamo_call "DynamoDB_20120810.PutItem" \
    '{"TableName":"E2EItems","Item":{"id":{"S":"widget-1"},"note":{"S":"hello from e2e"}}}')"
STATUS="$(dynamo_status "$RESULT")"
BODY="$(dynamo_body "$RESULT")"
[ "$STATUS" = "200" ] || fail "PutItem failed: status=${STATUS} body=${BODY}"
log "PutItem ok"

phase "exercise DynamoDB wire: GetItem"
RESULT="$(dynamo_call "DynamoDB_20120810.GetItem" \
    '{"TableName":"E2EItems","Key":{"id":{"S":"widget-1"}},"ConsistentRead":true}')"
STATUS="$(dynamo_status "$RESULT")"
BODY="$(dynamo_body "$RESULT")"
[ "$STATUS" = "200" ] || fail "GetItem failed: status=${STATUS} body=${BODY}"
NOTE="$(jq -r '.Item.note.S // empty' <<<"$BODY")"
[ "$NOTE" = "hello from e2e" ] || fail "GetItem did not round-trip the item: ${BODY}"
log "GetItem ok — item round-tripped"

if [ "$E2E_ENCRYPTION" = "1" ]; then
    phase "check the item's plaintext value is absent from the pod's own data directory"
    # `grep -r` over the pod's own data volume (a real PersistentVolumeClaim
    # since issue #864 — see the manifest's own storage comment above) — a
    # plaintext write would land the note's exact bytes in an SSTable/WAL
    # file somewhere under here (`animus-storage`'s `LsmEngine` applies no
    # block compression), so finding it would mean the encryption wiring did
    # nothing; finding NOTHING is the property this leg exists to prove.
    if kubectl exec -n "$NAMESPACE" "$DYNAMO_POD" -- \
        sh -c "grep -r -l 'hello from e2e' ${DATA_MOUNT_DIR}" >/dev/null 2>&1; then
        fail "found the plaintext item value under ${DATA_MOUNT_DIR} in pod ${DYNAMO_POD} even \
though spec.encryptionKeySecretName is set — the data directory is not actually sealed"
    fi
    log "plaintext item value not found under ${DATA_MOUNT_DIR} in pod ${DYNAMO_POD}"

    phase "check GET /admin/config never exposes the encryption key material"
    CONFIG_BODY="$(curl -sS -m 5 "${CURL_TLS_ARGS[@]}" \
        "${ADMIN_SCHEME}://${ADMIN_HOST}:${ADMIN_LOCAL_PORT}/admin/config")"
    if grep -qF "$ENCRYPTION_KEY_HEX" <<<"$CONFIG_BODY"; then
        fail "GET /admin/config response contained the raw encryption key hex material"
    fi
    log "GET /admin/config does not expose the encryption key"
fi

phase "scale AnimusCluster to 4 nodes"
kubectl patch animuscluster "$AC_NAME" -n "$NAMESPACE" --type=merge -p '{"spec":{"nodes":4}}'
wait_for "statefulset readyReplicas==4" 300 5 -- sts_ready_equals 4

phase "check the PodDisruptionBudget is scale-invariant after scale-up (S-07c)"
# controlNodes stays 3 here (this scale-up only touches spec.nodes) and the
# data-plane replication factor is already plateaued at 3 nodes, so
# maxUnavailable must still be 1 — not recomputed to something larger just
# because nodes grew.
PDB_MAX_UNAVAIL="$(kubectl get pdb "${AC_NAME}-pdb" -n "$NAMESPACE" \
    -o jsonpath='{.spec.maxUnavailable}' 2>/dev/null || true)"
[ "$PDB_MAX_UNAVAIL" = "1" ] || fail "expected PodDisruptionBudget ${AC_NAME}-pdb maxUnavailable to \
stay 1 after scaling to 4 nodes, got ${PDB_MAX_UNAVAIL:-<empty>}"
log "PodDisruptionBudget ${AC_NAME}-pdb still reports maxUnavailable=1 after scale-up"

phase "GetItem still returns the item after scale-up"
RESULT="$(dynamo_call "DynamoDB_20120810.GetItem" \
    '{"TableName":"E2EItems","Key":{"id":{"S":"widget-1"}},"ConsistentRead":true}')"
STATUS="$(dynamo_status "$RESULT")"
BODY="$(dynamo_body "$RESULT")"
[ "$STATUS" = "200" ] || fail "post-scale GetItem failed: status=${STATUS} body=${BODY}"
NOTE="$(jq -r '.Item.note.S // empty' <<<"$BODY")"
[ "$NOTE" = "hello from e2e" ] || fail "post-scale GetItem did not round-trip the item: ${BODY}"
log "post-scale GetItem ok"

# S-07d: grow spec.controlNodes 3 -> 4, promoting the already-Ready,
# already-Data-role ordinal-3 pod (added by the nodes:3->4 scale-up above)
# into a real control voter — chosen over a fresh 3->5 growth (which would
# need an *additional* spec.nodes scale-up first, provisioning and waiting
# on a brand-new pod/PVC on top of the voter-add sequence itself) so this
# leg's own runtime stays reasonable: it's the smallest possible one-voter
# growth step, reusing a pod this script already waited on.
phase "grow spec.controlNodes from 3 to 4 (S-07d)"
kubectl patch animuscluster "$AC_NAME" -n "$NAMESPACE" --type=merge -p '{"spec":{"controlNodes":4}}'
# The generated ConfigMap's role split flips immediately, which (via the
# S-07d config-hash pod-template annotation) triggers a StatefulSet rolling
# restart of *every* pod, not just ordinal 3 (the annotation is shared
# across the whole pod template) — highest ordinal first, one at a time,
# same as any other pod-template change. `GET /admin/control/members` is
# served by any node (`admin.rs`'s own doc), so this can still be polled
# through the pre-growth port-forward while that restart is in flight.
#
# Issue #705: a flat 300s `wait_for` here previously ran into two separate
# problems on separate real CI runs. (1) Run 34085241118 (this issue's own
# job log): the newly-promoted ordinal-3 pod exited cleanly (exit 0) three
# times over ~4 minutes before stabilizing — `wait_for_ctrl_c` in
# `crates/animusd/src/main.rs` is the ONLY code path that returns `Ok(())`
# from a running `animusd` process (every startup/runtime error instead
# takes the `Err` path to a nonzero `ExitCode::FAILURE`), so a repeated
# clean exit is necessarily SIGTERM-driven, not an application crash —
# each restart genuinely delayed `advance_control_growth`'s own
# `/admin/config` polling (REQUEUE_OK=30s cadence), landing the first
# possible `member/add` call 2s after the flat deadline even though the
# growth mechanism itself is healthy. (A stale-ConfigMap-volume read was
# investigated and ruled out as the trigger: `entrypoint.sh` and
# `cluster.json` are two keys of the SAME ConfigMap object, so they can
# never be independently stale relative to each other, and even a
# wholesale-stale mount would just re-run ordinal 3 in its own prior, known
# -healthy `data` role — not explain a restart storm. The exact SIGTERM
# source — kubelet's livenessProbe kill vs. something else — was NOT
# pinned down; see this file's own root-cause note and part 2's diagnostics
# additions above for what would confirm it on a recurrence.) (2) PR #703's
# e2e-kind-encryption run (34100368447): the SAME wait_for polled through
# the port-forward established *before* controlNodes was even patched —
# the rolling restart recycled that pinned pod (e2e-2) at 08:33:05,
# `kubectl port-forward pod/...` died silently, and the pre-#705
# `control_voters_count` folded every subsequent connection failure into a
# bare `0`, so the wait spun out its entire remaining budget reading a
# false "0 voters" instead of noticing it had lost its connection.
#
# `wait_for_progress` (see its own doc above) addresses both: it keeps
# waiting as long as ANY observable signal is still changing — the
# promoted ordinal's own restart count/ready condition/phase (read
# straight off the API server, so immune to problem (2)), or the live
# voter count once reachable (`control_voters_reading` self-heals the
# port-forward on a connection failure rather than reporting a false `0`,
# addressing problem (2) directly) — and fails only after a genuine stall,
# under a 600s hard ceiling so the job still cannot hang if growth is truly
# stuck. Not applied to the earlier `nodes`/`readyReplicas` waits above (or
# to any shrink path — this script has none; `controlNodes` decrease
# rejection is unit-tested and, since S-07e, checked by the webhook e2e leg
# via a rejected `kubectl patch`, never a wait_for loop): those poll purely
# via `kubectl` (not the pinned port-forward, so problem (2) doesn't apply)
# and don't trigger a pod-template-wide rolling restart the way a
# `controlNodes` change does (so problem (1)'s restart-storm risk doesn't
# apply either) — a plain `spec.nodes` scale-up only ever creates a
# brand-new pod, never restarts an existing one (see
# `crates/animus-operator/CLAUDE.md`'s own S-07d config-hash section).
GROWTH_TARGET_ORDINAL=3
wait_for_progress "control group reports 4 voters" 600 120 5 \
    -- control_voters_equals 4 \
    -- control_growth_progress_signal "$GROWTH_TARGET_ORDINAL"
log "control group now reports 4 voters"

phase "wait for the controlNodes config-hash rollout to fully finish (issue #864)"
# Issue #864 (follow-up): "4 voters" only means the newly-promoted ordinal
# (3) has landed — the SAME config-hash pod-template annotation that
# triggered its own restart is shared by the whole StatefulSet, so the
# rolling restart above does not stop there. It proceeds, highest-ordinal-
# first, through ordinals 2, 1, 0 as well (each an already-correct-role,
# already-a-voter pod being recycled purely because the shared hash
# changed — see ADR 0060's 2026-09-15 amendment and `crates/animus-
# operator/CLAUDE.md`'s own S-07d section). Confirmed live (run
# 35034285159, job 104599679557, on the durable-storage fix): growth
# converged in 15s, then the very next phase's freshly-resolved serving
# pod (e2e-1) was itself deleted/recreated moments later by this same
# still-in-flight rollout, and its admin port-forward never became ready.
# Waiting for the WHOLE rollout to finish here — before resolving (or
# re-resolving) any specific pod as "the" serving pod — is the fix: any
# earlier resolve is racing a StatefulSet controller that has not
# finished touching every ordinal yet. This is also exactly the shape
# issue #913 needed this leg to exercise (a scale-up immediately followed
# by a controlNodes growth) for its own TLS regression to be caught at
# all, instead of silently limping past it the way an earlier run of this
# script's own TLS leg did.
# ADR 0073 Phase 3 (D7/D8): the operator now gates every pod-template change
# through an operator-owned `updateStrategy.rollingUpdate.partition`, applied
# at `replicas` and lowered one ordinal per healthy observation. `kubectl
# rollout status` treats a partitioned StatefulSet as done as soon as the
# ordinals at or above the *current* partition are updated, so it returns
# while the operator is still walking the partition down; wait for the
# operator's roll to really finish instead.
wait_for "the operator's gated roll of statefulset/${AC_NAME} has finished" 600 5 -- statefulset_fully_rolled

phase "check the PodDisruptionBudget after controlNodes growth (S-07d)"
# Safe to check even mid-rollout, and certainly safe now that the rollout
# above has finished: `maxUnavailable` is computed by the operator's own
# reconcile straight from spec.nodes/spec.controlNodes (`desired::
# poddisruptionbudget`), applied server-side to the PodDisruptionBudget
# object itself — it does not read any pod's own runtime/readiness state,
# so it is unaffected by whether the StatefulSet's rollout is in flight.
# nodes=4/controlNodes=4 now: the control-plane term is floor((4-1)/2)=1,
# still capped at the same value by the RF-plateaued data-plane term
# (floor((min(4,3)-1)/2)=1) — the point of this check is that the operator
# recomputed maxUnavailable from the *achieved* controlNodes (4), not that
# the number itself moved.
PDB_MAX_UNAVAIL="$(kubectl get pdb "${AC_NAME}-pdb" -n "$NAMESPACE" \
    -o jsonpath='{.spec.maxUnavailable}' 2>/dev/null || true)"
[ "$PDB_MAX_UNAVAIL" = "1" ] || fail "expected PodDisruptionBudget ${AC_NAME}-pdb maxUnavailable=1 \
after growing controlNodes to 4, got ${PDB_MAX_UNAVAIL:-<empty>}"
log "PodDisruptionBudget ${AC_NAME}-pdb reports maxUnavailable=1 after growth"

# The rolling restart has now fully finished (the `rollout status` wait
# above), including — likely — the exact pod this script's port-forward
# targets (a `kubectl port-forward pod/...` dies the moment that specific
# pod is deleted/recreated) — re-resolve and re-forward the same way the
# original "resolve which pod .../wait for readiness" phase did, rather
# than trusting the pre-growth forward is still alive. `control_voters_
# reading`'s own self-heal (issue #703) may already have done this once
# during the wait above, but this phase's own forward could just as
# easily have died again since — a fresh, unconditional re-forward here
# (fatal=1: by this point growth already converged, so a failure here is
# a real problem, not a transient miss) is simpler than trying to reason
# about whether the self-heal's own forward is still current.
phase "re-resolve and re-forward the serving pod after controlNodes growth"
resolve_and_forward_dynamo_pod 1
wait_for "pod ${DYNAMO_POD}'s /admin/health is 200" 60 2 -- admin_health_ready

phase "GetItem still returns the item after controlNodes growth"
# Issue #913 (webhook leg, run 35049164392): this was a single-shot
# `dynamo_call`, no retry — and it can genuinely need one. `controlNodes`
# growth's own config-hash roll (S-07d) restarts e2e-0/1/2 *sequentially*
# (a StatefulSet rolling update is always one-at-a-time, descending
# ordinal, regardless of `podManagementPolicy`), each restart discarding
# and re-electing that pod's own share of the table's *data-plane* tablet
# Raft group (a different, unrelated group from the control-plane one
# `/admin/raft` reports on) if it happened to be hosting/leading it.
# `ConsistentRead: true` routes through the linearizable ReadIndex path
# (ADR 0055), which needs a live tablet leader *right now* to answer at
# all — animusd itself returns `no CP group leader reachable` after
# waiting ~10s server-side for one to appear (the single observed failure
# took exactly that long), not a client-side timeout (`dynamo_call` sets
# none). Three sequential pod restarts in a ~24s window, the last only
# ~2s old by the time this phase first asks, is a real, expected source of
# a slow-to-settle election — not a bug in the growth mechanism or in
# core Raft — so this is now a bounded retry, matching the repo's own
# `wait_for`/`wait_for_progress` convention elsewhere in this script,
# rather than a single shot. `wait_for`'s own `timeout_secs` only counts
# time spent *sleeping between* attempts, never an attempt's own duration
# — with `20 10` that is 3 real attempts (waited hits 0, then 10, then 20
# across the two inter-attempt sleeps), each already bounded to ~10s
# server-side on failure, for a worst case of roughly 3×10s (calls) +
# 2×10s (sleeps) ≈ 50s real wall time — generous enough to observe
# recovery from a routine rolling-restart-triggered election without
# masking a genuine deadlock for minutes. If this budget is ever the
# thing that actually times out, that is itself the product finding to
# escalate (a tablet election that does not converge within about a
# minute after a routine rolling restart), not a bound to keep widening.
POST_GROWTH_GETITEM_STATUS=""
POST_GROWTH_GETITEM_BODY=""
post_growth_getitem_ready() {
    local result
    result="$(dynamo_call "DynamoDB_20120810.GetItem" \
        '{"TableName":"E2EItems","Key":{"id":{"S":"widget-1"}},"ConsistentRead":true}')"
    POST_GROWTH_GETITEM_STATUS="$(dynamo_status "$result")"
    POST_GROWTH_GETITEM_BODY="$(dynamo_body "$result")"
    [ "$POST_GROWTH_GETITEM_STATUS" = "200" ] || return 1
    [ "$(jq -r '.Item.note.S // empty' <<<"$POST_GROWTH_GETITEM_BODY")" = "hello from e2e" ]
}
if ! wait_for "post-growth GetItem returns the item" 20 10 -- post_growth_getitem_ready; then
    fail "post-growth GetItem never converged: status=${POST_GROWTH_GETITEM_STATUS} body=${POST_GROWTH_GETITEM_BODY}"
fi
log "post-growth GetItem ok — controlNodes growth left the DynamoDB wire serving"

if [ "$E2E_S3" = "1" ]; then
    if [ "$E2E_S3_TLS" = "1" ]; then
        phase "exercise DynamoDB wire: CreateBackup (S-04 PR 3, S3 backup store, over TLS — issue #991)"
    else
        phase "exercise DynamoDB wire: CreateBackup (S-04 PR 3, S3 backup store)"
    fi
    RESULT="$(dynamo_call "DynamoDB_20120810.CreateBackup" \
        '{"TableName":"E2EItems","BackupName":"e2e-s3-backup"}')"
    STATUS="$(dynamo_status "$RESULT")"
    BODY="$(dynamo_body "$RESULT")"
    [ "$STATUS" = "200" ] || fail "CreateBackup failed: status=${STATUS} body=${BODY}"
    BACKUP_ARN="$(jq -r '.BackupDetails.BackupArn // empty' <<<"$BODY")"
    [ -n "$BACKUP_ARN" ] || fail "CreateBackup response missing BackupDetails.BackupArn: ${BODY}"
    log "CreateBackup ok — ${BACKUP_ARN}"

    phase "exercise DynamoDB wire: DescribeBackup"
    RESULT="$(dynamo_call "DynamoDB_20120810.DescribeBackup" \
        "$(jq -n --arg arn "$BACKUP_ARN" '{BackupArn: $arn}')")"
    STATUS="$(dynamo_status "$RESULT")"
    BODY="$(dynamo_body "$RESULT")"
    [ "$STATUS" = "200" ] || fail "DescribeBackup failed: status=${STATUS} body=${BODY}"
    DESCRIBED_ARN="$(jq -r '.BackupDescription.BackupDetails.BackupArn // empty' <<<"$BODY")"
    [ "$DESCRIBED_ARN" = "$BACKUP_ARN" ] || fail "DescribeBackup returned a different BackupArn: ${BODY}"
    log "DescribeBackup ok"

    phase "check GET /admin/backup-store reports kind: s3"
    RESULT="$(curl -sS -m 5 "${CURL_TLS_ARGS[@]}" \
        "${ADMIN_SCHEME}://${ADMIN_HOST}:${ADMIN_LOCAL_PORT}/admin/backup-store")"
    KIND="$(jq -r '.store.kind // empty' <<<"$RESULT")"
    [ "$KIND" = "s3" ] || fail "GET /admin/backup-store did not report store.kind \"s3\": ${RESULT}"
    if [ "$E2E_S3_TLS" = "1" ]; then
        log "admin/backup-store reports store.kind=s3 over an https:// endpoint (issue #991): ${RESULT}"
    else
        log "admin/backup-store reports store.kind=s3 (${RESULT})"
    fi
fi

if [ "$E2E_WEBHOOK" = "1" ]; then
    phase "build + load the animus-operator image (S-07e)"
    # Same Dockerfile, same builder stage the ANIMUSD_IMAGE build already
    # ran (`cargo build --release -p animusd -p animus-cli -p
    # animus-operator` in one pass) — BuildKit's cache mounts (`--mount=
    # type=cache,target=/build/target`) persist across this second
    # `docker build` invocation in the same daemon, so this is a fast
    # cache hit, not a second from-scratch compile.
    docker build --target runtime-operator -t "$OPERATOR_IMAGE" "$REPO_ROOT"
    kind load docker-image "$OPERATOR_IMAGE" --name "$CLUSTER_NAME"

    phase "generate a self-signed webhook TLS cert (S-07e)"
    # The hand-issued-Secret path (`deploy/operator/README.md`'s own
    # "Without cert-manager" alternative) — no cert-manager dependency for
    # this leg, independent of whatever E2E_TLS did above. Self-signed is
    # fine: the only caller is the kind cluster's own API server, dialing
    # a Service DNS name inside the same cluster.
    WEBHOOK_KEY_FILE="${WORKDIR}/webhook-tls.key"
    WEBHOOK_CERT_FILE="${WORKDIR}/webhook-tls.crt"
    WEBHOOK_SAN="DNS:${WEBHOOK_SERVICE_NAME},DNS:${WEBHOOK_SERVICE_NAME}.${NAMESPACE},DNS:${WEBHOOK_SERVICE_NAME}.${NAMESPACE}.svc,DNS:${WEBHOOK_SERVICE_NAME}.${NAMESPACE}.svc.cluster.local"
    openssl req -x509 -newkey rsa:2048 -nodes -days 1 \
        -keyout "$WEBHOOK_KEY_FILE" -out "$WEBHOOK_CERT_FILE" \
        -subj "/CN=${WEBHOOK_SERVICE_NAME}.${NAMESPACE}.svc" \
        -addext "subjectAltName=${WEBHOOK_SAN}" \
        >/dev/null 2>&1
    [ -s "$WEBHOOK_CERT_FILE" ] && [ -s "$WEBHOOK_KEY_FILE" ] ||
        fail "openssl did not produce a webhook cert/key pair"
    kubectl create secret tls "$WEBHOOK_SECRET_NAME" -n "$NAMESPACE" \
        --cert="$WEBHOOK_CERT_FILE" --key="$WEBHOOK_KEY_FILE" \
        --dry-run=client -o yaml | kubectl apply -f -
    WEBHOOK_CA_BUNDLE="$(base64 -w0 "$WEBHOOK_CERT_FILE")"

    phase "deploy the operator in-cluster, --webhook-only (S-07e)"
    # A SECOND, minimal Deployment — not deploy/operator/deployment.yaml
    # (which would start a second full reconciler racing the out-of-cluster
    # one already running against these same objects). `--webhook-only`
    # (main.rs) means this process builds no Kubernetes client at all, so
    # it needs no RBAC/ServiceAccount of its own beyond the namespace's
    # default one.
    kubectl apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: ${WEBHOOK_DEPLOYMENT_NAME}
  namespace: ${NAMESPACE}
spec:
  replicas: 1
  selector:
    matchLabels: {app: ${WEBHOOK_DEPLOYMENT_NAME}}
  template:
    metadata:
      labels: {app: ${WEBHOOK_DEPLOYMENT_NAME}}
    spec:
      containers:
        - name: operator
          image: ${OPERATOR_IMAGE}
          args:
            - "run"
            - "--webhook-addr=0.0.0.0:9443"
            - "--webhook-cert=/etc/animus/webhook/tls.crt"
            - "--webhook-key=/etc/animus/webhook/tls.key"
            - "--webhook-only"
          ports:
            - name: webhook
              containerPort: 9443
          volumeMounts:
            - name: webhook-tls
              mountPath: /etc/animus/webhook
              readOnly: true
      volumes:
        - name: webhook-tls
          secret:
            secretName: ${WEBHOOK_SECRET_NAME}
---
apiVersion: v1
kind: Service
metadata:
  name: ${WEBHOOK_SERVICE_NAME}
  namespace: ${NAMESPACE}
spec:
  selector: {app: ${WEBHOOK_DEPLOYMENT_NAME}}
  ports:
    - name: webhook
      port: 443
      targetPort: webhook
EOF
    kubectl -n "$NAMESPACE" rollout status "deployment/${WEBHOOK_DEPLOYMENT_NAME}" --timeout=120s

    phase "wait for the webhook Service to be routable (S-07e / issue #704)"
    # Deliberately BEFORE registering the ValidatingWebhookConfiguration, not
    # after: once the API server has a webhook config for this rule, ANY
    # matching write — including the very first patch below — triggers a
    # live dial to the Service, so the soundest ordering is to only ever
    # point the API server at a target already known to be routable, rather
    # than register-then-hope. Endpoints becoming non-empty is necessary but
    # not provably sufficient (kube-proxy's own ClusterIP-rule programming
    # trails Endpoints by a small, unbounded amount in `kind`), which is why
    # the rejection probe below still retries through the same error class
    # as a second, belt-and-suspenders guard.
    wait_for "endpoints/${WEBHOOK_SERVICE_NAME} has a routable address" 30 1 -- webhook_endpoint_ready

    phase "register the ValidatingWebhookConfiguration (S-07e)"
    # namespaceSelector scopes this webhook to this leg's own namespace
    # only — a webhook outage here (or a bug in this leg's own manifest)
    # can't affect any AnimusCluster write outside this smoke's own
    # objects, even under failurePolicy: Fail.
    kubectl apply -f - <<EOF
apiVersion: admissionregistration.k8s.io/v1
kind: ValidatingWebhookConfiguration
metadata:
  name: ${WEBHOOK_CONFIG_NAME}
webhooks:
  - name: validate.e2e.animuscluster.animusdb.io
    admissionReviewVersions: ["v1"]
    sideEffects: None
    failurePolicy: Fail
    timeoutSeconds: 5
    namespaceSelector:
      matchLabels:
        kubernetes.io/metadata.name: ${NAMESPACE}
    rules:
      - apiGroups: ["animusdb.io"]
        apiVersions: ["v1alpha1"]
        resources: ["animusclusters"]
        operations: ["CREATE", "UPDATE"]
    clientConfig:
      service:
        name: ${WEBHOOK_SERVICE_NAME}
        namespace: ${NAMESPACE}
        path: /validate
        port: 443
      caBundle: ${WEBHOOK_CA_BUNDLE}
EOF

    phase "assert an invalid write is rejected by the API server (S-07e)"
    # spec.controlNodes decreasing from 3 (this manifest's own value,
    # grown to 4 by the S-07d leg above) to 1 is the identical grow-only
    # rule crate::validate::validate_spec enforces — a real Kubernetes
    # API-server-level rejection, not a status condition, is exactly the
    # property no `cargo test -p animus-operator` run can prove.
    #
    # Issue #704: the endpoints wait above narrows the race but does not
    # close it (kube-proxy's ClusterIP programming can still trail Endpoints
    # becoming non-empty), so this probe retries — bounded, ~30s total —
    # only while the failure looks like the webhook Service not being dialable
    # yet (`failed calling webhook` / `connection refused` / `InternalError`,
    # the exact error shape `failurePolicy: Fail` turns a dial failure into).
    # A response that IS an admission rejection (names spec.controlNodes) —
    # or the final attempt once the budget is spent — is the only place the
    # assertion below actually gets evaluated, so a genuinely missing/wrong
    # rejection still fails the phase with the same message as before this
    # fix.
    WEBHOOK_REJECT_LOG="${WORKDIR}/webhook-reject.log"
    WEBHOOK_PROBE_TIMEOUT=30
    WEBHOOK_PROBE_INTERVAL=3
    waited=0
    while true; do
        if kubectl patch animuscluster "$AC_NAME" -n "$NAMESPACE" --type merge \
            -p '{"spec":{"controlNodes":1}}' >"$WEBHOOK_REJECT_LOG" 2>&1; then
            fail "expected the admission webhook to reject a spec.controlNodes decrease, but the patch succeeded: $(cat "$WEBHOOK_REJECT_LOG")"
        fi
        if grep -q "spec.controlNodes" "$WEBHOOK_REJECT_LOG"; then
            break
        fi
        if grep -qE "failed calling webhook|connection refused|InternalError" "$WEBHOOK_REJECT_LOG" \
            && [ "$waited" -lt "$WEBHOOK_PROBE_TIMEOUT" ]; then
            log "rejection probe: webhook Service not dialable yet at ${waited}s (issue #704) — retrying: $(cat "$WEBHOOK_REJECT_LOG")"
            sleep "$WEBHOOK_PROBE_INTERVAL"
            waited=$((waited + WEBHOOK_PROBE_INTERVAL))
            continue
        fi
        break
    done
    grep -q "spec.controlNodes" "$WEBHOOK_REJECT_LOG" ||
        fail "webhook rejection did not name spec.controlNodes: $(cat "$WEBHOOK_REJECT_LOG")"
    log "invalid spec.controlNodes decrease correctly rejected by the admission webhook"

    phase "assert a valid write is still admitted (S-07e)"
    # Same dial-race guard as the rejection probe above, on the acceptance
    # side (issue #704): a valid patch goes through the identical webhook
    # call, so it can hit the identical "not routable yet" window. By this
    # point the rejection probe above has already confirmed the webhook IS
    # dialable, so this loop is expected to succeed on its first attempt in
    # practice — kept identical anyway for soundness, not because it is
    # expected to ever retry.
    WEBHOOK_ACCEPT_LOG="${WORKDIR}/webhook-accept.log"
    waited=0
    while true; do
        if kubectl patch animuscluster "$AC_NAME" -n "$NAMESPACE" --type merge \
            -p '{"spec":{"quiesceAfterSecs":7}}' >"$WEBHOOK_ACCEPT_LOG" 2>&1; then
            break
        fi
        if grep -qE "failed calling webhook|connection refused|InternalError" "$WEBHOOK_ACCEPT_LOG" \
            && [ "$waited" -lt "$WEBHOOK_PROBE_TIMEOUT" ]; then
            log "acceptance probe: webhook Service not dialable yet at ${waited}s (issue #704) — retrying: $(cat "$WEBHOOK_ACCEPT_LOG")"
            sleep "$WEBHOOK_PROBE_INTERVAL"
            waited=$((waited + WEBHOOK_PROBE_INTERVAL))
            continue
        fi
        fail "expected a valid write to be admitted, but the patch failed: $(cat "$WEBHOOK_ACCEPT_LOG")"
    done
    ACTUAL_QUIESCE="$(kubectl get animuscluster "$AC_NAME" -n "$NAMESPACE" \
        -o jsonpath='{.spec.quiesceAfterSecs}')"
    [ "$ACTUAL_QUIESCE" = "7" ] ||
        fail "expected a valid write to be admitted and persisted, got quiesceAfterSecs=${ACTUAL_QUIESCE:-<empty>}"
    log "valid write correctly admitted by the admission webhook"
fi

if [ "$E2E_UPGRADE" = "1" ]; then
    phase "upgrade: the cluster is on the previous release (ADR 0073 Phase 3, D10)"
    pod_images() {
        kubectl get pods -n "$NAMESPACE" -o json |
            jq -r --arg p "${AC_NAME}-" '.items[] | select(.metadata.name | startswith($p)) | .spec.containers[0].image'
    }
    PODS_IMAGES="$(pod_images)"
    [ -n "$PODS_IMAGES" ] || fail "no ${AC_NAME}-N pods found before the roll"
    if grep -qvxF "$ANIMUSD_IMAGE_PREV" <<<"$PODS_IMAGES"; then
        fail "expected every pod on ${ANIMUSD_IMAGE_PREV} before the roll, got: ${PODS_IMAGES}"
    fi
    [ "$(kubectl get animuscluster "$AC_NAME" -n "$NAMESPACE" -o jsonpath='{.spec.upgrade.finalize}')" = "Auto" ] ||
        fail "spec.upgrade.finalize: Auto was not persisted on the AnimusCluster"

    phase "upgrade: start a continuous in-cluster write client (with client retries)"
    UPGRADE_CLIENT_SCRIPT="${WORKDIR}/upgrade-client.sh"
    # Quoted heredoc: nothing here is expanded by this shell. Runs in the
    # `curl` image's own busybox sh. A write is retried for up to 60s (the
    # AWS SDKs' own retry posture has the same shape: transient 5xx/timeouts
    # are retried by the client) — a key that never succeeds is a STALL.
    cat >"$UPGRADE_CLIENT_SCRIPT" <<'CLIENT'
URL="$1"
acked=0; stalls=0; maxwait=0; i=0
: >/tmp/acked
call() {
    curl -s -m 5 -o /tmp/resp -w '%{http_code}' -X POST "$URL" \
        -H "X-Amz-Target: $1" -H "Content-Type: application/x-amz-json-1.0" -d "$2" 2>/dev/null
}
while [ ! -f /tmp/stop ]; do
    i=$((i + 1)); k="up-$i"; t=0; ok=0
    while [ "$t" -lt 60 ]; do
        code="$(call DynamoDB_20120810.PutItem "{\"TableName\":\"E2EItems\",\"Item\":{\"id\":{\"S\":\"$k\"},\"note\":{\"S\":\"roll\"}}}")"
        if [ "$code" = "200" ]; then ok=1; break; fi
        t=$((t + 1)); sleep 1
    done
    if [ "$ok" = "1" ]; then
        acked=$((acked + 1)); echo "$k" >>/tmp/acked
        [ "$t" -gt "$maxwait" ] && maxwait="$t"
        echo "ACK $k retries=$t"
    else
        stalls=$((stalls + 1)); echo "STALL $k"
    fi
    sleep 1
done
echo "STOPPED acked=$acked stalls=$stalls maxwait=$maxwait"
lost=0
while read -r k; do
    t=0; found=0
    while [ "$t" -lt 60 ]; do
        code="$(call DynamoDB_20120810.GetItem "{\"TableName\":\"E2EItems\",\"Key\":{\"id\":{\"S\":\"$k\"}},\"ConsistentRead\":true}")"
        if [ "$code" = "200" ]; then
            if grep -q "\"S\":\"$k\"" /tmp/resp; then found=1; fi
            break
        fi
        t=$((t + 1)); sleep 1
    done
    if [ "$found" != "1" ]; then lost=$((lost + 1)); echo "LOST $k"; fi
done </tmp/acked
echo "VERIFY_DONE acked=$acked stalls=$stalls lost=$lost maxwait=$maxwait"
CLIENT
    kubectl delete pod "$UPGRADE_CLIENT_POD" -n "$NAMESPACE" --ignore-not-found >/dev/null
    kubectl run "$UPGRADE_CLIENT_POD" -n "$NAMESPACE" --image="$UPGRADE_CLIENT_IMAGE" \
        --restart=Never --command -- sh -c "$(cat "$UPGRADE_CLIENT_SCRIPT")" sh \
        "http://${AC_NAME}-dynamo.${NAMESPACE}.svc:${DYNAMO_REMOTE_PORT}/"
    upgrade_client_acks() {
        kubectl logs "$UPGRADE_CLIENT_POD" -n "$NAMESPACE" 2>/dev/null | grep -c '^ACK ' || true
    }
    upgrade_client_warm() {
        local n
        n="$(upgrade_client_acks)"
        [ -n "$n" ] && [ "$n" -ge 20 ]
    }
    wait_for "the client has 20 acknowledged writes on the old release" 240 5 -- upgrade_client_warm ||
        fail "the in-cluster write client never reached 20 acknowledged writes: $(kubectl logs "$UPGRADE_CLIENT_POD" -n "$NAMESPACE" 2>&1 | tail -n 20)"

    phase "upgrade: edit spec.image to the current build"
    UPGRADE_NODES="$(kubectl get statefulset "$AC_NAME" -n "$NAMESPACE" -o jsonpath='{.spec.replicas}')"
    UPGRADE_T0="$(date +%s)"
    # The operator holds `partition = replicas` only until its first gate check
    # passes (well under the 2s poll below), so polling can miss it: the nightly
    # failed twice with "saw: 0 3 2 1" while the operator log showed it applying
    # partition=4 (runs 44308763579, 47849202838). A watch delivers every
    # StatefulSet update, so start one BEFORE the patch and judge from it.
    PART_WATCH_FILE="${WORKDIR}/partition-watch.txt"
    : >"$PART_WATCH_FILE"
    kubectl get statefulset "$AC_NAME" -n "$NAMESPACE" -w \
        -o jsonpath='{.spec.updateStrategy.rollingUpdate.partition}{"\n"}' \
        >"$PART_WATCH_FILE" 2>/dev/null &
    PART_WATCH_PID=$!
    kubectl patch animuscluster "$AC_NAME" -n "$NAMESPACE" --type merge \
        -p "$(jq -n --arg img "$ANIMUSD_IMAGE" '{spec: {image: $img}}')"

    phase "upgrade: watch the gated roll to completion"
    # Poll (2s) the operator-owned partition, the ready count and
    # status.upgrade.phase until Complete. A gated roll holds the partition at
    # `replicas` first and lowers it one ordinal at a time, and never has more
    # than ONE pod unavailable (the PDB's maxUnavailable for this shape is 1):
    # so the lowest ready count seen across the roll must be >= replicas-1.
    MIN_READY="$UPGRADE_NODES"
    SAW_PARTITION_CLOSED="false"
    SAW_IN_PROGRESS="false"
    SEEN_PARTITIONS=""
    UPGRADE_PHASE=""
    while true; do
        PART="$(kubectl get statefulset "$AC_NAME" -n "$NAMESPACE" \
            -o jsonpath='{.spec.updateStrategy.rollingUpdate.partition}' 2>/dev/null || true)"
        READY="$(sts_ready_replicas)"
        READY="${READY:-0}"
        UPGRADE_PHASE="$(kubectl get animuscluster "$AC_NAME" -n "$NAMESPACE" \
            -o jsonpath='{.status.upgrade.phase}' 2>/dev/null || true)"
        if [ "$READY" -lt "$MIN_READY" ]; then MIN_READY="$READY"; fi
        if [ -n "$PART" ] && ! grep -qw -- "$PART" <<<"$SEEN_PARTITIONS"; then
            SEEN_PARTITIONS="${SEEN_PARTITIONS} ${PART}"
            log "partition=${PART} ready=${READY}/${UPGRADE_NODES} upgrade.phase=${UPGRADE_PHASE:-<none>}"
        fi
        if [ "$PART" = "$UPGRADE_NODES" ]; then SAW_PARTITION_CLOSED="true"; fi
        if [ "$UPGRADE_PHASE" = "InProgress" ]; then SAW_IN_PROGRESS="true"; fi
        if [ "$UPGRADE_PHASE" = "Blocked" ]; then
            log "upgrade.phase=Blocked: $(kubectl get animuscluster "$AC_NAME" -n "$NAMESPACE" -o json | jq -c '.status.conditions[] | select(.type=="UpgradeBlocked")')"
        fi
        if [ "$UPGRADE_PHASE" = "Complete" ]; then break; fi
        if [ $(($(date +%s) - UPGRADE_T0)) -ge "$E2E_UPGRADE_ROLL_TIMEOUT" ]; then
            fail "the roll did not reach status.upgrade.phase=Complete within ${E2E_UPGRADE_ROLL_TIMEOUT}s (phase=${UPGRADE_PHASE:-<none>}, partition=${PART:-<none>})"
        fi
        sleep 2
    done
    # Let the watch deliver its last events, then stop it and take the
    # authoritative partition history (an absent field reads as 0).
    sleep 2
    kill "$PART_WATCH_PID" >/dev/null 2>&1 || true
    wait "$PART_WATCH_PID" 2>/dev/null || true
    PART_WATCH_PID=""
    SEEN_PARTITIONS=""
    while read -r p; do
        p="${p:-0}"
        grep -qw -- "$p" <<<"$SEEN_PARTITIONS" || SEEN_PARTITIONS="${SEEN_PARTITIONS} ${p}"
    done <"$PART_WATCH_FILE"
    if grep -qw -- "$UPGRADE_NODES" <<<"$SEEN_PARTITIONS"; then SAW_PARTITION_CLOSED="true"; fi
    log "roll complete in $(($(date +%s) - UPGRADE_T0))s; partitions seen:${SEEN_PARTITIONS}; min ready ${MIN_READY}/${UPGRADE_NODES}"
    [ "$SAW_IN_PROGRESS" = "true" ] || fail "status.upgrade.phase was never InProgress during the roll"
    [ "$SAW_PARTITION_CLOSED" = "true" ] ||
        fail "the StatefulSet partition was never held at ${UPGRADE_NODES} (the roll was not gated); saw:${SEEN_PARTITIONS}"
    grep -qw -- 0 <<<"$SEEN_PARTITIONS" || fail "the partition never reached 0; saw:${SEEN_PARTITIONS}"
    [ "$MIN_READY" -ge $((UPGRADE_NODES - 1)) ] ||
        fail "the roll took more than one pod out of service at once (min ready ${MIN_READY}/${UPGRADE_NODES})"

    phase "upgrade: every pod runs the current image, the cluster version is finalized"
    PODS_IMAGES="$(pod_images)"
    if grep -qvxF "$ANIMUSD_IMAGE" <<<"$PODS_IMAGES"; then
        fail "after the roll not every pod is on ${ANIMUSD_IMAGE}: ${PODS_IMAGES}"
    fi
    kubectl get animuscluster "$AC_NAME" -n "$NAMESPACE" -o json |
        jq -e '.status.conditions[] | select(.type=="RollComplete" and .status=="True")' >/dev/null ||
        fail "the RollComplete condition is not True after the roll"
    resolve_and_forward_dynamo_pod 1
    wait_for "the serving pod's admin is healthy" 120 3 -- admin_health_ready
    CV="$(curl -sS -m 5 "${ADMIN_SCHEME}://${ADMIN_HOST}:${ADMIN_LOCAL_PORT}/admin/cluster-version")"
    log "GET /admin/cluster-version: ${CV}"
    jq -e '.era_active == true and (.active == .own_range.max)' <<<"$CV" >/dev/null ||
        fail "spec.upgrade.finalize: Auto did not finalize the cluster version: ${CV}"

    phase "upgrade: stop the client and check the acknowledged writes"
    kubectl exec "$UPGRADE_CLIENT_POD" -n "$NAMESPACE" -- touch /tmp/stop
    upgrade_client_done() {
        kubectl logs "$UPGRADE_CLIENT_POD" -n "$NAMESPACE" 2>/dev/null | grep -q '^VERIFY_DONE '
    }
    wait_for "the client's read-back of every acknowledged write" 900 5 -- upgrade_client_done ||
        fail "the write client never finished its read-back: $(kubectl logs "$UPGRADE_CLIENT_POD" -n "$NAMESPACE" 2>&1 | tail -n 20)"
    kubectl logs "$UPGRADE_CLIENT_POD" -n "$NAMESPACE" >"${WORKDIR}/upgrade-client.log" 2>&1 || true
    SUMMARY="$(grep '^VERIFY_DONE ' "${WORKDIR}/upgrade-client.log" | tail -n1)"
    log "write client: ${SUMMARY}"
    grep -q ' lost=0 ' <<<"${SUMMARY} " ||
        fail "acknowledged writes were lost across the roll: ${SUMMARY}; $(grep '^LOST ' "${WORKDIR}/upgrade-client.log" | head -n 10)"
    grep -q ' stalls=0 ' <<<"${SUMMARY} " ||
        fail "writes stalled past the 60s client retry budget during the roll: ${SUMMARY}"
    ACKED="$(sed -n 's/.*acked=\([0-9]*\).*/\1/p' <<<"$SUMMARY")"
    [ "${ACKED:-0}" -ge 20 ] || fail "too few acknowledged writes to mean anything: ${SUMMARY}"
    kubectl delete pod "$UPGRADE_CLIENT_POD" -n "$NAMESPACE" --ignore-not-found >/dev/null
fi

if [ "$E2E_KEEP_CLUSTER" = "1" ]; then
    phase "delete AnimusCluster and verify GC (skipped: E2E_KEEP_CLUSTER=1)"
    log "leaving AnimusCluster ${AC_NAME} running in namespace ${NAMESPACE}"
else
    phase "delete AnimusCluster and verify GC"
    kubectl delete animuscluster "$AC_NAME" -n "$NAMESPACE"
    wait_for "statefulset garbage-collected" 120 3 -- sts_gone
fi

phase "done"
log "all phases passed"
