#!/usr/bin/env bash
# Operator-on-kind soak (production-readiness A-1, docs/soak.md): creates a
# `kind` cluster, installs the animus-operator, applies an AnimusCluster, then
# runs the soak driver (`crates/animusd/tests/soak.rs`) with
# ANIMUS_SOAK_BACKEND=kind against it: a continuous recorded DynamoDB workload
# through per-pod port-forwards, pod-delete and rolling-restart faults, per-pod
# resource sampling, and the animus-test oracles + trend detector per epoch.
#
# The exit-criterion run (7 days, a dedicated machine):
#
#   ANIMUS_SOAK_DURATION=7d SOAK_OUT=/data/soak-out scripts/soak-kind.sh
#
# (run it under tmux/nohup; see docs/soak.md for prerequisites and what to send
# back). UNVERIFIED: `kind` cannot run in the sandbox this was written in; the
# first real run is the proof, and a setup failure here is a bug in this script.
#
# Needs: docker (running), kind, kubectl, helm (SOAK_OPERATOR=helm, the
# default), a Rust toolchain. Everything is a knob:
#
#   ANIMUS_SOAK_DURATION  total length (default 45m; 7d for the exit run)
#   ANIMUS_SOAK_SEED      default random; printed. The output dir is soak-<seed>
#   ANIMUS_SOAK_RESTART_EVERY  force-delete one pod every N epochs (default 4; 0 off)
#   ANIMUS_SOAK_ROLL_EVERY     rolling restart of every pod every N epochs (default 12; 0 off)
#   ANIMUS_SOAK_EPOCH_SECS / _SAMPLE_SECS / _WARMUP / _PACE_MS / _TABLETS: as docs/soak.md
#   SOAK_OUT              result dir parent (default ./soak-kind-out)
#   SOAK_NODES            AnimusCluster nodes (default 3; also the driver's node count)
#   SOAK_STORAGE_SIZE     PVC size per pod (default 10Gi)
#   SOAK_CLUSTER_NAME     kind cluster name (default animus-soak)
#   SOAK_OPERATOR         helm (default: in-cluster Deployment from deploy/helm)
#                         or local (the e2e-kind.sh shape: a host process)
#   ANIMUSD_IMAGE / OPERATOR_IMAGE   image tags (default animusd:soak, animus-operator:soak);
#                         built from the Dockerfile when absent locally (slow, 10+ min)
#   KIND_NODE_IMAGE       kind node image (default: kind's own pin)
#   SOAK_KEEP_CLUSTER     0 | 1 | failure (default failure: keep the cluster for
#                         inspection when the run failed)
#   SOAK_MIN_FREE_GB      refuse to start with less free disk under $SOAK_OUT and
#                         docker's root (default 20; give a 7 day run 100+)
#   SOAK_RELEASE          1 builds the driver with --release
set -euo pipefail

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
CLUSTER_NAME="${SOAK_CLUSTER_NAME:-animus-soak}"
NAMESPACE="animus-soak"
AC_NAME="soak"
NODES="${SOAK_NODES:-3}"
ANIMUSD_IMAGE="${ANIMUSD_IMAGE:-animusd:soak}"
OPERATOR_IMAGE="${OPERATOR_IMAGE:-animus-operator:soak}"
SOAK_OPERATOR="${SOAK_OPERATOR:-helm}"
SOAK_KEEP_CLUSTER="${SOAK_KEEP_CLUSTER:-failure}"
SOAK_STORAGE_SIZE="${SOAK_STORAGE_SIZE:-10Gi}"
SOAK_MIN_FREE_GB="${SOAK_MIN_FREE_GB:-20}"
KIND_NODE_IMAGE="${KIND_NODE_IMAGE:-}"
SOAK_OUT="${SOAK_OUT:-$PWD/soak-kind-out}"
export ANIMUS_SOAK_DURATION="${ANIMUS_SOAK_DURATION:-45m}"
export ANIMUS_SOAK_RESTART_EVERY="${ANIMUS_SOAK_RESTART_EVERY:-4}"
export ANIMUS_SOAK_ROLL_EVERY="${ANIMUS_SOAK_ROLL_EVERY:-12}"
if [ -z "${ANIMUS_SOAK_SEED:-}" ]; then
    ANIMUS_SOAK_SEED="$(( (RANDOM << 30) ^ (RANDOM << 15) ^ RANDOM ))"
fi
export ANIMUS_SOAK_SEED

WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/animus-soak-kind.XXXXXX")"
export KUBECONFIG="${WORKDIR}/kubeconfig"
OPERATOR_PID=""
KIND_UP="false"
RESULT_DIR="${SOAK_OUT}/soak-${ANIMUS_SOAK_SEED}"

log() { printf '[soak-kind %s] %s\n' "$(date -u '+%H:%M:%S')" "$1" >&2; }
fail() { log "FATAL: $1"; exit 1; }

# Best-effort evidence that only the cluster has: the operator's log and the
# cluster's shape. The Rust driver writes pod logs/events itself on a failure.
collect() {
    mkdir -p "$RESULT_DIR"
    {
        kubectl get pods -A -o wide
        kubectl -n "$NAMESPACE" get animuscluster "$AC_NAME" -o yaml
        kubectl -n "$NAMESPACE" get events --sort-by=.lastTimestamp
    } >"${RESULT_DIR}/cluster-final.txt" 2>&1 || true
    if [ "$SOAK_OPERATOR" = "helm" ]; then
        kubectl -n animus-operator logs deploy/animus-operator --tail=-1 \
            >"${RESULT_DIR}/operator.log" 2>&1 || true
        kubectl -n animus-operator logs deploy/animus-operator --previous --tail=-1 \
            >"${RESULT_DIR}/operator.previous.log" 2>&1 || true
    elif [ -f "${WORKDIR}/operator.log" ]; then
        cp "${WORKDIR}/operator.log" "${RESULT_DIR}/operator.log" || true
    fi
}

cleanup() {
    local status=$?
    if [ -n "$OPERATOR_PID" ]; then
        kill "$OPERATOR_PID" >/dev/null 2>&1 || true
        wait "$OPERATOR_PID" 2>/dev/null || true
    fi
    if [ "$KIND_UP" = "true" ]; then
        collect
        if [ "$SOAK_KEEP_CLUSTER" = "1" ] || { [ "$SOAK_KEEP_CLUSTER" = "failure" ] && [ "$status" -ne 0 ]; }; then
            log "keeping kind cluster ${CLUSTER_NAME}:"
            log "  export KUBECONFIG=${KUBECONFIG}   (namespace ${NAMESPACE})"
            log "  delete it: kind delete cluster --name ${CLUSTER_NAME}"
        else
            log "deleting kind cluster ${CLUSTER_NAME}"
            kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
        fi
    fi
    log "results: ${RESULT_DIR}  (workdir: ${WORKDIR})"
    if [ "$status" -eq 0 ]; then log "soak PASSED"; else log "soak FAILED (exit ${status})"; fi
    exit "$status"
}
trap cleanup EXIT

wait_for() { # description timeout_secs interval -- cmd...
    local what="$1" timeout="$2" every="$3"
    shift 4
    local t0="$SECONDS"
    until "$@" >/dev/null 2>&1; do
        [ $((SECONDS - t0)) -lt "$timeout" ] || fail "timed out after ${timeout}s waiting for ${what}"
        sleep "$every"
    done
}

sts_ready_equals() {
    [ "$(kubectl -n "$NAMESPACE" get sts "$AC_NAME" -o jsonpath='{.status.readyReplicas}' 2>/dev/null)" = "$1" ]
}

free_gb() { df -Pk "$1" | awk 'NR==2 {printf "%d", $4 / 1048576}'; }

# ---- preflight ----------------------------------------------------------
for tool in docker kind kubectl cargo; do
    command -v "$tool" >/dev/null 2>&1 || fail "missing required tool: ${tool}"
done
if [ "$SOAK_OPERATOR" = "helm" ]; then
    command -v helm >/dev/null 2>&1 || fail "missing required tool: helm (or SOAK_OPERATOR=local)"
elif [ "$SOAK_OPERATOR" != "local" ]; then
    fail "SOAK_OPERATOR must be helm or local, got ${SOAK_OPERATOR}"
fi
docker info >/dev/null 2>&1 || fail "the docker daemon is not reachable"
[ "$NODES" -ge 3 ] || fail "SOAK_NODES must be at least 3"
mkdir -p "$SOAK_OUT"
for d in "$SOAK_OUT" "$(docker info -f '{{.DockerRootDir}}' 2>/dev/null || echo /)"; do
    [ -d "$d" ] || continue
    free="$(free_gb "$d")"
    [ "$free" -ge "$SOAK_MIN_FREE_GB" ] ||
        fail "only ${free} GB free under ${d}, need SOAK_MIN_FREE_GB=${SOAK_MIN_FREE_GB} (a 7 day run: 100+)"
done
log "duration=${ANIMUS_SOAK_DURATION} seed=${ANIMUS_SOAK_SEED} nodes=${NODES} operator=${SOAK_OPERATOR} out=${RESULT_DIR}"

# ---- build the driver and the images before any cluster exists ---------
CARGO_FLAGS=(--features soak --test soak --locked)
[ "${SOAK_RELEASE:-0}" = "1" ] && CARGO_FLAGS+=(--release)
log "building the soak driver"
(cd "$REPO_ROOT" && cargo test -p animusd "${CARGO_FLAGS[@]}" --no-run)

if ! docker image inspect "$ANIMUSD_IMAGE" >/dev/null 2>&1; then
    log "building ${ANIMUSD_IMAGE} (slow: a release build of the whole workspace)"
    docker build -t "$ANIMUSD_IMAGE" "$REPO_ROOT"
fi
if [ "$SOAK_OPERATOR" = "helm" ] && ! docker image inspect "$OPERATOR_IMAGE" >/dev/null 2>&1; then
    log "building ${OPERATOR_IMAGE}"
    docker build --target runtime-operator -t "$OPERATOR_IMAGE" "$REPO_ROOT"
fi
if [ "$SOAK_OPERATOR" = "local" ]; then
    (cd "$REPO_ROOT" && cargo build -p animus-operator --bin animus-operator)
    OPERATOR_BIN="${CARGO_TARGET_DIR:-$REPO_ROOT/target}/debug/animus-operator"
    [ -x "$OPERATOR_BIN" ] || fail "no operator binary at ${OPERATOR_BIN}"
fi

# ---- the cluster --------------------------------------------------------
if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
    log "deleting a stale kind cluster named ${CLUSTER_NAME}"
    kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
fi
KIND_ARGS=(--name "$CLUSTER_NAME" --kubeconfig "$KUBECONFIG" --wait 180s)
[ -n "$KIND_NODE_IMAGE" ] && KIND_ARGS+=(--image "$KIND_NODE_IMAGE")
kind create cluster "${KIND_ARGS[@]}"
KIND_UP="true"
kubectl cluster-info >/dev/null
# The operator copies each pod's node topology labels onto the pod; the node
# must carry some (same as scripts/e2e-kind.sh).
kubectl label node --all --overwrite \
    topology.kubernetes.io/region=soak-region topology.kubernetes.io/zone=soak-zone-a
kind load docker-image "$ANIMUSD_IMAGE" --name "$CLUSTER_NAME"
[ "$SOAK_OPERATOR" = "helm" ] && kind load docker-image "$OPERATOR_IMAGE" --name "$CLUSTER_NAME"

kubectl create namespace "$NAMESPACE" --dry-run=client -o yaml | kubectl apply -f -
if [ "$SOAK_OPERATOR" = "helm" ]; then
    log "installing the operator chart (in-cluster Deployment)"
    helm upgrade --install animus-operator "${REPO_ROOT}/deploy/helm/animus-operator" \
        -n animus-operator --create-namespace \
        --set "image.repository=${OPERATOR_IMAGE%:*}" --set "image.tag=${OPERATOR_IMAGE##*:}" \
        --set image.pullPolicy=IfNotPresent --wait --timeout 300s
else
    kubectl apply -f "${REPO_ROOT}/deploy/operator/crd.yaml"
    (
        export RUST_LOG=info
        exec "$OPERATOR_BIN" run
    ) >"${WORKDIR}/operator.log" 2>&1 &
    OPERATOR_PID=$!
fi

log "applying the AnimusCluster (${NODES} nodes, ${SOAK_STORAGE_SIZE} per pod)"
kubectl apply -f - <<YAML
apiVersion: animusdb.io/v1alpha1
kind: AnimusCluster
metadata:
  name: ${AC_NAME}
  namespace: ${NAMESPACE}
spec:
  schemaVersion: 1
  image: ${ANIMUSD_IMAGE}
  nodes: ${NODES}
  controlNodes: 3
  storage:
    size: ${SOAK_STORAGE_SIZE}
YAML
wait_for "statefulset readyReplicas==${NODES}" 600 5 -- sts_ready_equals "$NODES"

# ---- the soak -----------------------------------------------------------
export ANIMUS_SOAK_BACKEND=kind
export ANIMUS_SOAK_NAMESPACE="$NAMESPACE"
export ANIMUS_SOAK_CLUSTER="$AC_NAME"
export ANIMUS_SOAK_NODES="$NODES"
export ANIMUS_SOAK_OUT="$SOAK_OUT"
mkdir -p "$RESULT_DIR"
log "running the soak (log: ${RESULT_DIR}/soak-run.log)"
set +e
(cd "$REPO_ROOT" && cargo test -p animusd "${CARGO_FLAGS[@]}" -- --nocapture --exact soak_run) 2>&1 |
    tee "${RESULT_DIR}/soak-run.log"
status="${PIPESTATUS[0]}"
set -e
if [ -f "${RESULT_DIR}/trend-summary.txt" ]; then
    log "trend summary:"
    cat "${RESULT_DIR}/trend-summary.txt" >&2
fi
exit "$status"
