#!/usr/bin/env bash
# Operational drills on a real `kind` cluster (docs/production-readiness.md
# criteria E-9, E-3, E-2). Automates the scriptable items of
# docs/runbook/game-day.md, the backup/restore/PITR drill of
# docs/runbook/backup-restore-pitr.md (against an in-cluster S3 endpoint) and
# the control-plane quorum-loss drill of docs/runbook/control-plane-quorum-loss.md
# (including `animusd recover-control`), and asserts each runbook's expected
# result. Run nightly / on demand by .github/workflows/drills-kind.yml.
#
# STATUS: written in a sandbox that cannot run `kind`; `bash -n` and shellcheck
# only. Nothing here has run yet. The first scheduled run is the first
# execution: treat a failure as "the drill found a deviation", record it in
# docs/runbook/game-day.md's execution record, and file an issue.
#
# What it does differently from scripts/e2e-kind.sh (same conventions: phases,
# `FAILED (phase ...)`, cleanup trap, E2E_KEEP_CLUSTER):
#   - installs both components with the HELM CHARTS (deploy/helm), and the
#     operator runs IN the cluster (so its RBAC and pod-proxy admin access are
#     exercised), not out-of-cluster;
#   - runs each drill as an independent "leg": a failing leg is recorded and the
#     run continues, then exits non-zero with a result table;
#   - reaches every admin port and the DynamoDB wire through the API server's
#     proxy (`kubectl proxy`), so no port-forward has to follow a deleted pod.
#
# Legs (in order; DRILL_LEGS=a,b selects a subset):
#   cluster A  `drill` (5 nodes, 3 control voters, S3 backup store on RustFS)
#     kill-data-pod             game-day 1
#     kill-control-leader       game-day 2
#     lose-data-volume          game-day 4 (node-replace.md K, data ordinal)
#     lose-control-voter-volume game-day 5 (node-replace.md K, control ordinal)
#     overload                  game-day 10
#     scale-down                game-day 6
#     backup-restore            game-day 11 / E-3: backup, restore, checksum equal
#     pitr                      game-day 11 / E-3: PITR to a timestamp, Latest lag
#     disaster-rebuild          E-3 worst case: destroy the cluster, rebuild on the same bucket
#   cluster B  `ql` (5 nodes, 3 control voters, durable volumes)
#     quorum-loss               game-day 3 (recoverable: voters come back with their data)
#     recover-control           E-2: `animusd recover-control` after a permanent majority loss
#
# Not automated (see docs/runbook/game-day.md "Automation status"): 7 network
# partition, 8 disk full, 9 slow disk, 12 cert rotation, 13 encryption key,
# 14 whole-cluster upgrade (covered by upgrade-kind-nightly), and the alert
# checks of the preflight.
#
# Env:
#   ANIMUSD_IMAGE / OPERATOR_IMAGE  images (default animusd:e2e / animus-operator:e2e), built by the caller
#   KIND_NODE_IMAGE                 `kind create cluster --image`
#   DRILL_LEGS                      comma list of legs (default: all)
#   DRILL_ITEMS                     items loaded into the `orders` table (default 10000)
#   DRILL_REPORT_DIR                where logs and drill-results.{tsv,json} go (default: the workdir)
#   E2E_KEEP_CLUSTER=1              keep the kind cluster on exit
#   RUSTFS_IMAGE, AWSCLI_IMAGE, CLIENT_IMAGE   pinned helper images
set -Eeuo pipefail

ANIMUSD_IMAGE="${ANIMUSD_IMAGE:-animusd:e2e}"
OPERATOR_IMAGE="${OPERATOR_IMAGE:-animus-operator:e2e}"
KIND_NODE_IMAGE="${KIND_NODE_IMAGE:-}"
E2E_KEEP_CLUSTER="${E2E_KEEP_CLUSTER:-0}"
DRILL_ITEMS="${DRILL_ITEMS:-10000}"
RUSTFS_IMAGE="${RUSTFS_IMAGE:-rustfs/rustfs:1.0.0-rc.6}"
AWSCLI_IMAGE="${AWSCLI_IMAGE:-amazon/aws-cli:2.36.44}"
CLIENT_IMAGE="${CLIENT_IMAGE:-curlimages/curl:8.10.1}"
ALL_LEGS="kill-data-pod,kill-control-leader,lose-data-volume,lose-control-voter-volume,overload,scale-down,backup-restore,pitr,disaster-rebuild,quorum-loss,recover-control"
DRILL_LEGS="${DRILL_LEGS:-$ALL_LEGS}"

CLUSTER_NAME="animus-drill"
OPERATOR_NS="animus-operator"
PROXY_PORT="18001"
PROXY="http://127.0.0.1:${PROXY_PORT}"
DYNAMO_PORT="14002"
ADMIN_PORT="14003"
RUSTFS_UID="10001"
S3_ACCESS_KEY="drillaccesskey"
S3_SECRET_KEY="drillsecretkey123"
S3_BUCKET="drill-backups"
S3_CREDS_SECRET="drill-s3-creds"

REPO_ROOT="$(cd "$(dirname "${BASH_SOURCE[0]}")/.." && pwd)"
WORKDIR="$(mktemp -d "${TMPDIR:-/tmp}/animus-drill-kind.XXXXXX")"
REPORT_DIR="${DRILL_REPORT_DIR:-${WORKDIR}/report}"
mkdir -p "$REPORT_DIR"
KIND_KUBECONFIG="${WORKDIR}/kubeconfig"
RESULTS_TSV="${REPORT_DIR}/drill-results.tsv"
: >"$RESULTS_TSV"
PROXY_PID=""
KIND_CLUSTER_UP="false"
PHASE="setup"
CURRENT_LEG="setup"

# The cluster under test; switched by use_cluster_a / use_cluster_b.
NS=""
AC=""
NODES=0
CTRL=3

log() { printf '[drill %s] %s\n' "$(date -u '+%H:%M:%S')" "$1" >&2; }
phase() {
    PHASE="$1"
    log "=== ${CURRENT_LEG}: ${1} ==="
}

dump_diagnostics() {
    local out="${REPORT_DIR}/diag-${CURRENT_LEG}.txt"
    {
        echo "--- diagnostics (leg ${CURRENT_LEG}, phase ${PHASE}) ---"
        kubectl get nodes,pods,pvc,statefulset,animuscluster -A -o wide 2>&1 | tail -n 120 || true
        if [ -n "$NS" ]; then
            kubectl describe pods -n "$NS" 2>&1 | tail -n 400 || true
            local p
            for p in $(kubectl get pods -n "$NS" -o name 2>/dev/null | sed 's|pod/||'); do
                echo "--- logs ${p} (tail 120) ---"
                kubectl logs -n "$NS" "$p" --tail=120 2>&1 || true
            done
            kubectl get animuscluster -n "$NS" -o json 2>&1 | jq -c '.items[].status' 2>/dev/null || true
        fi
        echo "--- operator log (tail 200) ---"
        kubectl logs -n "$OPERATOR_NS" deploy/animus-operator --tail=200 2>&1 || true
        echo "--- end diagnostics ---"
    } >"$out" 2>&1 || true
    tail -n 150 "$out" >&2 || true
}

fail() {
    log "FAILED (phase '${PHASE}', leg '${CURRENT_LEG}'): $1"
    if [ "${GITHUB_ACTIONS:-}" = "true" ]; then
        local msg="${1//'%'/'%25'}"
        msg="${msg//$'\n'/'%0A'}"
        echo "::error title=drill-kind ${CURRENT_LEG} failed (phase ${PHASE//[:,]/ })::${msg}"
    fi
    printf '%s\n' "$1" >"${WORKDIR}/leg-fail-note"
    dump_diagnostics
    exit 1
}

# A leg's own failing command (the ERR trap is inherited by the leg subshell
# because of `set -E`) — same role as e2e-kind.sh's on_err.
on_err() {
    log "FAILED at line ${1} during phase '${PHASE}' of leg '${CURRENT_LEG}'"
    printf 'command failed at line %s (phase %s)\n' "$1" "$PHASE" >"${WORKDIR}/leg-fail-note"
    dump_diagnostics
}
trap 'on_err $LINENO' ERR

save_all_logs() {
    [ "$KIND_CLUSTER_UP" = "true" ] || return 0
    local ns p
    mkdir -p "${REPORT_DIR}/pod-logs"
    for ns in animus-drill animus-ql "$OPERATOR_NS"; do
        for p in $(kubectl get pods -n "$ns" -o name 2>/dev/null | sed 's|pod/||'); do
            kubectl logs -n "$ns" "$p" >"${REPORT_DIR}/pod-logs/${ns}-${p}.log" 2>&1 || true
            kubectl logs -n "$ns" "$p" --previous >"${REPORT_DIR}/pod-logs/${ns}-${p}.previous.log" 2>/dev/null || true
        done
    done
}

cleanup() {
    local status=$?
    set +e
    trap - ERR
    if [ -n "$PROXY_PID" ]; then
        kill "$PROXY_PID" >/dev/null 2>&1
        wait "$PROXY_PID" 2>/dev/null
    fi
    save_all_logs
    if [ "$KIND_CLUSTER_UP" = "true" ] && [ "$E2E_KEEP_CLUSTER" = "1" ]; then
        log "E2E_KEEP_CLUSTER=1: keeping kind cluster ${CLUSTER_NAME}"
        log "  use it:    export KUBECONFIG=${KIND_KUBECONFIG}   (context: kind-${CLUSTER_NAME})"
        log "  delete it: kind delete cluster --name ${CLUSTER_NAME}"
    elif [ "$KIND_CLUSTER_UP" = "true" ]; then
        log "deleting kind cluster ${CLUSTER_NAME}"
        KUBECONFIG="$KIND_KUBECONFIG" kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1
    fi
    log "workdir: ${WORKDIR}; report dir: ${REPORT_DIR}"
    if [ "$status" -eq 0 ]; then log "drills PASSED"; else log "drills FAILED (exit ${status})"; fi
    exit "$status"
}
trap cleanup EXIT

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

# ---- cluster selection and kubectl/admin/wire helpers --------------------

use_cluster_a() {
    NS="animus-drill"
    AC="drill"
    NODES=5
    CTRL=3
}
use_cluster_b() {
    NS="animus-ql"
    AC="ql"
    NODES=5
    CTRL=3
}

pod_url() { printf '%s/api/v1/namespaces/%s/pods/%s:%s/proxy' "$PROXY" "$NS" "$1" "$ADMIN_PORT"; }
# a_get POD PATH -> body (empty on any failure)
a_get() { curl -sS -m 10 "$(pod_url "$1")$2" 2>/dev/null || true; }
# a_code POD PATH -> HTTP status ("000" when unreachable)
a_code() { curl -sS -m 10 -o /dev/null -w '%{http_code}' "$(pod_url "$1")$2" 2>/dev/null || true; }
# a_post POD PATH JSON -> "body\nstatus"
a_post() {
    curl -sS -m 30 -w '\n%{http_code}' -X POST -H 'Content-Type: application/json' \
        -d "$3" "$(pod_url "$1")$2" 2>/dev/null || true
}
last_line() { tail -n1 <<<"$1"; }
all_but_last() { sed '$d' <<<"$1"; }

# dyn OP BODY -> "body\nstatus" (status 000 when the call itself failed)
dyn() {
    curl -sS -m "${DYN_TIMEOUT:-60}" -w '\n%{http_code}' -X POST \
        "${PROXY}/api/v1/namespaces/${NS}/services/${AC}-dynamo:${DYNAMO_PORT}/proxy/" \
        -H "X-Amz-Target: DynamoDB_20120810.$1" \
        -H 'Content-Type: application/x-amz-json-1.0' -d "$2" 2>/dev/null || true
}
# dyn_ok OP BODY [RETRY_SECS] -> response body on 200; retries 000/5xx (a
# failover or a control-plane commit wait is an eventual property).
dyn_ok() {
    local op="$1" body="$2" budget="${3:-120}" waited=0 r s
    while true; do
        r="$(dyn "$op" "$body")"
        s="$(last_line "$r")"
        if [ "$s" = "200" ]; then
            all_but_last "$r"
            return 0
        fi
        if { [ "$s" = "000" ] || [ "${s:0:1}" = "5" ]; } && [ "$waited" -lt "$budget" ]; then
            sleep 3
            waited=$((waited + 3))
            continue
        fi
        printf '%s %s: status=%s body=%s\n' "$op" "$body" "$s" "$(all_but_last "$r" | head -c 600)" >&2
        return 1
    done
}

pod_ready() {
    [ "$(kubectl get pod "$1" -n "$NS" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}' 2>/dev/null || true)" = "True" ]
}
pod_uid() { kubectl get pod "$1" -n "$NS" -o jsonpath='{.metadata.uid}' 2>/dev/null || true; }
pod_gone() { ! kubectl get pod "$1" -n "$NS" >/dev/null 2>&1; }
sts_ready_is() {
    [ "$(kubectl get statefulset "$AC" -n "$NS" -o jsonpath='{.status.readyReplicas}' 2>/dev/null || true)" = "$1" ]
}
# The pod is Ready under a NEW uid (it was deleted and recreated).
pod_ready_new_uid() { [ "$(pod_uid "$1")" != "$2" ] && [ -n "$(pod_uid "$1")" ] && pod_ready "$1"; }

proxy_up() { curl -sS -m 3 -o /dev/null "${PROXY}/version" 2>/dev/null; }

control_leader() {
    local i pod
    for i in $(seq 0 $((CTRL - 1))); do
        pod="${AC}-${i}"
        if [ "$(a_get "$pod" /admin/raft | jq -r '.is_leader // false' 2>/dev/null || true)" = "true" ]; then
            echo "$pod"
            return 0
        fi
    done
    return 1
}
has_control_leader() { control_leader >/dev/null; }
voters_count() {
    local i out
    for i in $(seq 0 $((NODES - 1))); do
        out="$(a_get "${AC}-${i}" /admin/control/members | jq -r '(.voters // []) | length' 2>/dev/null || true)"
        if [ -n "$out" ]; then
            echo "$out"
            return 0
        fi
    done
    return 1
}
voters_equal() { [ "$(voters_count || true)" = "$1" ]; }
all_pods_healthy() {
    local i
    for i in $(seq 0 $((NODES - 1))); do
        [ "$(a_code "${AC}-${i}" /admin/health)" = "200" ] || return 1
    done
}
all_pods_ready() {
    local i
    for i in $(seq 0 $((NODES - 1))); do
        pod_ready "${AC}-${i}" || return 1
    done
}
# Every registered member Active (read through any pod).
all_members_active() {
    local i body
    for i in $(seq 0 $((NODES - 1))); do
        body="$(a_get "${AC}-${i}" /admin/capacity)"
        if [ -n "$body" ]; then
            jq -e '(.nodes | length) > 0 and all(.nodes[]; .status == "Active")' <<<"$body" >/dev/null 2>&1
            return
        fi
    done
    return 1
}
member_is_active() { [ "$(member_status "$1")" = "Active" ]; }
sts_absent() { [ -z "$(kubectl get statefulset "$AC" -n "$NS" -o name 2>/dev/null || true)" ]; }
operator_pods_gone() { [ -z "$(kubectl -n "$OPERATOR_NS" get pods -o name 2>/dev/null || true)" ]; }
pause_condition_set() {
    kubectl get animuscluster "$AC" -n "$NS" -o json | jq -e '.status.conditions[]? | select(.type=="ControlVoterReconcilePaused")' >/dev/null 2>&1
}
member_status() {
    local i body
    for i in $(seq 0 $((NODES - 1))); do
        body="$(a_get "${AC}-${i}" /admin/capacity)"
        if [ -n "$body" ]; then
            jq -r --arg n "$1" '[.nodes[] | select((.node|tostring) == $n) | .status] | first // "absent"' <<<"$body" 2>/dev/null
            return 0
        fi
    done
    echo "unreachable"
}

# ---- table helpers --------------------------------------------------------

wait_table_active() {
    local t="$1" budget="${2:-300}" waited=0 r
    while [ "$waited" -le "$budget" ]; do
        r="$(dyn DescribeTable "$(jq -nc --arg t "$t" '{TableName:$t}')")"
        if [ "$(last_line "$r")" = "200" ] &&
            [ "$(all_but_last "$r" | jq -r '.Table.TableStatus // empty')" = "ACTIVE" ]; then
            return 0
        fi
        sleep 3
        waited=$((waited + 3))
    done
    return 1
}

create_table() { # create_table NAME [with-gsi]
    local t="$1" body
    if [ "${2:-}" = "gsi" ]; then
        body="$(jq -nc --arg t "$t" '{TableName:$t,BillingMode:"PAY_PER_REQUEST",
            AttributeDefinitions:[{AttributeName:"id",AttributeType:"S"},{AttributeName:"g",AttributeType:"S"}],
            KeySchema:[{AttributeName:"id",KeyType:"HASH"}],
            GlobalSecondaryIndexes:[{IndexName:"g-index",KeySchema:[{AttributeName:"g",KeyType:"HASH"}],Projection:{ProjectionType:"ALL"}}]}')"
    else
        body="$(jq -nc --arg t "$t" '{TableName:$t,BillingMode:"PAY_PER_REQUEST",
            AttributeDefinitions:[{AttributeName:"id",AttributeType:"S"}],
            KeySchema:[{AttributeName:"id",KeyType:"HASH"}]}')"
    fi
    local r s
    r="$(dyn_ok CreateTable "$body" 120 2>&1)" || {
        # An earlier attempt may have committed although its own wait timed out.
        grep -q 'ResourceInUseException' <<<"$r" && return 0
        echo "$r" >&2
        return 1
    }
    wait_table_active "$t" 300
}

# load_items TABLE FROM TO -> put ids k-FROM..k-(TO-1) with v and a 10-way g.
load_items() {
    local t="$1" s="$2" end="$3" e body r
    while [ "$s" -lt "$end" ]; do
        e=$((s + 25))
        [ "$e" -le "$end" ] || e="$end"
        body="$(jq -nc --arg t "$t" --argjson s "$s" --argjson e "$e" \
            '{RequestItems:{($t):[range($s;$e) | {PutRequest:{Item:{id:{S:("k-"+tostring)},v:{S:("val-"+tostring)},g:{S:("g"+((.%10)|tostring))}}}}]}}')"
        r="$(dyn_ok BatchWriteItem "$body" 120)" || return 1
        if [ "$(jq -r '(.UnprocessedItems // {}) | length' <<<"$r")" != "0" ]; then
            sleep 1
            r="$(dyn_ok BatchWriteItem "$body" 120)" || return 1
        fi
        s="$e"
    done
}

# table_checksum TABLE -> "<sha256> <count>" of every (id, v, g) via a consistent Scan.
table_checksum() {
    local t="$1" start="" body resp out="${WORKDIR}/scan-${1}.tsv"
    : >"$out"
    while true; do
        body="$(jq -nc --arg t "$t" --argjson k "${start:-null}" \
            '{TableName:$t,ConsistentRead:true} + (if $k == null then {} else {ExclusiveStartKey:$k} end)')"
        resp="$(dyn_ok Scan "$body" 120)" || return 1
        jq -r '.Items[] | [.id.S, (.v.S // ""), (.g.S // "")] | @tsv' <<<"$resp" >>"$out"
        start="$(jq -c '.LastEvaluatedKey // empty' <<<"$resp")"
        [ -n "$start" ] || break
    done
    printf '%s %s\n' "$(LC_ALL=C sort "$out" | sha256sum | cut -d' ' -f1)" "$(wc -l <"$out" | tr -d ' ')"
}

# gsi_total TABLE -> sum of the item counts of g-index over g0..g9.
gsi_total() {
    local t="$1" g total=0 r c
    for g in 0 1 2 3 4 5 6 7 8 9; do
        r="$(dyn_ok Query "$(jq -nc --arg t "$t" --arg g "g${g}" \
            '{TableName:$t,IndexName:"g-index",KeyConditionExpression:"g = :g",ExpressionAttributeValues:{":g":{S:$g}},Select:"COUNT"}')" 120)" || return 1
        c="$(jq -r '.Count' <<<"$r")"
        total=$((total + c))
    done
    echo "$total"
}

# ---- the write/read oracle (an in-cluster client with retries) -------------
# Every acknowledged write must be readable afterwards (game-day preflight).
oracle_script() {
    cat <<'CLIENT'
URL="$1"; TABLE="$2"; PFX="$3"
acked=0; stalls=0; maxwait=0; i=0
: >/tmp/acked
call() {
    curl -s -m 5 -o /tmp/resp -w '%{http_code}' -X POST "$URL" \
        -H "X-Amz-Target: $1" -H "Content-Type: application/x-amz-json-1.0" -d "$2" 2>/dev/null
}
while [ ! -f /tmp/stop ]; do
    i=$((i + 1)); k="$PFX-$i"; t=0; ok=0
    while [ "$t" -lt 60 ]; do
        code="$(call DynamoDB_20120810.PutItem "{\"TableName\":\"$TABLE\",\"Item\":{\"id\":{\"S\":\"$k\"},\"note\":{\"S\":\"oracle\"}}}")"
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
        code="$(call DynamoDB_20120810.GetItem "{\"TableName\":\"$TABLE\",\"Key\":{\"id\":{\"S\":\"$k\"}},\"ConsistentRead\":true}")"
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
}

ORACLE_POD=""
oracle_start() { # oracle_start TAG
    ORACLE_POD="oracle-$1"
    kubectl delete pod "$ORACLE_POD" -n "$NS" --ignore-not-found >/dev/null
    kubectl run "$ORACLE_POD" -n "$NS" --image="$CLIENT_IMAGE" --restart=Never --command -- \
        sh -c "$(oracle_script)" sh "http://${AC}-dynamo.${NS}.svc:${DYNAMO_PORT}/" oracle "$1"
    oracle_warm() { [ "$(kubectl logs "$ORACLE_POD" -n "$NS" 2>/dev/null | grep -c '^ACK ' || true)" -ge 10 ]; }
    wait_for "oracle client acknowledged 10 writes" 300 3 -- oracle_warm ||
        fail "the oracle client never got 10 acknowledged writes"
}
# oracle_finish MAX_STALLS: stop, read back every acknowledged write, assert no loss.
oracle_finish() {
    local max_stalls="$1" summary log_file="${REPORT_DIR}/oracle-${ORACLE_POD}.log"
    kubectl exec "$ORACLE_POD" -n "$NS" -- touch /tmp/stop
    oracle_done() { kubectl logs "$ORACLE_POD" -n "$NS" 2>/dev/null | grep -q '^VERIFY_DONE '; }
    wait_for "oracle read-back of every acknowledged write" 900 5 -- oracle_done ||
        fail "the oracle never finished its read-back: $(kubectl logs "$ORACLE_POD" -n "$NS" 2>&1 | tail -n 10)"
    kubectl logs "$ORACLE_POD" -n "$NS" >"$log_file" 2>&1 || true
    summary="$(grep '^VERIFY_DONE ' "$log_file" | tail -n1)"
    log "oracle: ${summary}"
    grep -q ' lost=0 ' <<<"${summary} " ||
        fail "acknowledged writes were lost: ${summary}; $(grep '^LOST ' "$log_file" | head -n 10 | tr '\n' ' ')"
    local stalls acked
    stalls="$(sed -n 's/.*stalls=\([0-9]*\).*/\1/p' <<<"$summary")"
    acked="$(sed -n 's/.*acked=\([0-9]*\).*/\1/p' <<<"$summary")"
    [ "${acked:-0}" -ge 10 ] || fail "too few acknowledged oracle writes to mean anything: ${summary}"
    [ "${stalls:-0}" -le "$max_stalls" ] ||
        fail "oracle writes stalled past the 60 s client retry budget (${stalls} > ${max_stalls}): ${summary}"
    kubectl delete pod "$ORACLE_POD" -n "$NS" --ignore-not-found >/dev/null
}

# After every drill (game-day.md): the preflight checks again, the oracle
# reports no lost acknowledged write, and the 10k-item table is unchanged.
ORDERS_SUM_FILE="${WORKDIR}/orders.sum"
post_drill_checks() { # post_drill_checks MAX_STALLS
    phase "post-drill: every pod Ready and /admin/health 200, members Active"
    wait_for "all ${NODES} pods Ready" 600 5 -- all_pods_ready || fail "not every pod is Ready again"
    wait_for "every pod /admin/health 200" 300 5 -- all_pods_healthy || fail "a pod's /admin/health is not 200"
    wait_for "every member Active" 300 5 -- all_members_active || fail "a member is not Active: $(a_get "${AC}-0" /admin/capacity)"
    phase "post-drill: the write/read oracle"
    oracle_finish "$1"
    if [ -s "$ORDERS_SUM_FILE" ]; then
        phase "post-drill: the orders table equals its baseline checksum"
        local now
        now="$(table_checksum orders)" || fail "scan of orders failed"
        [ "$now" = "$(cat "$ORDERS_SUM_FILE")" ] || fail "orders changed: baseline $(cat "$ORDERS_SUM_FILE"), now ${now}"
    fi
}

# ---- setup --------------------------------------------------------------------

setup_kind() {
    phase "preflight tools and images"
    local bin
    for bin in docker kind kubectl curl jq helm sha256sum; do
        command -v "$bin" >/dev/null 2>&1 || fail "missing required tool: ${bin}"
    done
    for bin in "$ANIMUSD_IMAGE" "$OPERATOR_IMAGE"; do
        docker image inspect "$bin" >/dev/null 2>&1 || fail "docker image ${bin} not found locally: build it first (see .github/workflows/drills-kind.yml)"
    done
    phase "kind cluster create"
    if kind get clusters 2>/dev/null | grep -qx "$CLUSTER_NAME"; then
        kind delete cluster --name "$CLUSTER_NAME" >/dev/null 2>&1 || true
    fi
    local args=(--name "$CLUSTER_NAME" --kubeconfig "$KIND_KUBECONFIG" --wait 120s)
    [ -z "$KIND_NODE_IMAGE" ] || args+=(--image "$KIND_NODE_IMAGE")
    kind create cluster "${args[@]}"
    KIND_CLUSTER_UP="true"
    export KUBECONFIG="$KIND_KUBECONFIG"
    kubectl cluster-info >/dev/null
    # The operator resolves each pod's node topology labels (see e2e-kind.sh).
    kubectl label node --all --overwrite \
        topology.kubernetes.io/region=drill-region topology.kubernetes.io/zone=drill-zone-a
    phase "load images"
    kind load docker-image "$ANIMUSD_IMAGE" --name "$CLUSTER_NAME"
    kind load docker-image "$OPERATOR_IMAGE" --name "$CLUSTER_NAME"
    phase "install the operator with the Helm chart (deploy/helm/animus-operator)"
    local repo tag
    repo="${OPERATOR_IMAGE%:*}"
    tag="${OPERATOR_IMAGE##*:}"
    helm install animus-operator "${REPO_ROOT}/deploy/helm/animus-operator" -n "$OPERATOR_NS" --create-namespace \
        --set "image.repository=${repo}" --set "image.tag=${tag}" --set image.pullPolicy=Never \
        --wait --timeout 180s
    kubectl -n "$OPERATOR_NS" get deploy -o name | grep -qx 'deployment.apps/animus-operator' ||
        fail "the operator chart's Deployment is not named animus-operator: $(kubectl -n "$OPERATOR_NS" get deploy -o name | tr '\n' ' ')"
    phase "start the API-server proxy"
    kubectl proxy --port="$PROXY_PORT" --address=127.0.0.1 >"${WORKDIR}/proxy.log" 2>&1 &
    PROXY_PID=$!
    wait_for "kubectl proxy listening" 30 1 -- proxy_up || fail "kubectl proxy did not start: $(cat "${WORKDIR}/proxy.log")"
}

deploy_rustfs() {
    phase "deploy RustFS (an S3-compatible endpoint) and create the bucket"
    kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -
    kubectl apply -f - <<EOF
apiVersion: apps/v1
kind: Deployment
metadata:
  name: rustfs
  namespace: ${NS}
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
            - {name: RUSTFS_VOLUMES, value: "/data"}
            - {name: RUSTFS_ADDRESS, value: "0.0.0.0:9000"}
            - {name: RUSTFS_ACCESS_KEY, value: "${S3_ACCESS_KEY}"}
            - {name: RUSTFS_SECRET_KEY, value: "${S3_SECRET_KEY}"}
          ports:
            - containerPort: 9000
          volumeMounts:
            - {name: data, mountPath: /data}
          readinessProbe:
            httpGet: {path: /health, port: 9000}
            periodSeconds: 2
            failureThreshold: 30
      volumes:
        - name: data
          emptyDir: {}
---
apiVersion: v1
kind: Service
metadata:
  name: rustfs
  namespace: ${NS}
spec:
  selector: {app: rustfs}
  ports:
    - port: 9000
      targetPort: 9000
EOF
    kubectl -n "$NS" rollout status deployment/rustfs --timeout=180s
    kubectl run s3-mb --rm -i --restart=Never -n "$NS" --image="$AWSCLI_IMAGE" \
        --env="AWS_ACCESS_KEY_ID=${S3_ACCESS_KEY}" --env="AWS_SECRET_ACCESS_KEY=${S3_SECRET_KEY}" \
        --env="AWS_DEFAULT_REGION=us-east-1" --command -- \
        sh -ec "aws configure set default.s3.addressing_style path && aws --endpoint-url http://rustfs.${NS}.svc:9000 s3 mb s3://${S3_BUCKET}"
    kubectl create secret generic "$S3_CREDS_SECRET" -n "$NS" \
        --from-literal=access_key_id="$S3_ACCESS_KEY" --from-literal=secret_access_key="$S3_SECRET_KEY" \
        --dry-run=client -o yaml | kubectl apply -f -
}

# s3_object_count -> number of objects under the bucket (an aws-cli pod).
s3_object_count() {
    kubectl run "s3-ls-$RANDOM" --rm -i --restart=Never -n "$NS" --image="$AWSCLI_IMAGE" \
        --env="AWS_ACCESS_KEY_ID=${S3_ACCESS_KEY}" --env="AWS_SECRET_ACCESS_KEY=${S3_SECRET_KEY}" \
        --env="AWS_DEFAULT_REGION=us-east-1" --command -- \
        sh -ec "aws configure set default.s3.addressing_style path && aws --endpoint-url http://rustfs.${NS}.svc:9000 s3 ls s3://${S3_BUCKET} --recursive | wc -l" 2>/dev/null |
        tail -n1 | tr -d '[:space:]'
}

# install_cluster RELEASE NAMESPACE [s3]: the animus-cluster chart, 5 nodes, 3 voters.
install_cluster() {
    local release="$1" ns="$2" with_s3="${3:-}" values="${WORKDIR}/values-${1}.yaml"
    {
        echo "spec:"
        echo "  image: ${ANIMUSD_IMAGE}"
        echo "  nodes: 5"
        echo "  controlNodes: 3"
        if [ "$with_s3" = "s3" ]; then
            echo "  s3:"
            echo "    backupStore: \"s3://${S3_BUCKET}?endpoint=http://rustfs.${ns}.svc:9000&insecure_http=true\""
            echo "    credentialsSecretName: ${S3_CREDS_SECRET}"
            echo "    allowInsecureHttp: true"
        fi
    } >"$values"
    helm install "$release" "${REPO_ROOT}/deploy/helm/animus-cluster" -n "$ns" --create-namespace -f "$values"
}

wait_cluster_up() { # wait_cluster_up BUDGET
    wait_for "statefulset ${AC} ${NODES}/${NODES} ready" "$1" 5 -- sts_ready_is "$NODES" || return 1
    wait_for "every pod /admin/health 200" 300 5 -- all_pods_healthy || return 1
    wait_for "a control leader exists" 120 3 -- has_control_leader || return 1
    wait_for "${CTRL} control voters" 120 3 -- voters_equal "$CTRL" || return 1
}

setup_cluster_a() {
    CURRENT_LEG="setup-cluster-a"
    use_cluster_a
    deploy_rustfs
    phase "install cluster A with the animus-cluster Helm chart (S3 backup store)"
    install_cluster "$AC" "$NS" s3
    wait_cluster_up 600 || fail "cluster A did not come up: sts ready $(kubectl get sts "$AC" -n "$NS" -o jsonpath='{.status.readyReplicas}' 2>/dev/null)/${NODES}"
    phase "preflight: members Active, backup store is s3"
    wait_for "every member Active" 300 5 -- all_members_active || fail "a member is not Active: $(a_get "${AC}-0" /admin/capacity)"
    [ "$(a_get "${AC}-0" /admin/backup-store | jq -r '.store.kind // empty')" = "s3" ] ||
        fail "GET /admin/backup-store does not report s3: $(a_get "${AC}-0" /admin/backup-store)"
    phase "preflight: the orders table (GSI, ${DRILL_ITEMS} items, PITR on) and the oracle table"
    create_table orders gsi || fail "CreateTable orders failed"
    create_table oracle || fail "CreateTable oracle failed"
    dyn_ok UpdateContinuousBackups \
        '{"TableName":"orders","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true}}' >/dev/null ||
        fail "enabling PITR on orders failed"
    load_items orders 0 "$DRILL_ITEMS" || fail "loading orders failed"
    local sum
    sum="$(table_checksum orders)" || fail "scan of orders failed"
    printf '%s\n' "$sum" >"$ORDERS_SUM_FILE"
    log "orders baseline (sha256 count): ${sum}"
    [ "${sum##* }" = "$DRILL_ITEMS" ] || fail "orders holds ${sum##* } items, expected ${DRILL_ITEMS}"
    local g
    g="$(gsi_total orders)" || fail "GSI query failed"
    [ "$g" = "$DRILL_ITEMS" ] || fail "g-index holds ${g} items, expected ${DRILL_ITEMS}"
}

# ---- legs: cluster A ------------------------------------------------------------

leg_kill_data_pod() {
    local victim="${AC}-$((NODES - 1))" uid t0
    oracle_start kdp
    uid="$(pod_uid "$victim")"
    phase "kubectl delete pod ${victim}"
    t0="$(date +%s)"
    kubectl delete pod "$victim" -n "$NS" --wait=false
    wait_for "${victim} Ready under a new uid" 300 2 -- pod_ready_new_uid "$victim" "$uid" ||
        fail "${victim} did not come back Ready"
    log "RESULT ${victim} back Ready after $(($(date +%s) - t0))s (same PVC: $(kubectl get pod "$victim" -n "$NS" -o jsonpath='{.spec.volumes[?(@.name=="data")].persistentVolumeClaim.claimName}'))"
    post_drill_checks 0
}

leg_kill_control_leader() {
    local leader term0 uid t0 term1 i
    leader="$(control_leader)" || fail "no control leader before the drill"
    term0="$(a_get "$leader" /admin/raft | jq -r '.term')"
    oracle_start kcl
    uid="$(pod_uid "$leader")"
    phase "kubectl delete pod ${leader} (the control leader, term ${term0})"
    t0="$(date +%s)"
    kubectl delete pod "$leader" -n "$NS" --wait=false
    new_leader_elected() {
        local l
        l="$(control_leader)" || return 1
        [ "$l" != "$leader" ] || [ "$(a_get "$l" /admin/raft | jq -r '.term')" -gt "$term0" ]
    }
    wait_for "a new control leader" 120 2 -- new_leader_elected || fail "no new control leader within 120 s"
    log "RESULT new leader $(control_leader) after $(($(date +%s) - t0))s"
    phase "DDL works after the failover"
    i="ddl-$(date +%s)"
    create_table "$i" || fail "CreateTable after the leader kill failed"
    dyn_ok DeleteTable "$(jq -nc --arg t "$i" '{TableName:$t}')" >/dev/null || fail "DeleteTable after the leader kill failed"
    wait_for "${leader} Ready again" 300 2 -- pod_ready_new_uid "$leader" "$uid" || fail "${leader} did not come back Ready"
    term1="$(a_get "$(control_leader)" /admin/raft | jq -r '.term')"
    log "RESULT term ${term0} -> ${term1}"
    post_drill_checks 0
}

# node-replace.md section K, data ordinal: drain, poll, remove, delete PVC and pod.
leg_lose_data_volume() {
    local ord=$((NODES - 1)) victim leader r
    victim="${AC}-${ord}"
    oracle_start ldv
    leader="$(control_leader)" || fail "no control leader"
    phase "drain ${victim} on the control leader ${leader}"
    r="$(a_post "$leader" /admin/drain "$(jq -nc --arg n "$victim" '{node:$n}')")"
    [ "$(last_line "$r")" = "200" ] || fail "POST /admin/drain: $(last_line "$r") $(all_but_last "$r")"
    drained() {
        local b
        b="$(a_get "$leader" "/admin/member/drain-status?node=${victim}")"
        [ "$(jq -r '.tablets_remaining // 1' <<<"$b" 2>/dev/null)" = "0" ]
    }
    wait_for "${victim} drained (tablets_remaining 0)" 600 5 -- drained || fail "drain did not finish: $(a_get "$leader" "/admin/member/drain-status?node=${victim}")"
    phase "remove ${victim}"
    r="$(a_post "$leader" /admin/member/remove "$(jq -nc --arg n "$victim" '{node:$n}')")"
    [ "$(last_line "$r")" = "200" ] || fail "POST /admin/member/remove: $(last_line "$r") $(all_but_last "$r")"
    removed() { [ "$(a_get "$leader" "/admin/member/drain-status?node=${victim}" | jq -r '.status' 2>/dev/null)" = "absent" ]; }
    wait_for "${victim} absent from Metadata" 120 3 -- removed || fail "remove did not commit"
    phase "delete the PVC and the pod of ${victim}"
    kubectl delete pvc "data-${victim}" -n "$NS" --wait=false
    kubectl delete pod "$victim" -n "$NS" --wait=true --timeout=120s
    wait_for "${victim} Ready on a fresh volume" 600 3 -- pod_ready "$victim" || fail "${victim} did not come back Ready"
    wait_for "${victim} rejoined as Active" 600 5 -- member_is_active "$victim" ||
        fail "${victim} did not rejoin Active: $(member_status "$victim")"
    post_drill_checks 0
}

# node-replace.md section K, control ordinal: control-remove, delete PVC and pod, the operator re-adds.
leg_lose_control_voter_volume() {
    local leader victim r
    leader="$(control_leader)" || fail "no control leader"
    victim="${AC}-2"
    [ "$leader" != "$victim" ] || victim="${AC}-1"
    oracle_start lcv
    log "control leader ${leader}; victim voter ${victim}"
    phase "control/member/remove ${victim}"
    r="$(a_post "$leader" /admin/control/member/remove "$(jq -nc --arg n "$victim" '{node:$n}')")"
    [ "$(last_line "$r")" = "200" ] || fail "POST /admin/control/member/remove: $(last_line "$r") $(all_but_last "$r")"
    wait_for "2 control voters" 60 2 -- voters_equal 2 || fail "voter count is $(voters_count || true), expected 2"
    phase "delete the PVC and the pod of ${victim}"
    kubectl delete pvc "data-${victim}" -n "$NS" --wait=false
    kubectl delete pod "$victim" -n "$NS" --wait=true --timeout=120s
    wait_for "${victim} Ready on a fresh volume" 600 3 -- pod_ready "$victim" || fail "${victim} did not come back Ready"
    phase "the operator re-adds the voter by itself (issue #667 behaviour)"
    wait_for "3 control voters again" 600 5 -- voters_equal 3 ||
        fail "the operator did not re-add ${victim} as a voter: voters=$(voters_count || true); $(a_get "${victim}" /admin/raft | head -c 400)"
    post_drill_checks 0
}

leg_overload() {
    local url="${PROXY}/api/v1/namespaces/${NS}/services/${AC}-dynamo:${DYNAMO_PORT}/proxy/" out="${WORKDIR}/overload.out" throttled other
    oracle_start ovl
    phase "a 1 WCU provisioned table"
    dyn_ok CreateTable '{"TableName":"thr","AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"BillingMode":"PROVISIONED","ProvisionedThroughput":{"ReadCapacityUnits":1,"WriteCapacityUnits":1}}' >/dev/null ||
        fail "CreateTable thr failed"
    wait_table_active thr 300 || fail "thr never became ACTIVE"
    phase "drive 400 concurrent 1 KB writes at a 1 WCU table"
    local blob
    blob="$(head -c 900 /dev/zero | tr '\0' 'x')"
    export URL="$url" BLOB="$blob"
    seq 1 400 | xargs -P 25 -I{} sh -c \
        'curl -s -m 30 -X POST "$URL" -H "X-Amz-Target: DynamoDB_20120810.PutItem" -H "Content-Type: application/x-amz-json-1.0" -d "{\"TableName\":\"thr\",\"Item\":{\"id\":{\"S\":\"w-{}\"},\"b\":{\"S\":\"$BLOB\"}}}" | jq -r "(.__type // \"ok\") | split(\"#\") | last" 2>/dev/null || echo curl-failed' >"$out"
    sort "$out" | uniq -c | sed 's/^/  /' >&2
    throttled="$(grep -c 'ProvisionedThroughputExceededException' "$out" || true)"
    other="$(grep -vcE '^(ok|ProvisionedThroughputExceededException)$' "$out" || true)"
    log "RESULT throttled=${throttled} other_errors=${other} of 400"
    [ "$throttled" -gt 0 ] || fail "no ProvisionedThroughputExceededException from 400 concurrent writes at 1 WCU: $(sort "$out" | uniq -c | tr '\n' ' ')"
    [ "$other" = "0" ] || fail "non-throttle errors under overload (a 5xx or a failed call): $(sort "$out" | uniq -c | tr '\n' ' ')"
    phase "the table accepts writes again once the burst ends"
    sleep 20
    dyn_ok PutItem '{"TableName":"thr","Item":{"id":{"S":"after"}}}' 60 >/dev/null || fail "a write after the overload still fails"
    post_drill_checks 0
}

leg_scale_down() {
    local victim="${AC}-$((NODES - 1))" cond
    oracle_start sdn
    phase "scale spec.nodes ${NODES} -> $((NODES - 1)) (the scale-down drain, issue #1177)"
    kubectl patch animuscluster "$AC" -n "$NS" --type merge -p "{\"spec\":{\"nodes\":$((NODES - 1))}}"
    scaled_down() {
        [ "$(kubectl get statefulset "$AC" -n "$NS" -o jsonpath='{.spec.replicas}' 2>/dev/null)" = "$((NODES - 1))" ] && pod_gone "$victim"
    }
    drain_failed() {
        kubectl get animuscluster "$AC" -n "$NS" -o json | jq -e '.status.conditions[]? | select(.type=="DrainFailed" and .status=="True")' >/dev/null 2>&1
    }
    scaled_or_failed() { scaled_down || drain_failed; }
    wait_for "scale-down finished or DrainFailed" 900 5 -- scaled_or_failed || fail "scale-down neither finished nor failed in 900 s"
    if drain_failed; then
        cond="$(kubectl get animuscluster "$AC" -n "$NS" -o json | jq -c '.status.conditions[] | select(.type=="DrainFailed")')"
        fail "the scale-down drain failed (game-day 6 predicted a defect here, issue #1177 should have fixed it): ${cond}"
    fi
    NODES=$((NODES - 1))
    log "RESULT scaled down to ${NODES} nodes; ${victim} member status: $(member_status "$victim")"
    [ "$(member_status "$victim")" = "absent" ] || fail "${victim} is still a registered member: $(member_status "$victim")"
    post_drill_checks 0
}

# ---- backup / restore / PITR (E-3) ------------------------------------------

BACKUP_ARN_FILE="${WORKDIR}/backup.arn"

leg_backup_restore() {
    local base arn t0 r status n dur_backup dur_restore got gsi
    base="$(table_checksum orders)" || fail "scan of orders failed"
    log "orders at the backup point (sha256 count): ${base}"
    phase "CreateBackup (S3 backup store)"
    t0="$(date +%s)"
    r="$(dyn_ok CreateBackup '{"TableName":"orders","BackupName":"drill1"}')" || fail "CreateBackup failed"
    arn="$(jq -r '.BackupDetails.BackupArn // empty' <<<"$r")"
    [ -n "$arn" ] || fail "CreateBackup returned no BackupArn: ${r}"
    backup_available() {
        local b
        b="$(dyn_ok DescribeBackup "$(jq -nc --arg a "$arn" '{BackupArn:$a}')" 30 2>/dev/null)" || return 1
        [ "$(jq -r '.BackupDescription.BackupDetails.BackupStatus // empty' <<<"$b")" = "AVAILABLE" ]
    }
    wait_for "backup AVAILABLE" 900 5 -- backup_available || fail "backup never became AVAILABLE"
    dur_backup=$(($(date +%s) - t0))
    printf '%s\n' "$arn" >"$BACKUP_ARN_FILE"
    log "RESULT backup of ${DRILL_ITEMS} items AVAILABLE after ${dur_backup}s; $(a_get "${AC}-0" /admin/backup-store | jq -c '{store, objects}')"
    [ "$(a_get "${AC}-0" /admin/backup-store | jq -r '.store.kind // empty')" = "s3" ] || fail "backup store is not s3"
    n="$(s3_object_count)"
    log "RESULT objects in the bucket after the backup: ${n:-?}"
    [ "${n:-0}" -gt 0 ] || fail "the S3 bucket holds no objects after the backup (${n:-?})"
    printf '%s\n' "$n" >"${WORKDIR}/bucket.objects"
    phase "change the source after the backup"
    for n in 1 2 3; do
        dyn_ok PutItem "$(jq -nc --arg i "post-${n}" '{TableName:"orders",Item:{id:{S:$i},v:{S:"after-backup"},g:{S:"g0"}}}')" >/dev/null || fail "post-backup PutItem failed"
    done
    phase "RestoreTableFromBackup into a new table, checksum equal to the backup point"
    t0="$(date +%s)"
    dyn_ok RestoreTableFromBackup "$(jq -nc --arg a "$arn" '{TargetTableName:"orders_restored",BackupArn:$a}')" >/dev/null || fail "RestoreTableFromBackup failed"
    wait_table_active orders_restored 1200 || fail "orders_restored never became ACTIVE"
    dur_restore=$(($(date +%s) - t0))
    got="$(table_checksum orders_restored)" || fail "scan of orders_restored failed"
    log "RESULT restore ACTIVE after ${dur_restore}s; restored (sha256 count): ${got}"
    [ "$got" = "$base" ] || fail "the restored table differs from the backup point: backup ${base}, restored ${got}"
    r="$(dyn_ok GetItem '{"TableName":"orders_restored","Key":{"id":{"S":"post-1"}},"ConsistentRead":true}')" || fail "GetItem on the restored table failed"
    [ "$(jq -r '.Item // empty' <<<"$r")" = "" ] || fail "the post-backup write is visible in the restored table"
    r="$(dyn_ok GetItem '{"TableName":"orders","Key":{"id":{"S":"post-1"}},"ConsistentRead":true}')" || fail "GetItem on the source failed"
    [ "$(jq -r '.Item.v.S // empty' <<<"$r")" = "after-backup" ] || fail "the post-backup write is missing from the source"
    phase "the restored table's GSI is rebuilt"
    gsi_equal() { [ "$(gsi_total orders_restored 2>/dev/null || true)" = "$DRILL_ITEMS" ]; }
    wait_for "restored g-index holds ${DRILL_ITEMS} items" 600 10 -- gsi_equal || fail "restored g-index holds $(gsi_total orders_restored || true) items, expected ${DRILL_ITEMS}"
    status="$(curl -sS -m 10 -o /dev/null -w '%{http_code}' "$(pod_url "${AC}-0")/admin/backups")"
    [ "$status" = "200" ] || fail "GET /admin/backups: ${status}"
    status="$(curl -sS -m 10 -o /dev/null -w '%{http_code}' "$(pod_url "${AC}-0")/admin/restores")"
    [ "$status" = "200" ] || fail "GET /admin/restores: ${status}"
    # The source is changed on purpose; refresh the orders baseline.
    table_checksum orders >"$ORDERS_SUM_FILE" || fail "scan of orders failed"
    gsi="$(gsi_total orders)" || true
    log "orders after the drill (sha256 count): $(cat "$ORDERS_SUM_FILE"), g-index ${gsi:-?}"
}

leg_pitr() {
    local t1 t2 r late early i n filler
    phase "a table with PITR enabled before any write"
    create_table pitr || fail "CreateTable pitr failed"
    dyn_ok UpdateContinuousBackups '{"TableName":"pitr","PointInTimeRecoverySpecification":{"PointInTimeRecoveryEnabled":true}}' >/dev/null ||
        fail "enabling PITR failed"
    pitr_enabled() {
        local b
        b="$(dyn_ok DescribeContinuousBackups '{"TableName":"pitr"}' 30 2>/dev/null)" || return 1
        [ "$(jq -r '.ContinuousBackupsDescription.PointInTimeRecoveryDescription.PointInTimeRecoveryStatus // empty' <<<"$b")" = "ENABLED" ]
    }
    wait_for "PITR ENABLED" 120 3 -- pitr_enabled || fail "PITR never reported ENABLED"
    phase "write set A, note T1, write set B and change a-1"
    for i in $(seq 1 20); do
        dyn_ok PutItem "$(jq -nc --arg i "a-${i}" '{TableName:"pitr",Item:{id:{S:$i},v:{S:"A"}}}')" >/dev/null || fail "PutItem a-${i} failed"
    done
    sleep 3
    t1="$(date +%s)"
    sleep 3
    for i in $(seq 1 20); do
        dyn_ok PutItem "$(jq -nc --arg i "b-${i}" '{TableName:"pitr",Item:{id:{S:$i},v:{S:"B"}}}')" >/dev/null || fail "PutItem b-${i} failed"
    done
    dyn_ok PutItem '{"TableName":"pitr","Item":{"id":{"S":"a-1"},"v":{"S":"changed-after-T1"}}}' >/dev/null || fail "PutItem a-1 (change) failed"
    phase "write ~18 MiB of filler so every tablet seals its change log (4 MiB trigger)"
    filler="${WORKDIR}/filler.txt"
    head -c 300000 /dev/zero | tr '\0' 'f' >"$filler"
    for i in $(seq 1 60); do
        r="$(jq -nc --arg i "f-${i}" --rawfile b "$filler" '{TableName:"pitr",Item:{id:{S:$i},b:{S:$b}}}')"
        dyn_ok PutItem "$r" >/dev/null || fail "PutItem f-${i} failed"
    done
    t2="$(date +%s)"
    phase "wait for LatestRestorableDateTime to cover T1 (=${t1})"
    latest_value() {
        dyn_ok DescribeContinuousBackups '{"TableName":"pitr"}' 30 2>/dev/null |
            jq -r '.ContinuousBackupsDescription.PointInTimeRecoveryDescription.LatestRestorableDateTime // empty | floor' 2>/dev/null || true
    }
    covers_t1() { late="$(latest_value)"; [ -n "$late" ] && [ "$late" -ge "$t1" ]; }
    wait_for "Latest >= T1" 600 5 -- covers_t1 ||
        fail "LatestRestorableDateTime never reached T1 (${t1}) within 600 s: $(dyn_ok DescribeContinuousBackups '{"TableName":"pitr"}' 30 || true)"
    early="$(dyn_ok DescribeContinuousBackups '{"TableName":"pitr"}' | jq -r '.ContinuousBackupsDescription.PointInTimeRecoveryDescription.EarliestRestorableDateTime // empty | floor')"
    late="$(latest_value)"
    log "RESULT PITR window [${early}, ${late}]; T1=${t1}; end of writes=${t2}; Latest lags real time by $(($(date +%s) - late))s"
    phase "RestoreTableToPointInTime at T1"
    dyn_ok RestoreTableToPointInTime "$(jq -nc --argjson t "$t1" '{SourceTableName:"pitr",TargetTableName:"pitr_t1",RestoreDateTime:$t}')" >/dev/null ||
        fail "RestoreTableToPointInTime at T1 failed"
    wait_table_active pitr_t1 900 || fail "pitr_t1 never became ACTIVE"
    r="$(dyn_ok Scan '{"TableName":"pitr_t1","ConsistentRead":true}')" || fail "Scan of pitr_t1 failed"
    n="$(jq -r '[.Items[] | select(.id.S | startswith("a-"))] | length' <<<"$r")"
    [ "$n" = "20" ] || fail "pitr_t1 holds ${n} a-* items, expected 20: $(jq -c '[.Items[].id.S]' <<<"$r" | head -c 400)"
    [ "$(jq -r '[.Items[] | select(.id.S | startswith("b-") or startswith("f-"))] | length' <<<"$r")" = "0" ] ||
        fail "pitr_t1 holds items written after T1: $(jq -c '[.Items[].id.S]' <<<"$r" | head -c 400)"
    [ "$(jq -r '[.Items[] | select(.id.S == "a-1") | .v.S] | first' <<<"$r")" = "A" ] ||
        fail "a-1 is not at its T1 value: $(jq -c '.Items[] | select(.id.S == "a-1")' <<<"$r")"
    phase "RestoreTableToPointInTime with UseLatestRestorableTime"
    dyn_ok RestoreTableToPointInTime '{"SourceTableName":"pitr","TargetTableName":"pitr_latest","UseLatestRestorableTime":true}' >/dev/null ||
        fail "restore with UseLatestRestorableTime failed"
    wait_table_active pitr_latest 900 || fail "pitr_latest never became ACTIVE"
    r="$(dyn_ok Scan '{"TableName":"pitr_latest","Select":"COUNT","ConsistentRead":true}')" || fail "Scan of pitr_latest failed"
    log "RESULT pitr_latest holds $(jq -r '.Count' <<<"$r") of 100 items written"
    phase "a restore time outside the window is refused"
    r="$(dyn RestoreTableToPointInTime "$(jq -nc --argjson t "$((early - 86400))" '{SourceTableName:"pitr",TargetTableName:"pitr_bad",RestoreDateTime:$t}')")"
    [ "$(last_line "$r")" = "400" ] && grep -q 'InvalidRestoreTimeException' <<<"$(all_but_last "$r")" ||
        fail "a restore time before Earliest was not refused with InvalidRestoreTimeException: $(last_line "$r") $(all_but_last "$r")"
}

# E-3 worst case: destroy the cluster, build a new one on the same bucket.
# The runbook predicts the restore fails (the backup catalog lives in the lost
# Metadata); this leg records which way it goes and asserts only what must hold
# either way: the backup objects survive the cluster, and the new cluster does
# no harm to them.
leg_disaster_rebuild() {
    local arn before after outcome="" r s
    [ -s "$BACKUP_ARN_FILE" ] || fail "no backup ARN: run the backup-restore leg first (DRILL_LEGS must include it)"
    arn="$(cat "$BACKUP_ARN_FILE")"
    before="$(s3_object_count)"
    log "objects in the bucket before the disaster: ${before:-?}"
    phase "destroy cluster A (helm uninstall, delete every PVC)"
    helm uninstall "$AC" -n "$NS" --wait
    wait_for "statefulset ${AC} gone" 180 3 -- sts_absent || fail "statefulset still present"
    kubectl delete pvc --all -n "$NS" --wait=true --timeout=180s
    after="$(s3_object_count)"
    [ "${after:-0}" = "${before:-1}" ] || fail "the bucket changed when the cluster was destroyed: ${before} -> ${after}"
    phase "build a new cluster on the same bucket"
    install_cluster "$AC" "$NS" s3
    if ! wait_cluster_up 600; then
        outcome="NEW CLUSTER DID NOT COME UP on the existing store (sts ready $(kubectl get sts "$AC" -n "$NS" -o jsonpath='{.status.readyReplicas}' 2>/dev/null)/${NODES}); node log: $(kubectl logs "${AC}-0" -n "$NS" --tail=5 2>&1 | tr '\n' ' ')"
        log "RESULT ${outcome}"
        echo "$outcome" >"${REPORT_DIR}/disaster-rebuild-outcome.txt"
        return 0
    fi
    phase "try the old backup from the new cluster"
    r="$(dyn ListBackups '{}')"
    log "RESULT ListBackups on the new cluster: $(last_line "$r") $(all_but_last "$r" | head -c 300)"
    r="$(dyn RestoreTableFromBackup "$(jq -nc --arg a "$arn" '{TargetTableName:"orders_from_old_backup",BackupArn:$a}')")"
    s="$(last_line "$r")"
    if [ "$s" = "200" ]; then
        wait_table_active orders_from_old_backup 900 || fail "the restore into the new cluster never became ACTIVE"
        outcome="RESTORE INTO A FRESH CLUSTER SUCCEEDED (the runbook's expected failure is obsolete): content $(table_checksum orders_from_old_backup) (source now: $(cat "$ORDERS_SUM_FILE"))"
    else
        outcome="restore into a fresh cluster refused as the runbook predicts: status ${s} $(all_but_last "$r" | head -c 300)"
    fi
    log "RESULT ${outcome}"
    echo "$outcome" >"${REPORT_DIR}/disaster-rebuild-outcome.txt"
    after="$(s3_object_count)"
    [ "${after:-0}" -ge "${before:-1}" ] || fail "backup objects disappeared from the bucket: ${before} -> ${after}"
}

# ---- cluster B: quorum loss and recover-control -------------------------------

setup_cluster_b() {
    CURRENT_LEG="setup-cluster-b"
    use_cluster_b
    phase "tear down cluster A and install cluster B (5 nodes, 3 voters, durable volumes)"
    kubectl delete namespace animus-drill --wait=true --timeout=300s >/dev/null 2>&1 || true
    kubectl create namespace "$NS" --dry-run=client -o yaml | kubectl apply -f -
    install_cluster "$AC" "$NS"
    wait_cluster_up 600 || fail "cluster B did not come up"
    create_table qdata || fail "CreateTable qdata failed"
    load_items qdata 0 300 || fail "loading qdata failed"
    table_checksum qdata >"${WORKDIR}/qdata.sum" || fail "scan of qdata failed"
    log "qdata baseline: $(cat "${WORKDIR}/qdata.sum")"
}

operator_off() {
    kubectl -n "$OPERATOR_NS" scale deploy/animus-operator --replicas=0
    wait_for "operator pod gone" 60 2 -- operator_pods_gone || return 1
}
operator_on() {
    kubectl -n "$OPERATOR_NS" scale deploy/animus-operator --replicas=1
    kubectl -n "$OPERATOR_NS" rollout status deploy/animus-operator --timeout=120s
}
kind_node() { kubectl get nodes -o jsonpath='{.items[0].metadata.name}'; }

leg_quorum_loss() {
    local node leader i code ready0 t0
    node="$(kind_node)"
    phase "stop the operator, cordon the node, delete two of three voter pods"
    operator_off || fail "the operator pod did not stop"
    kubectl cordon "$node"
    kubectl delete pod "${AC}-1" "${AC}-2" -n "$NS" --wait=true --timeout=120s
    t0="$(date +%s)"
    phase "the control plane has no quorum: /admin/health 503, DDL refused"
    health_down() { [ "$(a_code "${AC}-0" /admin/health)" = "503" ]; }
    wait_for "${AC}-0 /admin/health 503 (three election timeouts)" 180 3 -- health_down ||
        fail "${AC}-0 /admin/health is $(a_code "${AC}-0" /admin/health), expected 503 with the quorum lost"
    log "RESULT /admin/health 503 after $(($(date +%s) - t0))s; /admin/ready $(a_code "${AC}-0" /admin/ready)"
    [ "$(a_code "${AC}-0" /admin/ready)" = "200" ] || fail "/admin/ready is not 200 during the quorum loss (issue #1274)"
    sleep 15
    pod_ready "${AC}-0" || fail "${AC}-0 left the Service during the quorum loss although /admin/ready is 200 (issue #1274)"
    code="$(DYN_TIMEOUT=60 dyn CreateTable '{"TableName":"during_loss","AttributeDefinitions":[{"AttributeName":"id","AttributeType":"S"}],"KeySchema":[{"AttributeName":"id","KeyType":"HASH"}],"BillingMode":"PAY_PER_REQUEST"}')"
    log "RESULT CreateTable during the loss: $(last_line "$code") $(all_but_last "$code" | head -c 200)"
    [ "$(last_line "$code")" != "200" ] || fail "CreateTable succeeded with no control quorum"
    ready0="$(kubectl get pod "${AC}-0" -n "$NS" -o jsonpath='{.status.conditions[?(@.type=="Ready")].status}')"
    log "RESULT ${AC}-0 Ready=${ready0}; data-plane read of a sample key: $(last_line "$(dyn GetItem '{"TableName":"qdata","Key":{"id":{"S":"k-1"}},"ConsistentRead":true}')") (informational: depends on which tablets kept a majority)"
    phase "recover: uncordon, the voters come back with their data"
    kubectl uncordon "$node"
    wait_for "all ${NODES} pods Ready" 600 5 -- all_pods_ready || fail "pods did not all come back Ready"
    wait_for "a control leader" 180 3 -- has_control_leader || fail "no control leader after the voters returned"
    wait_for "${CTRL} voters" 120 3 -- voters_equal "$CTRL" || fail "voters: $(voters_count || true)"
    wait_for "every pod /admin/health 200" 300 5 -- all_pods_healthy || fail "a pod is not healthy after recovery"
    phase "no data lost, DDL works again"
    i="$(table_checksum qdata)" || fail "scan of qdata failed after recovery"
    [ "$i" = "$(cat "${WORKDIR}/qdata.sum")" ] || fail "qdata changed across the quorum loss: baseline $(cat "${WORKDIR}/qdata.sum"), now ${i}"
    create_table after_loss || fail "CreateTable after the recovery failed"
    leader="$(control_leader)" || fail "no leader"
    log "RESULT recovered; leader ${leader}"
}

# Run the recover-control binary in a debug pod mounting the survivor's volume.
# recover_pod ORDINAL ACK(0|1) -> prints the tool's output; returns its exit code.
recover_pod() {
    local ord="$1" ack="$2" pod="recover-${1}-${2}" node ackarg="" rc phase_now
    node="$(kind_node)"
    [ "$ack" != "1" ] || ackarg=', "--acknowledge-data-loss"'
    kubectl delete pod "$pod" -n "$NS" --ignore-not-found >/dev/null
    kubectl apply -f - >/dev/null <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: ${pod}
  namespace: ${NS}
spec:
  restartPolicy: Never
  nodeName: ${node}
  securityContext: {runAsUser: 1000, runAsGroup: 1000, fsGroup: 1000}
  containers:
    - name: recover
      image: ${ANIMUSD_IMAGE}
      imagePullPolicy: Never
      args: ["recover-control", "--config", "/etc/animus/cluster.json", "--node", "${ord}", "--dir", "/var/lib/animus"${ackarg}]
      volumeMounts:
        - {name: data, mountPath: /var/lib/animus}
        - {name: config, mountPath: /etc/animus}
  volumes:
    - name: data
      persistentVolumeClaim: {claimName: data-${AC}-${ord}}
    - name: config
      configMap: {name: ${AC}-config}
EOF
    recover_finished() {
        phase_now="$(kubectl get pod "$pod" -n "$NS" -o jsonpath='{.status.phase}' 2>/dev/null || true)"
        [ "$phase_now" = "Succeeded" ] || [ "$phase_now" = "Failed" ]
    }
    wait_for "${pod} finished" 180 2 -- recover_finished || {
        kubectl logs "$pod" -n "$NS" 2>&1 || true
        return 99
    }
    kubectl logs "$pod" -n "$NS" 2>&1 || true
    rc=0
    [ "$phase_now" = "Succeeded" ] || rc=1
    kubectl delete pod "$pod" -n "$NS" --wait=true >/dev/null 2>&1 || true
    return "$rc"
}

leg_recover_control() {
    local best=-1 best_idx=-1 i out idx dry="${WORKDIR}/recover-dry.txt" survivor ack_out
    phase "pause the operator's voter reconcile, stop client traffic and every pod"
    operator_on
    kubectl annotate animuscluster "$AC" -n "$NS" animusdb.io/pause-control-voter-reconcile=true --overwrite
    wait_for "ControlVoterReconcilePaused condition" 120 3 -- pause_condition_set ||
        fail "the ControlVoterReconcilePaused condition never appeared"
    operator_off || fail "the operator pod did not stop"
    kubectl scale statefulset "$AC" -n "$NS" --replicas=0
    for i in $(seq 0 $((NODES - 1))); do wait_for "${AC}-${i} gone" 180 2 -- pod_gone "${AC}-${i}" || fail "${AC}-${i} did not stop"; done
    phase "pick the survivor with the most complete log (dry run on every voter)"
    : >"$dry"
    for i in $(seq 0 $((CTRL - 1))); do
        out="$(recover_pod "$i" 0 || true)"
        printf '=== %s-%s ===\n%s\n' "$AC" "$i" "$out" >>"$dry"
        idx="$(sed -n 's/.*(last index \([0-9]*\)).*/\1/p' <<<"$out" | head -n1)"
        log "candidate ${AC}-${i}: last index ${idx:-<none>}"
        [ -n "$idx" ] || fail "the dry run on ${AC}-${i} printed no last index: ${out}"
        if [ "$idx" -gt "$best_idx" ]; then best_idx="$idx"; best="$i"; fi
    done
    cp "$dry" "${REPORT_DIR}/recover-control-dry-run.txt"
    survivor="$best"
    log "RESULT survivor ${AC}-${survivor} (last index ${best_idx})"
    phase "wipe the data directory of every other control voter"
    for i in $(seq 0 $((CTRL - 1))); do
        [ "$i" = "$survivor" ] || kubectl delete pvc "data-${AC}-${i}" -n "$NS" --wait=true --timeout=120s
    done
    phase "recover-control --acknowledge-data-loss on the survivor, twice (the second is a no-op)"
    ack_out="$(recover_pod "$survivor" 1)" || fail "recover-control failed: ${ack_out}"
    echo "$ack_out" >"${REPORT_DIR}/recover-control-run.txt"
    log "$ack_out"
    grep -q 'DONE' <<<"$ack_out" || fail "recover-control did not report DONE: ${ack_out}"
    grep -q 'pre-force-new-config' <<<"$ack_out" || fail "recover-control did not name the WAL backup: ${ack_out}"
    ack_out="$(recover_pod "$survivor" 1)" || fail "the second recover-control run failed: ${ack_out}"
    grep -q 'nothing to do' <<<"$ack_out" || fail "the second recover-control run was not a no-op: ${ack_out}"
    phase "start only the survivor; it elects itself and serves Metadata"
    if [ "$survivor" = "0" ]; then
        kubectl scale statefulset "$AC" -n "$NS" --replicas=1
    else
        # Only ordinal ${survivor} may start first (wiped voters must not run before the survivor serves).
        kubectl patch statefulset "$AC" -n "$NS" --type merge -p "{\"spec\":{\"ordinals\":{\"start\":${survivor}},\"replicas\":1}}"
    fi
    survivor_serving() {
        [ "$(a_code "${AC}-${survivor}" /admin/health)" = "200" ] &&
            [ "$(a_get "${AC}-${survivor}" /admin/control/members | jq -r '(.voters // []) | length' 2>/dev/null)" = "1" ]
    }
    wait_for "the survivor serves with one voter" 300 3 -- survivor_serving ||
        fail "the survivor does not serve: health $(a_code "${AC}-${survivor}" /admin/health), members $(a_get "${AC}-${survivor}" /admin/control/members)"
    log "RESULT survivor serving: $(a_get "${AC}-${survivor}" /admin/control/members | head -c 300)"
    phase "the schema catalog survived: qdata is still described"
    r_desc="$(dyn DescribeTable '{"TableName":"qdata"}')"
    [ "$(last_line "$r_desc")" = "200" ] || fail "DescribeTable qdata on the recovered control plane: $(last_line "$r_desc") $(all_but_last "$r_desc" | head -c 300)"
    phase "regrow: remove the pause, let the operator re-add the wiped voters"
    if [ "$survivor" != "0" ]; then
        kubectl patch statefulset "$AC" -n "$NS" --type merge -p '{"spec":{"ordinals":null}}' || true
    fi
    operator_on
    kubectl annotate animuscluster "$AC" -n "$NS" animusdb.io/pause-control-voter-reconcile-
    wait_for "all ${NODES} pods Ready" 900 5 -- all_pods_ready || fail "pods did not all come back Ready: $(kubectl get pods -n "$NS" | tr '\n' ';')"
    wait_for "${CTRL} control voters again" 900 5 -- voters_equal "$CTRL" ||
        fail "the group did not regrow to ${CTRL} voters: $(voters_count || true)"
    wait_for "every pod /admin/health 200" 600 5 -- all_pods_healthy || fail "a pod is unhealthy after regrowth"
    wait_for "every member Active" 600 5 -- all_members_active || fail "a member is not Active: $(a_get "${AC}-0" /admin/capacity)"
    phase "the cluster works: DDL and a new table round trip"
    create_table after_recover || fail "CreateTable after recover-control failed"
    load_items after_recover 0 20 || fail "writing to the new table failed"
    [ "$(table_checksum after_recover | cut -d' ' -f2)" = "20" ] || fail "the new table does not read back 20 items"
    log "RESULT qdata readable after recovery (informational, tablets that lost their majority stay unavailable, ADR 0077 phase 2): $(table_checksum qdata 2>&1 | head -c 200)"
}

# ---- driver ---------------------------------------------------------------------

want_leg() { case ",${DRILL_LEGS}," in *",$1,"*) return 0 ;; *) return 1 ;; esac; }

run_leg() { # run_leg NAME FUNCTION
    local name="$1" fn="$2" t0 rc note=""
    if ! want_leg "$name"; then
        printf '%s\tskipped\t0\t\n' "$name" >>"$RESULTS_TSV"
        return 0
    fi
    CURRENT_LEG="$name"
    rm -f "${WORKDIR}/leg-fail-note"
    log "################ leg ${name} ################"
    t0="$(date +%s)"
    set +e
    ( set -eE; trap 'on_err $LINENO' ERR; "$fn" )
    rc=$?
    set -e
    [ "$rc" -eq 0 ] || note="$(tr '\t\n' '  ' <"${WORKDIR}/leg-fail-note" 2>/dev/null || true)"
    printf '%s\t%s\t%s\t%s\n' "$name" "$([ "$rc" -eq 0 ] && echo passed || echo FAILED)" "$(($(date +%s) - t0))" "$note" >>"$RESULTS_TSV"
    log "leg ${name}: $([ "$rc" -eq 0 ] && echo passed || echo FAILED) in $(($(date +%s) - t0))s"
}

write_report() {
    local failed=0
    jq -R -s 'split("\n") | map(select(length > 0) | split("\t") | {leg: .[0], result: .[1], seconds: (.[2] | tonumber), note: (.[3] // "")})' \
        <"$RESULTS_TSV" >"${REPORT_DIR}/drill-results.json"
    {
        echo "| leg | result | seconds | note |"
        echo "|---|---|---|---|"
        while IFS=$'\t' read -r leg result secs note; do
            echo "| ${leg} | ${result} | ${secs} | ${note} |"
            [ "$result" != "FAILED" ] || failed=1
        done <"$RESULTS_TSV"
    } >"${REPORT_DIR}/drill-results.md"
    cat "${REPORT_DIR}/drill-results.md" >&2
    if [ -n "${GITHUB_STEP_SUMMARY:-}" ]; then
        { echo "## kind drills"; cat "${REPORT_DIR}/drill-results.md"; } >>"$GITHUB_STEP_SUMMARY"
    fi
    return "$failed"
}

main() {
    setup_kind
    local legs_a=0 legs_b=0 l
    for l in kill-data-pod kill-control-leader lose-data-volume lose-control-voter-volume overload scale-down backup-restore pitr disaster-rebuild; do
        ! want_leg "$l" || legs_a=1
    done
    for l in quorum-loss recover-control; do ! want_leg "$l" || legs_b=1; done
    if [ "$legs_a" = "1" ]; then
        setup_cluster_a
        use_cluster_a
        run_leg kill-data-pod leg_kill_data_pod
        run_leg kill-control-leader leg_kill_control_leader
        run_leg lose-data-volume leg_lose_data_volume
        run_leg lose-control-voter-volume leg_lose_control_voter_volume
        run_leg overload leg_overload
        run_leg scale-down leg_scale_down
        run_leg backup-restore leg_backup_restore
        run_leg pitr leg_pitr
        run_leg disaster-rebuild leg_disaster_rebuild
    fi
    if [ "$legs_b" = "1" ]; then
        setup_cluster_b
        use_cluster_b
        run_leg quorum-loss leg_quorum_loss
        run_leg recover-control leg_recover_control
    fi
    CURRENT_LEG="report"
    phase "report"
    write_report
}

main "$@"
