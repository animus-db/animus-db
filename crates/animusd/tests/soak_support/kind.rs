//! The kind backend of the soak driver: an operator-managed `AnimusCluster`
//! (`scripts/soak-kind.sh` creates the `kind` cluster, installs the operator
//! and applies the cluster, then runs this test with `ANIMUS_SOAK_BACKEND=kind`).
//!
//! Everything goes through `kubectl`, with the `KUBECONFIG` the script exports:
//!
//! - the workload and the admin probes reach each pod through a supervised
//!   `kubectl port-forward pod/<name>-<i>` (local ports `base + 2i` for the
//!   DynamoDB port and `base + 2i + 1` for the admin port; the pod's own ports
//!   are the CRD's `basePort`, 14000, plus 2 and 3). The supervisor respawns a
//!   forward that exits (a pod deleted under it) or that stops answering;
//! - resource series come from one `kubectl exec ... sh -c` per pod and sample
//!   (`animus_test::soak::POD_SAMPLE_SCRIPT`: the container's PID 1 is animusd),
//!   the queue gauges from `/admin/metrics` through the forward as on bare;
//! - process health is the pod's UID and container restart count: a pod that was
//!   replaced or a container that restarted, when this harness did not do it, is
//!   `[node-exit]` (an OOM kill shows its reason);
//! - the panic scan is `kubectl logs --timestamps --since-time`.
//!
//! `UNVERIFIED`: `kind` cannot run where this was written. The pure pieces (the
//! sample parser) are unit-tested in `animus-test`; the kubectl plumbing has
//! only compiled. A first real run is the proof (`docs/soak.md`).

use std::net::{Ipv4Addr, SocketAddr};
use std::path::Path;
use std::process::Stdio;
use std::time::Duration;

use animus_test::soak::{POD_SAMPLE_SCRIPT, parse_pod_sample};
use serde_json::Value;
use tokio::process::Command;
use tokio::task::JoinHandle;
use tokio::time::Instant;

use super::admin_healthy;
use crate::chaos_support::client::{http_get, http_post};
use crate::{env_str, env_u64};

/// A pod's state as the soak cares about it.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct PodState {
    pub uid: String,
    pub restarts: u64,
    pub ready: bool,
    /// Why the container's last run ended (`OOMKilled`, `Error`, ...).
    pub last_reason: Option<String>,
}

/// Pure: read a `kubectl get pod -o json` document.
pub fn parse_pod_state(json: &str) -> Option<PodState> {
    let v: Value = serde_json::from_str(json).ok()?;
    let uid = v["metadata"]["uid"].as_str()?.to_owned();
    let c = &v["status"]["containerStatuses"][0];
    Some(PodState {
        uid,
        restarts: c["restartCount"].as_u64().unwrap_or(0),
        ready: c["ready"].as_bool().unwrap_or(false),
        last_reason: c["lastState"]["terminated"]["reason"]
            .as_str()
            .map(str::to_owned),
    })
}

/// The last `--timestamps` stamp in `logs` (the first token of the last line
/// that starts with one), the next scan's `--since-time`.
pub fn last_log_stamp(logs: &str) -> Option<String> {
    logs.lines()
        .rev()
        .filter_map(|l| l.split_whitespace().next())
        .find(|t| t.len() > 19 && t.as_bytes()[4] == b'-' && t.ends_with('Z'))
        .map(str::to_owned)
}

pub struct KindCluster {
    kubectl: String,
    ns: String,
    name: String,
    n: usize,
    local_base: u16,
    remote_base: u16,
    forwards: Vec<JoinHandle<()>>,
    /// What each pod looked like after the last thing this harness did to it.
    expected: Vec<PodState>,
    since: Vec<Option<String>>,
}

fn kubectl_bin() -> String {
    env_str("ANIMUS_SOAK_KUBECTL").unwrap_or_else(|| "kubectl".to_owned())
}

/// Run `kubectl <args>` bounded by `tmo`; stdout on success, a one-line error
/// otherwise. Never leaves the child behind.
async fn run_kubectl(bin: &str, args: &[&str], tmo: Duration) -> Result<String, String> {
    let mut cmd = Command::new(bin);
    cmd.args(args)
        .stdin(Stdio::null())
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    match tokio::time::timeout(tmo, cmd.output()).await {
        Err(_) => Err(format!(
            "kubectl {} timed out after {tmo:?}",
            args.join(" ")
        )),
        Ok(Err(e)) => Err(format!("kubectl {}: {e}", args.join(" "))),
        Ok(Ok(o)) if o.status.success() => Ok(String::from_utf8_lossy(&o.stdout).into_owned()),
        Ok(Ok(o)) => Err(format!(
            "kubectl {}: {} {}",
            args.join(" "),
            o.status,
            String::from_utf8_lossy(&o.stderr).trim()
        )),
    }
}

impl KindCluster {
    /// Read the knobs, start a forward per pod and wait until every pod's admin
    /// port answers through it. Panics (bring-up) when the cluster is not there.
    pub async fn attach(n: usize) -> Self {
        let ns = env_str("ANIMUS_SOAK_NAMESPACE").unwrap_or_else(|| "animus-soak".to_owned());
        let name = env_str("ANIMUS_SOAK_CLUSTER").unwrap_or_else(|| "soak".to_owned());
        let local_base = env_u64("ANIMUS_SOAK_LOCAL_PORT").unwrap_or(28_100) as u16;
        let remote_base = env_u64("ANIMUS_SOAK_REMOTE_BASE_PORT").unwrap_or(14_000) as u16;
        let mut me = KindCluster {
            kubectl: kubectl_bin(),
            ns,
            name,
            n,
            local_base,
            remote_base,
            forwards: Vec::new(),
            expected: Vec::new(),
            since: vec![None; n],
        };
        for i in 0..n {
            let t0 = Instant::now();
            let st = loop {
                match me.pod_state(i).await {
                    Some(s) if s.ready => break s,
                    _ if t0.elapsed() > Duration::from_secs(600) => {
                        panic!("bring-up: pod {} never became Ready", me.pod(i))
                    }
                    _ => tokio::time::sleep(Duration::from_secs(3)).await,
                }
            };
            me.expected.push(st);
        }
        for i in 0..n {
            me.forwards.push(me.spawn_forward(i));
        }
        for i in 0..n {
            let t0 = Instant::now();
            while !admin_healthy(me.admin_addr(i)).await {
                assert!(
                    t0.elapsed() < Duration::from_secs(180),
                    "bring-up: pod {} admin port never answered through its port-forward",
                    me.pod(i)
                );
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
        if env_str("ANIMUS_SOAK_FINALIZE").is_none_or(|v| v != "0") {
            me.finalize_cluster_version(Duration::from_secs(180)).await;
        }
        me
    }

    /// Raise the cluster version to this build's `MAX_SUPPORTED`, so every
    /// version gate is open for the whole run, as in a long-lived cluster (the
    /// chaos harness does the same; ADR 0073 Phase 2). The `AnimusCluster` is
    /// applied with `upgrade.finalize: Manual`, so nothing else raises it.
    /// Panics (bring-up) when the target is not reached in `budget`.
    async fn finalize_cluster_version(&self, budget: Duration) {
        let target = u64::from(animus_control::version::MAX_SUPPORTED);
        let t0 = Instant::now();
        let mut active = 1u64;
        while active < target {
            assert!(
                t0.elapsed() < budget,
                "bring-up: cluster version stuck at {active}, wanted {target}"
            );
            for i in 0..self.n {
                if let Ok((200, body)) = http_post(
                    self.admin_addr(i),
                    "/admin/cluster-version/finalize",
                    "{}",
                    Duration::from_secs(5),
                )
                .await
                {
                    if let Some(a) = serde_json::from_str::<Value>(&body)
                        .ok()
                        .and_then(|v| v["active"].as_u64())
                    {
                        active = a;
                    }
                    break;
                }
            }
            tokio::time::sleep(Duration::from_millis(500)).await;
        }
    }

    fn pod(&self, i: usize) -> String {
        format!("{}-{i}", self.name)
    }

    pub fn dynamo_addr(&self, i: usize) -> SocketAddr {
        SocketAddr::new(Ipv4Addr::LOCALHOST.into(), self.local_base + 2 * i as u16)
    }

    pub fn admin_addr(&self, i: usize) -> SocketAddr {
        SocketAddr::new(
            Ipv4Addr::LOCALHOST.into(),
            self.local_base + 2 * i as u16 + 1,
        )
    }

    async fn kc(&self, args: &[&str], tmo: Duration) -> Result<String, String> {
        let mut full = vec!["-n", self.ns.as_str()];
        full.extend_from_slice(args);
        run_kubectl(&self.kubectl, &full, tmo).await
    }

    async fn pod_state(&self, i: usize) -> Option<PodState> {
        let pod = self.pod(i);
        let out = self
            .kc(&["get", "pod", &pod, "-o", "json"], Duration::from_secs(20))
            .await
            .ok()?;
        parse_pod_state(&out)
    }

    /// One supervised `kubectl port-forward` for pod `i`: respawned when it
    /// exits (the pod was deleted) and when the admin port has not answered
    /// for a minute (a forward that is alive but stuck).
    fn spawn_forward(&self, i: usize) -> JoinHandle<()> {
        let (bin, ns, pod) = (self.kubectl.clone(), self.ns.clone(), self.pod(i));
        let (dyn_l, adm_l) = (self.dynamo_addr(i).port(), self.admin_addr(i).port());
        let (dyn_r, adm_r) = (self.remote_base + 2, self.remote_base + 3);
        let admin = self.admin_addr(i);
        tokio::spawn(async move {
            loop {
                let child = Command::new(&bin)
                    .args(["-n", &ns, "port-forward", "--address", "127.0.0.1"])
                    .arg(format!("pod/{pod}"))
                    .arg(format!("{dyn_l}:{dyn_r}"))
                    .arg(format!("{adm_l}:{adm_r}"))
                    .stdin(Stdio::null())
                    .stdout(Stdio::null())
                    .stderr(Stdio::null())
                    .kill_on_drop(true)
                    .spawn();
                if let Ok(mut child) = child {
                    let mut misses = 0u32;
                    let grace = Instant::now() + Duration::from_secs(20);
                    loop {
                        tokio::select! {
                            _ = child.wait() => break,
                            () = tokio::time::sleep(Duration::from_secs(10)) => {
                                if Instant::now() < grace || admin_healthy(admin).await {
                                    misses = 0;
                                } else {
                                    misses += 1;
                                }
                                if misses >= 6 {
                                    let _ = child.kill().await;
                                    break;
                                }
                            }
                        }
                    }
                }
                tokio::time::sleep(Duration::from_secs(1)).await;
            }
        })
    }

    pub async fn tablet_count(&self, table: &str) -> usize {
        for i in 0..self.n {
            if let Ok((200, body)) =
                http_get(self.admin_addr(i), "/admin/status", Duration::from_secs(3)).await
                && let Ok(v) = serde_json::from_str::<Value>(&body)
            {
                let rows: Vec<&Value> = match &v["tablets"] {
                    Value::Array(a) => a.iter().collect(),
                    Value::Object(o) => o.values().collect(),
                    _ => Vec::new(),
                };
                return rows.iter().filter(|t| t["table"] == table).count();
            }
        }
        0
    }

    pub async fn sample_process(&self, i: usize) -> Vec<(&'static str, f64)> {
        let pod = self.pod(i);
        match self
            .kc(
                &[
                    "exec",
                    &pod,
                    "-c",
                    "animusd",
                    "--",
                    "sh",
                    "-c",
                    POD_SAMPLE_SCRIPT,
                ],
                Duration::from_secs(30),
            )
            .await
        {
            Ok(out) => parse_pod_sample(&out),
            // A pod mid-restart: no sample this round (a gap, not a zero).
            Err(_) => Vec::new(),
        }
    }

    /// Pods replaced or containers restarted that this harness did not cause.
    pub async fn unexpected_exits(&mut self) -> Vec<(usize, String)> {
        let mut out = Vec::new();
        for i in 0..self.n {
            let Some(now) = self.pod_state(i).await else {
                // A transient API error is not a finding; a pod that stays
                // missing fails the next availability probe.
                continue;
            };
            let was = &self.expected[i];
            if now.uid != was.uid {
                out.push((
                    i,
                    "the pod was replaced (evicted or deleted by someone else)".to_owned(),
                ));
            } else if now.restarts > was.restarts {
                let why = now.last_reason.clone().unwrap_or_else(|| "unknown".into());
                out.push((
                    i,
                    format!(
                        "the container restarted on its own ({} -> {} restarts, last exit: {why})",
                        was.restarts, now.restarts
                    ),
                ));
            }
            self.expected[i] = now;
        }
        out
    }

    pub async fn new_panics(&mut self, i: usize) -> Vec<String> {
        let pod = self.pod(i);
        let mut args = vec!["logs", pod.as_str(), "-c", "animusd", "--timestamps"];
        let since = self.since[i].clone();
        if let Some(s) = &since {
            args.push("--since-time");
            args.push(s);
        }
        let Ok(logs) = self.kc(&args, Duration::from_secs(60)).await else {
            return Vec::new();
        };
        if let Some(t) = last_log_stamp(&logs) {
            self.since[i] = Some(t);
        }
        logs.lines()
            .filter(|l| l.contains("panicked at"))
            .map(str::to_owned)
            .collect()
    }

    /// Wait until pod `i` is a different pod from `old_uid` and Ready, then
    /// record it as the expected state.
    async fn wait_replaced(
        &mut self,
        i: usize,
        old_uid: &str,
        budget: Duration,
    ) -> Result<Duration, String> {
        let t0 = Instant::now();
        loop {
            if let Some(s) = self.pod_state(i).await
                && s.uid != old_uid
                && s.ready
            {
                self.expected[i] = s;
                return Ok(t0.elapsed());
            }
            if t0.elapsed() > budget {
                return Err(format!(
                    "[availability] pod {} was not recreated and Ready within {budget:?}",
                    self.pod(i)
                ));
            }
            tokio::time::sleep(Duration::from_secs(2)).await;
        }
    }

    async fn delete_and_wait(&mut self, i: usize, force: bool) -> Result<Duration, String> {
        // The dead pod's log is gone with it: scan it first.
        let panics = self.new_panics(i).await;
        if let Some(p) = panics.first() {
            return Err(format!("[node-panic] {}: {p}", self.pod(i)));
        }
        let old = self.expected[i].uid.clone();
        let pod = self.pod(i);
        let mut args = vec!["delete", "pod", pod.as_str(), "--wait=true"];
        if force {
            args.extend(["--grace-period=0", "--force"]);
        }
        self.kc(&args, Duration::from_secs(240))
            .await
            .map_err(|e| format!("[availability] {e}"))?;
        self.wait_replaced(i, &old, Duration::from_secs(600)).await
    }

    pub async fn force_delete(&mut self, i: usize, epoch: u64) -> Result<String, String> {
        let d = self.delete_and_wait(i, true).await?;
        Ok(format!(
            "epoch {epoch}: force-delete pod {} (SIGKILL), Ready again after {d:?}",
            self.pod(i)
        ))
    }

    pub async fn rolling_restart(&mut self, epoch: u64) -> Result<String, String> {
        let t0 = Instant::now();
        for i in (0..self.n).rev() {
            self.delete_and_wait(i, false).await?;
            // Ready is the pod's own probe; also wait for the admin port to
            // answer through the (re-established) forward before the next pod
            // goes, so the roll never takes a second node out of quorum.
            let t1 = Instant::now();
            while !admin_healthy(self.admin_addr(i)).await {
                if t1.elapsed() > Duration::from_secs(180) {
                    return Err(format!(
                        "[availability] pod {} Ready but its admin port did not answer in 180s",
                        self.pod(i)
                    ));
                }
                tokio::time::sleep(Duration::from_secs(2)).await;
            }
        }
        Ok(format!(
            "epoch {epoch}: rolling restart of all {} pods (graceful delete, one at a time) took {:?}",
            self.n,
            t0.elapsed()
        ))
    }

    /// Per-pod logs (current and previous container), `describe`, events and the
    /// `AnimusCluster` itself. Best effort.
    pub async fn save_logs(&self, out: &Path) {
        for i in 0..self.n {
            let pod = self.pod(i);
            for (suffix, extra) in [("log", None), ("previous.log", Some("--previous"))] {
                let mut args = vec!["logs", pod.as_str(), "-c", "animusd"];
                args.extend(extra);
                if let Ok(s) = self.kc(&args, Duration::from_secs(120)).await {
                    let _ = std::fs::write(out.join(format!("n{i}.{suffix}")), s);
                }
            }
        }
        for (file, args) in [
            ("pods-describe.txt", vec!["describe", "pods"]),
            (
                "k8s-events.txt",
                vec!["get", "events", "--sort-by=.lastTimestamp"],
            ),
            (
                "animuscluster.yaml",
                vec!["get", "animuscluster", "-o", "yaml"],
            ),
            ("pods.txt", vec!["get", "pods", "-o", "wide"]),
        ] {
            if let Ok(s) = self.kc(&args, Duration::from_secs(60)).await {
                let _ = std::fs::write(out.join(file), s);
            }
        }
    }

    pub fn shutdown(&mut self) {
        for f in self.forwards.drain(..) {
            f.abort();
        }
    }
}

impl Drop for KindCluster {
    fn drop(&mut self) {
        self.shutdown();
    }
}

#[test]
fn parses_pod_state_and_log_stamps() {
    let json = r#"{"metadata":{"uid":"abc"},"status":{"containerStatuses":[
        {"ready":true,"restartCount":2,"lastState":{"terminated":{"reason":"OOMKilled"}}}]}}"#;
    let s = parse_pod_state(json).expect("pod state");
    assert_eq!(s.uid, "abc");
    assert_eq!(s.restarts, 2);
    assert!(s.ready);
    assert_eq!(s.last_reason.as_deref(), Some("OOMKilled"));
    // a pod with no container status yet is not ready, zero restarts
    let s = parse_pod_state(r#"{"metadata":{"uid":"x"},"status":{}}"#).expect("pending pod");
    assert!(!s.ready && s.restarts == 0 && s.last_reason.is_none());
    assert!(parse_pod_state("not json").is_none());

    let logs =
        "2026-12-01T10:00:00.123456789Z INFO a\n2026-12-01T10:00:01.5Z WARN b\nno stamp here\n";
    assert_eq!(
        last_log_stamp(logs).as_deref(),
        Some("2026-12-01T10:00:01.5Z")
    );
    assert_eq!(last_log_stamp("plain\n"), None);
}
