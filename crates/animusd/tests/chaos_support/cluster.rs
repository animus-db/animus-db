//! A bare multi-process `animusd` cluster on loopback, wired through the
//! fault proxies, with process-level faults (kill -9, SIGSTOP/SIGCONT).
//!
//! Wiring (see `proxy.rs`): node `i` really binds `127.0.0.1:P`, advertises
//! `127.0.77.(i+1):P` (`advertise_host`), and its config lists every *other*
//! node at their proxy address, so all node-to-node traffic crosses a proxy.
//! Clients (the workload, the admin probes) talk to the real addresses.

use std::net::{Ipv4Addr, SocketAddr, TcpListener as StdListener};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::Arc;
use std::time::Duration;

use serde_json::Value;
use tokio::task::JoinHandle;

use super::client::{http_get, http_post};
use super::proxy::{Faults, PortKind, spawn_proxy};

/// Ports per node, in `ClusterConfig::generate`'s order.
const STRIDE: u16 = 6;
const PORT_INTERNAL: u16 = 0;
const PORT_DYNAMO: u16 = 2;
const PORT_ADMIN: u16 = 3;
const PORT_INTRA: u16 = 4;

pub const BIN: &str = env!("CARGO_BIN_EXE_animusd");

fn proxy_ip(i: usize) -> Ipv4Addr {
    Ipv4Addr::new(127, 0, 77, (i + 1) as u8)
}

pub struct ChaosCluster {
    pub n: usize,
    base_port: u16,
    root: PathBuf,
    pub faults: Arc<Faults>,
    children: Vec<Option<Child>>,
    /// Per-node `--dir` overrides (the disk-full scenario puts each data dir
    /// on its own size-limited tmpfs); `None` = `<root>/data<i>`.
    data_dirs: Vec<Option<PathBuf>>,
    paused: Vec<bool>,
    proxies: Vec<JoinHandle<()>>,
    /// `RUST_LOG` for the node processes (`tracing` `EnvFilter` syntax); `None`
    /// leaves the node's own default (`info`).
    log_filter: Option<String>,
    /// `libfaketime` wiring for the clock-skew scenario; `None` = every node
    /// runs on the host clock.
    faketime: Option<Faketime>,
}

/// Per-node `libfaketime` offset files (see `clock.rs`).
struct Faketime {
    lib: PathBuf,
    /// Node `i`'s offset file, re-read by the preloaded library on every
    /// clock call (`FAKETIME_NO_CACHE`), so an edit takes effect live.
    files: Vec<PathBuf>,
}

impl ChaosCluster {
    /// Find `6n` consecutive free loopback ports (on 127.0.0.1 and on every
    /// proxy address) at or after a seeded start.
    fn pick_base_port(n: usize, seed: u64) -> u16 {
        let span = STRIDE * n as u16;
        let mut start = 20_000 + (seed % 9_000) as u16;
        for _ in 0..200 {
            let free = (0..span).all(|off| {
                let port = start + off;
                StdListener::bind((Ipv4Addr::LOCALHOST, port)).is_ok()
                    && (0..n).all(|i| StdListener::bind((proxy_ip(i), port)).is_ok())
            });
            if free {
                return start;
            }
            start += span;
            if start > 31_000 {
                start = 20_000;
            }
        }
        panic!("no free port range for a {n}-node chaos cluster");
    }

    /// Generate configs, start the proxies. Nodes are NOT started yet.
    pub async fn prepare(n: usize, root: &Path, seed: u64) -> Self {
        let base_port = Self::pick_base_port(n, seed);
        let out = Command::new(BIN)
            .args(["gen-config", "--nodes", &n.to_string(), "--base-port"])
            .arg(base_port.to_string())
            .output()
            .expect("run animusd gen-config");
        assert!(out.status.success(), "gen-config failed");
        let base: Value = serde_json::from_slice(&out.stdout).expect("gen-config json");

        let faults = Faults::new();
        let names: Arc<Vec<String>> = Arc::new(
            base["nodes"]
                .as_array()
                .expect("nodes")
                .iter()
                .map(|e| e["id"].as_str().expect("id").to_string())
                .collect(),
        );

        // One config per node: itself on 127.0.0.1 (+ advertise_host), every
        // other node at its proxy address.
        for i in 0..n {
            let mut cfg = base.clone();
            for (j, entry) in cfg["nodes"]
                .as_array_mut()
                .expect("nodes")
                .iter_mut()
                .enumerate()
            {
                if j == i {
                    entry["advertise_host"] = Value::String(proxy_ip(i).to_string());
                    continue;
                }
                for key in ["internal", "client", "intra", "dynamo", "admin", "console"] {
                    let a: SocketAddr = entry[key].as_str().expect("addr").parse().expect("addr");
                    entry[key] =
                        Value::String(SocketAddr::new(proxy_ip(j).into(), a.port()).to_string());
                }
            }
            std::fs::write(
                root.join(format!("cfg{i}.json")),
                serde_json::to_vec_pretty(&cfg).expect("cfg json"),
            )
            .expect("write cfg");
        }
        std::fs::create_dir_all(root.join("logs")).expect("logs dir");

        // One proxy per (node, port): proxy-ip:port -> 127.0.0.1:port.
        let mut proxies = Vec::new();
        for i in 0..n {
            for off in 0..STRIDE {
                let port = base_port + STRIDE * i as u16 + off;
                let kind = match off {
                    PORT_INTERNAL => PortKind::Internal,
                    PORT_INTRA => PortKind::Intra,
                    _ => PortKind::Other,
                };
                let h = spawn_proxy(
                    SocketAddr::new(proxy_ip(i).into(), port),
                    SocketAddr::new(Ipv4Addr::LOCALHOST.into(), port),
                    kind,
                    i,
                    Arc::clone(&faults),
                    Arc::clone(&names),
                )
                .await
                .expect("bind proxy");
                proxies.push(h);
            }
        }

        Self {
            n,
            base_port,
            root: root.to_path_buf(),
            faults,
            children: (0..n).map(|_| None).collect(),
            data_dirs: (0..n).map(|_| None).collect(),
            paused: vec![false; n],
            log_filter: None,
            faketime: None,
            proxies,
        }
    }

    fn port(&self, i: usize, off: u16) -> SocketAddr {
        SocketAddr::new(
            Ipv4Addr::LOCALHOST.into(),
            self.base_port + STRIDE * i as u16 + off,
        )
    }

    pub fn dynamo_addr(&self, i: usize) -> SocketAddr {
        self.port(i, PORT_DYNAMO)
    }

    /// Raise the cluster version to this binary's `MAX_SUPPORTED`, one
    /// finalize step at a time against whichever node is the control leader
    /// (ADR 0073 Phase 2: a fresh cluster stays at version 1 until an operator
    /// finalizes). Every version-gated apply behaviour (e.g. the seal-checked
    /// txn decisions, `Gate::TxnSealChecked`) is closed below its gate, so a
    /// chaos run that wants to exercise the shipped fixes must open them
    /// first. Panics if the target is not reached in `budget`.
    pub async fn finalize_cluster_version(&self, budget: Duration) {
        let target = u64::from(animus_control::version::MAX_SUPPORTED);
        let t0 = tokio::time::Instant::now();
        let mut active = 1u64;
        while active < target {
            assert!(
                t0.elapsed() < budget,
                "chaos bring-up: cluster version stuck at {active}, wanted {target}"
            );
            for i in 0..self.n {
                let r = http_post(
                    self.admin_addr(i),
                    "/admin/cluster-version/finalize",
                    "{}",
                    Duration::from_secs(5),
                )
                .await;
                if let Ok((200, body)) = r {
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

    pub fn admin_addr(&self, i: usize) -> SocketAddr {
        self.port(i, PORT_ADMIN)
    }

    #[allow(dead_code, reason = "used by the soak target, not chaos")]
    /// The OS pid of node `i`, if it is running.
    pub fn pid(&self, i: usize) -> Option<u32> {
        self.children[i].as_ref().map(Child::id)
    }

    #[allow(dead_code, reason = "used by the soak target, not chaos")]
    /// Node `i`'s data directory (`--dir`).
    pub fn data_dir(&self, i: usize) -> PathBuf {
        self.data_dirs[i]
            .clone()
            .unwrap_or_else(|| self.root.join(format!("data{i}")))
    }

    #[allow(dead_code, reason = "used by the disk-full scenario only")]
    /// Put node `i`'s data directory somewhere else (before it first starts).
    pub fn set_data_dir(&mut self, i: usize, dir: PathBuf) {
        assert!(self.children[i].is_none(), "node {i} already running");
        self.data_dirs[i] = Some(dir);
    }

    #[allow(dead_code, reason = "used by the clock-skew scenario only")]
    /// Run every node under `libfaketime` (`lib` = `libfaketime.so.1`) with a
    /// per-node offset file, all at offset 0, for every later `start`.
    pub fn enable_faketime(&mut self, lib: PathBuf) {
        assert!(
            self.children.iter().all(Option::is_none),
            "enable_faketime before the first start"
        );
        let files: Vec<PathBuf> = (0..self.n)
            .map(|i| self.root.join(format!("faketime{i}")))
            .collect();
        self.faketime = Some(Faketime { lib, files });
        for i in 0..self.n {
            self.set_clock_offset(i, 0);
        }
    }

    #[allow(dead_code, reason = "used by the clock-skew scenario only")]
    /// Set node `i`'s clock offset in seconds (negative = behind). A running
    /// node sees it at its next clock read; a node started afterwards boots
    /// with it (and `ProdEnv` anchors `env.now()` to the boot calendar time,
    /// so a boot-time offset skews the HLC wall component for the process's
    /// whole life).
    pub fn set_clock_offset(&self, i: usize, secs: i64) {
        let ft = self.faketime.as_ref().expect("faketime enabled");
        // Write-then-rename so the library never reads a half-written file.
        let tmp = ft.files[i].with_extension("tmp");
        std::fs::write(&tmp, format!("{secs:+}")).expect("write faketime offset");
        std::fs::rename(&tmp, &ft.files[i]).expect("install faketime offset");
    }

    #[allow(dead_code, reason = "used by the clock-skew scenario only")]
    /// Prove the skew mechanism is live, so a green run cannot be a vacuous
    /// one: every running node has `libfaketime` mapped, and `date` under the
    /// same preload environment reads a node's offset file as a real clock
    /// step. Leaves every offset at 0.
    pub fn faketime_selftest(&self) -> Result<(), String> {
        let ft = self.faketime.as_ref().expect("faketime enabled");
        for i in 0..self.n {
            let Some(pid) = self.pid(i) else { continue };
            // `spawn` returns once the kernel has exec'd; the dynamic loader
            // maps the preload a moment later, so poll for it.
            let t0 = std::time::Instant::now();
            loop {
                let maps = std::fs::read_to_string(format!("/proc/{pid}/maps"))
                    .map_err(|e| format!("read /proc/{pid}/maps: {e}"))?;
                if maps.contains("libfaketime") {
                    break;
                }
                if t0.elapsed() > Duration::from_secs(10) {
                    return Err(format!("n{i} (pid {pid}) has no libfaketime mapped"));
                }
                std::thread::sleep(Duration::from_millis(50));
            }
        }
        let epoch = |ft: &Faketime| -> Result<i64, String> {
            let out = Command::new("date")
                .arg("+%s")
                .env("LD_PRELOAD", &ft.lib)
                .env("FAKETIME_TIMESTAMP_FILE", &ft.files[0])
                .env("FAKETIME_NO_CACHE", "1")
                .env("FAKETIME_DONT_FAKE_MONOTONIC", "1")
                .output()
                .map_err(|e| format!("run date: {e}"))?;
            String::from_utf8_lossy(&out.stdout)
                .trim()
                .parse()
                .map_err(|e| format!("parse date output: {e}"))
        };
        let real = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map_or(0, |d| d.as_secs() as i64);
        for off in [3600i64, -3600] {
            self.set_clock_offset(0, off);
            let got = epoch(ft)?;
            self.set_clock_offset(0, 0);
            if (got - real - off).abs() > 10 {
                return Err(format!(
                    "offset {off:+}s read back as {:+}s under libfaketime",
                    got - real
                ));
            }
        }
        Ok(())
    }

    #[allow(dead_code, reason = "used by the soak only")]
    /// Set the nodes' log filter (`RUST_LOG` syntax) for every later `start`.
    pub fn set_log_filter(&mut self, filter: Option<String>) {
        self.log_filter = filter;
    }

    pub fn log_path(&self, i: usize) -> PathBuf {
        self.root.join("logs").join(format!("n{i}.log"))
    }

    /// Start (or restart on the same data dir) node `i`.
    pub fn start(&mut self, i: usize) {
        assert!(self.children[i].is_none(), "node {i} already running");
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_path(i))
            .expect("open node log");
        let err = log.try_clone().expect("clone log fd");
        let mut cmd = Command::new(BIN);
        if let Some(f) = &self.log_filter {
            cmd.env("RUST_LOG", f);
        }
        if let Some(ft) = &self.faketime {
            // Only `CLOCK_REALTIME` is skewed: that is what a real clock step
            // does, and every deadline in the node is monotonic. The file is
            // re-read on every call so an edit lands live.
            cmd.env("LD_PRELOAD", &ft.lib)
                .env("FAKETIME_TIMESTAMP_FILE", &ft.files[i])
                .env("FAKETIME_NO_CACHE", "1")
                .env("FAKETIME_DONT_FAKE_MONOTONIC", "1");
        }
        let child = cmd
            .arg("--config")
            .arg(self.root.join(format!("cfg{i}.json")))
            .arg("--node")
            .arg(i.to_string())
            .arg("--dir")
            .arg(self.data_dir(i))
            .env("RUST_BACKTRACE", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()
            .expect("spawn animusd");
        self.children[i] = Some(child);
        self.paused[i] = false;
    }

    pub fn start_all(&mut self) {
        for i in 0..self.n {
            self.start(i);
        }
    }

    pub fn is_running(&self, i: usize) -> bool {
        self.children[i].is_some()
    }

    /// `kill -9` and reap. No-op if already down.
    pub fn kill9(&mut self, i: usize) {
        if let Some(mut c) = self.children[i].take() {
            let _ = c.kill();
            let _ = c.wait();
        }
        self.paused[i] = false;
    }

    fn signal(&self, i: usize, sig: &str) {
        if let Some(c) = &self.children[i] {
            let _ = Command::new("kill")
                .arg(sig)
                .arg(c.id().to_string())
                .status();
        }
    }

    /// SIGSTOP: a GC / VM-stall stand-in. The kernel still accepts TCP.
    pub fn pause(&mut self, i: usize) {
        if self.children[i].is_some() && !self.paused[i] {
            self.signal(i, "-STOP");
            self.paused[i] = true;
        }
    }

    pub fn resume(&mut self, i: usize) {
        if self.paused[i] {
            self.signal(i, "-CONT");
            self.paused[i] = false;
        }
    }

    /// Nodes that exited without the harness killing them: a finding.
    pub fn unexpected_exits(&mut self) -> Vec<(usize, String)> {
        let mut out = Vec::new();
        for i in 0..self.n {
            if let Some(c) = self.children[i].as_mut()
                && let Ok(Some(status)) = c.try_wait()
            {
                out.push((i, status.to_string()));
                self.children[i] = None;
            }
        }
        out
    }

    /// Node `i`'s non-zero counters from `/admin/metrics` whose name contains
    /// any of `needles`, as `name=value` strings (empty when the node does
    /// not answer). Counters are per process, so a restarted node reports
    /// only what happened since its restart.
    pub async fn counters(&self, i: usize, needles: &[&str]) -> Vec<String> {
        let Ok((200, body)) =
            http_get(self.admin_addr(i), "/admin/metrics", Duration::from_secs(3)).await
        else {
            return Vec::new();
        };
        let Some(Value::Object(counters)) = serde_json::from_str::<Value>(&body)
            .ok()
            .and_then(|v| v.get("counters").cloned())
        else {
            return Vec::new();
        };
        counters
            .iter()
            .filter(|(k, v)| {
                needles.iter().any(|n| k.contains(n)) && v.as_f64().is_some_and(|x| x != 0.0)
            })
            .map(|(k, v)| format!("{k}={v}"))
            .collect()
    }

    /// Which live, un-paused node is the control-plane leader right now.
    pub async fn control_leader(&self) -> Option<usize> {
        for i in 0..self.n {
            if self.children[i].is_none() || self.paused[i] {
                continue;
            }
            if let Ok((200, body)) = http_get(
                self.admin_addr(i),
                "/admin/raft",
                Duration::from_millis(1500),
            )
            .await
                && serde_json::from_str::<Value>(&body)
                    .ok()
                    .and_then(|v| v["is_leader"].as_bool())
                    == Some(true)
            {
                return Some(i);
            }
        }
        None
    }

    /// Count of this table's tablets in the replicated map, per the first
    /// reachable node's `/admin/status` (best effort, for the bring-up wait).
    pub async fn tablet_count(&self, table: &str) -> usize {
        for i in 0..self.n {
            if let Ok((200, body)) =
                http_get(self.admin_addr(i), "/admin/status", Duration::from_secs(3)).await
                && let Ok(v) = serde_json::from_str::<Value>(&body)
            {
                let tablets = &v["tablets"];
                let rows: Vec<&Value> = match tablets {
                    Value::Array(a) => a.iter().collect(),
                    Value::Object(o) => o.values().collect(),
                    _ => Vec::new(),
                };
                return rows.iter().filter(|t| t["table"] == table).count();
            }
        }
        0
    }
}

impl Drop for ChaosCluster {
    fn drop(&mut self) {
        for i in 0..self.n {
            if let Some(c) = self.children[i].as_mut() {
                // A stopped process can still be SIGKILLed.
                let _ = c.kill();
                let _ = c.wait();
            }
        }
        for p in &self.proxies {
            p.abort();
        }
    }
}
