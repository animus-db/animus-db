//! The soak driver's cluster backends (`docs/soak.md`).
//!
//! The soak loop (`tests/soak.rs`: epochs, workload, oracles, trend detector)
//! is backend-agnostic; everything that touches the cluster itself goes through
//! [`Backend`]:
//!
//! - [`Backend::Bare`]: real `animusd` processes on loopback (the chaos
//!   harness's `ChaosCluster`). The behaviour of the original soak, unchanged.
//! - [`Backend::Kind`]: an operator-managed `AnimusCluster` on a Kubernetes
//!   cluster (`kind`), reached through `kubectl port-forward` (workload and
//!   admin) and `kubectl exec` / `kubectl logs` (resource samples, panic scan).
//!   Set up by `scripts/soak-kind.sh`; see `kind.rs`.

pub mod kind;

use std::io::{Read, Seek, SeekFrom};
use std::net::SocketAddr;
use std::path::Path;
use std::time::Duration;

use crate::chaos_support::client::http_get;
use crate::chaos_support::cluster::ChaosCluster;

use kind::KindCluster;

/// A bare-process cluster plus the per-node log offsets of the panic scan.
pub struct Bare {
    cluster: ChaosCluster,
    log_off: Vec<u64>,
    /// Keeps the scratch data dir alive for the run's length.
    _scratch: tempfile::TempDir,
}

pub enum Backend {
    Bare(Box<Bare>),
    Kind(Box<KindCluster>),
}

fn proc_kb(pid: u32, field: &str) -> Option<u64> {
    let s = std::fs::read_to_string(format!("/proc/{pid}/status")).ok()?;
    s.lines().find_map(|l| l.strip_prefix(field)).and_then(|r| {
        r.trim_start_matches(':')
            .split_whitespace()
            .next()?
            .parse()
            .ok()
    })
}

/// `(total bytes, WAL-file bytes, SSTable file count)` under a data dir. The
/// LSM names its files `.../wal-NNNNNN` and `.../sst-NNNNNN`; the control
/// plane / shared WAL files carry `wal` in their names too.
fn walk(dir: &Path, acc: &mut (u64, u64, u64)) {
    let Ok(rd) = std::fs::read_dir(dir) else {
        return;
    };
    for e in rd.flatten() {
        let Ok(md) = e.metadata() else { continue };
        if md.is_dir() {
            walk(&e.path(), acc);
        } else {
            let name = e.file_name().to_string_lossy().into_owned();
            acc.0 += md.len();
            if name.contains("wal") {
                acc.1 += md.len();
            }
            if name.contains("sst-") {
                acc.2 += 1;
            }
        }
    }
}

/// Bytes appended to `path` since `*off`, as lines containing `panicked at`.
fn new_panics_in_file(path: &Path, off: &mut u64) -> Vec<String> {
    let Ok(mut f) = std::fs::File::open(path) else {
        return Vec::new();
    };
    let len = f.metadata().map(|m| m.len()).unwrap_or(0);
    if len < *off || f.seek(SeekFrom::Start(*off)).is_err() {
        *off = 0;
        let _ = f.seek(SeekFrom::Start(0));
    }
    let mut buf = Vec::new();
    let _ = f.read_to_end(&mut buf);
    *off += buf.len() as u64;
    String::from_utf8_lossy(&buf)
        .lines()
        .filter(|l| l.contains("panicked at"))
        .map(str::to_string)
        .collect()
}

impl Backend {
    /// Start a bare-process cluster of `n` nodes under `base`.
    pub async fn bare(n: usize, base: &Path, seed: u64, log: Option<String>) -> Self {
        let scratch = tempfile::Builder::new()
            .prefix("animus-soak-")
            .tempdir_in(base)
            .expect("soak scratch dir");
        let mut cluster = ChaosCluster::prepare(n, scratch.path(), seed).await;
        cluster.set_log_filter(log);
        cluster.start_all();
        Backend::Bare(Box::new(Bare {
            cluster,
            log_off: vec![0; n],
            _scratch: scratch,
        }))
    }

    /// Attach to the operator-managed cluster `scripts/soak-kind.sh` set up.
    pub async fn kind(n: usize) -> Self {
        Backend::Kind(Box::new(KindCluster::attach(n).await))
    }

    pub fn dynamo_addr(&self, i: usize) -> SocketAddr {
        match self {
            Backend::Bare(b) => b.cluster.dynamo_addr(i),
            Backend::Kind(k) => k.dynamo_addr(i),
        }
    }

    pub fn admin_addr(&self, i: usize) -> SocketAddr {
        match self {
            Backend::Bare(b) => b.cluster.admin_addr(i),
            Backend::Kind(k) => k.admin_addr(i),
        }
    }

    pub async fn tablet_count(&self, table: &str) -> usize {
        match self {
            Backend::Bare(b) => b.cluster.tablet_count(table).await,
            // The port-forwards expose every pod's admin port like the bare
            // loopback ports, so the same `/admin/status` read works.
            Backend::Kind(k) => k.tablet_count(table).await,
        }
    }

    /// Node `i`'s process-level series: `rss_bytes`, `threads`, `fds`,
    /// `data_bytes`, `wal_bytes`, `sst_files` (a missing one is simply absent).
    pub async fn sample_process(&self, i: usize) -> Vec<(&'static str, f64)> {
        match self {
            Backend::Bare(b) => {
                let mut row = Vec::new();
                let Some(pid) = b.cluster.pid(i) else {
                    return row;
                };
                if let Some(kb) = proc_kb(pid, "VmRSS") {
                    row.push(("rss_bytes", kb as f64 * 1024.0));
                }
                if let Some(th) = proc_kb(pid, "Threads") {
                    row.push(("threads", th as f64));
                }
                if let Ok(rd) = std::fs::read_dir(format!("/proc/{pid}/fd")) {
                    row.push(("fds", rd.count() as f64));
                }
                let mut acc = (0, 0, 0);
                walk(&b.cluster.data_dir(i), &mut acc);
                row.push(("data_bytes", acc.0 as f64));
                row.push(("wal_bytes", acc.1 as f64));
                row.push(("sst_files", acc.2 as f64));
                row
            }
            Backend::Kind(k) => k.sample_process(i).await,
        }
    }

    /// Nodes that went down without the harness doing it: a finding.
    pub async fn unexpected_exits(&mut self) -> Vec<(usize, String)> {
        match self {
            Backend::Bare(b) => b.cluster.unexpected_exits(),
            Backend::Kind(k) => k.unexpected_exits().await,
        }
    }

    /// `panicked at` lines node `i` logged since the last call.
    pub async fn new_panics(&mut self, i: usize) -> Vec<String> {
        match self {
            Backend::Bare(b) => {
                let path = b.cluster.log_path(i);
                new_panics_in_file(&path, &mut b.log_off[i])
            }
            Backend::Kind(k) => k.new_panics(i).await,
        }
    }

    /// The periodic single-node fault (`ANIMUS_SOAK_RESTART_EVERY`): bare is
    /// `kill -9` + restart, kind is a force-deleted pod (grace period 0: the
    /// kubelet SIGKILLs it) that the `StatefulSet` recreates on the same PVC.
    /// Returns the event line, or the failure to recover as an `Err`.
    pub async fn restart(&mut self, i: usize, epoch: u64) -> Result<String, String> {
        match self {
            Backend::Bare(b) => {
                b.cluster.kill9(i);
                b.cluster.start(i);
                b.log_off[i] = std::fs::metadata(b.cluster.log_path(i)).map_or(0, |m| m.len());
                Ok(format!("epoch {epoch}: kill -9 + restart n{i}"))
            }
            Backend::Kind(k) => k.force_delete(i, epoch).await,
        }
    }

    /// The periodic rolling restart (`ANIMUS_SOAK_ROLL_EVERY`, kind only): every
    /// pod, highest ordinal first, gracefully deleted and waited back to Ready
    /// before the next. `Err` is a finding (a pod that never came back).
    pub async fn rolling_restart(&mut self, epoch: u64) -> Result<String, String> {
        match self {
            Backend::Bare(_) => Err("ANIMUS_SOAK_ROLL_EVERY needs ANIMUS_SOAK_BACKEND=kind".into()),
            Backend::Kind(k) => k.rolling_restart(epoch).await,
        }
    }

    /// Everything worth keeping after a failed run, into `out`.
    pub async fn save_logs(&self, out: &Path) {
        match self {
            Backend::Bare(b) => {
                for i in 0..b.cluster.n {
                    let _ = std::fs::copy(b.cluster.log_path(i), out.join(format!("n{i}.log")));
                }
            }
            Backend::Kind(k) => k.save_logs(out).await,
        }
    }

    /// Stop the backend's own helper processes (port-forwards). The bare
    /// cluster stops on drop.
    pub fn shutdown(&mut self) {
        if let Backend::Kind(k) = self {
            k.shutdown();
        }
    }
}

/// A bounded `GET /admin/health` through a node's admin address: the shared
/// "is it answering" probe of the kind backend's bring-up and roll waits.
pub async fn admin_healthy(addr: SocketAddr) -> bool {
    matches!(
        http_get(addr, "/admin/health", Duration::from_secs(5)).await,
        Ok((200, _))
    )
}
