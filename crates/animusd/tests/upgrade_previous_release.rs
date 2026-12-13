//! ADR 0073 Phase 3 (P3-E, D10 `ProdEnv` tier): a **real rolling upgrade from
//! the previous release's real bytes**.
//!
//! Phase 2's `BinaryProfile` corpus models gate discipline but never runs an
//! old binary. This test does: it starts a multi-node cluster of the
//! reference build **R-1** (`ANIMUS_UPGRADE_FROM_BIN`, built from the commit
//! or tag pinned in `scripts/upgrade-from.txt` by
//! `scripts/build-upgrade-from.sh`), runs the recorded DynamoDB-wire workload
//! of the chaos harness (`chaos_support`, the `animus-test` list-append model),
//! then rolls the cluster node by node onto the **current** build exactly as
//! `docs/runbook/upgrade.md` says, driving the roll with the real `animus
//! cluster roll plan/wait` CLI, and finally finalizes. It asserts:
//!
//! * **no acked write is lost** and the history is cycle-free
//!   (`check_durability`/`check_cycles`/`check_convergence` over the recorded
//!   history plus the converged final state; an op that may have been sent and
//!   got no clean answer is `info`, never `fail`);
//! * **availability within client retries**: the longest stretch with no
//!   acknowledged write across the whole roll stays under [`STALL_BOUND`];
//! * R-1 is first finalized to its own cluster version (it runs an era of its
//!   own), then the roll converges: every `roll wait` succeeds, the era stays
//!   active, `can_finalize` becomes true, `roll.phase` is `ready_to_finalize`,
//!   `animus cluster finalize` succeeds and every node observes the new
//!   cluster version;
//! * a whole-cluster restart on the current build afterwards serves the same
//!   data (D10's "then restart-all on R").
//!
//! It also **measures D4** (ADR 0073 Phase 3, maintainer decision 2: measure
//! before building a maintenance mark): per roll step, how many tablets had
//! their replica set changed and how many snapshots were installed/shipped
//! (replica rebuild traffic), read from `/admin/status` and `/admin/metrics`.
//! It is reported (stderr, plus `<ANIMUS_UPGRADE_FROM_REPORT_DIR>/<variant>.json`),
//! never asserted: a repair is correct, only potentially wasteful. A 3-node
//! RF-3 cluster has no spare candidate (nothing can move); the 4-node variant
//! has one, which is where the churn can show.
//!
//! Variants (each a separate test, run one at a time):
//!
//! * `clean_3_nodes`: SIGTERM, leadership transfer first (the runbook as written);
//! * `spare_node_repair_churn_4_nodes`: the same on 4 nodes (D4 measurement);
//! * `kill_the_control_leader_3_nodes`: the control leader is SIGKILLed instead
//!   of transferred+stopped (an unclean stop at the roll's point of no return);
//! * `torn_wal_tail_3_nodes`: every node is SIGKILLed and a partial record is
//!   appended to its control and shared WAL before it restarts on the new
//!   binary (a power cut mid-append), so the new binary's recovery reads
//!   the old binary's torn files.
//!
//! **Transactions** (issue #1238, closed 2026-10-10): multi-key transactions
//! are ON by default (`ANIMUS_UPGRADE_FROM_TXN=0` turns them off). They used
//! to be off because the pinned R-1 `ac57d56a` predates `efcaa6cb` (ADR 0018
//! section 2, an intent carries the committed value it shadows) and showed
//! three defects, none of them the roll's mechanics:
//!
//! 0. A legacy (v1, tag 1) intent, written by an R-1 that predates
//!    `efcaa6cb`, carries no `prior`, so aborting it after LSM GC can
//!    tombstone an acknowledged committed value (seen as `[durability]` in the
//!    SIGKILL variant and `[restart-all]` data loss in the clean one).
//! 1. `ac57d56a` itself lost acknowledged writes under transactions plus
//!    replica repair with no upgrade at all (`ANIMUS_UPGRADE_FROM_CONTROL=
//!    same-binary` reproduced it): the same bug.
//! 2. `efcaa6cb` introduced `txn-envelope` v2 (intent tag 2), which the
//!    current build used to write ungated, so an R-1 replica without tag 2
//!    panicked on an upgraded node's repair snapshot (#1237, fixed by #1240:
//!    the snapshot sender ships v1 until `Gate::GlobalTables` opens).
//!
//! The R-1 pin moved to `f6709564`, which contains `efcaa6cb`: its intents are
//! v2 and carry their prior (0 and 1 do not apply), and it decodes tag 2 (2
//! does not apply). Rolling with transactions *from a release older than
//! `efcaa6cb`* is unsupported (ADR 0073's 2026-10-10 amendment).
//!
//! **Issue #1355 (2026-10-23):** `f6709564` still had no durable resolved-txn
//! marker and no replay fence (#1243/#1251/#1242/#1247): a replica restarted onto
//! the current build replayed a stale `TxnStage` over R-1's engine and diverged
//! (`[eventual-prefix]`, `[restart-all]`, about 1 run in 35). The pin moved to
//! `f97451d58`, which has them; rolling with transactions from a tree older than
//! #1251 is unsupported (ADR 0073's 2026-10-23 amendment). That R-1 runs a
//! version era of its own (cluster version 6): it bootstraps with the era
//! active, so the roll needs no era start, only the finalize steps from its
//! active version up to this tree's `MAX_SUPPORTED`.
//!
//! **A missing reference binary FAILS this test** (it is feature-gated, so a
//! job that selects it cannot silently match nothing, and the gate itself
//! panics rather than skipping). Locally: `scripts/build-upgrade-from.sh`
//! prints the path to export as `ANIMUS_UPGRADE_FROM_BIN`.
//!
//! `ProdEnv`: real processes, real time. Every wait is converged-or-timeout
//! and the whole test is timeout-guarded; a failure is a real bug, never a
//! wider timeout.

#![cfg(feature = "upgrade-from")]

#[allow(
    dead_code,
    reason = "shared with chaos.rs and soak.rs; this test uses only part of it"
)]
mod chaos_support;
mod support;

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::net::SocketAddr;
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::Ordering;
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use chaos_support::client::http_get;
use chaos_support::workload::{self, CLIENTS, KEYS, Shared};
use serde_json::{Value, json};

/// The build under test (this checkout).
const COMPILED_BIN: &str = env!("CARGO_BIN_EXE_animusd");

/// The build under test: `ANIMUS_UPGRADE_CURRENT_BIN` if set (A/B runs of two
/// trees that share a target dir copy each tree's binary out and point here),
/// else the binary cargo built next to this test.
fn current_bin() -> String {
    std::env::var("ANIMUS_UPGRADE_CURRENT_BIN").unwrap_or_else(|_| COMPILED_BIN.to_string())
}

/// No acknowledged write for longer than this, at any point of the roll, is an
/// availability failure (a leader election, a restart and a catch-up are all
/// well inside it; the workload's clients do not retry, so a stall here means
/// every node refused or timed out for this long).
const STALL_BOUND: Duration = Duration::from_secs(30);
/// While no write has been acknowledged for this long (and again every multiple
/// of it) the stall tracker prints every node's live admin state.
const STALL_DUMP_AFTER: Duration = Duration::from_secs(10);
/// One roll step's `animus cluster roll wait` budget (the CLI default).
const WAIT_TIMEOUT: &str = "5m";
/// How long a SIGTERMed node may take to exit (a pod's grace period is 90 s).
const STOP_DEADLINE: Duration = Duration::from_secs(60);
/// The whole test.
const TEST_DEADLINE: Duration = Duration::from_secs(1200);
/// Tablets of the workload table (provisioned so the ADR 0067 loop splits it).
const TABLETS: u64 = 4;

/// One test at a time: they share the process tree budget and port space.
static SERIAL: Mutex<()> = Mutex::new(());

#[derive(Clone, Copy, PartialEq, Eq, Debug)]
enum Variant {
    Clean,
    KillLeader,
    TornTail,
}

impl Variant {
    fn name(self, nodes: usize) -> String {
        match self {
            Variant::Clean if nodes == 3 => "clean_3_nodes".into(),
            Variant::Clean => format!("spare_node_repair_churn_{nodes}_nodes"),
            Variant::KillLeader => format!("kill_the_control_leader_{nodes}_nodes"),
            Variant::TornTail => format!("torn_wal_tail_{nodes}_nodes"),
        }
    }
}

// ---- the reference environment ---------------------------------------------

struct Refs {
    prev_bin: PathBuf,
    prev_ref: String,
    cli: PathBuf,
}

/// Resolve the reference binary and the CLI, or **panic**: a missing R-1 must
/// never turn this test into a silent pass.
fn refs() -> Refs {
    let prev_bin = std::env::var("ANIMUS_UPGRADE_FROM_BIN").unwrap_or_else(|_| {
        panic!(
            "ANIMUS_UPGRADE_FROM_BIN is not set. This test needs the previous release's real \
             `animusd` binary (ADR 0073 Phase 3, D10) and refuses to skip: run \
             `scripts/build-upgrade-from.sh` and export the path it prints."
        )
    });
    let prev_bin = PathBuf::from(prev_bin);
    assert!(
        prev_bin.is_file(),
        "ANIMUS_UPGRADE_FROM_BIN={} is not a file",
        prev_bin.display()
    );
    let cli = std::env::var("ANIMUS_CLI_BIN").map_or_else(
        |_| {
            Path::new(&current_bin())
                .parent()
                .expect("animusd binary has a parent dir")
                .join("animus")
        },
        PathBuf::from,
    );
    assert!(
        cli.is_file(),
        "the `animus` CLI binary is missing at {} (build it with `cargo build -p animus-cli`, or \
         point ANIMUS_CLI_BIN at it)",
        cli.display()
    );
    let prev_ref = std::env::var("ANIMUS_UPGRADE_FROM_REF").unwrap_or_else(|_| "(unset)".into());
    Refs {
        prev_bin,
        prev_ref,
        cli,
    }
}

// ---- a multi-process cluster -----------------------------------------------

struct NodeAddrs {
    id: String,
    dynamo: SocketAddr,
    admin: SocketAddr,
}

struct RollCluster {
    root: PathBuf,
    cfg: PathBuf,
    nodes: Vec<NodeAddrs>,
    children: Vec<Option<Child>>,
}

impl RollCluster {
    /// A config generated by the **reference** binary (so R-1 certainly parses
    /// it) with every port replaced by a reserved free one.
    fn prepare(n: usize, root: &Path, prev_bin: &Path) -> Self {
        let out = Command::new(prev_bin)
            .args(["gen-config", "--nodes", &n.to_string()])
            .output()
            .expect("run the reference animusd gen-config");
        assert!(out.status.success(), "reference gen-config failed");
        let mut cfg: Value = serde_json::from_slice(&out.stdout).expect("gen-config json");
        let ports = support::free_addrs(6 * n);
        let mut nodes = Vec::new();
        for (i, entry) in cfg["nodes"]
            .as_array_mut()
            .expect("nodes")
            .iter_mut()
            .enumerate()
        {
            for (k, key) in ["internal", "client", "dynamo", "admin", "intra", "console"]
                .iter()
                .enumerate()
            {
                entry[*key] = Value::String(ports[6 * i + k].to_string());
            }
            nodes.push(NodeAddrs {
                id: entry["id"].as_str().expect("id").to_string(),
                dynamo: ports[6 * i + 2],
                admin: ports[6 * i + 3],
            });
        }
        let path = root.join("cluster.json");
        std::fs::write(&path, serde_json::to_vec_pretty(&cfg).expect("cfg")).expect("write cfg");
        std::fs::create_dir_all(root.join("logs")).expect("logs dir");
        Self {
            root: root.to_path_buf(),
            cfg: path,
            children: (0..n).map(|_| None).collect(),
            nodes,
        }
    }

    fn n(&self) -> usize {
        self.nodes.len()
    }

    fn log_path(&self, i: usize) -> PathBuf {
        self.root.join("logs").join(format!("n{i}.log"))
    }

    fn data_dir(&self, i: usize) -> PathBuf {
        self.root.join(format!("data{i}"))
    }

    fn index_of(&self, id: &str) -> usize {
        self.nodes
            .iter()
            .position(|n| n.id == id)
            .unwrap_or_else(|| panic!("unknown node id {id}"))
    }

    /// Start (or restart on the same data dir) node `i` with `bin`.
    fn start(&mut self, i: usize, bin: &Path) {
        assert!(self.children[i].is_none(), "node {i} already running");
        let log = std::fs::OpenOptions::new()
            .create(true)
            .append(true)
            .open(self.log_path(i))
            .expect("open node log");
        let err = log.try_clone().expect("clone log fd");
        let child = Command::new(bin)
            .arg("--config")
            .arg(&self.cfg)
            .arg("--node")
            .arg(i.to_string())
            .arg("--dir")
            .arg(self.data_dir(i))
            .env("RUST_BACKTRACE", "1")
            .stdin(Stdio::null())
            .stdout(Stdio::from(log))
            .stderr(Stdio::from(err))
            .spawn()
            .unwrap_or_else(|e| panic!("spawn {}: {e}", bin.display()));
        self.children[i] = Some(child);
    }

    /// SIGTERM and wait for a clean exit. Returns how long the stop took.
    fn stop_graceful(&mut self, i: usize) -> Duration {
        let t0 = Instant::now();
        let mut child = self.children[i].take().expect("node is running");
        let _ = Command::new("kill")
            .args(["-TERM", &child.id().to_string()])
            .status();
        loop {
            match child.try_wait().expect("try_wait") {
                Some(status) => {
                    assert!(
                        status.success() || t0.elapsed() < STOP_DEADLINE,
                        "node {i} exited with {status} after SIGTERM"
                    );
                    return t0.elapsed();
                }
                None if t0.elapsed() > STOP_DEADLINE => {
                    let _ = child.kill();
                    let _ = child.wait();
                    panic!(
                        "node {i} did not exit within {STOP_DEADLINE:?} of SIGTERM (graceful \
                         shutdown hang)\n{}",
                        self.log_tail(i)
                    );
                }
                None => std::thread::sleep(Duration::from_millis(100)),
            }
        }
    }

    /// `kill -9` and reap.
    fn kill9(&mut self, i: usize) {
        if let Some(mut c) = self.children[i].take() {
            let _ = c.kill();
            let _ = c.wait();
        }
    }

    /// Append a partial record (a tear mid-append) to every control and shared
    /// WAL file of node `i`. Returns the files torn.
    fn tear_wal_tails(&self, i: usize) -> Vec<PathBuf> {
        fn walk(dir: &Path, out: &mut Vec<PathBuf>) {
            let Ok(rd) = std::fs::read_dir(dir) else {
                return;
            };
            for e in rd.flatten() {
                let p = e.path();
                if p.is_dir() {
                    walk(&p, out);
                } else if matches!(
                    p.file_name().and_then(|n| n.to_str()),
                    Some("raft.wal" | "raftkv.wal.shared")
                ) {
                    out.push(p);
                }
            }
        }
        let mut files = Vec::new();
        walk(&self.data_dir(i), &mut files);
        for f in &files {
            use std::io::Write as _;
            let mut h = std::fs::OpenOptions::new()
                .append(true)
                .open(f)
                .expect("open wal for tearing");
            h.write_all(&[0xFF; 13]).expect("tear wal tail");
        }
        files
    }

    fn log_tail(&self, i: usize) -> String {
        let text = std::fs::read_to_string(self.log_path(i)).unwrap_or_default();
        let lines: Vec<&str> = text.lines().collect();
        let from = lines.len().saturating_sub(40);
        format!("---- node {i} log tail ----\n{}", lines[from..].join("\n"))
    }

    /// Failure diagnostics for a stuck roll wait: every live node's roll-health,
    /// per-group Raft state and (for each `tablet=N` named in `hint`) LSM and WAL
    /// state, so a catch-up wedge is self-explanatory from the CI log.
    async fn stuck_dump(&self, hint: &str) -> String {
        let mut tablets: Vec<String> = Vec::new();
        for part in hint.split("tablet=").skip(1) {
            let t: String = part.chars().take_while(char::is_ascii_digit).collect();
            if !t.is_empty() && !tablets.contains(&t) {
                tablets.push(t);
            }
        }
        let mut out = String::new();
        // Two samples ten seconds apart: whether the stuck group's apply is
        // frozen or merely slower than the commit rate shows in the deltas.
        for sample in 0..2 {
            if sample == 1 {
                tokio::time::sleep(Duration::from_secs(10)).await;
                out.push_str("==== second sample, 10s later ====\n");
            }
            out.push_str(&self.stuck_dump_once(&tablets).await);
        }
        out
    }

    async fn stuck_dump_once(&self, tablets: &[String]) -> String {
        let mut out = String::new();
        for i in 0..self.n() {
            if self.children[i].is_none() {
                continue;
            }
            let mut paths = vec![
                "/admin/roll-health".to_string(),
                "/admin/raftkv".to_string(),
                "/admin/metrics".to_string(),
            ];
            for t in tablets {
                paths.push(format!("/admin/storage/lsm?tablet={t}"));
                paths.push(format!("/admin/storage/wal?tablet={t}"));
            }
            for p in paths {
                let body = match http_get(self.nodes[i].admin, &p, Duration::from_secs(5)).await {
                    Ok((s, b)) => format!("{s} {b}"),
                    Err(e) => format!("error: {e:?}"),
                };
                out.push_str(&format!("---- node {i} GET {p} ----\n{body}\n"));
            }
        }
        out
    }

    async fn admin_json(&self, i: usize, path: &str) -> Option<Value> {
        match http_get(self.nodes[i].admin, path, Duration::from_secs(5)).await {
            Ok((200, body)) => serde_json::from_str(&body).ok(),
            _ => None,
        }
    }

    /// The control leader's index, per any live node.
    async fn control_leader(&self) -> Option<usize> {
        for i in 0..self.n() {
            if self.children[i].is_none() {
                continue;
            }
            if let Some(v) = self.admin_json(i, "/admin/raft").await
                && let Some(l) = v["leader"].as_str()
                && self.nodes.iter().any(|n| n.id == l)
            {
                return Some(self.index_of(l));
            }
        }
        None
    }
}

impl Drop for RollCluster {
    fn drop(&mut self) {
        let panicking = std::thread::panicking();
        for i in 0..self.children.len() {
            if panicking {
                eprintln!("{}", self.log_tail(i));
            }
            if let Some(c) = self.children[i].as_mut() {
                let _ = c.kill();
                let _ = c.wait();
            }
        }
    }
}

// ---- the CLI ----------------------------------------------------------------

/// Run `animus <args>`; `(success, stdout, stderr)`.
async fn cli(bin: &Path, args: &[&str]) -> (bool, String, String) {
    let bin = bin.to_path_buf();
    let args: Vec<String> = args.iter().map(|s| (*s).to_string()).collect();
    tokio::task::spawn_blocking(move || {
        let out = Command::new(&bin).args(&args).output().expect("run animus");
        (
            out.status.success(),
            String::from_utf8_lossy(&out.stdout).into_owned(),
            String::from_utf8_lossy(&out.stderr).into_owned(),
        )
    })
    .await
    .expect("cli task")
}

// ---- D4 measurement -----------------------------------------------------------

const COUNTERS: [&str; 6] = [
    "cp_snapshot_installs",
    "cp_snapshot_ships",
    "cp_reconfigure_accepted",
    "cp_engine_rebuilt",
    "cp_engine_needs_snapshot",
    "control_snapshot_installs",
];

type Tablets = BTreeMap<u64, (u64, Vec<String>)>;

struct Snap {
    /// Per live node.
    counters: BTreeMap<usize, BTreeMap<String, u64>>,
    tablets: Tablets,
}

async fn snapshot(c: &RollCluster) -> Snap {
    let mut counters = BTreeMap::new();
    let mut tablets = Tablets::new();
    for i in 0..c.n() {
        if c.children[i].is_none() {
            continue;
        }
        if let Some(m) = c.admin_json(i, "/admin/metrics").await {
            let map = COUNTERS
                .iter()
                .map(|k| ((*k).to_string(), m["counters"][*k].as_u64().unwrap_or(0)))
                .collect();
            counters.insert(i, map);
        }
        if tablets.is_empty()
            && let Some(s) = c.admin_json(i, "/admin/status").await
            && let Some(map) = s["tablets"].as_object()
        {
            for (id, t) in map {
                let mut reps: Vec<String> = t["replicas"]
                    .as_array()
                    .map(|a| {
                        a.iter()
                            .filter_map(|r| r.as_str().map(String::from))
                            .collect()
                    })
                    .unwrap_or_default();
                reps.sort();
                if let Ok(id) = id.parse() {
                    tablets.insert(id, (t["epoch"].as_u64().unwrap_or(0), reps));
                }
            }
        }
    }
    Snap { counters, tablets }
}

/// One step's repair churn. The restarted node's counters reset with its
/// process, so its contribution is its absolute value after the restart.
fn churn(before: &Snap, after: &Snap, restarted: usize) -> Value {
    let mut sums = serde_json::Map::new();
    for k in COUNTERS {
        let mut total = 0u64;
        for (node, a) in &after.counters {
            let a = a[k];
            total += if *node == restarted {
                a
            } else {
                a.saturating_sub(before.counters.get(node).map_or(0, |b| b[k]))
            };
        }
        sums.insert(k.to_string(), json!(total));
    }
    let mut replica_set_changes = 0u64;
    let mut epoch_delta = 0u64;
    for (id, (epoch, reps)) in &after.tablets {
        if let Some((e0, r0)) = before.tablets.get(id) {
            if r0 != reps {
                replica_set_changes += 1;
            }
            epoch_delta += epoch.saturating_sub(*e0);
        }
    }
    json!({
        "tablets": after.tablets.len(),
        "tablets_replica_set_changed": replica_set_changes,
        "tablet_epoch_delta": epoch_delta,
        "counters": Value::Object(sums),
    })
}

// ---- the roll ------------------------------------------------------------------

async fn poll_until<T, F, Fut>(what: &str, budget: Duration, mut f: F) -> T
where
    F: FnMut() -> Fut,
    Fut: std::future::Future<Output = Result<T, String>>,
{
    let t0 = Instant::now();
    let mut last;
    loop {
        match f().await {
            Ok(v) => return v,
            Err(e) => last = e,
        }
        assert!(
            t0.elapsed() < budget,
            "{what}: not converged within {budget:?}; last: {last}"
        );
        tokio::time::sleep(Duration::from_millis(500)).await;
    }
}

async fn run(variant: Variant, nodes: usize) {
    let refs = refs();
    let name = variant.name(nodes);
    let dir = support::panic_safe_tempdir();
    let seed = chaos_support::rng::name_seed(&name);
    eprintln!(
        "upgrade[{name}]: R-1 = {} ({}), current = {}, cli = {}",
        refs.prev_bin.display(),
        refs.prev_ref,
        current_bin(),
        refs.cli.display()
    );
    let result = tokio::time::timeout(
        TEST_DEADLINE,
        roll_scenario(variant, nodes, &name, seed, &refs, dir.path()),
    )
    .await;
    assert!(
        result.is_ok(),
        "upgrade[{name}]: exceeded {TEST_DEADLINE:?}"
    );
}

/// Walk the cluster version up to the safe target (the highest version every
/// node's binary supports), one `animus cluster finalize` per step (the CLI
/// refuses a skip), waiting until every node observes each step. Returns the
/// target. Used before the roll to finalize R-1 to its own maximum (an R-1 with
/// a version era of its own must be at its max, as an operator would have it,
/// or `roll plan` finds nothing to do: R-1 already covers the goal) and after
/// it to finalize this tree to its `MAX_SUPPORTED`.
async fn finalize_to_safe_target(c: &RollCluster, refs: &Refs) -> u64 {
    let n = c.n();
    let leader = c
        .control_leader()
        .await
        .expect("a control leader before finalize");
    let v = c
        .admin_json(leader, "/admin/cluster-version")
        .await
        .expect("cluster-version");
    let target_v = v["safe_target"].as_u64().expect("safe_target");
    let start_v = v["active"].as_u64().expect("active");
    for step_to in (start_v + 1)..=target_v {
        let step_leader = c
            .control_leader()
            .await
            .expect("a control leader before finalize step");
        let step_admin = c.nodes[step_leader].admin.to_string();
        let (ok, out, err) = cli(&refs.cli, &["cluster", "finalize", &step_admin, "--yes"]).await;
        assert!(ok, "finalize to {step_to} failed: {out} {err}");
        poll_until(
            "every node observes the finalized version",
            Duration::from_secs(60),
            || async {
                for i in 0..n {
                    let v = c.admin_json(i, "/admin/cluster-version").await;
                    if v.as_ref().map(|v| &v["active"]) != Some(&json!(step_to)) {
                        return Err(format!("node {i}: {v:?}"));
                    }
                }
                Ok(())
            },
        )
        .await;
    }
    target_v
}

#[allow(
    clippy::too_many_lines,
    reason = "one linear scenario, read top to bottom"
)]
async fn roll_scenario(
    variant: Variant,
    n: usize,
    name: &str,
    seed: u64,
    refs: &Refs,
    root: &Path,
) {
    let current = PathBuf::from(current_bin());
    // `ANIMUS_UPGRADE_FROM_RESTART_GAP_SECS` overrides; the spare-node
    // measurement variant defaults to a gap past `REPAIR_DWELL` (5 s).
    let gap = Duration::from_secs(
        std::env::var("ANIMUS_UPGRADE_FROM_RESTART_GAP_SECS")
            .ok()
            .and_then(|v| v.trim().parse().ok())
            .unwrap_or(if variant == Variant::Clean && n > 3 {
                12
            } else {
                0
            }),
    );
    // Diagnostic controls (triage aid, not run in CI): the same roll with no
    // binary change at all, to tell a mixed-version defect from a restart or
    // repair defect. `same-binary`: every restart is on R-1; `current-only`:
    // the cluster starts on the current build. Both skip the CLI/era/finalize.
    let control = std::env::var("ANIMUS_UPGRADE_FROM_CONTROL").ok();
    let (start_bin, roll_bin) = match control.as_deref() {
        None => (refs.prev_bin.clone(), current.clone()),
        Some("same-binary") => (refs.prev_bin.clone(), refs.prev_bin.clone()),
        Some("current-only") => (current.clone(), current.clone()),
        Some(other) => panic!("ANIMUS_UPGRADE_FROM_CONTROL={other}: want same-binary|current-only"),
    };
    let mut c = RollCluster::prepare(n, root, &refs.prev_bin);
    for i in 0..n {
        c.start(i, &start_bin);
    }
    let dynamo: Vec<SocketAddr> = c.nodes.iter().map(|x| x.dynamo).collect();

    // ---- bring-up on R-1 ----------------------------------------------------
    poll_until("R-1 cluster healthy", Duration::from_secs(120), || async {
        for i in 0..n {
            match c.admin_json(i, "/admin/health").await {
                Some(h) if h["ok"] == true => {}
                other => return Err(format!("node {i} health: {other:?}")),
            }
        }
        Ok(())
    })
    .await;
    workload::create_table(&dynamo, TABLETS, Duration::from_secs(120))
        .await
        .expect("bring-up: CreateTable");
    poll_until(
        "workload table splits into its tablets",
        Duration::from_secs(120),
        || async {
            let have = tablet_count(&c).await;
            if have >= TABLETS as usize {
                Ok(())
            } else {
                Err(format!("{have} of {TABLETS} tablets"))
            }
        },
    )
    .await;
    for (i, a) in dynamo.iter().enumerate() {
        workload::probe_available(*a, 1000 + i as u64, Duration::from_secs(60))
            .await
            .expect("bring-up: every R-1 node serves");
    }

    // ---- R-1's own era --------------------------------------------------------------
    // R-1 (`f97451d58`, since #1355) runs a version era of its own and boots at
    // cluster version 1 with its own maximum above that. Finalize it to that
    // maximum first, as an operator rolling R-1 -> R would have it: `roll plan`
    // only restarts a node whose binary range misses the goal (`active + 1`),
    // and R-1 already covers every version up to its own max. The controls
    // that run no binary change skip it.
    if control.is_none() {
        let r1_max = finalize_to_safe_target(&c, refs).await;
        eprintln!("upgrade[{name}]: R-1 finalized to its own cluster version {r1_max}");
    }

    // ---- workload ---------------------------------------------------------------
    // Multi-key transactions (2PC intents) are ON by default since the R-1 pin
    // moved past `efcaa6cb` (module doc, "Transactions"; #1238).
    // `ANIMUS_UPGRADE_FROM_TXN=0` turns them off, to triage a failure as
    // transaction-related or not.
    let txns = std::env::var("ANIMUS_UPGRADE_FROM_TXN")
        .ok()
        .is_none_or(|v| v.trim() != "0");
    if !txns {
        eprintln!("upgrade[{name}]: multi-key transactions are OFF (ANIMUS_UPGRADE_FROM_TXN=0)");
    }
    let mut workload_state = Shared::with_base(seed, 0, (10, 30));
    workload_state.txn_ops = txns;
    let shared = Arc::new(workload_state);
    let clients: Vec<_> = (1..=CLIENTS)
        .map(|proc| {
            let sh = Arc::clone(&shared);
            let nodes = dynamo.clone();
            tokio::spawn(async move { workload::client_loop(&sh, proc, nodes).await })
        })
        .collect();
    // The longest stretch with no acknowledged write.
    let stall = {
        let sh = Arc::clone(&shared);
        let admins: Vec<SocketAddr> = c.nodes.iter().map(|n| n.admin).collect();
        let label = name.to_string();
        tokio::spawn(async move {
            let (mut last_ok, mut last_at) = (0u64, Instant::now());
            let mut worst = Duration::ZERO;
            // Live admin state, captured while a stall is still going on (a
            // stall seen only afterwards leaves nothing to look at, #1476).
            let mut next_dump = STALL_DUMP_AFTER;
            while !sh.stop.load(Ordering::Relaxed) {
                tokio::time::sleep(Duration::from_millis(250)).await;
                let ok = sh.stats.ok_writes.load(Ordering::Relaxed);
                if ok > last_ok {
                    worst = worst.max(last_at.elapsed());
                    last_ok = ok;
                    last_at = Instant::now();
                    next_dump = STALL_DUMP_AFTER;
                } else if last_at.elapsed() >= next_dump {
                    next_dump += STALL_DUMP_AFTER;
                    let t = sh.start.elapsed().as_secs_f64();
                    let since = last_at.elapsed().as_secs();
                    for (i, a) in admins.iter().enumerate() {
                        for p in ["/admin/raft", "/admin/raftkv", "/admin/roll-health"] {
                            let body = match http_get(*a, p, Duration::from_secs(3)).await {
                                Ok((s, b)) => format!("{s} {}", clip(&b, 1500)),
                                Err(e) => format!("error: {e:?}"),
                            };
                            eprintln!(
                                "upgrade[{label}]: STALL t={t:.1}s (no ack for {since}s) n{i} {p}: {body}"
                            );
                        }
                    }
                }
            }
            worst.max(last_at.elapsed())
        })
    };
    // Let the workload settle (and any initial repair finish) before step 1.
    tokio::time::sleep(Duration::from_secs(8)).await;
    let baseline = snapshot(&c).await;

    // ---- the roll, as the runbook says --------------------------------------------
    let mut steps: Vec<Value> = Vec::new();
    // When (seconds since the workload started, the clock every history time
    // uses) each rolled node was started on its new binary, for the failure
    // digest to place an acked write against the roll.
    let mut restart_marks: Vec<(String, f64)> = Vec::new();
    // The plan is taken over the finalized R-1 cluster and followed in order; after
    // every step it is asked again (from a node that is up) and must name
    // exactly the steps that are left: `plan` is re-entrant mid-roll because
    // it probes each node's own `cluster-version` (a node that has not reported yet
    // has no recorded range). `roll wait` is judged from the restarted
    // node's own range.
    let admin0 = c.nodes[0].admin.to_string();
    let order: Vec<Value> = if control.is_some() {
        // No plan to take: followers in index order, node 0 last.
        (1..n)
            .chain(std::iter::once(0))
            .map(|i| json!({"action": "restart", "node": c.nodes[i].id}))
            .collect()
    } else {
        let plan: Value = poll_until("roll plan accepted", Duration::from_secs(120), || async {
            let (_, out, err) =
                cli(&refs.cli, &["cluster", "roll", "plan", &admin0, "--json"]).await;
            let p: Value = serde_json::from_str(out.trim())
                .map_err(|e| format!("plan output is not JSON ({e}): {out} {err}"))?;
            if p["ok"] != true {
                return Err(format!("plan refused: {}", p["refused"]));
            }
            Ok(p)
        })
        .await;
        let order = plan["steps"].as_array().expect("plan steps").clone();
        assert!(
            !order.is_empty(),
            "the plan over R-1 has nothing to roll: {plan}"
        );
        order
    };
    eprintln!("upgrade[{name}]: PLAN {}", Value::Array(order.clone()));
    let mut transfer_from: Option<String> = None;
    // The plan follows the *current* control leader (the leader rolls last), and
    // under load the leader moves on its own mid-roll, so the order taken at the
    // start goes stale. A real operator follows each fresh plan; so does this
    // loop: after every step the queue is replaced by the re-plan (below).
    let mut queue: VecDeque<Value> = order.iter().cloned().collect();
    let mut yet_to_roll: BTreeSet<String> = order
        .iter()
        .filter(|st| st["action"] == "restart")
        .map(|st| st["node"].as_str().expect("node").to_string())
        .collect();
    while let Some(first) = queue.pop_front() {
        let first = &first;
        if first["action"] == "transfer_control_leadership" {
            let from = first["from"].as_str().expect("from").to_string();
            let to = first["to"].as_str().expect("transfer target").to_string();
            transfer_from = Some(from.clone());
            // The leader may already have moved on its own; transfer only if not.
            let still_leader = c.control_leader().await.map(|l| c.nodes[l].id == from);
            if variant != Variant::KillLeader && still_leader == Some(true) {
                // The route's 409s are documented as "retry" (a third voter won
                // the election, or the lapsed arm could not complete): a real
                // orchestrator re-plans on the next pass, so re-resolve the
                // leader and re-issue, bounded. (The route itself re-arms a
                // lapsed transfer for its whole 5 s budget, #1325, so a 409 here
                // is not one lost message.)
                let mut last = String::new();
                let mut done = false;
                for attempt in 1..=3 {
                    let Some(l) = c.control_leader().await else {
                        tokio::time::sleep(Duration::from_millis(500)).await;
                        continue;
                    };
                    if c.nodes[l].id != from {
                        done = true; // the leader moved on its own
                        break;
                    }
                    let from_admin = c.nodes[l].admin.to_string();
                    let (ok, out, err) =
                        cli(&refs.cli, &["admin", "control-transfer", &from_admin, &to]).await;
                    if ok {
                        done = true;
                        break;
                    }
                    last = format!("attempt {attempt}: {out} {err}");
                    eprintln!("upgrade[{name}]: control-transfer {from} -> {to} {last}");
                }
                assert!(done, "control-transfer {from} -> {to} failed: {last}");
                poll_until(
                    "a control leader other than the old one",
                    Duration::from_secs(60),
                    || async {
                        match c.control_leader().await {
                            Some(l) if c.nodes[l].id != from => Ok(()),
                            other => Err(format!("leader {other:?}")),
                        }
                    },
                )
                .await;
            }
            continue;
        }
        assert_eq!(first["action"], "restart", "unexpected plan step: {first}");
        let id = first["node"].as_str().expect("node").to_string();
        let i = c.index_of(&id);
        let was_leader = transfer_from.as_deref() == Some(id.as_str());

        let before = snapshot(&c).await;
        let t0 = Instant::now();
        let how = match variant {
            Variant::Clean => {
                c.stop_graceful(i);
                "SIGTERM"
            }
            Variant::KillLeader if was_leader => {
                c.kill9(i);
                "SIGKILL (control leader, no transfer)"
            }
            Variant::KillLeader => {
                c.stop_graceful(i);
                "SIGTERM"
            }
            Variant::TornTail => {
                c.kill9(i);
                let torn = c.tear_wal_tails(i);
                assert!(!torn.is_empty(), "no WAL file found to tear for node {i}");
                "SIGKILL + torn WAL tail"
            }
        };
        // A slow restart (a pod's termination grace + image pull + boot) keeps
        // the node down past placement repair's dwell; this is the gap that
        // lets D4's rebuild traffic show.
        tokio::time::sleep(gap).await;
        let down = t0.elapsed();
        restart_marks.push((id.clone(), shared.start.elapsed().as_secs_f64()));
        c.start(i, &roll_bin);
        let node_admin = c.nodes[i].admin.to_string();
        if control.is_some() {
            poll_until(
                "restarted node healthy",
                Duration::from_secs(120),
                || async {
                    match c.admin_json(i, "/admin/health").await {
                        Some(h) if h["ok"] == true => Ok(()),
                        other => Err(format!("health: {other:?}")),
                    }
                },
            )
            .await;
            tokio::time::sleep(Duration::from_secs(6)).await;
        } else {
            let wait_args = [
                "cluster",
                "roll",
                "wait",
                &node_admin,
                "--node",
                &id,
                "--timeout",
                WAIT_TIMEOUT,
            ];
            let wait = cli(&refs.cli, &wait_args);
            // Catch-up curve (diagnostic): every few seconds, the rolled node's
            // per-group apply lag, so a slow catch-up shows its rate in the log.
            let sampler = async {
                let t = Instant::now();
                loop {
                    tokio::time::sleep(Duration::from_secs(3)).await;
                    if let Some(v) = c.admin_json(i, "/admin/raftkv").await {
                        let mut parts = Vec::new();
                        for g in v["groups"].as_array().into_iter().flatten() {
                            let commit = g["commit_index"].as_u64().unwrap_or(0);
                            let applied = g["engine_applied_index"].as_u64().unwrap_or(0);
                            if commit.saturating_sub(applied) > 16 {
                                parts.push(format!(
                                    "t{}:lag={} (commit {commit} applied {applied} durable {})",
                                    g["tablet"],
                                    commit - applied,
                                    g["durable_index"]
                                ));
                            }
                        }
                        if !parts.is_empty() {
                            eprintln!(
                                "upgrade[{name}]: catchup {id} +{}s {}",
                                t.elapsed().as_secs(),
                                parts.join(" ")
                            );
                        }
                    }
                }
            };
            let (ok, out, err) = tokio::select! {
                r = wait => r,
                () = sampler => unreachable!("the sampler never ends"),
            };
            if !ok {
                let dump = c.stuck_dump(&format!("{out} {err}")).await;
                panic!(
                    "roll wait {id} failed: {out} {err}\n{}\n{dump}",
                    c.log_tail(i)
                );
            }
        }
        let healthy_after = t0.elapsed();
        let after = snapshot(&c).await;
        let mut row = churn(&before, &after, i);
        row["node"] = json!(id);
        row["stop"] = json!(how);
        row["control_leader"] = json!(was_leader);
        row["stopped_ms"] = json!(down.as_millis() as u64);
        row["restart_gap_ms"] = json!(gap.as_millis() as u64);
        row["restart_to_healthy_ms"] = json!(healthy_after.saturating_sub(down).as_millis() as u64);
        eprintln!("upgrade[{name}]: step {id}: {row}");
        steps.push(row);
        yet_to_roll.remove(&id);
        if control.is_none() {
            // Re-entrancy: a fresh plan, asked of a node that is up, lists
            // exactly the restarts still to do (the not-yet-rolled nodes), in
            // the order the *current* leader implies, which may differ from the
            // first plan's if the control leader moved.
            let asked = c.nodes[i].admin.to_string();
            let p: Value = poll_until("re-plan accepted", Duration::from_secs(120), || async {
                let (_, out, err) =
                    cli(&refs.cli, &["cluster", "roll", "plan", &asked, "--json"]).await;
                let p: Value = serde_json::from_str(out.trim())
                    .map_err(|e| format!("re-plan output is not JSON ({e}): {out} {err}"))?;
                if p["ok"] != true {
                    return Err(format!("re-plan refused: {}", p["refused"]));
                }
                Ok(p)
            })
            .await;
            let steps: Vec<Value> = p["steps"].as_array().cloned().unwrap_or_default();
            let got: BTreeSet<String> = steps
                .iter()
                .filter(|st| st["action"] == "restart")
                .map(|st| st["node"].as_str().expect("node").to_string())
                .collect();
            assert_eq!(
                got, yet_to_roll,
                "re-plan after rolling {id} must list exactly the remaining nodes: {p}"
            );
            queue = steps.into();
        }
        // Let repair settle so its traffic is attributed to this step, and
        // give the workload a window on the new mix before the next one.
        tokio::time::sleep(Duration::from_secs(8)).await;
    }

    let target: u64 = if control.is_some() {
        0
    } else {
        // ---- era, finalize ---------------------------------------------------------------
        poll_until(
            "era active and ready to finalize on every node",
            Duration::from_secs(180),
            || async {
                for i in 0..n {
                    let Some(v) = c.admin_json(i, "/admin/cluster-version").await else {
                        return Err(format!("node {i}: no cluster-version"));
                    };
                    if v["era_active"] != true || v["can_finalize"] != true {
                        return Err(format!("node {i}: {v}"));
                    }
                    if v["roll"]["phase"] != "ready_to_finalize" {
                        return Err(format!("node {i}: roll phase {}", v["roll"]["phase"]));
                    }
                }
                Ok(())
            },
        )
        .await;
        let leader = c
            .control_leader()
            .await
            .expect("a control leader before finalize");
        let leader_admin = c.nodes[leader].admin.to_string();
        // The cluster version is raised one step at a time (`cluster finalize`
        // refuses a skip), up to the safe target: this tree's `MAX_SUPPORTED`.
        let target_v = finalize_to_safe_target(&c, refs).await;
        // Post-era: nothing is left to restart.
        let (_, out, err) = cli(
            &refs.cli,
            &["cluster", "roll", "plan", &leader_admin, "--json"],
        )
        .await;
        let p: Value = serde_json::from_str(out.trim())
            .unwrap_or_else(|e| panic!("final plan output is not JSON ({e}): {out} {err}"));
        assert!(
            p["steps"].as_array().is_none_or(|v| v.is_empty()),
            "a plan after finalize must be empty: {p}"
        );
        target_v
    };
    // The workload runs on across the finalize.
    tokio::time::sleep(Duration::from_secs(8)).await;
    let end = snapshot(&c).await;

    // ---- stop the workload, converge, check ------------------------------------------
    shared.stop.store(true, Ordering::Relaxed);
    for cl in clients {
        let _ = cl.await;
    }
    let worst_stall = stall.await.expect("stall tracker");
    let recovery = Duration::from_secs(60);
    for (i, a) in dynamo.iter().enumerate() {
        workload::probe_available(*a, i as u64, recovery)
            .await
            .unwrap_or_else(|e| panic!("after the roll: {e}"));
    }
    let mut violations: Vec<String> = Vec::new();
    let (fin_a, fin_b) = final_state(&dynamo, recovery, &mut violations).await;
    // A failed final read leaves its key absent, which the oracles would
    // misreport as lost acks: when a read failed, that failure is the finding.
    let (history, verdict) = workload::run_oracles(&shared, &fin_a, &fin_b);
    if violations.is_empty() {
        violations.extend(verdict.violations);
    }
    let ok_writes = shared.stats.ok_writes.load(Ordering::Relaxed);
    if ok_writes < 200 {
        violations.push(format!(
            "[non-vacuity] only {ok_writes} acknowledged writes"
        ));
    }
    if worst_stall > STALL_BOUND {
        violations.push(format!(
            "[availability] no write was acknowledged for {worst_stall:?} (bound {STALL_BOUND:?})"
        ));
    }

    // ---- restart everything on the current build ----------------------------------------
    for i in 0..n {
        c.stop_graceful(i);
    }
    for i in 0..n {
        c.start(i, &current);
    }
    poll_until(
        "whole-cluster restart on the current build",
        Duration::from_secs(120),
        || async {
            for i in 0..n {
                match c.admin_json(i, "/admin/health").await {
                    Some(h) if h["ok"] == true => {}
                    other => return Err(format!("node {i} health: {other:?}")),
                }
                if target != 0 {
                    let v = c.admin_json(i, "/admin/cluster-version").await;
                    if v.as_ref().map(|v| &v["active"]) != Some(&json!(target)) {
                        return Err(format!("node {i} cluster-version: {v:?}"));
                    }
                }
            }
            Ok(())
        },
    )
    .await;
    for (i, a) in dynamo.iter().enumerate() {
        workload::probe_available(*a, 2000 + i as u64, recovery)
            .await
            .unwrap_or_else(|e| panic!("after the whole-cluster restart: {e}"));
    }
    let mut again = Vec::new();
    let (fin_c, _) = final_state(&dynamo, recovery, &mut again).await;
    violations.extend(again);
    // The state can only have grown: a write the client gave up on (`info`,
    // timed out mid-election) may legitimately commit after the workload
    // stopped, so the check is "everything seen before is still there, in
    // order, and anything new is a write this workload really issued".
    let issued: std::collections::BTreeSet<u64> = history
        .entries
        .iter()
        .filter(|e| e.outcome == animus_test::Outcome::Invoke)
        .flat_map(|e| e.mops.iter())
        .filter_map(|m| match m {
            animus_test::history::Mop::Append { value, .. } => Some(*value),
            animus_test::history::Mop::Read { .. } => None,
        })
        .collect();
    let mut late = 0usize;
    for (k, before) in &fin_a {
        let Some(after) = fin_c.get(k).map(Vec::as_slice) else {
            continue; // its read failed; already reported
        };
        if !after.starts_with(before) {
            violations.push(format!(
                "[restart-all] key {k}: the data after the whole-cluster restart lost or reordered \
                 what was there before it (before {before:?}, after {after:?})"
            ));
            continue;
        }
        for v in &after[before.len()..] {
            late += 1;
            if !issued.contains(v) {
                violations.push(format!(
                    "[restart-all] key {k}: value {v} appeared after the restart and was never written"
                ));
            }
        }
    }
    if late > 0 {
        eprintln!(
            "upgrade[{name}]: {late} previously unacknowledged write(s) committed after the workload stopped"
        );
    }
    for i in 0..n {
        if let Ok(log) = std::fs::read_to_string(c.log_path(i)) {
            for line in log.lines().filter(|l| l.contains("panicked at")) {
                violations.push(format!("[node-panic] n{i}: {line}"));
            }
        }
    }

    // ---- report -------------------------------------------------------------------------
    // Counters reset with each restarted process, so the roll's total is the
    // sum of the per-step figures; the replica-set change is end vs baseline.
    let mut total = serde_json::Map::new();
    for k in COUNTERS {
        let sum: u64 = steps.iter().filter_map(|s| s["counters"][k].as_u64()).sum();
        total.insert(k.to_string(), json!(sum));
    }
    total.insert(
        "tablets_replica_set_changed".into(),
        churn(&baseline, &end, usize::MAX)["tablets_replica_set_changed"].clone(),
    );
    let report = json!({
        "variant": name,
        "reference": refs.prev_ref,
        "nodes": n,
        "ok_writes": ok_writes,
        "info_writes": shared.stats.info_writes.load(Ordering::Relaxed),
        "fail_writes": shared.stats.fail_writes.load(Ordering::Relaxed),
        "ok_reads": shared.stats.ok_reads.load(Ordering::Relaxed),
        "longest_write_stall_ms": worst_stall.as_millis() as u64,
        "finalized_to": target,
        "steps": steps,
        "total_over_roll": Value::Object(total),
    });
    eprintln!("upgrade[{name}]: REPORT {report}");
    if let Ok(dir) = std::env::var("ANIMUS_UPGRADE_FROM_REPORT_DIR") {
        let dir = PathBuf::from(dir);
        let _ = std::fs::create_dir_all(&dir);
        let _ = std::fs::write(
            dir.join(format!("{name}.json")),
            serde_json::to_vec_pretty(&report).expect("report"),
        );
    }
    for v in violations.iter().take(20) {
        eprintln!("upgrade[{name}]: VIOLATION {v}");
    }
    // `ANIMUS_UPGRADE_FROM_DIGEST=1` prints it on a passing run too (to try it).
    if !violations.is_empty() || std::env::var_os("ANIMUS_UPGRADE_FROM_DIGEST").is_some() {
        // The CI artifact cannot always be fetched: put what triage needs in
        // the job log itself (bounded, see `failure_digest`).
        for line in failure_digest(&c, &shared, &history, &fin_a, &restart_marks).await {
            eprintln!("upgrade[{name}]: DIGEST {line}");
        }
    }
    if !violations.is_empty()
        && let Ok(dir) = std::env::var("ANIMUS_UPGRADE_FROM_REPORT_DIR")
    {
        // Everything needed to triage offline: the recorded history, the op
        // trace of non-200 answers, and every node's log.
        let out = PathBuf::from(dir).join(format!("{name}-failure-{}", std::process::id()));
        let _ = std::fs::create_dir_all(&out);
        let _ = std::fs::write(
            out.join("history.json"),
            animus_test::export::to_json(&history),
        );
        let _ = std::fs::write(
            out.join("op-trace.txt"),
            shared.trace.lock().expect("trace").join("\n"),
        );
        let _ = std::fs::write(out.join("violations.txt"), violations.join("\n"));
        for i in 0..n {
            let _ = std::fs::copy(c.log_path(i), out.join(format!("n{i}.log")));
            // The live admin state of every node, for a stalled-group triage.
            for path in ["raft", "raftkv", "txns", "status", "metrics"] {
                let body = c
                    .admin_json(i, &format!("/admin/{path}"))
                    .await
                    .map_or_else(|| "null".into(), |v| v.to_string());
                let _ = std::fs::write(out.join(format!("n{i}.{path}.json")), body);
            }
        }
    }
    assert!(
        violations.is_empty(),
        "upgrade[{name}]: {} violation(s); first: {}",
        violations.len(),
        violations.first().map_or("", String::as_str)
    );
}

/// The node-log phrases that say a `TxnStage` was not applied as staged (the
/// stale-restage seatbelt, a blocking foreign intent, a late anchor stage, a
/// replay over an engine already ahead of it; issue #1315's hypothesis is
/// that these fire on some replicas and not on others, the same log entry
/// applying differently on the previous-release and the current build).
const TXN_LOG_PHRASES: [&str; 5] = [
    "TxnStage rejected",
    "TxnStage blocked",
    "TxnStage arrived after",
    "replayed over an engine already ahead",
    "panicked at",
];

/// `YYYY-MM-DDTHH:MM:SSZ` of a unix time (civil-from-days, no dependency).
fn rfc3339_utc(secs: u64) -> String {
    let (days, rem) = ((secs / 86_400) as i64, secs % 86_400);
    let z = days + 719_468;
    let era = z.div_euclid(146_097);
    let doe = z.rem_euclid(146_097);
    let yoe = (doe - doe / 1460 + doe / 36_524 - doe / 146_096) / 365;
    let doy = doe - (365 * yoe + yoe / 4 - yoe / 100);
    let mp = (5 * doy + 2) / 153;
    let d = doy - (153 * mp + 2) / 5 + 1;
    let m = if mp < 10 { mp + 3 } else { mp - 9 };
    let y = yoe + era * 400 + i64::from(m <= 2);
    format!(
        "{y:04}-{m:02}-{d:02}T{:02}:{:02}:{:02}Z",
        rem / 3600,
        rem % 3600 / 60,
        rem % 60
    )
}

/// The workload's op trace (`t=12.34s p1 via addr [..] -> <what>`, one line per
/// non-200 answer) as counts per 5 s bucket and answer text: whether a stall was
/// fast refusals (a `Busy`, a leaderless 503) or timeouts shows at a glance.
/// Bounded to `max_lines` lines, the earliest buckets first.
fn trace_digest(trace: &[String], max_lines: usize) -> Vec<String> {
    let mut buckets: BTreeMap<(u64, String), usize> = BTreeMap::new();
    for line in trace {
        let Some(t) = line
            .strip_prefix("t=")
            .and_then(|r| r.split_once('s'))
            .and_then(|(t, _)| t.parse::<f64>().ok())
        else {
            continue;
        };
        let what = line.split_once("-> ").map_or("?", |(_, w)| w);
        *buckets
            .entry(((t / 5.0) as u64 * 5, clip(what, 90)))
            .or_default() += 1;
    }
    buckets
        .into_iter()
        .take(max_lines)
        .map(|((b, what), n)| format!("trace t={b}..{}s x{n}: {what}", b + 5))
        .collect()
}

/// A node log's WARN/ERROR lines other than the transaction-stage noise, as one
/// line per distinct message (count, first and last timestamp): what a node
/// complained about during a stall, in the job log. At most `max_lines` lines.
fn log_warn_digest(log: &str, max_lines: usize) -> Vec<String> {
    let mut seen: BTreeMap<String, (usize, String, String)> = BTreeMap::new();
    for raw in log.lines() {
        let line = strip_ansi(raw);
        if !(line.contains(" WARN ") || line.contains(" ERROR "))
            || TXN_LOG_PHRASES.iter().any(|p| line.contains(p))
            || line.contains("TxnCommit arrived after")
        {
            continue;
        }
        let Some((ts, rest)) = line.split_once("Z ") else {
            continue;
        };
        let ts = ts.rsplit('T').next().unwrap_or(ts).to_string();
        let e = seen
            .entry(clip(rest.trim(), 110))
            .or_insert((0, ts.clone(), ts.clone()));
        e.0 += 1;
        e.2 = ts;
    }
    let mut v: Vec<_> = seen.into_iter().collect();
    v.sort_by_key(|b| std::cmp::Reverse(b.1.0));
    v.into_iter()
        .take(max_lines)
        .map(|(msg, (n, first, last))| format!("x{n} {first}..{last} {msg}"))
        .collect()
}

/// A log line without its terminal colour escapes.
fn strip_ansi(s: &str) -> String {
    let mut out = String::with_capacity(s.len());
    let mut chars = s.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch == '\u{1b}' && chars.peek() == Some(&'[') {
            for d in chars.by_ref() {
                if d.is_ascii_alphabetic() {
                    break;
                }
            }
        } else {
            out.push(ch);
        }
    }
    out
}

fn clip(s: &str, n: usize) -> String {
    if s.chars().count() <= n {
        s.to_string()
    } else {
        format!("{}...", s.chars().take(n).collect::<String>())
    }
}

/// Everything a reader of the job log needs to tell, from one failed run,
/// whether the same log entry applied differently on different replicas
/// (issue #1315): the acked appends missing from the converged state with
/// their ack times and transaction partners, the roll's restart times on the
/// same clock, every node's own consistent and eventual view of the affected
/// keys, and the node-log lines where a `TxnStage` was rejected, blocked or
/// fenced. Bounded: at most ~130 lines of at most ~300 characters.
async fn failure_digest(
    c: &RollCluster,
    shared: &Shared,
    history: &animus_test::History,
    fin: &BTreeMap<u64, Vec<u64>>,
    restart_marks: &[(String, f64)],
) -> Vec<String> {
    use animus_test::Outcome;
    use animus_test::history::Mop;
    let mut out: Vec<String> = Vec::new();
    let n = c.n();

    // The clock: history times are ns since `shared.start`.
    let now_unix = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map_or(0, |d| d.as_secs());
    let start_unix = now_unix.saturating_sub(shared.start.elapsed().as_secs());
    out.push(format!(
        "clock: workload t=0 is about {} (node-log timestamps are wall clock); \
         roll restarts at workload seconds: {}",
        rfc3339_utc(start_unix),
        restart_marks
            .iter()
            .map(|(id, t)| format!("{id}@{t:.1}s"))
            .collect::<Vec<_>>()
            .join(" ")
    ));

    out.extend(trace_digest(&shared.trace.lock().expect("trace"), 40));
    for i in 0..n {
        let log = std::fs::read_to_string(c.log_path(i)).unwrap_or_default();
        for line in log_warn_digest(&log, 12) {
            out.push(format!("n{i} warn: {line}"));
        }
    }

    // Acked appends: value -> (key, ack time s, process).
    let mut acked: BTreeMap<u64, (u64, f64, u64)> = BTreeMap::new();
    for e in history.entries.iter().filter(|e| e.outcome == Outcome::Ok) {
        for m in &e.mops {
            if let Mop::Append { key, value } = m {
                acked.insert(*value, (*key, e.time as f64 / 1e9, e.process));
            }
        }
    }
    let txns = shared.txns.lock().expect("txns").clone();
    let partner = |v: u64| -> String {
        txns.iter().find(|t| t.v0 == v || t.v1 == v).map_or_else(
            || "single".to_string(),
            |t| {
                format!(
                    "txn(k{}<-{}, k{}<-{}, acked={})",
                    t.k0, t.v0, t.k1, t.v1, t.acked
                )
            },
        )
    };
    let mut lost: BTreeMap<u64, Vec<u64>> = BTreeMap::new();
    for (v, (k, _, _)) in &acked {
        if fin.get(k).is_some_and(|l| !l.contains(v)) {
            lost.entry(*k).or_default().push(*v);
        }
    }
    let total: usize = lost.values().map(Vec::len).sum();
    out.push(format!(
        "{total} acked append(s) absent from the converged state, on {} key(s) (of {} acked appends)",
        lost.len(),
        acked.len()
    ));
    for (k, vals) in lost.iter().take(8) {
        let times: Vec<f64> = vals.iter().map(|v| acked[v].1).collect();
        let (lo, hi) = times
            .iter()
            .fold((f64::MAX, 0f64), |(a, b), t| (a.min(*t), b.max(*t)));
        out.push(format!(
            "key {k}: {} lost, acked {lo:.2}s..{hi:.2}s after workload start; final list has {} \
             value(s)",
            vals.len(),
            fin.get(k).map_or(0, Vec::len)
        ));
        for v in vals.iter().take(4) {
            let (_, t, proc) = acked[v];
            out.push(format!(
                "  lost {v}: acked at {t:.2}s by client {proc}, {}",
                partner(*v)
            ));
        }
    }
    // Transaction halves (both appends acked, one in the final state).
    let mut halves = 0;
    for t in &txns {
        let p0 = fin.get(&t.k0).is_some_and(|l| l.contains(&t.v0));
        let p1 = fin.get(&t.k1).is_some_and(|l| l.contains(&t.v1));
        if p0 != p1 && halves < 8 {
            halves += 1;
            let at = acked.get(&t.v0).or_else(|| acked.get(&t.v1)).map(|a| a.1);
            out.push(format!(
                "half-applied txn: k{}<-{} present={p0}, k{}<-{} present={p1}, acked={}, ack at {}",
                t.k0,
                t.v0,
                t.k1,
                t.v1,
                t.acked,
                at.map_or("?".to_string(), |a| format!("{a:.2}s"))
            ));
        }
    }

    // Each node's own view of the affected keys (eventual reads are served by
    // the node's own replica when it passes the freshness gate).
    let mut keys: Vec<u64> = lost.keys().copied().collect();
    for t in &txns {
        let p0 = fin.get(&t.k0).is_some_and(|l| l.contains(&t.v0));
        let p1 = fin.get(&t.k1).is_some_and(|l| l.contains(&t.v1));
        if p0 != p1 {
            keys.push(if p0 { t.k1 } else { t.k0 });
        }
    }
    keys.sort_unstable();
    keys.dedup();
    for k in keys.iter().take(6) {
        let want = lost.get(k).cloned().unwrap_or_default();
        for i in 0..n {
            let addr = c.nodes[i].dynamo;
            let cons = workload::final_read(addr, *k, Duration::from_secs(10)).await;
            let ev = workload::eventual_read(addr, *k).await;
            let show = |l: &[u64]| {
                let tail: Vec<String> = l.iter().rev().take(6).rev().map(u64::to_string).collect();
                let missing = want.iter().filter(|v| !l.contains(v)).count();
                format!(
                    "len {} tail [{}] lacks {missing}/{} lost",
                    l.len(),
                    tail.join(","),
                    want.len()
                )
            };
            out.push(format!(
                "key {k} via n{i}: consistent {} | eventual {}",
                cons.as_ref().map_or_else(|e| clip(e, 80), |l| show(l)),
                ev.as_ref().map_or("none".to_string(), |l| show(l)),
            ));
        }
    }

    // Node logs and the 2PC trackers. Per phrase: the first two and the last
    // matching line (the log spans the node's R-1 and current lifetimes).
    for i in 0..n {
        let text = std::fs::read_to_string(c.log_path(i)).unwrap_or_default();
        let mut counts = [0usize; TXN_LOG_PHRASES.len()];
        let mut shown: Vec<Vec<String>> = vec![Vec::new(); TXN_LOG_PHRASES.len()];
        for line in text.lines() {
            for (j, ph) in TXN_LOG_PHRASES.iter().enumerate() {
                if line.contains(ph) {
                    counts[j] += 1;
                    let plain = strip_ansi(line);
                    if counts[j] <= 3 {
                        shown[j].push(plain);
                    } else {
                        shown[j][2] = plain;
                    }
                }
            }
        }
        out.push(format!(
            "n{i} log line counts: {}",
            TXN_LOG_PHRASES
                .iter()
                .zip(counts)
                .map(|(p, c)| format!("'{p}'={c}"))
                .collect::<Vec<_>>()
                .join(" ")
        ));
        for l in shown.iter().flatten() {
            out.push(format!("n{i} log: {}", clip(l, 300)));
        }
        if let Some(t) = c.admin_json(i, "/admin/txns").await {
            let groups = t["groups"].as_array().cloned().unwrap_or_default();
            let len = |g: &Value, f: &str| g[f].as_array().map_or(0, Vec::len);
            out.push(format!(
                "n{i} /admin/txns: {} group(s), pending {}, unresolved_decided {}",
                groups.len(),
                groups.iter().map(|g| len(g, "pending")).sum::<usize>(),
                groups
                    .iter()
                    .map(|g| len(g, "unresolved_decided"))
                    .sum::<usize>(),
            ));
        }
    }
    out
}

/// The converged state read through two different nodes.
async fn final_state(
    nodes: &[SocketAddr],
    budget: Duration,
    violations: &mut Vec<String>,
) -> (BTreeMap<u64, Vec<u64>>, BTreeMap<u64, Vec<u64>>) {
    let mut a = BTreeMap::new();
    let mut b = BTreeMap::new();
    for key in 0..KEYS {
        match workload::final_read(nodes[0], key, budget).await {
            Ok(l) => {
                a.insert(key, l);
            }
            Err(e) => violations.push(format!("[final-read] {e}")),
        }
        match workload::final_read(nodes[1], key, budget).await {
            Ok(l) => {
                b.insert(key, l);
            }
            Err(e) => violations.push(format!("[final-read] {e}")),
        }
    }
    (a, b)
}

/// This table's tablets in the replicated map, per the first live node.
async fn tablet_count(c: &RollCluster) -> usize {
    for i in 0..c.n() {
        if let Some(s) = c.admin_json(i, "/admin/status").await
            && let Some(map) = s["tablets"].as_object()
        {
            return map
                .values()
                .filter(|t| t["table"] == workload::TABLE)
                .count();
        }
    }
    0
}

fn go(variant: Variant, nodes: usize) {
    let _guard = SERIAL.lock().unwrap_or_else(|e| e.into_inner());
    let rt = tokio::runtime::Builder::new_multi_thread()
        .worker_threads(4)
        .enable_all()
        .build()
        .expect("runtime");
    rt.block_on(run(variant, nodes));
}

#[test]
fn clean_3_nodes() {
    go(Variant::Clean, 3);
}

#[test]
fn spare_node_repair_churn_4_nodes() {
    go(Variant::Clean, 4);
}

#[test]
fn kill_the_control_leader_3_nodes() {
    go(Variant::KillLeader, 3);
}

#[test]
fn torn_wal_tail_3_nodes() {
    go(Variant::TornTail, 3);
}

#[test]
fn digest_formats_a_unix_time_as_utc() {
    assert_eq!(rfc3339_utc(0), "1970-01-01T00:00:00Z");
    assert_eq!(rfc3339_utc(1_784_000_000), "2026-07-14T03:33:20Z");
    assert_eq!(rfc3339_utc(1_791_936_000 + 3661), "2026-10-14T01:01:01Z");
}

#[test]
fn trace_digest_buckets_refusals_by_time_and_text() {
    let trace: Vec<String> = [
        "t=12.10s p1 via 127.0.0.1:1 [Append] -> 400 ThrottlingException busy",
        "t=13.90s p2 via 127.0.0.1:2 [Append] -> 400 ThrottlingException busy",
        "t=21.00s p1 via 127.0.0.1:1 [Append] -> request timed out",
        "garbage",
    ]
    .map(String::from)
    .to_vec();
    assert_eq!(
        trace_digest(&trace, 10),
        vec![
            "trace t=10..15s x2: 400 ThrottlingException busy".to_string(),
            "trace t=20..25s x1: request timed out".to_string(),
        ]
    );
}

#[test]
fn log_warn_digest_groups_by_message_and_skips_txn_noise() {
    let log = "2026-12-13T02:47:01.100000Z  WARN animus_cp_data: a group stalled\n\
               2026-12-13T02:47:09.500000Z  WARN animus_cp_data: a group stalled\n\
               2026-12-13T02:47:03.000000Z  WARN animus_cp_data: raftkv: TxnStage blocked by x\n\
               2026-12-13T02:47:04.000000Z  INFO animus_cp_data: fine\n";
    assert_eq!(
        log_warn_digest(log, 5),
        vec![
            "x2 02:47:01.100000..02:47:09.500000 WARN animus_cp_data: a group stalled".to_string()
        ]
    );
}
