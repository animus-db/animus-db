//! D-6 (`docs/resource-bounds.md` finding 4.3): the **serving-side byte cap**
//! of a scan. A replica asked for a capped scan must stop reading the engine
//! and stop collecting rows once it has more than `max_bytes` of key+value
//! bytes (the crossing row included), never materialize the whole range, and
//! resuming after the last returned key must reproduce exactly the uncapped
//! scan (the contract the DynamoDB `Query`/`Scan` paginator relies on).
//!
//! The engine is wrapped in a counting `StorageEngine` so "never materializes
//! the range" is measured, not assumed: it counts the rows `scan` returned.
//! Deterministic (ADR 0003), seed-reproducible.

use std::future::Future;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use animus_control::ProposeResult;
use animus_cp_data::RaftKvNode;
use animus_env::{EnvExt, nid};
use animus_sim::{SimEnv, Simulator};
use animus_storage::{
    Key, MemoryEngine, MergeOp, Result, StorageEngine, Value, Version, VersionHold, VersionedValue,
    WriteBatch,
};
use animus_tablet::{escape, partition_token};
use futures::executor::block_on;

const NODES: [u64; 3] = [0, 1, 2];
const ELECT: Duration = Duration::from_secs(2);
const SETTLE: Duration = Duration::from_secs(2);
const ROWS: usize = 600;
const VALUE_BYTES: usize = 4096;
const CAP: usize = 100 * 1024;

/// A `MemoryEngine` that counts the rows its `scan` hands back.
#[derive(Clone)]
struct CountingEngine {
    inner: MemoryEngine,
    scanned_rows: Arc<AtomicUsize>,
}

#[async_trait::async_trait]
impl StorageEngine for CountingEngine {
    type Snapshot = <MemoryEngine as StorageEngine>::Snapshot;

    fn hold_version(&self, version: Version) -> VersionHold {
        self.inner.hold_version(version)
    }
    async fn put(&self, key: &[u8], value: &[u8], version: Version) -> Result<()> {
        self.inner.put(key, value, version).await
    }
    async fn merge(&self, key: &[u8], value: &[u8], version: Version) -> Result<bool> {
        self.inner.merge(key, value, version).await
    }
    async fn merge_tombstone(&self, key: &[u8], version: Version) -> Result<bool> {
        self.inner.merge_tombstone(key, version).await
    }
    async fn merge_batch(&self, ops: Vec<MergeOp>) -> Result<()> {
        self.inner.merge_batch(ops).await
    }
    async fn delete(&self, key: &[u8], version: Version) -> Result<()> {
        self.inner.delete(key, version).await
    }
    async fn delete_range(&self, start: &[u8], end: &[u8], version: Version) -> Result<()> {
        self.inner.delete_range(start, end, version).await
    }
    async fn write_batch(&self, batch: WriteBatch) -> Result<()> {
        self.inner.write_batch(batch).await
    }
    async fn get(&self, key: &[u8]) -> Result<Option<VersionedValue>> {
        self.inner.get(key).await
    }
    async fn get_at(&self, key: &[u8], version: Version) -> Result<Option<VersionedValue>> {
        self.inner.get_at(key, version).await
    }
    async fn scan(&self, start: &[u8], end: &[u8]) -> Result<Vec<(Key, VersionedValue)>> {
        let rows = self.inner.scan(start, end).await?;
        self.scanned_rows.fetch_add(rows.len(), Ordering::SeqCst);
        Ok(rows)
    }
    async fn scan_at(
        &self,
        start: &[u8],
        end: &[u8],
        version: Version,
    ) -> Result<Vec<(Key, VersionedValue)>> {
        self.inner.scan_at(start, end, version).await
    }
    async fn entries(&self) -> Result<Vec<(Key, VersionedValue)>> {
        self.inner.entries().await
    }
    async fn entries_at(&self, version: Version) -> Result<Vec<(Key, VersionedValue)>> {
        self.inner.entries_at(version).await
    }
    async fn entries_with_tombstones(&self) -> Result<Vec<(Key, Option<Value>, Version)>> {
        self.inner.entries_with_tombstones().await
    }
    // Uncounted, like the LSM's metadata estimate: only `scan` rows are.
    async fn approx_bytes_in_range(&self, start: &[u8], end: Option<&[u8]>) -> Result<u64> {
        self.inner.approx_bytes_in_range(start, end).await
    }
    fn snapshot(&self) -> Self::Snapshot {
        self.inner.snapshot()
    }
    fn latest_version(&self) -> Version {
        self.inner.latest_version()
    }
}

type KvNode = RaftKvNode<SimEnv, CountingEngine>;

fn group(seed: u64) -> (Simulator, Vec<KvNode>, Vec<Arc<AtomicUsize>>) {
    let sim = Simulator::new(seed);
    let mut counters = Vec::new();
    let nodes = NODES
        .iter()
        .map(|&id| {
            let scanned_rows = Arc::new(AtomicUsize::new(0));
            counters.push(Arc::clone(&scanned_rows));
            RaftKvNode::start(
                sim.env(nid(id)),
                NODES.iter().copied().map(nid).collect(),
                CountingEngine {
                    inner: MemoryEngine::new(),
                    scanned_rows,
                },
            )
        })
        .collect();
    (sim, nodes, counters)
}

fn key(i: usize) -> Vec<u8> {
    let pk = format!("p{i:05}");
    let mut out = partition_token(pk.as_bytes()).to_vec();
    out.extend_from_slice(&escape(pk.as_bytes()));
    out
}

fn drive<T: Send + 'static>(
    sim: &mut Simulator,
    env: &SimEnv,
    budget: Duration,
    fut: impl Future<Output = T> + Send + 'static,
) -> Option<T> {
    let slot: Arc<Mutex<Option<T>>> = Arc::new(Mutex::new(None));
    let s = Arc::clone(&slot);
    env.clone().spawn_task(async move {
        let v = fut.await;
        *s.lock().unwrap() = Some(v);
    });
    sim.run_for(budget);
    slot.lock().unwrap().take()
}

fn bytes(rows: &[(Vec<u8>, Vec<u8>)]) -> usize {
    rows.iter().map(|(k, v)| k.len() + v.len()).sum()
}

/// A group with `ROWS` rows loaded and settled; returns the leader index.
fn loaded(seed: u64) -> (Simulator, Vec<KvNode>, Vec<Arc<AtomicUsize>>, usize) {
    let (mut sim, nodes, counters) = group(seed);
    sim.run_for(ELECT);
    let l = nodes
        .iter()
        .position(RaftKvNode::is_leader)
        .unwrap_or_else(|| panic!("no leader (seed={seed})"));
    let value = vec![b'x'; VALUE_BYTES];
    for i in 0..ROWS {
        assert!(matches!(
            nodes[l].put(key(i), value.clone()),
            ProposeResult::Accepted { .. }
        ));
        if i % 50 == 49 {
            sim.run_for(Duration::from_millis(200));
        }
    }
    sim.run_for(SETTLE);
    sim.run_for(SETTLE);
    (sim, nodes, counters, l)
}

/// Resume loop exactly as the DynamoDB paginator does: continue after the last
/// key while the reply total exceeds the cap.
type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

fn eventual_pages(node: &KvNode, reverse: bool, cap: usize) -> (Pairs, usize) {
    let mut out = Vec::new();
    let mut calls = 0;
    let mut start: Vec<u8> = Vec::new();
    let mut end: Option<Vec<u8>> = None;
    loop {
        calls += 1;
        let page = block_on(node.stale_scan_capped(&start, end.as_deref(), None, reverse, cap))
            .expect("scan");
        let truncated = bytes(&page) > cap;
        let last = page.last().map(|(k, _)| k.clone());
        out.extend(page);
        if !truncated {
            return (out, calls);
        }
        let mut next = last.expect("a truncated page is non-empty");
        if reverse {
            end = Some(next);
        } else {
            next.push(0x00);
            start = next;
        }
        assert!(calls < ROWS + 5, "resume loop did not terminate");
    }
}

#[test]
fn a_capped_scan_stops_early_reads_little_and_resumes_to_the_full_range() {
    let seed = 0xD6_5CA7_0001;
    let (_sim, nodes, counters, l) = loaded(seed);
    let f = (l + 1) % NODES.len();
    assert!(nodes[f].stale_read_ready(), "seed={seed}");

    let full = block_on(nodes[f].stale_scan(&[], None, None)).expect("scan");
    assert_eq!(
        full.len(),
        ROWS,
        "seed={seed}: the follower holds every row"
    );

    counters[f].store(0, Ordering::SeqCst);
    let first = block_on(nodes[f].stale_scan_capped(&[], None, None, false, CAP)).expect("scan");
    let read = counters[f].load(Ordering::SeqCst);
    let row = VALUE_BYTES + key(0).len();
    assert!(
        bytes(&first) > CAP && bytes(&first) <= CAP + row,
        "seed={seed}: the cap stops at the first row that crosses it, got {} bytes",
        bytes(&first)
    );
    assert_eq!(
        first,
        full[..first.len()],
        "seed={seed}: an in-order prefix"
    );
    // The measured property: the engine was not asked for the whole range.
    // A full read is `ROWS` rows; a capped one is the page plus a window.
    assert!(
        read < ROWS / 4,
        "seed={seed}: the capped scan read {read} of {ROWS} rows from the engine"
    );

    for reverse in [false, true] {
        let (pages, calls) = eventual_pages(&nodes[f], reverse, CAP);
        let mut want = full.clone();
        if reverse {
            want.reverse();
        }
        assert_eq!(
            pages, want,
            "seed={seed} reverse={reverse}: resuming reproduces the uncapped scan"
        );
        assert!(calls > 1, "seed={seed}: the cap actually paginated");
    }
}

#[test]
fn a_cap_above_the_range_is_the_uncapped_scan_and_limit_still_wins() {
    let seed = 0xD6_5CA7_0002;
    let (_sim, nodes, _counters, l) = loaded(seed);
    let f = (l + 1) % NODES.len();
    let full = block_on(nodes[f].stale_scan(&[], None, None)).expect("scan");
    let big = block_on(nodes[f].stale_scan_capped(&[], None, None, false, 1 << 30)).expect("scan");
    assert_eq!(big, full, "seed={seed}");
    let few =
        block_on(nodes[f].stale_scan_capped(&[], None, Some(7), false, 1 << 30)).expect("scan");
    assert_eq!(few, full[..7], "seed={seed}: limit keeps the first rows");
    let top =
        block_on(nodes[f].stale_scan_capped(&[], None, Some(7), true, 1 << 30)).expect("scan");
    let mut want: Vec<_> = full[ROWS - 7..].to_vec();
    want.reverse();
    assert_eq!(
        top, want,
        "seed={seed}: reverse limit keeps the highest rows"
    );
    let none = block_on(nodes[f].stale_scan_capped(&[], None, Some(0), false, CAP)).expect("scan");
    assert!(none.is_empty(), "seed={seed}");
}

#[test]
fn the_linearizable_capped_scan_is_bounded_the_same_way() {
    let seed = 0xD6_5CA7_0003;
    let (mut sim, nodes, _counters, l) = loaded(seed);
    let full = block_on(nodes[l].try_local_scan(&[], None, None)).expect("scan");
    assert_eq!(full.len(), ROWS, "seed={seed}");
    let n = nodes[l].clone();
    let page = drive(&mut sim, nodes[l].env(), SETTLE, async move {
        n.linearizable_scan_capped(&[], None, None, false, CAP)
            .await
    })
    .flatten()
    .unwrap_or_else(|| panic!("linearizable capped scan not served (seed={seed})"));
    assert!(bytes(&page) > CAP, "seed={seed}: stopped on the cap");
    assert!(page.len() < ROWS / 4, "seed={seed}: {} rows", page.len());
    assert_eq!(page, full[..page.len()], "seed={seed}");
}
