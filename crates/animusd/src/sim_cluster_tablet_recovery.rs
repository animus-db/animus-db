//! `sim_cluster_tablet_recovery` -- ADR 0077 phase 2 (issue #1273): a
//! seed-reproducible fault-injecting corpus for **force-new-configuration
//! recovery of a tablet group that permanently lost its voter majority**,
//! over the real `SimCluster` (six combined nodes, RF 3, `LsmEngine`s, the
//! DynamoDB wire, the real reconciler, failure detector and repair) and the
//! real operator entry point (`POST /admin/tablet/force-new-config`).
//!
//! Per seed and cell:
//!
//! 1. five wire tables; the target table's tablet has replicas `R` (3 of the
//!    6 nodes); a **survivor** `s` in `R` is chosen from the seed, the other
//!    two are the doomed pair; a healthy sibling table (at most one doomed
//!    replica) carries the cross-tablet transactions and proves healthy
//!    groups keep serving;
//! 2. acked wire writes (single-item `PutItem`s and, in the transaction
//!    cells, `TransactWriteItems` spanning the target and the sibling);
//! 3. cell-specific history: `lagging_survivor` partitions `s` from the
//!    pair and keeps acking writes through the pair (the **lost tail**);
//! 4. the pair is crashed for good; the failure detector marks it Down; the
//!    target tablet is unavailable (asserted: the premise);
//! 5. the recovery, through the real admin route: first a plan (read-only,
//!    asserted to change nothing and not to restore availability: the
//!    "un-acked recovery is refused" control), a stale `expect_last_log_index`
//!    refused, then the acknowledged run: WAL rewrite on `s`, then
//!    `CasTabletReplicas [s]`;
//! 6. oracle: availability returns; **every acked write `s` had received is
//!    present and exactly the writes it never received are gone** (the lost
//!    tail); every transaction is atomic except those acked inside the lost
//!    tail, which are partial on the recovered tablet only (the documented
//!    ADR 0077 section 12 risk); the healthy sibling served throughout; the
//!    group re-grows to RF 3 on live nodes and (cell `caught_up`) survives
//!    losing `s` afterwards, which proves the new replicas hold the data.
//!
//! Cells: `caught_up`, `lagging_survivor`, `stale_replica_returns` (a doomed
//! replica restarts un-wiped after the recovery and must neither disturb the
//! group nor keep its replica), `rerun_is_idempotent`. Controls (each
//! asserts the oracle or the refusal FAILS/holds): an unacknowledged request
//! changes nothing, a healthy group is refused, a `CasTabletReplicas` before
//! the WAL rewrite wedges the group, the strict "no acked write lost"
//! oracle does fail on the lagging cell.
//!
//! Depth: `ANIMUS_TABLET_RECOVERY_SEEDS=K` (default 1); `ANIMUS_SEED=<s>`
//! replays exactly one seed; `ANIMUS_TABLET_RECOVERY_CELL=<substring>`
//! narrows the cells. Every assertion carries the seed.

use std::collections::BTreeSet;
use std::time::Duration;

use animus_control::NodeStatus;
use animus_env::{Clock, nid};
use animus_tablet::TabletId;
use serde_json::Value;

use super::sim_cluster::SimCluster;
use crate::config::NodeRole;
use crate::{
    TXN_RESOLVER_INTERVAL, TxnResolverState, txn_resolver_decided_pass, txn_resolver_pending_pass,
};

const NODES: u64 = 6;
const TABLES: [&str; 5] = ["tr0", "tr1", "tr2", "tr3", "tr4"];
const ADMIN: &str = "/admin/tablet/force-new-config";

#[derive(Clone, Copy)]
struct Cell {
    name: &'static str,
    /// The survivor is cut off while the pair keeps acking: a lost tail.
    lagging: bool,
    /// Cross-tablet transactions between the target and the healthy sibling.
    txns: bool,
    /// A doomed replica restarts with its old disk after the recovery.
    stale_returns: bool,
    /// Repeat the acknowledged request right after the first.
    rerun: bool,
    /// After the re-grow, crash the survivor: the new replicas must serve.
    kill_survivor_after: bool,
}

const CELLS: &[Cell] = &[
    Cell {
        name: "caught_up",
        lagging: false,
        txns: true,
        stale_returns: false,
        rerun: false,
        kill_survivor_after: true,
    },
    Cell {
        name: "lagging_survivor",
        lagging: true,
        txns: true,
        stale_returns: false,
        rerun: false,
        kill_survivor_after: false,
    },
    Cell {
        name: "stale_replica_returns",
        lagging: false,
        txns: false,
        stale_returns: true,
        rerun: false,
        kill_survivor_after: false,
    },
    Cell {
        name: "rerun_is_idempotent",
        lagging: false,
        txns: false,
        stale_returns: false,
        rerun: true,
        kill_survivor_after: false,
    },
];

fn seeds() -> Vec<u64> {
    if let Some(s) = std::env::var("ANIMUS_SEED")
        .ok()
        .and_then(|s| s.parse::<u64>().ok())
    {
        return vec![s];
    }
    let k = animus_test::corpus::seeds_from_env("ANIMUS_TABLET_RECOVERY_SEEDS") as u64;
    animus_test::corpus::shard_retain((0..k).map(|i| 0x7A_B1E7 + i).collect())
}

/// The one seed the controls run on (unsharded: shard 0 only).
fn control_seed() -> Option<u64> {
    if !animus_test::corpus::owns_unsharded() {
        return None;
    }
    Some(
        std::env::var("ANIMUS_SEED")
            .ok()
            .and_then(|s| s.parse::<u64>().ok())
            .unwrap_or(0x7A_B1E7),
    )
}

fn cell_selected(name: &str) -> bool {
    std::env::var("ANIMUS_TABLET_RECOVERY_CELL")
        .ok()
        .is_none_or(|f| name.contains(&f))
}

fn node_index(id: &animus_env::NodeId) -> u64 {
    id.to_string()
        .trim_start_matches('n')
        .parse()
        .expect("nN node id")
}

fn call(c: &mut SimCluster, node: u64, op: &str, body: &str) -> (u16, String) {
    c.dynamo_fast(node, &format!("DynamoDB_20120810.{op}"), body.as_bytes())
}

fn put_once(c: &mut SimCluster, node: u64, table: &str, k: &str, v: &str) -> bool {
    let body =
        format!(r#"{{"TableName":"{table}","Item":{{"pk":{{"S":"{k}"}},"v":{{"S":"{v}"}}}}}}"#);
    call(c, node, "PutItem", &body).0 == 200
}

/// Put until acked (bounded, rotating entry nodes). `true` once acked.
fn put_acked(c: &mut SimCluster, entries: &[u64], table: &str, k: &str, v: &str) -> bool {
    for attempt in 0..60 {
        if put_once(c, entries[attempt % entries.len()], table, k, v) {
            return true;
        }
        c.run_for(Duration::from_millis(500));
    }
    false
}

/// A consistent read that must reach an answer: `Ok(None)` is "absent".
fn get_settled(
    c: &mut SimCluster,
    entries: &[u64],
    table: &str,
    k: &str,
) -> Result<Option<String>, String> {
    for attempt in 0..60 {
        let body = format!(
            r#"{{"TableName":"{table}","Key":{{"pk":{{"S":"{k}"}}}},"ConsistentRead":true}}"#
        );
        let (s, r) = call(c, entries[attempt % entries.len()], "GetItem", &body);
        if s == 200 {
            let v: Value = serde_json::from_str(&r).map_err(|e| e.to_string())?;
            return Ok(v["Item"]["v"]["S"].as_str().map(str::to_owned));
        }
        c.run_for(Duration::from_millis(500));
    }
    Err(format!("read {table}/{k} never answered"))
}

fn poll(
    c: &mut SimCluster,
    budget: Duration,
    mut done: impl FnMut(&mut SimCluster) -> Result<(), String>,
) -> Result<(), String> {
    let mut waited = Duration::ZERO;
    loop {
        match done(c) {
            Ok(()) => return Ok(()),
            Err(e) if waited >= budget => return Err(e),
            Err(_) => {
                c.run_for(Duration::from_secs(1));
                waited += Duration::from_secs(1);
            }
        }
    }
}

/// `node`'s own raw value of `table`'s hash key `pk` on its replica of
/// `tablet` (no routing, no read barrier): did this replica receive it?
fn raw_has(c: &mut SimCluster, node: u64, tablet: TabletId, pk: &str) -> bool {
    let key = crate::dynamo::item_key(&animus_item::AttributeValue::S(pk.to_owned()), None);
    c.run_with_ctx(node, move |ctx| async move {
        match ctx.edge.local_cp(tablet) {
            Some(g) => g.local_get(&key).await.is_some(),
            None => false,
        }
    })
    .unwrap_or(false)
}

fn force(
    c: &mut SimCluster,
    node: u64,
    tablet: TabletId,
    ack: bool,
    expect: Option<u64>,
) -> (u16, Value) {
    let mut body = serde_json::json!({"tablet": tablet.0, "acknowledge_data_loss": ack});
    if let Some(e) = expect {
        body["expect_last_log_index"] = serde_json::json!(e);
    }
    let (s, r) = c.admin(node, "POST", ADMIN, "", body.to_string().as_bytes());
    (s, serde_json::from_str(&r).unwrap_or(Value::String(r)))
}

/// What a run measured, for the cell's own and the controls' assertions.
struct Outcome {
    /// Acked-before-the-recovery keys of the target table that are gone.
    lost: Vec<String>,
    /// Keys the survivor had received before the recovery (never lost).
    survivor_had: BTreeSet<String>,
    /// Transactions with the target half missing and the sibling half present.
    partial: Vec<usize>,
    /// Acked transactions that fall in the lagging window.
    lag_txns: BTreeSet<usize>,
}

struct Setup {
    c: SimCluster,
    tablet: TabletId,
    survivor: u64,
    doomed: [u64; 2],
    sibling: &'static str,
    live_entries: Vec<u64>,
}

/// Steps 1-4: tables, acked history, the fault, the premise. Returns the
/// cluster with the target tablet unavailable and the history recorded.
struct History {
    acked: Vec<(String, String)>,
    txns: Vec<usize>,
    lag_keys: BTreeSet<String>,
    lag_txns: BTreeSet<usize>,
    survivor_had: BTreeSet<String>,
}

/// `SimCluster` does not run `animusd`'s background transaction resolver, so a
/// test that leaves an in-doubt record behind must drive the production passes
/// itself (the recovered survivor can hold a `Pending` anchor record whose
/// decision sat in the lost tail; only the resolver ever pushes it, and until
/// then a read of the key it covers waits). A restart drops a node's tasks, so
/// this is re-called after one.
fn spawn_resolvers(c: &SimCluster, nodes: impl IntoIterator<Item = u64>) {
    for node in nodes {
        let _decided = c.spawn_detached(node, |ctx| async move {
            let mut state = TxnResolverState::default();
            loop {
                ctx.env.sleep(TXN_RESOLVER_INTERVAL).await;
                txn_resolver_decided_pass(&ctx, &mut state).await;
            }
        });
        let _pending = c.spawn_detached(node, |ctx| async move {
            let mut state = TxnResolverState::default();
            loop {
                ctx.env.sleep(TXN_RESOLVER_INTERVAL).await;
                txn_resolver_pending_pass(&ctx, &mut state).await;
            }
        });
    }
}

fn setup(seed: u64, hint: &str) -> Setup {
    let mut c = SimCluster::new_with_lsm_engines(seed, &[NodeRole::Both; NODES as usize], 3, None);
    let _ = c.control_leader_index();
    c.run_for(Duration::from_secs(10));
    spawn_resolvers(&c, 0..NODES);
    for t in TABLES {
        let body = format!(
            r#"{{"TableName":"{t}","KeySchema":[{{"AttributeName":"pk","KeyType":"HASH"}}],"AttributeDefinitions":[{{"AttributeName":"pk","AttributeType":"S"}}]}}"#
        );
        let (s, r) = call(&mut c, 0, "CreateTable", &body);
        assert_eq!(s, 200, "{hint}: CreateTable {t}: {r}");
    }
    poll(&mut c, Duration::from_secs(90), |c| {
        let m = c.metadata(0);
        for t in TABLES {
            let ok = m
                .tablets_for_table(t)
                .next()
                .is_some_and(|(_, tab)| tab.replicas.len() == 3);
            if !ok {
                return Err(format!("{t}: tablet not placed with 3 replicas"));
            }
        }
        Ok(())
    })
    .unwrap_or_else(|e| panic!("{hint}: {e}"));
    // Initial placement piles every tablet on the first three nodes; wait for
    // rebalancing to spread them (every node holds at least two replicas) so
    // a healthy sibling exists whichever pair is doomed.
    poll(&mut c, Duration::from_secs(600), |c| {
        let m = c.metadata(0);
        let mut per: Vec<usize> = vec![0; NODES as usize];
        for t in TABLES {
            for r in &m.tablets_for_table(t).next().expect("tablet").1.replicas {
                per[node_index(r) as usize] += 1;
            }
        }
        if per.iter().all(|n| *n >= 2) {
            Ok(())
        } else {
            Err(format!("replicas per node {per:?}"))
        }
    })
    .unwrap_or_else(|e| panic!("{hint}: placement never spread: {e}"));
    let meta = c.metadata(0);
    let (tid, tab) = meta.tablets_for_table("tr0").next().expect("tr0 tablet");
    let replicas: Vec<u64> = tab.replicas.iter().map(node_index).collect();
    let survivor = replicas[(seed % 3) as usize];
    let doomed: Vec<u64> = replicas
        .iter()
        .copied()
        .filter(|n| *n != survivor)
        .collect();
    let doomed = [doomed[0], doomed[1]];
    // Healthy sibling: at most one doomed replica; prefer one on the survivor.
    let candidates: Vec<(&'static str, TabletId, Vec<u64>)> = TABLES[1..]
        .iter()
        .map(|t| {
            let (id, tb) = meta.tablets_for_table(t).next().expect("tablet");
            (
                *t,
                *id,
                tb.replicas.iter().map(node_index).collect::<Vec<u64>>(),
            )
        })
        .filter(|(_, _, r)| r.iter().filter(|n| doomed.contains(n)).count() <= 1)
        .collect();
    assert!(
        !candidates.is_empty(),
        "{hint}: no healthy sibling table for doomed {doomed:?}: {:?}",
        TABLES
            .iter()
            .map(|t| meta
                .tablets_for_table(t)
                .next()
                .map(|(_, tb)| tb.replicas.clone()))
            .collect::<Vec<_>>()
    );
    let (sibling, _, _) = candidates
        .iter()
        .find(|(_, _, r)| r.contains(&survivor))
        .unwrap_or(&candidates[0])
        .clone();
    let live_entries: Vec<u64> = (0..NODES).filter(|n| !doomed.contains(n)).collect();
    Setup {
        c,
        tablet: *tid,
        survivor,
        doomed,
        sibling,
        live_entries,
    }
}

fn history(s: &mut Setup, cell: &Cell, seed: u64, hint: &str) -> History {
    let all: Vec<u64> = (0..NODES).collect();
    let mut h = History {
        acked: Vec::new(),
        txns: Vec::new(),
        lag_keys: BTreeSet::new(),
        lag_txns: BTreeSet::new(),
        survivor_had: BTreeSet::new(),
    };
    for i in 0..12 {
        let (k, v) = (format!("a{i}"), format!("pre{i}"));
        assert!(
            put_acked(&mut s.c, &all, "tr0", &k, &v),
            "{hint}: pre-fault put {k} never acked"
        );
        h.acked.push((k, v));
    }
    let txn = |s: &mut Setup, i: usize, hint: &str| -> bool {
        let body = format!(
            r#"{{"TransactItems":[
            {{"Put":{{"TableName":"tr0","Item":{{"pk":{{"S":"x{i}"}},"v":{{"S":"t{i}"}}}}}}}},
            {{"Put":{{"TableName":"{}","Item":{{"pk":{{"S":"y{i}"}},"v":{{"S":"t{i}"}}}}}}}}]}}"#,
            s.sibling
        );
        for attempt in 0..60 {
            if call(
                &mut s.c,
                all[attempt % all.len()],
                "TransactWriteItems",
                &body,
            )
            .0 == 200
            {
                return true;
            }
            s.c.run_for(Duration::from_millis(500));
        }
        panic!("{hint}: transaction {i} never acked");
    };
    if cell.txns {
        for i in 0..4 {
            assert!(txn(s, i, hint));
            h.txns.push(i);
        }
    }
    s.c.await_replicas_caught_up("pre-fault");
    if cell.lagging {
        // Cut the survivor off from the pair; the pair keeps acking.
        for d in s.doomed {
            s.c.partition(s.survivor, d);
        }
        let entries: Vec<u64> = s.doomed.to_vec();
        for i in 0..8 {
            let (k, v) = (format!("lag{i}"), format!("lag{i}"));
            assert!(
                put_acked(&mut s.c, &entries, "tr0", &k, &v),
                "{hint}: lagging-window put {k} never acked"
            );
            h.acked.push((k.clone(), v));
            h.lag_keys.insert(k);
        }
        if cell.txns {
            for i in 4..8 {
                assert!(txn(s, i, hint));
                h.txns.push(i);
                h.lag_txns.insert(i);
            }
        }
    }
    // Record, per acked write, whether the survivor's own replica has it.
    let tablet = s.tablet;
    let survivor = s.survivor;
    for (k, _) in h.acked.clone() {
        if raw_has(&mut s.c, survivor, tablet, &k) {
            h.survivor_had.insert(k);
        }
    }
    for i in h.txns.clone() {
        if raw_has(&mut s.c, survivor, tablet, &format!("x{i}")) {
            h.survivor_had.insert(format!("x{i}"));
        }
    }
    if cell.lagging {
        assert!(
            h.lag_keys.iter().all(|k| !h.survivor_had.contains(k)),
            "{hint}: the cut-off survivor already holds a lagging-window write (vacuous cell)"
        );
    }
    let _ = seed;
    h
}

/// Crash the pair for good, wait for the detector, assert the premise.
fn lose_majority(s: &mut Setup, hint: &str) {
    // No heal: the survivor must not catch up from a pair that is about to die
    // (`heal_all` would also restart crashed nodes).
    for d in s.doomed {
        s.c.crash(d);
    }
    let doomed = s.doomed;
    poll(&mut s.c, Duration::from_secs(180), |c| {
        let m = c.metadata(s.survivor);
        for d in doomed {
            if m.members.get(&nid(d)).map(|x| x.status) != Some(NodeStatus::Down) {
                return Err(format!("node {d} not Down yet"));
            }
        }
        Ok(())
    })
    .unwrap_or_else(|e| panic!("{hint}: {e}"));
    // Premise: the target tablet cannot commit.
    let entries = s.live_entries.clone();
    for attempt in 0..3 {
        assert!(
            !put_once(
                &mut s.c,
                entries[attempt % entries.len()],
                "tr0",
                "probe",
                "p"
            ),
            "{hint}: the tablet still accepts writes with two of three replicas dead"
        );
    }
}

fn sibling_serves(s: &mut Setup, tag: &str, hint: &str) {
    let entries = s.live_entries.clone();
    let sib = s.sibling;
    assert!(
        put_acked(&mut s.c, &entries, sib, &format!("h-{tag}"), tag),
        "{hint}: the healthy sibling {sib} stopped serving ({tag})"
    );
}

fn run_cell(cell: &Cell, seed: u64) -> Outcome {
    let hint = format!(
        "seed={seed} cell={} (replay: ANIMUS_SEED={seed} ANIMUS_TABLET_RECOVERY_CELL={} cargo test -p animusd --lib sim_cluster_tablet_recovery)",
        cell.name, cell.name
    );
    let mut s = setup(seed, &hint);
    let h = history(&mut s, cell, seed, &hint);
    lose_majority(&mut s, &hint);
    let (tablet, survivor) = (s.tablet, s.survivor);
    sibling_serves(&mut s, "before", &hint);

    // Control: an unacknowledged request only plans and changes nothing.
    let (st, plan) = force(&mut s.c, survivor, tablet, false, None);
    assert_eq!(st, 200, "{hint}: plan: {plan}");
    assert_eq!(plan["applied"], false, "{hint}: {plan}");
    assert_eq!(
        plan["plan"]["survivor"],
        format!("n{survivor}"),
        "{hint}: {plan}"
    );
    assert_eq!(
        plan["plan"]["old_voters"].as_array().map(Vec::len),
        Some(3),
        "{hint}: {plan}"
    );
    let (_, plan2) = force(&mut s.c, survivor, tablet, false, None);
    assert_eq!(
        plan2["plan"]["survivor"], plan["plan"]["survivor"],
        "{hint}"
    );
    assert!(
        !put_once(&mut s.c, s.live_entries[0], "tr0", "probe", "p"),
        "{hint}: an unacknowledged recovery restored availability"
    );
    // A client write to a leader that lost its quorum is appended and never
    // acked; it extends the survivor's log. Re-plan right before the ack.
    let (_, plan3) = force(&mut s.c, survivor, tablet, false, None);
    let last = plan3["plan"]["last_log_index"]
        .as_u64()
        .expect("last index");
    // A stale reviewed plan is refused, and refusing writes nothing.
    let (st, bad) = force(&mut s.c, survivor, tablet, true, Some(last + 1));
    assert_eq!(st, 409, "{hint}: {bad}");
    sibling_serves(&mut s, "during", &hint);

    // The acknowledged recovery, through the real path.
    let (st, done) = force(&mut s.c, survivor, tablet, true, Some(last));
    assert!(st == 200, "{hint}: recovery: {st} {done}");
    assert_eq!(done["applied"], true, "{hint}: {done}");
    assert_eq!(done["control_plane_committed"], true, "{hint}: {done}");
    assert!(done["backup_file"].is_string(), "{hint}: {done}");
    assert!(done["in_doubt_txns"].is_array(), "{hint}: {done}");

    if cell.rerun {
        let (st, again) = force(&mut s.c, survivor, tablet, true, None);
        assert!(
            (st == 200 && again["backup_file"].is_null() && again["applied"] == true) || st == 409,
            "{hint}: a second acknowledged run must neither rewrite nor shrink the group again: {st} {again}"
        );
    }

    // Availability returns.
    let entries = s.live_entries.clone();
    assert!(
        put_acked(&mut s.c, &entries, "tr0", "post0", "after"),
        "{hint}: the tablet never became writable after the recovery"
    );
    let mut post = vec![("post0".to_owned(), "after".to_owned())];
    for i in 1..6 {
        let (k, v) = (format!("post{i}"), format!("after{i}"));
        assert!(
            put_acked(&mut s.c, &entries, "tr0", &k, &v),
            "{hint}: post put {k}"
        );
        post.push((k, v));
    }
    sibling_serves(&mut s, "after", &hint);

    // Oracle: exactly what the survivor had is kept; the lost tail is gone.
    let mut lost = Vec::new();
    for (k, v) in &h.acked {
        let got =
            get_settled(&mut s.c, &entries, "tr0", k).unwrap_or_else(|e| panic!("{hint}: {e}"));
        if h.survivor_had.contains(k) {
            assert_eq!(
                got.as_deref(),
                Some(v.as_str()),
                "{hint}: acked write {k} the survivor HAD is lost"
            );
        } else if got.is_none() {
            // Never received by the survivor: this is the lost tail, and it
            // can only be inside the lagging window.
            assert!(
                h.lag_keys.contains(k),
                "{hint}: acked write {k} outside the lagging window is gone"
            );
            lost.push(k.clone());
        } else {
            // Appended by the (briefly still-leading) survivor but never
            // committed or applied: kept, as if committed (ADR 0077 section 3).
            assert!(
                h.lag_keys.contains(k),
                "{hint}: {k} was not applied on the survivor yet reads back"
            );
        }
    }
    for (k, v) in &post {
        let got =
            get_settled(&mut s.c, &entries, "tr0", k).unwrap_or_else(|e| panic!("{hint}: {e}"));
        assert_eq!(
            got.as_deref(),
            Some(v.as_str()),
            "{hint}: post-recovery write {k} lost"
        );
    }
    // Transactions: atomic, except inside the lost tail.
    let mut partial = Vec::new();
    for i in &h.txns {
        let x = get_settled(&mut s.c, &entries, "tr0", &format!("x{i}"))
            .unwrap_or_else(|e| panic!("{hint}: {e}"));
        let y = get_settled(&mut s.c, &entries, s.sibling, &format!("y{i}"))
            .unwrap_or_else(|e| panic!("{hint}: {e}"));
        let t = format!("t{i}");
        match (x.as_deref(), y.as_deref()) {
            (Some(a), Some(b)) => assert!(a == t && b == t, "{hint}: txn {i} values {a} {b}"),
            (None, Some(_)) => {
                assert!(
                    h.lag_txns.contains(i),
                    "{hint}: txn {i} is partial but was not acked inside the lost tail"
                );
                partial.push(*i);
            }
            other => panic!("{hint}: txn {i} (acked) in an impossible state {other:?}"),
        }
    }

    // Re-grow to RF 3 on live nodes, including the survivor.
    let doomed = s.doomed;
    poll(&mut s.c, Duration::from_secs(300), |c| {
        let m = c.metadata(survivor);
        let t = m.tablets.get(&tablet).ok_or("tablet vanished")?;
        let ids: Vec<u64> = t.replicas.iter().map(node_index).collect();
        if ids.len() == 3 && ids.contains(&survivor) && !ids.iter().any(|n| doomed.contains(n)) {
            Ok(())
        } else {
            Err(format!("replicas {ids:?}"))
        }
    })
    .unwrap_or_else(|e| panic!("{hint}: the group did not re-grow to 3 live replicas: {e}"));

    if cell.stale_returns {
        // A doomed replica comes back with its old WAL and engine.
        s.c.restart(doomed[0]);
        spawn_resolvers(&s.c, [doomed[0]]);
        poll(&mut s.c, Duration::from_secs(180), |c| {
            if c.hosted_tablets(doomed[0]).contains(&tablet) {
                Err("the stale replica still hosts the tablet".to_string())
            } else {
                Ok(())
            }
        })
        .unwrap_or_else(|e| panic!("{hint}: {e}"));
        let entries: Vec<u64> = (0..NODES).filter(|n| *n != doomed[1]).collect();
        assert!(
            put_acked(&mut s.c, &entries, "tr0", "post-stale", "s"),
            "{hint}: the stale replica's return disturbed the group"
        );
        for (k, v) in &post {
            let got =
                get_settled(&mut s.c, &entries, "tr0", k).unwrap_or_else(|e| panic!("{hint}: {e}"));
            assert_eq!(
                got.as_deref(),
                Some(v.as_str()),
                "{hint}: {k} after the stale return"
            );
        }
    }
    if cell.kill_survivor_after {
        // The new replicas must hold the data: lose the survivor too.
        s.c.run_for(Duration::from_secs(20));
        s.c.crash(survivor);
        let entries: Vec<u64> = s
            .live_entries
            .iter()
            .copied()
            .filter(|n| *n != survivor)
            .collect();
        for (k, v) in h
            .acked
            .iter()
            .filter(|(k, _)| h.survivor_had.contains(k))
            .chain(post.iter())
        {
            let got =
                get_settled(&mut s.c, &entries, "tr0", k).unwrap_or_else(|e| panic!("{hint}: {e}"));
            assert_eq!(
                got.as_deref(),
                Some(v.as_str()),
                "{hint}: {k} missing on the re-grown replicas after the survivor died"
            );
        }
    }
    Outcome {
        lost,
        survivor_had: h.survivor_had,
        partial,
        lag_txns: h.lag_txns,
    }
}

#[test]
fn tablet_recovery_corpus() {
    for cell in CELLS.iter().filter(|c| cell_selected(c.name)) {
        for seed in seeds() {
            let o = run_cell(cell, seed);
            if cell.lagging {
                assert!(
                    !o.lost.is_empty(),
                    "seed={seed} {}: the lagging cell lost nothing (vacuous)",
                    cell.name
                );
                assert!(!o.survivor_had.is_empty());
                if cell.txns {
                    assert!(
                        o.partial.iter().all(|i| o.lag_txns.contains(i)),
                        "seed={seed}: a partial transaction outside the lost tail"
                    );
                }
            } else {
                assert!(o.lost.is_empty(), "seed={seed} {}: {:?}", cell.name, o.lost);
                assert!(
                    o.partial.is_empty(),
                    "seed={seed} {}: {:?}",
                    cell.name,
                    o.partial
                );
            }
        }
    }
}

/// Control: the strict oracle ("no acked write is lost") must FAIL on the
/// lagging cell, which loses exactly the writes the survivor never received.
/// (`tablet_recovery_corpus` asserts the precise bounded loss; this pins that
/// a strict oracle would have caught it.)
#[test]
fn control_strict_oracle_detects_the_lost_tail() {
    if !cell_selected("lagging_survivor") {
        return;
    }
    let cell = CELLS.iter().find(|c| c.lagging).expect("lagging cell");
    let Some(seed) = control_seed() else { return };
    let o = run_cell(cell, seed);
    assert!(
        !o.lost.is_empty(),
        "seed={seed}: a strict no-loss oracle would not have failed (it must)"
    );
}

/// Control: a healthy group is refused (live majority per the failure
/// detector), and nothing is written.
#[test]
fn control_a_healthy_group_is_refused() {
    if !cell_selected("healthy_refused") {
        return;
    }
    let Some(seed) = control_seed() else { return };
    let hint = format!("seed={seed} control=healthy_refused");
    let mut s = setup(seed, &hint);
    let (tablet, survivor) = (s.tablet, s.survivor);
    s.c.run_for(Duration::from_secs(10));
    let (st, plan) = force(&mut s.c, survivor, tablet, false, None);
    assert_eq!(st, 200, "{hint}: {plan}");
    let last = plan["plan"]["last_log_index"].as_u64().expect("index");
    let (st, r) = force(&mut s.c, survivor, tablet, true, Some(last));
    assert_eq!(st, 409, "{hint}: a healthy group must be refused: {r}");
    assert!(
        r["error"]
            .as_str()
            .is_some_and(|e| e.contains("live majority")),
        "{hint}: {r}"
    );
    let all: Vec<u64> = (0..NODES).collect();
    assert!(
        put_acked(&mut s.c, &all, "tr0", "still", "up"),
        "{hint}: group damaged"
    );
    // A node that is not a replica is refused too.
    let reps: Vec<u64> =
        s.c.metadata(0)
            .tablets
            .get(&tablet)
            .expect("tablet")
            .replicas
            .iter()
            .map(node_index)
            .collect();
    let outsider = (0..NODES).find(|n| !reps.contains(n)).expect("outsider");
    let (st, r) = force(&mut s.c, outsider, tablet, false, None);
    assert_eq!(st, 409, "{hint}: {r}");
}

/// Control: committing `CasTabletReplicas [survivor]` BEFORE the WAL rewrite
/// does not restore availability (the group still names three voters and
/// cannot elect); the real recovery afterwards does. This is why ADR 0077
/// section 9 orders the WAL first.
#[test]
fn control_cas_before_the_wal_rewrite_wedges_the_group() {
    if !cell_selected("cas_first") {
        return;
    }
    let Some(seed) = control_seed() else { return };
    let hint = format!("seed={seed} control=cas_first");
    let mut s = setup(seed, &hint);
    let cell = &CELLS[0];
    let h = history(
        &mut s,
        &Cell {
            txns: false,
            ..*cell
        },
        seed,
        &hint,
    );
    lose_majority(&mut s, &hint);
    let (tablet, survivor) = (s.tablet, s.survivor);
    let epoch =
        s.c.metadata(survivor)
            .tablets
            .get(&tablet)
            .expect("tablet")
            .epoch;
    let r =
        s.c.propose_meta(animus_control::MetaCommand::CasTabletReplicas {
            tablet,
            expected_epoch: epoch,
            replicas: vec![nid(survivor)],
        });
    assert!(
        matches!(r, animus_control::ProposeResult::Accepted { .. }),
        "{hint}: {r:?}"
    );
    s.c.run_for(Duration::from_secs(60));
    let entries = s.live_entries.clone();
    for attempt in 0..4 {
        assert!(
            !put_once(
                &mut s.c,
                entries[attempt % entries.len()],
                "tr0",
                "probe",
                "p"
            ),
            "{hint}: CAS-first restored availability (the control must wedge)"
        );
    }
    // The real recovery still works afterwards.
    let (_, plan) = force(&mut s.c, survivor, tablet, false, None);
    let last = plan["plan"]["last_log_index"].as_u64().expect("index");
    let (st, done) = force(&mut s.c, survivor, tablet, true, Some(last));
    assert_eq!(st, 200, "{hint}: {done}");
    assert!(
        put_acked(&mut s.c, &entries, "tr0", "post", "ok"),
        "{hint}: not recovered"
    );
    for (k, v) in &h.acked {
        let got =
            get_settled(&mut s.c, &entries, "tr0", k).unwrap_or_else(|e| panic!("{hint}: {e}"));
        assert_eq!(got.as_deref(), Some(v.as_str()), "{hint}: {k}");
    }
}
