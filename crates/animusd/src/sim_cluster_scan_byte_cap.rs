//! D-6 (`docs/resource-bounds.md` finding 4.3): the serving-side byte cap on a
//! per-tablet scan RPC, proven over a real 3-node `SimCluster` (LSM engine):
//! for every flavour of the scan (strong and eventual, asked of the leader's
//! node and of a follower's node, so both the local and the forwarded arm run)
//! a capped scan returns a bounded prefix, flags itself as possibly truncated
//! by its own total (`> max_bytes`), and resuming after the last key
//! reproduces exactly the uncapped scan.

use std::sync::{Arc, Mutex};
use std::time::Duration;

use super::sim_cluster::SimCluster;
use super::sim_support::env_seed;
use crate::ReadConsistency;
use crate::read_path::{scan_page_bytes, scan_page_truncated};

const TABLE: &str = "capt";
const ITEMS: usize = 60;
const PAD: usize = 20_000;
const CAP: usize = 128 * 1024;

fn await_slot<T: Clone>(cluster: &mut SimCluster, slot: &Arc<Mutex<Option<T>>>, what: &str) -> T {
    let mut elapsed = Duration::ZERO;
    loop {
        if let Some(v) = slot.lock().expect("slot poisoned").clone() {
            return v;
        }
        assert!(
            elapsed < Duration::from_secs(60),
            "seed={}: {what} did not resolve",
            cluster.seed()
        );
        cluster.run_for(Duration::from_millis(5));
        elapsed += Duration::from_millis(5);
    }
}

type Pairs = Vec<(Vec<u8>, Vec<u8>)>;

/// The paginator's own resume loop, over `cp_scan_page` with `cap`.
fn scan_all(
    cluster: &mut SimCluster,
    node: u64,
    consistency: ReadConsistency,
    reverse: bool,
    cap: Option<usize>,
) -> (Pairs, usize) {
    let mut out: Pairs = Vec::new();
    let mut calls = 0;
    let mut start: Vec<u8> = Vec::new();
    let mut end: Option<Vec<u8>> = None;
    loop {
        calls += 1;
        let (s, e) = (start.clone(), end.clone());
        let slot = cluster.spawn_detached(node, move |ctx| async move {
            ctx.cp_scan_page(TABLE, s, e, None, reverse, consistency, cap)
                .await
        });
        let page = await_slot(cluster, &slot, "scan page").expect("scan served");
        let truncated = cap.is_some_and(|c| scan_page_truncated(&page, c));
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
        assert!(calls < ITEMS + 5, "resume loop did not terminate");
    }
}

fn run(seed: u64) {
    let mut cluster =
        SimCluster::new_with_lsm_engines(seed, &[crate::config::NodeRole::Both; 3], 3, None);
    let body = format!(
        r#"{{"TableName":"{TABLE}",
            "KeySchema":[{{"AttributeName":"pk","KeyType":"HASH"}}],
            "AttributeDefinitions":[{{"AttributeName":"pk","AttributeType":"S"}}]}}"#
    );
    let (s, b) = cluster.dynamo(0, "DynamoDB_20120810.CreateTable", body.as_bytes());
    assert_eq!(s, 200, "seed={seed}: CreateTable: {b}");
    let tablet = *cluster
        .metadata(0)
        .tablets_for_table(TABLE)
        .next()
        .expect("tablet")
        .0;
    let leader = (0..3u64)
        .find(|&n| cluster.is_leader_local(n, tablet))
        .expect("leader");
    let pad = "x".repeat(PAD);
    for i in 0..ITEMS {
        let put = format!(
            r#"{{"TableName":"{TABLE}","Item":{{"pk":{{"S":"r{i:03}"}},"pad":{{"S":"{pad}"}}}}}}"#
        );
        let (s, b) = cluster.dynamo(leader, "DynamoDB_20120810.PutItem", put.as_bytes());
        assert_eq!(s, 200, "seed={seed}: put {i}: {b}");
    }
    cluster.run_for(Duration::from_secs(3));

    let follower = (0..3u64).find(|&n| n != leader).expect("follower");
    for node in [leader, follower] {
        for consistency in [ReadConsistency::Strong, ReadConsistency::Eventual] {
            for reverse in [false, true] {
                let what = format!("node={node} {consistency:?} reverse={reverse}");
                let (full, calls) = scan_all(&mut cluster, node, consistency, reverse, None);
                assert_eq!(
                    full.len(),
                    ITEMS,
                    "seed={seed} {what}: uncapped sees every item"
                );
                assert_eq!(calls, 1, "seed={seed} {what}");
                let (capped, calls) = scan_all(&mut cluster, node, consistency, reverse, Some(CAP));
                assert_eq!(
                    capped, full,
                    "seed={seed} {what}: resuming a capped scan reproduces the uncapped one"
                );
                assert!(
                    calls > 1,
                    "seed={seed} {what}: {} bytes cannot fit one {CAP}-byte page",
                    scan_page_bytes(&full)
                );
            }
        }
    }

    // One reply is bounded: the first page is the cap plus at most one row.
    let slot = cluster.spawn_detached(follower, move |ctx| async move {
        ctx.cp_scan_page(
            TABLE,
            Vec::new(),
            None,
            None,
            false,
            ReadConsistency::Strong,
            Some(CAP),
        )
        .await
    });
    let page = await_slot(&mut cluster, &slot, "first page").expect("served");
    let one_row = scan_page_bytes(&page) / page.len();
    assert!(
        scan_page_bytes(&page) > CAP && scan_page_bytes(&page) <= CAP + 2 * one_row,
        "seed={seed}: a capped reply is the cap plus one row, got {} bytes / {} rows",
        scan_page_bytes(&page),
        page.len()
    );
}

#[test]
fn a_capped_tablet_scan_is_bounded_and_resumes_to_the_full_scan() {
    run(env_seed(0xD6_5CA9_0001));
}

#[test]
fn the_truncation_rule_is_the_reply_total_over_the_cap() {
    let row = |n: usize| (vec![0u8; 4], vec![0u8; n]);
    assert!(!scan_page_truncated(&[row(96)], 100), "exactly at the cap");
    assert!(scan_page_truncated(&[row(97)], 100), "one byte over");
    assert!(!scan_page_truncated(&[], 0));
}
