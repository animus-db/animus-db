//! Regression for issue #1431: `SimCluster` addresses used to be bare node
//! names (`n0`), so `topology::parse_not_leader_refusal`'s `host:port` shape
//! check dropped every `leader_hint=<id>@<addr>` the sim produced and the
//! forwarding chase never followed a hint in any sim cell (production
//! addresses are `host:port`, so it does). Sim addresses now carry a port
//! (`animus_node::sim_addr`, stripped again by `SimRelayClient::relay`).
//!
//! The scenario relays a leader-only read to a follower over the real relay
//! wire; the not-leader refusal's hint must parse and name the actual leader.

use std::time::Duration;

use animus_node::{ClientRequest, ClientResponse, topology};

use super::sim_cluster::SimCluster;
use super::sim_support::env_seed;

fn forwarded_get(key: Vec<u8>) -> ClientRequest {
    ClientRequest::Forwarded {
        request: Box::new(ClientRequest::Get {
            key,
            table: "hint_t".to_owned(),
            stale: false,
        }),
        traceparent: None,
    }
}

fn run_a_followers_not_leader_hint_survives_parsing(seed: u64) {
    let mut cluster = SimCluster::new(seed, 3, 3);
    let tablet = cluster.create_table("hint_t");
    cluster.run_for(Duration::from_secs(5));
    let leader = cluster
        .leader_index_of(tablet)
        .unwrap_or_else(|| panic!("seed={seed}: no leader"));
    let follower = (0..3u64).find(|&n| n != leader).unwrap();
    let other = (0..3u64).find(|&n| n != leader && n != follower).unwrap();

    // A forwarded `Get` landing on a follower is refused "not the leader
    // here", with this follower's own `cp_leader_hint` embedded.
    let key = crate::dynamo::item_key(
        &animus_item::AttributeValue::S("k".to_owned()),
        Some(&animus_item::AttributeValue::S("s".to_owned())),
    );
    let resp = cluster
        .relay_request(other, follower, forwarded_get(key))
        .unwrap_or_else(|| panic!("seed={seed}: forwarded get never resolved"));
    let ClientResponse::Error(msg) = resp else {
        panic!("seed={seed}: follower served a leader-only read: {resp:?}");
    };
    let hint = match topology::parse_not_leader_refusal(&msg) {
        Some(Some(h)) => h,
        parsed => panic!("seed={seed}: the hint was dropped ({parsed:?}): {msg}"),
    };
    assert!(
        hint.1.contains(':'),
        "seed={seed}: {:?} has no :port",
        hint.1
    );
    assert_eq!(
        hint.0.to_string(),
        format!("n{leader}"),
        "seed={seed}: hint does not name the leader: {msg}"
    );
    // The hinted address must still be dialable through the sim relay: the
    // leader serves the same read at it.
    let key2 = crate::dynamo::item_key(
        &animus_item::AttributeValue::S("k".to_owned()),
        Some(&animus_item::AttributeValue::S("s".to_owned())),
    );
    let resp = cluster
        .relay_request(other, leader, forwarded_get(key2))
        .unwrap_or_else(|| panic!("seed={seed}: get at the leader never resolved"));
    assert!(
        !matches!(&resp, ClientResponse::Error(m) if topology::parse_not_leader_refusal(m).is_some()),
        "seed={seed}: the leader refused: {resp:?}"
    );
}

#[test]
fn a_followers_not_leader_hint_survives_parsing() {
    run_a_followers_not_leader_hint_survives_parsing(env_seed(1431));
}
