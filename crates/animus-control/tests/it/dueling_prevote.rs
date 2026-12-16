//! Issue #1471: the dueling-candidate tie-break in `handle_pre_vote`.
//!
//! Two survivors of a three-voter group whose election timers lapse within one
//! message latency of each other each hold a live pre-vote round for the same
//! prospective term. A pre-candidate has no vote lease, so each used to grant
//! the other: both won the pre-vote, both bumped the term and split the real
//! vote, and the term climbed by one per duel (a ProdEnv liveness test saw a
//! group reach term 11). Hand-driven `RaftCore`s, no driver, so the exchange is
//! exact and seed-free.

use animus_control::{RaftCore, RaftMsg, Role};
use animus_env::{Nanos, NodeId, nid};

const MS: u64 = 1_000_000;

fn group() -> [NodeId; 3] {
    [nid(0), nid(1), nid(2)]
}

fn core(id: u64) -> RaftCore {
    RaftCore::new(nid(id), &group(), Nanos(0), id)
}

fn pre_vote_of(outs: &[(NodeId, RaftMsg)]) -> Option<RaftMsg> {
    outs.iter()
        .find(|(_, m)| matches!(m, RaftMsg::PreVote { .. }))
        .map(|(_, m)| m.clone())
}

fn deliver(to: &mut RaftCore, from: u64, msg: RaftMsg, now: Nanos) -> bool {
    let outs = to.handle(nid(from), msg, now, 3);
    outs.iter()
        .any(|(_, m)| matches!(m, RaftMsg::PreVoteResp { granted: true, .. }))
}

/// Both cores' timers lapse; their first pre-vote rounds cross on the wire.
#[test]
fn two_first_rounds_for_one_term_grant_only_the_lower_id() {
    let now = Nanos(10_000 * MS);
    let (mut a, mut b) = (core(0), core(1));
    let pv_a = pre_vote_of(&a.tick(now, 5)).expect("n0 pre-votes");
    let pv_b = pre_vote_of(&b.tick(Nanos(now.0 + 20 * MS), 5)).expect("n1 pre-votes");
    assert_eq!(
        (a.role(), b.role()),
        (Role::PreCandidate, Role::PreCandidate)
    );
    let later = Nanos(now.0 + 60 * MS);
    let a_grants_b = deliver(&mut a, 1, pv_b, later);
    let b_grants_a = deliver(&mut b, 0, pv_a, later);
    assert!(b_grants_a, "the higher id grants the lower id's pre-vote");
    assert!(
        !a_grants_b,
        "the lower id refuses the higher id's pre-vote while its own first round is live"
    );
    assert_eq!(a.campaign_stats().pv_refused_tie_break, 1);
}

/// The refusal is for a first round only: a lower id whose round lapsed and
/// restarted grants again, so it can delay the higher id by one round, never
/// keep it out.
#[test]
fn a_restarted_round_grants_again() {
    let now = Nanos(10_000 * MS);
    let (mut a, mut b) = (core(0), core(1));
    let _ = a.tick(now, 5);
    // The round lapsed with no majority; the next tick restarts it.
    let lapsed = Nanos(now.0 + 1_000 * MS);
    let _ = a.tick(lapsed, 5);
    assert_eq!(a.role(), Role::PreCandidate);
    assert_eq!(a.campaign_stats().rounds_restarted, 1);
    let pv_b = pre_vote_of(&b.tick(lapsed, 5)).expect("n1 pre-votes");
    assert!(
        deliver(&mut a, 1, pv_b, Nanos(lapsed.0 + MS)),
        "a restarted round no longer refuses"
    );
}

/// A lapsed (not live) round does not refuse either: only a round still in
/// flight can win, so only it may ask the peer to stand aside.
#[test]
fn a_lapsed_round_still_grants() {
    let now = Nanos(10_000 * MS);
    let (mut a, mut b) = (core(0), core(1));
    let _ = a.tick(now, 5);
    let pv_b = pre_vote_of(&b.tick(Nanos(now.0 + 2_000 * MS), 5)).expect("n1 pre-votes");
    assert!(deliver(&mut a, 1, pv_b, Nanos(now.0 + 2_001 * MS)));
}

/// A candidate with a strictly better log is granted whatever the ids.
#[test]
fn a_strictly_better_log_is_granted() {
    let now = Nanos(10_000 * MS);
    let mut a = core(0);
    let _ = a.tick(now, 5);
    let better = RaftMsg::PreVote {
        term: a.term() + 1,
        candidate: nid(1),
        last_log_index: 5,
        last_log_term: 1,
    };
    assert!(deliver(&mut a, 1, better, Nanos(now.0 + 10 * MS)));
}

/// A lower id is never refused by a higher one.
#[test]
fn the_lower_id_is_always_granted() {
    let now = Nanos(10_000 * MS);
    let (mut a, mut b) = (core(0), core(2));
    let pv_a = pre_vote_of(&a.tick(now, 5)).expect("n0 pre-votes");
    let _ = b.tick(Nanos(now.0 + 5 * MS), 5);
    assert!(deliver(&mut b, 0, pv_a, Nanos(now.0 + 30 * MS)));
}
