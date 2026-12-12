# Symmetric pre-vote grants between simultaneous pre-candidates duel

**What.** Issue #1471 (`election_backpressure_liveness_g300`, `max_term` 11 against a ceiling of 10). In an RF3 group
with one node dead, the two survivors both time out and become pre-candidates for the same prospective term. A
pre-candidate has no vote lease, so each grants the other's pre-vote; both pass the pre-vote, both start a real
election at the same term and split the vote. The term climbs by one per duel and the retry can duel again: a
geometric tail, not a load artifact. The window is one message latency, not the election timeout, so the
probability is about `latency / election window` and was near 40 percent for a loaded node.

**Rule.** When a protocol step is symmetric between peers (each grants the other), break the tie with a static
order (here the lower node id wins) applied only to the first round of an attempt, so a loser is delayed one round
and never starved, and keep an exception for a strictly better claim (a more up-to-date log). Pre-vote refusals
move no term or vote, so the change is node-local and wire-compatible.

**Test trap.** A flaky ceiling (`MAX_TERM_CEILING`) caught it only on the slow tail; the deterministic proof is a
hand-driven exchange of two simultaneous pre-candidates that fails without the tie-break
(`animus-control` `tests/it/dueling_prevote.rs`). A change to election interleaving moves every pinned digest and
seed-specific negative control in `animus-cp-data`'s `election_backpressure_corpus.rs`: re-pin each after checking
the per-group leader/term shape, and replace a maximum-based clause (set by one slow group) with a robust
statistic (an area or a percentile with a stated margin) rather than deleting it.
