# A fixed-period poll cannot prove a transient state happened; use a watch

The nightly `upgrade-kind` e2e asserted "the roll was gated" by polling the
StatefulSet partition every 2 s and requiring it to have been seen at
`replicas`. It failed on 2026-11-18 and 2026-12-07 (saw `0 3 2 1`) while the
operator log showed `applying with partition = replicas partition=4` in the
same runs: the operator holds the closed partition only until its first gate
check passes (well under 2 s), so the poll jumped from the old 0 to 3.

Why it matters: a "was ever in state X" assertion over a state that is held
for a gate-check's duration is a coin flip under sampling, and the failure
message ("the roll was not gated") blames the product. Judge such
properties from an event stream (`kubectl get -w`, started BEFORE the action
that triggers it), which delivers every update, not from periodic samples.
Cross-check the product's own log before concluding the product is wrong.
