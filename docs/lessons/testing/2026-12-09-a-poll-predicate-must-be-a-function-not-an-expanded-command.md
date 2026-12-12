# A polling helper's predicate must be a function, not an expanded command

While scripting `scripts/drill-kind.sh`, the first draft called
`wait_for "gone" 60 2 -- test -z "$(kubectl get pods -o name)"`. The command
substitution is expanded ONCE, before `wait_for` runs, so the "poll" re-tests a
frozen string and either passes at once or times out regardless of the cluster.
`bash -n` and shellcheck accept it.

Rule: give `wait_for` a named predicate function (`sts_absent`, `member_is_active`)
whose body does the lookup, so every iteration re-reads the state. Grep new scripts
for `wait_for .* -- .*\$(` before trusting them. Related: a script that cannot run in
the authoring sandbox (kind) gets only syntax checks, so re-read each wait for this
class of bug.

Also: run independent drills as legs in a `( set -eE; ... )` subshell called as a plain
statement (not inside `if`/`||`, which silently disables `set -e` in the subshell), so one
failing drill is recorded and the rest still run.
