# Put the cluster behind a backend enum; do not fork the soak driver for kubernetes

The operator-on-kind soak needed everything the bare soak has (epochs, oracles,
cold-data re-verification, trend detector). Forking `soak.rs` would have given two
copies of an oracle-wiring loop that must stay in step. Instead the driver talks to
`soak_support::Backend` (bare or kind): addresses, a per-node process sample, exits,
panic scan, the periodic faults, log capture. Series names stay identical, so the
trend detector and its tolerances are shared.

Points that generalise:

- Port the *sampling* to a pure parser first (`animus_test::soak::parse_pod_sample`,
  unit-tested, never reports a zero for a missing section) so the part that cannot be
  run without the platform is as small as possible: only the `kubectl` plumbing is
  unproven.
- A fault that replaces the process (pod delete) must update the harness's
  expectation (pod UID, restart count) or the next "did a node die on its own" check
  reports the harness's own fault. Bare avoided this by owning the child process.
- A kubectl port-forward can be alive and stuck; supervise it by probing the admin
  port, not only by waiting for the child to exit.
- A deleted pod's log is gone: scan for panics before the fault, not after.
- When a leg cannot run where it is written, say so in every place that claims it
  (docs, readiness row, script header) and list what only a first run can prove.
