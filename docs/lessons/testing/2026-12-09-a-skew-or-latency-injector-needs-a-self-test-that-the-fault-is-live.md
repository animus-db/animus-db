# A skew or latency injector needs a self-test that the fault is live

**Found:** 2026-12-09, adding `chaos_clock_skew` (libfaketime) and `chaos_slow_disk` (dm-delay)
to the real-process chaos harness (B-1).

A fault injector that silently does nothing makes a green run meaningless: an `LD_PRELOAD`
that never loads, an offset file in the wrong format, or a device-mapper table that is not
swapped all look exactly like "the system tolerated the fault". So the scenario proves the
mechanism before it trusts the result: `ChaosCluster::faketime_selftest` checks that
`libfaketime` is mapped into every node and that `date` under the same environment reads
+/-1 h as a real step, and the slow-disk scenario measures baseline vs slow latency.

Gotchas found on the way:

- `Command::spawn` returns once the kernel has exec'd, but the dynamic loader maps an
  `LD_PRELOAD` library afterwards: reading `/proc/<pid>/maps` right after `spawn` raced and
  failed. Poll for it.
- `ProdEnv::now()` is boot calendar time plus monotonic elapsed (the HLC's wall component),
  while `wall_now()` reads `SystemTime::now()` per call. A live clock step therefore moves
  only `wall_now()`; to skew the HLC you must restart the node with the offset already in
  place. A clock scenario that only steps live clocks never touches the HLC anchor.
- Skewing `CLOCK_REALTIME` only (`FAKETIME_DONT_FAKE_MONOTONIC=1`) is what a real clock step
  does; skewing the monotonic clock too is a different (VM-resume) fault, so make it a knob.
- A kernel-dependent injector (device-mapper, modules) must probe and skip with a reason, with
  a `REQUIRE_*` knob for CI: this repo's dev sandbox has no device-mapper at all.
