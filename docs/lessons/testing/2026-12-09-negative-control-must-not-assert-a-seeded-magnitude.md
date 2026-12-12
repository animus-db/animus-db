# A negative control must not assert a seeded magnitude on every reseeded variant

Issue #1428: `control_e_unbounded_stretch_slows_failover` (election backpressure,
ADR 0078) asserted that removing the stretch cap pushes failover past the
oracle's bound on every seed. At `ANIMUS_ELECTION_BP_SEEDS=10`, seed s05 carried
little scheduling lag at the instant of the node kill, so recovery was 4.0 s,
inside the bound; the cap was simply irrelevant on that seed. The mechanism was
fine; the control's premise was too strong.

Rule: a seeded variant of a control may only assert a comparison that holds by
construction ("without the mechanism it is never faster than with it, on the
same seed"). The frozen canonical seed asserts the absolute oracle failure.
Same shape as control (c) in the same file and the #1271 `mrec_world` control.
Depth (K>1) is what exposes this; per-push CI runs K=1.
