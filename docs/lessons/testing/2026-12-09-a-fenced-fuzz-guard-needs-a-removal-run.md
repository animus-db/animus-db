# A fenced fuzz guard is not closed until a run without it is clean

A shim guard that skips a known OOM input keeps the fuzz jobs green, but the
property ("never allocate unboundedly") is then unproven for that decoder. When
the fix lands, removing the guard and the `known-issues.tsv` note and doing a
long unguarded libFuzzer run are part of the fix, not a follow-up; only then
can the readiness row (C-3) flip. Pass `-malloc_limit_mb` as well as
`-rss_limit_mb`: the malloc limit names the single oversized allocation instead
of a late, ambiguous RSS kill. Use `-fork=N` to use N cores; `cargo +nightly fuzz
build` rewrites `fuzz/Cargo.lock`, so revert it before committing.
