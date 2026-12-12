# An exposition parser in a test must learn a new format together with the format

**Context.** The metrics-exist check (`sim_cluster_admin::metric_references_exist_in_exposition`) parsed `/metrics` as `name value` lines with `split_once(' ')`. Adding a labelled histogram family (`name_bucket{le="0.1"} 3`, plus `# TYPE` comments) would have made that parser treat `name_bucket{op_class="write",status="ok",le="0.5"}` as a metric name and `#` as another one, so the "exposed equals registry" assertion fails in a confusing way far from the cause.

**Lesson.** When a change introduces a new exposition shape (labels, comments, a suffix family), extend the shared parser and the registry the test compares against in the same change, and assert the new shape explicitly (the `# TYPE` line, each suffix present) so a regression says what broke. A histogram family `f` exposes `f_bucket`, `f_sum` and `f_count`; docs may cite `f` itself.

**Also.** Take the latency from `env.now()` differences and hand a `Duration` to the sink: the sink then reads no clock and the value is virtual time under `SimEnv`. A `SimCluster` test can assert counts per class and bucket, not wall-clock values.
