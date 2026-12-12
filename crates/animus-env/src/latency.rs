//! Fixed-bucket request-latency histograms for the metrics seam (ADR 0015's
//! histogram amendment).
//!
//! The recording side is a fixed array of relaxed atomics (no lock, no
//! allocation, no map lookup), keyed by a closed [`OpClass`] x [`OpStatus`]
//! pair so the exported label set is bounded by construction. Nothing here
//! reads a clock: the *caller* measures a [`Duration`] from two `env.now()`
//! readings and hands it to [`LatencyHistograms::observe`], so recording stays
//! seam-clean and, under `SimEnv`, a pure function of virtual time.
//!
//! Export is the Prometheus histogram form (`_bucket{le=..}` cumulative,
//! `_sum` in seconds, `_count`). The seconds sum is rendered from integer
//! nanoseconds (no float formatting), so the text is byte-reproducible.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicU64, Ordering};
use std::time::Duration;

/// The exported histogram family name; the series are `<name>_bucket`,
/// `<name>_sum` and `<name>_count`.
pub const REQUEST_LATENCY_FAMILY: &str = "dynamo_request_duration_seconds";

/// Finite bucket upper bounds in nanoseconds (the `le` label, inclusive),
/// 0.5 ms to 10 s. A `+Inf` bucket follows implicitly.
pub const LATENCY_BUCKET_BOUNDS_NANOS: [u64; 14] = [
    500_000,
    1_000_000,
    2_500_000,
    5_000_000,
    10_000_000,
    25_000_000,
    50_000_000,
    100_000_000,
    250_000_000,
    500_000_000,
    1_000_000_000,
    2_500_000_000,
    5_000_000_000,
    10_000_000_000,
];

/// The `le` label text of each finite bound, in seconds (exact decimal).
pub const LATENCY_BUCKET_LE: [&str; 14] = [
    "0.0005", "0.001", "0.0025", "0.005", "0.01", "0.025", "0.05", "0.1", "0.25", "0.5", "1",
    "2.5", "5", "10",
];

/// Number of buckets including the implicit `+Inf`.
pub const LATENCY_BUCKETS: usize = LATENCY_BUCKET_BOUNDS_NANOS.len() + 1;

/// The request classes the latency SLO is stated over (the table in
/// `deploy/observability/README.md`). A closed set keeps the `op_class` label
/// bounded.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum OpClass {
    /// `GetItem` with `ConsistentRead` false or absent.
    ReadEventual,
    /// `GetItem` with `ConsistentRead: true` (the linearizable path).
    ReadConsistent,
    /// `PutItem`, `UpdateItem`, `DeleteItem`.
    Write,
    /// `Query` and `Scan` (one page).
    QueryScan,
    /// `BatchGetItem`, `BatchWriteItem`, `BatchExecuteStatement`.
    Batch,
    /// `TransactWriteItems`, `TransactGetItems`, `ExecuteTransaction`.
    Transaction,
    /// Everything else: DDL, catalog and admin operations, PartiQL
    /// `ExecuteStatement`, Streams, backups.
    Other,
}

impl OpClass {
    /// Every class, in export order.
    pub const ALL: [OpClass; 7] = [
        OpClass::ReadEventual,
        OpClass::ReadConsistent,
        OpClass::Write,
        OpClass::QueryScan,
        OpClass::Batch,
        OpClass::Transaction,
        OpClass::Other,
    ];

    /// The `op_class` label value.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            OpClass::ReadEventual => "read_eventual",
            OpClass::ReadConsistent => "read_consistent",
            OpClass::Write => "write",
            OpClass::QueryScan => "query_scan",
            OpClass::Batch => "batch",
            OpClass::Transaction => "transaction",
            OpClass::Other => "other",
        }
    }
}

/// How a request ended, for the `status` label. Latency SLIs should select
/// `status="ok"`: a fast validation error or a fast throttle must not flatter
/// the percentile.
#[derive(Clone, Copy, Debug, PartialEq, Eq, PartialOrd, Ord)]
pub enum OpStatus {
    /// HTTP 200.
    Ok,
    /// A throttling answer (`ProvisionedThroughputExceededException`,
    /// `ThrottlingException`, `RequestLimitExceeded`).
    Throttled,
    /// Any other non-200 answer (client or server error).
    Error,
}

impl OpStatus {
    /// Every status, in export order.
    pub const ALL: [OpStatus; 3] = [OpStatus::Ok, OpStatus::Throttled, OpStatus::Error];

    /// The `status` label value.
    #[must_use]
    pub const fn label(self) -> &'static str {
        match self {
            OpStatus::Ok => "ok",
            OpStatus::Throttled => "throttled",
            OpStatus::Error => "error",
        }
    }

    /// Classify a DynamoDB error code (`None` = success).
    #[must_use]
    pub fn from_error_code(code: Option<&str>) -> Self {
        match code {
            None => OpStatus::Ok,
            Some(
                "ProvisionedThroughputExceededException"
                | "ThrottlingException"
                | "RequestLimitExceeded",
            ) => OpStatus::Throttled,
            Some(_) => OpStatus::Error,
        }
    }
}

const SERIES: usize = OpClass::ALL.len() * OpStatus::ALL.len();

fn series_index(class: OpClass, status: OpStatus) -> usize {
    (class as usize) * OpStatus::ALL.len() + (status as usize)
}

/// Index of the bucket a duration falls in (the first bound `>=` it, else the
/// `+Inf` bucket).
#[must_use]
pub fn bucket_index(nanos: u64) -> usize {
    LATENCY_BUCKET_BOUNDS_NANOS.partition_point(|&b| b < nanos)
}

#[derive(Debug)]
struct Slot {
    /// Non-cumulative per-bucket counts.
    buckets: [AtomicU64; LATENCY_BUCKETS],
    sum_nanos: AtomicU64,
}

impl Default for Slot {
    fn default() -> Self {
        Self {
            buckets: std::array::from_fn(|_| AtomicU64::new(0)),
            sum_nanos: AtomicU64::new(0),
        }
    }
}

/// The lock-free recording side: one histogram per `(OpClass, OpStatus)`.
#[derive(Debug)]
pub struct LatencyHistograms {
    slots: [Slot; SERIES],
}

impl Default for LatencyHistograms {
    fn default() -> Self {
        Self {
            slots: std::array::from_fn(|_| Slot::default()),
        }
    }
}

impl LatencyHistograms {
    /// Record one request's latency (two relaxed atomic adds).
    pub fn observe(&self, class: OpClass, status: OpStatus, latency: Duration) {
        let nanos = u64::try_from(latency.as_nanos()).unwrap_or(u64::MAX);
        let slot = &self.slots[series_index(class, status)];
        slot.buckets[bucket_index(nanos)].fetch_add(1, Ordering::Relaxed);
        slot.sum_nanos.fetch_add(nanos, Ordering::Relaxed);
    }

    /// A point-in-time copy of every series.
    #[must_use]
    pub fn snapshot(&self) -> LatencySnapshot {
        let mut series = BTreeMap::new();
        for class in OpClass::ALL {
            for status in OpStatus::ALL {
                let slot = &self.slots[series_index(class, status)];
                series.insert(
                    (class, status),
                    HistogramData {
                        buckets: std::array::from_fn(|i| slot.buckets[i].load(Ordering::Relaxed)),
                        sum_nanos: slot.sum_nanos.load(Ordering::Relaxed),
                    },
                );
            }
        }
        LatencySnapshot { series }
    }
}

/// One histogram's data: non-cumulative bucket counts and the nanosecond sum.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct HistogramData {
    /// Per-bucket (non-cumulative) counts; the last is `+Inf`.
    pub buckets: [u64; LATENCY_BUCKETS],
    /// Sum of all observed latencies, nanoseconds.
    pub sum_nanos: u64,
}

impl HistogramData {
    /// Total observations.
    #[must_use]
    pub fn count(&self) -> u64 {
        self.buckets.iter().sum()
    }

    /// Add `other` into `self` (merging the sinks of one node).
    pub fn merge(&mut self, other: &HistogramData) {
        for (a, b) in self.buckets.iter_mut().zip(other.buckets) {
            *a += b;
        }
        self.sum_nanos = self.sum_nanos.saturating_add(other.sum_nanos);
    }

    /// Estimated quantile in seconds, by the same linear interpolation inside
    /// a bucket that Prometheus' `histogram_quantile` uses. `None` when empty.
    /// A rank in the `+Inf` bucket reports the largest finite bound.
    #[must_use]
    pub fn quantile_seconds(&self, q: f64) -> Option<f64> {
        let total = self.count();
        if total == 0 {
            return None;
        }
        let rank = q.clamp(0.0, 1.0) * total as f64;
        let mut cum = 0_u64;
        let mut lower = 0.0_f64;
        for (i, &c) in self.buckets.iter().enumerate() {
            let prev = cum;
            cum += c;
            if i == LATENCY_BUCKET_BOUNDS_NANOS.len() {
                return Some(lower);
            }
            let upper = LATENCY_BUCKET_BOUNDS_NANOS[i] as f64 / 1e9;
            if cum as f64 >= rank && c > 0 {
                let frac = (rank - prev as f64) / c as f64;
                return Some(lower + (upper - lower) * frac);
            }
            lower = upper;
        }
        Some(lower)
    }
}

/// Exact `seconds.nanos` rendering of a nanosecond count (no float rounding).
#[must_use]
pub fn nanos_as_seconds(nanos: u64) -> String {
    format!("{}.{:09}", nanos / 1_000_000_000, nanos % 1_000_000_000)
}

/// A snapshot of every `(class, status)` histogram.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct LatencySnapshot {
    /// Series in deterministic order.
    pub series: BTreeMap<(OpClass, OpStatus), HistogramData>,
}

impl LatencySnapshot {
    /// Add another snapshot (another sink of the same node) into this one.
    pub fn merge(&mut self, other: &LatencySnapshot) {
        for (k, v) in &other.series {
            self.series.entry(*k).or_default().merge(v);
        }
    }

    /// The histogram for one series (empty if never observed).
    #[must_use]
    pub fn get(&self, class: OpClass, status: OpStatus) -> HistogramData {
        self.series
            .get(&(class, status))
            .copied()
            .unwrap_or_default()
    }

    /// Render the Prometheus text form: `# HELP`/`# TYPE` then, per series,
    /// cumulative `_bucket{..,le=..}` lines, `_sum` (seconds) and `_count`.
    /// Every `(class, status)` series is always present.
    #[must_use]
    pub fn to_text(&self) -> String {
        use std::fmt::Write as _;
        let name = REQUEST_LATENCY_FAMILY;
        let mut out = String::new();
        let _ = writeln!(
            out,
            "# HELP {name} Server-side DynamoDB request latency, from request decoded to response produced."
        );
        let _ = writeln!(out, "# TYPE {name} histogram");
        for class in OpClass::ALL {
            for status in OpStatus::ALL {
                let h = self.get(class, status);
                let labels = format!(
                    "op_class=\"{}\",status=\"{}\"",
                    class.label(),
                    status.label()
                );
                let mut cum = 0_u64;
                for (i, le) in LATENCY_BUCKET_LE.iter().enumerate() {
                    cum += h.buckets[i];
                    let _ = writeln!(out, "{name}_bucket{{{labels},le=\"{le}\"}} {cum}");
                }
                cum += h.buckets[LATENCY_BUCKETS - 1];
                let _ = writeln!(out, "{name}_bucket{{{labels},le=\"+Inf\"}} {cum}");
                let _ = writeln!(
                    out,
                    "{name}_sum{{{labels}}} {}",
                    nanos_as_seconds(h.sum_nanos)
                );
                let _ = writeln!(out, "{name}_count{{{labels}}} {cum}");
            }
        }
        out
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn bucket_bounds_are_inclusive_and_increasing() {
        assert!(LATENCY_BUCKET_BOUNDS_NANOS.windows(2).all(|w| w[0] < w[1]));
        assert_eq!(bucket_index(0), 0);
        assert_eq!(bucket_index(500_000), 0, "le is inclusive");
        assert_eq!(bucket_index(500_001), 1);
        assert_eq!(bucket_index(10_000_000_000), 13);
        assert_eq!(bucket_index(10_000_000_001), 14, "+Inf bucket");
        assert_eq!(bucket_index(u64::MAX), 14);
    }

    #[test]
    fn le_labels_match_bounds() {
        for (b, le) in LATENCY_BUCKET_BOUNDS_NANOS.iter().zip(LATENCY_BUCKET_LE) {
            let s = nanos_as_seconds(*b);
            let parsed: f64 = s.parse().unwrap();
            let label: f64 = le.parse().unwrap();
            assert!((parsed - label).abs() < 1e-12, "{le} vs {s}");
        }
    }

    #[test]
    fn nanos_render_exactly() {
        assert_eq!(nanos_as_seconds(0), "0.000000000");
        assert_eq!(nanos_as_seconds(1_500_000), "0.001500000");
        assert_eq!(nanos_as_seconds(12_000_000_001), "12.000000001");
    }

    #[test]
    fn observe_lands_in_the_right_series_and_bucket() {
        let h = LatencyHistograms::default();
        h.observe(OpClass::Write, OpStatus::Ok, Duration::from_millis(3));
        h.observe(OpClass::Write, OpStatus::Ok, Duration::from_secs(60));
        h.observe(OpClass::Write, OpStatus::Error, Duration::from_micros(10));
        let s = h.snapshot();
        let ok = s.get(OpClass::Write, OpStatus::Ok);
        assert_eq!(ok.count(), 2);
        assert_eq!(ok.buckets[3], 1, "3 ms is in le=0.005");
        assert_eq!(ok.buckets[LATENCY_BUCKETS - 1], 1, "60 s is +Inf");
        assert_eq!(ok.sum_nanos, 3_000_000 + 60_000_000_000);
        assert_eq!(s.get(OpClass::Write, OpStatus::Error).buckets[0], 1);
        assert_eq!(s.get(OpClass::ReadEventual, OpStatus::Ok).count(), 0);
    }

    #[test]
    fn text_is_cumulative_and_complete() {
        let h = LatencyHistograms::default();
        h.observe(OpClass::QueryScan, OpStatus::Ok, Duration::from_millis(3));
        h.observe(OpClass::QueryScan, OpStatus::Ok, Duration::from_millis(30));
        let text = h.snapshot().to_text();
        assert!(text.starts_with("# HELP dynamo_request_duration_seconds "));
        assert!(text.contains("# TYPE dynamo_request_duration_seconds histogram\n"));
        let l = "op_class=\"query_scan\",status=\"ok\"";
        assert!(text.contains(&format!(
            "dynamo_request_duration_seconds_bucket{{{l},le=\"0.0025\"}} 0\n"
        )));
        assert!(text.contains(&format!(
            "dynamo_request_duration_seconds_bucket{{{l},le=\"0.005\"}} 1\n"
        )));
        assert!(text.contains(&format!(
            "dynamo_request_duration_seconds_bucket{{{l},le=\"0.05\"}} 2\n"
        )));
        assert!(text.contains(&format!(
            "dynamo_request_duration_seconds_bucket{{{l},le=\"+Inf\"}} 2\n"
        )));
        assert!(text.contains(&format!(
            "dynamo_request_duration_seconds_sum{{{l}}} 0.033000000\n"
        )));
        assert!(text.contains(&format!("dynamo_request_duration_seconds_count{{{l}}} 2\n")));
        // 7 classes x 3 statuses x (15 buckets + sum + count) + 2 comment lines.
        assert_eq!(text.lines().count(), 7 * 3 * 17 + 2);
        assert_eq!(text, h.snapshot().to_text());
    }

    #[test]
    fn quantile_interpolates_like_prometheus() {
        let mut d = HistogramData::default();
        assert_eq!(d.quantile_seconds(0.99), None);
        // 100 observations in (0.005, 0.01].
        d.buckets[4] = 100;
        let p50 = d.quantile_seconds(0.5).unwrap();
        assert!((p50 - 0.0075).abs() < 1e-12, "{p50}");
        let p99 = d.quantile_seconds(0.99).unwrap();
        assert!((p99 - 0.00995).abs() < 1e-12, "{p99}");
        // All in +Inf reports the largest finite bound.
        let mut inf = HistogramData::default();
        inf.buckets[LATENCY_BUCKETS - 1] = 5;
        assert_eq!(inf.quantile_seconds(0.99), Some(10.0));
    }

    #[test]
    fn merge_adds() {
        let a = LatencyHistograms::default();
        let b = LatencyHistograms::default();
        a.observe(OpClass::Batch, OpStatus::Ok, Duration::from_millis(1));
        b.observe(OpClass::Batch, OpStatus::Ok, Duration::from_millis(1));
        let mut s = a.snapshot();
        s.merge(&b.snapshot());
        let d = s.get(OpClass::Batch, OpStatus::Ok);
        assert_eq!((d.count(), d.sum_nanos), (2, 2_000_000));
    }

    #[test]
    fn error_codes_classify() {
        assert_eq!(OpStatus::from_error_code(None), OpStatus::Ok);
        assert_eq!(
            OpStatus::from_error_code(Some("ThrottlingException")),
            OpStatus::Throttled
        );
        assert_eq!(
            OpStatus::from_error_code(Some("ValidationException")),
            OpStatus::Error
        );
    }
}
