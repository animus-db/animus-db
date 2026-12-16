//! Locating `libfaketime` for the clock-skew scenario (`chaos_clock_skew`).
//!
//! The scenario preloads `libfaketime.so.1` into each `animusd` and edits a
//! per-node offset file (`ChaosCluster::set_clock_offset`), so one node's
//! `CLOCK_REALTIME` can be stepped forward or backward without touching the
//! host clock. `ProdEnv::wall_now()` reads `SystemTime::now()` on every call,
//! and `ProdEnv::now()` is the calendar time at process boot plus monotonic
//! elapsed time (the HLC's wall component, ADR 0018), so a live step moves
//! `wall_now()` only, while an offset in place at boot also skews `now()`.
#![allow(dead_code, reason = "used by the chaos target, not the soak target")]

use std::path::PathBuf;

/// The `libfaketime.so.1` to preload: `ANIMUS_CHAOS_FAKETIME_LIB`, else the
/// first of the usual distro install paths that exists.
pub fn faketime_lib() -> Result<PathBuf, String> {
    if let Ok(p) = std::env::var("ANIMUS_CHAOS_FAKETIME_LIB") {
        let p = PathBuf::from(p.trim());
        return if p.is_file() {
            Ok(p)
        } else {
            Err(format!(
                "ANIMUS_CHAOS_FAKETIME_LIB={} is not a file",
                p.display()
            ))
        };
    }
    const CANDIDATES: &[&str] = &[
        "/usr/lib/x86_64-linux-gnu/faketime/libfaketime.so.1",
        "/usr/lib/aarch64-linux-gnu/faketime/libfaketime.so.1",
        "/usr/lib/faketime/libfaketime.so.1",
        "/usr/lib64/faketime/libfaketime.so.1",
        "/usr/local/lib/faketime/libfaketime.so.1",
    ];
    CANDIDATES
        .iter()
        .map(PathBuf::from)
        .find(|p| p.is_file())
        .ok_or_else(|| "libfaketime.so.1 not found (apt-get install libfaketime)".to_owned())
}
