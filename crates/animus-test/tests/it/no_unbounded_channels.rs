//! D-6 (`docs/resource-bounds.md` section 2): no production source file
//! creates an unbounded channel. Every queue on a path an untrusted peer can
//! reach is bounded (a cap, a permit, or back-pressure on the producer); an
//! `unbounded_channel`/`mpsc::unbounded` is the shape of a queue that is not.
//! A deliberate exception must be added to `ALLOWED` with the reason, in the
//! same change that introduces it.

use std::path::{Path, PathBuf};

/// `(file suffix, line substring, reason)` for a justified unbounded channel.
const ALLOWED: &[(&str, &str, &str)] = &[
    (
        "animus-env/src/prod.rs",
        "aborted_tx",
        "inside a `#[cfg(test)]` test: a unit-payload abort signal, one message",
    ),
    (
        "animus-bench/src/engine.rs",
        "Queued<S::Op>",
        "the open-loop load generator's own schedule queue (a client tool that \
         must not apply back-pressure to its arrival process); not a server path",
    ),
];

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let Ok(entries) = std::fs::read_dir(dir) else {
        return;
    };
    for e in entries.flatten() {
        let p = e.path();
        if p.is_dir() {
            rust_files(&p, out);
        } else if p.extension().is_some_and(|x| x == "rs") {
            out.push(p);
        }
    }
}

#[test]
fn no_crate_source_creates_an_unbounded_channel() {
    let crates = Path::new(env!("CARGO_MANIFEST_DIR"))
        .parent()
        .expect("crates dir");
    let mut files = Vec::new();
    for c in std::fs::read_dir(crates).expect("crates").flatten() {
        rust_files(&c.path().join("src"), &mut files);
    }
    assert!(
        files.len() > 100,
        "the scan found only {} files",
        files.len()
    );
    let mut offenders = Vec::new();
    for f in &files {
        let text = std::fs::read_to_string(f).expect("read");
        for (n, line) in text.lines().enumerate() {
            let code = line.split("//").next().unwrap_or("");
            if (code.contains("unbounded_channel") || code.contains("mpsc::unbounded"))
                && !ALLOWED
                    .iter()
                    .any(|(s, l, _)| f.ends_with(s) && line.contains(l))
            {
                offenders.push(format!("{}:{}: {}", f.display(), n + 1, line.trim()));
            }
        }
    }
    assert!(
        offenders.is_empty(),
        "unbounded channel in production source (bound it, or justify it in ALLOWED):\n{}",
        offenders.join("\n")
    );
}
