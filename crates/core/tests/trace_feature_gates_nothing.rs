//! Recurrence guard: no code in this crate is compiled only with `trace` on.
//!
//! Logging is part of every build. `trace` used to switch it, was on by default,
//! and nothing built the crate without it, so that build stopped compiling
//! unnoticed. The feature is now empty and only accepted so that commands and
//! dependents naming it keep working.
//!
//! A new `cfg` on it would compile and pass review, but the code behind it would
//! be missing from a default build. For a test module that means it silently
//! stops running: `wasm_runtime::tests::host_clock`, the only check that the
//! #5465 deprecation warning is logged at WARN, was exposed to that.

use std::path::{Path, PathBuf};

fn crate_root() -> PathBuf {
    PathBuf::from(env!("CARGO_MANIFEST_DIR"))
}

fn read(path: &Path) -> String {
    std::fs::read_to_string(path).unwrap_or_else(|e| panic!("failed to read {path:?}: {e}"))
}

fn rust_files(dir: &Path, out: &mut Vec<PathBuf>) {
    let entries = std::fs::read_dir(dir).unwrap_or_else(|e| panic!("failed to list {dir:?}: {e}"));
    for entry in entries {
        let path = entry.expect("readable directory entry").path();
        if path.is_dir() {
            rust_files(&path, out);
        } else if path.extension().is_some_and(|ext| ext == "rs") {
            out.push(path);
        }
    }
}

#[test]
fn no_source_file_is_gated_on_the_trace_feature() {
    // Assembled so that this file does not match itself. The closing quote
    // keeps the real `trace-ot` feature out of it.
    let gate = format!("feature={:?}", "trace");

    let mut files = Vec::new();
    for dir in ["src", "tests", "benches"] {
        rust_files(&crate_root().join(dir), &mut files);
    }
    assert!(
        files.iter().any(|f| f.ends_with("src/lib.rs")),
        "the scan did not reach src/lib.rs, so it proves nothing"
    );

    let mut gated = Vec::new();
    for file in &files {
        for (index, line) in read(file).lines().enumerate() {
            if line.replace(' ', "").contains(&gate) {
                gated.push(format!("{}:{}", file.display(), index + 1));
            }
        }
    }
    assert!(
        gated.is_empty(),
        "the `trace` feature is empty and off by default, so this code is \
         missing from a default build. Logging is always compiled in: remove \
         the `cfg`.\n  {}",
        gated.join("\n  ")
    );
}

/// The CI test job and published dependents may name `trace`, so it must stay
/// declared; it must also stay empty, or it is a switch again.
#[test]
fn the_trace_feature_is_declared_and_empty() {
    let manifest = read(&crate_root().join("Cargo.toml"));
    assert!(
        manifest.lines().any(|l| l.trim() == "trace = []"),
        "crates/core/Cargo.toml must declare `trace = []`"
    );
}
