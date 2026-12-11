//! Guard for #6784: every `#[freenet_test]` in `crates/core/tests` that loads a
//! delegate, or a contract other than `test-contract-integration`, must name it
//! in `precompile_delegates` / `precompile_contracts`.
//!
//! The macro runs the whole test body inside `timeout_secs`, and the first load
//! of a name in a process runs `cargo build`, which takes minutes on a cold or
//! busy target dir. A name missing from the lists is built on the clock, and the
//! test fails with "deadline has elapsed" only when the machine is loaded (#6602).
//!
//! Scope: calls written in the test function's own body. A load inside a helper
//! function the test calls is not seen.

use std::path::{Path, PathBuf};

/// Built by the macro for every test, so it never needs listing.
const ALWAYS_PRECOMPILED: &str = "test-contract-integration";

struct Load {
    kind: &'static str,
    name: String,
}

fn core_tests_dir() -> PathBuf {
    Path::new(env!("CARGO_MANIFEST_DIR")).join("../core/tests")
}

/// The quoted strings inside `key = [ ... ]` in an attribute, if present.
fn attr_list(attr: &str, key: &str) -> Vec<String> {
    let Some(start) = attr.find(&format!("{key} = [")) else {
        return Vec::new();
    };
    let rest = &attr[start..];
    let end = rest
        .find(']')
        .expect("unterminated list in #[freenet_test]");
    rest[..end]
        .split('"')
        .skip(1)
        .step_by(2)
        .map(str::to_string)
        .collect()
}

/// Value of `const IDENT: &str = "...";` in `src`, if declared there.
fn const_str(src: &str, ident: &str) -> Option<String> {
    let decl = format!("const {ident}: &str = \"");
    let start = src.find(&decl)? + decl.len();
    let end = src[start..].find('"')?;
    Some(src[start..start + end].to_string())
}

/// Every `load_contract(` / `load_delegate(` call in `body`, with its first
/// argument resolved to a name. Panics on an argument it cannot resolve, so a
/// new call shape fails this guard instead of slipping past it.
fn loads(body: &str, file_src: &str, site: &str) -> Vec<Load> {
    let mut out = Vec::new();
    for (kind, call) in [
        ("contract", "load_contract("),
        ("delegate", "load_delegate("),
    ] {
        for (at, _) in body.match_indices(call) {
            let arg_start = at + call.len();
            let arg_end = body[arg_start..]
                .find([',', ')'])
                .map(|i| arg_start + i)
                .expect("unterminated load call");
            let arg = body[arg_start..arg_end].trim();
            let name = if let Some(lit) = arg.strip_prefix('"') {
                lit.trim_end_matches('"').to_string()
            } else if let Some(v) = const_str(body, arg).or_else(|| const_str(file_src, arg)) {
                v
            } else {
                panic!(
                    "{site}: cannot resolve the name passed to {call}{arg} ...); extend this guard"
                )
            };
            out.push(Load { kind, name });
        }
    }
    out
}

#[test]
fn every_freenet_test_precompiles_what_it_loads() {
    let mut tests_seen = 0;
    let mut delegate_loads_seen = 0;
    let mut missing = Vec::new();

    let mut files: Vec<_> = std::fs::read_dir(core_tests_dir())
        .expect("read crates/core/tests")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| p.extension().is_some_and(|e| e == "rs"))
        .collect();
    files.sort();

    for file in files {
        let src = std::fs::read_to_string(&file).expect("read test file");
        let fname = file.file_name().unwrap().to_string_lossy().to_string();
        for (attr_at, _) in src.match_indices("\n#[freenet_test(") {
            // The attribute closes with `)]` at the end of a line, whether it
            // spans several lines or one.
            let attr_end = attr_at
                + src[attr_at..]
                    .find(")]\n")
                    .expect("unterminated #[freenet_test(");
            let attr = &src[attr_at..attr_end];
            let line = src[..attr_at].matches('\n').count() + 2;
            let site = format!("{fname}:{line}");
            // The test function ends at the first closing brace in column 0
            // (or at the end of a file that has no trailing newline).
            let rest = &src[attr_end..];
            let body_len = rest
                .find("\n}\n")
                .or_else(|| rest.ends_with("\n}").then(|| rest.len()))
                .unwrap_or_else(|| panic!("{site}: no closing brace in column 0"));
            let body = &rest[..body_len];
            tests_seen += 1;

            let contracts = attr_list(attr, "precompile_contracts");
            let delegates = attr_list(attr, "precompile_delegates");
            for load in loads(body, &src, &site) {
                let listed = match load.kind {
                    "delegate" => {
                        delegate_loads_seen += 1;
                        delegates.contains(&load.name)
                    }
                    _ => load.name == ALWAYS_PRECOMPILED || contracts.contains(&load.name),
                };
                if !listed {
                    missing.push(format!(
                        "{site}: loads {} {:?} without listing it in precompile_{}s",
                        load.kind, load.name, load.kind
                    ));
                }
            }
        }
    }

    // Fail closed if the scan stops matching anything (a renamed macro, moved
    // directory or changed call shape would otherwise pass vacuously).
    assert!(
        tests_seen > 50,
        "scanned only {tests_seen} #[freenet_test] functions"
    );
    assert!(
        delegate_loads_seen >= 7,
        "found only {delegate_loads_seen} delegate loads in #[freenet_test] bodies"
    );
    assert!(
        missing.is_empty(),
        "#[freenet_test] bodies run inside timeout_secs, so these builds would run \
         on the clock (#6784):\n{}",
        missing.join("\n")
    );
}
