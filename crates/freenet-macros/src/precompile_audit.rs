//! Guard for #6784: every `#[freenet_test]` in `crates/core/tests` that loads a
//! delegate, or a contract other than `test-contract-integration`, must name it
//! in `precompile_delegates` / `precompile_contracts`.
//!
//! The macro runs the whole test body inside `timeout_secs`, and the first load
//! of a name in a process runs `cargo build`, which takes minutes on a cold or
//! busy target dir. A name missing from the lists is built on the clock, and the
//! test fails with "deadline has elapsed" only when the machine is loaded (#6602).
//!
//! Files are parsed with `syn`, not matched as text: comments are not tokens, so
//! a commented-out list or call cannot satisfy or hide from the guard, and the
//! attribute goes through the macro's own parser.
//!
//! Scope: calls written in the test function's own body. A load inside a helper
//! function the test calls is not seen.

use std::path::Path;

use crate::codegen::ALWAYS_PRECOMPILED_CONTRACT;
use crate::parser::FreenetTestArgs;

/// The value of `const <ident>: &str = "..."` in `tokens`, if declared there.
/// `tokens` is a `TokenStream::to_string()` rendering, so spacing is fixed.
fn const_str(tokens: &str, ident: &str) -> Option<String> {
    let decl = format!("const {ident} : & str = \"");
    let start = tokens.find(&decl)? + decl.len();
    let end = tokens[start..].find('"')?;
    Some(tokens[start..start + end].to_string())
}

/// `(kind, name)` for every `load_contract (` / `load_delegate (` call in the
/// rendered body. Panics on a first argument it cannot resolve, so a new call
/// shape fails this guard instead of slipping past it.
fn loads(body: &str, file_consts: &str, site: &str) -> Vec<(&'static str, String)> {
    let mut out = Vec::new();
    for (kind, call) in [
        ("contract", "load_contract ("),
        ("delegate", "load_delegate ("),
    ] {
        for (at, _) in body.match_indices(call) {
            let rest = &body[at + call.len()..];
            let arg = rest[..rest.find([',', ')']).expect("unterminated call")].trim();
            let name = if let Some(lit) = arg.strip_prefix('"') {
                lit.trim_end_matches('"').to_string()
            } else if let Some(v) = const_str(body, arg).or_else(|| const_str(file_consts, arg)) {
                v
            } else {
                panic!("{site}: cannot resolve the name in `{call}{arg} ...`; extend this guard")
            };
            out.push((kind, name));
        }
    }
    out
}

#[test]
fn every_freenet_test_precompiles_what_it_loads() {
    let dir = Path::new(env!("CARGO_MANIFEST_DIR")).join("../core/tests");
    let mut files: Vec<_> = std::fs::read_dir(&dir)
        .expect("read crates/core/tests")
        .map(|e| e.expect("dir entry").path())
        .filter(|p| p.extension().is_some_and(|e| e == "rs"))
        .collect();
    files.sort();

    let mut tests_seen = 0;
    let mut raw_attr_count = 0;
    let mut contract_loads_seen = 0;
    let mut delegate_loads_seen = 0;
    let mut missing = Vec::new();

    for file in files {
        let fname = file.file_name().unwrap().to_string_lossy().to_string();
        let src = std::fs::read_to_string(&file).expect("read test file");
        raw_attr_count += src.matches("#[freenet_test(").count();
        let ast = syn::parse_file(&src).unwrap_or_else(|e| panic!("{fname}: {e}"));

        // Module-level `const NAME: &str = "..."` items, for names a test body
        // uses without declaring.
        let file_consts = ast
            .items
            .iter()
            .filter_map(|item| match item {
                syn::Item::Const(c) => Some(quote::quote!(#c).to_string()),
                _ => None,
            })
            .collect::<Vec<_>>()
            .join(" ");

        let fns = ast.items.iter().filter_map(|item| match item {
            syn::Item::Fn(f) => Some(f),
            _ => None,
        });
        for f in fns {
            let Some(attr) = f.attrs.iter().find(|a| a.path().is_ident("freenet_test")) else {
                continue;
            };
            let site = format!("{fname}: {}", f.sig.ident);
            let args: FreenetTestArgs = attr
                .parse_args()
                .unwrap_or_else(|e| panic!("{site}: attribute does not parse: {e}"));
            tests_seen += 1;

            let block = &f.block;
            let body = quote::quote!(#block).to_string();
            for (kind, name) in loads(&body, &file_consts, &site) {
                let listed = if kind == "delegate" {
                    delegate_loads_seen += 1;
                    args.precompile_delegates.contains(&name)
                } else if name == ALWAYS_PRECOMPILED_CONTRACT {
                    true
                } else {
                    contract_loads_seen += 1;
                    args.precompile_contracts.contains(&name)
                };
                if !listed {
                    missing.push(format!(
                        "{site}: loads {kind} {name:?} without listing it in precompile_{kind}s"
                    ));
                }
            }
        }
    }

    // Fail closed if the scan stops matching: a moved directory, a renamed
    // macro or load function, or a test nested in a module this scan does not
    // enter. The load floors equal today's counts, so deleting such a test
    // also trips them; lower the floor in that case.
    assert_eq!(
        tests_seen, raw_attr_count,
        "parsed {tests_seen} top-level #[freenet_test] fns but the files contain \
         {raw_attr_count} such attributes; a nested test is not scanned"
    );
    assert!(
        tests_seen > 50,
        "scanned only {tests_seen} #[freenet_test] functions"
    );
    assert!(
        delegate_loads_seen >= 7,
        "found only {delegate_loads_seen} delegate loads in #[freenet_test] bodies"
    );
    assert!(
        contract_loads_seen >= 2,
        "found only {contract_loads_seen} non-default contract loads in #[freenet_test] bodies"
    );
    assert!(
        missing.is_empty(),
        "#[freenet_test] bodies run inside timeout_secs, so these builds would run \
         on the clock (#6784):\n{}",
        missing.join("\n")
    );
}
