//! [`stderr_line!`](crate::stderr_line): `eprintln!` without the panic.

/// Write a line to stderr, ignoring a failed write.
///
/// `eprintln!` panics when stderr cannot be written: a full disk under the
/// supervisor's log file, or a pipe whose reader is gone. In the node that
/// panic replaces the exit code the supervisor acts on (update, port in use,
/// fast crash) with 101, which the post-update rollback counts as a crash, and
/// skips whatever teardown follows the line. Use this instead in code that runs
/// in the node or in the process that supervises or updates it.
///
/// Internal to the `freenet` library and binary: not a stable API.
#[doc(hidden)]
#[macro_export]
macro_rules! stderr_line {
    ($($arg:tt)*) => {{
        use ::std::io::Write as _;
        #[allow(clippy::let_underscore_must_use)]
        let _ = ::std::writeln!(::std::io::stderr(), $($arg)*);
    }};
}

#[cfg(test)]
mod tests {
    /// The lines of `src` that are compiled into the product: no comment lines
    /// and no column-0 `#[cfg(test)] mod`. Such a module ends at the next
    /// column-0 `}`, as rustfmt lays it out; if a string in a test ends it
    /// early, test text is scanned too, which can only fail the pin loudly.
    fn production_lines(src: &str) -> Vec<(usize, &str)> {
        let mut out = Vec::new();
        let mut lines = src.lines().enumerate().peekable();
        while let Some((i, line)) = lines.next() {
            let opens_test_module = line == "#[cfg(test)]"
                && lines.peek().is_some_and(|(_, next)| {
                    !next.starts_with(char::is_whitespace)
                        && next.contains("mod ")
                        && next.ends_with('{')
                });
            if opens_test_module {
                lines
                    .by_ref()
                    .find(|(_, l)| *l == "}")
                    .expect("end of a test module");
            } else if !line.trim_start().starts_with("//") {
                out.push((i + 1, line));
            }
        }
        out
    }

    /// Code that runs in the node, or in the run-wrapper that supervises it,
    /// writes to stderr only through `stderr_line!`: `eprintln!` panics when
    /// the write fails, which loses the exit code or ends the task it is in.
    /// (`tray.rs` runs in the run-wrapper. `update.rs` has its own pin, beside
    /// its tests. Commands a person runs may keep `eprintln!`.)
    #[test]
    fn node_and_supervisor_code_never_panics_writing_stderr() {
        let files = [
            ("bin/freenet.rs", include_str!("../bin/freenet.rs"), 9),
            (
                "bin/commands/auto_update.rs",
                include_str!("../bin/commands/auto_update.rs"),
                4,
            ),
            (
                "bin/commands/service/wrapper.rs",
                include_str!("../bin/commands/service/wrapper.rs"),
                7,
            ),
            (
                "bin/commands/tray.rs",
                include_str!("../bin/commands/tray.rs"),
                3,
            ),
            ("config.rs", include_str!("../config.rs"), 2),
            ("node/p2p_impl.rs", include_str!("../node/p2p_impl.rs"), 9),
            (
                "node/network_bridge/p2p_protoc.rs",
                include_str!("../node/network_bridge/p2p_protoc.rs"),
                1,
            ),
            (
                "tracing/register.rs",
                include_str!("../tracing/register.rs"),
                1,
            ),
            ("tracing/tracer.rs", include_str!("../tracing/tracer.rs"), 5),
            (
                "util/rate_limit_layer.rs",
                include_str!("rate_limit_layer.rs"),
                3,
            ),
        ];
        for (name, src, at_least) in files {
            let lines = production_lines(src);
            let panicking: Vec<_> = lines
                .iter()
                .filter(|(_, l)| l.contains("eprintln!") || l.contains("eprint!"))
                .collect();
            assert!(
                panicking.is_empty(),
                "{name}: use stderr_line!, which cannot panic: {panicking:?}"
            );
            // The scan reached the code it is about.
            let found = lines
                .iter()
                .filter(|(_, l)| l.contains("stderr_line!("))
                .count();
            assert!(
                found >= at_least,
                "{name}: {found} stderr_line! calls, expected {at_least}"
            );
        }
    }
}
