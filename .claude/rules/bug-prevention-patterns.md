---
paths:
  - "crates/core/**"
  - "scripts/**"
---

# Bug Prevention Patterns (freenet-core)

Patterns that have caused repeat production bugs in this crate. When your
PR touches one of these patterns, apply the corresponding rule.

## `Command::spawn` after `FreeConsole()` or Windows autostart

Any child `Command::spawn()` reachable from a process that has called
`FreeConsole()` — or was launched by Windows autostart without a
console at all — MUST explicitly set all three standard handles, to
null or to a file it opened itself:

```rust
cmd.stdin(std::process::Stdio::null())
   .stdout(std::process::Stdio::null())
   .stderr(std::process::Stdio::null());
```

What is forbidden is INHERITING a handle, not writing somewhere. A file
handle is as valid for a console-less child as null is, and null discards
output an operator may need: `spawn_update_command` nulled the updater's
stderr, so a failed auto-update left no reason in any log (#5799). It now
appends stdout/stderr to the wrapper log, falling back to null when the
log cannot be opened (`update_output_stdio`).

Inheriting the parent's invalid standard handles makes `spawn()` fail
with `"The handle is invalid"` (`ERROR_INVALID_HANDLE`, os error 6).
The failure is silent — `spawn()` returns `Err` but the caller's only
signal is a "subprocess didn't run" at a higher level, which is easily
misdiagnosed as a network failure, AV lock, or permission issue.

### Repeat offender history

| Issue | Site | Fix |
|-------|------|-----|
| (original) | network-child spawn in `run_wrapper_loop` | `service.rs` — null stdio on the `freenet network` child spawn. |
| [#3933](https://github.com/freenet/freenet-core/issues/3933) | `open_log_file` notepad / open / xdg-open | `tray.rs` — null stdio on the viewer spawn. |
| [#3934](https://github.com/freenet/freenet-core/issues/3934) | `spawn_update_command` | `service.rs` — null stdio; caused the exit-42 restart loop. Since #5799 stdout/stderr go to the wrapper log instead, never inherited. |

A cross-reference comment on the `FreeConsole()` call in
`service.rs::run_wrapper` enumerates the known downstream spawn sites.
Add any new one to that list the same commit you introduce it.

### Audit

Every `Command::new(...)` hit below must either set all three handles
explicitly (null, or a file it opened) OR document why the call site is safe (e.g. user-facing
CLI entry point that has not detached from its console).

```bash
grep -n 'Command::new' crates/core/src/bin/commands/service.rs \
                      crates/core/src/bin/commands/tray.rs
```

Source-level regression pins live in:

- `commands::tray::tests::open_log_file_spawn_must_null_all_three_standard_handles`
- `commands::service::tests::spawn_update_command_must_null_all_three_standard_handles`
- `commands::service::tests::taskkill_pid_must_null_all_three_standard_handles`

A future revert of any of these null-stdio calls fails CI with a
specific, issue-numbered error message rather than shipping the
regression silently.

## Log markers that a CI gate greps for

A gate that decides whether a release ships by grepping the node's log is only
as real as the marker it greps for. Two independent mechanisms silently turn
such a gate into one that cannot fail, and #5236 hit both at once — in the
canary whose entire purpose was to stop a vacuous release signal.

**1. Level.** `crates/core/Cargo.toml:124` enables tracing's
`release_max_level_info`, which compiles out everything below INFO *in release
builds*. A `debug!` marker therefore does not exist in the binary the gate
inspects. It is present in every debug build, so it looks fine locally and in
any test that runs a debug binary; the gate observes nothing and can only pass
vacuously. The `Startup update check complete` marker was a `debug!`, which made
the most common healthy outcome ("finished, staying on this version") produce no
log ending at all — byte-for-byte indistinguishable from a node killed
mid-request.

**2. Anchor.** A whole-file `grep -F` for the marker is satisfied by ANY
occurrence in the file, including a `//` comment — very often one inside the
file's own `#[cfg(test)] mod tests` block, where log excerpts get pasted as
documentation. The source pin then tracks the comment, not the code.

| Marker | How it broke |
|--------|--------------|
| `Startup update check complete` | Emitted at `debug!`, so absent from every release binary. The canary's "did the check finish?" assertion could never observe it. |
| `failed to parse latest version` | Occurs twice in `auto_update.rs`: the production `tracing::warn!` (the format literal `Startup update check: failed to parse latest version '{}'`) and a prose comment inside that file's own `#[cfg(test)] mod tests` (`// WARN failed to parse latest version 'v0.2.121':`). Both are quoted rather than cited by line number on purpose — the first version of this row cited `:1546`/`:1757`, which this very commit's +23 lines had already shifted to `:1569`/`:1780`. A line number in a rule about stale pins rots faster than the thing it describes. Rewording the production line left all 22 assertions green — including `ok - source pin: parse-failure marker` — while a node carrying the #5221 bug then logged check-ran + reworded-warn + check-complete and the canary reported `OK: parsed GitHub's response`. An ordinary log reword deletes the gate, with CI green throughout. |
| (no marker at all) | The gate had nothing to say WHICH release the node compared against, so its healthy verdict was byte-identical to a silently-wrong comparator's — see the positive-fact rule below. Closed by `MARKER_LATEST_SEEN`. |
| `triggering auto-update` | A fixed string, so it never matched the urgent site's "triggering IMMEDIATE auto-update" (cited by phrase: the six line numbers this table and the canary once carried were all low by 12 within one release). A node that took the urgent path read as one that never decided to update, for as long as that site had existed. Fail-closed, hence unnoticed. Closed by `MARKER_TRIGGERED_RE` plus a count pin. |

### The rule

- Emit any gate-observed marker at **`info!` or above**. Never `debug!`/`trace!`.
- **Pin the emitting call, not the file.** Match the macro together with its
  literal (`tracing::warn!("<marker>`), whitespace-stripped on both sides so a
  rustfmt reflow cannot disarm it. A bare file grep is satisfied by prose.
- **Pin every arm that shares the marker.** `compare_versions_for_startup` has
  two parse-failure arms; a pin on one lets the other drift.
- Prefer a marker string that is **specific enough not to appear in prose** —
  keeping the `Startup update check: ` prefix is what stops the test-module
  comment quoted above from matching at all.
- **Assert a POSITIVE fact, not the absence of an error.** "No error appeared"
  is satisfied by a component that is silently WRONG as well as by one that
  works: a `version_from_tag` regressed to a constant, or a normaliser
  truncating `0.2.121` to `0.2.12`, parses, compares, declines to update and
  logs a clean completion — a log byte-identical to a healthy node's. Make the
  code log the value it acted on, and have the gate compare it against an
  independently-obtained expected value. Resolve that expected value from the
  **same source the code uses** (here, the `releases/latest` redirect, not
  `api.github.com`): two sources that are allowed to disagree produce failures
  that are not bugs.
- **Pin the COUNT when a marker is supposed to match a SET of call sites.** A
  fixed-string `MARKER_TRIGGERED` missed the urgent site ("triggering
  IMMEDIATE auto-update") for as long as that site existed, so a node taking
  the urgent path read as one that never decided to update. It failed CLOSED,
  which is exactly why nobody noticed — **fail-closed is not the same as
  correct, and it is the condition under which a wrong enumeration survives
  longest.** But **the count must not be derived from the marker it audits.**
  The first version of that pin computed the actual site count as
  `grep -cE "$MARKER_TRIGGERED_RE"` — the very regex under audit — so a site
  the regex failed to match was missing from the count too, and the two errors
  cancelled. Demonstrated: adding a sixth trigger site worded "triggering a
  fresh auto-update" left the suite fully green, including the assertion
  claiming exactly five sites. It caught a REWORDED existing site (count drops)
  and nothing else, which is the weaker half of what it advertised. Derive the
  expected count from a **structural** anchor the marker cannot influence —
  here `update_tx.send(new_version)`, the call that actually requests the
  update — then assert the marker matches all of them. Same shape as the
  "metric re-derived at the call site" row below: an audit whose two operands
  come from one source cannot report a disagreement.
- **A skip branch in a gate is a vacuous-pass waiting to happen.** If the gate
  can only run its check when some input is present, pin the caller that
  supplies it. `assert_detection_healthy` skips the equality check when
  `CANARY_EXPECTED_LATEST` is unset — correct for keeping the function pure and
  fixture-testable, but it makes the check only as real as `cmd_preflight`, so
  that assignment is itself pinned.

### Audit

Every marker a script greps for must resolve to production code at every
occurrence, and its pin must be mutation-tested by rewording the real call and
confirming the pin goes RED.

```bash
grep -n '^MARKER_' scripts/auto-update-canary.sh
# then, for each marker, confirm no occurrence is a comment:
grep -n "<marker>" crates/core/src/bin/commands/auto_update.rs \
                   crates/core/src/bin/freenet.rs
```

Source-level regression pins live in
`scripts/auto-update-canary_test.sh`: `pin_warn_literal` for the parse-failure
arms, the INFO-level checks on `MARKER_CHECK_COMPLETE` and
`MARKER_LATEST_SEEN`, the trigger-site COUNT pin, and the pin that
`cmd_preflight` still arms the equality check. The gate's own WIRING — that the
canary still runs, and still runs before `--draft=false` — is pinned by
`scripts/release_canary_wiring_test.sh`.

## A completion predicate that is a proxy for the real termination condition

**A cheap proxy that *usually* agrees with the real condition reads as
equivalent, gets copied to each new consumer, and diverges in the one
case nobody tests.** freenet-core has three implementations of "is this
stream finished" over the same fragment buffer, and two of them shipped
the same off-by-one.

The proxy here is a FRAGMENT COUNT; the real condition is
`bytes_delivered >= advertised_bytes`. Two properties make this genre
expensive out of proportion to the bug:

- **The failure is silent at the site that causes it.** The truncating
  peer reports success. The victim is the *downstream* peer, which dies
  on an inactivity timeout naming neither the cause nor the culprit — so
  the error surfaces in a different process from the defect, and the
  telemetry that would prompt an audit says everything was fine (#5445).
- **Each copy looks locally reasonable**, so fixing one consumer leaves
  the others and nothing flags the asymmetry.

The buffer allocates `base + 1` fragment slots, where
`base = ceil(total_bytes / FRAGMENT_PAYLOAD_SIZE)`, because embedding
metadata in fragment #1 (#2757) reduces that fragment's payload and makes
the sender emit one extra fragment. `is_complete()` is
`contiguous >= base` — the BASE count — so it goes true **one fragment
early** on exactly those streams.

| Consumer | State |
|---|---|
| `streaming_buffer::assemble()` | Correct: discriminates on assembled length vs `total_size`, keeps waiting when `is_complete()` is true but bytes are short. |
| `StreamingInboundStream::poll_next` | Was wrong; fixed in #5270. Ended on `is_complete()` alone, so `pipe_stream` forwarded short and the downstream peer sat in `assemble()` until its 5 s inactivity timeout. |
| `PipedStream` | Still wrong, currently dead code — #5440. Computes `total_fragments` as the base count, so it declares completion early AND then rejects the genuine final fragment as out of range. |

**The rule:** the discriminator is the BYTE total, never the fragment
count. A fragment count is an estimate derived from an assumption about
payload sizes; `total_bytes` is what the sender actually advertised.

**And the transferable half:** when a predicate this load-bearing has more
than one implementation, the bug is the duplication, not any one copy.
Before adding a fourth, ask whether it can call the existing one. When
auditing a fix to one, grep for the others — #5440 was found only because
the #5270 review enumerated every `is_complete()` call site, and it had
been wrong since it was written. A truncation that reports success is
also invisible in telemetry (#5445), so nothing prompts the audit on its
own.

## Cross-test interference through process-global state: CI cannot see it

A guard whose two inputs rot from one cause. Every CI job runs `cargo
nextest`, which runs each test in its own process, so **no CI job can observe
a bug in which one test interferes with another through process-global state**
— there is no shared process for it to happen in. Only plain `cargo test` can
expose it, which is why `git-workflow.md` asks for one full run of it per
branch. `ci.yml`'s "process isolation handles it (#3051)" describes the
symptom being absent, not the class being checked, and is exactly the sentence
that stops a reader investigating. `[profile.ci] retries = 2` is the *smaller*
half of the gap: it can only launder a failure CI was otherwise able to see.

Generalises past any one library: **any process-global cache whose value is
decided by whichever thread arrives first** is order-dependent, and
per-process isolation hides it entirely. Instance ([#4927](https://github.com/freenet/freenet-core/issues/4927),
fixed in #5314): `tracing` caches each callsite's `Interest` process-globally
on first touch and resolves it against the *registering* thread's subscriber,
so a test with no subscriber pinned callsites to `never` and blinded another
test's thread-local log capture to those callsites only. 29 failures in 1000
`cargo test -p freenet --lib subscriber_limit_tests` runs across three tests,
0 in 2000 after the fix, and **unreachable under nextest at any repeat
count**. `test_utils::TestLogger` still has the same hazard: #5315.

The mirror shape is a **global cleared by whichever thread leaves first**.
Instance ([#5673](https://github.com/freenet/freenet-core/issues/5673)): the
simulation harness's packet-delivery callback, the thing that makes
`SimOperation::CrashNode` actually drop packets, was one process-global slot,
and every `SimNetwork::Drop` cleared it. Under plain `cargo test` the first
simulation to finish turned crash enforcement off for every other one, so
crash tests could pass without the crash ever happening. The fix was to key
the state by the network that owns it, as every other harness registry
already was. A third member was a global keyed by something two simulations
can share. `ADDRESS_NETWORKS` mapped each socket address to one network, last
registration wins, and simulations derive addresses from seed and node
locations, so concurrent simulations registered identical addresses and a node
could bind into the other simulation's network (#5676). Keying by owner is not
enough when the key itself collides: the address now records every network
that registered it, and a bind resolves to the one registered from its own
thread.

Audit question for any new or changed test: *could this interact with other
tests through global state* (a static cache, `set_global_default`, an env var,
a singleton registry, a shared temp path)? If so, run plain `cargo test`
locally at scale and say so in the PR — a green nextest CI run has not
examined it. Full guidance, including the fix shape that worked (enough
permanently-registered dispatchers to defeat the `live <= 1` fast path,
`Interest::sometimes()` not `always()`, never the global default) and why the
regression test must run in a child process, is in
[testing.md](testing.md#cross-test-interference-is-invisible-to-ci--only-plain-cargo-test-can-see-it).

### The mirror image: a failure that is the HARNESS, not the code

The section above is about a real bug the runner hides. This is the same
confusion in the other direction — **a green-code failure produced by how the
suite was run** — and it costs time in a nastier way, because the instinct on a
red test is to look at the diff.

**A test that re-execs `std::env::current_exe()` is broken by any concurrent
`cargo` invocation against the same target dir.** Cargo replaces the test binary
while the test is holding a path to it, and the child fails to spawn with
`NotFound` — nothing to do with the code under test. In `crates/core` this is
`wasm_runtime::engine::wasmtime_engine::tests::{test_instance_virtual_memory_reservation_bounded_3986,
test_store_refresh_reduces_vm_maps, delegate_store_refreshes_every_instance_and_bounds_vm_size,
delegate_rlimit_as_fallback_runs_in_constrained_subprocess}`, which re-run
themselves as subprocesses to measure VM maps or `RLIMIT_AS` in isolation. The
binary crate has more since #5799, which
re-exec the test binary instead of forking so a child inherits no other test's
file lock: `commands::service::tests::wrapper_lock_is_exclusive` (runs its
assertions in a re-executed child), the `commands::rollback::tests::LockHelper`
users (`the_record_lock_excludes_another_process`,
`every_record_writer_waits_for_a_lock_another_process_holds`,
`a_wedged_lock_holder_does_not_block_a_writer`) and
`commands::update::staged::tests::cache_lock_excludes_another_process`, and
`commands::update::tests::the_spent_budget_exit_holds_the_release_being_installed`
(the spent-budget exit ends the process, so it runs in a re-executed child).

The symptom to recognise, so nobody bisects it:

```
panicked at .../wasmtime_engine.rs:NNNN:
Failed to spawn subprocess: Os { code: 2, kind: NotFound, ... }
```

Not reachable in CI, which does not run concurrent cargo against one target dir.
It is routine on a workstation running several agents, where a second `cargo
clippy`, `cargo build` or `cargo test` in another shell is enough. **Before
investigating a failure in these subprocess tests, check whether anything else was
building**, and re-run them with the target dir to yourself; they pass in an
isolated run. Same species as the row above — a property of how the suite is
run, misread as a property of what it tests.


## Self-satisfying `include_str!` source-scrape pins

A source-scrape pin — a test that `include_str!`s its own crate's source
and asserts some symbol appears inside a function — **silently stops
testing** when its anchor moves. `split_once` does not fail on a missing
anchor: it matches a *later* occurrence, which is very often the pin's
own assertion string literal further down the same file. The "scoped"
region then balloons to the rest of the file, where the searched-for
symbol certainly appears somewhere, and the assertion passes vacuously
under a name that tells the next maintainer the case is covered.

Seen twice, both shipped:

| Issue | Pin | How it broke |
|-------|-----|--------------|
| [#5102](https://github.com/freenet/freenet-core/issues/5102) | `test_get_latest_version_consults_rate_limit_bucket` | PR #5103 moved `reqwest::Client::builder()` out of the scoped function. Deleting the `try_consume_node_poll()` guard **entirely** still passed. |
| #5102 follow-up | `open_log_file_spawn_must_null_all_three_standard_handles` (tray.rs) | Anchor self-matched the test's own literal; end anchor `"\n#[cfg(test)]"` never matched (tray.rs's `#[cfg(test)]` is *above* the function), so `unwrap_or` widened the region to EOF. It bit only because that function is the file's sole null-stdio site — **complying with the `Command::spawn` rule above would have supplied a decoy and killed it.** |

### The rule

Scope every source-scrape pin to the function body, and make a moved
anchor fail LOUDLY rather than widen silently. `commands::auto_update`'s
test module has a `fn_body()` helper that does this; copy it rather than
hand-rolling a `split_once`. It:

- slices from the signature to the function's closing brace;
- rejects a signature that matched **inside the test module** (the #5103
  fallthrough — position check, because a region starting after
  `#[cfg(test)]` can never *contain* it);
- rejects an **indented** signature, because the `\n}\n` end anchor finds
  the enclosing `impl`'s brace for a method, not the method's own (all
  six `impl UpdateCommand` methods in `update.rs` slice to the same
  ~650-line region).

**Prefer a cross-file scrape.** A pin that lives in `auto_update.rs` and
scrapes `update.rs` cannot be satisfied by its own assertion literal at
all — a structural guarantee rather than a check someone must remember.

### The variant `fn_body()` does not catch: the anchor survives the deletion

`fn_body()` fixes a *moved* anchor. It does nothing about an anchor that
is still exactly where the pin expects because the call was **commented
out**. `// interleave(&mut ops, seed);` contains the string
`interleave(&mut ops, seed);`, so `split_once` finds it, the region
splits where it always did, the before/after assertions still hold, and
the pin stays green over a shuffle that no longer runs. Deleting the line
outright fails loudly; disabling it does not — and disabling it is what a
person actually does while debugging, which is precisely when the pin is
the only thing left watching.

Found in review of #5271, where the PR's own new pin AND the pre-existing
one it was modelled on both survived commenting out the call they guard.
Verified by doing it: both stayed green before the fix, both go red after.

**The rule:** a pin that guards a *call* must require the call at
statement position — the call text preceded on its line by nothing but
whitespace — not merely present in the region. A few lines:

```rust
fn split_at_call<'a>(body: &'a str, call: &str) -> (&'a str, &'a str) {
    let at = body
        .match_indices(call)
        .find(|(i, _)| {
            let line_start = body[..*i].rfind('\n').map_or(0, |n| n + 1);
            body[line_start..*i].trim().is_empty()
        })
        .map(|(i, _)| i)
        .unwrap_or_else(|| panic!("`{call}` is not called at statement position"));
    (&body[..at], &body[at + call.len()..])
}
```

**The generalisation, which is the part worth carrying:** a source-scrape
pin asserts that *text exists*, while the property it is standing in for
is that *code runs*. Every gap between those two is a way for the pin to
pass vacuously — a moved anchor, a self-matched literal, a commented-out
call, a call moved inside a branch that is never taken. When writing one,
ask what the cheapest edit is that keeps the text and removes the
behaviour, then make that edit fail. **And test the pin by performing that
edit**, because a pin nobody mutated is a pin nobody has evidence about.

### The same class without `include_str!`: an expectation stored as a copy

A pin does not need a sliding anchor to follow its subject. **An expected
value stored as a plaintext copy of the value it guards is rewritten by
the same edit that changes the value**, so the pin renames itself and
stays green. Nothing self-references; the two literals are simply
identical, and the realistic edit is a sweep over both.

Seen in #5303. `MARKER_LATEST_SEEN_SINCE` names the first published
release emitting a log marker; rewording the marker requires moving it,
and nothing prompted anyone (the source pin interpolates the marker, so
it follows a rename by construction). A freeze was added storing the
expected marker text as a literal beside the constant. Its own mutation
test killed it: a reword is performed as a `sed` sweep across the files
mentioning the marker, that sweep rewrote the frozen expectation too, and
the suite passed with the constant still stale.

Then the fix's *fix* failed the same way one level up. With the text
stored base64 the reword went red — but following the failure message's
own instruction (regenerate the encoded blob) went green again with the
version constant untouched. Two adjacent assertions are not a pair.

**The rules:**

- **Encode the expectation** (base64, hash, checksum) whenever the value
  it guards is text a sweep could match. Leave it plaintext only when the
  realistic wrong edit is a human typing one new value — a version
  constant qualifies, since bumps touch `Cargo.toml` and the lockfile,
  not test scripts. Document the asymmetry where you rely on it.
- **A freeze forces a decision only if the remediation cannot be
  performed without making that decision.** Freeze values that must move
  together as ONE blob, so regenerating the expectation is impossible
  without re-stating both.
- **Mutation-test the REMEDIATION PATH, not just the regression.** Apply
  the mutation, then do exactly what your own failure message says, and
  check whether the suite goes green while the problem remains.

### Load-bearing justifications rot fastest, and their staleness is self-concealing

A systematic sweep of #5303 found eight stale comments. **Seven were not
descriptions of code — they were justifications**: *"this is the only thing
keeping X out"*, *"mutation-tested: deleting this left the suite green"*, *"the
grep returns nothing, so that hazard is not real"*, *"the lifecycle test covers
this against real boots"*. Every one was false at the head that carried it.

Two properties make this class worse than an ordinary stale comment:

- **They tell the next reader to stop checking.** That is their whole purpose.
  So the comment most likely to be wrong is the one most likely to suppress the
  verification that would catch it. One of them — *"the grep returns nothing"* —
  was the sole stated reason for deleting a real entry from a
  contributor-facing list. The grep returned two hits.
- **They rot precisely when the thing they justify is STRENGTHENED.** "This is
  the only guard" stops being true the moment you add a second guard, which is
  the good outcome. Three of the seven rotted that way inside four commits.

They also mislead the *careful* reviewer specifically: a comment that outlived
its code is indistinguishable from the bug it describes, and the careless reader
never gets that far. One such comment in #5303 ("recorded from the LAST attempt",
left behind by the commit that replaced last-writer-wins with a latch) cost a
full review round — the reviewer read the tree rather than the author's report,
which was the correct instinct, and the tree lied.

**The rule:**

- **A count or a grep result does not belong in prose.** Compute it where it can
  go red. #5303's `EXIT_UNVERIFIED_ENVIRONMENTAL` pin reads the constant out of
  the script instead of restating `75`; its shell-assertion counter recomputes
  "no `*_test.sh` is invisible to this grep" on every CI run instead of carrying
  the numbers a reviewer had measured by hand. Both replaced sentences that had
  already gone stale once.
- **Prefer "the first of two guards" to "the only guard".** State what a check
  does, not what nothing else does — the second claim is falsified by the next
  improvement.
- **When you change code, the nearby comment is part of the change.** Especially
  when the change makes an old caveat unnecessary: that is when the sentence
  survives, because nothing forces you to look at it.
- **When a comment and the code disagree, verify against the code before
  reporting** — then fix the comment as a defect in its own right.
- **A defect found at one site is not fixed until you have ENUMERATED every
  site of that shape, and "enumerate" means grep, not recall.** This appeared
  four times in one night in #5303, and the fixes were the misses: the
  comment-stripping filter was applied to one job-block extraction while three
  siblings went without (twice, in successive commits); the SIGPIPE fix in
  #5236 corrected two helpers and left four call sites inside the very function
  those helpers serve; and a false "on all N attempts" claim was corrected in
  one branch while its sibling twelve lines away kept it. Each time the author
  had just understood the defect completely, which is exactly when the
  remaining instances feel like they cannot be there.

  Three of the four were caught only because a MUTATION FAILED TO APPLY —
  `PATTERN NOT FOUND` with the suite green. **An unapplied mutation is not a
  pass; it is an unexplained observation**, and here the explanation was always
  that the string had moved or been half-fixed. Chase it.

  Prefer removing the class over fixing the instances: three extractions became
  one `yaml_job_block` helper, so a fourth caller cannot forget the filter
  because there is nothing to forget.

### Relation pins between quantities on different clocks

A pin asserting a fixed relation between two values that change on
*different schedules* is correct in one phase and wrong in another. It
looks anchored — the second quantity is one the author cannot influence,
which is normally the point — but it encodes a phase assumption nobody
writes down.

#5290 pinned `MARKER_LATEST_SEEN_SINCE >= crate version`, on the premise
"the marker is new in this tree, so no published release emits it". True
until that release published; the pin then blocks the *next* release for
holding the correct value. Reversing it to `<= crate version` is correct
after publication and wrong during a marker reword, where the right
constant is crate+1 and the pin goes red for it.

The constant tracks **release history**; the crate version tracks **this
tree**. No relation asserting they stay in step holds in both phases.

- Ask **"what future state legitimately requires this to move?"** before
  pinning a relation. If the answer is "a state where the relation is
  violated", the relation is the wrong pin.
- Prefer a **freeze on the value**, which is phase-independent and
  catches strictly more (the empty string, and the most likely wrong
  value, neither of which a one-sided relation sees).
- A *loose plausibility bound* is not the same thing and is not refuted
  by the above: `<= crate + 1` passes during a reword. Note that the
  claim "it fires on a reword too" was repeated through two reviews
  before anyone did the arithmetic — **check a refutation before
  propagating it**, especially one that is a single comparison.

### Audit

Every pin must be mutation-tested when written: apply the exact
regression it names and confirm it FAILS. A pin nobody has seen fail is
not known to work.

```bash
grep -rn 'include_str!("' crates/core/src/bin/ | grep -v assets
```

## Finishing the sentence and stopping there

The author knows the rule. They have just written it down, in a comment, in
this edit. Then a few hundred lines away, or twenty lines below, or in the
function immediately adjacent, the same edit does the thing the sentence
forbids.

This is not ignorance. Writing the sentence discharges the sense of having
handled it, so the writer stops looking for the other places it applies. And
the comment is evidence the concept was present, which is why it reads as
covered to the next reviewer as well: a paragraph explaining a trap sits
directly above code that walks into it, and nobody rereads the code because
the paragraph appears to have answered for it already.

The third row below is the dangerous form. A wrong comment misleads a reader
and a weak test fails to catch a regression, but a wrong `FALSIFY` instruction
recruits the next person into confirming something false. They run the mutation
it names, see the result it predicts, and come away with more confidence than
if nothing had been written.

### Repeat offender history

All three are from one PR,
[#5606](https://github.com/freenet/freenet-core/pull/5606), and all three were
authored in the same edit as the text they contradict rather than inherited
from an earlier one.

| Site | What the text said | What the same edit did |
|------|--------------------|------------------------|
| `contract.rs`, the sweep-budget comment vs `PARK_WORK_BUDGET` | corrected "the guard always wins that race" down to a 15 s margin, because the strong form was false | authored a fresh over-strong bound a few hundred lines away: `2 x MAX_RESUME_DRAIN_BATCH` (32), where the real per-iteration ceiling is `(MAX_RESUME_DRAIN_BATCH - 1) + 25` per loop and 80 across both |
| `contract.rs`, `fn_region` vs `enclosing_fn` | `fn_region`'s rustdoc warns that anchoring on `"\nasync fn "` misses `pub async fn` | `enclosing_fn`, the next function in the file, was anchored on exactly that, so a chokepoint call in a new `pub async fn` was attributed to the allowed function declared above it |
| `delegate_park.rs`, `a_partially_resolved_upsert_pair_keeps_the_unresolved_one_s_context` | a comment twenty lines above records that building the object by hand pins a true property of the wrong object, and that this is why the original bug survived | its `FALSIFY` line named a mutation that test structurally cannot see. A reviewer defaulted the context in `owed_upserts`, the only production site that builds the owed list, and the test stayed green |

Two earlier instances of the same shape are recorded on that PR:
[#5238](https://github.com/freenet/freenet-core/issues/5238) carried only one
of two known dimensions across a bound it was otherwise correct about, and
[#5493](https://github.com/freenet/freenet-core/pull/5493) named a bypass in a
comment, closed it in one consumer, and left it open in a sibling consumer
forty lines away in the same file.

### A membership check answers "is it named", never "does it contribute"

The cleanest statement of this whole section came out of FIXING it, and it is
worth more than the three instances above because it says what to expect next
time.

A guard asked whether a budget's name occurred in the text of the function that
sums the budgets. That is a membership check over characters, so it was defeated
by a comment: this file's own new prose named a budget in an explanatory
paragraph, and that budget's exclusion row went unconsulted from the commit that
added the paragraph.

The fix was to stop scraping and sum a slice of `(label, value)` pairs, so the
question became "is this name a label in the slice the function accumulated" --
a fact about the accumulation rather than about the source text. **And the same
defect reappears one level up, immediately.** A label with a zero value satisfies
every membership check while contributing nothing to the total:

```rust
("parked_budget_for", 0),   // present, named, summed, and worth nothing
```

So the guard needs the second question too: each term must be non-zero on a
representative host, with the legitimate zeros written down in a table that is
itself checked for staleness. Otherwise the exclusion table is just a third
place an entry can sit un-consulted.

**Expect this whenever a check moves from text to structure.** The move is
almost always right -- structure cannot be defeated by an adjacent comment --
but it inherits the question one level up, and the new level is where nobody
looks, because the fix feels finished. Ask of any guard: *does passing it
require the thing to CONTRIBUTE, or only to be present?*

Sibling shape, same source: **a guard's own failure mode is often disguised as
the guard working.** The mutation harness took an exclusive lock before arming
its restore path, so an exception in between left the lock held forever -- and a
stranded lock presents as "the harness refuses to run", which is exactly what
correct exclusivity looks like. A guard that fails silently into its own success
message is worse than no guard, because the reader has been given a reason to
stop looking.

### The commonest form is duller than the three above: prose that outlived its code

The rows above are all a comment contradicted by code written in the SAME edit.
The high-frequency version is a comment contradicted by code written LATER, and
it is worth naming separately because it is not a lapse of attention: the edit
that invalidates the prose is usually in a different paragraph, a different
item, or a different file, and nothing in the compiler or the test suite reads
English.

One review of [#5606](https://github.com/freenet/freenet-core/pull/5606)
produced four in one change, and the shapes are worth recognising:

- **A rustdoc attached to the wrong item.** `within_fetch_allowance`'s entire
  doc block, including the paragraph explaining why its return type is a
  disposition rather than a `Result`, was separated from the following
  `/// ...` by no blank line, so all of it documented the `static` beneath it
  and the function had no doc at all.
- **A log line naming an outcome the code stopped producing.** The same
  function's `warn!` said it was "failing the upsert" after the behaviour
  changed to re-running inline, where the write completes. An operator-facing
  line that reports a failure that did not happen is worse than no line.
- **A doc describing the design a change replaced.** `OwedUpsert` still said
  reconciliation was a multiset match on `(contract, is_put)` twelve lines above
  the `HashSet<UpsertId>` that replaced it, and the field doc said it too.
- **A justification table whose reasons drifted.** Two `NOT_SUMMED` rows
  contradicted each other about which of `MAX_PARKED_BYTES` and
  `parked_budget_for` was summed, in a table whose stated purpose is that an
  exclusion is a decision someone wrote down.

The rule is the same search instruction, pointed the other way: **when you
change a behaviour, grep for the prose that describes it**: the doc on the
item, the doc on its neighbours, the log lines it emits, and any table that
gives a reason for it. And when a doc block sits above two items, check which
one it is actually attached to; a missing blank line moves it silently.

### The rule

**A comment naming a trap, a bypass, a missing dimension, or a bound that does
not hold is a search instruction, not a completed action.** Before the edit is
finished:

- **Grep for every other consumer** of the quantity, anchor, or invariant the
  sentence names, and check each one. The sibling is usually in the same file,
  which is what makes it easy to miss: it was on screen.
- **Reread what you wrote in this edit against the sentence you wrote in this
  edit.** Every row above is a self-inflicted instance, not an inherited one.
  The correction and the fresh violation shipped together.
- **Run every `FALSIFY` line you write.** An instruction that has never been
  executed is a claim about the test rather than a property of it, which is the
  same defect as the enumerated guards and self-satisfying pins elsewhere in
  this file. If the named mutation leaves the test green, fix the instruction
  or the test before merging, and say in the commit message which one was
  wrong.

### Audit

There is no grep for "this was actually run", so the audit is to enumerate the
instructions and account for each:

```bash
# Every FALSIFY line is a promise that a specific mutation was applied and the
# test went red. List them and check them off against a campaign log.
grep -rn "FALSIFY" crates/core/src/

# Comments that name a limit are the search instructions above. For each hit,
# grep the quantity it names and inspect every OTHER consumer of it.
grep -rnE "(does not|doesn't|cannot|can't|fails to) (catch|cover|see|hold|fire)" crates/core/src/
grep -rniE "same (trap|shape|omission|mistake)|one indirection away" crates/core/src/
```


## SIGPIPE under `pipefail`: a present marker reads as absent

In a script that sets `set -o pipefail`, piping a producer into a consumer that
**short-circuits** — `grep -q`, `head -n`, `read` — makes the producer die with
SIGPIPE (exit 141) as soon as the consumer stops reading. `pipefail` then
promotes 141 to the pipeline's status. So:

```bash
set -uo pipefail
if printf '%s' "$logs" | grep -qF "$MARKER"; then   # WRONG
```

reports **false for a marker that is present**. The `if` is not testing whether
the marker is there; it is testing whether the producer finished writing.

Three properties make this worse than an ordinary bug:

**It is volume-dependent, so it is intermittent.** Below the 64 KB pipe buffer
the producer finishes before `grep -q` exits and nothing happens. Above it, the
producer is still writing and takes the signal. Every small fixture passes; the
failure waits for a real input. Measured on #5236's canary, same log content
with only trailing volume varied: 1 KB → `rc=0`; 200 KB → `rc=1` with a wrong
diagnosis; a real 3.65 MB node log → `grep -acF` finds the line (count 1) while
the piped `grep -q` exits **141** and the direct `grep -q` exits 0.

**It corrupts the diagnosis, not just the verdict.** The gate blamed
"the startup update check never ran" — pointing the next reader at auto-update
detection when the fault was a shell pipeline. It hit 2 of 3 real preflight
runs and `cmd_preflight` does not retry an rc=1, so a healthy release was
blocked by an error about the wrong subsystem.

**Framing decides whether it fires, invisibly.** Whether the consumer can
short-circuit early depends on where the match falls and how the stream is
split into lines, neither of which is visible at the call site. Same file, same
consumer, match on line 1 of a 165 KB source:

```bash
sed 's/\\$//' "$AU" | grep -qF 'Auto-update'                # rc=141
sed 's/\\$//' "$AU" | tr -d '[:space:]' | grep -qF '…'      # rc=0
```

The second is safe only because `tr` deletes every newline, leaving one line
grep must read to EOF before it can report. `pin_marker` depended on that
accident without knowing it — deleting the `tr` as a "simplification" would
have armed the hazard on every source pin in the file at once.

### Repeat offender history

| Site | How it broke |
|------|--------------|
| `node_decided_to_update`, `node_check_settled` (`scripts/auto-update-canary.sh`) | Diagnosed and fixed when the mechanism was first found. Latent — canary logs never got large enough. |
| Four checks in `assert_detection_healthy`, same file, same commit | NOT fixed by that pass, and not latent: Gate A's normal path leaves the node logging ~33 KB/s until it is killed seconds later, so the markers sit far behind the buffer. |
| `pin_marker` (`scripts/auto-update-canary_test.sh`) | Safe only by accident of an intervening `tr -d '[:space:]'`, as above. |
| `printf '%s' "$WRONG_OUT" \| grep -qF` (`scripts/auto-update-canary_lifecycle_test.sh`) | Latent; would have reported "the wrong diagnosis" for the right one. |

### The rule

**When you fix this, fix every instance in the repo, not the one you were
reading.** That is the actual lesson of #5236: the same commit correctly
diagnosed the mechanism, wrote the explanation down in a comment, fixed two
helpers — and left four call sites inside the very function those helpers
serve. Grep first, fix the set, then write the comment.

Safe forms, in order of preference:

- **Grep the file directly** rather than slurping it into a variable and piping
  it: `grep -aqF -- "$needle" "$dir"/*.log`. No pipe, no producer to kill.
- **Match the variable with a bash glob**: `[[ "$out" == *"$needle"* ]]`. Also
  cheaper than forking grep.
- **Take a count and test it**: `[ "$(grep -acF …)" -gt 0 ]` — the pipeline's
  value is used, not its status.
- **`|| true`** where the producer's status genuinely does not matter — but
  prefer one of the above, since `|| true` also swallows real errors.

`head` in a command substitution (`v="$(cmd | head -1)"`) is the same class but
is normally fine: the value is used and the status discarded. It is only a
hazard when something consumes the pipeline's status.

### Audit

```bash
# which scripts are exposed at all
grep -ln 'pipefail' scripts/*.sh

# candidate sites; cross-reference against that list
grep -rnE '\|[[:space:]]*(grep[[:space:]]+-[a-zA-Z]*q|head[[:space:]]|read[[:space:]])' scripts/
```

A hit matters when the pipeline's **status** is consumed — an `if`/`elif`,
`&&`/`||`, a `while` condition, or a function whose last command it is. A hit
whose stdout is captured and whose status is ignored is benign.

The release-gate scripts that set `pipefail` are pinned against regression by
`scripts/auto-update-canary_test.sh` ("no 'pipe into grep -q' …"), which fails
if the form reappears in any of them. Regression tests in the same file drive
>64 KB fixtures through `assert_detection_healthy` in both directions, since a
small-fixture test cannot see this class at all.

**The rest of `scripts/` is NOT pinned and has not been audited site by site.**
As of #5236 the greps above return 20 scripts setting `pipefail` and ~69
candidate sites across all of `scripts/`. The gateway-tooling sites have since
been fixed (v0.2.172 rollout): `deploy-local-gateway.sh` and
`gateway-auto-update.sh` piped `systemctl list-unit-files` into `grep -q`, and a
present unit read as missing, which aborted a deploy after the binary swap (SIGPIPE
under `pipefail` is the likely cause; it was not reproduced, 0/500 at idle). They
now ask one unpiped question (`unit_is_loaded`, `systemctl show -p LoadState`)
with a bounded retry and four distinct outcomes (loaded, not-found, unusable,
unknown), and their `launchctl list | grep -q`, `openssl version | grep -q` and
`deploy-to-gateways.sh` journal-check, the cgroup read in `deploy-local-gateway.sh` and the `rustsec-watch.sh` self-test sites capture the output first. Keep it
that way: do not re-pipe a command's output into `grep -q` under `pipefail`, and
do not collapse "could not ask" into "no".


## A count cap enforced by REFUSAL, over entries that ordinary use refreshes

**A bound enforced by refusing newcomers is only safe when incumbents age out on
their own.** If ordinary traffic restamps an entry's TTL, nothing ever rolls off:
the cap is held permanently by whoever got in first and stayed active, and every
newcomer is refused **forever**, with no recovery path. That is the
permanently-refreshable GC exemption `AGENTS.md` forbids — wearing a memory bound
as a disguise, which is why it reads as correct in review.

#4981: the UPDATE limiter's 16,384 `(sender, contract)` slots. `*entry.get_mut() =
now` on every accepted UPDATE meant a busy pair refreshed its own TTL indefinitely,
so a new pair was refused, **never inserted**, and therefore stayed "new" forever —
every subsequent UPDATE from it dropped and re-counted. Silent data loss on the
UPDATE propagation path.

Two things made it survive for months:

- **Saturation was read as an attack signal, so exceeding the cap looked like the
  bound working.** It is not. Tracked pairs are distinct senders x distinct
  contracts, so 50 peers x ~330 contracts ~= 16,500 already exceeds the cap with
  nobody malicious. The module justified its bound purely as an anti-attacker
  measure and never reckoned with a healthy node simply outgrowing it.
- **The drop logged at `debug!`**, which `release_max_level_info` compiles out, so
  a production node discarding legitimate relayed UPDATEs left no greppable
  evidence and a dashboard tile was the only signal.

### Fix shape (#4997)

**Evict least-recently-used instead of refusing**, and:

- **Evict a BATCH** (`cap / 64`), not one entry. The victim scan is linear in the
  cap and cannot run while holding a shard guard, so under the saturation this
  targets — where the map is *persistently* full — one-per-admission means a
  continuous full scan on the receive path.
- **Release the shard guard before the walk**, and bound the post-eviction retry:
  the freed slot is not reserved, so another caller may take it.
- **Replace any incidental ceiling eviction removes.** Refuse-at-cap was also
  (accidentally) throttling attacker-chosen keys. Add the replacement explicitly
  and charge it **before** a slot is reserved, so a throttled peer cannot evict
  anyone on its way to being refused.
- **Count what you ACTUALLY removed, not the batch you selected.** A concurrent
  reaper can take a victim first; over-counting drives the size counter **below**
  the map's true length, letting the map grow past the cap — the one bound the
  whole mechanism exists to enforce. Note this is unobservable unless a test
  interleaves the reaper with an admission: with no such test, `remove()` always
  returns `Some` and the mutation is behaviourally invisible.
- **Make saturation visible in RELEASE builds**: `info!` plus a counter, never
  `debug!` alone.

### Where the wrong instruction came from

`.claude/rules/code-style.md` said, without qualification, *"Reject new entries when
the limit is reached"*. That is right for age-out-only collections and wrong for
refresh-on-use ones. It now carries the distinction; keep the two files in step.

Audit question for any bounded per-key map: **does ordinary use restamp this
entry's TTL?** If yes, reject-at-cap is a starvation bug, not a bound.

```bash
# Bounded per-key maps whose entries are restamped by ordinary use:
grep -rnE "get_mut\(\) = now|last_seen = now|last_refill = now" crates/core/src/
# ...cross-check each against how its cap is enforced:
grep -rnE "max_tracked|MAX_TRACKED" crates/core/src/
```


## A count cap reads like a memory bound; a FLAT memory cap reads like it scales

**The second half of the pattern above, and it bites the fix for the first
half.** Replacing a count cap with a byte cap is the right move — but a byte cap
written as a bare `const` is sized for exactly one host, and every reader after
you will assume it tracks the machine, because every budget beside it does.

#5544 introduced `MAX_PARKED_BYTES: usize = 64 * 1024 * 1024` precisely because
`MAX_PARKED_DELEGATES` bounded the NUMBER of parks and not their footprint. The
new cap was flat. Its siblings in `contract::executor::declared_cache_ceiling`
(`summary_budget_for`, `delta_budget_for`, `store_arena_budget_for`,
`budget_for_ram`, ...) are all RAM-derived, so a reader comparing them sees one
term that does not move and has no reason to think it should.

**How it surfaced, which is the useful part.** The flat cap was ALSO missing from
`declared_cache_ceiling` — and at the time `ring::hosting::cache::resident_overhead_budget_for`
derived the hosting budget as a *residual* from that sum, so hosting had been
treating 64 MiB already committed to parks as free. (Since #5647 the hosting
budget is its own share of the memory limit and the sum is test-only; the
aggregate-safety tests are now the only thing that sees a missing term, which
makes the discovery guard below more important, not less.) Adding the term turned
`cache_byte_budgets_are_aggregate_safe` red immediately: a 1 GiB VPS with 4
workers declared **566,231,032 bytes against a 536,870,912 half-limit**. The
over-commit was real from the day the cap shipped and unobservable until the
aggregate could see the term. Fixed by making it
`clamp(total_ram / 32, 8 MiB, 64 MiB)` like its siblings.

Audit questions for any new byte budget:

- **Does it scale with the host?** If it is a bare `const`, name the smallest
  supported host and check the aggregate still fits there.
- **Is it in the aggregate?** A budget outside `declared_cache_ceiling` is
  memory the aggregate-safety tests never see.
- **Can the guard on that aggregate FAIL for a budget nobody added to it?** If it
  validates a hardcoded list, it catches removal and not addition — see below.

**Recorded exception: inbound stream reassembly.** `MAX_STREAM_TOTAL_BYTES` and
`MAX_INBOUND_STREAM_BYTES_PER_CONNECTION` are flat and sit outside the
aggregate (listed in `NOT_SUMMED` with the reason). They bound one stream and
one peer, not the node: reassembly memory across the node is at most the
number of peers times the per-peer allowance (one budget, shared by a peer's
UDP connection and QUIC path). QUIC memory is NOT covered by the reassembly
allowance: it comes on top of it, the send window is outbound, and quinn holds
per-connection state of its own. Since the buffer budget (#5940) a QUIC data
path at its floor windows is charged a floor grant (`quic::budget::floor_grant`),
part of its per-path fixed charge, and its windows grow above that from one
node-wide budget (`quic::budget`, `quic_buffer_budget_for`, memory / 16)
shared max-min between the paths; what does not scale with the windows is a
fixed charge per connection (`quic::config::QUIC_CONNECTION_CHARGE_BYTES`).
The budget holds only growth, so the node's QUIC memory is data paths x
(fixed charge + floor grant) + budget. It is not in `declared_cache_ceiling`
(caches keep their own half-of-memory rule): it is the transport share,
`quic::config::quic_memory_ceiling_terms`, summed at the QUIC connection cap
with the caches and the hosting budget in
`declared_caches_plus_hosting_budget_leave_room_for_the_runtime`. The node's
connection limit is lowered to that cap while it may carry QUIC data, so the
bound holds when data is on. Do not copy the per-connection
exception shape for memory the node holds on its own initiative.

```bash
# Flat byte budgets, which should be rare:
grep -rnE "^(pub(\([a-z]+\))? )?const [A-Z0-9_]+_BYTES: usize = [0-9]" crates/core/src/
# ...against the RAM-derived shape they should usually have:
grep -rn "fn .*_budget_for" crates/core/src/
```

### And a guard that ENUMERATES cannot fail for something new

`declared_cache_ceiling_names_every_budget` was defended against every vacuity
mode its author anticipated — anchor uniqueness, a required closing brace, a
region-escape check — and then validated a **hardcoded list of eight names**. Its
own doc said "a new one is added here at the same time it is added there", which
is an honour-system requirement written as though it were a check. It catches a
summed budget being REMOVED and cannot catch one being ADDED, which is the case
that matters for a new budget.

The companion `declared_cache_ceiling_discovers_every_budget` DISCOVERS instead:
it walks the crate for budget-shaped declarations and requires each to be summed
or listed in a `NOT_SUMMED` table **with a written reason**, so an exclusion is a
visible decision rather than an omission — and asserts every `NOT_SUMMED` entry
is still discoverable, so the table cannot rot into names that no longer exist.
Both tests are kept, and each says in its rustdoc what the other covers: they
catch opposite things, and deleting one because the other "looks equivalent" is
the mistake this file exists to prevent.


## A refusal that is not counted renders as a clean zero

**Any code path that DISCARDS an input must count the discard.** Three bare
`continue`s, a throwaway local, or an ignored `Admission` all produce the same
result: an empty output that is indistinguishable from an output that was never
needed. The reader cannot tell "this contract had no related state" from "this
contract's related state was thrown away", and the first reading terminates the
investigation.

This is the sibling of the *"metric describing a filtering decision, re-derived at
the call site"* pattern, and the relationship is worth stating because the sibling
is the more dangerous of the two. A **wrong** count invites suspicion — someone
notices the number is implausible and digs. An **absent** count renders as a clean
zero, which nobody investigates. Same defect class, opposite symptom, worse outcome.

### Repeat offender history — three instances in one module, one release

All in `crates/core/src/conformance/capture.rs`, all found within a day of each other:

| Instance | What was discarded | How it presented |
|---|---|---|
| `admit_related`'s three refusal paths (#5368) | Related-contract state over the byte or slot budget, via bare `continue` | An empty related map. **Measured: 9 of 54 contracts on a live capture peer reached no verdict on ANY case — 2,474 cases — and nothing in the corpus said why.** 17% of hosted contracts were exempt from conformance checking by construction. |
| `reload`'s related-state refusals (#5368, found in review) | Same, at reload time under a smaller budget than wrote the corpus | Counted into a throwaway local, then overwritten with zero by the next flush — so the evidence was destroyed by the mechanism meant to record it. |
| `reload`'s **state** refusals (#5374) | States over the per-state ceiling, via a dropped `Admission` | A warning naming the ceiling as the cause while displaying `refused_too_large=0`. The message contradicts its own counter, and neither is obviously the liar. |

The first was a genuine coverage hole: a contract depending on a large related
contract became permanently unjudgeable, and an unjudgeable contract reads exactly
like a clean one. **Depending on related state must not be a way to escape
conformance checking.**

### The rule

When you write a branch that drops an input:

1. **Count it, under its own reason.** Not one counter for "refused" — separate
   causes need separate counts, because the remedies differ. `too_large` and
   `over_budget` are fixed by raising a byte budget; `no_slot` is a compile-time
   constant that no configuration changes, and telling an operator to re-run with a
   bigger budget sends them somewhere that cannot help.
2. **Carry the count into the artefact, not just the log.** Logs rotate; a corpus is
   replayed months later on another machine. If the only record of "this is
   incomplete" is a log line, the replay reads as a clean bill of health.
3. **Make it reach the documented consumer.** `fdev verify-merge --bundle` dropped
   `bundle.note` entirely, so the durable record existed and was invisible to the one
   workflow meant to read it. Check the whole path, not just the write.
4. **Test it by deleting the counter and asserting the test fails.** A refusal
   counter is exactly the kind of code that is never exercised by the happy path.

### Audit

```bash
# Discards with no adjacent counter increment:
grep -n "continue;" crates/core/src/conformance/*.rs
# Results whose Admission/outcome is dropped:
grep -nE "^\s*(sampler|self)\.(observe_state|observe_transition)\(" crates/core/src/conformance/*.rs
# Counters that exist but may not reach the artefact:
grep -n "refused" crates/core/src/conformance/capture.rs
```

Question to ask of any one of them: *if this branch fires a thousand times, what does
a reader see?* If the answer is "an empty result", the count is missing.


## Manually-inlined originator side effects (a mandatory sequence, hand-inlined per branch)

**When two code paths both owe the same sequence of side effects, extract one
helper that owns the whole sequence and call it from both. Never re-inline a
subset at each branch.** The omission is always silent: the operation reports
success, every existing test stays green, and the missing consumer simply never
runs.

The tell is a sequence that reads as a list — "record the telemetry, notify the
local subscribers, notify the delegates, broadcast to the network" — appearing
twice, in two orders, with two different subsets. Whichever leg is easiest to
forget (it is usually the one added most recently, or the one behind an `await`
or a `super::` import) is the one that gets dropped, and the branch that dropped
it keeps working perfectly for every other consumer.

### Repeat offender history

| Issue | The path that re-inlined a subset | The leg it dropped |
|---|---|---|
| [#3851](https://github.com/freenet/freenet-core/issues/3851) | SUBSCRIBE originator, after the task-per-tx migration | The originator's own side-effect call |
| [#4223](https://github.com/freenet/freenet-core/issues/4223) | SUBSCRIBE originator driver (`operations/subscribe/op_ctx_task.rs`, `ReplyClass::Subscribed`) | `fetch_contract_if_missing` — so a peer registered as a subscriber held no body, and ~37% of failing GETs that reached a subscriber got `NotFound` from it for months |
| [#5481](https://github.com/freenet/freenet-core/issues/5481) | `bridged_upsert_contract_state_inner`'s initial-state-install branch | `send_delegate_contract_notifications`. The same branch had already dropped `send_update_notification` once before, been fixed, and carried a comment describing that fix — which did not stop the next leg being dropped |
| #5481, found in review | BOTH branches of `contract_ops::perform_contract_put` | `record_contract_update` AND `send_delegate_contract_notifications` — the identical defect, one file over from where it was being fixed, surfaced by running this row's own audit grep against the fixing PR |

#5481 is the instructive one: a comment explaining the exact failure sat three
lines above the code that repeated it. Prose does not prevent this; structure
does.

### The rule

1. **One `finalize_*` helper owns the full sequence.** Both (all) paths call it.
   Never hand-inline the sequence at a branch, because the next migration will
   hand-inline a *subset* of it.
2. **Anchor a source-scrape pin on the API surface**, not on local variable
   names: assert the helper contains every required call, that each call has
   exactly ONE site and that site is inside the helper, and that every storing
   path delegates to it.
3. **Pin ordering invariants** where one side effect gates another (fetch must
   precede announce, so the node never advertises hosting without the body).
4. **Verify the pin by deleting a leg and watching it go red.** Inspection is not
   verification: a pin needle that no longer matches (rustfmt splitting a long
   call across lines is the common cause) passes vacuously forever. When you do
   this, commit BEFORE mutating and mark the broken lines `MUTATION_APPLIED` —
   `.claude/rules/testing.md` has the convention and why a fixed token matters
   to whoever cleans up after a dead session.
5. **Scrape every file the sequence can live in, and run the audit grep against
   your own branch before claiming the rule holds.** #5481's fixing PR asserted
   "exactly one call site", scraped one file, and left two counterexamples in a
   sibling module that the grep three lines below finds in under a second.

### Audit

```bash
# The post-store fan-out legs. Scoped to the two files that own the real
# executor's storing paths: each leg must have exactly ONE call site across
# them, and that site must be inside `finalize_state_commit`.
grep -rn "\.record_contract_update(\|\.send_update_notification(\|\.send_delegate_contract_notifications(\|\.broadcast_state_change(" \
  crates/core/src/contract/executor/runtime/executor_impl.rs \
  crates/core/src/contract/executor/runtime/contract_ops.rs
# Widening to crates/core/src/contract/ returns about a dozen hits and the
# "exactly one" claim reads as false. Three are `mock_runtime.rs`, which has
# its OWN `broadcast_state_change` on a different type and is not part of this
# invariant; the rest are needle strings inside the pin test that enforces it.
# Say which you mean before you claim the rule holds.
# Op-originator side effects: every legacy-path hit needs an equivalent
# reachable from the driver.
grep -rn "ring.subscribe(\|complete_subscription_request\|announce_contract_hosted\|fetch_contract_if_missing" crates/core/src/operations/
```


## A mirror of hosting state cleaned up only when the mirror changes

**State that mirrors another structure's membership must be reconciled against
that structure on a timer, not only cleaned up at the moment the mirror
changes.** `InterestManager` mirrors the hosting cache (`LocalInterest.hosting`,
and the neighbour records in `interested_peers` that ride on it), and
several paths write the mirror without consulting the source: the `Interests`
heartbeat handler, `upsert_peer_summary_from`, a subscribe finaliser. A cleanup
run at the instant local interest ends can be undone by a registration already
in flight, and nothing ever runs it again.

#5780: eviction cleared `LocalInterest.hosting` but left `interested_peers`.
The records kept the contract in `contract_hash_index`, so the heartbeat kept
advertising it, so neighbours kept refreshing the records. Evicting a contract
freed almost none of its memory. #5779's first fix dropped the records at the
moment interest ended (edge-triggered) and review found it raced every
unchecked writer.

### Fix shape (#5782)

- **Level-triggered reconciliation** on the existing hosting sweep
  (`InterestManager::reconcile_with_hosting`), acting only on a state that has
  held for `RECONCILE_MIN_UNUSED_AGE`.
- **Measure the wait in elapsed time, never in passes.** The sweep's
  `tokio::time::interval` uses `MissedTickBehavior::Burst` (the tokio default;
  the sweep does not set it), so after a stall two passes can run milliseconds
  apart.
- **Restart the wait on every change to the mirror**, not only when a pass
  observes the source: a re-host and re-eviction between two passes is
  invisible to the passes. A pass treats a restart as a stop signal: its
  record removal re-checks, under the record's shard guard, that the wait
  entry it started from is unchanged, so a subscribe refreshing an upstream
  record mid-pass keeps it. The one write that must NOT restart the wait is
  the pass's own stale-flag clear (`clear_local_hosting_flag`); going
  through `unregister_local_hosting` there would stop the pass dropping the
  records it just made eligible.
- **Re-check the source immediately before each destructive step**, and say in
  the doc comment that the checks are not atomic and what restores state when
  a registration lands just after a drop.
- **When a pass works through a bounded window, resume from a KEY, not an
  offset.** An offset into unordered map iteration loses coverage under churn.
- **Do not add a repair that writes the mirror from a probe that can be
  inconclusive.** `contract_state_present` (and the async variant on SQLite
  errors) answers "present" when it cannot tell; a repair keyed on it
  registers and advertises stateless phantoms (#4610 shape). #5782 removed
  such a repair rather than gate it; the residual is #5784.
- **A node's own subscription lease is not demand.** It exists to receive
  updates for a hosted copy, so it follows hosting and never justifies it.
  Demand is a local client or a downstream subscriber. When the copy is gone
  and there is no demand, do not count the lease as use and do not keep the
  copy for it: the lease is renewed only for demand, so it lapses within one
  lease period. The advertisement retraction refuses while a lease is live (a
  subscribe installs it before the body arrives, so a live lease may mean a
  host is forming), so something must retract after the lease ends. A
  lease ends several ways (expiry, an upstream unsubscribe on collapse,
  eviction), so reconcile against the advertised set itself: the sweep
  examines every advertised contract, not only those with interest records
  (up to `MAX_RECONCILE_KEYS_PER_PASS` per pass, resuming where it stopped),
  and retracts each that is unhosted, unused and lease-free past the wait.
  A contract tracked only by its records goes untracked once they are
  dropped, and a retraction refused earlier is then never retried. Do not
  retract only at the moment a flag is cleared or a lease expires: other
  paths end the same state and nothing comes back to retry.

The two paths that form a CACHE host (the GET cache path and the PUT relay
store) go through `operations::complete_host_formation` (announce, register
local hosting, interest change). The caller checks
`is_hosting_contract` before it, and the helper checks again after the
announce await and registers nothing if the contract was evicted meanwhile.
Its retraction there is usually a no-op (the eviction already removed the
advertisement entry), and every hosting retraction is best-effort: a dropped
one is healed when a co-host re-requests our hosted set on the interest
heartbeat. Neither check is atomic with eviction: a flag set just before an
eviction is cleared and its advertisement retracted by reconciliation, within
`RECONCILE_MIN_UNUSED_AGE` plus one sweep interval, since registering restarts
the wait. The window is bounded, not closed. A re-host from state already on
disk also requires the contract code on disk, because a partial reclamation
can delete the code and leave the state. A contract admitted without its code
forms no host then, and forms one on the first later GET or PUT that stores both
or finds them on disk. Gate that on `operations::host_is_formed`, not on
`is_new` alone: a one-shot gate skipped once is never tried again. (Startup
rehydration advertises and registers restored contracts without checking for
code, so the gate does not see those.) This is the "manually-inlined side
effects" row applied to hosting. The subscribe finalisers in `subscribe.rs`
announce on their own: they register demand (local interest via
`take_subscribe_interest`, a downstream subscriber) rather than cache hosting, so they are not cache host formation.

### Audit

```bash
# Production callers of the local-hosting mirror. Comment lines dropped; the
# test modules of interest.rs, node.rs and operations/, and the simulation
# harness node/testing_impl/in_memory.rs, also match, so read the file
# position of each hit. Expected: the GET/PUT eviction loops and the sweep
# (guarded unregister), complete_host_formation, reconcile_with_hosting (its
# flag-clear restore; the clear itself is `clear_local_hosting_flag(`), and
# startup rehydration in node/op_state_manager.rs, which registers from
# `contract_state_present` and so inherits the inconclusive-probe caveat above.
grep -rn "register_local_hosting(\|unregister_local_hosting(" crates/core/src --include=*.rs | grep -v ':\s*//'
# Announce call sites. Outside `complete_host_formation` itself, expect only the
# two subscribe finalisers in subscribe.rs (demand, not cache hosting); the
# remaining hits are needle strings in pin tests and doc comments. A new
# cache-hosting path must use the helper.
grep -rn "announce_contract_hosted(" crates/core/src/operations* | grep -v "fn announce_contract_hosted\|:\s*//"
```

Simulation guard: `test_evicted_contracts_keep_no_interest_records` asserts
that no peer keeps records for a contract it neither hosts nor uses, and that
reconciliation actually dropped some, so a run in which no records formed
cannot pass.


## Two broadcasts of one contract to one peer, back to back

**Every receiver rate-limits UPDATE traffic per (sender, contract) pair.** Since
0.2.133 that is one broadcast per 20 ms. A drop there is repaired by a
`ResyncRequest`, and that repair is capped per contract on both sides (#5843).
Older peers allow one UPDATE of any kind per 100 ms and never repair a drop. So a
sender that puts two broadcasts of one contract on the wire to one peer within
that window loses the second at that peer until anti-entropy. That takes 5 to 75
minutes, and nothing reports an error.

#5842 is the instance. A host relayed a received update and committed its own
client update a few milliseconds later. Harvest's seller tab does this on every
floor change. The production broadcast queue even ran two sends for one pair
concurrently. Every relayer of the second update hit the same limit, because
each of them had just relayed the first.

**The rule:** the sender spaces broadcasts per (contract, peer). This is
`node/network_bridge/broadcast_spacing.rs`, 150 ms, measured from the end of
the previous send. A held send keeps its queue entry, so newer state replaces
it, and a timer sends it, never "the next enqueue". Both fan-out paths (the
production queue and the simulation's inline copy) must apply it, and
`both_fan_out_paths_apply_the_spacing` pins that.

**The sibling trap, same incident: a summary recorded for a peer must describe
the bytes that peer was sent.** A queued full-state leg sent the queued state
S1, but sent and cached the summary of whatever was stored when the leg ran
(S2). The sender then believed the peer held S2, and S2's own fan-out skipped
it as converged. Full-state legs now take state and summary from ONE
contract-handler turn (`GetStateAndSummaryQuery`), or send the queued state with
the cached summary of exactly that state (`cached_summary_for_state`). Two
separate reads can straddle a commit.

Audit question when touching the fan-out: *can this path send twice to one
peer for one contract inside the receiver's budget, and does every summary it
records come from the same read as the bytes it sent?*

## A new transport whose bytes bypass the socket-layer counters

Wire bytes are metered at two different layers. Sent bytes are counted at the
socket (`record_packet_sent`, every transport). Received bytes are counted only
after legacy symmetric decryption (`record_packet_received`). A transport that
decrypts elsewhere (QUIC, inside quinn) is counted on send and missing on
receive, so upload and download diverge with no error. #6301: once the QUIC
data ramp reached 100%, the fleet upload/download ratio read 2.41.

Fix shape: `recycle::PathReport::report` feeds the connection's authenticated
stream-read byte count (`ConnRanges::read_bytes`) into
`TransportMetrics::record_quic_received` (skipping per-peer attribution once
`quinn::Connection::close_reason()` is set, and on drop). Do NOT use quinn's `udp_rx`: it is
incremented before decryption, so a datagram with a live connection ID and bad
ciphertext inflates it (#3999). The cost is a unit difference: payload only, not
the whole datagram the sent side counts (about 4% on a bulk transfer, more for
ack-only traffic). Never call `record_packet_received` for QUIC (double count).
Teardown cleanup is RAII-guarded via `TransportMetrics::track_peer`
(`PeerStatsGuard`) on UDP handshakes/`RemoteConnection`, QUIC
dials/accepts/`QuicConnection`, and `ConnectionEntry`: dropping the last guard
for a peer removes its `per_peer_stats` slot and fences it against late
in-flight updates (such as quinn's async `CONNECTION_CLOSE`) until a new session
starts.
Audit question when adding a transport: *for each direction, where is it
metered, and is it the same layer?* Pinned by
`received_wire_bytes_count_only_authenticated_reads` (real path lifecycle, forged
datagrams) and `a_path_report_counts_stream_reads_per_peer_on_ticks_and_cumulative_on_drop`.
