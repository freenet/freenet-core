# Freenet Core – Agent Guide

@~/.claude/freenet-local.md

## Contribution Scope (read before opening a PR)

[CONTRIBUTING.md](CONTRIBUTING.md) is the authoritative policy. In short:

- **Bug fixes** and **non-overreaching performance improvements** (no behavior
  change) — accepted without prior discussion.
- **Feature changes, new features, behavior changes, API reshaping** — require
  an issue approved by a maintainer *before* writing code. Feature PRs without
  an approved issue are auto-closed.
- **One logical change per PR.** Don't smuggle a feature into a bug fix or let a
  focused change accrete unrelated cleanup — that's scope creep and grounds for
  closing the PR.

When unsure which bucket a change is in, open an issue first.

## Behavioral Rules

### BEFORE modifying any file

```
1. Is this in crates/core/?
   → Check .claude/rules/testing.md for DST requirements
   → Verify: TimeSource for time, GlobalRng for randomness
   → Check .claude/rules/bug-prevention-patterns.md — patterns that have
     already caused repeat production bugs in this crate

2. Which module are you modifying?
   → ring/router/     → Check .claude/rules/ring.md
   → operations/      → Check .claude/rules/operations.md
   → transport/       → Check .claude/rules/transport.md
   → contract/wasm_runtime/ → Check .claude/rules/contracts.md
   → anything under server/ → Check .claude/rules/browser-assets.md
     (the injected JS, plus the HTML/CSP wrappers that decide what it may do)
   → bin/, build.rs, any Cargo.toml, apps/freenet-ping/, *.service, package.nix
                      → Check .claude/rules/deployment.md

3. Is this Rust code?
   → Check .claude/rules/code-style.md
```

### BEFORE committing

```
1. Run: cargo fmt && cargo clippy -- -D warnings
2. Run the tests for what you changed, not the whole suite, such as:
   cargo test -p freenet --lib <module or test name>
   (.claude/rules/git-workflow.md has the commands for other targets, and the
   checks to run once per branch before review)
3. Check: Does commit message follow conventional commits?
4. Check .claude/rules/git-workflow.md for PR requirements
```

On a machine with more cores than roughly `RAM_GB / 3.5`, run step 1 with
`CARGO_BUILD_JOBS` capped or it can exhaust memory. See "Build Resources" in
[CONTRIBUTING.md](CONTRIBUTING.md).

### AFTER opening a PR — and before you stop

**Do not open a PR you are not going to drive to a terminal state.** A terminal
state is merged, or closed with a reason. "Opened, CI green, walked away" is not
an outcome — it is a liability handed to whoever comes next.

```
1. Watch CI to completion. Fix what it reports; don't leave it red and leave.
2. Get the review the change's risk tier requires (CONTRIBUTING.md, and the
   `pr-review` skill it links). Required approving reviews is 0 on this repo —
   nothing external will stop a PR from sitting unreviewed forever, so the
   author has to ask for the review.
3. Merge it (the merge queue rebases, and retests unless the PR already passed on the identical tree), or close it and say why.
4. If you genuinely cannot finish, say so IN A PR COMMENT before you stop:
   what is done, what remains, what you would do next. An abandoned PR with a
   hand-off note is recoverable. A silent one is archaeology.
```

Why this is a rule and not a preference: measured 2026-08-24, the repo had **59
open PRs**. Twenty were green, mergeable, and unreviewed — the oldest green and
untouched since 2026-07-28, and a team member's PR had gone five weeks without a
reply. None were blocked on CI. They were blocked on nobody owning the last step.

The compounding cost is the real damage. Nine of those PRs had gone from mergeable
to CONFLICTING, and they conflicted with *each other*, not just with main —
`ring.rs` was contested by five open PRs at once. Every day a PR waits raises the
cost of landing it, which lowers the odds it ever lands. That is a doom loop, not
a static pile, and the only cheap moment to break it is before you walk away.

The same applies to work that never reaches a PR: **an unpushed branch is invisible
and unrecoverable by anyone but you.** Push before you stop, even mid-change. The
2026-08-24 sweep found uncommitted work and orphan commits sitting in agent
worktrees that no live session owned any more.

### WHEN fixing a bug (fix: PRs)

```
EVERY bug fix MUST include a regression test.

1. Write a test that reproduces the bug FIRST
2. Verify it FAILS without the fix
3. Apply the fix
4. Verify the test PASSES

CI enforces this: fix: PRs without new test functions are rejected.

Also: don't just test the happy path. Test edge cases and boundary
conditions. See .claude/rules/testing.md for specifics.
```

### WHEN a test fails

```
DO NOT delete or comment out the test.

Is the test broken/flaky?
  → Add #[ignore] with a comment explaining why
  → Create GitHub issue immediately
  → Reference the issue in the comment: // Ignored: [reason] #[issue]

Is the test superseded by new semantics?
  → Add #[ignore] with a comment explaining the semantic change
  → Reference the PR that changed the behavior
  → Keep the test as historical documentation
```

### WHEN writing a source-scrape pin test

```
A test that include_str!s its own source and asserts a symbol appears
inside a function MUST bound the region to that function.

A bare split_once(anchor) does NOT fail when the anchor moves — it
matches a later occurrence, typically the pin's own assertion string,
and the assertion then passes vacuously.

Use the fn_body() helper pattern (commands::auto_update tests), and
mutation-test the pin when you write it: apply the exact regression it
names and confirm it FAILS.

See .claude/rules/bug-prevention-patterns.md — this has shipped twice.
```

### WHEN writing cleanup/GC logic

```
Cleanup exemptions MUST be bounded, by time or by a lifecycle event
such as connection close.

Any condition that exempts an entry from garbage collection
(is_transient, has_pending, etc.) MUST end by one of:
  1. A TTL, or an absolute age threshold that overrides it, OR
  2. A lifecycle event that always happens and that the entry cannot
     trigger or postpone itself, such as the owning connection closing.
     Check that every way the owner can end (clean close, error,
     dropped task) triggers it.

A condition the entry can renew for itself (re-sending a request,
refreshing a lease) does not bound it.

A client WebSocket connection is closed once its client has left pings
unanswered for WEBSOCKET_CLIENT_IDLE_DEADLINE (#5922). A client that keeps
answering, and a peer connection, can still be held open indefinitely. An
entry bounded only by connection close inherits that; say so where the entry
is defined.

WHY: Unbounded exemptions create permanent GC blind spots.
This is a recurring meta-pattern where a fix introduces cleanup with
exemptions, then a follow-up discovers the exemptions themselves are
buggy (permanently refreshable, missing TTL enforcement).
Exemptions in GC deserve the same scrutiny as the original bug.
```

### WHEN triaging or ranking an issue

```
Does Freenet fail to install, update, or run as a service on a stock
Linux, macOS or Windows setup?
  → YES: label it A-installer and P-high. To rank it lower, say why in a
    comment on the issue.

None of these is a reason to rank it lower:
  ✗ "It only prints a warning." If the node then runs without a service
    or stops auto-updating, that is a failure.
  ✗ "Few people run that." A maintained distribution with its default
    init system and security policy is stock: Alpine, Void and Devuan
    count, and so does Fedora with SELinux enforcing.
  ✗ "It was filed as a question." Rank what happens to the node, not how
    the report is worded.

Not covered: end-of-life OS versions, failures that only affect CI or the
gateways the project runs, and a service or auto-update that the user
chose to turn off.

P-high sets the rank only. A new feature still needs an approved issue.
```

WHY: without a service, a node exits when it detects a new release and nothing
restarts it. A node that keeps running an old version eventually falls below
the network's minimum compatible version and cannot connect. The warnings are
easy to miss. #5125 (no service without systemd) was labeled a question because
of its wording, and ranked low because the installer fell back to a warning and
few people were thought to be affected. It sat for four months.

### WHEN you discover outdated or missing documentation

```
1. Is information in AGENTS.md, .claude/rules/, or CLAUDE.md incorrect?
   → Fix it immediately in the same commit or PR

2. Did you learn something important that would help future work?
   → Add it to the appropriate file:
     - Project-wide patterns → AGENTS.md
     - Code conventions → .claude/rules/code-style.md
     - Testing patterns → .claude/rules/testing.md
     - Git/PR workflow → .claude/rules/git-workflow.md
     - Crate-specific → crates/*/CLAUDE.md

3. Is a file reference (line number, path) stale?
   → Update or remove it
```

## Quick Reference

### Commands

```bash
cargo build                    # Build
cargo build -p fdev && cargo test -p freenet  # Test all (some tests run the fdev binary)
cargo fmt && cargo clippy -- -D warnings  # Lint (must match CI)
CARGO_BUILD_JOBS=4 cargo clippy --all-targets  # Cap jobs on a high-core box
```

Module and rule-file pointers are in "BEFORE modifying any file" above. Most
`.claude/rules/*.md` are path-scoped and load automatically for the files they
cover; `git-workflow.md` is deliberately unscoped because it is cross-cutting.
Architecture design docs live under `docs/architecture/` — start at its
`README.md`, then `<topic>/README.md`.

## Release Workflow & RELEASE_PAT

The release pipeline (`.github/workflows/release.yml` →
`.github/workflows/cross-compile.yml` → downstream `gateway-update.yml` /
`release-announce.yml` / `docker-publish.yml` / `release-sync.yml`) relies on a
`RELEASE_PAT` repo secret to fire all the workflow events that keep releases
zero-touch. GitHub's `GITHUB_TOKEN` deliberately suppresses events it triggers from starting a new
workflow run (anti-recursion safeguard). Two distinct failure modes hit the
v0.2.57 release, and they have DIFFERENT remedies:

1. **The release branch gets 0 check-runs.** No `push` event fires for
   `release/vX.Y.Z`, so `ci.yml` never runs its full-suite release gate, and
   `release.yml`'s `wait_for_ci` job (whose `release_sha` output
   `verify_publishable` and `create_release` depend on) fails after its
   no-run timeout. `ci.yml` has no `workflow_dispatch`, so it cannot be
   started by hand. (In the v0.2.57 incident this was the bump PR; release.yml
   no longer opens one.) The merge-back PR from `release-sync.yml` has the
   same dependency.
2. **`release.published` does not fire downstream workflows.** Those DO expose
   `workflow_dispatch`, so they can be triggered per step by hand.

### Configuring the secret

`RELEASE_PAT` must be a fine-grained (or classic) personal access
token with at minimum:

- **`repo`** (Contents: read/write, Pull requests: read/write,
  Metadata: read) for `gh pr create` (the merge-back PR),
  `gh release edit`, and push of `release/v*` and `release-sync/v*` branches.
- **`workflow`** required for any token that lands on
  `.github/workflows/`-adjacent code paths.

Add it under
**Settings → Secrets and variables → Actions → Repository secrets**
as `RELEASE_PAT`. `release.yml`, `cross-compile.yml` and `release-sync.yml`
coalesce on it. The coalesce appears in two forms:

```yaml
# for actions/checkout (controls what `git push` uses later):
- uses: actions/checkout@v6
  with:
    token: ${{ secrets.RELEASE_PAT || secrets.GITHUB_TOKEN }}

# for `gh` CLI steps:
env:
  GH_TOKEN: ${{ secrets.RELEASE_PAT || secrets.GITHUB_TOKEN }}
```

When the secret is missing, the release-branch CI, the tag-push →
cross-compile trigger, and the release-published cascade (including the
merge-back) won't auto-fire, so a live release would stall half-done. A
live `release.yml` run therefore refuses in `validate`, before anything is
created; a dry run only warns.

`.github/workflows/check-token-coalesce.yml` runs on every PR that
touches a workflow file — it is path-filtered to
`.github/workflows/**.yml` and `**.yaml`, which is safe here because it
is not a required check (a path-filtered *required* check is #5451) —
and fails if any new event-emitting step regresses to bare
`GITHUB_TOKEN` / `github.token` — see issue #4118 for the regression
class this guard prevents.

### Maintenance

The PAT belongs to a maintainer's account (currently @sanity). Rotate
it on the GitHub PAT expiry schedule, and update the `RELEASE_PAT`
secret in the freenet-core repo when you do. If `release.yml` reports
"RELEASE_PAT not set" unexpectedly, the secret has expired and the
same rotation procedure applies.

### Cutting a release

Cut releases only via the `freenet:release` skill. Its mandatory
preconditions come first: the auto-update canaries, a 30-minute real-NAT
soak of the exact SHA, and a telemetry baseline. Do not dispatch
`release.yml` directly. A live dispatch must name that soaked commit as the
`ship_sha` input: the release is that commit plus a version bump (pushed as
`release/vX.Y.Z`, full CI on the push, then tagged), never `main`'s tip, so
`main` does not need to be frozen during a cut. `main` gets the version bump
afterwards from `release-sync.yml`'s `build: sync main to X after release`
PR, when the release is published. A blocked cut (tag and draft deleted) is
re-cut by dispatching again with the same version and the corrected
`ship_sha`. A `dry_run=true` dispatch pushes nothing from any ref carrying
this flow; never point `--ref` at a ref from before #5939, where a "dry run"
still pushes, opens and auto-merges a version-bump PR (#5936).
[`docs/RELEASING.md`](docs/RELEASING.md) describes how the pipeline works
once triggered. The `RELEASE_PAT` section above is the prerequisite for the
cascade to fire automatically.

## Release artifact signing (`FREENET_RELEASE_SIGNING_KEY`, `FREENET_RELEASE_PQ_SIGNING_SEED`)

`cross-compile.yml` publishes three signatures over the release `SHA256SUMS.txt`:

- `SHA256SUMS.txt.sigset` (#6564): a signature set that must verify under ONE
  key set baked into the binary for BOTH Ed25519 and ML-DSA-87
  (`crates/core/src/bin/commands/update/release_keys.rs`, `REQUIRED`). The
  auto-updater, the staging cache and the setup wizard read ONLY this
  (`REQUIRE_RELEASE_SIGNATURE = true`), and so do `scripts/install.sh`,
  `scripts/gateway-auto-update.sh` and the Docker builds, through
  `freenet verify-release` of a pinned release (`docs/RELEASING.md`, "The pinned
  release verifier"). The **release** key set
  (`release-keys/release-keyset.bin`) is the Ed25519 key of
  `FREENET_RELEASE_SIGNING_KEY` plus an ML-DSA-87 key derived from
  `FREENET_RELEASE_PQ_SIGNING_SEED`. The **recovery** key set
  (`recovery-keyset.bin`) comes from a separate offline seed Ian holds and is
  used only if the release key material is lost (`docs/RELEASING.md`,
  "Recovery signing" and "Rotation after a loss").
- `SHA256SUMS.txt.sshsig`: the same Ed25519 key's OpenSSH SSHSIG signature
  (namespace `freenet-release`, `scripts/release-sshsig-sign.sh`), for copies of
  `install.sh` from 1.0.3 and older on systems without OpenSSL >= 3.0.
- `SHA256SUMS.txt.sig`: the raw Ed25519 signature, for nodes older than #6564,
  `scripts/install.ps1`, copies of `install.sh` and `gateway-auto-update.sh` from
  1.0.3 and older, and `.github/workflows/install-e2e.yml`. Keep it published
  and correct: rolling back to a pre-#6564 release means Ed25519-only checks.

**Main refuses every release until the key ceremony is done.** While
`release-keys/PLACEHOLDER-KEYS-DO-NOT-RELEASE` exists or a committed key set is
a public placeholder, `scripts/check-release-keys.sh` fails `release.yml` and
`attach-to-release`. The ceremony is in `docs/RELEASING.md`.

Rules that are easy to break:

- **The Ed25519 release key signs only release manifests, or the
  non-installable fixture manifest.** Its framed `.sigset` message is also a
  valid manifest to old nodes (`Checksums::parse` is lenient).
- **Every future signature set must fit the 0.1.0 decoder** the fleet runs: no
  reserved id `0x0000`, at most 16 entries, unknown entries at most 64 KiB.
- **`freenet verify-release <dir> --expect <release|recovery>` is a stable
  interface**: later releases run it on older binaries, and the install and
  gateway scripts look for its `OK: SHA256SUMS.txt.sigset in ` line.

Rotating the Ed25519 key means updating the secret AND every copy of the public
key: the baked-in `FREENET_RELEASE_PUBKEY`, the Ed25519 entry of
`release-keyset.bin` (re-derive it, then re-sign `release-keys/fixture/release`
through the `verify-signing-key` job), `docker/freenet-node/release-signing-key.der` (read by `cross-compile.yml`, `install-e2e.yml` and `scripts/release-sshsig-verify.sh`),
`$releasePubkeyHex` in `scripts/install.ps1`, and `EXPECTED_PUBKEY_HEX` in
`.github/workflows/cross-compile.yml` (plus syncing the mirrored copies of
`install.sh` and `install.ps1` in `freenet/web` under `hugo-site/static/`;
`.github/workflows/website-installers.yml` fails daily, and posts to the dev
room, when freenet.org serves `install.sh`, `install.ps1` or `uninstall.sh`
more than a day behind the latest release; sync from the release tag, not from main).
Rotating the PQ seed means a new `release-keyset.bin` and a re-signed release
fixture. A key set baked into a binary cannot be changed for nodes already
running it: a release signed only with new key material is refused by every
node that does not trust it, so rotate in a release still signed with the old
keys. Before the first release signed only with new keys, also move the pinned
release verifier of the install script, gateway script and Docker builds
(`docs/RELEASING.md`, "Rotation after a loss"). A mismatch makes clients, image
builds, installers, or gateway updates refuse the release; tests in `update.rs`,
`release_keys.rs` and `scripts/test-install-sh.sh` fail if the in-repo copies drift. To verify the secrets match the baked-in keys
without cutting a release, run `cross-compile.yml` via `workflow_dispatch` and
check the `verify-signing-key` job. The full prerequisites table is in
`docs/RELEASING.md`.

### The gateway list (`FREENET_GATEWAY_LIST_SIGNING_SEED`)

Nodes ignore `freenet.org/keys/gateways.toml` unless `gateways.toml.sigset`
beside it is a valid signature over its exact bytes, by a key used for nothing
else (#6565). So every edit of the list in `freenet/web` must be signed again with
`sign-gateway-list.yml`, and `release.yml` refuses a release while the published
list is not validly signed. Steps: `docs/RELEASING.md`, "Signing the gateway
list".

### Reserved offline revocation key (`FREENET_REVOCATION_PUBKEY`)

A second ed25519 public key, `FREENET_REVOCATION_PUBKEY`, is baked into the
binary alongside `FREENET_RELEASE_PUBKEY` but serves a different purpose: it is
the OFFLINE backup / key-revocation key. Its private half is kept strictly
offline (never in CI or GitHub secrets, unlike `FREENET_RELEASE_SIGNING_KEY`),
so it can authorize a key-revocation message even if the online release-signing
key is compromised. It is RESERVED — the mechanism to fetch and verify a
revocation message signed by it is deferred to the future signed-policy-over-
Freenet delivery layer (auto-update epic #4073). It must nevertheless be shipped
now: a revocation can only be honored by peers whose binary already carries the
key, so it cannot be retrofitted into already-released builds. The value is
pinned by the `revocation_pubkey_matches_published_hex` test in `update.rs`.
It is declared as a `#[used] static` (NOT a `const`) on purpose: a `const`
with no runtime reader is inlined to nothing and would be absent from the
shipped binary, defeating the bake-in. Do not "simplify" it to a `const`
until a runtime path actually reads it.

## Delegate secrets-at-rest

Operator-facing documentation (encryption model, migration matrix,
`freenet secrets` CLI) lives in [`docs/secrets-at-rest.md`](docs/secrets-at-rest.md).

## Two independent telemetry pipelines

`telemetry-enabled` / `telemetry-endpoint` feed the project's central dashboard
(`tracing/telemetry.rs`). Central telemetry is **opt-in** (default `false`) and
sends over HTTPS to `https://telemetry.freenet.org` when enabled. `otel-telemetry-enabled`
/ `otel-endpoint` are a **separate, unrelated** OpenTelemetry SDK metrics pipeline
(`tracing/otel.rs`): no shared config, no shared endpoint, no fallback in either
direction, and `otel-endpoint` must never default to the dashboard collector.

Rules when touching `tracing/otel.rs`:

- Observable instruments must read **cumulative, never-reset** values.
  `TransportSnapshot` fields are period accumulators that `take_snapshot`
  zeroes for the legacy telemetry worker, so observing one as a counter yields
  a non-monotonic series whenever `telemetry-enabled` is also on.
- Never export a `PeerId`, socket address, or any attribute identifying the
  remote end of a connection. `PeerId` renders as `{pub_key}@{addr}`, which
  leaks our address and re-identifies the node whenever it changes. This node's
  identity is two resource attributes (`freenet.node.*`, one per export batch),
  not a per-datapoint attribute. "Peer" means the *other* end of a connection.
- Histograms get their base-2 exponential aggregation from one `with_view` in
  `build_provider_blocking`. Do not add explicit bucket boundaries per
  instrument.
- Export outcomes must be logged by `OtlpHttpClient::send_bytes`. The SDK will
  not do it: `opentelemetry-otlp` logs network errors and non-2xx at DEBUG on
  the stated grounds that `PeriodicReader` re-logs them at error level, which
  is true for the batch log/span processors and false for metrics. Deleting
  that logging makes a dead collector produce no output at all.
- The `freenet.node.*` resource attributes are always emitted and must never
  be made deferrable to `OTEL_RESOURCE_ATTRIBUTES`. They are what the
  collector checks the bearer-token signature against; an override would
  export an identity that does not match the signing key.
- **Nothing is exported anywhere unless an operator asked.** Freenet is a
  privacy-focused network, so `otel-telemetry-enabled` defaults false,
  `otel-auth-mode` defaults `disabled`, and no endpoint is baked in — with
  nothing configured the SDK default is loopback. Never add a default that
  points off-machine, and never make the exporter on-by-default.
- **The node's bearer token signs the request BODY** (as a hash, not
  transmitted). Sign only the prefix and the token stops binding the payload,
  so a captured token can be attached to invented metrics — the spoofing the
  scheme exists to prevent. `REPLAY_WINDOW` is a wire contract with the
  collector; changing it means changing `docs/otel-metrics.md` too.
- **No credential leaves in cleartext.** `send_bytes` must refuse when the
  endpoint is plaintext `http` to a non-loopback host — for our token AND for
  every header the operator declared via `OTEL_EXPORTER_OTLP_HEADERS`, not just
  `Authorization`. Redirects and ambient proxies stay disabled on the client:
  reqwest replays a redirect with the original headers and honours `HTTP_PROXY`
  with no loopback exemption, so either would carry a credential past a check
  that only ever sees the endpoint we aimed at. Error bodies are redacted by
  credential VALUE before logging, and endpoints by userinfo.
- The exporter always installs its own `HttpClient`, so `opentelemetry-otlp`
  needs none of its `reqwest-*`/TLS features — enabling one pulls a second
  reqwest major, a second TLS stack, and a C/asm aws-lc build into every
  release target.

Everything else — the bearer-token format and its collector-side obligations,
endpoint precedence, the `OTEL_*` variables honored, and per-instrument notes
— is in
[`docs/design/otel-metrics-exporter.md`](docs/design/otel-metrics-exporter.md),
and operator-facing configuration is in
[`docs/otel-metrics.md`](docs/otel-metrics.md).

## External Resources

- API docs: https://docs.rs/freenet
- Manual: https://freenet.org/resources/manual/
