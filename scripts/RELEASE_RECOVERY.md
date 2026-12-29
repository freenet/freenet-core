# Freenet Release Recovery Guide

When a release fails mid-process (a `release.yml` run; the legacy
`scripts/release.sh` driver now refuses live cuts), use this guide to complete it.

## Read this before running anything

**Publication is gated, and the gate is not optional.** The order is:

```
release commit B (ship_sha + version bump) pushed as release/vX.Y.Z
  -> ci.yml full suite passes on B   (release.yml's wait_for_ci)
  -> tag vX.Y.Z pushed on B     (this is what triggers cross-compile.yml)
  -> DRAFT GitHub release created
  -> cross-compile.yml:  build -> attach binaries
                         -> Gate A: auto-update pre-flight   BLOCKING
                         -> cargo publish (crates.io)        IRREVERSIBLE
                         -> gh release edit --draft=false --latest=<newest?>
  -> release-sync.yml:   PR "build: sync main to X.Y.Z after release"
```

`main` is not touched until that last step, which fires only on publish.

Two consequences for anyone recovering by hand. Both are about ORDER, not about
never touching these commands — **Step 4 is the sanctioned way to do both by
hand, and it exists because sometimes you have to.** What is never allowed is
doing either one *ahead of the gate*.

- **Never create the GitHub release without `--draft`, and do not un-draft it
  yourself until Gate A has passed** (Step 4 shows how to confirm that, and is
  the one place that un-drafts by hand). Gate A only sees a draft; a release
  created published skips the gate entirely, which is the failure mode issue
  #5288 was filed for. The workflow's own comment says the same thing: "Do NOT
  un-draft it by hand" — meaning to bypass a gate that has not passed. Gate A
  exists because auto-update was dead fleet-wide for two releases (v0.2.120,
  v0.2.121) and every other signal stayed green. A broken updater cannot ship
  its own fix.

- **Never `cargo publish` by hand before Gate A has passed** — after it has, and
  only when the workflow cannot do it, Step 4 is the procedure. The crates.io
  upload is the only step in a release that can never be undone. It used to run
  first, which is why v0.2.124 is permanently a draft with its crates already
  published: the gate blocked it, and the version number was already spent. It
  now runs inside `attach-to-release`, after the gate. Leave it there unless
  the workflow itself is broken.

**Which is why a blocked release is usually cheap now.** If Gate A fails, no
crates were uploaded — so the tag and draft can be deleted and the same version
re-cut on a corrected commit.

**Confirm that before deleting anything.** If the crates for that version *are*
already on crates.io the version is spent, and then the tag and draft must be
LEFT IN PLACE (see `docs/RELEASING.md`, "If Gate A fails") while you cut the
next patch instead. The check is cheap and the two cases have opposite answers:

```bash
# 200 = published (version spent: leave the tag and draft, cut the next patch)
# 404 = not published (re-cuttable: delete and re-cut the same version)
# The -A is required -- crates.io answers 403 without a descriptive User-Agent,
# and a body-parsing form reads that 403 as "not published" for every version.
curl -sS -o /dev/null -w '%{http_code}\n' -A 'freenet-release-driver' \
  --max-time 30 --retry 3 --retry-all-errors \
  https://crates.io/api/v1/crates/freenet/X.Y.Z
```

Only on a **404**, delete and re-cut:

```bash
gh release delete vX.Y.Z --repo freenet/freenet-core --yes   # it is still a draft
git push --delete origin vX.Y.Z
git tag -d vX.Y.Z
```

### Re-cutting the same version

`release.yml` does this natively. A blocked cut never reached `main` (the
merge-back in `release-sync.yml` fires only when a release is published), so
after deleting the tag and the draft as above:

1. Land the fix on `main` through a normal PR.
2. Soak the fixed commit (the `freenet:release` skill's gates apply as for any
   cut).
3. Dispatch `release.yml` with the SAME `version` and the fixed commit as
   `ship_sha`. The pre-flight accepts it (no tag, not on crates.io, above the
   latest published release), `update_versions` replaces
   `release/vX.Y.Z` with the new release commit, and the full suite runs on it
   as for any cut.

Delete the old draft before step 3. If it is still there, the run refuses at
`create_release`'s tag step with "Stale release vX.Y.Z", before the tag is
pushed, so cross-compile.yml has not started; but by then the release
branch's whole CI wait has been spent. Delete the draft (after the crates.io
check above) and re-run that job.

A release cut with the older PR flow (a `build: release X.Y.Z` PR merged into
`main`) left `main` at X.Y.Z, so a ship commit after it says X.Y.Z too and the
pre-flight refuses that version ("The ship commit is already at X.Y.Z"). Cut
the next patch in that case.

## Quick Reference

```bash
# Check current state
git ls-remote origin 'refs/heads/release/v*' | tail -5     # release commits
gh run list --workflow ci.yml --branch release/vX.Y.Z --limit 3
gh pr list --search "build: sync main to" --state all --limit 5   # merge-back
git tag -l "v*" | tail -5
gh release list --limit 5
gh release view vX.Y.Z --json isDraft,assets --jq '{isDraft, assets: [.assets[].name]}'

# Is THIS version on crates.io? `cargo search` only ever reports a crate's
# newest version, and reads the search index, which lags the registry — so it
# can answer 'no' about a version that is published. Ask for the version.
# 200 = published, 404 = not published. ANY other code is UNKNOWN, not "no" --
# notably 403, which is what crates.io returns when the request carries no
# descriptive User-Agent. Do not drop the -A: without it this returns 403 for
# every version, and a body-parsing form reads that as "not published" while
# curl exits 0 and prints nothing.
curl -sS -o /dev/null -w '%{http_code}\n' -A 'freenet-release-driver' \
  --max-time 30 --retry 3 --retry-all-errors \
  https://crates.io/api/v1/crates/freenet/0.1.X

# Did the gate run, and what did it say?
gh run list --workflow=cross-compile.yml --branch vX.Y.Z --limit 3

# Resume from where you left off
# See detailed steps below based on where the failure occurred
```

## Release Steps & Recovery

### Step 1: Release branch pushed, CI not passed

**Symptoms:**
- `release/vX.Y.Z` exists; `wait_for_ci` failed or timed out
- No tag

**Recovery:**

Nothing has been tagged and `main` is untouched, so this is cheap.

1. Read `wait_for_ci`'s annotation (docs/RELEASING.md, "`wait_for_ci`
   failed", lists the cases).
2. A real test failure means the ship commit is not releasable. Fix it on
   `main` through a normal PR, soak the new commit, and dispatch again with
   the new `ship_sha` (same version is fine; the branch is replaced).
3. A red job that is not the commit's fault (a runner outage, a flake you
   have diagnosed and filed): `wait_for_ci` has already failed, because it
   stops at the first non-success conclusion. Re-run the failed jobs of the
   ci.yml run on `release/vX.Y.Z`, wait for that run to conclude success,
   then re-run `wait_for_ci`, which reads the newest run on B and its jobs
   again:
   ```bash
   gh run list --repo freenet/freenet-core --workflow ci.yml --branch release/vX.Y.Z --limit 1
   gh run rerun --failed <CI_RUN_ID> --repo freenet/freenet-core
   gh run watch <CI_RUN_ID> --repo freenet/freenet-core
   gh run rerun --failed <RELEASE_RUN_ID> --repo freenet/freenet-core
   ```
   Flaky tests are broken tests: do not use this to wave a real failure
   through.
4. Do not push anything else to `release/vX.Y.Z` by hand. `wait_for_ci`
   refuses a branch tip that is not exactly ship_sha plus version files.

A same-version re-cut on the SAME `ship_sha` (say, after an infrastructure
failure past the tag) makes a release commit with the same tree as the old
branch tip. `update_versions` deletes the old `release/vX.Y.Z` and pushes it
fresh, so the push is a new branch diffed against `ship_sha` and ci.yml's
`paths-ignore` filter always sees a changed Cargo manifest. Do not replace
the branch by force-pushing it by hand: a force-push with an identical tree
changes no file, and whether GitHub then runs ci.yml at all is not something
this flow relies on. If no CI run appears, `wait_for_ci` fails after 15
minutes saying so; delete the branch and re-dispatch.

### Cleaning up release branches

`release/vX.Y.Z` branches are not deleted automatically: the branch is the
only ref besides the tag that points at the release commit, and it is
harmless once the release is published. One case needs action:

- **An abandoned cut** (you decided to cut the next version instead): its
  branch and its tag, if they exist, block every later live dispatch (the
  pre-flight's "Another release is unfinished"). Its draft does not block a
  dispatch for another version, but delete it too, so a later re-cut of that
  version does not meet it. Delete them:
  ```bash
  gh release delete vX.Y.Z --repo freenet/freenet-core --yes   # only if a draft exists
  git push --delete origin vX.Y.Z                              # only if the tag exists
  git push --delete origin release/vX.Y.Z
  ```
  Check crates.io first (top of this file): a version already on crates.io
  is spent, and its tag and draft stay.
- **Old published releases**: optional housekeeping. Delete
  `release/vX.Y.Z` for any published X.Y.Z if the branch list gets long;
  the tag keeps the commit.

A legacy `build: release X.Y.Z` PR (from `scripts/release.sh`) left open
blocks every later live `release.yml` dispatch; merge or close it first.

### Step 2: CI Passed but Tag Not Created

**Symptoms:**
- `wait_for_ci` succeeded
- No git tag exists for version

**Recovery:**

Tag the **release commit**, not `main`. It is the tip of `release/vX.Y.Z` that
`wait_for_ci` passed; `main` never contains it. Tagging `main` by hand
reintroduces #5233, the bug the pipeline now prevents.

```bash
cd ~/code/freenet/freenet-core/main
git fetch origin release/vX.Y.Z

# wait_for_ci's log prints "ci.yml passed on <sha> with every required job".
RELEASE_SHA=<that sha>
git ls-remote origin refs/heads/release/vX.Y.Z   # must still be this sha

# Confirm it really is the bump commit before tagging it.
git show "$RELEASE_SHA:crates/core/Cargo.toml" | grep '^version'

git tag -a v0.1.X "$RELEASE_SHA" -m "Release v0.1.X"
git push origin v0.1.X
```

### Step 3: Tag Created but GitHub Release Missing

**Symptoms:**
- Git tag exists
- No GitHub release

**Recovery:**

`--draft` is REQUIRED. The pre-flight canary (Gate A) inspects the draft and
un-drafts it itself, after publishing to crates.io. A release created without
`--draft` is published the moment it exists: the gate never sees it, the
crates.io publish that lives behind the gate never runs, and the downstream
`release.published` cascade fires against a release with no binaries attached.

```bash
gh release create v0.1.X \
  --repo freenet/freenet-core \
  --title "v0.1.X" \
  --draft \
  --notes "$(gh api repos/freenet/freenet-core/releases/generate-notes \
    -f tag_name=v0.1.X -f target_commitish="$RELEASE_SHA" --jq .body)"
```

Then let the workflow finish the job. If it did not start (a lapsed
`RELEASE_PAT` suppresses the tag event — see AGENTS.md), start it by hand
against the tag; `attach-to-release` requires a `refs/tags/v*` ref, so the
`--ref` must be the tag, not a branch:

**Check nothing is already running for this tag first.** `cross-compile.yml`
never cancels a tag run (it used to, which could land a cancellation between
the two crate publishes, or between the publish and the un-draft), so a second
dispatch now QUEUES behind the in-flight one and repeats its work once it
finishes. That is safe but spends an hour of runners. On a draft, the second run
replaces the first run's assets. On a published release, it replaces nothing and
leaves the latest marker where it is. Do not dispatch it for a published v1.0.0
or older: a tag runs its own copy of the workflow, and theirs overwrites the
published assets.

**A published release is missing assets.** A second run adds a missing file only
if its sha256 matches the line for it in the published `SHA256SUMS.txt`.
Otherwise "Upload binaries to release" fails, names the files and uploads
nothing, because rebuilt files would not match the published manifest. A rebuilt
archive normally differs, so expect that failure. Then either:

- Attach the original files by hand, without `--clobber`, after checking each
  against the published `SHA256SUMS.txt`. `freenet.exe` and the `.dmg` files are
  in the first run's workflow artifacts while GitHub keeps them (`Freenet.dmg` is
  a copy of `Freenet-X.Y.Z.dmg`). The `.tar.gz` and `.zip` archives and the
  signatures are not kept there, so they need a copy someone downloaded. If the
  upload says a missing asset already exists, an earlier upload of it broke off.
  Check that this lists it, then delete that entry with `gh release delete-asset`:
  `gh release view vX.Y.Z --json assets --jq '.assets[] | select(.state != "uploaded") | .name'`
- Cut a patch release.

If the published release has no `SHA256SUMS.txt` at all, a second run uploads the
full set: the updater and the installers refuse such a release anyway.

```bash
# Is one already running? If so, watch it instead of dispatching.
gh run list --repo freenet/freenet-core --workflow=cross-compile.yml \
  --branch v0.1.X --limit 5 --json databaseId,status,conclusion

gh workflow run cross-compile.yml --repo freenet/freenet-core --ref v0.1.X
```

**Each dispatch re-signs the Windows binaries.** `build-x86_64-windows`
Authenticode-signs `freenet.exe` and `fdev.exe` on every tag build and every
manual dispatch, against an Azure Artifact Signing quota of 5,000 signatures
per month (Basic tier) — 2 per run. That is a large budget and ordinary
recovery will not dent it, but a dispatch loop is not free, which is one more
reason to check for a running job before firing another.

**What a signing failure looks like from the outside: a draft release with NO
Windows assets at all.** The `Verify signatures` step runs BEFORE the two
`upload-artifact` steps, so when it throws they are *skipped* — the unsigned
binaries never become artifacts, and there is nothing for `attach-to-release`
to attach. Do not go debugging artifact upload; an empty Windows slot is the
expected shape of a signing failure. Go straight to the `Verify signatures`
step output. (Verified by deliberately failing the gate: `Verify signatures =>
failure`, `Upload freenet binary => skipped`, `Upload fdev binary => skipped`.)

**If this job fails at signing, the failure is Azure-side and cannot be fixed
from the repo.** Unlike every other release secret, Windows signing is
fail-closed: the `Verify signatures` step throws if either binary is unsigned,
invalid, missing its RFC3161 timestamp, or signed by a publisher other than
`CN=Freenet Project Inc`, and `attach-to-release` needs this job, so the
release stops as a draft rather than shipping unsigned binaries.
Read the `Verify signatures` step output first — it prints each binary's status
and signer subject. Expect:

```
CN=Freenet Project Inc, O=Freenet Project Inc, L=Austin, S=Texas, C=US
```

**If the failure is `Unexpected signer`** rather than unsigned/untimestamped,
the binary WAS signed, just not by us. Three possibilities, in the order worth
checking: the Azure certificate profile was repointed (misconfiguration); the
certificate was legitimately reissued under a changed name (e.g. the company
name changed) — in which case update the expected CN deliberately and in a
reviewed PR, in BOTH the comparison and the thrown message in the `Verify
signatures` step, and in its pin in
`crates/core/tests/windows_signing_order.rs`; or, least likely and most
serious, someone else signed it. Never delete the check to get a release out:
that is the one action that converts a blocked release into an unsigned one
shipped to users whose Windows auto-update has no canary (#5341).

Note that a repoint is not guaranteed to surface as `Unexpected signer`. If the
profile it was repointed to does not chain to a root the runner trusts — an
Azure Trusted Signing *test* profile, or a private-trust profile — then
`$sig.Status` is not `Valid` and the step throws `Unsigned or invalid` first, on
an earlier line. A repoint is therefore worth checking under either message,
not only this one.

Common causes, in the order worth checking: the `release` environment or the
`AZURE_*` secrets were changed (the Entra federated credential is pinned to the
subject `repo:freenet/freenet-core:environment:release`, so removing
`environment: release` from the job breaks authentication); the certificate
profile was rotated or disabled in Azure; or a genuine Artifact Signing
outage. There is no repo-side workaround — do NOT strip the signing steps to
force a release through, because that ships unsigned binaries to users whose
Windows auto-update has no canary to catch the regression (#5341).

### Step 4: Binaries Attached but Crates Not Published

**Symptoms:**
- Draft GitHub release exists with all assets
- Crates not on crates.io

**Recovery:**

Normally: re-run the `attach-to-release` job. Its publish step skips any
version already on crates.io, so a re-run is safe, and it keeps the publish and
the un-draft in the right order.

```bash
REPO=freenet/freenet-core
TAG=v0.1.X

RUN_ID=$(gh run list --repo "$REPO" --workflow=cross-compile.yml \
  --branch "$TAG" --limit 1 --json databaseId --jq '.[0].databaseId')

# `--job` wants the job's databaseId, which is NOT the number in the browser
# URL. Look it up rather than copying it from the address bar.
JOB_ID=$(gh run view "$RUN_ID" --repo "$REPO" --json jobs \
  --jq '.jobs[] | select(.name | startswith("Attach binaries")) | .databaseId')

gh run rerun --repo "$REPO" --job "$JOB_ID"
```

Only if that path is unavailable, publish by hand — and **check first that
Gate A actually passed**, because publishing is what makes the version
permanent:

```bash
REPO=freenet/freenet-core
TAG=v0.1.X

# Find the run for this tag.
RUN_ID=$(gh run list --repo "$REPO" --workflow=cross-compile.yml \
  --branch "$TAG" --limit 1 --json databaseId --jq '.[0].databaseId')

# Confirm Gate A actually PASSED, by reading the step's CONCLUSION.
#
# Do NOT confirm this by grepping the log for "Gate A". The canary prints
# "=== Gate A: auto-update pre-flight on the binary about to ship ===" as the
# FIRST line of cmd_preflight, before it checks anything, so that grep returns
# the same output whether the gate passed, blocked on a real fault, or gave no
# verdict at all. It looks like confirmation and confirms nothing — directly
# above an irreversible publish.
gh run view "$RUN_ID" --repo "$REPO" --json jobs --jq '
  .jobs[]
  | select(.name | startswith("Attach binaries"))
  | .steps[]
  | select(.name | startswith("Auto-update pre-flight"))
  | "\(.name): \(.conclusion)"'
```

**That must print `success`.** `failure`, `cancelled`, `skipped` — or no line
at all, which means the step never ran — all mean Gate A did not pass. Stop and
go to Step 4b. Only continue past this point on `success`.

Gate A is not the only step that leaves a release in this state. The QUIC data
ramp start check (`Check the QUIC data ramp start is near now (before
publishing)`, just before the crates.io publish) refuses a release that would
ship the ramp at the wrong time, and its refusal also leaves Gate A passed, the
crates absent and the release a draft. So the publish below runs that check
first, on the clock you publish at, and stops if it refuses. Do not publish
around a refusal; follow the remedy it prints (docs/RELEASING.md).

```bash
cd ~/code/freenet/freenet-core/main
git fetch origin
# Publish from the release commit, not from whatever main is now (see Step 2).
git checkout "$RELEASE_SHA"

# The QUIC data ramp start check, as attach-to-release runs it.
if ! bash scripts/check_quic_data_ramp_t0.sh --version 0.1.X --live true; then
  echo "STOP: the QUIC data ramp start check refused 0.1.X; do not publish"; exit 1
fi

# Per crate, because a partial publish is the usual reason to be here:
# RELEASING.md routes "fdev failed but freenet succeeded" to this step, and an
# unconditional `cargo publish -p freenet` would just error on the crate that
# already worked. Mirrors what attach-to-release and release.sh both do.
# published <crate> <version>
#   returns 0 = published, 1 = genuinely absent, 2 = UNKNOWN (do not act)
#
# The `-A` is load-bearing: crates.io answers 403 to a request with no
# descriptive User-Agent, and 403 has a JSON body, so a body-parsing form exits
# 0 and reports "not published" for every version ever released. Distinguishing
# 404 from every other status is what stops an outage or a rate-limit reading as
# "not published" too.
published() {
  local code
  code="$(curl -sS -o /dev/null -w '%{http_code}' -A 'freenet-release-driver' \
      --max-time 30 --retry 3 --retry-all-errors \
      "https://crates.io/api/v1/crates/$1/$2")" || return 2
  case "$code" in
    200) return 0 ;;
    404) return 1 ;;
    *) echo "crates.io answered HTTP $code for $1 $2 -- UNKNOWN, not 'absent'" >&2; return 2 ;;
  esac
}

# Note the explicit `-eq 1`: only a genuine 404 means "go ahead and publish".
# `|| publish` would treat UNKNOWN (2) as absent and upload on an outage.
published freenet 0.1.X; case $? in
  0) echo "freenet 0.1.X already published, skipping" ;;
  1) cargo publish -p freenet; sleep 30 ;;   # fdev resolves freenet from the registry
  *) echo "STOP: could not determine whether freenet 0.1.X is published"; exit 1 ;;
esac

published fdev 0.Y.Z; case $? in
  0) echo "fdev 0.Y.Z already published, skipping" ;;
  1) cargo publish -p fdev ;;
  *) echo "STOP: could not determine whether fdev 0.Y.Z is published"; exit 1 ;;
esac

# Verify both, by exact version. `cargo search` reports only a crate's NEWEST
# version and reads the search index, which lags the registry — it can say "no"
# about a version that is published.
# Explicit, not `&&`: `published` is TRI-state and `&&` treats UNKNOWN (2) the
# same as absent (1), re-conflating the two states this helper exists to
# separate -- in the step whose whole job is verifying the publish landed.
for c in "freenet 0.1.X" "fdev 0.Y.Z"; do
  # shellcheck disable=SC2086
  published $c; case $? in
    0) echo "$c: on crates.io" ;;
    1) echo "$c: NOT on crates.io -- the publish did not land" ;;
    *) echo "$c: UNKNOWN -- crates.io did not give a usable answer; re-check before acting" ;;
  esac
done

# ONLY now, and only if Gate A reported success above, un-draft. Decide
# `--latest` in the same call, as cross-compile.yml's "Publish release" does:
# a bare un-draft is made latest by GitHub, which for a tag older than a
# published release moves the marker backwards, and nodes update from it.
PUBLISHED=$(gh release list --repo "$REPO" --limit 30 --exclude-drafts \
  --json tagName,isPrerelease --jq '.[] | select(.isPrerelease | not) | .tagName') \
  || { echo "STOP: could not list releases"; exit 1; }
HIGHEST=$(printf '%s\n%s\n' "$PUBLISHED" "$TAG" | sed '/^$/d' | sort -V | tail -1)
if [ "$HIGHEST" = "$TAG" ]; then MAKE_LATEST=true; else MAKE_LATEST=false; fi
gh release edit "$TAG" --repo "$REPO" --draft=false --latest="$MAKE_LATEST"
```

### Step 4b: Gate A blocked the release

**Symptoms:**
- Draft release with all assets attached
- `attach-to-release` red at the "Auto-update pre-flight canary" step
- Matrix notification saying the pre-flight did not pass

**This is the gate working.** The binary about to ship cannot read GitHub's
release tags, or the run could not prove that it can. Do not un-draft.

First establish which side of the irreversible step you are on:

```bash
# Is THIS version already on crates.io? (not `cargo search` — see Quick Reference)
# 200 = published, 404 = not published. ANY other code is UNKNOWN, not "no" --
# notably 403, which is what crates.io returns when the request carries no
# descriptive User-Agent. Do not drop the -A: without it this returns 403 for
# every version, and a body-parsing form reads that as "not published" while
# curl exits 0 and prints nothing.
curl -sS -o /dev/null -w '%{http_code}\n' -A 'freenet-release-driver' \
  --max-time 30 --retry 3 --retry-all-errors \
  https://crates.io/api/v1/crates/freenet/0.1.X
```

- **Not published** (the normal case, since the publish runs after the canary):
  nothing irreversible has happened. Read the job log — the canary dumps the
  node's own output when it blocks — then fix, delete the tag and draft, and
  re-cut on the corrected commit (commands at the top of this file).
- **Already published**: the version number is spent. Do not re-tag it. Fix,
  and cut the next patch version.

If the canary reported UNVERIFIED rather than a fault (GitHub unreachable, or
no verdict inside its window), that is infrastructure, not a bug in the binary.
Re-run the job. An unverified gate is still not a passed gate — do not
un-draft to work around it.

### Step 5: Published but Gateways Not Updated

**Symptoms:**
- Release published (not a draft)
- The gateways are still on the previous version

**Recovery:** the `release.published` event normally starts
`gateway-update.yml`. If it did not (RELEASE_PAT missing or expired), dispatch
it. Do not build from source and copy a binary onto a gateway: the gateways run
the exact released binary, installed by their release-agent.
```bash
gh workflow run gateway-update.yml --repo freenet/freenet-core \
  --field version=X.Y.Z --field gateways=all
```

### Step 6: Published but Not Announced

**Symptoms:**
- Release complete
- No Matrix or River announcement

**Recovery:** `release-announce.yml` normally runs on `release.published`.
It deliberately posts nothing for a prerelease or for a release older than one
already published (a recovery un-draft of an old tag), so silence there is
expected. Otherwise dispatch it by hand; a dispatch always posts, and re-running
it is idempotent for Matrix.
```bash
gh workflow run release-announce.yml --repo freenet/freenet-core --field version=X.Y.Z
```

## Common Issues

### Issue: "Text file busy" during deployment

**Cause:** Systemd services have `Restart=always` and keep respawning

**Solution:**
```bash
# Stop all services and disable auto-restart
sudo systemctl stop freenet-gateway freenet-peer-{01..10}
sudo systemctl disable freenet-gateway freenet-peer-{01..10}

# Wait for binary to be released
while sudo lsof /usr/local/bin/freenet; do sleep 1; done

# Deploy new binary
sudo rm /usr/local/bin/freenet
sudo cp target/release/freenet /usr/local/bin/freenet

# Re-enable and start
sudo systemctl enable freenet-gateway freenet-peer-{01..10}
sudo systemctl start freenet-gateway freenet-peer-{01..10}
```

### Issue: Merge-back PR stuck (or missing)

**Symptoms:** vX.Y.Z is published, but `main`'s `crates/core/Cargo.toml`
still says the previous version, and `build: sync main to X.Y.Z after release`
is open, failing, or absent.

This does not block the next release: the pre-flight compares against the
latest published release, and fdev's next version is taken from the higher of
the ship commit and the latest tag. It does leave `main` reporting an old
version, so fix it rather than leave it.

- **Absent**: `release-sync.yml` did not run (the publish was made without
  RELEASE_PAT, or the run failed). Run it by hand:
  ```bash
  gh workflow run release-sync.yml --repo freenet/freenet-core --field version=X.Y.Z
  ```
- **Open and failing CI, or conflicting**: `main` moved after the PR was made
  (usually a lockfile change). Re-run the workflow as above. It regenerates the
  bump on the current `main` and force-pushes `release-sync/vX.Y.Z`; the open
  PR picks it up. Do not edit that branch by hand.
- **Superseded**: a later release's sync closes it, and a no-op run closes it
  once `main` already has the version. Nothing to do.
- The PR title must not start with `build: release`: ci.yml's merge-group
  tiering would treat it as a legacy release entry and run the full suite.

### Issue: Crates.io publishing fails

**Cause:** Version already published, credentials issue, or dependency problems

**Solution:**
```bash
# Check if THIS version is already published. Not `cargo search` -- it reports
# only the NEWEST version and reads the lagging search index (see the Quick
# Reference); here that would answer about some other version entirely.
# 200 = published, 404 = not published. ANY other code is UNKNOWN, not "no" --
# notably 403, which is what crates.io returns when the request carries no
# descriptive User-Agent. Do not drop the -A: without it this returns 403 for
# every version, and a body-parsing form reads that as "not published" while
# curl exits 0 and prints nothing.
curl -sS -o /dev/null -w '%{http_code}\n' -A 'freenet-release-driver' \
  --max-time 30 --retry 3 --retry-all-errors \
  https://crates.io/api/v1/crates/freenet/0.1.X

# Verify credentials
cargo login

# Check for dependency issues
cargo package --list -p freenet
cargo publish --dry-run -p freenet
```

## Full Manual Release Process

If you need to do everything manually:

Steps 5 and 6 below are the ones the gate owns. Push the tag, create the
release as a DRAFT, and let `cross-compile.yml` do the rest — it is the only
path that runs Gate A before the irreversible publish.

```bash
# 1. Commit the bump on the soaked commit, push it as the release branch
cd ~/code/freenet/freenet-core/main
git fetch origin
git checkout --detach <SHIP_SHA>
bash scripts/apply_version_bump.sh 0.1.X <FDEV_VERSION>
cargo update --workspace
cargo metadata --format-version 1 --manifest-path apps/freenet-ping/Cargo.toml > /dev/null
git checkout -b release/v0.1.X
git add -u
git commit -m "chore: bump versions to 0.1.X"
git push origin release/v0.1.X   # ci.yml runs its full suite on this push

# 2. Wait for that ci.yml push run to pass, every job (not just the run)
gh run list --workflow ci.yml --branch release/v0.1.X --limit 1

# 3. Create tag on the release commit, NOT on main (see Step 2)
RELEASE_SHA=$(git rev-parse HEAD)
git tag -a v0.1.X "$RELEASE_SHA" -m "Release v0.1.X"
git push origin v0.1.X          # this is what triggers cross-compile.yml

# 4. Create the GitHub release as a DRAFT (see Step 3 for why --draft matters)
gh release create v0.1.X --repo freenet/freenet-core --draft --generate-notes

# 5. Let cross-compile.yml attach the binaries, run Gate A, publish to
#    crates.io and un-draft. Watch it; do not race it:
gh run watch "$(gh run list --workflow=cross-compile.yml \
  --branch v0.1.X --limit 1 --json databaseId --jq '.[0].databaseId')"

# 6. Verify it got there, rather than assuming
gh release view v0.1.X --json isDraft --jq '.isDraft'   # must be false
# `cargo search` is CORRECT here and should not be "fixed": after a successful
# release the newest published version IS the one just cut, which is exactly
# what it reports. The rule is `cargo search` may only answer questions about
# the NEWEST version -- fine here, wrong wherever the question is "is version X
# published?" (see Step 4b and the Quick Reference).
cargo search freenet --limit 1

# 7. Gateways, announcements, the Docker image and the merge-back to main fire
#    on the un-draft (release.published). Dispatch any that did not (Steps 5
#    and 6 above; docs/RELEASING.md, "Cascade didn't auto-fire after undraft"):
gh workflow run gateway-update.yml --repo freenet/freenet-core --field version=0.1.X --field gateways=all
gh workflow run release-announce.yml --repo freenet/freenet-core --field version=0.1.X
gh workflow run docker-publish.yml --repo freenet/freenet-core --field tag=v0.1.X
gh workflow run release-sync.yml --repo freenet/freenet-core --field version=0.1.X
```

## Rollback

If you need to rollback a release:

```bash
./scripts/release-rollback.sh --version 0.1.X

# To also yank from crates.io
./scripts/release-rollback.sh --version 0.1.X --yank-crates
```

A yank is reversible — `cargo yank --undo --version X.Y.Z <crate>` puts the
version back — but while it stands it breaks dependency resolution for everyone
building against it, and yanking the WRONG version does that to a good release.
So the script is deliberately strict about where the fdev version comes from.

`--yank-crates` yanks BOTH crates, and the fdev version is read from
`crates/fdev/Cargo.toml` **at the release tag on ORIGIN** — fdev's version is
independent of freenet's (0.3.x against 0.2.x), and the working tree has usually
bumped it again by the time anyone is rolling a release back.

**Only origin's tag, or your own `--fdev-version`, is good enough to yank on.**
A local tag of the same name is read as a HINT and never acted on:
`release.sh` skips tag creation when a local tag already exists, so an aborted
run leaves a stale one pointing at a different release, and adjacent fdev patch
versions all exist on crates.io — so a near-miss succeeds and takes a good
release's fdev down. When origin's tag and a local one disagree, origin wins and
the disagreement is printed. When origin cannot be read at all, the script stops
and asks, quoting the local tag's number only as something to check.

For the same reason `origin` must actually BE `freenet/freenet-core`. Steps 2
and 3 delete from whatever origin points at (and from a hardcoded
`--repo freenet/freenet-core`), but `cargo yank` always reaches the real
crates.io — so with origin on a fork, its tag could name a version that belongs
to a live release. The script refuses to use a non-freenet origin as a version
source and says so.

If the tag is gone both locally and on origin — or it is readable only locally,
or the manifest at it cannot be parsed — the script stops **before deleting
anything** and asks for the version:

```bash
./scripts/release-rollback.sh --version 0.1.X --yank-crates --fdev-version 0.Y.Z
```

That is also why a run **without** `--yank-crates` prints the fdev version in
its follow-up suggestion: the run has just deleted the tag (and the release
page) the number would have been read from, so the second invocation needs it
passed in. It prints a ready-to-paste command only when the number came from
origin or from you — never a local-tag reading, which pasted would become an
"explicit" `--fdev-version` and silence the very check that questioned it. When
there is no such number it names the lookup and an `X.Y.Z` placeholder instead
of a bare `--yank-crates` re-run, which would only stop with the same error.

The script exits **non-zero** if any step fails, and says which. A yank is
attempted only for a version crates.io reports as published (200); a 404 is
reported as "not published, skipping" and is not a failure, while any other
status is UNKNOWN and IS a failure — the 403-without-a-User-Agent trap
described in the Quick Reference, which a two-state check reads as "not
published" for every version ever released. There is deliberately no override
for that: if crates.io is rate-limiting or down and the yank has to happen now,
run it by hand once you have confirmed the version's state (`cargo yank
--version X.Y.Z freenet`, `cargo yank --version 0.Y.Z fdev`).

`--dry-run` resolves and prints the fdev version and asks crates.io whether both
versions are actually published, without yanking or deleting anything. Worth
running first.

## Verification Checklist

After recovery, verify:

- [ ] PR merged: `gh pr view <NUMBER> --json state`
- [ ] Tag exists: `git tag -l "v0.1.X"`
- [ ] GitHub release: `gh release view v0.1.X`
- [ ] Crates published (by exact version, not `cargo search`):
      `curl -sS -o /dev/null -w '%{http_code}\n' -A 'freenet-release-driver' https://crates.io/api/v1/crates/freenet/0.1.X`
      (expect `200`; a `403` means the User-Agent was dropped, not that it is unpublished)
- [ ] Local gateway updated: `/usr/local/bin/freenet --version`
- [ ] Services running: `systemctl status freenet-gateway freenet-peer-01`
- [ ] Matrix announced: Check #freenet-locutus channel
