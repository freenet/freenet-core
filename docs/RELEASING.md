# Cutting a Freenet release

> **The AWS gateway was retired in September 2026.** References to it below that
> remain are historical incident records (notably the v0.2.71 half-applied
> rollout that motivated the post-deploy verify) and are kept deliberately —
> they explain why a check exists. It is no longer a rollout target: the release
> matrix, the AWS entry in `release.sh`'s legacy SSH driver (which now targets
> nova only), and `RELEASE_AGENT_HMAC_VEGA` have all been removed. gw2 runs on a
> different machine, vega.freenet.org (not the retired vega.locut.us), and has no
> release-agent. `freenet-gw2-update.timer` there finds a release within about 10
> minutes and installs it 20 minutes later, so that gw1 and gw2 do not restart
> together (#6336: that doubled the share of subscribes needing extra hops for
> 10+ hours). A failed update is in
> `/var/log/freenet-gw2-update.log`; the `failed` state of
> `freenet-gw2-update.service` lasts only until the next run.


The release pipeline is fully automated: one workflow trigger cascades into
the crates.io publish, the GitHub release with binaries, gateway updates, and
the Matrix/River announcements.

> **Cut releases only via the `freenet:release` skill.** Its mandatory
> preconditions come first: the auto-update canaries, a 30-minute real-NAT
> soak of the exact SHA, and a telemetry baseline. CI exercises neither a real
> NATed peer nor the shipping binary's own updater. The trigger commands below
> are the step that skill runs after its gates pass; they are not a standalone
> procedure. A `dry_run=true` dispatch pushes nothing, because the workflow
> file comes from the dispatched ref and every ref with this flow has the
> #5939 dry-run guard. Do not dispatch a dry run with `--ref` pointing at a
> tag or branch from before #5939 (v0.2.147 and older): there it still pushes,
> opens and auto-merges a version-bump PR (#5936).

**A release ships an exact commit.** `release.yml` takes a `ship_sha` input
(required for a live run): the commit that was soaked. It commits the version
bump on top of that commit (the release commit, B), pushes B as branch
`release/vX.Y.Z`, waits for ci.yml's full suite on that push, and tags B. It
never reads `main`'s tip, so **`main` stays open during a cut**: whatever
merges meanwhile is simply not in this release. `main` gets the same version
bump afterwards, from `release-sync.yml`, when the release is published (see
"Merge-back").

This doc covers how the pipeline works once triggered, and the few places
things can go wrong.

## Quickstart

Only after the `freenet:release` preconditions have passed (see above), the
skill triggers the workflow, always with an explicit version:

```bash
gh workflow run release.yml \
    --repo freenet/freenet-core \
    --field version=X.Y.Z \
    --field ship_sha=<full 40-character SHA of the soaked commit on main>
```

`ship_sha` must be a full SHA (not a branch or tag name, which could move
between the soak and the cut), on `main`, and must contain the commit the
previous release shipped. The `validate` job refuses anything else before
creating anything (`scripts/resolve_release_ship.sh`).

Watch progress at <https://github.com/freenet/freenet-core/actions/workflows/release.yml>.

Do not leave `version` blank. A blank input auto-bumps instead: it reads
`https://crates.io/api/v1/crates/freenet` to find the highest released
version and increments the patch, ignoring `Cargo.toml`. So after `0.2.59`
ships, the next bare run cuts `0.2.60`. Minor / major bumps are intentionally
explicit — they're not auto-decidable from commit history.

Within ~30–60 minutes you should see:

1. The `Release` workflow's `validate` → `update_versions` → `wait_for_ci` →
   `verify_publishable` → `create_release` jobs complete.
2. Branch `release/vX.Y.Z` pushed at the release commit (ship_sha plus the
   version bump), and ci.yml's full suite running on that push. No PR.
3. A `vX.Y.Z` git tag pushed on the release commit and a **draft** GitHub
   release created, which triggers `Build and Cross-Compile`.
4. Cross-compile builds Linux musl + macOS (Intel + arm64) + Windows
   (Authenticode-signed) + signed DMG and attaches all 16 artifacts to the
   draft release.
5. Still inside that job, in this order: **Gate A** (the blocking auto-update
   pre-flight, see "Release gates" below) → `freenet` and `fdev` published to
   crates.io → undraft.
6. The undraft fires `release.published` → `Gateway Update`,
   `Release Announcements`, `Publish Docker Image` and `Release sync` all
   auto-trigger.
7. nova's gateway (gw1) converges to the new version (verified by the
   workflow polling `/version` after the update). gw2 follows 20 to 32 minutes
   after the release.
8. A Matrix message lands in `#freenet-locutus:matrix.org`. A River chat
   announcement is sent via nova's release-agent.
9. `Release sync` opens `build: sync main to X.Y.Z after release`, which
   merges itself through the queue (see "Merge-back").

## Prerequisites

These repo secrets must be configured under
**Settings → Secrets and variables → Actions**. What a missing one costs
differs per secret (table below): some only skip a notification, and the ones
whose absence would leave a release half-done fail the run before anything is
published.

| Secret | Used by | Failure mode if missing |
|---|---|---|
| `RELEASE_PAT` | release.yml, cross-compile.yml, release-sync.yml | A LIVE `release.yml` run fails in `validate`, before anything is created: without it the release-branch push gets no CI, the tag push does not start cross-compile.yml and `release.published` does not fire the downstream workflows, so the release would stall half-done. A dry run only warns. |
| `CARGO_REGISTRY_TOKEN` | release.yml `validate` (checks it), cross-compile.yml `attach-to-release` (uses it) | **`validate` fails first**, before the release branch exists — that is the intended place to find out, and where to look when a release dies immediately. If `validate` is bypassed (a bare tag push, or a manual `cross-compile.yml` dispatch), `attach-to-release` fails after the binaries are uploaded and the release stays a draft. The actual publish lives in cross-compile.yml, not release.yml, because it is deliberately downstream of Gate A — see "The crates.io publish is downstream of Gate A" below. |
| `MATRIX_HOMESERVER_URL` | release-announce.yml | Matrix job warns + skips (success, no post). |
| `MATRIX_ACCESS_TOKEN` | release-announce.yml | Matrix job warns + skips. |
| `RELEASE_AGENT_HMAC_NOVA` | gateway-update.yml, release-announce.yml | nova update + River announce fail (HTTP 401). |
| `AZURE_CLIENT_ID`, `AZURE_TENANT_ID`, `AZURE_SUBSCRIPTION_ID` | cross-compile.yml `build-x86_64-windows` (Authenticode signing) | **Does NOT degrade gracefully — this one fails the release.** See "Windows code signing" below. |
| `FREENET_GATEWAY_LIST_SIGNING_SEED` | sign-gateway-list.yml | No effect on a release. The gateway list cannot be signed again after an edit; see "Signing the gateway list" below. |
| `FREENET_RELEASE_SIGNING_KEY` | cross-compile.yml (`Sign SHA256SUMS.txt`) | **Fails the release** in `attach-to-release`, while it is still a draft. Clients (`REQUIRE_RELEASE_SIGNATURE = true`), Docker image builds, and gateway rollouts require a verified manifest signature and refuse an unsigned or mis-signed release. `scripts/install.sh`, gateway rollouts and image builds check it as part of `SHA256SUMS.txt.sigset` (see "The pinned release verifier" below). The key also signs `SHA256SUMS.txt.sshsig` (`scripts/release-sshsig-sign.sh`), for copies of `install.sh` from 1.0.3 and older; `scripts/install.ps1` requires a 64-byte `SHA256SUMS.txt.sig`, verifies it when OpenSSL >= 3.0 is on `PATH`, and verifies Windows Authenticode signatures. PEM-encoded ed25519 private key. Its public half has five in-repo copies that must all change on rotation: `update.rs` `FREENET_RELEASE_PUBKEY` (the node's updater), the Ed25519 entry of `crates/core/src/bin/commands/update/release-keys/release-keyset.bin` (re-derive it and re-sign `release-keys/fixture/release` through the `verify-signing-key` job; see "Hybrid release signing" below), `docker/freenet-node/release-signing-key.der` (`cross-compile.yml`, `install-e2e.yml`, `scripts/release-sshsig-verify.sh`), `$releasePubkeyHex` in `scripts/install.ps1` (Windows installer), and `EXPECTED_PUBKEY_HEX` in `.github/workflows/cross-compile.yml` (dry-run verification); also sync the mirrored copies of `install.sh` and `install.ps1` in `freenet/web` (`hugo-site/static/`). Tests fail if the in-repo copies drift. |

To validate `FREENET_RELEASE_SIGNING_KEY` without cutting a release, run the
`Build and Cross-Compile` workflow via `workflow_dispatch`: its
`verify-signing-key` job derives the public key from the secret, asserts it
matches the key baked into the binary, and does a sign/verify round-trip.
The same job signs the committed release fixture and a sample manifest with
`FREENET_RELEASE_PQ_SIGNING_SEED` exactly as a release is signed, requires both
to verify against the committed `release-keyset.bin`, and uploads them as the
`release-signing-dry-run` artifact.

### Signing the gateway list (#6565)

New nodes find the network through the list of gateways at
`https://freenet.org/keys/gateways.toml`. It lives in `freenet/web`, in
`hugo-site/static/keys/`. Nodes use it only if `gateways.toml.sigset` beside it
holds valid Ed25519 and ML-DSA-87 signatures over its exact bytes. Otherwise they
use the gateways they already know and the ones compiled in
(`FALLBACK_GATEWAYS`), and log a warning. The verifier and the format are
described in `crates/core/src/config/gateway_index.rs`.

**To change the list** (any byte of it, comments included):

1. Open a PR in `freenet/web` that edits `gateways.toml`. Each entry needs the
   gateway's X25519 key twice: as `key`, and in the file that `public_key` names,
   which nodes from before the signature read.
2. Once the list is reviewed, sign it. Use the commit SHA of the PR, and the
   `sha256sum` of the file you reviewed:

   ```
   gh workflow run sign-gateway-list.yml -R freenet/freenet-core --ref main \
     -f web_ref=<commit> -f list_sha256=<digest>
   ```

3. Download the `signed-gateway-list` artifact of that run, commit its
   `gateways.toml.sigset` beside the list in the same PR, and merge.

The website caches each file for up to 10 minutes, so for that long a node may
get one new file and one old one. It then falls back as above.

When gateways are added, moved or removed, also change `FALLBACK_GATEWAYS` in
`crates/core/src/config.rs`, and copy the signed list and its signature into
`crates/core/src/config/gateway-list/`. A test requires those two to agree.

`release.yml` runs `scripts/check-gateway-list.sh` and refuses a release while the
list on freenet.org is not validly signed. If an urgent release cannot wait for
that, set the repository variable `SKIP_GATEWAY_LIST_CHECK` to `true`, and delete
it afterwards.

**The key.** `FREENET_GATEWAY_LIST_SIGNING_SEED` (a repo secret, 64 hex characters)
signs only this list. Its public half is
`crates/core/src/config/gateway-list/keyset.bin`. To replace it:

1. `freenet-release-sign new-seed --out <file>`, then
   `freenet-release-sign keyset --seed-file <file> --derive-ed25519 --out keyset.bin`.
2. Sign the copy of the list in `gateway-list/` with the new seed (a test verifies
   it). Do this by hand, because the workflow signs only for the key set on main:
   `freenet-release-sign sign --kind gateway-list --seed-file <file> --derive-ed25519 --manifest gateways.toml --keyset keyset.bin --out gateways.toml.sigset`.
3. Merge those files, then set the secret:
   `gh secret set FREENET_GATEWAY_LIST_SIGNING_SEED < <file>`.
4. Just before the release that carries the new key set, sign the published list
   with the workflow. The release must ship a commit that has the new key set:
   `release.yml` checks the list against main's.

Installed nodes refuse the newly signed list until they update, and use the
gateways they know meanwhile.

Replace the key if it leaks, and also if a listed gateway's private key leaks:
signatures do not expire, so an old list that names the gateway stays valid.

### Hybrid release signing (#6564)

Every release publishes `SHA256SUMS.txt.sigset` beside `SHA256SUMS.txt` and the
legacy `SHA256SUMS.txt.sig`. Nodes since #6564 require the `.sigset`: one of the
key sets baked into the binary (`crates/core/src/bin/commands/update/release-keys/`)
must verify both Ed25519 and ML-DSA-87. SLH-DSA is not required (Ian,
2026-12-03: two algorithms, less fail-closed surface; SLH-DSA can be added later
in a release signed while ML-DSA is trusted).

| Secret / file | Used by | Failure mode |
|---|---|---|
| `FREENET_RELEASE_PQ_SIGNING_SEED` | release.yml `validate` (presence), cross-compile.yml `Sign SHA256SUMS.txt (hybrid signature set)` and `verify-signing-key` | **Fails the release** while it is a draft. 64 hex characters; the ML-DSA-87 key of the release key set is derived from it. `freenet-release-sign sign` refuses to write a set that does not verify against the committed `release-keyset.bin`, so a wrong seed fails the same way. |
| `release-keyset.bin` | baked into every binary | Ed25519 public key of `FREENET_RELEASE_SIGNING_KEY` + ML-DSA-87 public key from the seed. Changes whenever either changes; then re-sign `fixture/release`. |
| `recovery-keyset.bin` | baked into every binary | Ed25519 + ML-DSA-87 from a separate OFFLINE seed Ian holds; never in CI. Used only for recovery signing. |

**Main refuses every release until this ceremony is done** (the placeholder
marker and placeholder key sets fail `scripts/check-release-keys.sh`). Do it on
the branch before it merges, so main never carries placeholders.

#### Key ceremony

Do this on the #6564 branch before it merges. From step 2 until step 8 the
branch's own CI is red on purpose: `release_keys` tests require the
placeholder marker, the key sets and the fixtures to agree, and they do not
agree until every step is done.

Record seed locations in the project's private key-custody notes, never in a
repository or CI log.

Release key set (the lead):

1. On a trusted machine, `freenet-release-sign new-seed --out <file>` (refuses
   to overwrite, mode 0600). Never print it. Back it up with the other release
   signing material and record where it is held.
2. `freenet-release-sign keyset --seed-file <file> --ed25519-pubkey-hex <FREENET_RELEASE_PUBKEY hex> --out release-keyset.bin`
   and commit it on the branch. Only PUBLIC keys go in; the Ed25519 private key
   is not needed for this.
3. `gh secret set FREENET_RELEASE_PQ_SIGNING_SEED < <file>`.
4. Dispatch `cross-compile.yml` on the branch. The `verify-signing-key` job
   checks that the manifests it is about to sign name only the
   non-installable fixture asset, signs the committed fixture manifest with
   the REAL Ed25519 release key (it exists only in the CI secret, which is why
   this step runs in CI) and the seed, and verifies it against the committed
   key set. Download the `release-signing-dry-run` artifact and commit its
   `fixture/release/SHA256SUMS.txt.sigset` over the placeholder one. Check that
   its `release-keyset.txt` matches what step 2 printed.

Recovery key set (offline; Ian holds the seed):

5. On an offline machine, `freenet-release-sign new-seed --out <file>`, then
   `freenet-release-sign keyset --seed-file <file> --derive-ed25519 --out recovery-keyset.bin`.
6. Still offline, make a FRESH signature of the recovery fixture:
   `freenet-release-sign sign --seed-file <file> --derive-ed25519 --manifest fixture/recovery/SHA256SUMS.txt --keyset recovery-keyset.bin --out fixture/recovery/SHA256SUMS.txt.sigset`.
   This proves the seed and the committed key set match before anything
   depends on them. Copy out only `recovery-keyset.bin` and the `.sigset`.
7. Record where the recovery seed is held (who, which medium, how many
   copies). Never put it in CI or a repository.

Then:

8. Commit the new `recovery-keyset.bin` and the replaced
   `fixture/recovery/SHA256SUMS.txt.sigset`, then delete
   `PLACEHOLDER-KEYS-DO-NOT-RELEASE` in the same commit.
   `cargo test -p freenet --bin freenet release_keys` checks that the marker,
   both key sets and both fixtures agree, and that the release key set's
   Ed25519 key is `FREENET_RELEASE_PUBKEY`; `bash scripts/check-release-keys.sh`
   must print OK. The branch's CI goes green again here.
9. Confirm `PQ_SIGNING_FIRST_VERSION` (`release_keys.rs` and
   `scripts/release-sigset-gate.sh`) is the version the first hybrid-signed
   release ships as.

**Why the ceremony secrets are not behind a reviewer-gated environment.** The
signing secrets are repository secrets that the tag-triggered
`attach-to-release` job uses on every release. A required-reviewer environment
holding them would stop every release for a manual approval. A separate
reviewer-gated environment for the `verify-signing-key` job would need its own
copy of both signing secrets, which doubles what has to be rotated, and it does
not exist yet. Note the limit of the fixture check in step 4: it stops an
accident, not a malicious branch, because a branch can change the workflow file
that runs. Anyone who can push a branch and dispatch a workflow can already
read repository secrets that way; only an environment restricted to protected
refs closes that, and setting one up is a repository-settings change for the
lead.

#### Gates, in order

Each build job runs its own release binary's hidden `freenet verify-release` on
both fixtures (x86_64 macOS on a native Intel runner, release runs only).
`attach-to-release` refuses placeholder key sets, signs, uploads, then downloads
the draft's `SHA256SUMS.txt*` into a fresh directory and verifies it with this
release's binary, with the previous release's binary (the highest published,
non-prerelease version below this one) and, when that is newer than the oldest
hybrid release, with that release's binary (`scripts/release-sigset-gate.sh`;
skipping is allowed only for the first hybrid-signed release and the next one).
The oldest hybrid release is the lowest version >= `PQ_SIGNING_FIRST_VERSION`
among all NON-DRAFT releases, prereleases included: a release pulled by marking
it prerelease may still have installs. A release turned back into a draft drops
out of this check, so prefer marking a bad release prerelease over re-drafting
it. A pulled prerelease still has to serve its
`freenet-x86_64-unknown-linux-musl.tar.gz`: if that asset was deleted, the
check cannot fetch its verifier and every later release fails at "Verify the
draft's signature set with the previous release's binary". Fix it by
re-uploading that tarball (the exact bytes its `SHA256SUMS.txt` names), or by
turning the release back into a draft, which removes it from the check.
All of that runs before the crates.io publish, including a check of the
served `SHA256SUMS.txt.sshsig` (`scripts/release-sshsig-verify.sh`). The Gate B step "Published release lists the hybrid signature set" asserts the
published release lists `SHA256SUMS.txt`, `.sigset`, `.sig` and `.sshsig`.

A release without `.sigset` is refused by nodes as a transient error (a WARN
and a retry), never a strike against the version, so a slow upload does not gate
it. A build that cannot verify (a required algorithm not compiled in, or no
baked-in key set decodes) is also never a strike: it is a fault in that build.
Rolling back to a release older than #6564 means classical (Ed25519-only)
checks again, which is why `.sig` stays published and correct.

#### The pinned release verifier

`scripts/install.sh`, `scripts/gateway-auto-update.sh` and both
`docker/*/Dockerfile` require the same two signatures as a node, but few systems
have a tool that can check ML-DSA-87 (OpenSSL can since 3.5). So they download one
fixed Freenet release, check the SHA-256 of its archive against the value in the
script, and run its `freenet verify-release` on the release being installed.
`install.sh` (unless it runs as root) and the gateway script ask the freenet that
is already installed first, which saves the download.

- **Never delete the pinned release, its archives or its tag**, and do not turn it
  back into a draft. Every copy of these scripts would refuse to install.
- The pin does not need to follow releases. Change it when the baked-in key sets
  change (see "Rotation after a loss"), or when the pinned binary stops running on
  a system we support. Take the hashes from the `SHA256SUMS.txt` of the new
  release, after `freenet verify-release` accepted it. Change all four files
  together, and the version in the tests of `install.sh` and the gateway script;
  `scripts/test-install-sh.sh` fails if they differ.
- An installed freenet keeps trusting the key sets baked into it, here as in its
  own updater. A new pin does not change that.
- They cannot install releases before `PQ_SIGNING_FIRST_VERSION`, which have no
  `.sigset`.
- `scripts/install.ps1` does not do this yet. It still checks `SHA256SUMS.txt.sig`
  and Authenticode, because releases up to 1.0.3 do not start on a Windows PC
  without the Visual C++ runtime, so none of them can be the pinned verifier there.

#### Recovery signing (manual)

Use only when the online release key material (the Ed25519 release key, the PQ
seed, or both) is lost or must be retired. Nodes since #6564 accept a release
verified by the recovery key set. This path is manual: no workflow input
automates it, and none of the automated draft gates, Gate A, the crates.io
publish or Gate B run for it.

1. **Build from the tag with CI, as normal.** First make sure CI cannot sign
   with the old key material:
   - **A retired (not lost) key is still in its secret.** Replace or delete the
     secret before the cut, or CI signs normally with the retired key.
   - **A deleted secret** makes `release.yml` `validate` refuse at "Verify the
     release signing key before anything is created" or "Verify the
     post-quantum signing seed and the baked-in key sets", before anything is
     created. Set it to a dummy for this cut and delete it again afterwards.
     The dummy must NOT be a usable key: use a plain word such as `RETIRED`,
     never a PEM block or 64 hex characters.

   The tag, the draft release (with no assets) and all builds then complete,
   and `cross-compile.yml` `attach-to-release` stops at "Sign SHA256SUMS.txt
   (ed25519)" (Ed25519 key unusable) or "Sign SHA256SUMS.txt (hybrid signature
   set)" (seed unusable). Nothing has been uploaded or published. The
   `unsigned-release-assets` artifact of that run holds the exact assets,
   `SHA256SUMS.txt` and, if the Ed25519 steps succeeded, `SHA256SUMS.txt.sig`
   and `SHA256SUMS.txt.sshsig`.
2. **Check the manifest before signing.** `gh run download <run id> -n unsigned-release-assets`,
   then compare `sha256sum SHA256SUMS.txt` with the value under "sha256 of
   SHA256SUMS.txt" in that run's "Generate SHA256 checksums" log, and check the
   assets with `sha256sum -c SHA256SUMS.txt`. Sign only if both match. On the
   offline machine:
   `freenet-release-sign sign --seed-file <recovery seed> --derive-ed25519 --manifest SHA256SUMS.txt --keyset recovery-keyset.bin --out SHA256SUMS.txt.sigset`.
   If the artifact has a `SHA256SUMS.txt.sig`, verify it against the committed
   public key before using it, and drop it if this fails:
   `openssl pkeyutl -verify -pubin -keyform DER -inkey docker/freenet-node/release-signing-key.der -rawin -in SHA256SUMS.txt -sigfile SHA256SUMS.txt.sig`.
   A `.sig` made by a retired key must also be dropped. Check a
   `SHA256SUMS.txt.sshsig` the same way, and drop it if this fails:
   `scripts/release-sshsig-verify.sh SHA256SUMS.txt SHA256SUMS.txt.sshsig`.
   A `.sshsig` made by a retired key must also be dropped; it cannot be
   re-made without the Ed25519 release key.
3. **Upload** the assets, `SHA256SUMS.txt`, `SHA256SUMS.txt.sigset` and the
   verified `SHA256SUMS.txt.sig` and `SHA256SUMS.txt.sshsig` (if any) to the
   draft with `gh release upload vX.Y.Z ...`.
4. **Verify the draft as nodes will.** Download the draft's `SHA256SUMS.txt*`
   into an empty directory and run `freenet verify-release <dir> --expect recovery`
   with this release's x86_64 Linux binary, the previous release's and the
   oldest hybrid release's. All must print OK. Then run Gate A by hand on
   this release's binary, as `attach-to-release` does:
   `bash scripts/auto-update-canary.sh preflight <path to freenet>`. It must
   exit 0. **This step replaces the Gate A check in `scripts/RELEASE_RECOVERY.md`
   Step 4**: that check reads a CI step's conclusion, which a manual recovery
   does not have, so do not go to its Step 4b.
5. **Publish the crates, then un-draft**, from the release commit
   (`git checkout vX.Y.Z`), in this order, as `attach-to-release` does:
   1. `bash scripts/check_quic_data_ramp_t0.sh --version X.Y.Z --live true`
      must pass. Do not publish around a refusal.
   2. `cargo publish -p freenet`, wait about 30 seconds (fdev resolves freenet
      from the registry), then `cargo publish -p fdev`. If one is already on
      crates.io, skip it; `scripts/RELEASE_RECOVERY.md` Step 4 has a
      `published` helper that tells "absent" from "unknown".
   3. `gh release edit vX.Y.Z --draft=false --latest=<true|false>` with
      `RELEASE_PAT`, so the downstream release workflows fire. Use `true` only
      if this is the highest published version (as Step 4's un-draft
      explains).

**What losing the Ed25519 release key means.** Without it there is no
`SHA256SUMS.txt.sig`, and everything that verifies `.sig` fails closed:
nodes older than #6564, `scripts/install.ps1`, copies of `install.sh` and
`gateway-auto-update.sh` from 1.0.3 and older, and
`.github/workflows/install-e2e.yml` (which also passes `--expect release` to
`verify-release`). Those need a new
Ed25519 key (all the copies in the table above) and, for old nodes, a manual
reinstall. Nodes since #6564 keep auto-updating through the recovery key set, and
the current `install.sh`, gateway script and Docker builds accept it too.

#### Rotation after a loss

The release key set baked into a binary cannot change for nodes already running
it. So:

1. The first release after the loss (call it R) is signed with the recovery
   key set as above and bakes the NEW `release-keyset.bin`.
2. A release signed only by the new release key set is refused by every node
   older than R, and it fails the previous-release gate here: the oldest hybrid
   release's binary does not trust the new set. That failure is intended.
3. So keep signing every release with the recovery key set until R has been adopted widely
   enough to stop protecting older nodes. Then, in the first release signed by
   the new set, raise `PQ_SIGNING_FIRST_VERSION` to R (in both
   `scripts/release-sigset-gate.sh` and `release_keys.rs`). The gate then
   treats R as the oldest hybrid release; nodes older than R need a manual
   reinstall. Raising it is that decision, so make it deliberately.
4. Once R is published, pin R in the scripts ("The pinned release verifier").
   Copies that pin an older release refuse a release signed only by the new set.
   Sync `install.sh` on freenet.org and refresh the script on each gateway before
   the first such release.

### One-time setup: GHCR package visibility

`docker-publish.yml` pushes `ghcr.io/freenet/freenet-core`. GitHub creates a new
package as **private**, so until its visibility is set to public once, every
`docker pull` in the Docker README fails for everyone except maintainers, and
the error reads as a missing image rather than a permissions problem.

This is needed once, not per release, and it cannot be automated: there is no
REST API for it (`PATCH` on the package route returns 404), so it is a manual
change in the web UI.

    https://github.com/orgs/freenet/packages/container/package/freenet-core
    -> package settings -> visibility -> Public

**This happened on v0.2.133**, the release that introduced the workflow. The
image published correctly and the `smoke` job failed with

    Head "https://ghcr.io/v2/freenet/freenet-core/manifests/v0.2.133": unauthorized

which looks like a broken image and is actually the package being private. The
smoke job now authenticates its pull, so it tests whether the image runs rather
than whether the package is public.

Public-ness is a separate job, `public-pull`, and what it actually tests is an
anonymous `docker manifest inspect` — the thing a user does — rather than the
package's `visibility` field, because `GITHUB_TOKEN` cannot always read org
package metadata and a lookup that fails must read as "could not tell", never
as "not public". It is a separate job rather than a step of `smoke` so that
"the image is broken" and "a registry setting is wrong" stay distinguishable:
the dev-room alert for a `smoke` failure says `latest` is now stale, which is
true of the first and false of the second.

The anonymous fetch is retried three times before failing. It is one
unauthenticated call from a shared runner IP moments after a push, and a
release gate that goes red on a network blip stops being read. If the
`visibility` field says `public` but the anonymous fetch still fails, the job
says so specifically rather than telling you to set a flag that is already
set.

After changing it, re-run the publish for that tag:

```bash
gh workflow run docker-publish.yml --field tag=vX.Y.Z
```

The same command publishes an older release again. Do not add `--ref` with the
old tag: that runs the old copy of the workflow, and the copies in v0.2.133 to
v0.2.164 move `latest` back to the release they publish.

### Windows code signing (Authenticode)

`freenet.exe` and `fdev.exe` are Authenticode-signed in
`build-x86_64-windows` via [Azure Artifact
Signing](https://learn.microsoft.com/azure/artifact-signing/), on release tags
and on manual `workflow_dispatch` only (routine main-push builds are not
signed, and can never become a release because `attach-to-release` is
tag-gated). Signing sits between the smoke test and the `upload-artifact`
steps, so `SHA256SUMS.txt` — generated later in `attach-to-release` from the
downloaded artifacts — covers the signed bytes.

Signing `freenet.exe` covers the installer, uninstaller, tray, service wrapper
and updater at once: on Windows they are all the same self-contained binary.
`fdev.exe` is signed because `installer::run_install` downloads it from the
GitHub release at install time.

Expected signer subject:

```
CN=Freenet Project Inc, O=Freenet Project Inc, L=Austin, S=Texas, C=US
```

**Unlike every other secret in the table above, this path is fail-closed.** The
`Verify signatures` step runs `Get-AuthenticodeSignature` on the runner and
throws if a binary is unsigned, invalid, missing its RFC3161 timestamp, or
**signed by a publisher other than `CN=Freenet Project Inc`**. That last check
matters because `Valid` on its own only means "chains to a trusted root and is
timestamped" — it says nothing about who signed it, so without an explicit
subject assertion a binary signed by a different certificate profile would pass. A
broken Azure configuration therefore fails `build-x86_64-windows`, and because
`attach-to-release` needs that job, the release stops as a draft rather than
shipping unsigned binaries. That is deliberate — but it means Azure-side
breakage is a release-blocking failure, not a warning.

Authentication is OIDC federation (`azure/login@v3`), so there is no client
secret and no exportable key: the Artifact Signing key lives in Microsoft's
HSM and never leaves it. The three `AZURE_*` values are identifiers, stored as
secrets only by convention. The federated credential in Entra is pinned to the
subject `repo:freenet/freenet-core:environment:release`, which is why the job
declares `environment: release` and `permissions: id-token: write`. **Those
three lines are load-bearing for authentication — do not "simplify" them.**

Note that adding required reviewers to the `release` environment would pause
*every* `Build and Cross-Compile` run, including main-push builds, since the
Windows job is not itself gated to tags.

The RFC3161 timestamp is not optional: Artifact Signing certificates are
short-lived (~3 days), so without a countersigned timestamp every release
binary would stop validating almost immediately.

To verify a published asset from Linux or macOS (no Windows machine needed).
Fetch the Microsoft root and verify against it — that root alone is enough, so
this works the same on both platforms:

```bash
# Linux: apt install osslsigncode    macOS: brew install osslsigncode
curl -o msroot.crt \
  "https://www.microsoft.com/pkiops/certs/microsoft%20identity%20verification%20root%20certificate%20authority%202020.crt"
openssl x509 -inform DER -in msroot.crt -out msroot.pem

osslsigncode verify -in freenet.exe -CAfile msroot.pem -TSA-CAfile msroot.pem
```

Expect, on a good binary:

```
Current message digest    : <hash>
Calculated message digest : <hash>      # must MATCH — this is the integrity check
Signature verification: ok
Timestamp Server Signature verification: ok
Number of verified signatures: 1
Succeeded
```

plus the signer subject above.

**Pass `-TSA-CAfile` as well as `-CAfile`, and do not skip it.** With `-CAfile`
alone the command still prints `Succeeded` and exits 0 — but the timestamp
chain was NOT verified, and the only sign of that is a
`Timestamp Server Signature verification: failed` line further up the output.
Given the three-day signing certificate below, the countersignature is the part
that matters most, so a check that silently skips it is close to no check at
all. Measured behaviour against a real signed artifact:

| Invocation | Signature | Timestamp | Prints |
|---|---|---|---|
| no CA arguments | failed | failed | `Failed` (exit 1) |
| `-CAfile msroot.pem` | ok | **failed** | `Succeeded` (exit 0) |
| `-CAfile msroot.pem -TSA-CAfile msroot.pem` | ok | ok | `Succeeded` (exit 0) |

The bare form fails because the Microsoft Identity Verification Root CA 2020 is
not in a typical Linux or macOS trust store, so no chain can be built. That is
a local trust-store artifact, not a problem with the signature — but it means
**a bare `osslsigncode verify` reports `failed` on a perfectly good binary**,
which is exactly the wrong impression to give someone checking a release.

**The signing certificate is valid for about 3 days** (a real example:
`notBefore Aug 24 15:22:28 2026`, `notAfter Aug 27 15:22:28 2026`). That is
normal for Artifact Signing and is exactly why the RFC3161 countersignature is
mandatory — the timestamp is what keeps already-shipped binaries validating
after the certificate expires.

SmartScreen reputation is per-publisher and accrues over downloads, so expect
the download warning to soften rather than vanish on the first signed release.
Observing that requires a Windows machine and does not gate anything.

`RELEASE_PAT` is a personal access token with `repo` (Contents, Pull
requests, Metadata) and `workflow` scopes. See AGENTS.md → "Release Workflow
& RELEASE_PAT" for the full rationale (GITHUB_TOKEN suppresses
workflow-triggering events as an anti-recursion safeguard, so PAT is
required for the cascade to fire automatically).

### Wire-gated feature floors (one-time, per feature)

Some features that add a new wire variant are version-gated: a node only sends
the new variant to peers whose negotiated protocol version is at or above a
hardcoded floor, so older peers never receive a variant they can't deserialize
(they'd drop the connection). Most such variants are added to `NetMessageV1`,
but **not all** — `GATEWAY_ACK_VERSION_MIN_VERSION` below gates a
`SymmetricMessagePayload` variant on the transport handshake instead, so do not
scan for `NetMessageV1` alone when checking which floors apply. When you cut the release that
**first** ships such a feature, set its floor to **exactly that release
version**, then leave it frozen — do NOT bump it on later releases (raising it
above the first-shipping version would silently stop sending to fully-capable
peers).

Current wire-gated floors:

- `SUMMARY_FIRST_PUT_MIN_VERSION` in `crates/core/src/node/network_bridge/p2p_protoc.rs`
  (summary-first PUT probe/dispatch variants, #4642 step 3-bis).

  Set to **`(0, 2, 95)`** and FROZEN — the release that first shipped the
  `PutMsg::ProbeRequest` / `ProbeResponse` / `ProbeReconcile` variants together
  with their handler.

- `HASH_FIRST_SUMMARIES_MIN_VERSION` in the same file (hash-first InterestSync
  summary exchange, #4965).

  Set to **`(0, 2, 116)`**, the release intended to first ship the
  `InterestMessage::SummaryDigests` / `SummaryRequest` variants and their
  handlers.

  **This one is guarded by a marker, not by a manual check.** Alongside the
  floor there is `HASH_FIRST_SHIPPED_IN: Option<(u8, u8, u16)>` (now
  `Some((0, 2, 116))` — the feature shipped; this paragraph previously said
  "currently `None`" and had gone stale). The test
  `connection_manager.rs::hash_first_floor_tracks_the_shipping_release`
  asserts:

  - while the marker is `None`, the floor must stay **strictly above**
    `CARGO_PKG_VERSION`;
  - once it is `Some(v)`, `v` must **equal** the floor and be at or below the
    crate version.

  So the moment a release bump raises `Cargo.toml` to the floor's value, that
  test fails and the releaser must consciously choose:

  - **this release carries hash-first** → set
    `HASH_FIRST_SHIPPED_IN = Some(HASH_FIRST_SUMMARIES_MIN_VERSION)` and freeze
    both; or
  - **it does not** → raise `HASH_FIRST_SUMMARIES_MIN_VERSION` to the release
    that will.

  Why a marker rather than the manual check used above: at this project's
  cadence (five releases in four days at the time of writing) a floor naming
  "the next release" goes stale silently. If 0.2.116 ships *without* the
  feature, peers on the real 0.2.116 satisfy the floor while carrying no
  `SummaryDigests` variant index — they cannot decode it, and the connection is
  closed, presenting as fleet-wide transport churn during the 0-4h staggered
  rollout. The marker makes that state fail a test instead of reaching users.

  `hash_first_floor_stays_above_every_release_without_the_variants` is kept as
  a companion: it catches the floor being *lowered*, which the marker test does
  not.

- `ANTI_ENTROPY_DIGEST_MIN_VERSION` in
  `crates/core/src/node/network_bridge/p2p_protoc.rs` (digest-first
  `NeighborHosting` and `InterestSync` heartbeats, #5157).

  Set to **`(0, 2, 168)`** and FROZEN (shipping `NeighborHostingMessage::HostingStateDigestRequest` /
  `HostingStateUnchanged` and `InterestMessage::InterestsDigest` / `InterestsRequest`
  in `v0.2.168`).

  Guarded by the marker `ANTI_ENTROPY_DIGEST_SHIPPED_IN: Option<(u8, u8, u16)>`
  (set to `Some((0, 2, 168))`), checked by
  `connection_manager.rs::anti_entropy_digest_floor_tracks_the_shipping_release`.

  `anti_entropy_digest_floor_stays_above_every_release_without_the_variants` is
  the companion catching the floor being lowered onto a pre-variant release.

- `HASH_BEFORE_STREAM_MIN_VERSION` in
  `crates/core/src/node/network_bridge/p2p_protoc.rs` (hash-before-send
  `UpdateMsg::OfferState` / `UpdateMsg::OfferResponse` for full-state
  broadcasts at or above `OFFER_STATE_MIN_SIZE` (8 KiB) or above
  `streaming_threshold`).

  Set to **`(0, 2, 168)`** and FROZEN (shipping `UpdateMsg::OfferState` and
  `UpdateMsg::OfferResponse` in `v0.2.168`).

  Guarded by the marker `HASH_BEFORE_STREAM_SHIPPED_IN: Option<(u8, u8, u16)>`
  (set to `Some((0, 2, 168))`), checked by
  `connection_manager.rs::hash_before_stream_floor_tracks_the_shipping_release`.

  `hash_before_stream_floor_stays_above_every_release_without_the_variants` is
  the companion catching the floor being lowered onto a pre-variant release.

- `WIRE_ZSTD_MIN_VERSION` in
  `crates/core/src/transport/wire_compression.rs` (transparent zstd wire
  compression for `NetMessage` envelopes `>= 1200` bytes and QUIC
  `FrameKind::StreamZstd` caller-named streams).

  Set to **`(0, 2, 169)`**, the release that first shipped `[1, 0, 0, 0]`
  zstd-compressed `NetMessage` decoding and QUIC `FrameKind::StreamZstd`
  decoding.

  Guarded by the marker `WIRE_ZSTD_SHIPPED_IN: Option<(u8, u8, u16)>`
  (set to `Some((0, 2, 169))`: 0.2.169 shipped wire zstd), checked by
  `wire_compression.rs::wire_zstd_floor_tracks_the_shipping_release`. When a
  release bump raises `Cargo.toml` to `(0, 2, 169)`, that test fails until the
  releaser explicitly chooses:

  - **this release carries wire zstd** -> set
    `WIRE_ZSTD_SHIPPED_IN = Some((0, 2, 169))` and freeze both; or
  - **it does not** -> raise `WIRE_ZSTD_MIN_VERSION` to the release that will.

  `wire_zstd_floor_stays_above_every_release_without_the_variants` is the
  companion catching the floor being lowered onto a pre-variant release.

- `CODE_HASH_FIRST_MIN_VERSION` in
  `crates/core/src/node/network_bridge/p2p_protoc.rs` (code-hash-first GET and
  PUT, #5707: `GetMsg::ResponseCodeHash`, `ResponseCodeHashStreaming`,
  `FetchCode`, `CodeResponse`, `CodeResponseStreaming`, `PutMsg::RequestCodeHash`,
  and `PutMsg::NeedCode`).

  Set to **`(0, 2, 170)`**, the release that first shipped the appended
  `GetMsg` (indices 5..=9) and `PutMsg` (indices 9..=10) variants and their
  handlers (`v0.2.169` shipped from `023ddfb50` prior to `#6468`).

  Guarded by the marker `CODE_HASH_FIRST_SHIPPED_IN: Option<(u8, u8, u16)>`
  (set to `Some((0, 2, 170))`: 0.2.170 ships code-hash-first), checked by
  `connection_manager.rs::code_hash_first_floor_tracks_the_shipping_release`.
  When a release bump raises `Cargo.toml` to `(0, 2, 170)`, that test fails
  until the releaser explicitly chooses:

  - **this release carries code-hash-first** -> set
    `CODE_HASH_FIRST_SHIPPED_IN = Some((0, 2, 170))` and freeze both; or
  - **it does not** -> raise `CODE_HASH_FIRST_MIN_VERSION` to the release that
    will.

  `code_hash_first_floor_stays_above_every_release_without_the_variants` is the
  companion catching the floor being lowered onto a pre-variant release.

- `PLUMTREE_MIN_VERSION` in
  `crates/core/src/node/network_bridge/p2p_protoc.rs` (Plumtree eager/lazy
  broadcast tree pruning via `UpdateMsg::BroadcastPrune` and
  `UpdateMsg::BroadcastGraft`, indices 8 and 9).

  Set to **`(0, 2, 170)`**, the release that first shipped the variants
  (`v0.2.169` shipped from `023ddfb50` prior to `#6471`).

  Guarded by the marker `PLUMTREE_SHIPPED_IN: Option<(u8, u8, u16)>`
  (set to `Some((0, 2, 170))`: 0.2.170 ships Plumtree), checked by
  `connection_manager.rs::plumtree_floor_tracks_the_shipping_release`. When a
  release bump raises `Cargo.toml` to `(0, 2, 170)`, that test fails until the
  releaser explicitly chooses:

  - **this release carries Plumtree** -> set
    `PLUMTREE_SHIPPED_IN = Some((0, 2, 170))` and freeze both; or
  - **it does not** -> raise `PLUMTREE_MIN_VERSION` to the release that will.

  `plumtree_floor_stays_above_every_release_without_the_variants` is the
  companion catching the floor being lowered onto a pre-variant release.

- `STREAM_DELTA_MIN_VERSION` in
  `crates/core/src/node/network_bridge/p2p_protoc.rs` (streamed large broadcast
  deltas via `UpdateMsg::BroadcastToDeltaStreaming`, index 10).

  Set to **`(0, 2, 171)`**, the first release that shipped
  `UpdateMsg::BroadcastToDeltaStreaming`. Below this floor, a peer cannot decode
  variant index 10 and would close the connection; senders fall back to
  streaming full state (`FullLargeDeltaStreamed`) or inline `BroadcastTo[V2]`.

  Guarded by `STREAM_DELTA_SHIPPED_IN: Option<(u8, u8, u16)>` (set to
  `Some((0, 2, 171))`: 0.2.171 ships streamed large broadcast deltas), checked by
  `connection_manager.rs::stream_delta_floor_tracks_the_shipping_release`. When
  a release bump raises `Cargo.toml` to `(0, 2, 171)`, that test fails until the
  releaser explicitly chooses:

  - **this release carries streamed broadcast deltas** -> set
    `STREAM_DELTA_SHIPPED_IN = Some((0, 2, 171))` and freeze both; or
  - **it does not** -> raise `STREAM_DELTA_MIN_VERSION` to the release that will.

  `stream_delta_floor_stays_above_every_release_without_the_variants` is the
  companion catching the floor being lowered onto a pre-variant release.

- `DELTA_SUMMARY_DIGEST_MIN_VERSION` in
  `crates/core/src/node/network_bridge/p2p_protoc.rs` (inline deltas that name
  the sender's summary by digest, `UpdateMsg::BroadcastDeltaDigest`, index 11).

  Set to **`(1, 0, 4)`**, the next release: a prediction until it ships. Below
  this floor, a peer cannot decode variant index 11 and would close the
  connection; senders fall back to `BroadcastTo[V2]` with the full summary.

  Guarded by `DELTA_SUMMARY_DIGEST_SHIPPED_IN: Option<(u8, u8, u16)>` (now
  `None`), checked by
  `connection_manager.rs::delta_summary_digest_floor_tracks_the_shipping_release`.
  When a release bump raises `Cargo.toml` to the floor, that test fails until
  the releaser explicitly chooses:

  - **this release carries the variant** -> set
    `DELTA_SUMMARY_DIGEST_SHIPPED_IN = Some((1, 0, 4))` and freeze both; or
  - **it does not** -> raise `DELTA_SUMMARY_DIGEST_MIN_VERSION` to the release
    that will.

- `GATEWAY_ACK_VERSION_MIN_VERSION` in
  `crates/core/src/transport/connection_handler/version_cmp.rs` — **a different
  file and a different layer from the floors above** (version-carrying connection
  ack, #5161).

  Set to **`(0, 2, 120)`**, the release intended to first ship the
  `SymmetricMessagePayload::AckConnectionV2` variant.

  **Its failure mode is more severe than the others', so bias high if in
  doubt.** The floors above gate application messages: a peer that cannot
  decode one drops the connection. This one gates the connection ACK itself, so
  a peer that cannot decode it never completes the handshake at all — a floor
  set too low means every pre-floor node fails to connect to any upgraded
  gateway, and the release cascade upgrades the gateways FIRST.

  Guarded by a marker exactly like `HASH_FIRST_SHIPPED_IN`:
  `ACK_VERSION_SHIPPED_IN: Option<(u8, u8, u16)>`, now `Some((0, 2, 120))`
  (this feature shipped in 0.2.120), checked by
  `version_cmp.rs::ack_version_floor_tracks_the_shipping_release`. When a
  release bump raises `CARGO_PKG_VERSION` to a new floor, that test fails
  until the releaser consciously either sets
  `ACK_VERSION_SHIPPED_IN = Some(GATEWAY_ACK_VERSION_MIN_VERSION)` (this release
  carries it) or raises the floor (it does not).
  `ack_version_floor_stays_above_every_release_without_the_variants` is the
  companion that catches the floor being *lowered*.

  Note the emission gate reads the peer's version from the intro packet it just
  parsed, never from a cached value, so unlike the floors above there is no
  bootstrapping round-trip and no way for the decision to go stale against a
  peer that downgraded at a reused address.

- `UNTRACKED_ACK_NOOP_MIN_VERSION` in
  `crates/core/src/transport/peer_connection.rs` (fire-and-forget ack-only
  `NoOp`s, #5795). Not a new wire variant: it gates a RECEIVE-side decision,
  "stop acking this peer's NoOps", which is only safe once the peer no longer
  tracks them.

  Set to **`(0, 2, 142)`** and guarded by `UNTRACKED_ACK_NOOP_SHIPPED_IN`,
  which is ALREADY `Some((0, 2, 142))` (set in #5803 ahead of the release so
  the 0.2.142 bump PR stays green), checked by
  `ack_policy_tests::untracked_noop_floor_tracks_the_shipping_release`
  (`Some(v)` must equal the floor and be at most the next patch release;
  `None` requires the floor strictly above the crate version). **Releaser
  check:** confirm #5803's code is in the 0.2.142 tag. If it is not, raise BOTH
  constants to the release that carries it — nothing else will catch this.
  Failure mode of a floor that is too LOW: we ignore NoOps a pre-#5795 peer
  still tracks, and it retransmits each one up to `MAX_PACKET_RETRANSMITS`
  times. Bias high.
  `untracked_noop_floor_stays_above_every_release_that_tracks_noops` catches
  the floor being lowered.

- `REPAIRED_INDICES_MIN_VERSION` in
  `crates/core/src/operations/visited_peers.rs` (visited-peers bloom
  index repair, #5994). Not a wire variant and not a per-peer gate: peers mark
  the repaired bloom indices (a superset of the old ones) from this release on,
  and switch their CHECK to them only once this node's handshake floor
  (`min-compatible-version`) reaches it, because a filter mixes bits from every
  release on the path.

  Set to **`(0, 2, 151)`** and guarded by `REPAIRED_INDICES_SHIPPED_IN`,
  now `Some((0, 2, 151))` (the repaired marking shipped in 0.2.151), checked by
  `visited_peers::tests::repaired_indices_floor_tracks_the_shipping_release`.
  When the 0.2.151 bump fails that test, set the marker to
  `Some(REPAIRED_INDICES_MIN_VERSION)` if the release carries #5994's fix,
  otherwise raise the floor. Failure mode of a floor that is too LOW: once the
  handshake floor passes it, peers test bloom bits that the release just
  below never set, read visited peers as unvisited and route requests back to
  them. Bias high. If you raise it, move `LAST_RELEASE_WITHOUT` in
  `repaired_indices_floor_stays_above_every_release_without_it` (which catches
  the floor being lowered) to the release that lacked the fix. The repaired
  check took effect when `min-compatible-version` was raised to `0.2.157`
  (`REPAIRED_CHECK_FLOOR_CONFIRMED = true`); see "Check what the raise switches
  on" below.

- `BROADCAST_TARGET_LIST_MIN_VERSION` in
  `crates/core/src/node/network_bridge/p2p_protoc.rs` — the originator target
  list on contract broadcasts (#5147).

  Set to **`(0, 2, 120)`**, the release intended to first ship the
  `UpdateMsg::BroadcastToV2` / `BroadcastToStreamingV2` variants.

  Same failure mode as the three application-message floors above, and it is
  worth stating concretely because it is easy to read as merely a lost
  optimisation: a peer at or above the floor that does **not** carry the code
  receives a variant index it has no arm for, `decode_msg` fails, and the
  connection is CLOSED rather than degraded. Across the 0-4h staggered rollout
  that presents as fleet-wide transport churn, not as a feature that quietly
  did nothing.

  Guarded by a marker exactly like `HASH_FIRST_SHIPPED_IN`:
  `BROADCAST_TARGET_LIST_SHIPPED_IN: Option<(u8, u8, u16)>`, now
  `Some((0, 2, 120))` (this feature shipped in 0.2.120), checked by
  `connection_manager.rs::broadcast_target_list_floor_tracks_the_shipping_release`.
  When a release bump raises `CARGO_PKG_VERSION` to a new floor, that test
  fails until the releaser consciously either sets
  `BROADCAST_TARGET_LIST_SHIPPED_IN = Some(BROADCAST_TARGET_LIST_MIN_VERSION)`
  (this release carries it) or raises the floor (it does not).
  `broadcast_target_list_floor_stays_above_every_release_without_the_variants`
  is the companion that catches the floor being *lowered*.

  **Know the one way to resolve that red test wrongly.** The `Some(..)` arm
  asserts `shipped == floor && floor <= current`. Setting the marker to
  `Some((0, 2, 120))` when the code did NOT land in 0.2.120 satisfies both
  clauses and goes green — so the marker records a claim no test can check.
  If the feature slips to a later release, RAISE THE FLOOR; do not set the
  marker to make the test pass.

  **This floor DEPENDS on `GATEWAY_ACK_VERSION_MIN_VERSION` above and shares
  its target release.** Until the version-carrying ack ships, a node never
  learns its gateway's version, so this gate fails closed on every gateway link
  no matter what the gateway actually runs. If the two are ever separated, this
  one must not ship BEFORE that one, or it is inert on exactly the links that
  carry the most fan-out.

  Note also that a mis-set floor here is not symmetric with the others. Too low
  closes connections, as above. Too high does not merely lose an optimisation
  either — it is the *suppression* side that carries the risk, because a
  wrongly-suppressed peer waits for the ~5-minute interest heartbeat. Bias
  high, but understand that neither direction is free.

- `QUIC_UPGRADE_MIN_VERSION` in
  `crates/core/src/transport/symmetric_message.rs` (the QUIC upgrade control
  message `SymmetricMessagePayload::Upgrade`, #5940 step e1).

  Set to **`(0, 2, 149)`**, the release intended to first ship the decoder.
  The negotiation (e5a-5b) sends it only to peers that pass `may_send_upgrade`,
  which reads this floor, or in reply to one they sent. Guarded by
  `QUIC_UPGRADE_SHIPPED_IN`, checked by
  `symmetric_message.rs::upgrade_floor_tracks_the_shipping_release`. It is set
  to `Some((0, 2, 149))` ahead of the 0.2.149 cut, because the decoder (#5970)
  is on `main` and therefore in every tag from 0.2.149 on. If 0.2.149 is cut
  from a tree without #5970, that claim is false and the floor must be raised
  instead; nothing can detect that slip once the marker says `Some`. Bias HIGH: a peer at or below
  0.2.147 panics on a payload it cannot decode and 0.2.148 drops it, so a floor
  set too low lets a later sender crash old peers. The decoder MUST ship in a
  release before any release that sends the message.
  `upgrade_floor_stays_above_every_release_without_the_decoder` catches the
  floor being lowered.

- `QUIC_UPGRADE_NEGOTIATES_IN` in the same file (the first release that answers
  a QUIC upgrade `Offer`, #5940 step e5a).

  Frozen at **`(0, 2, 154)`**, the release that first ships the negotiation
  (e5a-5b), recorded in `QUIC_UPGRADE_NEGOTIATES_SHIPPED_IN`, checked by
  `symmetric_message.rs::negotiation_floor_tracks_the_shipping_release`. Too high
  only delays upgrades; too low makes offers to peers that ignore them, which
  time out and count against the upgrade success rate.
  `negotiation_floor_stays_above_every_release_that_ignores_an_offer` catches the
  floor being lowered. The simulation test
  `test_quic_shadow_real_version_offers_only_from_the_first_negotiating_release`
  requires real upgrades once the crate reaches 0.2.154, so raising the floor also
  means moving `QUIC_FIRST_NEGOTIATING_RELEASE` beside it.

- `QUIC_NATIVE_MIN_VERSION` in
  `crates/core/src/node/network_bridge/p2p_protoc.rs` (the QUIC-native connect
  offer and decision, the appended `ConnectMsg` wire variants `RequestNative`
  and `ResponseNative` at indices 5 and 6 of
  `operations/connect/wire.rs::ConnectMsgWire`, #5940).

  Set to **`(0, 2, 163)`**, the release that first ships the variants on the
  wire, and frozen there: `QUIC_NATIVE_SHIPPED_IN` is `Some((0, 2, 163))`,
  checked by
  `p2p_protoc::quic_native_floor_tests::quic_native_floor_tracks_the_shipping_release`
  (which accepts the marker one release ahead of the crate version, so it
  holds on 0.2.162 main and on 0.2.163). 0.2.157 to 0.2.162 carry the decoder
  but were cut with the floor raised past them, so they never emitted the
  native variants. In 0.2.163 every offer carries percent 0.
  A+ step 1 (0.2.164) sets `NATIVE_DIAL_READY` true and
  `QUIC_NATIVE_PERCENT` 25 and does not touch the floor. The floor release sets
  `QUIC_NATIVE_PERCENT` 100, `GATEWAY_NATIVE_JOIN_PERCENT` 100 and
  `GATEWAY_NATIVE_ADMISSION` true, also without touching the wire floor.
  Every gateway configured `transport-quic = "prefer"` (the default) admits
  unknown-source native joins from release day, marked in the index or not;
  a `shadow` or `off` gateway does not. The operator emergency lever for a
  quinn or rustls advisory is `transport-quic = "off"` in that gateway's
  config (no QUIC endpoint is built; the gateway serves UDP as before). It
  works only while UDP exists (`breaker::UDP_FALLBACK` is true); the
  UDP-removal release drops it. Reversing the constants for everyone takes a
  release. The
  acceptor decides on `min(offered, own)`, so a reversal takes effect for a
  pair once either the acceptor or the joiner has updated; there is no
  runtime kill switch. Do not raise the floor again unless the V2 layout
  itself has to change. Same failure mode as the
  application-message floors above: a peer at
  or above the floor without the decoder closes the connection on the variant,
  so bias high. Only `connect::wire::encode_for_peer`, at the one peer-bound
  serialize in `handle_peer_channel_message`, emits the variants; every other
  encode emits today's bytes.
  `quic_native_floor_stays_above_every_release_without_the_decoder` catches the
  floor being lowered.

- `QUIC_DATA_RAMP_START` (T0) and `QUIC_DATA_RAMP_RELEASE` in
  `crates/core/src/transport/quic/upgrade/policy.rs` (#5940): set for the
  0.2.158 ramp (#6224: T0 `1_794_796_200`, 2026-11-16 02:30 UTC, and
  `Some("0.2.158")`), and they stay set; only an emergency stop returns T0 to
  `None`. The reviewed PR for a QUIC data ramp release sets T0 to the planned
  publish time, in Unix seconds, and `QUIC_DATA_RAMP_RELEASE` to that release's
  version. `scripts/check_quic_data_ramp_t0.sh` then refuses a live cut of
  that version when the clock is more than 3 h from T0 either side (a dry run
  only warns). It runs at dispatch (release.yml's validate job), again in
  cross-compile.yml's attach-to-release job just before the crates.io publish
  and the un-draft (so "re-run failed jobs" checks the clock it publishes at),
  and in `scripts/release.sh` at its start and before each publish. What it
  measures is the publish time; nodes take the release over the 0-4 h
  auto-update stagger on top of it. Both constants stay set afterwards: a later
  version passes with a warning. A version that would ship the ramp unchecked
  fails closed: one before `QUIC_DATA_RAMP_RELEASE`, one that skips it while
  the tree has not reached it (an auto-bump past a taken number), one cut
  while `v<QUIC_DATA_RAMP_RELEASE>` is not a published (non-draft) GitHub
  release, GitHub's latest release is before it, or `freenet` at that version
  is not on crates.io, or any of these gives no clear answer (the ramp
  release's bump merged but its publish or un-draft failed or was cancelled,
  or "latest" stayed pinned to an older build; nodes update from GitHub's
  latest release, so a crates.io publish alone did not reach them), or one
  cut more than 3 h
  before T0, and T0 set with no ramp release named. The check reads the
  GitHub API with `GH_TOKEN` (the workflow token in CI, `gh auth token`
  locally) when it has one. Cut the ramp release with `--field version=X.Y.Z` set to
  `QUIC_DATA_RAMP_RELEASE`, not the auto-bump. If that version is already
  taken, change the constant in the same reviewed PR as T0. A later re-ramp
  must set a new T0 and a new `QUIC_DATA_RAMP_RELEASE` together: a new T0 with
  a stale release name is not caught when the cut comes more than 3 h after
  the new T0. If the publish slips more than about 3 h past T0, re-set T0 in a
  new reviewed PR before publishing.

  Which check guards which side. The dispatch check (release.yml) reads the
  tree before the version bump, so it is the one that sees a cut version
  skipping or preceding the ramp release. At the tag the tree is already the
  cut version, so the attach-to-release check sees only the clock and the
  publication of the ramp release, not a skip. One case neither sees at cut
  time: `QUIC_DATA_RAMP_RELEASE` naming a version that ships before the ramp
  PR merges. CI covers it: `scripts/check_quic_data_ramp_t0_test.sh` fails a
  tree where T0 is more than 3 h away and `QUIC_DATA_RAMP_RELEASE` is not
  above the `crates/core` version. The same test requires each state the
  constants pass through to pass CI, including the emergency stop (T0 back to
  `None` with the release left named: a later version passes, the named one is
  refused). A stop taken before the ramp release ships leaves the next
  auto-bump equal to the named version, which is then refused: cut another
  version, or set `QUIC_DATA_RAMP_RELEASE` to `None` in the stop PR.

  The attach-to-release check reads the version from the tag and accepts only
  `X.Y.Z`. A pre-release tag (`v0.2.157-rc1`) exits 2 there and stops the
  publish. The project tags no pre-releases; one would need the check taught
  its form first.

- `QUIC_DATA_PERCENT` in `crates/core/src/transport/quic/upgrade/policy.rs` (the
  share of pairs that carry data on QUIC, #5940). It stays at its value unless
  this release is a rollout step (0, 5, 25, 100), changed in its own PR. That PR also edits the expectations that pin 0:
  `assert_eq!(QUIC_DATA_PERCENT, 0, ...)` in `policy.rs` and the
  `quic-data-release-share` case in `simulation_integration.rs`.

- `QUIC_DATA_RAMP_START` in `crates/core/src/transport/quic/upgrade/policy.rs`
  (#5940): when the QUIC data ramp starts, in Unix seconds, or `None` (no pair
  carries data). It is set for the 0.2.158 ramp (#6224) and stays set; only an
  emergency stop returns it to `None`. For a ramp release, a small reviewed PR
  sets it to the planned publish time (T0) just before the soak, and it stays set
  afterwards: from T0 the share of pairs carrying data is 5% for 6 h, then rises
  to 25% at 12 h and 100% at 24 h, and stays at 100% (see "Data slice" in
  `.claude/rules/transport.md`). T0 is fixed in the binary, so a publish later
  than T0 starts every node that updates part-way along the curve: a node that
  updates 12 h after T0 starts at 25%, and one that updates 24 h or more after
  T0 starts at 100%, skipping the ramp. **If the publish slips more than about
  3 h past T0, re-set T0 in a new reviewed PR before publishing.** The same PR
  sets `QUIC_DATA_RAMP_RELEASE` (see the entry above for the release-time check). A node whose
  clock reads before T0 gets 5%. The soak runs before T0, so it exercises only
  the 5% share. That PR also updates the expectations that read the
  constant: the `quic-data-release-share` case in `simulation_integration.rs`;
  in `policy.rs` the tests that branch on `QUIC_DATA_RAMP_START`
  (`own_caps_needs_prefer_and_the_peer_in_the_slice` asserts "no ramp, no
  data" only while it is `None`; `startup_reports_prefer_and_max_paths`
  expects a different line once it is set); and in `driver/tests.rs` the
  `RECYCLES` expectation, which reads the production constant. Run the
  `transport::quic::upgrade` tests with T0 set before the PR merges, so each
  branch that only runs then has run.

  Release notes. The release that sets T0 must say in its notes that `prefer`
  nodes, which is every node on any platform that did not set `transport-quic`,
  start carrying data with a growing share of their pairs. A release cut from
  main between the ramp code (#6138) and the T0 PR (0.2.157 was one) also
  changed something: it made `prefer` the default on Linux, macOS and Windows,
  at a share of 0. Its nodes then behave as shadow nodes (no pair carries
  data, no path is recycled), but its notes should still say that the default
  mode changed.

  Reading the ramp: each node logs at INFO when its share enters a new band
  ("QUIC data: this node offers data to this share of its pairs", with
  `data_percent`; at 0% it logs "offers data to none of its pairs"). With no
  ramp start and `QUIC_DATA_PERCENT` at 0 (before the ramp, or after an
  emergency stop), a `prefer` node logs at startup that it has no data share
  and keeps every pair's data on UDP. In telemetry, `quic_enabled_data_paths` and
  `quic_live_data_paths` count paths carrying data, the
  `quic_close_sent_recycle_for_data` / `quic_close_received_recycle_for_data`
  counts are paths recycled to take data as the share reaches them (expected,
  not a fault), and the `quic_loss_rate_*` families give per-path loss over
  every path. The loss of the paths that carry data alone is in
  `quic_carrying_loss_rate_*` (live), `quic_carrying_ended_loss_rate_*` (ended),
  `quic_carried_packets_sent` / `quic_carried_packets_lost`, and
  `quic_carried_paths_ended_below_floor`; read these, not the all-path
  families, to judge data on QUIC. Two known sources of noise: a recycle whose
  close frame is lost reaches the peer as a lost connection, so it counts as a
  charged fallback (`quic_fallback_reset`) instead of a recycle; and a backward
  step of a node's wall clock lowers its share, after which the step forward
  can turn a pair's bit on a second time and recycle it again.

  Emergency stop: a parked release, built and soaked before the ramp release is
  cut, is published through the normal auto-update stagger (0 to 4 h). It
  restores the pre-ramp state with two changes, and needs both. It sets
  `QUIC_DATA_RAMP_START` back to `None` and keeps `QUIC_DATA_PERCENT` at 0
  (both: with no ramp start the fixed share applies), which gives every
  `prefer` node a share of 0, so none of its pairs carries data; only a node
  that set `quic-data-percent` keeps a share.
  `the_constants_are_in_a_shape_a_release_ships` fails a build whose default
  mode is not `prefer` unless both are so, on every platform.
  The stop release also changes `QuicMode::default_mode` back to 0.2.156's
  per-platform shape: shadow on Linux and macOS, off on Windows and on every
  other platform. `default_mode` is `prefer` everywhere in the tree, so that
  change goes with an edit of `the_default_mode_is_prefer` (in
  `transport/quic/tests.rs`), which would otherwise fail; there is no compile
  guard on the default, so the stop release needs no extra step to build. An
  emergency release should only go back to states the field has run, and
  every release through 0.2.156 ran those. So a Linux or macOS node that did
  not set `transport-quic` keeps its endpoint with shadow paths (off would
  tear down every endpoint mid-incident), and a node on any other platform
  turns QUIC off (the default is read, never written to `config.toml`). A node that set
  `transport-quic = "prefer"` itself stays in prefer at a share of 0, which
  acts as shadow on the wire.
  A node takes either change only when it restarts into the release (an
  auto-update restarts it, 0 to 4 h after publish). Until then its paths with
  data keep carrying data: a path with data is never rechecked.
  Per-path fallback to UDP needs no release.

When a NEW wire-gated feature first ships (not this one), set its floor to
**exactly that release version** and freeze it, as described above.

## Dry run

`gh workflow run release.yml --field dry_run=true` rehearses a cut without
making one. `ship_sha` is optional in a dry run and defaults to the dispatch
commit; pass it to rehearse the exact commit you mean to ship. It resolves the
version and the ship commit, commits the bump on top of the ship commit on the
runner, and runs the checkout verifier and `cargo publish -p freenet --dry-run`
against that commit in a read-only `dry_run_rehearsal` job. It prints the
branch a live run would push and an approximate changelog. It pushes no
branch, opens no PR, and creates no tag or release.

The ship-commit checks (on `main`, contains the previous release's ship
commit) only warn in a dry run, so a dry run dispatched from a feature branch
to rehearse a `release.yml` change still runs to the end. A live run refuses
on them.

Every mutating step is gated on the single `needs.validate.outputs.live`
value and refuses in its own script when that is not `true`. No step that
runs in a dry run is passed `RELEASE_PAT`. The only job that runs in a dry run
holding a write-capable token is the bump job (`update_versions`), and the
only step given that token is its checkout, which uses it to fetch and
persists nothing. `validate` is read-only (it reads Actions runs and PRs for
the live pre-flight below), `summary` has no permissions, and
the rehearsal job is read-only. A presence test such as
`secrets.RELEASE_PAT != ''` passes no credential and is allowed. Rule Lint's
`.github/scripts/check_release_dry_run.py` and the CI self-test
`scripts/release_dry_run_test.sh` fail a PR that breaks any of that (#5936).

Caveats:

- **Only from a ref that contains #5939** (the fix for #5936). The workflow
  file comes from the ref you dispatch. Before that fix a "dry run" pushed
  the branch and auto-merged the bump PR, so `--ref` pointing at an older tag
  or branch still does.
- **It does not exercise the live-only half:** the `CARGO_REGISTRY_TOKEN`
  presence check, the pre-flight below, the release-branch push and the wait
  for its CI (`wait_for_ci`, `scripts/wait_for_release_ci.sh`), GitHub's
  generated release notes, the tag push
  and the release creation, and everything the tag triggers in
  `cross-compile.yml` (binaries, Gate A, the crates.io publish). A green dry
  run says the bump and the packaging are sound, not that a cut will ship.
- Whether a dry run needs the pre-cut preconditions is decided by the
  `freenet:release` skill, not here.

## Live pre-flight

For a new MAJOR version, run the next-major rehearsal first (see
[Rehearsing a major version bump](#rehearsing-a-major-version-bump)).

Before asking for approval of a release, run
`scripts/rustsec-watch.sh list <ship_sha>` and triage what it prints
([security-advisories.md](security-advisories.md#before-every-release)). The
pipeline does not do this: its log is public.

A live run's `validate` job runs `scripts/check_release_preflight.sh` before
anything is created, and refuses when:

- **another `release.yml` run is queued or in progress** (a dry run counts; a
  run stuck waiting counts too, so cancel it), or **a legacy version-bump PR is
  open** (head `release/v*` or title `build: release`, from the older
  `scripts/release.sh` flow; see `scripts/RELEASE_RECOVERY.md` Step 1). An
  open `release-sync/v*` merge-back PR does not block a cut. It does not check for a
  previous tag's still-running `cross-compile.yml` run; the `freenet:release`
  skill's P0 still does;
- **tag `vX.Y.Z` already exists**, or **freenet X.Y.Z is already on crates.io**
  (an unreadable answer refuses too);
- **X.Y.Z is not above `crates/core/Cargo.toml` at the ship commit**, or **not
  above the latest published release**. The second matters because `main`'s
  version lags a release until its merge-back PR lands, so a ship commit can
  still say an older version than what is already out.
  Always pass the version explicitly, as the `freenet:release` skill does;
- **another release is unfinished**: a `vY` tag, or a `release/vY` branch
  with no tag yet, for a Y above the latest published release and other
  than X.Y.Z. Finish that release, or abandon it by deleting its tag and
  branch, and its draft too so a later re-cut does not meet it
  (`scripts/RELEASE_RECOVERY.md`, "Cleaning up release branches").
  X.Y.Z's own branch is exempt on purpose: a same-version re-cut reuses it
  (`update_versions` replaces it), and its tag must be gone first. Drafts are
  not checked here (`validate`'s read-only token is not shown them); every
  cut pushes its tag before its draft, and `create_release`'s tag step
  refuses, before pushing the tag, a same-version draft older than its own
  run. That refusal comes after the release branch's CI wait, so delete a
  stale draft before dispatching.

"The latest published release" is always the highest-semver published,
non-prerelease release (`scripts/release_lib.sh`), never GitHub's
`/releases/latest` marker, which can be moved by hand and which a recovery
un-draft of an older tag deliberately leaves alone.

Before it, `scripts/resolve_release_ship.sh` refuses a live run with no
`ship_sha`, a `ship_sha` that is not a full SHA, not on `main`, that does not
contain the previous release's ship commit (the latest published tag's commit
if that is on `main`, else its first parent, which is the previous
`ship_sha`), or whose tree predates this flow (no `release-sync.yml`, or a
`ci.yml` push trigger without `release/v*`; see "Which tree runs what"). It
also picks fdev's version: one patch above the highest of fdev at `ship_sha`,
fdev at the highest-version release TAG (drafts and unfinished cuts
included), and fdev's newest version on crates.io, so neither a cut made
before the previous merge-back landed nor one made beside an unfinished
release reuses an fdev version. Every lookup fails closed.

Each of these used to fail later, after something had been created.

## What fires when

```
gh workflow run release.yml
    └─→ release.yml: validate   (resolves dry_run → outputs.live, checks
                                 ship_sha, live pre-flight)
    └─→ release.yml: update_versions
            └─→ checks out ship_sha, applies scripts/apply_version_bump.sh,
                refreshes the lockfiles, commits B (parent = ship_sha)
            └─→ dry run: prints what it would push and bundles B;
                dry_run_rehearsal then verifies and packages it. Of what
                follows, only the summary runs
            └─→ (live only) pushes branch release/vX.Y.Z at B (deleting
                an older release/vX.Y.Z first, so the push is a new branch)
                    └─→ ci.yml runs its FULL suite on the push (RELEASE_PAT)
    └─→ release.yml: wait_for_ci   (this and everything below: live only)
            └─→ checks B = ship_sha + version files only, then waits for
                ci.yml's push run on B to succeed with every required job
                passed -> RELEASE_SHA = B
                (everything below checks out that exact commit; see #5233)
    └─→ release.yml: verify_publishable
            └─→ cargo publish -p freenet --dry-run   (packaging check only —
                nothing is uploaded here; see the section below)
    └─→ release.yml: create_release
            └─→ refuses a same-version draft older than this run
            └─→ git tag -a vX.Y.Z; git push
                    └─→ tag push triggers cross-compile.yml
            └─→ gh release create --draft (release exists but draft)
    cross-compile.yml: matrix builds + DMG sign/notarize
    cross-compile.yml: attach-to-release
            └─→ uploads 16 artifacts
            └─→ Gate A: auto-update pre-flight   ← BLOCKING
            └─→ cargo publish freenet            ← IRREVERSIBLE, and the first
            └─→ cargo publish fdev                 irreversible step in the run
            └─→ gh release edit --draft=false  ← uses RELEASE_PAT
                    └─→ fires release.published event
                            └─→ gateway-update.yml fires
                                    └─→ POST /update to nova (HTTPS)
                            └─→ release-announce.yml fires
                                    └─→ Matrix message
                                    └─→ POST /announce/river to nova
                                            └─→ nova runs riverctl locally
                            └─→ docker-publish.yml fires
                                    └─→ ghcr.io/freenet/freenet-core image
                            └─→ release-sync.yml fires (merge-back)
                                    └─→ PR "build: sync main to X.Y.Z after
                                        release" on release-sync/vX.Y.Z,
                                        auto-merge through the queue
```

The un-draft makes the release latest only when it is the highest published
non-prerelease version; an older tag un-drafted during a recovery stays
non-latest, so nodes are not pointed back at it. On a release event,
release-announce.yml likewise skips a prerelease or a release older than one
already published, while a manual `workflow_dispatch` always posts. Gate B
(the self-update canary) is skipped for such a non-latest un-draft: nodes follow
`/releases/latest`, so there is no transition to check.

## Which tree runs what

`release.yml` itself, and every script it runs, come from the ref you
dispatch (normally `main`). Everything after the tag does not:
`cross-compile.yml` runs on the tag push, and `release-announce.yml`,
`gateway-update.yml`, `docker-publish.yml` and `release-sync.yml` run on
`release: published`, and GitHub runs all of them from the TAG's tree, which is
`ship_sha` plus the version bump. The push CI on `release/vX` likewise runs `ci.yml` as it is at
`ship_sha`. So a release ships with the cascade and the CI gate of its own
`ship_sha`, and a fix to those workflows reaches a release only once
`ship_sha` contains it. `validate` refuses a `ship_sha` that predates this flow
for exactly that reason.

### First release under this flow

- `ship_sha` contains the release-tooling audit (#6361) and this flow (#6362);
  `validate` refuses one that does not carry `release-sync.yml` and the
  `release/v*` push trigger.
- `RELEASE_PAT` is set and current. The release-branch push, the tag push and
  the merge-back PR all need it; `release-sync.yml` refuses without it.
- The `freenet:release` skill passes `ship_sha` (the soaked commit) to the
  dispatch, and the soak-marker hook keys on that `ship_sha`, not on
  `origin/main`. Both live outside this repo.
- The previous release was cut with the PR flow, so its tag is on `main`;
  `validate` then takes the tag's commit itself as the previous ship commit.
  `main` already carries that version, so pick the next one.

## Merge-back

The release commit lives only on `release/vX.Y.Z` and its tag, so `main`'s
version files do not change during a cut. `release-sync.yml` brings them up
when the release is **published** (`release: published`, or
`gh workflow run release-sync.yml --field version=X.Y.Z` by hand). It runs
`scripts/release_sync.sh`, which:

- does nothing when `main`'s `crates/core` version is already X.Y.Z or above
  (a later release synced first);
- otherwise regenerates the bump on the CURRENT `main` with the same
  `scripts/apply_version_bump.sh` that `release.yml` uses (fdev's version is
  read from the tag's tree), refreshes the lockfiles, and force-pushes branch
  `release-sync/vX.Y.Z`. Regenerating rather than cherry-picking means it
  cannot conflict, and a re-run simply rebuilds the branch on the `main` it
  now sees;
- opens `build: sync main to X.Y.Z after release` (or reuses the open one)
  and enables auto-merge. The title must not start with `build: release`,
  which ci.yml's merge-group tiering still treats as a release entry;
- closes open `release-sync/v*` PRs for lower versions as superseded, and
  does nothing (closing its own PR) when a sync PR for a HIGHER version is
  already open. Syncs for different versions run in separate concurrency
  groups, so a newer one is never cancelled while an older one runs; the
  superseding pass runs again after the PR is opened, so of two overlapping
  syncs the lower one ends up closed;
- refuses, with an error, when `RELEASE_PAT` is not configured: a PR opened
  with `GITHUB_TOKEN` would get no CI and could never merge.

It fires on publish, not on the tag, so a cut blocked at Gate A never moves
`main` to a version that did not ship. Until the sync PR merges, `main`'s
`Cargo.toml` says the previous version. That is expected; the pre-flight and
fdev selection above account for it. Tags are no longer on `main`'s
first-parent history (`git log main` shows no `vX.Y.Z` decorations; `git log
vX.Y.Z` works), and nothing in the repo uses `git describe`.

## How to monitor

- **All in one place**:
  <https://github.com/freenet/freenet-core/actions> — release.yml,
  cross-compile.yml, gateway-update.yml, release-announce.yml,
  docker-publish.yml and release-sync.yml runs all show up here in rough
  chronological order.
- **Gateway versions**:
  - `curl https://nova.locut.us/release-agent/version`
- **Release-branch CI**:
  `gh run list --repo freenet/freenet-core --workflow ci.yml --branch release/vX.Y.Z`.
- **Merge-back PR** (after publish):
  `gh pr list --repo freenet/freenet-core --search "build: sync main to"` —
  normally one per release, merged within the queue's usual time.
- **crates.io propagation**:
  <https://crates.io/crates/freenet> and <https://crates.io/crates/fdev>.

## What to do when something fails

The workflow's failure annotations point to the broken step. The most common
failure modes seen so far:

### `wait_for_ci` failed

Nothing has been tagged and `main` is untouched. The annotation says which:

- **ci.yml failed on the release commit.** The run is linked. A real failure
  means the ship commit is not releasable: fix it on `main` through a normal
  PR, soak the new commit, and dispatch again with the new `ship_sha` (the same
  version is fine; the release branch is replaced). A failure you have
  shown is not caused by the commit (a runner outage) can be re-run in the
  ci.yml run, then `gh run rerun --failed <RELEASE_RUN_ID>` re-runs
  `wait_for_ci`, which picks up the newest run on B.
- **No CI run appeared.** The push was made without RELEASE_PAT, or ci.yml no
  longer triggers on `release/v*`. Fix that, then re-dispatch.
- **A required job did not pass although the run succeeded.** A ci.yml `if:`
  skipped part of the release gate. That is a ci.yml bug; do not tag around
  it. `scripts/wait_for_release_ci_test.sh` should have caught it.
- **The release commit is not ship_sha + version files.** Something other
  than `update_versions` moved `release/vX.Y.Z`. Find out what before
  re-dispatching.
- **Timeout** (75 min). Check the ci.yml run; re-run the failed job once it
  concludes.

### `Check sampled C code for instructions above baseline x86-64` failed

Do not publish that build. It fails in one of two ways, and
`scripts/check-x86-64-baseline.sh` explains both in its header:

- **`uses instructions above baseline`:** the C compiler built for a newer CPU
  than we support, as happened in 0.2.152, whose binaries crashed on every CPU
  without AVX2. Check the job's `runs-on`, its `CFLAGS_*` variables and the
  compiler in the log.
- **`no symbol matches`:** a dependency update renamed or removed a sampled
  function, or the release profile now strips symbols. Replace the name in
  `DEFAULT_SENTINELS`.

### `Assert the binaries do not need the Visual C++ runtime` failed

Do not publish that build: on a Windows PC without the Visual C++ runtime it
does not start, as happened up to 1.0.3. The message names the DLLs.
`scripts/check-windows-crt-imports.sh` explains the check in its header. Look
for a change to `CARGO_TARGET_X86_64_PC_WINDOWS_MSVC_RUSTFLAGS` in
`build-x86_64-windows`, another source of rustflags that overrides it, or a new
dependency that links a prebuilt library.

### A bad build has already been published

To stop a bad build that has already been published from reaching more nodes,
mark the previous release as latest with `gh release edit <tag> --latest`.
Without `--force`, nodes and gateways only move to a strictly newer version, so
this does not downgrade anyone. It does not change the Docker `latest` tag. The
next release takes the marker back automatically. Re-running the bad build's
`attach-to-release` job leaves the marker where you put it. The exception is
v1.0.0 and older: a tag runs its own copy of the workflow, and theirs marks the
highest version latest again, so do not re-run those.

### `verify_publishable` failed

This job only runs `cargo publish -p freenet --dry-run`, so a failure here is a
packaging problem, not a registry one: most often an `include_str!` /
`include_bytes!` path pointing outside the crate (#4240), which `cargo publish`
catches and an ordinary `cargo build` does not. Nothing has been uploaded and
no tag exists yet. Fix it on `main` and re-run the release.

### Known gap: `fdev` has no packaging pre-flight

`verify_publishable` checks **`freenet` only**. `fdev` is not dry-run anywhere in
the pipeline, so an `fdev`-specific packaging break (the #4240 class) is now
discovered at the very last and most expensive step: after the tag, ~30-60
minutes of cross-compilation and macOS notarization, and Gate A.

This is a deliberate, accepted cost, not an oversight — and it is worth being
explicit that it is the same "fail at the expensive moment" shape this pipeline
otherwise works to avoid. It is tolerated only because every alternative is
worse:

- `cargo publish -p fdev --dry-run` **cannot work** before `freenet` is
  published. `crates/fdev/Cargo.toml` carries
  `freenet = { path = "../core", version = "X.Y.Z" }`, so packaging `fdev`
  strips the path and the verification build resolves `freenet` from the
  registry — at a version that does not exist yet. It would fail every release
  for a reason that is not a bug.
- `--no-verify` would let it run, but skips the verification build, which is the
  step that actually catches the #4240 class. That is a check that cannot fail —
  the shape this repo keeps having to remove.
- A `[patch.crates-io]` override pointing `freenet` at the local path would make
  the dry run resolve. **`.claude/rules/git-workflow.md` explicitly forbids this
  pattern**, having been burned by it: patches are not inherited by nested
  workspaces, CI cannot resolve path deps on a fresh checkout, and it leaves a
  pre-merge cleanup step behind. Not worth it for a pre-flight.

The blast radius is bounded: `freenet` is already published by the time `fdev`
is attempted, so an `fdev` failure leaves a recoverable partial publish, and an
`attach-to-release` re-run skips `freenet` and retries `fdev` alone (see the
section below). If an `fdev` packaging break ever actually happens, the cheapest
fix is a CI job running `cargo package -p fdev --no-verify` on PRs touching
`crates/fdev/` — catching manifest and include-path errors, though not
compile-time ones.

### `Publish crates to crates.io` failed (in cross-compile.yml)

If it failed with "please provide a non-empty token" or similar, the
`CARGO_REGISTRY_TOKEN` secret is missing or invalid. Update the secret, then
re-run the `attach-to-release` job: the step skips any version already on
crates.io, so a re-run is safe and keeps the publish ahead of the undraft.

If a single crate failed mid-publish (e.g. `fdev` failed but `freenet`
succeeded), the same re-run handles it — `freenet` is skipped as already
published and `fdev` is retried. Publishing by hand is a last resort; see
`scripts/RELEASE_RECOVERY.md` Step 4, and un-draft only after confirming
Gate A passed.

### The crates.io publish is downstream of Gate A

This is deliberate and it is the fix for the 0.2.124 loss. The publish used to
run in `release.yml`, before the tag was even pushed, so the one step in a
release that can never be undone happened before the gate that decides whether
to ship at all. When Gate A blocked v0.2.124 its crates were already permanent
on crates.io, the release could only ever stay a draft, and 0.2.125 had to be
cut in its place.

Now a Gate A block costs a **tag**, which is deletable. Delete the tag and the
draft, fix, re-cut on the corrected commit — but check first whether **that
exact version** is already on crates.io, because if it is, the version is spent
and you cut the next patch instead:

```bash
# 200 = published, 404 = not published. ANY other code is UNKNOWN, not "no".
# The -A is load-bearing: crates.io answers 403 without a descriptive
# User-Agent, and because 403 has a JSON body, a `| jq -e '.version.num'` form
# exits 0 and prints "not published" for EVERY version -- silently turning this
# check into the exact hazard described below.
curl -sS -o /dev/null -w '%{http_code}\n' -A 'freenet-release-driver' \
  --max-time 30 --retry 3 --retry-all-errors \
  https://crates.io/api/v1/crates/freenet/X.Y.Z
```

**Not `cargo search`.** This is the one decision where it gives the wrong answer
in the dangerous direction: it reports only a crate's NEWEST version and reads
the search index, which lags the registry, so it can answer "not published"
about a version that IS published — and acting on that means re-tagging a spent
version, which is the unrecoverable 0.2.124 state this whole ordering exists to
prevent.

The rule, since `cargo search` is still correct in other places and should not
be purged: **`cargo search` may only answer questions about the NEWEST
version.** Asking "is the newest published version X?" is fine (that is what
`release.sh`'s version-comparison guard does). Asking "is version X published?"
is not.

`scripts/release_canary_wiring_test.sh` pins this ordering — the publish must
sit between the canary and the undraft, and `release.yml` must contain no
non-dry-run `cargo publish` — because moving it back would otherwise be
invisible to every test in the repo.

### `create_release` failed

**"Stale release vX.Y.Z"**: a release for this version, created before this
run started, already exists: a draft left by an earlier cut. The tag step
refuses before pushing, so cross-compile.yml has not started (the release
branch's CI wait has already been spent; delete stale drafts before
dispatching next time). Check crates.io
(`scripts/RELEASE_RECOVERY.md`), delete the draft
(`gh release delete vX.Y.Z --yes`), and re-run the job.

Otherwise, the most likely cause: tag push failed because git identity wasn't configured on
the runner. Fixed by [PR #4135] — if it recurs, check that the
`Create and push tag` step still has `git config user.name` /
`git config user.email`.

To unblock manually:

Tag the **release commit**, not `main`. The release is cut from one pinned
commit, the tip of `release/vX.Y.Z` that `wait_for_ci` passed, and `main` never
contains it (that is #5233; tagging `main` reintroduces exactly the bug the
pipeline now prevents). The run's `wait_for_ci` log names it:

```bash
# "✅ ci.yml passed on <sha> with every required job" in wait_for_ci's log.
RELEASE_SHA=<that sha>
# It must still be the branch tip, and carry the version.
git ls-remote origin refs/heads/release/vX.Y.Z
git fetch origin "$RELEASE_SHA"
git show "$RELEASE_SHA:crates/core/Cargo.toml" | grep '^version'

git tag -a vX.Y.Z "$RELEASE_SHA" -m "Release vX.Y.Z"
git push origin vX.Y.Z
gh release create vX.Y.Z --title "vX.Y.Z" \
    --notes "Release vX.Y.Z (binaries attached by cross-compile workflow)" \
    --draft
```

`cross-compile.yml` will fire on the tag push and complete the cascade.

### Cascade didn't auto-fire after undraft

Symptom: release is published with all assets attached, but no
`Gateway Update`, `Release Announcements`, `Publish Docker Image` or
`Release sync` run shows up for it. All four start on `release.published`.

Root cause: `RELEASE_PAT` is missing or expired. The release was undrafted
using `GITHUB_TOKEN`, which suppresses `release.published`. Update
`RELEASE_PAT` first (`release-sync.yml` cannot open its PR without a working
one), then manually trigger all four:

```bash
gh workflow run gateway-update.yml --field version=X.Y.Z --field gateways=all
gh workflow run release-announce.yml --field version=X.Y.Z
gh workflow run docker-publish.yml --field tag=vX.Y.Z   # tag, with the leading v
gh workflow run release-sync.yml --field version=X.Y.Z
```

Do not add `--ref` with the release tag to the `docker-publish.yml` dispatch (see
"GHCR package visibility" above). If you skip that dispatch, the release gets no
Docker image; if you skip `release-sync.yml`, `main` keeps the previous version
number.

### One gateway didn't converge

The `Gateway Update` workflow polls `/version` for 120 s after the POST. It
now requires BOTH that the on-disk binary reports the new version AND that the
gateway service is actually `active` on it (the `service_active` field). So a
converge timeout now has two possible meanings:

- the binary never updated (download/swap failed), OR
- the binary swapped but the **service failed to restart** — this is the
  vega v0.2.71 case, where `/version` reported the new version while the
  gateway was down. Check `ssh <host> 'sudo systemctl status freenet-gateway'`
  (or `freenet-gateway-hector` on vega's secondary instance); a `failed`/
  `inactive` unit with the new binary on disk is this failure mode.

(Note: against a gateway running an OLD release-agent that predates the
`service_active` field, the workflow can no longer confirm the service is
running. As of #4492 it **fails closed** by default — the rollout step errors
at the deadline telling you to update that gateway's release-agent. The old
binary-only behaviour is available only via the explicit
`allow_binary_only_fallback=true` `workflow_dispatch` input, for a deliberate
rollout to a gateway you know runs an old agent. So on the normal
release-triggered path, a gateway with an outdated agent will fail the rollout
until its agent is upgraded.)

Recovery:

1. Check the agent's status: `ssh ian@<host> 'sudo systemctl status
   freenet-release-agent && sudo journalctl -u freenet-release-agent
   --since "10 min ago"'`
2. If the agent is fine but the service is down, restart it directly:
   `ssh ian@<host> 'sudo systemctl restart freenet-gateway'` (then confirm
   `systemctl is-active freenet-gateway`). If the script itself failed, check
   `sudo grep -E 'Release verification|Refusing to downgrade' /var/log/freenet-auto-update.log`
   first: a "Release verification FAILED" line means the download did not
   match the release's signed `SHA256SUMS.txt` (or the signature or manifest
   was missing), and the gateway deliberately stayed on its old binary. Gateway
   rollouts require a signed release; do not work around this, find out why
   the release's signature or checksums are wrong. Otherwise the manual fix is
   `ssh ian@<host> 'sudo /usr/local/bin/gateway-auto-update.sh --force'`.
3. Re-run the gateway-update workflow against just the failed gateway:
   `gh workflow run gateway-update.yml --field version=X.Y.Z --field
   gateways=nova`.

### River announcement failed but Matrix worked

Known issue tracked in [river#241]: the committed delegate/contract WASMs
have wasm-bindgen placeholders that make `riverctl message send` fail with
`unknown import: __wbindgen_placeholder__::__wbindgen_describe`. Until that
is fixed in the River repo, manually post to the Freenet Official room
from a working `riverctl` setup.

## Versioning

Standard semver. The workflow updates the version in:

- `crates/core/Cargo.toml` (freenet)
- `crates/fdev/Cargo.toml` (fdev: patch-bumped each release; freenet
  path-dep version matched)
- `crates/fdev/Cargo.toml` `[package.metadata.binstall].pkg-url` (rewritten
  to embed `vX.Y.Z` so `cargo binstall fdev` finds the freenet release
  artifact)

If you're bumping a major or minor version, double-check the binstall
URL rewrite (a regression test in `crates/fdev/tests/binstall_metadata.rs`
covers this).

### Reading telemetry after the opt-in (version adoption and release gates)

From 0.2.178 node telemetry is opt-in (#6516), so the records the project
collects come from a small, self-selected sample of nodes, not the whole
network. Two rules follow.

- **Version adoption comes from `gateway_joins`, not from fleet telemetry.**
  Count successful inbound handshakes by joiner version with
  `scripts/gateway_joins_below_floor.sh`, passing the release version as the
  floor (see "Before raising it" below). It counts every inbound handshake at
  the project gateways, whether or not the joiner reports telemetry. A share read
  from the telemetry sample describes the opted-in nodes only, and those nodes
  are not a random draw: they skew toward operators who read release notes. Use
  the sample's version share as a cross-check, never as the adoption number.
  The maintainers' adoption-shape alarm (`fleet_version_capture.py` in the
  `sanity/admin-scripts` repo, `nova/freenet/`) skips its +6h and stuck-cohort
  judgements when the snapshot holds fewer than 20 opted-in peers and says so,
  rather than raising or clearing an alarm from a handful of nodes.
- **Every telemetry gate states its n and refuses to judge below a minimum.**
  The maintainers' `release-health.py` prints the node count and GET terminal
  count per judged cohort and refuses (exit status 2, rate rows withheld) below
  20 nodes or 200 GET terminals, not counting our own nodes
  (`--min-nodes` / `--min-ops` change the limits, `--force-table` shows the
  table to look at, never to gate). `post-release-telemetry.py` does the same
  for its node count (`--min-nodes`; it has no GET count). Our own nodes (gw1,
  gw2, the hosted node, gw3, the lyra peer and the framework soak node) always
  opt in, so `release-health.py` also prints their GET and SUBSCRIBE success as
  a fixed control, and `post-release-telemetry.py` prints their own block
  figures: a drop in the sample that the control does not show is more likely a
  change in who reports than in the release. A gate that cannot judge is not a pass. Say so in the release report
  and fall back to the soak, the canaries and the gateways' own counters.

### The handshake floor (`min-compatible-version`)

`[package.metadata.freenet] min-compatible-version` in `crates/core/Cargo.toml`
is the oldest peer version a node will connect to. The check runs in both
directions. It is a different mechanism from the wire-gated feature floors
above: it refuses the connection outright, rather than deciding which message
variants a peer can receive.

`release.yml` ships the committed value unchanged, so raising it is its own
reviewed PR, never a side effect of a release. `scripts/release.sh` also
ships it unchanged and refuses `--min-compatible` (#5833). To raise it, change
`min-compatible-version` in `crates/core/Cargo.toml` in a PR that goes through
the checklist below; the next release from `main` ships it. `build.rs` requires
an `X.Y.Z` value no higher than the package version. A floor in the same
major.minor series is carried as a patch number (wire format 1). A floor in a different series (for example a
1.0.0 build keeping floor 0.2.N) uses wire format 2 and is accepted only if
its major is at most one below the package's, its minor is below 64, its
patch is below 256, and it is at least `0.2.157` (`FORMAT_2_BRIDGE_MIN_FLOOR`,
the first release that decodes wire format 2); `build.rs` fails the build
otherwise. Releases before the version-floor bridge (0.2.156 and earlier)
cannot read format 2: they reject such a peer and take the update path, so a
cross-series floor only becomes safe once the bridge release is on the fleet.

Raise it only when required by compatibility or network health: either to cut
off versions that cannot rejoin by themselves (such as 0.2.120 and 0.2.121,
which cannot detect updates, #5221) or to establish a protocol-bridge floor once
the fleet has moved past it (such as 0.2.157, `FORMAT_2_BRIDGE_MIN_FLOOR`,
which 1.0.0 with wire format 2 requires; that raise is done and
`min-compatible-version` is 0.2.157, so this procedure serves later raises).
Set it to the lowest release that satisfies the requirement, and no higher.

Before raising it:

- **Count what it cuts.** It is a single threshold, so it also refuses every
  older release. Count the peers below the new value from the gateways'
  `gateway_joins` record, not from fleet telemetry: node telemetry is opt-in
  from 0.2.178 (#6516), so the peers a floor cuts off are the ones least likely to
  report. `gateway_joins` is a field of the hourly `join_versions` event (#5940,
  `crates/core/src/transport/join_versions.rs`). Because telemetry is opt-in,
  project gateways, canaries, and soak nodes must explicitly set
  `--telemetry-enabled` (or `FREENET_TELEMETRY_ENABLED=true`) in their service
  units so `gateway_joins` and baseline metrics keep arriving. Each gateway counts every
  successful inbound handshake by the joiner's version, whether or not the
  joiner has telemetry on, and uploads the counts once an hour (the project
  gateways report at about :39 and :49 past the hour, so a window shorter than
  an hour or two can miss them). Run it on nova with the project gateways as the
  only reporters. Pass the log files as arguments, with `sudo` in front, rather
  than piping them in: a failed read is then an error, where a pipe from `cat`
  looks like an empty input.

  The newest data is in the collector's raw logs. Name `logs.jsonl` first: if
  the collector rotates it during the read, the open file is still read to the
  end, and the rotated copy is not on the list. Then re-run `ls` on the
  directory afterwards and add any `logs-*.jsonl` newer than your list.

  ```bash
  sudo nice -n 19 ionice -c3 scripts/gateway_joins_below_floor.sh \
      --reporter 5.9.111.215:31337 --reporter 173.231.20.210:31338 <new-floor> \
      /mnt/media/freenet-telemetry/logs.jsonl /mnt/media/freenet-telemetry/logs-*.jsonl
  ```

  The raw logs hold about 35 hours (21 rotated files of about 5 GB, about 70 GB
  a day); reading them all takes on the order of an hour at this priority. Run
  the commands from the repository root, in bash (in fish an unmatched glob is
  an error). The shadow archive keeps `join_versions` longer, but it is young:
  it holds `join_versions` only from the `shadow-2026-12-10T19-58-54.655` file
  onward (admin 7ef0482), so at first it is shorter than the raw logs, and it
  grows by about 12 files a day. Each `shadow-*.jsonl.gz` is about 20 MB, covers
  one rotated raw file (an hour or two), and reads in about 2.4 seconds, so a
  week is about 3.5 minutes. The script decompresses gzip input (detected by its
  first two bytes). Replace the date glob below with the range you want:

  ```bash
  sudo nice -n 19 scripts/gateway_joins_below_floor.sh \
      --reporter 5.9.111.215:31337 --reporter 173.231.20.210:31338 <new-floor> \
      /mnt/media/freenet-telemetry-shadow/shadow-2026-12-1*.jsonl.gz
  ```

  Archived records carry the OTLP `resource` (and so the reporter's version)
  only in files extracted after admin 614fdc8 (2026-12-10 23:05 UTC); as of
  2026-12-10 no archived file does. A record without it cannot have its `older`
  and `newer` resolved: they stay in the unresolved lines, and a floor inside a
  gateway's window then reads as unresolved rather than as below. The flat
  with-`resource` path is tested only on fixtures until such files exist. The
  two sources overlap in time; use one at a time, or the same handshakes count
  twice. An archive file is written under a `.tmp` name and renamed when
  complete, so a half-written file never matches the glob.

  Read the output in this order:

  - **Is there data?** The script exits 3 and prints `NO_DATA` when it finds no
    valid `gateway_joins` cells. That means no data (a failed read, a collector
    gap, gateways with telemetry off, a `--reporter` that matches nothing, or
    only empty `gateway_joins`), not zero peers below the floor. Do not raise a
    floor on it.
  - **How much time does it cover?** The `span` row is the first and last event
    time observed. Each event covers the hour before its timestamp, so the data
    begins up to an hour before the first `span` time. Check the span against
    what you meant to cover.
  - **Who reported?** One `reporter` row per `peer_id` and `service.version`,
    with the number of records. Any node can upload a `join_versions` event with
    any `gateway_joins` and any `peer_id`: the `peer_id` is self-declared, so
    `--reporter` is not authentication. It matches the address after the `@`
    exactly, which only narrows the input to the addresses you name; a forged
    upload that claims one of them passes. Safeguards that remain: the script
    rejects cells that are not a whole number from 0 to `--max-cell` (default
    100000) or `"<5"` and counts them (`skipped_invalid_cells`, which also
    counts a transport value that is not an object); it warns on stderr, and
    shows `duplicate_reporter_hours`, when one address has more than one record
    in the same clock hour (a gateway reports once an hour). It also rejects
    what the emitter cannot produce and counts it: a transport other than
    `legacy_intro` or `native`, more than 67 labels in a transport, a label that
    is not a canonical X.Y.Z (no leading zeros, no trailing newline), an exact
    label outside the reporter's window (its own series back 31 patches, or an
    earlier series) when the reporter's version is known, a raw collector record
    whose `service.version` is missing or not X.Y.Z (only a flat archive record
    may lack it), a reporter's total for one clock hour above `--max-hour-total`
    (default 50000: the largest real gateway hour in the archive since 2026-12-10
    is 1253, so this is about 40 times that; the cap bounds label multiplication
    but does not make a forged record small next to a short window, since a
    forgery just under it can still move the share of a two-hour window from
    about 1% to about 90%), a timestamp before `join_versions`
    shipped (2026-11-12, #6199) or more than 5 minutes ahead of the clock, and
    unparseable lines. Records with the same address, `peer_id`, time and body (a retried
    upload batch, or the same record read from a raw log and an archive file)
    count once; an archive record from before the extractor kept
    `service.version` has none (`?`), which matches any version, while two
    differing known versions are kept as a duplicate hour. Two different records
    from one address in one hour are a duplicate hour. The timestamp checks apply
    only to records inside the `--since-hours` window. With `--reporter`, any of `skipped_invalid_cells`,
    `skipped_records_bad_timestamp`, `skipped_records_bad_shape` or
    `duplicate_reporter_hours` above zero makes the script exit 4 after printing
    (checked before the no-data exit, so a record whose cells are all rejected
    is exit 4, not 3): the counts are then not the gateways' alone and must not
    be used. A
    `--reporter` that matched no record is warned about. These checks catch
    records a real gateway could not have written. Accepted limits, which the
    checks do not close because the `peer_id` is self-declared: a forgery that
    copies a real record's shape under a gateway's address; numeric cells of 1
    to 4, which the emitter writes as `"<5"` (the hour total still bounds them);
    and a raw record with no `service.version`, which the extractor stores as a
    flat record the script accepts, so it is rejected from the raw logs but passes
    from the archive. Treat a reporter row you do not recognise as a reason to
    look, not as data.
  - **The counts.** `below_floor_handshakes` is what the new floor would cut;
    `at_or_above_handshakes` is what it keeps; `below_share_of_handshakes` is
    the share cut, as a minimum and a maximum. The share leaves out `unknown`
    (joiners whose version the gateway did not learn). There is no fixed
    threshold: record the share in the PR, as the 0.2.157 raise did for active
    peers (96.24% already at or above it).

  How to read the counts:

  - **Handshakes, not nodes.** A node adds one handshake each time it joins a
    gateway, so a restart or a reconnect counts again. A version with many
    handshakes may be a few nodes that keep reconnecting. A node that stays
    connected for the whole window adds nothing, so zero handshakes for a
    version means no node of it rejoined in the window, not that none exists.
  - **The `"<5"` bucket.** A cell with 1 to 4 handshakes (one version, one
    gateway, one transport, one hour) is reported as `"<5"`. `min` counts such
    a cell as 1 and `max` as 4. Decide on `max`.
  - **`older` and `newer`.** `older` is outside the labelled windows (the
    reporter's own series back 31 patches, plus, when its floor is in an earlier
    series, that floor's series forward 31 patches); `newer` is above the
    reporter. The script resolves them from the reporter's own
    `service.version`. For a floor in the reporter's series at or above the
    start of its window, every `older` peer is below the floor, and every
    `newer` peer is at or above it when the floor is not above the reporter. A
    gateway that lags the floor (its version below the new floor) can see
    `newer` peers that are below it, and a floor below the reporter's window
    can sit inside `older`; those stay in `unresolved_older_handshakes` and
    `unresolved_newer_handshakes`, which the share's minimum and maximum
    treat as either side. If they are large, work out which side they fall on
    before raising the floor.
  - **Only peers that can join today.** A gateway refuses a joiner below its
    own floor in the handshake, before the join is counted
    (`connection_handler.rs`, the `is_compatible` check precedes
    `record_gateway_join`), so `gateway_joins` shows nothing below the floor
    the reporting gateway runs. Those peers are already cut off. A gateway still
    on an older release has an older floor and does count them. The count
    therefore answers the question for a new floor at or above the current one.

  Blind spots: only joins through the gateways you filtered to are counted. A
  node that bootstraps only through a third-party gateway, or that has not
  rejoined in the span, is invisible. Anyone who completes handshakes with a
  gateway can inflate its counts under a version of their choosing, so a small
  count of an odd version is not evidence of a real peer population. The
  procedure also needs the project gateways to keep telemetry on: the reporter
  does not start when `telemetry.enabled` is false
  (`spawn_join_versions_reporter_if_enabled`), so the opt-in change in #6516
  (0.2.178) must leave the gateways' telemetry on, or this count disappears.

  Optional cross-checks, not inputs to the decision: the `neighbours` field of
  the same event (live connections by version, reported only by nodes with
  telemetry on, but it includes peers whose own telemetry is off), and fleet
  telemetry for peers that do report. If either disagrees with `gateway_joins`,
  say so in the PR that raises the floor.
- **Tell the affected operators.** Announce the change to their operators
  with the release. A refused node whose update check works starts a normal
  auto-update. A node that cannot detect updates (0.2.120/0.2.121) updates
  itself only once it has no connections left, through its supervisor's
  `freenet update`. Until then, its operator has to run `freenet update` by
  hand.
- **Expect a gradual effect.** Peers still on older releases keep accepting
  the refused versions until they update, so the refusal reaches the whole
  network only as the release spreads.
- **Check what the raise switches on.** Verify whether raising the floor crosses
  any floor-gated behavior switch. For example, crossing
  `REPAIRED_INDICES_MIN_VERSION` (`0.2.151`) switches visited-peers lookups to
  the repaired bloom indices (confirmed via `REPAIRED_CHECK_FLOOR_CONFIRMED =
  true` when `min-compatible-version` was raised to `0.2.157`; enforced by
  `visited_peers::tests::repaired_check_is_a_decision_not_a_side_effect`).

### Rehearsing a major version bump

Before cutting a new major version, dispatch
`.github/workflows/next-major-rehearsal.yml` by hand on the commit you will
ship and wait for it to pass. `workflow_dispatch` takes a branch or tag, not a
SHA: if `main` is at the ship commit, use
`gh workflow run next-major-rehearsal.yml --ref main`; otherwise push a branch
at the ship commit and pass that. Confirm the run tested the right commit with
`gh run list --workflow next-major-rehearsal.yml --event workflow_dispatch --branch <ref> --limit 5 --json headSha,status,conclusion`
(a branch that has moved since the dispatch needs a new run).
It applies the next major version with the floor left in the current series
and runs the freenet library, binary and version-checking integration tests,
fdev's tests, and the version-sensitive simulations at that version. Nothing
else tests that tree before the cut's own `release/vX.0.0` push. A scheduled
run that finds the floor more than one major behind the next version (which
`build.rs` refuses) skips with a warning and still shows green, so do not rely
on the latest scheduled run; a manual dispatch fails in that case.

## Rollback

The release-agent refuses downgrades by design (`X.Y.Z < installed` returns
403). To recover from a botched release, cut a new patch with the fix,
through the `freenet:release` skill. Its preconditions still apply to a
fix-forward release.

For a serious regression that needs immediate rollback, the operator path
for nova's gateway (gw1) is this command, run against the previous good version:

```bash
ssh ian@nova 'sudo gateway-auto-update.sh --force --target-version vX.Y.Z --allow-downgrade'
```

The script refuses any downgrade without `--allow-downgrade` (even with
`--force`, which only permits reinstalling the same version), and refuses that
flag when sudo reports the caller as the release-agent account; the agent
itself answers 403 to a downgrade. The rolled-back release is still
signature-checked.

### Rolling back gw2 (vega)

Stop its timer first, or it installs the bad release again. Never leave out the
two variables: the script would then change the standby copy of gw1 on vega.

```bash
sudo systemctl disable --now freenet-gw2-update.timer
sudo systemctl stop freenet-gw2-update.service
sudo env SERVICE_NAME=freenet-gw2 INSTALL_PATH=/opt/freenet-gw2/freenet \
    /opt/freenet-gw2/gateway-auto-update.sh --force \
    --target-version vX.Y.Z --allow-downgrade
sudo systemctl enable freenet-gw2
```

When a good newer release is out:
`sudo systemctl enable --now freenet-gw2-update.timer`.

### Rolling back gw3 (lyra)

The nova command does not touch gw3 (`gw3.freenet.org:31336`, one of the
compiled-in fallback gateways in `crates/core/src/config.rs`), so a fleet
rollback is not finished until gw3 is rolled back too. gw3 runs on lyra as the
system unit `freenet-gateway-3.service`, with no release-agent and no
`gateway-auto-update.sh`. It runs the same `/home/ian/.local/bin/freenet`
binary as lyra's ordinary peer (`freenet.service`) and is
`PartOf=freenet.service`. The peer's own auto-updater (`freenet update` in its
`ExecStopPost`) installs each release, and gw3 restarts with the peer. The
updater cannot install an older version, so roll back by hand.

Run this from nova. `BAD` is the release being rolled back and `GOOD` the
previous good one, both as bare `X.Y.Z` versions (replace the example
values); the script refuses unless `GOOD` is older than `BAD`. lyra may run
either: if it has not updated to `BAD` yet, the script only pins `BAD`, with
both units stopped so an update cannot slip in. The script changes nothing
until `GOOD` has downloaded, verified, and reported the right version. Once
it has stopped the units, any failure or signal starts both units again on
whichever binary is in place, and says so if starting them fails. The script
needs passwordless sudo on lyra (it checks first). The whole script is parsed
before anything runs, so a dropped connection cannot run half of it. lyra's
login shell is fish, so the script is piped to `bash` rather than typed at the
prompt.

```bash
ssh ian@lyra env BAD=0.2.179 GOOD=0.2.178 bash -euo pipefail -s <<'EOF'
main() {
  semver='^[0-9]+\.[0-9]+\.[0-9]+$'
  [[ $BAD =~ $semver && $GOOD =~ $semver && $BAD != "$GOOD" ]] ||
    { echo "use two different bare versions such as 0.2.178" >&2; exit 1; }
  [ "$(printf '%s\n' "$BAD" "$GOOD" | sort -V | head -1)" = "$GOOD" ] ||
    { echo "GOOD ($GOOD) must be older than BAD ($BAD)" >&2; exit 1; }
  bin=~/.local/bin/freenet state=~/.local/state/freenet
  units=(freenet.service freenet-gateway-3.service)
  ver() { "$1" --version | grep -oE '[0-9]+\.[0-9]+\.[0-9]+(-[A-Za-z0-9.]+)?' | head -1; }
  cur=$(ver "$bin")
  [ "$cur" = "$BAD" ] || [ "$cur" = "$GOOD" ] ||
    { echo "lyra runs $cur, neither $BAD nor $GOOD" >&2; exit 1; }
  [ -d "$state" ] && [ -w "$state" ] || { echo "$state is not writable" >&2; exit 1; }
  sudo -n true || { echo "needs passwordless sudo on lyra" >&2; exit 1; }
  stopped=0
  d=$(mktemp -d)
  trap cleanup EXIT
  trap 'exit 1' HUP INT TERM
  trap '' PIPE
  cd "$d"

  # 1. Stage and verify the previous good release. Nothing is replaced yet.
  base=https://github.com/freenet/freenet-core/releases/download/v$GOOD
  for f in SHA256SUMS.txt SHA256SUMS.txt.sigset freenet-x86_64-unknown-linux-musl.tar.gz; do
    curl -fsSL --proto =https --proto-redir =https --connect-timeout 20 \
      --max-time 300 -o "$f" "$base/$f"
  done
  "$bin" verify-release . --expect release   # the signed manifest
  sha256sum -c --ignore-missing SHA256SUMS.txt # the archive against it
  tar -xzf freenet-x86_64-unknown-linux-musl.tar.gz
  chmod +x freenet
  got=$(ver ./freenet)
  [ "$got" = "$GOOD" ] || { echo "archive reports $got, not $GOOD" >&2; exit 1; }
  install -m 755 freenet "$bin.rollback"

  # 2. Stop both nodes. The stop waits for the peer's ExecStopPost updater,
  #    so no update is in flight while the pin and the binary change.
  stopped=1
  sudo -n systemctl stop "${units[@]}"
  if pgrep -u "$(id -u)" -f '[f]reenet update' >/dev/null; then
    echo "an updater is still running; re-run when it has finished" >&2; exit 1
  elif [ $? -gt 1 ]; then
    exit 1
  fi

  # 3. Pin the bad release. Swap in the good one if lyra runs BAD by now.
  pin=$(mktemp "$state/known_bad_version.XXXXXX")
  echo "$BAD" > "$pin"
  mv -fT "$pin" "$state/known_bad_version"
  [ "$(cat "$state/known_bad_version")" = "$BAD" ]
  cur=$(ver "$bin")
  if [ "$cur" = "$BAD" ]; then
    if [ ! -e "$bin.bad-$BAD" ]; then
      cp -p "$bin" "$bin.bad-$BAD.part"
      mv -fT "$bin.bad-$BAD.part" "$bin.bad-$BAD"
    fi
    mv -fT "$bin.rollback" "$bin"
  elif [ "$cur" != "$GOOD" ]; then
    echo "lyra now runs $cur; not swapping" >&2; exit 1
  fi

  # 4. Start both units, then check them for up to two minutes.
  start_units
  stopped=0
  sleep 30
  for _ in $(seq 18); do
    check && break
    sleep 5
  done
  check || { echo "$why; see journalctl -u freenet-gateway-3" >&2; exit 1; }
  echo "lyra runs $GOOD with $BAD pinned"
}
check() {
  local u pid exe
  [ "$(ver "$bin")" = "$GOOD" ] || { why="$bin is no longer $GOOD"; return 1; }
  for u in freenet freenet-gateway-3; do
    systemctl is-active --quiet "$u" || { why="$u is not active"; return 1; }
    pid=$(systemctl show -p MainPID --value "$u")
    [ "$pid" -gt 0 ] || { why="$u has no main process"; return 1; }
    exe=$(readlink -f "/proc/$pid/exe") || { why="$u exited"; return 1; }
    [ "$exe" = "$(readlink -f "$bin")" ] || { why="$u runs $exe"; return 1; }
  done
  pid=$(systemctl show -p MainPID --value freenet-gateway-3)
  ss -Hlunp 'sport = :31336' | grep "pid=$pid," >/dev/null ||
    { why="gw3 is not listening on UDP 31336"; return 1; }
}
start_units() {
  sudo -n systemctl reset-failed "${units[@]}" || true
  sudo -n systemctl start "${units[@]}"
}
cleanup() {
  trap '' HUP INT TERM
  if [ "$stopped" = 1 ]; then
    if start_units; then
      echo "rollback failed; started both units again" >&2 || true
    else
      echo "rollback failed and both units are DOWN; start them by hand" >&2 || true
    fi
  fi
  cd /; rm -rf "$d" "$bin.rollback" ${pin:+"$pin"} "$bin.bad-$BAD.part"
}
main
exit
EOF
```

If the session is lost after the stop and the units stay down, start them by
hand:

```bash
ssh ian@lyra 'sudo systemctl reset-failed freenet.service freenet-gateway-3.service; sudo systemctl start freenet.service freenet-gateway-3.service'
```

The pin (`known_bad_version`, the file the crash-loop rollback in
`crates/core/src/bin/commands/rollback.rs` writes) stops every later unforced
update from reinstalling `BAD`; `freenet update --force` ignores it. It
matches one exact version, so a fix-forward release still installs, and
installing it normally clears the pin (best effort). Once the fix is out,
check that `~/.local/state/freenet/known_bad_version` is gone.

The archive's `freenet` has no execute bit, hence the `chmod` and
`install -m 755`. The version check stops an older archive re-uploaded under
the wrong tag, as in `gateway-auto-update.sh`. `verify-release` needs a release
that publishes `SHA256SUMS.txt.sigset` (v0.2.172 and later do). If the
previous release was signed with the recovery key set, use
`--expect recovery`. If the installed binary cannot run at all, the script
stops before changing anything; verify the files with a working `freenet`
elsewhere and do the same steps by hand. A manual swap writes no probation
marker, so crash-loop rollback does not guard the restored binary. The bad
binary is kept as `~/.local/bin/freenet.bad-X.Y.Z`. After the start, the
script checks for up to two minutes that both units run the restored binary
and gw3 listens on UDP 31336. If a check fails the units stay as they are for
inspection; read `journalctl -u freenet-gateway-3` (or `-u freenet`).

Roll back gw1 on nova first and let it come back before running this, so the
fallback gateways do not all restart at once.

## Skip mechanisms

`scripts/release.sh` (the legacy local release script) now refuses a live
cut, since its bump-PR flow no longer matches `release.yml`; only `--dry-run`
runs. It honors two env vars:

- `FREENET_RELEASE_SKIP_ANNOUNCEMENTS=1` — skip the local Matrix + River
  posts (the workflow handles them).
- `FREENET_RELEASE_SKIP_GATEWAY_SSH=1` — skip SSH-based gateway updates
  (the workflow handles them).

Set both if you ever need to run `release.sh` while the workflow is also in
play.

## Auto-update canary (#5222)

Auto-update was broken fleet-wide for **two consecutive releases** (v0.2.120
and v0.2.121) without anything noticing. #5104 made the node's release-tag
fetch return the tag verbatim (`v0.2.121`) and normalised it at only one of its
two consumers; the detection path kept the raw tag, `semver` parsing failed,
and every update was dropped with a `warn!`. ~1,100 nodes had to be told to run
`freenet update` by hand, because a broken updater cannot deliver its own fix.

Every signal we had was one-sided — the release built, published, installed and
ran. Two gates now close that, both driven by `scripts/auto-update-canary.sh`:

**Gate A — pre-flight, BLOCKING** (`attach-to-release` job in
`cross-compile.yml`, between asset upload and the crates.io publish). Boots the
binary that is about to ship and requires its updater to read GitHub's current
release tag. Runs while the release is still a draft and before anything has
been uploaded to crates.io, so a failure costs a deletable tag rather than a
stranded fleet or a spent version number. Adds about a minute.

**Gate B — self-update, post-publish** (`auto-update-selfupdate-canary` job).
Takes the *previous* release and requires it to detect this one, exit 42, and
self-replace via `freenet update`. This is the transition the fleet actually
makes. It cannot run earlier: the detection path is hardwired to GitHub's
`/releases/latest`, and a draft release does not appear there. A failure is
loud (red job plus a River dev-room message) but does not block, since the
release is already public by then.

Both assertions are deliberately **two-sided**: the `Startup update check
against GitHub` line must be PRESENT *and* there must be no
`Startup update check: failed to parse` warning (the marker stops at
`parse` so it covers the current-version arm as well as the latest-version
one). Absence of the error on its own
proves nothing — it is equally consistent with the check never running, which
is exactly what `--disable-auto-update` or a dirty build produces. The canary
also fails if the node under test has auto-update disabled at all, so
"the canary was silently turned off" is a red build rather than something
someone has to remember. (It had been forgotten: `framework`, the designated
real-NAT pre-release smoke peer, ran with `--disable-auto-update` for nine days
after a #5040 measurement window, which is why it never caught this.)

### What the gates do NOT cover

Worth knowing before you conclude "we have an auto-update canary, why didn't it
catch this?"

**Gate A proves exactly one chain: fetch → tag normalise → semver parse →
compare.** That is the #5221 break and nothing more. It does *not* exercise
signature verification, checksum-manifest matching, asset download, the binary
swap, the exit-42 supervisor plumbing, or crash-loop rollback. A release whose
*detection* works and whose *installer* is broken passes Gate A cleanly.

**Gate B does cover download, signature, checksum and swap — but it runs the
PREVIOUS release's binary**, because a node can only self-update *from*
something. So a break in the installer half of the binary you are shipping is
caught by Gate B one release later, when that binary becomes the previous one.
Gate B is also post-publish and non-blocking, so even then it reports rather
than stops.

**Neither gate runs on a slow link.** #5790 (an update download killed by
systemd's `TimeoutStopSec`, then an exit-42 restart loop) never showed on CI
because runners download the release in seconds. Since #5790 the node
downloads the release before it exits 42. Once the previous release does
that, Gate B requires its download to finish (`MARKER_STAGE_DONE`) and
`freenet update` to install from it (`MARKER_INSTALLED_STAGED`), so a staging
path that silently falls back to the stop-phase download is caught; it then
installs once more with no staged download, so the installer's own download
path stays covered. What no gate can show is the time budget itself.

Since #5799, a node that cannot fetch the release stays on its current version
instead of exiting 42, and retries after a cooldown. Once the previous release
contains that, a staging failure on the runner shows up in Gate B as a node
that never exited (the canary's deadline stops it) rather than as an exit 42
after a failed download. Gate B classifies both the same way: if the staging
failure line says GitHub rate-limited the runner, the result is UNVERIFIED
(exit 75, environmental, re-run the job), or exit 1 if a stale read came earlier
in the same run; any other staging failure is a failure.

**Gate A checks the COMPARISON in one direction only.** Since #5236 it checks
the version the node says it observed (`latest=`) against the tag
`releases/latest` actually resolves to, so a fetch or normaliser that returns
the wrong string is caught. Since #5340 it also asserts WHICH decision the
updater reached, which closes the half of the comparison Gate A is able to
exercise.

The half it closes. Gate A's subject is by construction NEWER than
`releases/latest` — the release it belongs to is still a draft — so a healthy
updater must find nothing newer and stay put. Anything else is a defect, and
the obvious reading of the failure is the wrong way round: inverting
`compare_versions_for_startup`'s `latest_ver > current_ver`
(`crates/core/src/bin/commands/auto_update.rs`) does not make the node quietly
do nothing. `latest < current` is TRUE for a Gate A run, so the node returns the
OLDER release, requests an update to it, and exits 42 — a self-downgrade, and a
supervisor loop that repeats it on every restart. Gate A used to report green on
that, because a trigger was one of the outcomes `assert_detection_healthy`
accepts. It now blocks on it, from two independent observers: a trigger line
appearing in the log, and `NODE_EXIT` being 42. (A healthy run has neither.)

The two are independent in the way that matters, and the exit-code observer is
what covers the log check's blind spot rather than merely duplicating it. If a
trigger site's wording drifts out of `MARKER_TRIGGERED_RE`, or the line is
dropped, the node logs no matched trigger *and* no completion line either —
`freenet.rs` returns as soon as it sends — so the log assertion can only report
INDETERMINATE. The exit-code observer is therefore evaluated whenever the log
assertion has not already found a definite fault, not only when it passed;
gating it on "passed" made it unreachable on exactly that input, which an
external review pass caught and reproduced.

The second observer is qualified — 42 is also `FATAL_LISTENER_EXIT_CODE`
(`crates/core/src/node/p2p_impl.rs`), which a healthy binary emits when its
network event listener dies or redb is poisoned, and the canary does not opt
into the distinct code 45. So an exit 42 whose node output carries one of those
`CRITICAL:` lines is classified environmental and retried rather than blocking
the release. (A healthy Gate A run ends at 143 — the canary SIGTERMs a node that
is still going — so a 42 at all means the node exited on its own.)

Gate A also blocks a `is_version_pinned_bad` / `is_version_install_gated` gate
(`crates/core/src/bin/commands/rollback.rs`) that matches when it should not:
the canary node has a fresh isolated HOME with no crash-loop pin and no
install-failure history, so that refusal has nothing it could legitimately
match, and a node that refuses every release it is offered is stranded as
thoroughly as one that cannot parse the tag. That check is worth having and is
close to unreachable on the normal path, which is not a contradiction — the node
only reaches the #4073 branch from inside
`if let Some(new_version) = startup_update_check(…)`, so entering it during a
draft-release run already requires an inverted comparator, and the trigger check
above would catch that first. Where it earns its keep is the older-binary arm
and Gate B.

The half it does not close, and cannot. A comparator that answers "nothing
newer" when something newer DOES exist is invisible on the normal path, because
on the normal path nothing newer exists. Gate A only asserts that direction when
it is genuinely running an older binary, which it detects by comparing the
shipping binary's `--version` against the resolved latest tag; it says which arm
it took in the job log. That arm is narrow, and narrower than it first looks:
`cross-compile.yml` sparse-checks-out the canary script at the tag it is gating,
so re-running an *older* release's workflow runs that tag's copy of the script,
which predates this check entirely. What is left is a hotfix branch cut on an
older line and tagged after a newer release has published, a re-run of a tag cut
after #5340 landed, and a manual `preflight` run. The conditional exists to stop
a blocking gate from failing those for being right, not because they are common.

If the two versions cannot be compared at all, Gate A skips the decision check
and the exit-code check with it, and emits a `::warning::` annotation saying so.
That is the one input that returns Gate A to its pre-#5340 strength while still
reporting green, so the `--version` output format is source-pinned in
`auto-update-canary_test.sh` — a change to it fails there rather than widening
that arm quietly.

What does cover the comparison in both directions is the Rust unit tests on
`compare_versions_for_startup` (same file, `mod tests`), which assert both
directions and the equal case. Gate B covers it end-to-end for real, but only
for the PREVIOUS release's binary.

**An orphaned node was observed once, and the pin cannot see it.** After a real
`preflight` returned, a `timeout 240 target/release/freenet network …` was still
alive about four minutes later, its workdir already deleted by the EXIT trap. It
did not reproduce: 0 leaks in 9 subsequent runs, so there is no known rate and
no mechanism. Lifecycle case 4 pins exactly this property, but against a bash
fake node with none of a real node's SIGTERM handling or graceful shutdown, so
the environment that test runs in cannot produce the fault — a green case 4 is
not evidence the leak is gone. If a canary run ever seems to hang or a later run
reports "the startup update check never ran" for no clear reason, check for a
stray `freenet network` process first; a leaked node holds its ports and burns
CPU, which is how this surfaced before (see the lifecycle test's case 2 notes).

**Gate B's own code is never executed by any test.** The two gaps above are
about what the gates cannot observe when they run. This one is about the tests
*behind* the gates, and it is worth stating separately because it is easy to
mistake a large green suite for coverage it does not have.

`scripts/auto-update-canary_test.sh` runs the canary's pure helpers against
fixtures and source-scrapes the rest. `cmd_selfupdate` — the whole of Gate B —
is never invoked, and neither is `resolve_expected_latest`. So nothing at any
level runs the previous release's tarball download, the extraction check, the
exit-42 assertion, `freenet update --quiet`, or the `awk '{print $3}'` field
split that reads the updated binary's version. Those run for the first time
during a real release, against a real GitHub.

What the suite does pin around that code is real, and the distinction matters
when reading a failure: the version gate that decides whether Gate B's equality
check arms is tested behaviourally (`prev_emits_latest_seen`), and the call
site that consumes it is pinned including its `if ` prefix, so neither a
negation nor a reworded call can disarm the gate silently. That is the decision
logic. The I/O sequence it guards has no test.

Practical consequence: a Gate B failure is more likely to be the canary's own
plumbing than the fleet's updater, and it is non-blocking either way. Read the
job log before concluding anything about auto-update. Closing this needs a
runtime test with a stubbed release archive; it is a known gap, deliberately
deferred, not an oversight.

Net: the installer half of a shipping binary has no blocking gate, and its
comparison logic is gated in one direction only. Treat a green Gate A as "this
binary can still fetch and read new release tags, and did not ask to be
replaced by an older one", not as "auto-update works".

### The dev-room alert for a failed release run

The `notify-auto-update-canary-failure` job in `cross-compile.yml` posts one of
two messages. River refuses a message over 1000 bytes, so they are short
(`scripts/river_dev_notify_test.sh` checks this) and the detail is here.

**🚨 "RELEASE RUN did not pass"** names the result of both jobs. Read which step
failed before concluding anything.

- **The publish job (`attach-to-release`) failed or was cancelled.** It
  also downloads artifacts, checksums, signs and uploads to crates.io, so this is
  not by itself an auto-update fault. Two facts decide the recovery:
  - *Is the release public?* After a failed first run it is normally still an
    unpublished draft and needs a decision. A re-run for a release that is
    already public can fail too. No draft is stuck then, and the files that
    nodes and installers are downloading are intact: on a public release,
    "Upload binaries to release" replaces nothing. It adds a missing asset if it
    matches the published `SHA256SUMS.txt`, and otherwise fails before uploading
    anything. If that is the step that failed, see "A published release is
    missing assets" in `scripts/RELEASE_RECOVERY.md`. (Only a release published
    without a `SHA256SUMS.txt`, which nodes refuse anyway, gets a full upload.)

    The exception is v1.0.0 and older, or any other tag cut without #6998: a tag
    runs its own copy of the workflow, and theirs overwrites the public assets
    before anything verifies them. If such a run got as far as that step, check
    at once that every asset is there and matches `SHA256SUMS.txt` and its
    signatures. If it failed earlier, the public release is untouched.
  - *Did the crates.io upload run?* It is the one step that cannot be undone. It
    comes after the pre-flight canary and before the un-draft. "If Gate A fails"
    below has the command to check.
- **The self-update canary failed or was cancelled.** A node on the previous
  release may not be able to auto-update to this one (the #5221 failure mode), and
  the fleet would need `freenet update` by hand. The exception is a log that says GitHub never
  reported this release as latest, or reports a newer one: that is not evidence
  against the updater, and `freenet update` would not help because it reads the
  same endpoint. The table under "If Gate B fails" below says when to re-run and
  when to fix which release GitHub marks latest.

**⚠️ "auto-update to it is UNVERIFIED"** means the release is public but the
self-update canary never reached a verdict (exit 75). The job log's `UNVERIFIED`
line says which cause it was:

- the previous release's binary could not reach GitHub, and neither could the
  runner;
- every attempt hit a port collision on the runner;
- the runner lost its connection to GitHub while waiting for this release to be
  served as latest;
- GitHub rate-limited the runner while the previous release was downloading or
  installing this one.

Re-run the job. If it happens on consecutive releases, something is persistently
stopping the gate from running, and nothing has been verified since the last
green run.

### If Gate A fails

The release stays an **unpublished draft** with all assets attached. That is
the correct state — do not un-draft it by hand to unblock the release. The
updater in that binary cannot read GitHub's release tags, so publishing it
strands every node on the previous version and the fix cannot be delivered
automatically. (`scripts/release.sh` will also refuse to publish while the
cross-compile run is unfinished or failed, for the same reason.)

**Know the state you are in first — and this section described the OLD ordering
until the publish moved.** `release.yml` no longer publishes to crates.io at
all; it only dry-runs. The real upload happens in `cross-compile.yml`'s
`attach-to-release`, **after** Gate A. So when Gate A blocks, the canary has run
and the publish step has not: **nothing was uploaded, and the version is not
spent.**

That is the whole point of the reorder. A Gate A block costs a **tag**, which is
deletable — see "The crates.io publish is downstream of Gate A" above, and
`scripts/RELEASE_RECOVERY.md` Step 4b.

Confirm it rather than assuming, because the recovery differs completely:

```bash
# 200 = published (version spent), 404 = not published (re-cuttable).
# The -A is required: crates.io answers 403 without a descriptive User-Agent,
# and a body-parsing form reads that 403 as "not published" for every version.
curl -sS -o /dev/null -w '%{http_code}\n' -A 'freenet-release-driver' \
  --max-time 30 --retry 3 --retry-all-errors \
  https://crates.io/api/v1/crates/freenet/X.Y.Z
```

- **404 — the normal case after a Gate A block.** Nothing irreversible has
  happened. Delete the tag and the draft, fix on `main`, soak the fixed
  commit, and dispatch `release.yml` again with the SAME version and the new
  `ship_sha`. Nothing reached `main` (the merge-back fires only on publish), so
  the pre-flight accepts it and `release/vX.Y.Z` is replaced with the new
  release commit. `scripts/RELEASE_RECOVERY.md`, "Re-cutting the same
  version", has the commands.
- **200 — the version really is spent.** Only reachable if the publish step ran
  and something later failed. Do not re-tag it; cut the next patch instead, and
  note that `cargo binstall freenet` will 404 and the nightly
  `binstall-smoke-test` will go red until a published release exists.

1. Read the job log. It distinguishes a genuine parse failure from `UNVERIFIED`
   (GitHub was unreachable) or a port collision (exit 43 or 47, another node,
   canary run, or local service on the host; re-run the job).

   It does not always name an offending *line*, and an earlier version of this
   step said it did. The parse-fail and fetch-fail branches echo the offending
   log lines; the two branches most likely to fire on a healthy release — "the
   check never ran" and "started but never logged an outcome" — have no single
   line to name. Those now print a `canary node evidence` group holding the tail
   of `node.out` and of the node log, because the canary deletes its workdir on
   exit and a blocking run used to leave nothing at all behind. Read that group
   first: a startup failure there (gateway-list fetch, config, port bind) means
   the node never reached the update task, and the update path is not the
   problem.
2. **If the failure was `UNVERIFIED` or a job timeout**, it is infrastructure,
   not a bug: use **Re-run failed jobs** on the cross-compile run. The build
   artifacts persist, so `attach-to-release` re-runs on its own and publishes
   if the canary passes.
3. **If the updater is genuinely broken**, fix the detection path
   (`crates/core/src/bin/commands/auto_update.rs`). Then, per the check above:

   - **crates absent (404, the normal case)** — delete the tag and the draft and
     re-cut the SAME version: dispatch `release.yml` again with the corrected
     commit as `ship_sha`. Nothing was published, so
     the version number is not spent, and burning one here would be conceding
     the loss this ordering exists to prevent.
   - **crates present (200)** — the version is spent; cut the next patch and
     leave vX.Y.Z's tag and draft in place.

   Publish the draft only if you have decided the broken updater is acceptable,
   knowing the fleet will not auto-update off it.
4. To reproduce locally, run the canary against a **clean release build**:

   ```bash
   bash scripts/auto-update-canary.sh preflight ./target/release/freenet
   ```

   Note that a build from a dirty working tree disables auto-update entirely
   (`build_info::GIT_DIRTY`), so the canary will report *auto-update is
   DISABLED* rather than reproducing the parse failure. Commit or stash first.

   A clean run here is **not** evidence that the harness is sound. CI stages
   the binary differently — `cross-compile.yml` puts it at `/tmp/freenet`,
   which used to collide with a directory the node created under `$TMPDIR` and
   blocked v0.2.124 on a healthy binary. That mkdir is gone (#5291), but the
   staging-environment difference it exposed is not, so the warning stands.
   Running from `./target/release/` is
   precisely the environment where that class of fault cannot occur, which is
   why local validation went 4/4 green while CI blocked. If local reproduces
   nothing, suspect the staging environment before the binary.

### If Gate B fails

**A red Gate B is not by itself a fleet problem, and the dev-room message is not
enough to tell.** Several distinct outcomes end in a red job. Only the ones that
name a specific detection or install failure mean a node on the previous release
genuinely cannot reach this one; the rows that say GitHub never served this
release as latest mean no node can see it YET, and their Response column says
whether that is a re-run or a real problem. **Read the
`::error::` line in the job log before doing anything** — it names which.

The wording below is generated from the code, so match on the quoted phrases
rather than on the shape of the alarm.

| What the log says | Exit | Dev room | What it means | Response |
|---|---|---|---|---|
| `UNVERIFIED (ENVIRONMENTAL): … could not reach GitHub … and this runner cannot reach it either` | 75 | ⚠️ quiet | The network was down for both the node and the runner. Nothing learned. | Re-run the job. |
| `UNVERIFIED (ENVIRONMENTAL): every attempt hit a port collision on this host` | 75 | ⚠️ quiet | Something else on the runner held the ports; the node never started. | Re-run the job. |
| `UNVERIFIED (ENVIRONMENTAL): vP could not download vX … because GitHub rate-limited this runner's IP` | 75 | ⚠️ quiet | The previous release detected this one, but GitHub refused the runner's download of it. The install was not tested. | Re-run the job. |
| `UNVERIFIED (ENVIRONMENTAL): GitHub rate-limited this runner's IP, so freenet update … installed nothing` | 75 | ⚠️ quiet | The previous release detected this one, but GitHub refused `freenet update` when it checked for the latest tag or looked up the release's files. In releases up to v1.0.3 the file lookup uses `api.github.com`, limited to 60 requests an hour for each IP address, which hosted runners share; later ones use the download URLs. The message says which of the two installs was not tested. Seen on v1.0.1. | Re-run the job. |
| `UNVERIFIED: … GitHub rate-limited this runner's IP … also read its own version as the latest release N time(s) earlier in this run` | 1 | 🚨 loud | Either rate limit above, after a stale read in the same run. The rate limit is the runner's, but the stale read is unexplained, so the run is not reported as noise. | Re-run. If it recurs, read the `STALE READ` lines. |
| `UNVERIFIED: … reported it could not reach GitHub … but THIS RUNNER reached the same endpoint immediately afterwards` | 1 | 🚨 loud | The published binary consistently could not do what the runner just did. Most likely its persisted poll-budget cooldown (#5102), possibly a published fetch-side regression. **Not a stranded fleet.** | Read the node output. Re-run; if it recurs across releases it is not the runner. |
| `UNVERIFIED: at least one attempt started the update check and never logged an outcome` | 1 | 🚨 loud | A hung updater, or the check was cut short. Genuinely unknown. | Re-run. Persisting, treat as a real fault. |
| `GitHub never reported vX as latest within Ns: … last named '<older tag>'` | 1 | 🚨 loud | Before booting the node, Gate B waits (up to `CANARY_LATEST_WAIT_SECS`, 300s) for `releases/latest` to name this release (#5715). It never did. The node was **not started**, so this says nothing about the updater, but until GitHub serves this release as latest no node can see it. | Check the release is published, not a prerelease, and marked latest. `freenet update` by hand will not help: it reads the same endpoint. |
| `GitHub reports a NEWER release than the one this run was asked to verify` | 1 | 🚨 loud | A newer release is already latest, usually because an old tag's workflow was re-run. Node not started. | Expected on a re-run of an old tag. Otherwise check which release is marked latest. |
| `GitHub never reported vX as latest: … answered none of N probe(s) … with a release redirect, yet THIS RUNNER could connect to it during the wait` | 1 | 🚨 loud | The endpoint the node reads is answering, but not with a `/releases/tag/<tag>` redirect (HTTP error, rate limit, new redirect shape). Node not started. If it persists, no node can detect any release. | `curl -sI https://github.com/freenet/freenet-core/releases/latest` and look at the `Location`. |
| `GitHub never reported vX as latest on 3 consecutive probes … the wait ended N answer(s) into a streak naming it … Of P probe(s), A named a different tag and B got no tag at all` | 1 | 🚨 loud | The budget ran out mid-streak. If P − A − B equals N, every answer naming the release was in that final streak, so GitHub began serving it only at the end. Otherwise it was served earlier and the streak kept breaking: on another tag (A, a flapping CDN) or on a failed probe (B). Node not started. | Re-run. If it recurs, GitHub is not serving the release consistently. |
| `GitHub never reported vX as latest: … was still naming a different tag Ns into the wait (the cutoff for publication lag is 120s …)` | 1 | 🚨 loud | GitHub served another tag later than lag explains (at any point in the wait, not only last), then the probes failed. The stale answer is the finding. Node not started. | As for the "last named '<older tag>'" row above. |
| `GitHub never reported vX as latest: … last named '<tag>', then answered none of the last N probe(s) with a release redirect … while THIS RUNNER could still connect` | 1 | 🚨 loud | GitHub answered, then the endpoint stopped answering with a redirect while the runner could still connect: the endpoint went bad. Node not started. | Check the endpoint by hand as above. |
| `UNVERIFIED (ENVIRONMENTAL): … last named '<tag>', then this runner lost its connection to it` | 75 | ⚠️ quiet | GitHub answered, then the runner's network went for the rest of the wait, and no answer naming another tag came later than 120s in (which would have been the loud row above). Node not started, nothing learned. | Re-run the job. |
| `UNVERIFIED (ENVIRONMENTAL): no probe of … releases/latest produced a release tag … and after every one of them this runner also failed to connect to it` | 75 | ⚠️ quiet | The runner could not connect to GitHub after any probe of the wait. Node not started, nothing learned. | Re-run the job. |
| `detection never converged: vP read its own version (P) as the latest release N time(s) over Ss` or `the installer's latest-release check never converged: …` | 1 | 🚨 loud | The previous release kept reading its own version as latest (the node's startup check, or `freenet update`) after Gate B re-checked `releases/latest` before every retry, for the whole stale-read window (`CANARY_STALE_LATEST_WINDOW_SECS`, 150s). A CDN race clears inside that window, so this is most likely a real fault: every node on the previous release would stay put. | Read the `STALE READ` lines and the node evidence. Treat as case 3. |
| `GitHub never reported vX as latest again: …` or a "GitHub never reported" message containing `Gate B had already run vP` | 1 | 🚨 loud | The previous release read its own version as latest, and the re-check of `releases/latest` before the retry then failed (stale tag, error, or no network). Never 75: a node already ran and read the previous release, so the run is not "nothing learned". | Re-run. If it recurs, read the `STALE READ` lines. |
| `::warning::Gate B passed after N stale read(s) of releases/latest` (job green) | 0 | none | The previous release read its own version as latest N time(s), and a retry inside the window then passed. Expected occasionally from GitHub's CDN. | Nothing for this release. If the warning appears on **consecutive** releases, suspect the previous release's detection or installer reading its own version some of the time. |
| Anything naming a specific detection or install failure | 1 | 🚨 loud | The real thing. See case 3. | See case 3. |

**The stale-read window (v0.2.176).** The latest-release wait requires three
consecutive answers naming the release before the node boots, which removed the
v0.2.136 and v0.2.140 false failures. It cannot rule out the node's own request
landing on a stale CDN edge seconds later, and on v0.2.176 (2026-12-10) that
happened: three probes named v0.2.176, and the node's request one second later
got 0.2.175. `freenet update` reads the same endpoint, so the staged install and
the fallback install can hit the same race; there it shows as exit 2 ("already
up to date") with the binary still on the previous version.

So when the previous release reads exactly its OWN version as latest, Gate B logs
a `STALE READ` line, re-checks `releases/latest`, and retries that step (a fresh
node boot, or `freenet update` from the restored node state, so the staged
download is still the one installed). The retries share one window,
`CANARY_STALE_LATEST_WINDOW_SECS` (150s), counted from the first stale read and
never reset; when it is used up the gate fails with "never converged". Any other
wrong version (a constant, a truncated tag) still fails at once, as does any
other installer exit, or exit 2 with the version changed or with the #6664
"auto-update is disabled" text. Exit 2 with GitHub's rate-limit text is not a
stale read either: the gate ends at once as UNVERIFIED. The node-boot retry needs the observed-latest
log line, so it applies only when the previous release is 0.2.125 or newer;
before that, a stale node read shows as `did NOT decide to update` and is not
retried. The `freenet update` retries apply to any previous release. Once a
stale read has happened, a run that ends without a verdict is never reported
as environmental (exit 75): it is loud, because a previous release that always
reads its own version looks the same.

The residual, stated plainly: a previous release whose detection reads its own
version only SOMETIMES (probability p per read) now passes when any of its k
reads in the window comes out right, probability 1 - p^k, with k about 4 at the
defaults. That is why a pass that used the window emits a `::warning::` (see the
table): the same warning on consecutive releases is the signal.

**The trap this table exists to remove.** An earlier version of this section said
a fetch failure always gives exit 75 and the quiet ⚠️, and told the reader that
if they were looking at the 🚨 text "this is not what happened". That stopped
being true when the corroboration probe landed: the GitHub cause now *also*
requires this runner to fail the same fetch, and a hosted runner is normally
online by probe time. So the common case — the previous release's binary logging

```
Startup update check: failed to fetch latest version: error sending request
for url (.../releases/latest). Continuing with current binary.
```

on an otherwise healthy runner — produces **exit 1 and the loud 🚨**, and the old
text sent the reader straight past it into "a real detection failure" and on to
cutting a fix release for a poll-budget cooldown.

**1. Environmental (exit 75, quiet ⚠️).** Four causes, all in the table above.
The rest of this paragraph is about two of them, the network being down and the
port collision. (When the runner fails to connect during the latest-release wait,
the node never starts; a rate-limited download or install comes after detection.) The previous
release's binary retries its startup fetch zero times, so a single bad moment on
the network is enough to produce the first. Gate B retries (`CANARY_ATTEMPTS`, 2
by default) and only reports this if every attempt lands the same way AND this
runner also cannot reach the endpoint. Boots retried after a stale read (above)
do not consume `CANARY_ATTEMPTS`: they are bounded by the stale-read window
instead, and are never counted toward this classification. The job stays red: unverified is not
verified. Adding a retry to the node's own fetch
(`crates/core/src/bin/commands/auto_update.rs`) would shrink the class, but only
for releases published after that lands, since Gate B always drives an
already-published binary.

If any of these appears on **consecutive** releases, stop treating it as
noise: nothing has been verified since the last green run, and for the GitHub
cause a persistent node-side failure that this runner does not share is a
published fetch-side regression rather than weather.

**2. A stale canary constant, which is NOT a fleet problem either.** Gate B's
positive-equality check greps the previous release's log for
`MARKER_LATEST_SEEN` (`scripts/auto-update-canary.sh`), and it arms only from
`MARKER_LATEST_SEEN_SINCE` onwards. If that marker's TEXT was reworded and the
constant was not moved to the release that first ships the new wording, Gate B
demands text the published binary was never built to emit. Auto-update is fine;
the gate is asking the wrong question.

Check first:

```bash
grep -n "MARKER_LATEST_SEEN\b\|MARKER_LATEST_SEEN_SINCE" scripts/auto-update-canary.sh
```

If the marker text was changed in this release's window, fix the constant (the
test file freezes the two together and explains the choice) rather than shipping
anything. The same applies to the other markers Gate B greps against the
previous binary — `MARKER_DISABLED`, `MARKER_CHECK_RAN`, `MARKER_CHECK_COMPLETE`,
`MARKER_TRIGGERED_RE` and `MARKER_FETCH_FAIL` — which are not frozen and would
produce the same false alarm with a less specific message (#5309 tracks the
first four; it does not name `MARKER_FETCH_FAIL`).

`MARKER_FETCH_FAIL` is the one of those five to check first. It is no longer
just a marker Gate B greps: it is the input to the environmental classification
in case 1. Reword it and a previous release's failed fetch stops being
recognised as environmental at all, so even the genuinely-offline case fires the
loud 🚨 — reinstating the false fleet alarm that classification exists to
remove, from an edit that looks unrelated to it.

`MARKER_PARSE_FAIL` is the one to be most careful with, and it IS frozen
(`auto-update-canary_test.sh`), because it is the only marker whose reword fails
in the PASSING direction: it feeds Gate B's negative check, so a grep that stops
matching the text published binaries emit reports `OK: parsed GitHub's response`
for a release carrying the live #5221 bug.

**3. A real detection or install failure.** The previous release genuinely
cannot reach this one. The release is already public and the fleet will **not**
converge onto it on its own: ship a fix release, and expect to roll existing
nodes by hand (`freenet update`) as v0.2.120/v0.2.121 required.

Gate A does not have the case-2 failure mode: it runs a binary built from the
same tree as the canary, so a reword there is self-consistent. Gate B is the
only place an OLDER binary's log is read.

## Cold-install E2E verification (macOS & Windows)

`.github/workflows/install-e2e.yml` is a standing manual (`workflow_dispatch`)
check that exercises the public cold-install paths on fresh `macos-latest` and
`windows-latest` runners:

- **macOS (`macos-install-e2e`)**: resolves `latest` once (or uses the pinned
  tag) and downloads `Freenet.dmg` plus `SHA256SUMS.txt`, `.sig`, and `.sigset`
  from GitHub Releases; verifies the Ed25519 manifest signature fail-closed with
  OpenSSL 3+, the DMG SHA-256, Apple notarization (`xcrun stapler validate`) on
  both the DMG and `Freenet.app`, `codesign --verify --deep --strict` pinned to
  Team ID `R55ZESJCXG` with hardened runtime, Gatekeeper `Notarized Developer
  ID` (`spctl`), universal `x86_64` + `arm64` binaries (`freenet-bin` and
  `fdev`), hybrid `.sigset` via `freenet-bin verify-release --expect release`,
  and exact `--version` match; boots a cold node twice with clean `HOME` and
  `--disable-auto-update`, asserting live network connectivity, River HTTP 200
  fetch, clean `SIGTERM` exit 0, and Peer ID persistence; runs
  `https://freenet.org/install.sh` with `FREENET_NO_SERVICE=1` asserting signature
  verification and version match; and verifies the River desktop DMG (manifest
  expiry when `latest`, SHA-256, notarization on DMG and `River.app`, pinned
  `codesign` + Gatekeeper, and exact `river --version`).
- **Windows (`windows-install-e2e`)**: resolves `latest` once (or uses the
  pinned tag) and downloads `freenet.exe` plus `SHA256SUMS.txt`, `.sig`, and
  `.sigset`; verifies Ed25519 `.sig` fail-closed with OpenSSL 3+, SHA-256,
  Authenticode (`Valid`, RFC3161 timestamp, `CN=Freenet Project Inc` +
  `O=Freenet Project Inc`), hybrid `.sigset` via `freenet.exe verify-release
  --expect release`, and exact `--version` match; boots a cold node twice with isolated `--data-dir` and
  `--config-dir` (plus `--disable-auto-update`) to confirm isolated state
  creation, live network connectivity, River HTTP 200 fetch, and Peer ID
  persistence; runs `https://freenet.org/install.ps1` under stock Windows
  PowerShell 5.1 (`powershell.exe`, asserting Ed25519 verification and version
  match) plus `freenet.exe service install`, HKCU Run registry + `service status`
  registration checks, and `service uninstall --keep-data` cleanup; and verifies
  the River desktop Windows installer and zip (SHA-256 against `SHA256SUMS.txt`,
  plus manifest expiry and `windows-x86_64` zip hash cross-check when
  `river_desktop_version=latest`, Authenticode `CN` + `O` on both the installer
  and `river.exe`, strict zip allowlist + clean isolated execution, and exact
  `river.exe --version`).

Independent steps (`M2`/`M3` and `W2`/`W3`) use `if: ${{ !cancelled() }}` so
diagnostics from every installer path are collected in a single run while still
failing the job if any step fails. A failure isolated to `M3` or `W3` points to
a River desktop artifact or `freenet.org` manifest issue rather than
`freenet-core`.

Run it before cutting a release to confirm the live public install paths and
hosted web installers are healthy, and again right after a release publishes to
verify the new `vX.Y.Z` artifacts end-to-end:

```bash
# Pre-release baseline against the current published latest release and live River manifest:
gh workflow run install-e2e.yml --repo freenet/freenet-core --ref main

# Post-release verification pinned to a specific published Freenet tag (v0.2.172+):
gh workflow run install-e2e.yml --repo freenet/freenet-core --ref main \
    --field freenet_release_tag=vX.Y.Z

# Optional: pin a specific River desktop version instead of resolving from freenet.org:
gh workflow run install-e2e.yml --repo freenet/freenet-core --ref main \
    --field freenet_release_tag=vX.Y.Z \
    --field river_desktop_version=0.1.8
```

This workflow downloads public GitHub Release URLs and live `https://freenet.org`
installers, so it only tests published releases (not unpublished drafts).

## Post-release verification

After the cascade completes, do these checks (or use the `freenet-release`
verification skill if you have it):

1. <https://crates.io/crates/freenet> shows the new version.
2. <https://github.com/freenet/freenet-core/releases/tag/vX.Y.Z> is
   published (not draft) with 16 assets.
3. `curl https://nova.locut.us/release-agent/version` returns the new version,
   and `systemctl is-active freenet-gateway` on nova reports `active`. gw2, on
   vega.freenet.org, updates 20 to 32 minutes after the release is published.
   After that, `ssh ian@vega.freenet.org '/opt/freenet-gw2/freenet --version;
   systemctl is-active freenet-gw2'` shows the new version and `active`. If not,
   read `/var/log/freenet-gw2-update.log` and `journalctl -u freenet-gw2-update`
   there. To install the latest release at once, also when gw2 is down:

   ```bash
   sudo systemctl stop freenet-gw2-update.service
   sudo env SERVICE_NAME=freenet-gw2 INSTALL_PATH=/opt/freenet-gw2/freenet \
       /opt/freenet-gw2/gateway-auto-update.sh --force
   sudo systemctl enable freenet-gw2
   ```
4. Matrix room shows the announcement.
5. `sudo journalctl -u freenet-gateway --since "30 min ago"` on nova, and the
   same with `-u freenet-gw2` on vega, shows no errors.
6. The `Auto-update self-update canary` job in the tag's `cross-compile` run
   is green — a node on the previous release reached this one on its own. If
   it is red, read the job log before concluding anything: a red job can mean
   the fleet is stranded OR that the run was environmental (exit 75, quiet ⚠️
   dev-room message, re-run it). See "If Gate B fails" above.
7. Run the standing cold-install check against the new tag
   (`gh workflow run install-e2e.yml --repo freenet/freenet-core --ref main --field freenet_release_tag=vX.Y.Z`)
   and confirm both `macOS cold install E2E` and `Windows cold install E2E` pass.

[PR #4135]: https://github.com/freenet/freenet-core/pull/4135
[river#241]: https://github.com/freenet/river/issues/241
