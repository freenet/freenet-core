# Security advisories in our dependencies

A RustSec advisory against a crate in `Cargo.lock` has to end in one of two
ways: we accept it, with a reason, or we ship a fix. This page says who finds
out, how to decide, and how long a fix may take.

## What checks, and who is told

| Check | Looks at | Tells |
|---|---|---|
| `.github/workflows/rustsec-watch.yml`, daily and when `Cargo.lock` changes | `main` | the run fails, and the private dev room gets a message |
| the same workflow on a pull request | what the PR adds | the PR's check fails |
| a daily job on the maintainer's machine, running `scripts/rustsec-watch.sh list` | `main` and the latest release tag | a private task for each new advisory |

Every crate counts, including build-time and optional ones. "Unmaintained" and
"yanked" notices do not.

## Keep it private until it is fixed

An advisory is public. Whether it affects Freenet is not, until a release with
the fix is out. Until then do not say so in an issue, a pull request, a commit
message, a CI log or `scripts/rustsec-baseline.tsv`, and do not explain there
why a red run is red. Use the private channels in `SECURITY.md`.

## Decide

For each finding, ask whether the code the advisory names can run in something
we ship (`freenet`, `fdev`, the contracts and delegates), and whether someone
else can supply its input. Look at the features we compile
(`cargo tree -p freenet -e features -i <crate>`) and the callers, not just the
title.

- **It cannot.** Update the crate anyway if that is only a lock file change.
  Otherwise accept it: add a line to `scripts/rustsec-baseline.tsv` with the
  reason and an expiry, at most six months out. An expired line fails the watch
  again, so that someone checks whether the reason still holds.
- **It can, or you cannot tell.** It affects us. Leave it out of the baseline
  and fix it within the deadline below. The watch stays red until the fix is on
  `main`.

Accepted advisories go in that file and not in `ignore` in `deny.toml`:
`ignore` has no expiry, and cargo-deny cannot see advisories against the crates
behind our quinn fork.

For the QUIC/TLS stack and the WASM runtime, the steps of a fix are in
[quinn-rustls-bump.md](quinn-rustls-bump.md).

## Deadlines

From the day the advisory is published to the day a release with the fix is out,
for advisories that affect us:

| Severity, as it applies to Freenet | Release within |
|---|---|
| Critical or high: a remote party can run code, read or change data or keys, or crash nodes at will | 48 hours |
| Medium: needs unusual conditions or the user's help | 1 week |
| Low | the next planned release |

If there is no fixed version of the crate yet, the same deadline applies to
turning off or working around the code. A deadline does not authorize a release:
the maintainer still approves each one.

## Before every release

On an up-to-date checkout of `main`, run

```bash
scripts/rustsec-watch.sh list <ship_sha>
```

It prints the advisories in the commit to be released that nobody has accepted,
and exits 0 if there are none. (Exit 3 means that it could not check.) Triage
each one before asking for approval of the release, and tell the maintainer,
privately, about any that affects us and is not fixed in that commit. A release
that fixes one problem need not wait for another.
