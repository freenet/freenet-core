#!/usr/bin/env python3
"""Keep ci-cache-warm.yml's jobs producing the cache keys ci.yml restores.

ci.yml's heavy PR jobs (Unit & Integration, Simulation) never run on pushes to
main, so nothing they do can write a main-scoped cache entry, and a PR can only
restore from its own branch or from main. Measured 2026-11-03: no
``v0-rust-test_unit-*`` entry existed, so every Unit & Integration run compiled
its dependency tree from scratch on a standard-16 Ubicloud runner.
ci-cache-warm.yml writes those entries.

It only helps while its keys are the keys the PR jobs look up. Swatinem/
rust-cache restores by ``<prefix>-<key>-<GITHUB_JOB>-<OS>-<arch>-<hash>``,
where ``<hash>`` covers the rustc version and every env var whose name starts
with CARGO, CC, CFLAGS, CXX, CMAKE or RUST. And a restored entry only saves
work if cargo's fingerprints match, which needs the same flags, env and
feature sets on every compile command. Any drift fails SILENTLY: the PR jobs
stay green and quietly build cold again. Hence this linter, run from Rule Lint.

A "warm job" is a job in the warm workflow that uses Swatinem/rust-cache.
Against the ci.yml job with the SAME id it checks:

1. workflow-level ``env:``/``defaults:`` and job-level ``env:``/``defaults:``
   are identical, and so are ``$GITHUB_ENV`` writes and the ORDER of actions
   up to the cache step (the toolchain action sets CARGO_* env the key hashes);
2. the ``dtolnay/rust-toolchain`` inputs are identical (and present);
3. the ``Swatinem/rust-cache`` reference, inputs and step env are identical,
   except ``save-if``, which is checked separately: the warm job must save,
   and the ci.yml twin must not (see below);
4. the compile signatures are identical: each cargo build/test/nextest/run/
   check/clippy/bench/doc command reduced to the flags that decide what is
   compiled, plus every ``make`` invocation, EACH paired with the compile-
   affecting env of its own step (step ``env:``, ``export``s, and inline
   ``VAR=value cargo ...`` prefixes). ``--no-run``, ``--locked``, ``-E``
   filters, ``-j`` and nextest's test ``--profile`` are ignored, so a warm job
   that compiles without running matches a CI job that compiles and runs;
5. ``apt-get install`` package sets are identical;
6. the warm job runs on the same kind of runner as its twin: a Ubicloud
   runner with the same label suffix (architecture, OS variant), or, for a
   GitHub-hosted twin (macOS, Windows), the identical label, since GitHub's cache
   backend is only written by GitHub-hosted runners; its display name starts with
   ``Warm cache:`` -- scripts/release.sh excludes check runs by that prefix,
   and a name that matched a required context would impersonate it.

It also DISCOVERS which ci.yml jobs need a twin: a job, on any runner, that uses
rust-cache and whose ``if:`` gates on
``github.event_name`` without ever admitting ``== 'push'`` (a push admitted only
for a non-main branch, like the release gate's
``github.event_name == 'push' && startsWith(github.ref, 'refs/heads/release/v')``,
does not count: that run cannot save a main-scoped entry). It fails if such a
job has no twin, or if a warm job's twin no longer needs one.

Such a job's own ``save-if`` must be exactly ``SAVE_IF_MAIN`` or ``false``: with
anything else, PRs or merge queue entries can upload their own copies, which no
other ref can restore.

A job in another workflow can also BORROW a warm entry: its rust-cache step names
the warm job's key through ``shared-key`` (playwright-shell.yml does, see
``check_borrower``). It never writes the entry, so only the key inputs, and what
keeps the restored dependencies usable, are compared.

Separately, every rust-cache job in the files given must first remove the
toolchains its runner image came with (see ``check_single_toolchain``).

Standard library only, like the other Rule Lint scripts: the subset of YAML
these files use is parsed by indentation.

Usage:
    check_cache_warm_parity.py <ci.yml> <ci-cache-warm.yml> <playwright-shell.yml>
                               [<other workflow.yml> ...]
    check_cache_warm_parity.py --self-test
"""

from __future__ import annotations

import re
import shlex
import sys
from pathlib import Path

SAVE_IF_MAIN = "${{ github.ref == 'refs/heads/main' }}"
WARM_NAME_PREFIX = "Warm cache:"
SINGLE_TOOLCHAIN_RUN = "bash .github/scripts/keep_pinned_toolchain.sh"

# Env that rust-cache hashes into its key.
KEY_ENV_RE = re.compile(r"^(CARGO|CC|CFLAGS|CXX|CMAKE|RUST)")

# Step-level env that changes what cargo/rustc/cc/build scripts produce, so a
# cached artifact built without it is not reused. CARGO_TERM_* only colours
# output.
COMPILE_ENV_RE = re.compile(
    r"^(CARGO_(?!TERM_)|RUSTFLAGS$|RUSTDOCFLAGS$|RUSTC|CC$|CC_|CFLAGS|CXX|"
    r"CMAKE|PKG_CONFIG|LIBCLANG|BINDGEN|OPENSSL_|SDKROOT$|MACOSX_DEPLOYMENT_TARGET$)"
)
# bash `export VAR=value`, or PowerShell `$env:VAR = value` (Windows jobs).
EXPORT_RE = re.compile(r"^\s*(?:export\s+|\$env:)([A-Za-z_][A-Za-z0-9_]*)\s*=(.*)$")
INLINE_ENV_RE = re.compile(r"([A-Za-z_][A-Za-z0-9_]*)=(\"[^\"]*\"|'[^']*'|\S+)\s+")
CARGO_CMD_RE = re.compile(
    r"\bcargo\s+(build|nextest\s+run|test|run|check|clippy|bench|doc)\b(.*)"
)
MAKE_CMD_RE = re.compile(r"(?:^|[;&|]\s*|\s)(make\s.*)$")
APT_RE = re.compile(r"\bapt(?:-get)?\s+install\b(.*)")
UBICLOUD_LABEL_RE = re.compile(r"ubicloud-standard-\d+((?:-[a-z0-9]+)*)")

# Flags that take a value and decide what is compiled.
VALUE_FLAGS = {"-p", "--package", "--features", "-F", "--exclude", "--test",
               "--bin", "--example", "--bench", "--target", "--profile",
               "--cargo-profile", "--target-dir", "--config", "--manifest-path"}
# nextest's --profile picks a TEST profile (retries, timeouts), not a cargo
# profile, so it does not affect what is compiled.
NEXTEST_IGNORED_VALUE_FLAGS = {"--profile"}
BOOL_FLAGS = {"--no-default-features", "--all-features", "--release", "-r",
              "--workspace", "--all", "--lib", "--bins", "--tests", "--benches",
              "--examples", "--all-targets"}


# --- minimal indentation-based YAML access -----------------------------------

def _indent(line: str) -> int:
    return len(line) - len(line.lstrip(" "))


def _is_content(line: str) -> bool:
    s = line.strip()
    return bool(s) and not s.startswith("#")


def _norm(s: str) -> str:
    return " ".join(s.split())


def _block_after(lines: list[str], start: int) -> list[str]:
    """Lines nested under ``lines[start]`` (deeper indent), comments kept."""
    base = _indent(lines[start])
    out = []
    for line in lines[start + 1:]:
        if _is_content(line) and _indent(line) <= base:
            break
        out.append(line)
    return out


def _unquote(v: str) -> str:
    v = v.strip()
    if len(v) >= 2 and v[0] == v[-1] and v[0] in "\"'":
        return v[1:-1]
    return v


def _mapping(block: list[str]) -> dict[str, str]:
    """Flat ``key: value`` pairs at the shallowest indent of ``block``."""
    content = [l for l in block if _is_content(l)]
    if not content:
        return {}
    depth = min(_indent(l) for l in content)
    out = {}
    for line in content:
        if _indent(line) != depth or ":" not in line:
            continue
        key, _, value = line.strip().partition(":")
        out[key.strip()] = _unquote(value)
    return out


def _key_block(lines: list[str], key: str, indent: int) -> list[str] | None:
    for i, line in enumerate(lines):
        if re.match(rf"^{' ' * indent}{re.escape(key)}:\s*(#.*)?$", line):
            return _block_after(lines, i)
    return None


def _key_value(lines: list[str], key: str, indent: int) -> str | None:
    """A scalar ``key: value``, or a ``key: |`` block joined into one line."""
    for i, line in enumerate(lines):
        m = re.match(rf"^{' ' * indent}{re.escape(key)}:\s*(.*)$", line)
        if m:
            value = m.group(1).strip()
            if value in ("|", ">", "|-", ">-", ""):
                value = " ".join(l.strip() for l in _block_after(lines, i))
            return _unquote(value)
    return None


def _defaults(lines: list[str], indent: int) -> list[str]:
    block = _key_block(lines, "defaults", indent)
    return [l.strip() for l in block or [] if _is_content(l)]


def extract_job(text: str, job_id: str) -> list[str] | None:
    lines = text.splitlines()
    in_jobs = False
    for i, line in enumerate(lines):
        if re.match(r"^jobs:\s*(#.*)?$", line):
            in_jobs = True
            continue
        if in_jobs and re.match(rf"^  {re.escape(job_id)}:\s*(#.*)?$", line):
            return _block_after(lines, i)
    return None


def job_ids(text: str) -> list[str]:
    ids, in_jobs = [], False
    for line in text.splitlines():
        if re.match(r"^jobs:\s*(#.*)?$", line):
            in_jobs = True
            continue
        if in_jobs:
            m = re.match(r"^  ([A-Za-z0-9_-]+):\s*(#.*)?$", line)
            if m:
                ids.append(m.group(1))
            elif _is_content(line) and _indent(line) == 0:
                in_jobs = False
    return ids


def _steps(job: list[str]) -> list[list[str]]:
    steps, current, step_indent = [], None, None
    for line in job:
        m = re.match(r"^(\s*)- ", line)
        if m and (step_indent is None or len(m.group(1)) == step_indent):
            if step_indent is None:
                step_indent = len(m.group(1))
            if current is not None:
                steps.append(current)
            # Re-indent the first key so it lines up with the step's other keys.
            current = [" " * (step_indent + 2) + line[step_indent + 2:]]
        elif current is not None:
            if _is_content(line) and _indent(line) <= (step_indent or 0):
                steps.append(current)
                current = None
            else:
                current.append(line)
    if current is not None:
        steps.append(current)
    return steps


def _step_key(step: list[str], key: str) -> tuple[str | None, list[str]]:
    for i, line in enumerate(step):
        m = re.match(rf"^\s*{re.escape(key)}:\s*(.*)$", line)
        if m and _indent(line) == _indent(step[0]):
            return m.group(1).strip(), _block_after(step, i)
    return None, []


def _logical_lines(lines: list[str]) -> list[str]:
    """Shell lines with continuations joined (``\\``, or PowerShell's trailing
    backtick) and comments dropped."""
    out, buf = [], ""
    for raw in lines:
        s = raw.strip()
        if s.startswith("#"):
            continue
        if s.endswith(("\\", " `")):
            buf += s[:-1] + " "
            continue
        out.append(buf + s)
        buf = ""
    if buf:
        out.append(buf)
    return out


# --- facts about a job -------------------------------------------------------

def _job_env(job: list[str]) -> dict[str, str]:
    return _mapping(_key_block(job, "env", 4) or [])


def _runs_on(job: list[str]) -> str:
    return _key_value(job, "runs-on", 4) or ""


def _job_if(job: list[str]) -> str | None:
    return _key_value(job, "if", 4)


def _job_name(job: list[str]) -> str:
    return _key_value(job, "name", 4) or ""


def _uses_inputs(job: list[str], action: str) -> list[tuple[str, dict, dict]]:
    """(uses, with-inputs, step env) for each step using ``action``."""
    out = []
    for step in _steps(job):
        uses, _ = _step_key(step, "uses")
        if uses and uses.split("@")[0] == action:
            _, with_block = _step_key(step, "with")
            _, env_block = _step_key(step, "env")
            out.append((uses, _mapping(with_block), _mapping(env_block)))
    return out


def _cache_steps(job: list[str]) -> list[tuple[str, dict, dict]]:
    return _uses_inputs(job, "Swatinem/rust-cache")


def needs_warm_twin(job: list[str]) -> bool:
    """A job that restores a cache it can never write itself.

    It uses rust-cache, and its ``if:`` gates on the event without admitting a
    push, so it never runs where it could save a main-scoped entry. Clippy (no
    ``if:``) runs on main pushes and saves its own. The runner may be Ubicloud
    or GitHub-hosted (macOS, Windows): each has its own cache backend, so the
    warm job must run on the same kind of runner (see the runner check in
    ``check``).
    """
    return bool(_cache_steps(job)) and _never_runs_on_main(job)


def _never_runs_on_main(job: list[str]) -> bool:
    """The job's ``if:`` gates on the event without admitting a push to main."""
    cond = _job_if(job) or ""
    # A push admitted only for a named non-main branch (the release gate on
    # `release/v*`) never runs on main, so it cannot write the main-scoped
    # entry either. Drop those terms before looking for a push admission.
    cond = NON_MAIN_PUSH_RE.sub("", cond)
    # `== 'push'` admits a push; `!= 'push'` (a guard) does not.
    return ("event_name" in cond
            and not re.search(r"event_name\s*==\s*['\"]push['\"]", cond))


# `github.event_name == 'push' && startsWith(github.ref, 'refs/heads/<x>')`
# where <x> is not main or a prefix of it: a push to some other branch only.
NON_MAIN_PUSH_RE = re.compile(
    r"github\.event_name\s*==\s*['\"]push['\"]\s*&&\s*"
    r"startsWith\(\s*github\.ref\s*,\s*['\"]refs/heads/(?!(?:m|ma|mai|main)['\"])[^'\"]+['\"]\s*\)"
)


def _step_compile_env(step: list[str]) -> dict[str, str]:
    _, env_block = _step_key(step, "env")
    env = {k: v for k, v in _mapping(env_block).items() if COMPILE_ENV_RE.match(k)}
    for line in step:
        m = EXPORT_RE.match(line)
        if m and COMPILE_ENV_RE.match(m.group(1)):
            env[m.group(1)] = _unquote(m.group(2))
    return env


def _cargo_signature(sub: str, rest: str) -> tuple:
    sub = " ".join(sub.split())
    try:
        tokens = shlex.split(rest)
    except ValueError:
        tokens = rest.split()
    sig, i = [], 0
    while i < len(tokens):
        tok = tokens[i]
        if tok == "--":
            break
        name, eq, inline = tok.partition("=")
        if name in VALUE_FLAGS:
            value = inline if eq else (tokens[i + 1] if i + 1 < len(tokens) else "")
            i += 1 if eq else 2
            if sub == "nextest run" and name in NEXTEST_IGNORED_VALUE_FLAGS:
                continue
            if name in ("--features", "-F"):
                value = ",".join(sorted(f for f in re.split(r"[,\s]+", value) if f))
                name = "--features"
            if name == "--package":
                name = "-p"
            sig.append((name, value))
            continue
        if tok in BOOL_FLAGS:
            sig.append(("--release" if tok == "-r" else tok, ""))
        i += 1
    return (sub, tuple(sorted(sig)))


def compile_signatures(job: list[str]) -> set[tuple]:
    """Each compile command, paired with the compile env it actually sees.

    Pairing per command, not per job, matters: dropping the linker flags from
    the one step that compiles the tests must fail even though another step in
    the same job still sets them. (That is how this linter found Simulation's
    run step recompiling everything the build step had just built.)
    """
    sigs = set()
    for step in _steps(job):
        step_env = _step_compile_env(step)
        for line in _logical_lines(step):
            m = CARGO_CMD_RE.search(line)
            if m:
                env = dict(step_env)
                for k, v in INLINE_ENV_RE.findall(line[:m.start()]):
                    if COMPILE_ENV_RE.match(k):
                        env[k] = _unquote(v)
                sigs.add((_cargo_signature(m.group(1), m.group(2)),
                          frozenset(env.items())))
                continue
            m = MAKE_CMD_RE.search(line)
            if m:
                sigs.add((("make", _norm(m.group(1))), frozenset(step_env.items())))
    return sigs


def _apt_packages(job: list[str]) -> set[str]:
    pkgs = set()
    for line in _logical_lines(job):
        m = APT_RE.search(line)
        if m:
            pkgs |= {t for t in m.group(1).split() if not t.startswith("-")}
    return pkgs


def _github_env_writes(job: list[str]) -> set[str]:
    """Script lines that touch $GITHUB_ENV (``>>``, ``tee -a``, ...); env set
    there reaches every later step, including the cache step's key."""
    return {_norm(l) for l in _logical_lines(job) if "GITHUB_ENV" in l}


def _actions_before_cache(job: list[str]) -> list[str]:
    """Actions (``uses:``) in order, up to and including the first rust-cache.

    Order matters, not just presence: dtolnay/rust-toolchain writes CARGO_*
    variables to $GITHUB_ENV, and rust-cache hashes CARGO_* env into the key
    when it runs, so swapping the two steps changes the key.
    """
    out = []
    for step in _steps(job):
        uses, _ = _step_key(step, "uses")
        if uses:
            out.append(uses)
            if uses.split("@")[0] == "Swatinem/rust-cache":
                break
    return out


def _label_suffixes(runs_on: str) -> set[str]:
    return set(UBICLOUD_LABEL_RE.findall(runs_on))


# --- the check ---------------------------------------------------------------

def _fmt(value) -> str:
    if isinstance(value, (set, frozenset)):
        return "\n".join(f"        {v}" for v in sorted(value, key=str)) or "        (none)"
    return f"        {value}"


def check(ci_text: str, warm_text: str, ci_name: str = "ci.yml",
          warm_name: str = "ci-cache-warm.yml") -> list[str]:
    errors = []

    def differ(what: str, job: str, ci_val, warm_val, why: str):
        errors.append(
            f"{warm_name}: job `{job}`: {what} differs from {ci_name}.\n"
            f"    {ci_name}:\n{_fmt(ci_val)}\n"
            f"    {warm_name}:\n{_fmt(warm_val)}\n"
            f"    {why}"
        )

    key_why = ("This is a rust-cache key input, so the warm job saves under a "
               "key the PR job never looks up and PR runs silently go back to "
               "building cold. Change both files together.")
    fp_why = ("Cargo's fingerprints depend on this, so the PR job restores the "
              "entry and then recompiles anyway. Change both files together.")

    ci_lines, warm_lines = ci_text.splitlines(), warm_text.splitlines()
    ci_wf_env = _mapping(_key_block(ci_lines, "env", 0) or [])
    warm_wf_env = _mapping(_key_block(warm_lines, "env", 0) or [])
    if ci_wf_env != warm_wf_env:
        differ("workflow-level env", "*", ci_wf_env, warm_wf_env, key_why)
    if _defaults(ci_lines, 0) != _defaults(warm_lines, 0):
        differ("workflow-level defaults", "*", _defaults(ci_lines, 0),
               _defaults(warm_lines, 0), fp_why)

    all_warm = job_ids(warm_text)
    for job_id in all_warm:
        name = _job_name(extract_job(warm_text, job_id) or [])
        if not name.startswith(WARM_NAME_PREFIX):
            errors.append(
                f"{warm_name}: job `{job_id}` is named `{name}`. Every job here "
                f"must be named `{WARM_NAME_PREFIX} ...`: scripts/release.sh "
                f"ignores main-branch check runs by that prefix, and a name "
                f"equal to a required context would impersonate it."
            )
    ids = [j for j in all_warm if _cache_steps(extract_job(warm_text, j) or [])]
    if not ids:
        errors.append(f"{warm_name}: no job uses Swatinem/rust-cache; the parity "
                      f"check would be vacuous.")

    # Discovery, not a hardcoded list: a list catches a twin being removed but
    # never a NEW job that needs one.
    needed = [j for j in job_ids(ci_text)
              if needs_warm_twin(extract_job(ci_text, j) or [])]
    if not needed:
        errors.append(
            f"{ci_name}: no job looks like it needs a warm twin (rust-cache "
            f"step, `if:` on event_name without 'push'). Either the discovery "
            f"rule no longer matches {ci_name}, or {warm_name} is dead weight; "
            f"find out which before silencing this."
        )
    for job_id in needed:
        if job_id not in ids:
            errors.append(
                f"{ci_name}: job `{job_id}` restores a Rust cache it can never "
                f"write (it never runs on a push to main), and {warm_name} has "
                f"no warm job `{job_id}` to write it, so every run builds from "
                f"scratch. Add a warm twin with the same job id."
            )

    for job_id in needed:
        if any(_norm(w.get("save-if", "")) not in ("false", SAVE_IF_MAIN)
               for _, w, _ in _cache_steps(extract_job(ci_text, job_id) or [])):
            errors.append(
                f"{ci_name}: job `{job_id}` never runs on a push to main but "
                f"can save its Rust cache on other runs. Only the PR or merge "
                f"queue entry that saved a copy can restore it, and the copies "
                f"compete with main's entries for the repo's cache space. Set "
                f"`save-if: {SAVE_IF_MAIN}` and keep a warm twin in "
                f"{warm_name}, or drop the rust-cache step (and any twin)."
            )

    for job_id in ids:
        warm_job = extract_job(warm_text, job_id) or []
        ci_job = extract_job(ci_text, job_id)
        if ci_job is None:
            errors.append(
                f"{warm_name}: job `{job_id}` has no job with the same id in "
                f"{ci_name}. rust-cache keys on the job id, so this warm job "
                f"serves nobody. Rename it to match, or delete it if the CI job "
                f"is gone."
            )
            continue
        if job_id not in needed:
            errors.append(
                f"{warm_name}: job `{job_id}` warms a cache its {ci_name} twin "
                f"does not need from it: the twin runs on pushes to main (so it "
                f"saves its own entry) or has no rust-cache step. Delete the "
                f"warm job, or restore the twin's shape."
            )

        ci_env, warm_env = _job_env(ci_job), _job_env(warm_job)
        if ci_env != warm_env:
            differ("job-level env", job_id, ci_env, warm_env, key_why)
        if _defaults(ci_job, 4) != _defaults(warm_job, 4):
            differ("job-level defaults", job_id, _defaults(ci_job, 4),
                   _defaults(warm_job, 4), fp_why)
        ci_ge, warm_ge = _github_env_writes(ci_job), _github_env_writes(warm_job)
        if ci_ge != warm_ge:
            differ("writes to $GITHUB_ENV", job_id, ci_ge, warm_ge, key_why)

        ci_ord, warm_ord = _actions_before_cache(ci_job), _actions_before_cache(warm_job)
        if ci_ord != warm_ord:
            differ("actions run before (and including) the rust-cache step, in "
                   "order", job_id, ci_ord, warm_ord, key_why)

        ci_tc = _uses_inputs(ci_job, "dtolnay/rust-toolchain")
        warm_tc = _uses_inputs(warm_job, "dtolnay/rust-toolchain")
        if not ci_tc:
            errors.append(
                f"{ci_name}: job `{job_id}` has no dtolnay/rust-toolchain step, "
                f"so the toolchain comparison would be vacuous. Teach this "
                f"linter where the toolchain now comes from."
            )
        elif ci_tc != warm_tc:
            differ("dtolnay/rust-toolchain inputs", job_id, ci_tc, warm_tc, key_why)

        def cache_inputs(job):
            return [(u, {k: v for k, v in w.items() if k != "save-if"}, e)
                    for u, w, e in _cache_steps(job)]
        ci_rc, warm_rc = cache_inputs(ci_job), cache_inputs(warm_job)
        if not ci_rc:
            errors.append(
                f"{ci_name}: job `{job_id}` no longer uses Swatinem/rust-cache, "
                f"so its warm twin in {warm_name} is dead weight. Delete it."
            )
        elif ci_rc != warm_rc:
            differ("Swatinem/rust-cache reference, inputs or step env "
                   "(save-if excluded)", job_id, ci_rc, warm_rc, key_why)

        for _, w, _ in _cache_steps(warm_job):
            save_if = _norm(w.get("save-if", ""))
            if save_if not in ("", "true", SAVE_IF_MAIN):
                errors.append(
                    f"{warm_name}: job `{job_id}`: `save-if: {save_if}` can stop "
                    f"the warm job saving, which makes it pointless. Use "
                    f"`{SAVE_IF_MAIN}`."
                )

        warm_ro = _runs_on(warm_job)
        if "ubicloud" not in _runs_on(ci_job):
            # GitHub-hosted twin: its cache lives in GitHub's backend, which
            # only a GitHub-hosted runner can write, and the runner label
            # decides OS and arch (so the key).
            if _norm(_runs_on(ci_job)) != _norm(warm_ro):
                differ("runner label", job_id, _runs_on(ci_job), warm_ro, key_why)
        elif "ubicloud" not in warm_ro:
            errors.append(
                f"{warm_name}: job `{job_id}` runs on `{warm_ro}`. Its "
                f"`ci.yml` twin is on Ubicloud, which serves its own cache "
                f"backend, so an entry saved from any other runner is invisible "
                f"to that PR job. Use a `ubicloud-standard-*` label."
            )
        else:
            ci_sfx, warm_sfx = _label_suffixes(_runs_on(ci_job)), _label_suffixes(warm_ro)
            if ci_sfx != warm_sfx:
                differ("runner label suffix (architecture / OS variant)", job_id,
                       ci_sfx, warm_sfx, key_why)

        if _apt_packages(ci_job) != _apt_packages(warm_job):
            differ("apt-get install packages", job_id, _apt_packages(ci_job),
                   _apt_packages(warm_job), fp_why)

        ci_sig, warm_sig = compile_signatures(ci_job), compile_signatures(warm_job)
        if not ci_sig:
            errors.append(
                f"{ci_name}: job `{job_id}`: no cargo/make compile commands "
                f"found, so the signature comparison would be vacuous. If the "
                f"job's commands moved into a script, teach this linter to "
                f"follow them."
            )
        elif ci_sig != warm_sig:
            differ("compile commands (each with the compile env it sees)",
                   job_id, ci_sig, warm_sig, fp_why)
    return errors


# Flags that only pick which of the selected packages' own targets to build, so
# they leave the dependencies alone. All others (package selection, profile,
# target, default features) change dependency features or fingerprints.
TARGET_CHOICE_FLAGS = {"--bin", "--bins", "--lib", "--test", "--tests", "--example",
                       "--examples", "--bench", "--benches", "--all-targets"}


def _dependency_builds(job: list[str]) -> set[tuple]:
    """(flags, features, compile env) of each cargo command in ``job``."""
    return {(tuple(f for f in sig[1]
                   if f[0] not in TARGET_CHOICE_FLAGS and f[0] != "--features"),
             frozenset(x for f, v in sig[1] if f == "--features" for x in v.split(",")),
             env)
            for sig, env in compile_signatures(job) if sig[0] != "make"}


def check_borrower(text: str, warm_text: str, name: str = "playwright-shell.yml",
                   warm_name: str = "ci-cache-warm.yml") -> list[str]:
    """Check each job in ``text`` that restores a warm job's entry.

    Drift is as silent as it is for a ci.yml twin: the job stays green and
    builds its dependencies from scratch on every run.
    """
    errors = []
    # What `shared-key` must say to name each warm job's entry: rust-cache joins
    # `key` and the job id with a dash, and `shared-key` replaces both.
    entries = {}
    for job_id in job_ids(warm_text):
        job = extract_job(warm_text, job_id) or []
        for _, w, _ in _cache_steps(job):
            entries["-".join(p for p in (_norm(w.get("key", "")), job_id) if p)] = job

    jobs = {j: extract_job(text, j) or [] for j in job_ids(text)}
    jobs = {j: job for j, job in jobs.items() if _cache_steps(job)}
    if not jobs:
        errors.append(f"{name}: no job uses Swatinem/rust-cache; the check would "
                      f"be vacuous. Drop this file from the linter's arguments if "
                      f"that is intended.")
    for job_id, job in jobs.items():
        where = f"{name}: job `{job_id}`"
        cache = _cache_steps(job)
        shared = _norm(cache[0][1].get("shared-key", ""))
        warm = entries.get(shared)
        if len(cache) != 1 or warm is None:
            errors.append(
                f"{where}: needs exactly one rust-cache step whose `shared-key` "
                f"names an entry {warm_name} writes, or every run builds from "
                f"scratch. Got `{shared}`; the entries are:\n{_fmt(set(entries))}")
            continue
        if _norm(cache[0][1].get("save-if", "")) != "false":
            errors.append(f"{where}: its rust-cache step must have `save-if: false`; "
                          f"the entry belongs to {warm_name}.")

        def key_inputs(j, whole):
            _, inputs, env = _cache_steps(j)[0]
            return {
                "workflow-level env":
                    _mapping(_key_block(whole.splitlines(), "env", 0) or []),
                "job-level env":
                    {k: v for k, v in _job_env(j).items() if KEY_ENV_RE.match(k)},
                "writes to $GITHUB_ENV": _github_env_writes(j),
                "actions up to the rust-cache step": _actions_before_cache(j),
                "dtolnay/rust-toolchain inputs":
                    _uses_inputs(j, "dtolnay/rust-toolchain"),
                "other rust-cache inputs or step env":
                    ({k: v for k, v in inputs.items()
                      if k not in ("key", "shared-key", "save-if")}, env),
                "runner": (_label_suffixes(_runs_on(j)) if "ubicloud" in _runs_on(j)
                           else _norm(_runs_on(j))),
            }
        ours, theirs = key_inputs(job, text), key_inputs(warm, warm_text)
        for what in ours:
            if ours[what] != theirs[what]:
                errors.append(
                    f"{where}: {what} differs from the {warm_name} job it borrows "
                    f"from, so the cache key no longer matches.\n"
                    f"{_fmt(ours[what])}\n    {warm_name}:\n{_fmt(theirs[what])}")

        builds, warm_builds = _dependency_builds(job), _dependency_builds(warm)
        if not builds:
            errors.append(f"{where}: no cargo compile commands found, so the "
                          f"comparison would be vacuous.")
        # Fewer features than the warm command is fine: it may enable extra ones
        # that only its own tests need.
        unmatched = {(flags, feats, env) for flags, feats, env in builds
                     if not any(flags == wflags and env == wenv and feats <= wfeats
                                for wflags, wfeats, wenv in warm_builds)}
        if unmatched:
            errors.append(
                f"{where}: a cargo command selects packages, features or a profile, "
                f"or sets compile env, as no command of the {warm_name} job does, "
                f"so cargo rebuilds dependencies the restored entry holds.\n"
                f"{_fmt(unmatched)}\n    {warm_name}:\n{_fmt(warm_builds)}")
    return errors


def check_single_toolchain(text: str, name: str) -> list[str]:
    """Each rust-cache job must remove the image's own toolchains first.

    rust-cache hashes every installed toolchain into the key. Runner images of
    different ages are in use at once and preinstall different Rust versions,
    so without this a job finds only entries written on an image like its own.
    """
    def condition(step):
        value, block = _step_key(step, "if")
        return value, [l.strip() for l in block if _is_content(l)]

    errors = []
    for job_id in job_ids(text):
        # Steps between the last toolchain install and the cache step.
        between = None
        for step in _steps(extract_job(text, job_id) or []):
            action = (_step_key(step, "uses")[0] or "").split("@")[0]
            if action == "dtolnay/rust-toolchain":
                between = []
            elif action == "Swatinem/rust-cache":
                cond = condition(step)
                if not any(_step_key(s, "run")[0] == SINGLE_TOOLCHAIN_RUN
                           and _step_key(s, "shell")[0] == "bash"
                           and condition(s) == cond for s in between or []):
                    errors.append(
                        f"{name}: job `{job_id}`: between its dtolnay/rust-toolchain "
                        f"and rust-cache steps it needs a step with `shell: bash`, "
                        f"`run: {SINGLE_TOOLCHAIN_RUN}` and the same `if:` as the "
                        f"rust-cache step. Otherwise its cache key depends on which "
                        f"Rust versions the runner image preinstalls, and it misses "
                        f"entries written on another image.")
            elif between is not None:
                between.append(step)
    return errors


# --- self-test ---------------------------------------------------------------

_CI = """\
name: CI
on:
  pull_request:
jobs:
  fmt:
    runs-on: ubuntu-latest
    steps:
      - run: cargo fmt -- --check
  clippy_check:
    runs-on: ubicloud-standard-8
    steps:
      - uses: Swatinem/rust-cache@v2
      - run: cargo clippy --locked
  test_unit:
    name: Unit & Integration
    runs-on: ubicloud-standard-16
    if: |
      github.event_name == 'pull_request'
    env:
      RUST_LOG: error
      CARGO_TARGET_DIR: ${{ github.workspace }}/target
    steps:
      - uses: actions/checkout@v7
      - name: Install mold linker
        run: sudo apt-get install -y mold
      - uses: dtolnay/rust-toolchain@stable
        with:
          toolchain: 1.100.1
          targets: wasm32-unknown-unknown
      - uses: Swatinem/rust-cache@v2
        # a comment inside the step
        with:
          save-if: ${{ github.ref == 'refs/heads/main' }}
          key: ci-${{ hashFiles('.github/workflows/ci-cache-warm.yml') }}
      - name: Build
        env:
          CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS: -C link-arg=-fuse-ld=mold
        run: |
          # cargo build --release  (a comment, must be ignored)
          cargo build --locked
          make -C apps/ping -f run.mk build
      - name: Test
        env:
          CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS: -C link-arg=-fuse-ld=mold
          FREENET_BACKOFF_BASE_SECS: "5"
        run: |
          cargo nextest run --workspace --exclude ping-types \\
            --no-default-features \\
            --features trace,websocket \\
            --profile ci -E 'not test(blocked)'
"""

_WARM = """\
name: Warm
on:
  schedule:
    - cron: "0 4 * * *"
jobs:
  test_unit:
    name: "Warm cache: Unit & Integration"
    runs-on: ubicloud-standard-8
    env:
      RUST_LOG: error
      CARGO_TARGET_DIR: ${{ github.workspace }}/target
    steps:
      - uses: actions/checkout@v7
      - name: Install mold linker
        run: |
          sudo apt-get update
          sudo apt-get install -y mold
      - uses: dtolnay/rust-toolchain@stable
        with:
          toolchain: 1.100.1
          targets: wasm32-unknown-unknown
      - uses: Swatinem/rust-cache@v2
        with:
          save-if: ${{ github.ref == 'refs/heads/main' }}
          key: ci-${{ hashFiles('.github/workflows/ci-cache-warm.yml') }}
      - name: Build
        env:
          CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS: -C link-arg=-fuse-ld=mold
        run: |
          cargo build --locked
          make -C apps/ping -f run.mk build
      - name: Compile tests
        env:
          CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS: -C link-arg=-fuse-ld=mold
        run: |
          cargo nextest run --workspace --exclude ping-types \\
            --no-default-features \\
            --features websocket,trace \\
            --profile ci --no-run
  notify_failure:
    name: "Warm cache: notify on failure"
    needs: [test_unit]
    runs-on: ubuntu-latest
    steps:
      - run: echo notify
"""

_BORROWER = """\
name: Browser tests
on:
  pull_request:
jobs:
  e2e:
    runs-on: ubicloud-standard-8
    env:
      RUST_LOG: error
      CARGO_TARGET_DIR: ${{ github.workspace }}/target
      FREENET_PLAYWRIGHT: "1"
    steps:
      - uses: actions/checkout@v7
      - uses: dtolnay/rust-toolchain@stable
        with:
          toolchain: 1.100.1
          targets: wasm32-unknown-unknown
      - uses: Swatinem/rust-cache@v2
        with:
          shared-key: ci-${{ hashFiles('.github/workflows/ci-cache-warm.yml') }}-test_unit
          save-if: false
      - name: Build
        env:
          CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS: -C link-arg=-fuse-ld=mold
        run: cargo build --bin fdev --locked
      - name: Test
        env:
          RUST_LOG: warn
          CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS: -C link-arg=-fuse-ld=mold
        run: |
          cargo nextest run --workspace --exclude ping-types \\
            --no-default-features --features trace --test shell
"""

_TEST_UNIT_CI = _CI[_CI.index("  test_unit:\n"):]

# The shape ci.yml's windows_check had: gated on the event, no `save-if`.
_UNCONDITIONAL_SAVE_JOB = """\
  win_check:
    runs-on: windows-latest
    if: github.event_name == 'pull_request' || (github.event_name == 'push' && startsWith(github.ref, 'refs/heads/release/v'))
    steps:
      - uses: Swatinem/rust-cache@v2
      - run: cargo clippy --locked
"""


def _sub(text: str, old: str, new: str) -> str:
    assert old in text, f"self-test fixture is missing {old!r}"
    return text.replace(old, new, 1)


def _cases() -> list[tuple[str, str, str, str | None]]:
    """(description, ci text, warm text, substring the errors MUST contain).

    None means no errors expected. A substring, rather than "some error", pins
    each case to the check it names, so a case cannot pass because an
    unrelated check happened to fire.
    """
    linker = "          CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS: -C link-arg=-fuse-ld=mold\n"
    cmds = "compile commands"
    return [
    ("identical (display name, save-if form, feature order, apt update differ)",
     _CI, _WARM, None),
    ("job-level env drift", _CI, _sub(_WARM, "RUST_LOG: error", "RUST_LOG: info"),
     "job-level env"),
    ("env var added to the CI job only",
     _sub(_CI, "      RUST_LOG: error\n", "      RUST_LOG: error\n      RUST_MIN_STACK: 1\n"),
     _WARM, "job-level env"),
    ("workflow-level env in CI only",
     _sub(_CI, "jobs:\n", "env:\n  CARGO_TERM_COLOR: always\njobs:\n"), _WARM,
     "workflow-level env"),
    ("workflow-level defaults in CI only",
     _sub(_CI, "jobs:\n", "defaults:\n  run:\n    working-directory: crates\njobs:\n"),
     _WARM, "workflow-level defaults"),
    ("job-level defaults in CI only",
     _sub(_CI, "    env:\n      RUST_LOG",
          "    defaults:\n      run:\n        shell: bash\n    env:\n      RUST_LOG"),
     _WARM, "job-level defaults"),
    ("$GITHUB_ENV write in CI only",
     _sub(_CI, "      - uses: actions/checkout@v7\n      - name: Install mold",
          "      - uses: actions/checkout@v7\n      - run: echo CARGO_INCREMENTAL=1 >> $GITHUB_ENV\n      - name: Install mold"),
     _WARM, "$GITHUB_ENV"),
    ("$GITHUB_ENV written via tee in CI only",
     _sub(_CI, "      - uses: actions/checkout@v7\n      - name: Install mold",
          "      - uses: actions/checkout@v7\n      - run: echo CARGO_INCREMENTAL=1 | tee -a \"$GITHUB_ENV\"\n      - name: Install mold"),
     _WARM, "$GITHUB_ENV"),
    ("rust-cache moved before the toolchain step in warm only",
     _CI, _sub(_WARM, """      - uses: dtolnay/rust-toolchain@stable
        with:
          toolchain: 1.100.1
          targets: wasm32-unknown-unknown
      - uses: Swatinem/rust-cache@v2
        with:
          save-if: ${{ github.ref == 'refs/heads/main' }}
          key: ci-${{ hashFiles('.github/workflows/ci-cache-warm.yml') }}
""", """      - uses: Swatinem/rust-cache@v2
        with:
          save-if: ${{ github.ref == 'refs/heads/main' }}
          key: ci-${{ hashFiles('.github/workflows/ci-cache-warm.yml') }}
      - uses: dtolnay/rust-toolchain@stable
        with:
          toolchain: 1.100.1
          targets: wasm32-unknown-unknown
"""), "in order"),
    ("checkout and toolchain swapped in warm only (same set, new order)",
     _CI, _sub(_sub(_WARM, "      - uses: actions/checkout@v7\n      - name: Install mold linker\n",
                    "      - name: Install mold linker\n"),
               "      - uses: Swatinem/rust-cache@v2\n        with:\n          save-if",
               "      - uses: actions/checkout@v7\n      - uses: Swatinem/rust-cache@v2\n        with:\n          save-if"),
     "in order"),
    ("a warmed CI job that saves unconditionally",
     _sub(_CI, "          save-if: ${{ github.ref == 'refs/heads/main' }}\n          key: ci-",
          "          key: ci-"),
     _sub(_WARM, "          save-if: ${{ github.ref == 'refs/heads/main' }}\n          key: ci-",
          "          key: ci-"),
     "can save its Rust cache on other runs"),
    ("toolchain bumped in CI only", _sub(_CI, "1.100.1", "1.95.0"), _WARM,
     "rust-toolchain inputs"),
    ("toolchain target dropped from warm",
     _CI, _sub(_WARM, "          targets: wasm32-unknown-unknown\n", ""),
     "rust-toolchain inputs"),
    ("CI job lost its toolchain step",
     _sub(_CI, "      - uses: dtolnay/rust-toolchain@stable\n        with:\n          toolchain: 1.100.1\n          targets: wasm32-unknown-unknown\n", ""),
     _WARM, "no dtolnay/rust-toolchain step"),
    ("rust-cache key changed in CI only",
     _sub(_CI, "key: ci-", "key: v2-"), _WARM, "rust-cache reference"),
    ("env on the rust-cache step in CI only",
     _sub(_CI, "      - uses: Swatinem/rust-cache@v2\n        # a comment",
          "      - uses: Swatinem/rust-cache@v2\n        env:\n          CARGO_HOME: /x\n        # a comment"),
     _WARM, "rust-cache reference"),
    ("CI job no longer uses rust-cache",
     _sub(_CI, "      - uses: Swatinem/rust-cache@v2\n        # a comment inside the step\n        with:\n          save-if: ${{ github.ref == 'refs/heads/main' }}\n          key: ci-${{ hashFiles('.github/workflows/ci-cache-warm.yml') }}\n", ""),
     _WARM, "no longer uses Swatinem/rust-cache"),
    ("CI save-if loosened to also save on PRs",
     _sub(_CI, "save-if: ${{ github.ref == 'refs/heads/main' }}",
          "save-if: ${{ github.ref == 'refs/heads/main' || github.event_name == 'pull_request' }}"),
     _WARM, "job `test_unit` never runs on a push to main"),
    ("a warmed CI job that never saves is fine",
     _sub(_CI, "save-if: ${{ github.ref == 'refs/heads/main' }}", "save-if: false"), _WARM, None),
    ("warm save-if false", _CI,
     _sub(_WARM, "save-if: ${{ github.ref == 'refs/heads/main' }}", "save-if: false"),
     "can stop the warm job saving"),
    ("feature added in CI only",
     _sub(_CI, "trace,websocket", "trace,websocket,redb"), _WARM, cmds),
    ("--no-default-features dropped from warm",
     _CI, _sub(_WARM, "--no-default-features \\\n            ", ""), cmds),
    ("make command missing from warm",
     _CI, _sub(_WARM, "          make -C apps/ping -f run.mk build\n", ""), cmds),
    ("linker env removed from every warm step",
     _CI, _WARM.replace(linker, ""), cmds),
    ("linker env dropped from ONE warm step while another keeps it",
     _CI, _sub(_WARM, "      - name: Compile tests\n        env:\n" + linker,
               "      - name: Compile tests\n"), cmds),
    ("-r added to one warm build",
     _CI, _sub(_WARM, "          cargo build --locked\n", "          cargo build --locked -r\n"), cmds),
    ("extra package in CI test command",
     _sub(_CI, "--exclude ping-types", "-p extra --exclude ping-types"), _WARM, cmds),
    ("RUSTFLAGS exported inside a CI script",
     _sub(_CI, "          cargo build --locked\n", "          export RUSTFLAGS=-Dwarnings\n          cargo build --locked\n"),
     _WARM, cmds),
    ("RUSTFLAGS set the PowerShell way inside a CI script",
     _sub(_CI, "          cargo build --locked\n", "          $env:RUSTFLAGS = '-Dwarnings'\n          cargo build --locked\n"),
     _WARM, cmds),
    ("flag on a PowerShell continuation line in CI only",
     _sub(_CI, "          cargo build --locked\n", "          cargo build --locked `\n            --release\n"),
     _WARM, cmds),
    ("inline RUSTFLAGS prefix on a CI command",
     _sub(_CI, "          cargo build --locked\n", "          RUSTFLAGS=-Dwarnings cargo build --locked\n"),
     _WARM, cmds),
    ("CC set on a CI step",
     _sub(_CI, '          FREENET_BACKOFF_BASE_SECS: "5"', '          FREENET_BACKOFF_BASE_SECS: "5"\n          CC: clang'),
     _WARM, cmds),
    ("PKG_CONFIG_PATH set on a CI step",
     _sub(_CI, '          FREENET_BACKOFF_BASE_SECS: "5"', '          FREENET_BACKOFF_BASE_SECS: "5"\n          PKG_CONFIG_PATH: /x'),
     _WARM, cmds),
    ("--target-dir in CI only",
     _sub(_CI, "          cargo build --locked\n", "          cargo build --locked --target-dir t2\n"), _WARM, cmds),
    ("cargo clippy added to the CI job",
     _sub(_CI, "          cargo build --locked\n", "          cargo build --locked\n          cargo clippy --all-targets\n"),
     _WARM, cmds),
    ("CI job with no compile commands",
     _CI.replace("          cargo build --locked\n", "").replace("          make -C apps/ping -f run.mk build\n", "")
        .replace("          cargo nextest run --workspace --exclude ping-types \\\n            --no-default-features \\\n            --features trace,websocket \\\n            --profile ci -E 'not test(blocked)'\n", "          ./run-tests.sh\n"),
     _WARM, "no cargo/make compile commands"),
    ("apt package added in CI only",
     _sub(_CI, "apt-get install -y mold", "apt-get install -y mold liblzma-dev"), _WARM,
     "apt-get install packages"),
    ("warm job on a GitHub-hosted runner",
     _CI, _sub(_WARM, "runs-on: ubicloud-standard-8", "runs-on: ubuntu-latest"),
     "which serves its own cache backend"),
    ("CI job moved to arm",
     _sub(_CI, "runs-on: ubicloud-standard-16", "runs-on: ubicloud-standard-16-arm"), _WARM,
     "runner label suffix"),
    ("CI job pinned to another OS image",
     _sub(_CI, "runs-on: ubicloud-standard-16", "runs-on: ubicloud-standard-16-ubuntu-2204"), _WARM,
     "runner label suffix"),
    ("warm job named like a required check",
     _CI, _sub(_WARM, 'name: "Warm cache: Unit & Integration"', 'name: "Unit & Integration"'),
     "must be named `Warm cache:"),
    ("warm job id with no CI twin",
     _CI, _sub(_WARM, "  test_unit:\n", "  test_units:\n"), "has no job with the same id"),
    ("a CI job that needs a twin has none",
     _CI + _TEST_UNIT_CI.replace("  test_unit:\n", "  test_sim:\n", 1), _WARM,
     "has no warm job `test_sim`"),
    ("CI twin now runs on push (warm job is dead weight)",
     _sub(_CI, "      github.event_name == 'pull_request'\n",
          "      github.event_name == 'pull_request' || github.event_name == 'push'\n"),
     _WARM, "does not need from it"),
    ("a push admitted only for release/v* still needs a twin",
     _sub(_CI, "      github.event_name == 'pull_request'\n",
          "      github.event_name == 'pull_request' || (github.event_name == 'push' && startsWith(github.ref, 'refs/heads/release/v'))\n"),
     _WARM, None),
    ("a push admitted for refs/heads/main via startsWith is a push to main",
     _sub(_CI, "      github.event_name == 'pull_request'\n",
          "      github.event_name == 'pull_request' || (github.event_name == 'push' && startsWith(github.ref, 'refs/heads/main'))\n"),
     _WARM, "does not need from it"),
    ("an `!= 'push'` guard still needs a twin",
     _sub(_CI, "      github.event_name == 'pull_request'\n",
          "      github.event_name != 'push' && github.event_name == 'pull_request'\n"),
     _WARM, None),
    ("no CI job needs a twin at all",
     _sub(_CI, "      github.event_name == 'pull_request'\n",
          "      github.event_name == 'pull_request' || github.event_name == 'push'\n"), _WARM,
     "no job looks like it needs a warm twin"),
    ("GitHub-hosted (macOS) twin with an identical runner label",
     _sub(_CI, "runs-on: ubicloud-standard-16", "runs-on: macos-latest"),
     _sub(_WARM, "runs-on: ubicloud-standard-8", "runs-on: macos-latest"), None),
    ("GitHub-hosted (Windows) twin with an identical runner label",
     _sub(_CI, "runs-on: ubicloud-standard-16", "runs-on: windows-latest"),
     _sub(_WARM, "runs-on: ubicloud-standard-8", "runs-on: windows-latest"), None),
    ("GitHub-hosted twin warmed on another runner label",
     _sub(_CI, "runs-on: ubicloud-standard-16", "runs-on: macos-latest"),
     _sub(_WARM, "runs-on: ubicloud-standard-8", "runs-on: macos-14"), "runner label"),
    ("GitHub-hosted twin warmed on Ubicloud",
     _sub(_CI, "runs-on: ubicloud-standard-16", "runs-on: macos-latest"), _WARM,
     "runner label"),
    ("a GitHub-hosted CI job that needs a twin has none",
     _CI + _TEST_UNIT_CI.replace("  test_unit:\n", "  test_mac:\n", 1)
        .replace("runs-on: ubicloud-standard-16", "runs-on: macos-latest"), _WARM,
     "has no warm job `test_mac`"),
    ("a Windows CI job that never runs on main saves on every run",
     _CI + _UNCONDITIONAL_SAVE_JOB, _WARM, "job `win_check` never runs on a push to main"),
    ("the same job is fine once a push to main can write the entry",
     _CI + _sub(_UNCONDITIONAL_SAVE_JOB, "startsWith(github.ref, 'refs/heads/release/v')",
                "github.ref == 'refs/heads/main'"), _WARM, None),
    *((f"the same job with `save-if: {save_if}` is still flagged",
       _CI + _sub(_UNCONDITIONAL_SAVE_JOB, "rust-cache@v2\n",
                  f"rust-cache@v2\n        with:\n          save-if: {save_if}\n"),
       _WARM, "job `win_check` never runs on a push to main")
      for save_if in ("true", '"true"', "${{ true }}",
                      "${{ github.event_name == 'pull_request' }}")),
    ("one of two rust-cache steps in a job saves on every run",
     _sub(_CI, "      - name: Build\n",
          "      - uses: Swatinem/rust-cache@v2\n      - name: Build\n"),
     _WARM, "can save its Rust cache on other runs"),
    ("the same job, saving on main only, needs a warm twin",
     _CI + _sub(_UNCONDITIONAL_SAVE_JOB, "rust-cache@v2\n",
                f"rust-cache@v2\n        with:\n          save-if: {SAVE_IF_MAIN}\n"),
     _WARM, "has no warm job `win_check`"),
    ("the same job is fine without a rust-cache step",
     _CI + _sub(_UNCONDITIONAL_SAVE_JOB, "      - uses: Swatinem/rust-cache@v2\n", ""),
     _WARM, None),
    ("non-compile step env (FREENET_*) is ignored",
     _sub(_CI, 'FREENET_BACKOFF_BASE_SECS: "5"', 'FREENET_BACKOFF_BASE_SECS: "9"'),
     _WARM, None),
    ("nextest --profile is a test profile, not a cargo profile",
     _sub(_CI, "--profile ci -E", "--profile default -E"), _WARM, None),
    ]


def _borrower_cases() -> list[tuple[str, str, str, str | None]]:
    """(description, borrower text, warm text, as in ``_cases``)."""
    linker = "          CARGO_TARGET_X86_64_UNKNOWN_LINUX_GNU_RUSTFLAGS: -C link-arg=-fuse-ld=mold\n"
    b = _BORROWER
    return [
    ("borrower in step with the warm job", b, _WARM, None),
    ("borrower without a shared-key",
     _sub(b, "          shared-key: ci-${{ hashFiles('.github/workflows/ci-cache-warm.yml') }}-test_unit\n", ""),
     _WARM, "needs exactly one rust-cache step"),
    ("borrower names a job that writes no entry", _sub(b, "-test_unit", "-test_gone"), _WARM,
     "needs exactly one rust-cache step"),
    ("the warm job's key changed", b, _sub(_WARM, "key: ci-", "key: ci2-"),
     "needs exactly one rust-cache step"),
    ("borrower saves", _sub(b, "save-if: false", "save-if: true"), _WARM, "save-if: false"),
    ("borrower job env drift", _sub(b, "RUST_LOG: error", "RUST_LOG: warn"), _WARM,
     "job-level env differs"),
    ("borrower workflow-level env", _sub(b, "jobs:\n", "env:\n  CARGO_X: 1\njobs:\n"), _WARM,
     "workflow-level env differs"),
    ("borrower writes $GITHUB_ENV",
     _sub(b, "      - uses: dtolnay", "      - run: echo CARGO_X=1 >> $GITHUB_ENV\n      - uses: dtolnay"),
     _WARM, "$GITHUB_ENV differs"),
    ("borrower on another toolchain", _sub(b, "1.100.1", "1.99.0"), _WARM,
     "rust-toolchain inputs differs"),
    ("borrower on another rust-cache version", _sub(b, "rust-cache@v2", "rust-cache@v3"), _WARM,
     "actions up to the rust-cache step differs"),
    ("borrower adds a rust-cache input",
     _sub(b, "          save-if: false\n", "          save-if: false\n          prefix-key: x\n"), _WARM,
     "other rust-cache inputs"),
    ("borrower on another architecture",
     _sub(b, "ubicloud-standard-8", "ubicloud-standard-8-arm"), _WARM, "runner differs"),
    ("borrower off Ubicloud", _sub(b, "ubicloud-standard-8", "ubuntu-latest"), _WARM,
     "runner differs"),
    ("borrower selects one package",
     _sub(b, "--workspace --exclude ping-types", "-p freenet"), _WARM, "cargo rebuilds"),
    ("borrower builds in release mode",
     _sub(b, "cargo build --bin fdev", "cargo build --release --bin fdev"), _WARM, "cargo rebuilds"),
    ("borrower dropped --no-default-features",
     _sub(b, "--no-default-features --features", "--features"), _WARM, "cargo rebuilds"),
    ("borrower enables a feature the warm job does not",
     _sub(b, "--features trace", "--features trace,extra"), _WARM, "cargo rebuilds"),
    ("borrower and warm job on different GitHub-hosted runners",
     _sub(b, "ubicloud-standard-8", "ubuntu-latest"),
     _sub(_WARM, "ubicloud-standard-8", "macos-latest"), "runner differs"),
    ("borrower's test step lost the linker env",
     _sub(b, "          RUST_LOG: warn\n" + linker, "          RUST_LOG: warn\n"), _WARM,
     "cargo rebuilds"),
    ("borrower runs no cargo", b[:b.index("      - name: Build")], _WARM, "no cargo compile"),
    ("no job uses rust-cache", _sub(b, "Swatinem/rust-cache@v2", "actions/cache@v6"), _WARM,
     "no job uses Swatinem/rust-cache"),
    ]


_SINGLE_TOOLCHAIN = """\
jobs:
  lint:
    steps:
      - run: echo no cache here
  build:
    steps:
      - uses: dtolnay/rust-toolchain@stable
        if: env.go == 'true'
      - name: Keep only the pinned Rust toolchain
        if: env.go == 'true'
        shell: bash
        run: bash .github/scripts/keep_pinned_toolchain.sh
      - uses: Swatinem/rust-cache@v2
        if: env.go == 'true'
"""


def _single_toolchain_cases() -> list[tuple[str, str, str | None]]:
    """(description, workflow text, expected as in ``_cases``)."""
    t = _SINGLE_TOOLCHAIN
    keep = t[t.index("      - name: Keep"):t.index("      - uses: Swatinem")]
    toolchain = t[t.index("      - uses: dtolnay"):t.index("      - name: Keep")]
    bad = "job `build`: between its"
    return [
    ("other toolchains removed before the cache step", t, None),
    ("other toolchains not removed", _sub(t, keep, ""), bad),
    ("removed only after the cache step", _sub(t, keep, "") + keep, bad),
    ("removed before the toolchain is installed",
     _sub(_sub(t, keep, ""), toolchain, keep + toolchain), bad),
    ("removal commented out", _sub(t, "        run: bash", "        # run: bash"), bad),
    ("removal has another condition than the cache step",
     _sub(t, keep, keep.replace("'true'", "'false'")), bad),
    ("the conditions differ only inside a block",
     _sub(t, keep, keep.replace("env.go == 'true'", "|\n          env.go == 'false'"))
     .replace("rust-cache@v2\n        if: ", "rust-cache@v2\n        if: |\n          "), bad),
    ("no toolchain step at all", _sub(t, toolchain, ""), bad),
    ("removal not run with bash (Windows defaults to PowerShell)",
     _sub(t, "        shell: bash\n", ""), bad),
    ]


def self_test() -> int:
    failures = 0
    results = [(d, check(ci, warm), e) for d, ci, warm, e in _cases()]
    results += [(d, check_borrower(b, warm), e) for d, b, warm, e in _borrower_cases()]
    results += [(d, check_single_toolchain(t, "x.yml"), e)
                for d, t, e in _single_toolchain_cases()]
    for desc, errors, expect in results:
        joined = "\n".join(errors)
        ok = (not errors) if expect is None else (expect in joined)
        if ok:
            print(f"ok:   {desc}")
            continue
        failures += 1
        want = "no errors" if expect is None else f"an error containing {expect!r}"
        print(f"FAIL: {desc}: expected {want}, got:")
        for e in errors or ["(no errors)"]:
            print("  " + e.replace("\n", "\n  "))
    # The parser must actually see the commands, or every comparison is vacuous.
    sigs = compile_signatures(extract_job(_CI, "test_unit") or [])
    if len(sigs) != 3:
        failures += 1
        print(f"FAIL: expected 3 compile signatures in the CI fixture, got {sigs}")
    if failures:
        print(f"{failures} self-test case(s) failed")
        return 1
    print("all self-test cases passed")
    return 0


def main(argv: list[str]) -> int:
    if argv[1:] == ["--self-test"]:
        return self_test()
    if len(argv) < 4:
        print(__doc__)
        return 2
    ci_path, warm_path, borrower_path = map(Path, argv[1:4])
    warm_text = warm_path.read_text(encoding="utf-8")
    errors = check(ci_path.read_text(encoding="utf-8"),
                   warm_text, str(ci_path), str(warm_path))
    errors += check_borrower(borrower_path.read_text(encoding="utf-8"), warm_text,
                             str(borrower_path), str(warm_path))
    for path in argv[1:]:
        errors += check_single_toolchain(Path(path).read_text(encoding="utf-8"), path)
    for e in errors:
        print(f"ERROR: {e}\n")
    if errors:
        print(f"{len(errors)} cache-warm parity error(s)")
        return 1
    print(f"{warm_path} matches {ci_path} for every warm job, "
          f"and {borrower_path} can restore the entry it borrows")
    return 0


if __name__ == "__main__":
    sys.exit(main(sys.argv))
