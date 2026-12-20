#!/usr/bin/env python3
"""Count the OLD node's own update checks in the mock's request log.

Used by rehearse.sh. A check counts when it asks the mock for
/freenet/freenet-core/releases/latest with the updater's user agent, after the
service was started (line `start` of the log) and before the platform archive
was first downloaded. The updated binary makes later checks with the same user
agent, and while the target is the current latest release the real GitHub
gives the identical answer, so only this window proves the old updater asked
the mock.

The tag and asset name are passed without a leading slash: Git Bash rewrites
"/freenet/..." arguments into Windows paths on their way to python.exe.
Prints the count; exits non-zero if the log cannot be read.
"""

import json
import sys

# GITHUB_USER_AGENT in crates/core/src/bin/commands/auto_update.rs, the same in
# every release this rehearsal accepts (0.2.172 and later).
UPDATER_UA = "freenet-updater"
LATEST = "/freenet/freenet-core/releases/latest"


def main():
    log_path, tag, name = sys.argv[1], sys.argv[3], sys.argv[4]
    try:
        start = int(sys.argv[2])
    except ValueError:
        sys.exit(f"bad start line {sys.argv[2]!r} (requests.at-start)")
    archive = f"/freenet/freenet-core/releases/download/{tag}/{name}"
    rows = []
    with open(log_path, encoding="utf-8") as f:
        for i, line in enumerate(f):
            if i < start or not line.strip():
                continue
            try:
                rows.append(json.loads(line))
            except json.JSONDecodeError:
                # The mock may be mid-append while the updated node polls.
                continue
    first_archive = min(
        (r["t"] for r in rows if r["path"] == archive and r["status"] == 200),
        default=None,
    )
    if first_archive is None:
        print(0)
        return
    print(
        sum(
            1
            for r in rows
            if r["path"] == LATEST and r.get("ua") == UPDATER_UA and r["t"] < first_archive
        )
    )


if __name__ == "__main__":
    main()
