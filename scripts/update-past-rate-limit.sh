# shellcheck shell=bash
# Sourced by service-commands-systemd-e2e.sh; tested by
# update-past-rate-limit_test.sh.
#
# `freenet update` asks GitHub about the release without a token. GitHub allows
# 60 such requests an hour per network address, and a hosted runner can get an
# address that others have used up. Another try after some seconds is refused
# too, so this waits until the time GitHub gave, which the updater prints.

# Seconds to wait in all, over every call: GitHub's window is one hour. The
# job's timeout-minutes must leave room for it.
RATE_LIMIT_WAIT_LEFT=3900

# Run "$@", which runs `freenet update` and leaves its output in $out and its
# exit status in $rc, until GitHub does not refuse it. Any other outcome is the
# caller's to judge. Calls `fail`, which must exit, when the wait is too long.
update_past_rate_limit() {
    local wait
    while true; do
        "$@"
        # The updater also exits 2 when there is nothing to update.
        # shellcheck disable=SC2154 # the command sets rc and out
        if [ "$rc" -ne 2 ] || [[ $out != *"GitHub is rate-limiting release checks"* ]]; then
            return 0
        fi
        if [[ $out =~ retry\ automatically\ in\ about\ ([0-9]+)\ (minutes|seconds) ]]; then
            wait=${BASH_REMATCH[1]}
            if [ "${BASH_REMATCH[2]}" = minutes ]; then wait=$((wait * 60)); fi
            # The updater rounds down to whole minutes.
            wait=$((wait + 60))
        else
            wait=900
        fi
        if [ "$wait" -gt "$RATE_LIMIT_WAIT_LEFT" ]; then
            fail "INFRASTRUCTURE, not a product failure: GitHub rate-limits this runner, so the update was not tested. Run the job again later."
        fi
        RATE_LIMIT_WAIT_LEFT=$((RATE_LIMIT_WAIT_LEFT - wait))
        printf '::notice::GitHub rate-limits this runner; trying the update again in %s seconds\n' "$wait"
        sleep "$wait"
    done
}
