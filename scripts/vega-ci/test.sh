#!/usr/bin/env bash
# Tests for the parts of scripts/vega-ci that work without a VM.
set -euo pipefail
cd "$(dirname "$0")"

tmp=$(mktemp -d)
trap 'rm -rf "$tmp"' EXIT
fails=0
check() { # check WHAT WANT GOT
    if [[ $2 == "$3" ]]; then echo "ok - $1"; else echo "FAIL - $1: want '$2', got '$3'"; fails=$((fails + 1)); fi
}

for script in vega-ci-vm install-host.sh guest/*.sh dispatch/vega-ci-dispatch dispatch/*.sh; do
    check "$script parses" 0 "$(bash -n "$script" && echo 0)"
done

# Forks are refused inside the VM.
hook() { # hook EVENT_JSON
    echo "$1" > "$tmp/event.json"
    GITHUB_EVENT_PATH=$tmp/event.json GITHUB_REPOSITORY=o/r bash guest/job-started.sh > /dev/null 2>&1 && echo runs || echo refused
}
check "a branch of the repo" runs "$(hook '{"pull_request":{"head":{"repo":{"full_name":"o/r"}}}}')"
check "a fork" refused "$(hook '{"pull_request":{"head":{"repo":{"full_name":"x/r"}}}}')"
check "a deleted fork" refused "$(hook '{"pull_request":{"head":{"repo":null}}}')"
check "a push" runs "$(hook '{"ref":"refs/heads/main"}')"
check "an unreadable event" refused "$(hook 'not json')"

# The dispatcher, with GitHub and the host replaced.
# shellcheck source=dispatch/vega-ci-dispatch
source dispatch/vega-ci-dispatch
vm='{"status":"online","busy":false,"labels":[{"name":"vega"}]}'
gh() {
    case "$*" in
        *actions/runners*) jq -c '.[]' <<<"[$vm, ${vm/false/true}, ${vm/online/offline}, ${vm/vega/self-hosted}]" ;;
        *status=queued*) printf '1\n2\n' ;;
        *status=in_progress*) printf '2\n3\n' ;;
        *runs/1/jobs*) echo '{"jobs":[{"status":"queued","labels":["ubicloud-standard-16"]}]}' ;;
        *runs/2/jobs*) echo '{"jobs":[{"status":"completed","labels":["x"]},{"status":"queued","labels":["vega"]}]}' ;;
        *runs/3/jobs*) echo '{"jobs":[{"status":"in_progress","labels":["vega"]}]}' ;;
        *) echo "$*" >> "$tmp/gh.log" ;;
    esac
}
check "only our online VMs count" "2 1" "$(count_runners)"

timeout() { shift; "$@"; }
move_stranded 2> /dev/null
check "only the run that waits for a VM starts again" \
    "run cancel 2,run watch 2,run rerun 2" \
    "$(sed 's| --repo freenet/freenet-core||' "$tmp/gh.log" | paste -sd,)"
unset -f timeout

slot() { slot_is_free 1 && echo free || echo taken; }
on_host() { printf 'vega-2-17\nvega-11-17\nwarm-17\n'; }
check "VMs of other slots do not matter" free "$(slot)"
on_host() { printf 'vega-2-17\nvega-1-17\n'; }
check "a VM of this slot does" taken "$(slot)"
on_host() { return 255; }
check "no answer from the host is not a free slot" taken "$(slot)"

((fails == 0)) || { echo "$fails failed"; exit 1; }
