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

# Forks are refused inside the VM. Refusing must switch it off: the runner goes
# on with `if: always()` steps after a hook that only fails. The stub ends the
# hook the way a dead machine would, on the third call: the first two fail.
mkdir "$tmp/bin"
printf '#!/bin/sh\necho "$*" >> "%s/sudo.log"\n[ $(wc -l < "%s/sudo.log") -lt 3 ] || kill -9 $PPID\nexit 1\n' "$tmp" "$tmp" > "$tmp/bin/sudo"
chmod +x "$tmp/bin/sudo"
hook() { # hook EVENT_JSON
    local rc=0
    : > "$tmp/sudo.log"
    echo "$1" > "$tmp/event.json"
    PATH=$tmp/bin:$PATH GITHUB_EVENT_PATH=$tmp/event.json GITHUB_REPOSITORY=o/r \
        bash -e -o pipefail guest/job-started.sh > /dev/null 2>&1 || rc=$?
    echo "$rc $(sort -u "$tmp/sudo.log")"
}
off='137 systemctl poweroff --force --force'
check "a branch of the repo" "0 " "$(hook '{"pull_request":{"head":{"repo":{"full_name":"o/r"}}}}')"
check "a push" "0 " "$(hook '{"ref":"refs/heads/main"}')"
check "a fork" "$off" "$(hook '{"pull_request":{"head":{"repo":{"full_name":"x/r"}}}}' 2> /dev/null)"
check "a deleted fork" "$off" "$(hook '{"pull_request":{"head":{"repo":null}}}' 2> /dev/null)"
check "an unreadable event" "$off" "$(hook 'not json' 2> /dev/null)"
check "an empty event" "$off" "$(hook '' 2> /dev/null)"
check "the image has the hook" 1 "$(grep -c '^echo .ACTIONS_RUNNER_HOOK_JOB_STARTED=/opt/vega-ci/job-started.sh. >> /home/runner/actions-runner/.env' guest/setup.sh)"
check "the image gets the file" 1 "$(grep -c 'job-started.sh:/opt/vega-ci/job-started.sh' vega-ci-vm)"

# The firewall, in a network namespace of its own. Only one user exists in there,
# so it plays the VM user first and somebody else second.
firewall() { # firewall VM_UID: reaches a closed port on loopback, or not
    sed -e "s/\"ci-vm\"/$1/" firewall.nft > "$tmp/fw.nft"
    unshare -rn bash -c '
        ip link set lo up && nft -f "$1" || { echo broken; exit; }
        rc=0; timeout 2 bash -c ": > /dev/tcp/127.0.0.1/9" 2> /dev/null || rc=$?
        ((rc == 124)) && echo blocked || echo answered' - "$tmp/fw.nft"
}
if unshare -rn nft list tables 2> /dev/null; then
    check "the VM user cannot reach the host" blocked "$(firewall 0)"
    # A closed port answers with a packet of the kernel, which has no user.
    check "others can, and the kernel can answer" answered "$(firewall 4242)"
else
    echo "skip - firewall behaviour (needs nft and user namespaces)"
fi

# The host side, with everything that needs root replaced.
host() ( # host COMMAND...
    export VEGA_CI_ROOT=$tmp/root
    # shellcheck source=vega-ci-vm
    source ./vega-ci-vm
    as_vm_user() { "$@"; }
    systemctl() { return 1; }
    install() { cp "${@: -2}"; }
    qemu-img() {
        case $1 in
            convert) cp "${@: -2}" ;;
            info) sed 's/.*/{"full-backing-filename":"&"}/' "${@: -1}" ;;
        esac
    }
    "$@" 2> /dev/null
)
reset() { # reset CONSOLE_LINE...
    rm -rf "$tmp/root"
    mkdir -p "$tmp/root/run/vm-1" "$tmp/root/run/vm-2" "$tmp/root/cache"
    echo old > "$tmp/root/cache/cache-old.qcow2"
    echo unused > "$tmp/root/cache/cache-unused.qcow2"
    ln -s "$tmp/root/cache/cache-old.qcow2" "$tmp/root/cache/current.qcow2"
    echo new > "$tmp/root/run/vm-1/cache.qcow2"
    echo "$tmp/root/cache/cache-old.qcow2" > "$tmp/root/run/vm-2/cache.qcow2"
    printf '%s\n' "$@" > "$tmp/root/run/vm-1/console.log"
}
keep() { host cmd_keep_cache vm-1 || true; cat "$tmp/root/cache/current.qcow2"; }
reset 'vega-ci: exited 0' 'vega-ci: clean shutdown'
check "a good build becomes the cache" new "$(keep)"
check "the cache of a running VM stays, others go" "cache-old.qcow2 cache-vm-1.qcow2 current.qcow2" \
    "$(cd "$tmp/root/cache" && echo ./* | sed 's|\./||g')"
reset 'vega-ci: exited 101' 'vega-ci: clean shutdown'
check "a failed build does not" old "$(keep)"
reset 'vega-ci: exited 0'
check "a cache that was not unmounted does not" old "$(keep)"
starts() ( # starts UID_IN_RULES: whether a VM starts with these firewall rules
    # shellcheck source=vega-ci-vm
    source ./vega-ci-vm
    id() { echo 1101; }
    nft() { printf 'type filter hook output\nmeta skuid %s jump vm\ndrop\n' "$loaded_uid"; }
    systemd-run() { echo started; }
    loaded_uid=$1
    start_vm x "$tmp" 2> /dev/null || true
)
check "a VM starts behind the firewall" started "$(starts 1101)"
check "not behind one for another user" "" "$(starts 999)"

# The dispatcher, with GitHub and the host replaced.
# shellcheck source=dispatch/vega-ci-dispatch
source dispatch/vega-ci-dispatch
vm='{"status":"online","busy":false,"labels":[{"name":"vega"}]}'
old=2020-01-01T00:00:00Z new=$(date -u +%Y-%m-%dT%H:%M:%SZ)
gh() {
    case "$*" in
        *actions/runners*) jq -c '.[]' <<<"[$vm, ${vm/false/true}, ${vm/online/offline}, ${vm/vega/self-hosted}]" ;;
        *status=queued*) printf '%s\n' '1 1 a s' '2 2 b s' '4 1 d s' '5 1 e s' '6 3 f s' ;;
        *status=in_progress*) printf '%s\n' '2 2 b s' '3 1 c s' ;;
        *git/ref/heads/e*) echo newer ;;
        *git/ref/heads/*) echo s ;;
        *runs/1/jobs*) echo '{"jobs":[{"status":"queued","created_at":"'$old'","labels":["ubicloud-standard-16"]}]}' ;;
        *runs/[256]/jobs*) echo '{"jobs":[{"status":"completed","created_at":"'$old'","labels":["x"]},{"status":"queued","created_at":"'$old'","labels":["vega"]}]}' ;;
        *runs/3/jobs*) echo '{"jobs":[{"status":"in_progress","created_at":"'$old'","labels":["vega"]}]}' ;;
        *runs/4/jobs*) echo '{"jobs":[{"status":"queued","created_at":"'$new'","labels":["vega"]}]}' ;;
        *)
            echo "$*" >> "$tmp/gh.log"
            # GitHub refuses the first two attempts, as while a job still stops.
            [[ $* != *rerun* ]] || (($(grep -c rerun "$tmp/gh.log") > 2))
            ;;
    esac
}
sleep() { :; }
check "only our idle online VMs count" 1 "$(count_idle)"
check "the choice script reads what the dispatcher writes" simulation=vega \
    "$(VEGA_CI=$(status_value 1) EVENT_NAME=pull_request HEAD_REPO=o/r REPO=o/r bash ../ci_pick_runner.sh 2> /dev/null)"
move_stranded 2> /dev/null
# Run 5 has a newer push, and run 6 was started again twice already.
check "only the run that waited long for a VM starts again" \
    "run cancel 2,run rerun 2,run rerun 2,run rerun 2,run cancel 5" \
    "$(sed 's| --repo freenet/freenet-core||' "$tmp/gh.log" | paste -sd,)"
gh() { echo '{"message":"Bad gateway"}'; return 1; }
check "a failed listing is not a count" failed "$(count_idle || echo failed)"

slot() { slot_is_free 1 && echo free || echo taken; }
on_host() { printf 'vega-2-17\nvega-11-17\nwarm-17\n'; }
check "VMs of other slots do not matter" free "$(slot)"
on_host() { printf 'vega-2-17\nvega-1-17\n'; }
check "a VM of this slot does" taken "$(slot)"
on_host() { return 255; }
check "no answer from the host is not a free slot" taken "$(slot)"

((fails == 0)) || { echo "$fails failed"; exit 1; }
