#!/bin/bash
# FloorGate regression rows (#6641) with pass thresholds.
# usage: scripts/lab_floor_regression.sh <outdir>      (REPS=3 by default)
#
# Runs the production FloorGate (the port in feat/floor-gate, copied into this
# lab branch) through the rows the productionize brief names, one rep at a
# time and niced, then checks each row's median against a threshold taken
# from the brief's lab numbers (cubic / floor / gatepr):
#   random 2% cold 8 MiB, 50 ms RTT      42.2 / 5.1 / 0.59 s   -> floor <= 2 x 5.1 s
#   random 5%                             68.8 / 6.6 / 0.61 s   -> floor <= 2 x 6.6 s
#   10 ms jitter + 2%                     52.3 / 8.8 / 41.2 s   -> floor <= 2 x 8.8 s
#   10 ms jitter + 5%                     83.9 / 10.1 / 60.2 s  -> floor <= 2 x 10.1 s
#   CoDel + jitter late joiner (share; drop)  0.51 / 0.51 / 0.49 ; 0.57 / 0.78 / 0.63 %
#                                         -> competitor share >= 0.41, burst drop <= 1.2 %
#   policer 10 Mbit, 64 KiB burst         7.39 / 7.37 / 7.29 s  -> floor <= 1.25 x 7.37 s
#   standing queue: 5 Mbit, 64 KiB drop-tail, a fixed 4.5 Mbit sender from
#   3 s into a 4 MiB transfer (the queue builds under a connection that saw
#   the empty path, then stays near full; ~7% of our packets overflow)
#                                         -> no loss excused (excused + partial
#                                            median 0); done within 120 s
# Run from a directory outside any worktree you care about; it builds the
# bench in this tree. Exit 0 when every row passes, 1 otherwise.
set -u
out=${1:?usage: lab_floor_regression.sh <outdir>}
REPS=${REPS:-3}
S="$(cd "$(dirname "$0")" && pwd)/lab_floor.sh"
mkdir -p "$out"
run() { name=$1; shift; [ -s "$out/$name.log" ] && return; "$S" "$@" >"$out/$name.log"; }
cold() { run "$1" quic_lab_cold LAB_CONTROLLER=floor LAB_SIZES_KIB=8192 LAB_DELAYS_MS=25 LAB_REPS=$REPS LAB_LIMIT_S=120 "${@:2}"; }
cold random_l0.02 LAB_LOSS=0.02
cold random_l0.05 LAB_LOSS=0.05
cold jitter_l0.02 LAB_JITTER_MS=10 LAB_LOSS=0.02
cold jitter_l0.05 LAB_JITTER_MS=10 LAB_LOSS=0.05
cold policer LAB_AQM=policer LAB_POLICER_KBPS=10000 LAB_POLICER_BURST=65536
cold standing_queue LAB_RATE_MBIT=5 LAB_QUEUE_KIB=64 LAB_BG_KBPS=4500 LAB_BG_START_MS=3000 LAB_SIZES_KIB=4096
run jitter_codel quic_lab_burst LAB_CONTROLLER=floor LAB_JITTER_MS=10 LAB_AQM=codel LAB_RATE_MBIT=5 LAB_DELAY_MS=62 LAB_QUEUE_KIB=256 LAB_CONNS=1 LAB_STREAM_KIB=8192 LAB_REPS=$REPS
python3 - "$out" <<'PY'
import re, sys, statistics as st
out = sys.argv[1]
def vals(name, pat, f=float):
    return [f(m) for m in re.findall(pat, open(f"{out}/{name}.log").read())]
fails = 0
def check(label, xs, ok, want):
    global fails
    if not xs:
        print(f"FAIL {label}: no samples"); fails += 1; return
    m = st.median(xs)
    good = ok(m)
    fails += not good
    print(f"{'PASS' if good else 'FAIL'} {label}: median {m:.3f} ({want}), n={len(xs)}, all={sorted(xs)}")
for name, limit in [("random_l0.02", 10.2), ("random_l0.05", 13.2), ("jitter_l0.02", 17.6),
                    ("jitter_l0.05", 20.2), ("policer", 9.2)]:
    # One LAB_ line per rep: ok=1 with its arrival time, or ok=0 (not done
    # within LAB_LIMIT_S, counted at the limit).
    xs = vals(name, r"ok=1 arrival_s=([\d.]+)") + [120.0] * len(vals(name, r"(ok=0)", str))
    check(name, xs, lambda m, l=limit: m <= l, f"<= {limit} s")
# Burst rows print one line per rep with the competitor's share.
# fg = [excused, partial, passed, untouched, veto, qcorr_cap, empty, busy]
fg = [list(map(int, m.split(", "))) for m in re.findall(r"fg=\[([\d, ]+)\]", open(f"{out}/standing_queue.log").read())]
check("standing_queue excused+partial", [f[0] + f[1] for f in fg], lambda m: m == 0, "== 0")
check("standing_queue done_s", vals("standing_queue", r"ok=1 arrival_s=([\d.]+)") +
      [120.0] * len(vals("standing_queue", r"(ok=0)", str)), lambda m: m < 120, "< 120 s")
check("jitter_codel share", vals("jitter_codel", r"comp_share=([\d.]+)"), lambda m: m >= 0.41, ">= 0.41")
drops = [100 * int(d) / int(s) for s, d in re.findall(r"burst_datagrams=(\d+) burst_dropped~=(\d+)",
         open(f"{out}/jitter_codel.log").read()) if int(s)]
check("jitter_codel drop%", drops, lambda m: m <= 1.2, "<= 1.2 %")
sys.exit(1 if fails else 0)
PY
