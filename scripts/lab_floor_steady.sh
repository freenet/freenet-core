#!/bin/bash
# Steady-state fairness (#6641): one long-lived stream of ours against the lab's
# Reno-style competitor (quic_lab_burst). The competitor runs alone for WARM-MEASURE s,
# then MEASURE s alone (baseline), then our stream starts and the competitor is measured
# for MEASURE s while sharing (comp_share = during/baseline; 0.5 is an even split).
# usage: lab_floor_steady.sh <outdir>   (cwd must not be inside the worktree: fmt hook)
out=$1; REPS=${REPS:-3}; M=${MEASURE:-60}
S="$(dirname "$0")/lab_floor.sh"
mkdir -p "$out"
for aqm in codel none; do for loss in 0 0.01; do for c in floor gatepr cubic; do
  q=256; [ $aqm = none ] && q=512
  n=steady_${c}_${aqm}_l${loss}
  echo "== $n" >>"$out/$n.log"
  "$S" quic_lab_burst LAB_CONTROLLER=$c LAB_AQM=$aqm LAB_LOSS=$loss LAB_RATE_MBIT=5 LAB_DELAY_MS=62 LAB_QUEUE_KIB=$q LAB_CONNS=1 LAB_STREAM_KIB=65536 LAB_WARM_S=$M LAB_MEASURE_S=$M LAB_LIMIT_S=$((M+10)) LAB_REPS=$REPS >>"$out/$n.log"
done; done; done
