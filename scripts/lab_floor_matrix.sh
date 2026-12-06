#!/bin/bash
# FloorGate lab matrix (#6641). usage: lab_floor_matrix.sh <outdir> <row-group>
# Each row appends raw LAB_ lines to <outdir>/<row>.log. Reps run sequentially.
out=$1; grp=$2; REPS=${REPS:-5}
S="$(dirname "$0")/lab_floor.sh"
mkdir -p "$out"
run() { name=$1; shift; echo "== $name" >>"$out/$name.log"; "$S" "$@" >>"$out/$name.log"; }
case $grp in
random)
  for loss in 0.01 0.02 0.05; do for d in 25 75; do for c in floor gatepr cubic; do
    run random_${c}_l${loss}_d${d} quic_lab_cold LAB_CONTROLLER=$c LAB_LOSS=$loss LAB_DELAYS_MS=$d LAB_SIZES_KIB=8192 LAB_REPS=$REPS LAB_LIMIT_S=${LIMIT:-120}
  done; done; done;;
contention)
  # 5 Mbit, 125 ms RTT; 8 MiB burst stream on one connection against a competing flow
  for aqm in codel pie; do for c in floor gatepr cubic; do
    run cont_${c}_${aqm} quic_lab_burst LAB_CONTROLLER=$c LAB_AQM=$aqm LAB_RATE_MBIT=5 LAB_DELAY_MS=62 LAB_QUEUE_KIB=256 LAB_CONNS=1 LAB_STREAM_KIB=8192 LAB_REPS=$REPS
  done; done
  for q in 32 256; do for c in floor gatepr cubic; do
    run cont_${c}_dt${q} quic_lab_burst LAB_CONTROLLER=$c LAB_RATE_MBIT=20 LAB_DELAY_MS=25 LAB_QUEUE_KIB=$q LAB_CONNS=1 LAB_STREAM_KIB=8192 LAB_REPS=$REPS
  done; done;;
mixed)
  for c in floor gatepr cubic; do
    run mixed_${c}_codel_l1 quic_lab_burst LAB_CONTROLLER=$c LAB_AQM=codel LAB_LOSS=0.01 LAB_RATE_MBIT=5 LAB_DELAY_MS=62 LAB_QUEUE_KIB=256 LAB_CONNS=1 LAB_STREAM_KIB=8192 LAB_REPS=$REPS
  done;;
policer)
  # 10 Mbit policer, 64 KiB burst, no queue, 50 ms RTT, 8 MiB cold transfer
  for c in floor gatepr cubic; do
    run policer_${c} quic_lab_cold LAB_CONTROLLER=$c LAB_AQM=policer LAB_POLICER_KBPS=10000 LAB_POLICER_BURST=65536 LAB_DELAYS_MS=25 LAB_SIZES_KIB=8192 LAB_REPS=$REPS LAB_LIMIT_S=${LIMIT:-120}
  done;;
jitter)
  for loss in 0.02 0.05; do for c in floor gatepr cubic; do
    run jitter_${c}_l${loss} quic_lab_cold LAB_CONTROLLER=$c LAB_JITTER_MS=10 LAB_LOSS=$loss LAB_DELAYS_MS=25 LAB_SIZES_KIB=8192 LAB_REPS=$REPS LAB_LIMIT_S=${LIMIT:-120}
  done; done
  for c in floor gatepr cubic; do
    run jitter_policer_${c} quic_lab_cold LAB_CONTROLLER=$c LAB_JITTER_MS=10 LAB_AQM=policer LAB_POLICER_KBPS=10000 LAB_POLICER_BURST=65536 LAB_DELAYS_MS=25 LAB_SIZES_KIB=8192 LAB_REPS=$REPS LAB_LIMIT_S=${LIMIT:-120}
    run jitter_codel_${c} quic_lab_burst LAB_CONTROLLER=$c LAB_JITTER_MS=10 LAB_AQM=codel LAB_RATE_MBIT=5 LAB_DELAY_MS=62 LAB_QUEUE_KIB=256 LAB_CONNS=1 LAB_STREAM_KIB=8192 LAB_REPS=$REPS
  done;;
clean)
  for d in 25 75; do for c in floor gatepr cubic; do
    run clean_${c}_d${d} quic_lab_cold LAB_CONTROLLER=$c LAB_DELAYS_MS=$d LAB_SIZES_KIB=1024,8192 LAB_REPS=$REPS
  done; done;;
esac
