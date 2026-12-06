#!/bin/bash
# usage: lab_floor.sh <test> <env assignments...>   (runs one lab test, prints LAB_ lines)
t=$1; shift
cd "$(dirname "$0")/.."
env FREENET_QUIC_LAB=1 "$@" nice cargo test --release -p freenet --features bench --bench transport_manual "$t" -- --nocapture --test-threads=1 2>&1 | grep -E "LAB_|panicked|error|FGDBG|FGEV"
