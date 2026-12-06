#!/bin/bash
grep -o "LAB_[A-Z]* .*" | grep -o "rep=[0-9]\|arrival_s=[0-9.]*\|done_s_p50=[0-9.]*\|comp_share=[0-9.]*\|burst_datagrams=[0-9]* burst_dropped~=[0-9]*\|fg=\[[0-9, ]*\]\|ok=0" | paste -sd' ' | sed 's/rep=/\nrep=/g'
