#!/bin/bash
# 5d1091e on 2 hosts x 2 nodes: Rust scenarios + MP + Python vs Rust A/B (3 FS), then 16 in flight + live set.
cd "$(dirname "$0")"; source env.sh
W=$WORK
export LMC_STAGE=$W/mfs-rust-zc-stage/lmcache_l2_plugins
bash rustval2x2.sh > $W/rv2x2.log 2>&1
bash rustperf2x2.sh > $W/rp2x2.log 2>&1
echo RUN2X2B_DONE
