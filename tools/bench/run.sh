#!/bin/bash
# Copyright (c) 2026 Jihyeon Gim
# SPDX-License-Identifier: MIT OR Apache-2.0
#
# Blocking calls of the crate against the same calls made from C, in turn.
#
#   tools/bench/run.sh <pool> <output file> [rounds]
#
# Needs a DAOS client with its headers, a C compiler and cargo. CLASSES
# (default "S1 SX") and OPS (default 2000) choose what is run. The output
# file must not exist; it gets one JSON line per result. The medians over
# the rounds are printed at the end, where python3 is there to compute them.

set -euo pipefail

pool=${1:?usage: tools/bench/run.sh <pool> <output file> [rounds]}
out=${2:?usage: tools/bench/run.sh <pool> <output file> [rounds]}
rounds=${3:-5}
case $out in /*) ;; *) out=$PWD/$out ;; esac
if [ -e "$out" ]; then
    echo "$out exists" >&2
    exit 1
fi
root=$(cd "$(dirname "$0")/../.." && pwd)
work=$(mktemp -d)
trap 'rm -rf "$work"' EXIT

"${CC:-cc}" -O2 -Wall -Wextra -o "$work/bench" "$root/tools/bench/bench.c" \
    -ldfs -ldaos -ldaos_common -lgurt -luuid
cd "$root"
cargo build --quiet --release --features eq --example bench
rust=${CARGO_TARGET_DIR:-$root/target}/release/examples/bench

: >"$out"
run() { # rust|c class round
    if [ "$1" = rust ]; then
        "$rust" call pool="$pool" class="$2" ops="${OPS:-2000}" round="$3" >>"$out"
    else
        "$work/bench" call pool="$pool" class="$2" ops="${OPS:-2000}" round="$3" >>"$out"
    fi
}
for class in ${CLASSES:-S1 SX}; do
    for round in $(seq 1 "$rounds"); do
        # The order changes, so a drift of the system hits both alike.
        if [ $((round % 2)) = 1 ]; then order="rust c"; else order="c rust"; fi
        for lang in $order; do run "$lang" "$class" "$round"; done
    done
done

command -v python3 >/dev/null || exit 0
python3 - "$out" <<'PY'
import json, statistics, sys
runs = {}
for line in open(sys.argv[1]):
    r = json.loads(line)
    runs.setdefault((r["class"], r["what"], r["size"]), {}).setdefault(r["lang"], []).append(r["p50_ns"])
print(f"{'class':6}{'call':12}{'bytes':>6}{'rust ns':>12}{'c ns':>12}{'ratio':>8}  apart")
for (cl, what, size), v in runs.items():
    a, b = v["rust"], v["c"]
    m, n = statistics.median(a), statistics.median(b)
    apart = "yes" if min(a) > max(b) or max(a) < min(b) else "no"
    print(f"{cl:6}{what:12}{size:6}{m:12.0f}{n:12.0f}{m / n:8.3f}  {apart}")
PY
