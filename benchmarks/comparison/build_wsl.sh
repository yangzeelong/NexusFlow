#!/usr/bin/env bash
# Builds all comparison programs inside WSL2. Not part of the CMake build.
# g++-11 and -O3 -DNDEBUG are what CMake's Release configuration uses for the
# NexusFlow side, so both sides of the comparison see the same code generator
# and the same optimisation level. oneTBB is the same 2021.13 as on Windows.
# Paths are supplied by the caller:
#   TASKFLOW_DIR, FASTFLOW_DIR, ONETBB_DIR (required); CMP_OUT_DIR (default /root).
set -eu
SRC="$(cd "$(dirname "$0")" && pwd)"
: "${TASKFLOW_DIR:?set TASKFLOW_DIR to the Taskflow include root}"
: "${FASTFLOW_DIR:?set FASTFLOW_DIR to the FastFlow include root}"
: "${ONETBB_DIR:?set ONETBB_DIR to the oneTBB install root}"
TF="$TASKFLOW_DIR"
FF="$FASTFLOW_DIR"
CXX=${CXX:-g++-11}
TBB="$ONETBB_DIR"
OUT="${CMP_OUT_DIR:-/root}"
mkdir -p "$OUT"
BB_CORE="$SRC/../../vendor/bb-core/include"

"$CXX" -O3 -DNDEBUG -std=c++17 -pthread -I "$TBB/include" -I "$BB_CORE" "$SRC/tbb_graph.cpp" \
    -o "$OUT/cmp_tbb" -L "$TBB/lib" -ltbb -Wl,-rpath,"$TBB/lib"
"$CXX" -O3 -DNDEBUG -std=c++17 -pthread -I "$TBB/include" -I "$BB_CORE" "$SRC/tbb_pipeline.cpp" \
    -o "$OUT/cmp_tbbpipe" -L "$TBB/lib" -ltbb -Wl,-rpath,"$TBB/lib"
"$CXX" -O3 -DNDEBUG -std=c++17 -pthread -I "$BB_CORE" "$SRC/raw_pipeline.cpp" -o "$OUT/cmp_raw"
"$CXX" -O3 -DNDEBUG -std=c++20 -pthread -I "$TF" -I "$BB_CORE" "$SRC/tf_pipeline.cpp" -o "$OUT/cmp_tf"

# FastFlow: header-only. Its inter-stage queues are unbounded by default
# (ff/config.hpp), so the program bounds them at --capacity itself. Windows is
# not supported here: the MSVC pthread shim lacks pthread_cond_timedwait.
"$CXX" -O3 -DNDEBUG -std=c++17 -pthread -I "$FF" -I "$BB_CORE" "$SRC/fastflow_pipeline.cpp" -o "$OUT/cmp_ff"
echo build-wsl-ok
