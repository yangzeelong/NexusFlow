#!/usr/bin/env bash
# Builds all comparison programs inside WSL2. Not part of the CMake build.
# g++-11 and -O3 -DNDEBUG are what CMake's Release configuration uses for the
# NexusFlow side, so both sides of the comparison see the same code generator
# and the same optimisation level. oneTBB is the same 2021.13 as on Windows.
set -eu
SRC="$(cd "$(dirname "$0")" && pwd)"
TF=/mnt/c/Code/3rdparty/taskflow
FF=/mnt/c/Code/3rdparty/fastflow
CXX=${CXX:-g++-11}
TBB=/root/onetbb-install
CONTAINERS="$SRC/../../vendor/containers/include"

"$CXX" -O3 -DNDEBUG -std=c++17 -pthread -I "$TBB/include" -I "$CONTAINERS" "$SRC/tbb_graph.cpp" \
    -o /root/cmp_tbb -L "$TBB/lib" -ltbb -Wl,-rpath,"$TBB/lib"
"$CXX" -O3 -DNDEBUG -std=c++17 -pthread -I "$TBB/include" -I "$CONTAINERS" "$SRC/tbb_pipeline.cpp" \
    -o /root/cmp_tbbpipe -L "$TBB/lib" -ltbb -Wl,-rpath,"$TBB/lib"
"$CXX" -O3 -DNDEBUG -std=c++17 -pthread -I "$CONTAINERS" "$SRC/raw_pipeline.cpp" -o /root/cmp_raw
"$CXX" -O3 -DNDEBUG -std=c++20 -pthread -I "$TF" -I "$CONTAINERS" "$SRC/tf_pipeline.cpp" -o /root/cmp_tf

# FastFlow: header-only. Its inter-stage queues are unbounded by default
# (ff/config.hpp), so the program bounds them at --capacity itself. Windows is
# not supported here: the MSVC pthread shim lacks pthread_cond_timedwait.
"$CXX" -O3 -DNDEBUG -std=c++17 -pthread -I "$FF" -I "$CONTAINERS" "$SRC/fastflow_pipeline.cpp" -o /root/cmp_ff
echo build-wsl-ok
