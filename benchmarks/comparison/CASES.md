# Comparison cases (C1–C8)

The measurement programs in this directory (`cmp_raw`, `cmp_tbb`, `cmp_tbbpipe`,
`cmp_tf`, `cmp_ff`) and the framework's own `benchmarks/pipeline_benchmark` are
driven with the same eight case definitions below. This file is the contract:
the numbers in `COMPARISON.md` / `PERFORMANCE.md` are only meaningful with the
exact command lines from here.

**No cell in this file is an estimate.** A case is either measured (✓, a run
exists) or unavailable (—, and the reason is listed). If a future table ever
quotes a derived number, it must be written with `~` plus the formula; that is
not the case anywhere today.

## Protocol

| Item | Value |
| --- | --- |
| Machine | i7-14700KF, 28 logical CPUs |
| Affinity | `--cpus 8` (first 8 logical CPUs) on both sides |
| Warm-up | 1 s per run (`--warmup-ms 1000`; NexusFlow: one discarded repetition) |
| Measured window | 30 s for the `--iters 0` cases (C1–C4), 60 s for the loaded ones (C5–C8) |
| Repetitions | 3, median reported |
| Machine state | idle: raw's six threads spin on the pinned cores, so a co-scheduled process costs it throughput (its C1 spread is ~19%, the other rows 1–7%) |
| Toolchain | WSL2, g++-11 `-O3 -DNDEBUG` (FastFlow only builds there) |
| NexusFlow side | `build/benchmarks/pipeline_benchmark`, same duration + `--repeat 3` |

Binaries are produced by `build_wsl.sh` (all five `cmp_*` under `/root`) and by
CMake (`pipeline_benchmark`). `build_win.bat` builds the four MSVC-able ones;
FastFlow is WSL2-only (see `COMPARISON.md`).

```bash
CMP=${CMP_DIR:-/root}
NF=${NF_BENCH:-build/benchmarks/pipeline_benchmark}
COMMON="--seconds 30 --warmup-ms 1000 --cpus 8"
COMMON_L="$COMMON --seconds 60"
```

## What is recorded

Every `cmp_*` run prints one `cmp,` row plus `rss,` and `rsspeak,`:

| # | Field | Meaning |
| --- | --- | --- |
| 1 | impl | `raw`, `tbb-flow`, `tbb-pipeline`, `taskflow`, `fastflow` |
| 2 | label | free-form tag (`--label`), the case id |
| 3 | workers | concurrency (`--workers`) |
| 4 | capacity | per-edge queue depth (`--capacity`) |
| 5 | iters | compute iterations per stage |
| 6 | wallSeconds | measured window, wall clock |
| 7 | delivered | frames the sink consumed inside the window |
| 8 | cpuSeconds | process CPU (user + kernel) inside the window |
| 9 | usPerFrame | `cpuSeconds * 1e6 / delivered` |
| 10–12 | p50/p95/p99 | sink-side latency, microseconds |
| 13–20 | stages, slowStage, slowUs, payloadBytes, fps, burst, periodMs, branches | the case coordinates |
| — | `rss,<MiB>` | whole-process resident set at the end of the run |
| — | `rsspeak,<MiB>` | maximum resident set, sampled every 50 ms |

NexusFlow's harness prints its own `csv,` row: shape (`topology`, `modules`,
`branches`), `capacity`, payload name, fresh flag, repetition, `delivered`,
throughput, `cpuSeconds`, `cores` (CPU/wall), latency avg/p50/p95/p99/min/max,
`rssStart`/`rssPeak`/`rssEnd`, `edgeDepthMax`, `stopMs`, `cyclesPerMsg`,
`poolSize`, queue-full policy, `slowStage`/`slowUs`.

So CPU and RSS are recorded on both sides: CPU as process user+kernel seconds,
RSS as whole-process resident memory (end and peak).

## Support matrix

`✓` = measured by this harness; `—` = not available, with the reason below.

| Case | raw | tbb-flow | tbb-pipeline | taskflow | fastflow | NexusFlow |
| --- | --- | --- | --- | --- | --- | --- |
| C1 stage depth | ✓ | ✓ | ✓ (2/4/8/16) | ✓ (2/4/8/16) | ✓ (8/16 pinned: see note) | ✓ |
| C2 one slow stage | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| C3 video payload | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ (needs `--payload-fresh`) |
| C4 fan-out diamond | ✓ | — | — | — | — | ✓ (`--sync-inputs`) |
| C5 worker count | — | ✓ (4/8) | ✓ | ✓ | — | ✓ (`--pool-size`) |
| C6 queue capacity | ✓ | ✓ | ✓ | — | ✓ | ✓ |
| C7 fixed rate | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |
| C8 burst | ✓ | ✓ | ✓ | ✓ | ✓ | ✓ |

Why the gaps exist:

- **tbb-flow / tbb-pipeline / taskflow / fastflow, C4.** `--branches` is rejected
  at startup. TBB's `flow::graph` needs a fixed-width `join_node`, and
  `parallel_pipeline` / `tf::Pipeline` / `ff_pipeline` have no per-token
  fan-out/fan-in at all. raw (hand-written joiner) and NexusFlow
  (`--topology diamond --sync-inputs`) are the two implementations of C4.
- **raw / fastflow, C5.** One thread per stage; `--workers` is accepted but
  ignored, so there is no row to report.
- **tbb-flow, C5 at 1–2 workers.** `—`, not 0: with at most two arena slots the
  graph does not advance at all (60 s window, 0 frames delivered, ≈0.1 s CPU).
  The cell is written as unavailable because "cannot run" is not "runs at zero".
- **fastflow, C1 at 8/16 stages.** Measured, and kept as measured: one thread per
  node means 10/18 threads, and pinned to the same 8 logical CPUs as every other
  row they livelock on the bounded queues (28 K / 5.8 K frames/s). Control run
  with the pin removed, same binary and window: 64.1 M frames/s at p50 2 µs. The
  pinned numbers stay because they are what FastFlow does under the comparison's
  8-core budget; the unpinned run is the evidence for the cause.
- **taskflow, C6.** `tf::Pipeline` has no user-visible queue; `--capacity` does
  nothing.
- **NexusFlow, C7/C8.** `pipeline_benchmark` paces its active source module
  (`SourceModule`) with `--fps` or `--burst N --period-ms N`, so the source emits
  at a fixed rate exactly like the comparison harness. Pacing is rejected for
  `--topology inject`, which has a passive source (the caller is the producer).
  Loaded cases must also pass `--workload compute --compute-iters 500` so the
  per-stage work matches `--iters 500` on the comparison side.
- **C6 with `--capacity 0`** means "each implementation's own default": raw
  4096 frames, tbb-flow 1,048,576 in flight, tbb-pipeline 1,024 tokens, fastflow
  unbounded, NexusFlow derives the depth from the payload. Rows with `0` are not
  comparable across implementations; use 4/64/256 for comparisons.

## C1 — stage depth

Varies the chain length; `--iters 0` isolates per-hop pipeline cost.

FastFlow at 8 and 16 stages is measured but degraded: one thread per node gives
10/18 threads, and pinned to 8 CPUs they livelock on the bounded queues. The
numbers are kept (see the note under the support matrix); the unpinned control
run is the evidence for the cause.

```bash
for s in 2 4 8 16; do
  $CMP/cmp_raw     $COMMON --stages $s --iters 0 --label C1-s$s
  $CMP/cmp_tbb     $COMMON --stages $s --iters 0 --label C1-s$s
  $CMP/cmp_tbbpipe $COMMON --stages $s --iters 0 --label C1-s$s
  $CMP/cmp_tf      $COMMON --stages $s --iters 0 --label C1-s$s
  $CMP/cmp_ff      $COMMON --stages $s --iters 0 --label C1-s$s
  # NexusFlow --modules counts source and sink too: stages + 2.
  $NF --topology linear --modules $((s + 2)) --capacity 64 \
      --duration 30 --repeat 3 --cpus 8 --label C1-s$s
done
```

## C2 — one slow stage

One stage sleeps 2 ms; `--slow-stage` is **0-based** on both sides (the same
numbering `pipeline_benchmark` uses).

```bash
for k in 0 1 2 3; do
  for exe in raw tbb tbbpipe tf ff; do
    $CMP/cmp_$exe $COMMON --stages 4 --iters 0 --slow-stage $k --slow-us 2000 --label C2-k$k
  done
  $NF --topology linear --modules 6 --capacity 64 \
      --slow-stage $k --slow-us 2000 \
      --duration 30 --repeat 3 --cpus 8 --label C2-k$k
done
```

## C3 — video-sized payload (four combinations)

1080p = 1920×1080; **2K = QHD, 2560×1440** — the same definition as
`benchmarks/harness/BenchmarkNodes.hpp` (`2k-rgb`, `2k-yuv420`). yuv420p is 1.5 B/px,
rgb24 is 3 B/px.

| Name (cmp) | Name (NexusFlow) | Bytes/frame |
| --- | --- | --- |
| `yuv420-1080p` | `1080p-yuv420` | 3,110,400 |
| `rgb24-1080p` | `1080p-rgb` | 6,220,800 |
| `yuv420-2k` | `2k-yuv420` | 5,529,600 |
| `rgb24-2k` | `2k-rgb` | 11,059,200 |

Scope: one fresh buffer per frame (allocation + zero fill), carried by pointer
through every stage, freed at the sink. **No stage reads the pixels** — the
NexusFlow harness carries the payload without touching it, so scanning pixels
here would compare a bandwidth-bound stage against a pointer-only one. NexusFlow
must be run with `--payload-fresh`; without it one buffer is reused and the run
measures pointer passing only. `--capacity 8` keeps the queue-resident frame
count realistic (64 slots × 11 MB × several edges is gigabytes of noise).

```bash
for p in yuv420-1080p rgb24-1080p yuv420-2k rgb24-2k; do
  for exe in raw tbb tbbpipe tf ff; do
    $CMP/cmp_$exe $COMMON --stages 4 --iters 0 --payload $p --capacity 8 --label C3-$p
  done
done
$NF --topology linear --modules 6 --capacity 8 --workload none \
    --payload 1080p-yuv420 --payload-fresh --duration 30 --repeat 3 --cpus 8 --label C3-yuv420-1080p
$NF --topology linear --modules 6 --capacity 8 --workload none \
    --payload 1080p-rgb    --payload-fresh --duration 30 --repeat 3 --cpus 8 --label C3-rgb24-1080p
$NF --topology linear --modules 6 --capacity 8 --workload none \
    --payload 2k-yuv420    --payload-fresh --duration 30 --repeat 3 --cpus 8 --label C3-yuv420-2k
$NF --topology linear --modules 6 --capacity 8 --workload none \
    --payload 2k-rgb       --payload-fresh --duration 30 --repeat 3 --cpus 8 --label C3-rgb24-2k
```

## C4 — fan-out diamond

Source copies each frame to `--branches` parallel stages, then joins. raw keeps
one copy per group; NexusFlow joins with `--sync-inputs` (otherwise every branch
message is counted and the two sides are not comparable).

```bash
$CMP/cmp_raw $COMMON --branches 3 --iters 0 --label C4-b3
$NF --topology diamond --branches 3 --sync-inputs --capacity 64 \
    --duration 30 --repeat 3 --cpus 8 --label C4-b3
```

## C5 — worker count

`--iters 500` makes scaling visible. TBB programs size the arena, Taskflow sizes
the number of lines, NexusFlow uses the module pool. raw and FastFlow have one
thread per stage and are not part of this case. TBB `flow::graph` is measured at
4 and 8 workers only: at 1–2 arena slots the graph does not advance, so those
cells are `—` rather than 0.

```bash
for w in 1 2 4 8; do
  $CMP/cmp_tbb     $COMMON_L --stages 4 --iters 500 --workers $w --label C5-w$w
  $CMP/cmp_tbbpipe $COMMON_L --stages 4 --iters 500 --workers $w --label C5-w$w
  $CMP/cmp_tf      $COMMON_L --stages 4 --iters 500 --workers $w --label C5-w$w
  $NF --topology linear --modules 6 --capacity 64 --workload compute --compute-iters 500 \
      --pool-size $w --duration 60 --repeat 3 --cpus 8 --label C5-w$w
done
```

## C6 — queue capacity

`--iters 500`; capacities 4 / 64 / 256. Taskflow has no queue and is excluded.
`0` means "implementation default" and is only for a note, not for the table.

```bash
for c in 4 64 256; do
  $CMP/cmp_raw     $COMMON_L --stages 4 --iters 500 --capacity $c --label C6-c$c
  $CMP/cmp_tbb     $COMMON_L --stages 4 --iters 500 --capacity $c --label C6-c$c
  $CMP/cmp_tbbpipe $COMMON_L --stages 4 --iters 500 --capacity $c --label C6-c$c
  $CMP/cmp_ff      $COMMON_L --stages 4 --iters 500 --capacity $c --label C6-c$c
  $NF --topology linear --modules 6 --capacity $c --workload compute --compute-iters 500 \
      --duration 60 --repeat 3 --cpus 8 --label C6-c$c
done
```

## C7 — fixed source rate

The source paces itself to 60 fps; the question is whether the pipeline keeps
up and what the latency does when it does not.

```bash
for exe in raw tbb tbbpipe tf ff; do
  $CMP/cmp_$exe $COMMON_L --stages 4 --iters 500 --fps 60 --label C7-60fps
done
$NF --topology linear --modules 6 --capacity 64 --workload compute --compute-iters 500 \
    --fps 60 --duration 60 --repeat 3 --cpus 8 --label C7-60fps
```

## C8 — burst

500 frames as fast as possible, then a 100 ms idle gap, repeating.

```bash
for exe in raw tbb tbbpipe tf ff; do
  $CMP/cmp_$exe $COMMON_L --stages 4 --iters 500 --burst 500 --period-ms 100 --label C8-b500p100
done
$NF --topology linear --modules 6 --capacity 64 --workload compute --compute-iters 500 \
    --burst 500 --period-ms 100 --duration 60 --repeat 3 --cpus 8 --label C8-b500p100
```

## Collecting

Append the machine-readable lines of a run to the matching results file:

```bash
$CMP/cmp_raw $COMMON --stages 4 --iters 0 --label C1-s4 \
  | grep -E '^(cmp|rss|rsspeak),' >> benchmarks/comparison/results/wsl.csv
```

Each case × implementation is roughly 1.5–2 minutes at 30 s and 3–3.5 minutes at
60 s (1 s warm-up + 3 repetitions), so a full sweep over C1–C8 takes a few hours;
run the cases one at a time and keep the labels.
