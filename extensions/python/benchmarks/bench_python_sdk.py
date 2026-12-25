"""Reproducible throughput benchmark for the NexusFlow Python SDK (extensions/python).

Measurement protocol (kept in lockstep with
extensions/python/benchmarks/bench_native_baseline.cpp):

* every scenario runs one discarded warmup measurement, then ``--repeats`` measured ones;
* one measurement builds a fresh pipeline, ``init()``/``start()``, then pushes messages
  from the Python main thread for a fixed ``--duration`` wall-clock window, so the
  window length follows throughput instead of a fixed message count;
* after the push loop the sink is polled until it has counted every pushed message
  (30 s timeout), then wall time and process CPU time are sampled;
* per measurement: throughput = pushed / wall, cpu_us_per_msg = cpu / pushed,
  cores = cpu / wall;
* the row reports the median over the measured repeats, the [min .. max] range and the
  relative spread; a spread above 10% appends ``UNSTABLE``.
"""

from __future__ import annotations

import argparse
import platform
import statistics
import sys
import time
from typing import Callable, List, NamedTuple, Tuple

import numpy as np

import nexusflow as nf

# Seconds to wait for the sink to count every pushed message before giving up.
DRAIN_TIMEOUT_S = 30.0
# Poll interval while draining; sleeping also yields the GIL to the sink thread.
DRAIN_POLL_S = 0.001


class PassiveSource(nf.Module):
    def is_passive_source(self) -> bool:
        return True

    def process(self, msg: nf.Message) -> None:
        pass


class PyPassNode(nf.Module):
    def process(self, msg: nf.Message) -> None:
        self.broadcast(msg)


class PyNumpyScaleNode(nf.Module):
    def __init__(self, name: str, factor: float = 2.0):
        super().__init__(name)
        self.factor = factor

    def process(self, msg: nf.Message) -> None:
        self.broadcast(nf.Message(msg.payload * self.factor, source=self.name))


class CountingSink(nf.Module):
    """Counts delivered messages only; the driver polls ``count`` after the push loop."""

    def __init__(self, name: str):
        super().__init__(name)
        self.count = 0

    def process(self, msg: nf.Message) -> None:
        self.count += 1


class Sample(NamedTuple):
    pushed: int
    throughput: float  # msg/s
    cpu_us_per_msg: float  # process CPU time per pushed message
    cores: float  # process CPU time / wall time


def _measure_once(
    name: str,
    build_pipeline: Callable[[], Tuple[nf.Pipeline, CountingSink]],
    make_msg: Callable[[], nf.Message],
    duration: int,
) -> Sample:
    pipe, sink = build_pipeline()
    if pipe.init() != nf.ErrorCode.SUCCESS:
        raise RuntimeError(f"{name}: pipeline init failed")
    if pipe.start() != nf.ErrorCode.SUCCESS:
        pipe.deinit()
        raise RuntimeError(f"{name}: pipeline start failed")

    try:
        t0 = time.perf_counter()
        cpu0 = time.process_time()
        pushed = 0
        while (time.perf_counter() - t0) < duration:
            res = pipe.push("src", make_msg())
            if res != nf.PushResult.OK:
                raise RuntimeError(f"{name}: push failed after {pushed} messages: {res}")
            pushed += 1

        deadline = time.perf_counter() + DRAIN_TIMEOUT_S
        while sink.count < pushed:
            if time.perf_counter() >= deadline:
                raise TimeoutError(
                    f"{name}: sink counted {sink.count} of {pushed} messages within {DRAIN_TIMEOUT_S:.0f}s"
                )
            time.sleep(DRAIN_POLL_S)
        t1 = time.perf_counter()
        cpu1 = time.process_time()
    finally:
        pipe.stop()
        pipe.deinit()

    if pushed == 0:
        raise RuntimeError(f"{name}: no message pushed within {duration}s")
    wall = t1 - t0
    cpu = cpu1 - cpu0
    return Sample(pushed, pushed / wall, cpu / pushed * 1e6, cpu / wall)


def _run_scenario(
    name: str,
    build_pipeline: Callable[[], Tuple[nf.Pipeline, CountingSink]],
    make_msg: Callable[[], nf.Message],
    repeats: int,
    duration: int,
) -> None:
    # Warmup: one full measurement, discarded, so the reported repeats are not
    # measured on top of cold-start effects (first-touch page faults, cold caches).
    _measure_once(name, build_pipeline, make_msg, duration)

    samples: List[Sample] = [_measure_once(name, build_pipeline, make_msg, duration) for _ in range(repeats)]

    pushed = int(statistics.median([s.pushed for s in samples]))
    rates = [s.throughput for s in samples]
    median = statistics.median(rates)
    lo = min(rates)
    hi = max(rates)
    spread = (hi - lo) / median * 100.0
    us = 1e6 / median
    cpu = statistics.median([s.cpu_us_per_msg for s in samples])
    cores = statistics.median([s.cores for s in samples])
    unstable = "  UNSTABLE" if spread > 10.0 else ""
    print(f"{name:<40} | {pushed:>8} msgs | {median:>10.0f} msg/s [{lo:>10.0f}..{hi:>10.0f}] spread {spread:>5.1f}% | {us:>6.1f} us/msg | cpu {cpu:>6.1f} us/msg | {cores:>4.2f} cores{unstable}")


def main() -> None:
    parser = argparse.ArgumentParser(description="NexusFlow Python SDK throughput benchmark")
    parser.add_argument(
        "--repeats",
        type=int,
        default=5,
        help="Measured repetitions per scenario, after one discarded warmup (default: 5)",
    )
    parser.add_argument(
        "--duration",
        type=int,
        default=5,
        help="Push window per measurement, in whole seconds (default: 5)",
    )
    args = parser.parse_args()
    if args.repeats < 1:
        parser.error("--repeats must be >= 1")
    if args.duration < 1:
        parser.error("--duration must be >= 1")

    print(
        f"NexusFlow Python SDK Benchmark | version={nf.__version__} | "
        f"python={sys.version.split()[0]} | os={platform.system()} {platform.machine()} | "
        f"repeats={args.repeats} | duration={args.duration}s | warmup=1 discarded"
    )
    print("-" * 172)

    # 1. Pure-Python 3-stage pass-through (PyPayload)
    def build_py_pass() -> Tuple[nf.Pipeline, CountingSink]:
        src = PassiveSource("src")
        mid = PyPassNode("mid")
        sink = CountingSink("sink")
        b = nf.PipelineBuilder()
        b.add_module(src).add_module(mid).add_module(sink)
        b.connect(src, mid).connect(mid, sink)
        return b.build(edge_queue_capacity=256), sink

    _run_scenario(
        "1. 3-stage PyModule pass (int)",
        build_py_pass,
        lambda: nf.Message(42),
        args.repeats,
        args.duration,
    )

    # 2. Pure-Python 3-stage NumPy 64x64 float32 scale (PyPayload)
    arr = np.ones((64, 64), dtype=np.float32)

    def build_py_numpy() -> Tuple[nf.Pipeline, CountingSink]:
        src = PassiveSource("src")
        mid = PyNumpyScaleNode("mid", factor=2.0)
        sink = CountingSink("sink")
        b = nf.PipelineBuilder()
        b.add_module(src).add_module(mid).add_module(sink)
        b.connect(src, mid).connect(mid, sink)
        return b.build(edge_queue_capacity=64), sink

    _run_scenario(
        "2. 3-stage PyNumpyScale (64x64 f32)",
        build_py_numpy,
        lambda: nf.Message(arr),
        args.repeats,
        args.duration,
    )

    # 3. Hybrid Python -> C++ CppTensorScaleModule (no GIL) -> Python Sink.
    # "zc in" = zero-copy ingest only: the NumPy buffer is handed to C++ without a
    # copy, but CppTensorScaleModule allocates a fresh output buffer per message
    # (extensions/python/src/tensor_payload.hpp:148).
    def build_cpp_tensor() -> Tuple[nf.Pipeline, CountingSink]:
        src = PassiveSource("src")
        mid = nf.CppTensorScaleModule("mid", factor=2.0)
        sink = CountingSink("sink")
        b = nf.PipelineBuilder()
        b.add_module(src).add_module(mid).add_module(sink)
        b.connect(src, mid).connect(mid, sink)
        return b.build(edge_queue_capacity=64), sink

    _run_scenario(
        "3. 3-stage CppTensorScale (64x64, zc in)",
        build_cpp_tensor,
        lambda: nf.Message.from_array(arr),
        args.repeats,
        args.duration,
    )


if __name__ == "__main__":
    main()
