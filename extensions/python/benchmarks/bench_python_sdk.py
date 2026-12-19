"""Reproducible throughput benchmark for NexusFlow Python SDK (extensions/python).

Follows HARNESS.md measurement protocol: repeats each scenario N >= 3 times and
reports median [min .. max] throughput (msg/s) and per-message latency (us/msg).
"""

from __future__ import annotations

import argparse
import platform
import statistics
import sys
import threading
import time
from typing import Callable, List, Tuple

import numpy as np

import nexusflow as nf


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
    def __init__(self, name: str, target: int):
        super().__init__(name)
        self.target = target
        self.count = 0
        self.done = threading.Event()

    def reset(self, target: int) -> None:
        self.target = target
        self.count = 0
        self.done.clear()

    def process(self, msg: nf.Message) -> None:
        self.count += 1
        if self.count >= self.target:
            self.done.set()


def _run_scenario(
    name: str,
    build_pipeline: Callable[[int], Tuple[nf.Pipeline, CountingSink]],
    make_msg: Callable[[], nf.Message],
    messages: int,
    repeats: int,
) -> None:
    rates: List[float] = []
    for _ in range(repeats):
        pipe, sink = build_pipeline(messages)
        with pipe:
            t0 = time.perf_counter()
            for _ in range(messages):
                res = pipe.push("src", make_msg())
                if res != nf.PushResult.OK:
                    raise RuntimeError(f"Push failed: {res}")
            if not sink.done.wait(timeout=30.0):
                raise TimeoutError(f"{name}: timed out waiting for {messages} messages (got {sink.count})")
            dt = time.perf_counter() - t0
        rates.append(messages / dt)

    med = statistics.median(rates)
    lo = min(rates)
    hi = max(rates)
    us_per_msg = 1e6 / med
    print(
        f"{name:<42} | {messages:>6} msgs | "
        f"median {med:>9,.0f} msg/s [{lo:>9,.0f} .. {hi:>9,.0f}] | {us_per_msg:>6.1f} us/msg"
    )


def main() -> None:
    parser = argparse.ArgumentParser(description="NexusFlow Python SDK throughput benchmark")
    parser.add_argument("--repeats", type=int, default=3, help="Repetitions per scenario (default: 3)")
    parser.add_argument("--empty-msgs", type=int, default=20000, help="Messages for empty-pass scenario")
    parser.add_argument("--tensor-msgs", type=int, default=10000, help="Messages for 64x64 float32 scenarios")
    args = parser.parse_args()

    print(
        f"NexusFlow Python SDK Benchmark | version={nf.__version__} | "
        f"python={sys.version.split()[0]} | os={platform.system()} {platform.machine()} | "
        f"repeats={args.repeats}"
    )
    print("-" * 108)

    # 1. Pure-Python 3-stage pass-through (PyPayload)
    def build_py_pass(n: int) -> Tuple[nf.Pipeline, CountingSink]:
        src = PassiveSource("src")
        mid = PyPassNode("mid")
        sink = CountingSink("sink", n)
        b = nf.PipelineBuilder()
        b.add_module(src).add_module(mid).add_module(sink)
        b.connect(src, mid).connect(mid, sink)
        return b.build(edge_queue_capacity=256), sink

    _run_scenario(
        "1. 3-stage PyModule pass (int)",
        build_py_pass,
        lambda: nf.Message(42),
        args.empty_msgs,
        args.repeats,
    )

    # 2. Pure-Python 3-stage NumPy 64x64 float32 scale (PyPayload)
    arr = np.ones((64, 64), dtype=np.float32)

    def build_py_numpy(n: int) -> Tuple[nf.Pipeline, CountingSink]:
        src = PassiveSource("src")
        mid = PyNumpyScaleNode("mid", factor=2.0)
        sink = CountingSink("sink", n)
        b = nf.PipelineBuilder()
        b.add_module(src).add_module(mid).add_module(sink)
        b.connect(src, mid).connect(mid, sink)
        return b.build(edge_queue_capacity=64), sink

    _run_scenario(
        "2. 3-stage PyNumpyScale (64x64 f32)",
        build_py_numpy,
        lambda: nf.Message(arr),
        args.tensor_msgs,
        args.repeats,
    )

    # 3. Hybrid Python -> C++ CppTensorScaleModule (no GIL) -> Python Sink
    def build_cpp_tensor(n: int) -> Tuple[nf.Pipeline, CountingSink]:
        src = PassiveSource("src")
        mid = nf.CppTensorScaleModule("mid", factor=2.0)
        sink = CountingSink("sink", n)
        b = nf.PipelineBuilder()
        b.add_module(src).add_module(mid).add_module(sink)
        b.connect(src, mid).connect(mid, sink)
        return b.build(edge_queue_capacity=64), sink

    _run_scenario(
        "3. 3-stage CppTensorScale zero-copy (64x64)",
        build_cpp_tensor,
        lambda: nf.Message.from_array(arr),
        args.tensor_msgs,
        args.repeats,
    )


if __name__ == "__main__":
    main()
