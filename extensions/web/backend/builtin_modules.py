"""Built-in demo Python modules registered for out-of-the-box Web Editor usage."""

from __future__ import annotations

import threading
import time
from typing import Any, List

import numpy as np

import nexusflow as nf

_REGISTERED = False


def register_builtin_modules() -> None:
    """Idempotently register demo Source / Transform / Sink modules."""
    global _REGISTERED
    if _REGISTERED:
        return
    _REGISTERED = True

    @nf.module(
        name="PassiveSource",
        category="source",
        description="External Push entry point (accepts JSON / numbers / arrays).",
        is_passive_source=True,
        params=[],
    )
    class PassiveSource(nf.Module):
        def is_passive_source(self) -> bool:
            return True

        def process(self, msg: nf.Message) -> None:
            pass

    @nf.module(
        name="ScaleNode",
        category="transform",
        description="Multiplies numeric or NumPy array payload by factor.",
        params=[
            {
                "name": "factor",
                "type": "float",
                "default": 2.0,
                "description": "Multiplication factor",
            },
            {
                "name": "delayMs",
                "type": "int",
                "default": 0,
                "description": "Optional artificial processing delay (ms)",
            },
        ],
    )
    class ScaleNode(nf.Module):
        def __init__(self, name: str):
            super().__init__(name)
            self.factor = 2.0
            self.delay_ms = 0

        def configure(self, config: dict) -> None:
            if "factor" in config:
                self.factor = float(config["factor"])
            if "delayMs" in config:
                self.delay_ms = max(0, int(config["delayMs"]))

        def process(self, msg: nf.Message) -> None:
            t0 = time.perf_counter()
            if self.delay_ms > 0:
                time.sleep(self.delay_ms / 1000.0)
            payload = msg.payload
            if isinstance(payload, (int, float)):
                out: Any = payload * self.factor
            elif isinstance(payload, list):
                out = (np.asarray(payload, dtype=np.float32) * self.factor).tolist()
            elif isinstance(payload, np.ndarray):
                out = payload * self.factor
            elif isinstance(payload, dict) and "value" in payload:
                out = dict(payload)
                out["value"] = float(payload["value"]) * self.factor
            else:
                out = payload
            ctx = self.get_context()
            if ctx is not None:
                ctx.metrics.increment_counter(f"{self.name}.processed")
                ctx.metrics.add_sample(f"{self.name}.process_ms", (time.perf_counter() - t0) * 1000.0)
            self.broadcast(nf.Message(out, source=self.name))

    @nf.module(
        name="OffsetNode",
        category="transform",
        description="Adds a constant bias to numeric or array payloads.",
        params=[
            {
                "name": "bias",
                "type": "float",
                "default": 1.0,
                "description": "Constant offset added to payload",
            },
        ],
    )
    class OffsetNode(nf.Module):
        def __init__(self, name: str):
            super().__init__(name)
            self.bias = 1.0

        def configure(self, config: dict) -> None:
            if "bias" in config:
                self.bias = float(config["bias"])

        def process(self, msg: nf.Message) -> None:
            payload = msg.payload
            if isinstance(payload, (int, float)):
                out: Any = payload + self.bias
            elif isinstance(payload, list):
                out = (np.asarray(payload, dtype=np.float32) + self.bias).tolist()
            elif isinstance(payload, np.ndarray):
                out = payload + self.bias
            elif isinstance(payload, dict) and "value" in payload:
                out = dict(payload)
                out["value"] = float(payload["value"]) + self.bias
            else:
                out = payload
            self.broadcast(nf.Message(out, source=self.name))

    @nf.module(
        name="FaultInjectorNode",
        category="transform",
        description="Raises a ValueError when failOnEveryN > 0 (for testing error UI).",
        params=[
            {
                "name": "failOnEveryN",
                "type": "int",
                "default": 1,
                "description": "Raise an exception every N messages (0 disables)",
            },
            {
                "name": "errorMessage",
                "type": "string",
                "default": "Simulated fault in FaultInjectorNode",
                "description": "Exception message to raise",
            },
        ],
    )
    class FaultInjectorNode(nf.Module):
        def __init__(self, name: str):
            super().__init__(name)
            self.fail_every_n = 1
            self.error_message = "Simulated fault in FaultInjectorNode"
            self.count = 0

        def configure(self, config: dict) -> None:
            if "failOnEveryN" in config:
                self.fail_every_n = int(config["failOnEveryN"])
            if "errorMessage" in config:
                self.error_message = str(config["errorMessage"])

        def process(self, msg: nf.Message) -> None:
            self.count += 1
            if self.fail_every_n > 0 and (self.count % self.fail_every_n == 0):
                raise ValueError(self.error_message)
            self.broadcast(nf.Message(msg.payload, source=self.name))

    @nf.module(
        name="SinkNode",
        category="sink",
        description="Terminal sink keeping the latest received values in memory.",
        params=[
            {
                "name": "maxHistory",
                "type": "int",
                "default": 50,
                "description": "Maximum recent outputs retained",
            },
        ],
    )
    class SinkNode(nf.Module):
        def __init__(self, name: str):
            super().__init__(name)
            self.max_history = 50
            self.lock = threading.Lock()
            self.history: List[Any] = []

        def configure(self, config: dict) -> None:
            if "maxHistory" in config:
                self.max_history = max(1, int(config["maxHistory"]))

        def process(self, msg: nf.Message) -> None:
            val = msg.payload
            with self.lock:
                self.history.append(val)
                if len(self.history) > self.max_history:
                    self.history.pop(0)
            ctx = self.get_context()
            if ctx is not None:
                ctx.metrics.increment_counter(f"{self.name}.received")
