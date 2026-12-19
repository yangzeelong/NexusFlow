import json
import threading
import time

import numpy as np
import pytest

import nexusflow as nf


class PassiveSource(nf.Module):
    def is_passive_source(self) -> bool:
        return True

    def process(self, msg: nf.Message) -> None:
        pass


class NumpyScaleNode(nf.Module):
    def __init__(self, name: str, factor: float = 1.0):
        super().__init__(name)
        self.factor = factor

    def configure(self, config: dict) -> None:
        if "factor" in config:
            self.factor = float(config["factor"])

    def process(self, msg: nf.Message) -> None:
        arr = msg.payload
        self.broadcast(nf.Message(arr * self.factor, source=self.name))


class NumpyAddNode(nf.Module):
    def __init__(self, name: str, bias: float = 0.0):
        super().__init__(name)
        self.bias = bias

    def configure(self, config: dict) -> None:
        if "bias" in config:
            self.bias = float(config["bias"])

    def process(self, msg: nf.Message) -> None:
        arr = msg.payload
        self.broadcast(nf.Message(arr + self.bias, source=self.name))


class CollectorSink(nf.Module):
    def __init__(self, name: str):
        super().__init__(name)
        self.lock = threading.Lock()
        self.event = threading.Event()
        self.items = []
        self.expected = 1

    def configure(self, config: dict) -> None:
        if "expected" in config:
            self.expected = int(config["expected"])

    def process(self, msg: nf.Message) -> None:
        with self.lock:
            self.items.append(msg.payload)
            if len(self.items) >= self.expected:
                self.event.set()


def test_builder_numpy_pipeline_end_to_end():
    src = PassiveSource("src")
    scale = NumpyScaleNode("scale", factor=2.0)
    add = NumpyAddNode("add", bias=3.0)
    sink = CollectorSink("sink")
    sink.expected = 5

    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(scale).add_module(add).add_module(sink)
    builder.connect(src, scale).connect(scale, add).connect(add, sink)

    pipe = builder.build(edge_queue_capacity=4)
    with pipe:
        for i in range(5):
            arr = np.arange(4, dtype=np.float32) + i
            res = pipe.push("src", nf.Message(arr, source="test"))
            assert res == nf.PushResult.OK

        assert sink.event.wait(timeout=5.0), "Timed out waiting for sink outputs"

    assert len(sink.items) == 5
    for i, out in enumerate(sink.items):
        expected = (np.arange(4, dtype=np.float32) + i) * 2.0 + 3.0
        np.testing.assert_allclose(out, expected)

    snap = pipe.get_snapshot()
    assert snap.code == nf.ErrorCode.SUCCESS
    snap_dict = snap.to_dict()
    assert snap_dict["code"] == "SUCCESS"
    assert len(snap_dict["modules"]) == 4
    assert len(snap_dict["edges"]) == 3


def test_json_graph_with_registered_python_modules():
    collected = []
    done = threading.Event()

    @nf.module(name="PyTestPassiveSource", category="source", is_passive_source=True)
    class RegSource(nf.Module):
        def is_passive_source(self) -> bool:
            return True

        def process(self, msg: nf.Message) -> None:
            pass

    @nf.module(
        name="PyTestScaleNode",
        params=[{"name": "factor", "type": "float", "default": 1.0}],
    )
    class RegScale(NumpyScaleNode):
        pass

    @nf.module(name="PyTestSink", category="sink")
    class RegSink(nf.Module):
        def process(self, msg: nf.Message) -> None:
            collected.append(msg.payload)
            if len(collected) >= 2:
                done.set()

    try:
        schemas = {s["type"]: s for s in nf.list_modules_schema()}
        assert "PyTestScaleNode" in schemas
        assert schemas["PyTestScaleNode"]["params"][0]["name"] == "factor"

        graph_doc = {
            "graph": {
                "name": "json_py_demo",
                "messageQueueCapacity": 8,
                "queueFullPolicy": "block",
                "modules": [
                    {"name": "src", "class": "PyTestPassiveSource", "config": {}, "ui": {"x": 0, "y": 0}},
                    {"name": "scale", "class": "PyTestScaleNode", "config": {"factor": 3.0}, "ui": {"x": 200, "y": 0}},
                    {"name": "sink", "class": "PyTestSink", "config": {}, "ui": {"x": 400, "y": 0}},
                ],
                "connections": [
                    {"from": "src", "to": "scale"},
                    {"from": "scale", "to": "sink"},
                ],
            }
        }

        pipe = nf.Pipeline.create_from_string(json.dumps(graph_doc), source_label="<pytest-json>")
        with pipe:
            assert pipe.push("src", nf.Message(np.array([1.0, 2.0]))) == nf.PushResult.OK
            assert pipe.push("src", nf.Message(np.array([3.0, 4.0]))) == nf.PushResult.OK
            assert done.wait(timeout=5.0)

        np.testing.assert_allclose(collected[0], np.array([3.0, 6.0]))
        np.testing.assert_allclose(collected[1], np.array([9.0, 12.0]))
    finally:
        nf.unregister_module("PyTestPassiveSource")
        nf.unregister_module("PyTestScaleNode")
        nf.unregister_module("PyTestSink")


def test_python_exception_propagates_to_on_error_and_snapshot():
    errors = []
    err_event = threading.Event()

    class FailingNode(nf.Module):
        def process(self, msg: nf.Message) -> None:
            raise ValueError("intentional py boom")

        def on_error(self, error: nf.ModuleError) -> None:
            errors.append(error.message)
            err_event.set()

    src = PassiveSource("src")
    boom = FailingNode("boom")

    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(boom).connect(src, boom)
    pipe = builder.build(edge_queue_capacity=4)

    with pipe:
        assert pipe.push("src", nf.Message({"k": 1})) == nf.PushResult.OK
        assert err_event.wait(timeout=5.0)

    assert len(errors) >= 1
    assert "intentional py boom" in errors[0]

    snap = pipe.get_snapshot()
    assert snap.code == nf.ErrorCode.FAILURE
    assert "boom" in snap.msg


def test_thread_pool_rejected_for_python_module():
    src = PassiveSource("src")
    sink = CollectorSink("sink")

    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(sink).connect(src, sink)
    pipe = builder.build(edge_queue_capacity=4)
    assert pipe.init() == nf.ErrorCode.SUCCESS
    pipe.context.with_thread_pool_size(2)

    with pytest.raises(RuntimeError, match="ThreadPool mode"):
        pipe.start()

    assert pipe.deinit() == nf.ErrorCode.SUCCESS


def test_backpressure_and_repeated_start_stop_no_deadlock():
    class SlowSink(nf.Module):
        def process(self, msg: nf.Message) -> None:
            time.sleep(0.01)

    src = PassiveSource("src")
    sink = SlowSink("sink")
    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(sink).connect(src, sink)
    pipe = builder.build(edge_queue_capacity=2)
    assert pipe.init() == nf.ErrorCode.SUCCESS

    for _ in range(5):
        assert pipe.start() == nf.ErrorCode.SUCCESS
        for i in range(6):
            pipe.try_push("src", nf.Message(np.zeros((8, 8), dtype=np.float32) + i))
        assert pipe.stop() == nf.ErrorCode.SUCCESS

    assert pipe.deinit() == nf.ErrorCode.SUCCESS
