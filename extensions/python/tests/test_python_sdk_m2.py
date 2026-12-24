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


def test_zero_copy_tensor_payload_and_cpp_python_interop():
    arr = np.array([[1.0, 2.0, 3.0], [4.0, 5.0, 6.0]], dtype=np.float32)
    msg = nf.Message.from_array(arr, source="py")
    assert msg.is_tensor is True
    # Zero-copy check: C++ TensorPayload points to the exact same data buffer as NumPy.
    assert msg.tensor_data_ptr == arr.__array_interface__["data"][0]
    view = msg.as_numpy()
    assert view.__array_interface__["data"][0] == arr.__array_interface__["data"][0]
    np.testing.assert_allclose(view, arr)

    # Pass through a pure-C++ CppTensorScaleModule (runs without GIL) into a Python Sink.
    received = []
    done = threading.Event()

    class TensorSink(nf.Module):
        def process(self, m: nf.Message) -> None:
            assert m.is_tensor is True
            received.append(m.payload.copy())
            done.set()

    src = PassiveSource("src")
    cpp_scale = nf.CppTensorScaleModule("cpp_scale", factor=3.5)
    sink = TensorSink("sink")

    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(cpp_scale).add_module(sink)
    builder.connect(src, cpp_scale).connect(cpp_scale, sink)

    pipe = builder.build(edge_queue_capacity=4)
    with pipe:
        assert pipe.push("src", nf.Message.from_array(arr, source="src")) == nf.PushResult.OK
        assert done.wait(timeout=5.0)

    assert len(received) == 1
    np.testing.assert_allclose(received[0], arr * 3.5)


def test_cpp_tensor_scale_rejects_non_contiguous():
    src = PassiveSource("src")
    cpp_scale = nf.CppTensorScaleModule("cpp_scale", factor=2.0)

    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(cpp_scale).connect(src, cpp_scale)
    pipe = builder.build(edge_queue_capacity=4)

    # Negative-stride reversed view must be rejected instead of reading out of bounds.
    non_contig = np.arange(6, dtype=np.float32)[::-1]
    with pipe:
        assert pipe.push("src", nf.Message.from_array(non_contig)) == nf.PushResult.OK
        # The rejection happens on the worker thread, so poll the snapshot against a
        # deadline instead of assuming it lands within a fixed number of sleeps.
        deadline = time.monotonic() + 5.0
        while pipe.get_snapshot().code == nf.ErrorCode.SUCCESS and time.monotonic() < deadline:
            time.sleep(0.01)

    snap = pipe.get_snapshot()
    assert snap.code == nf.ErrorCode.FAILURE, f"pipeline never rejected the non-contiguous tensor: {snap.to_dict()}"
    assert "C-contiguous" in snap.msg


def test_cpp_tensor_scale_rejects_non_float32_dtype():
    src = PassiveSource("src")
    cpp_scale = nf.CppTensorScaleModule("cpp_scale", factor=2.0)

    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(cpp_scale).connect(src, cpp_scale)
    pipe = builder.build(edge_queue_capacity=4)

    # float64 is CPU and C-contiguous, so only the dtype guard can refuse it.
    wrong_dtype = np.arange(6, dtype=np.float64)
    with pipe:
        assert pipe.push("src", nf.Message.from_array(wrong_dtype)) == nf.PushResult.OK
        # Same deadline-based poll as the non-contiguous case: no fixed "1 second is
        # enough" assumption.
        deadline = time.monotonic() + 5.0
        while pipe.get_snapshot().code == nf.ErrorCode.SUCCESS and time.monotonic() < deadline:
            time.sleep(0.01)

    snap = pipe.get_snapshot()
    assert snap.code == nf.ErrorCode.FAILURE, f"pipeline never rejected the float64 tensor: {snap.to_dict()}"
    assert "float32" in snap.msg


def test_retaining_message_beyond_process_is_memory_safe():
    retained = []
    done = threading.Event()

    class RetainSink(nf.Module):
        def process(self, msg: nf.Message) -> None:
            # Retaining `msg` past process() must remain valid (pass-by-value Message).
            retained.append(msg)
            done.set()

    src = PassiveSource("src")
    sink = RetainSink("sink")
    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(sink).connect(src, sink)
    pipe = builder.build(edge_queue_capacity=4)

    with pipe:
        assert pipe.push("src", nf.Message({"key": "retained_ok"}, source="src")) == nf.PushResult.OK
        assert done.wait(timeout=5.0)

    # Accessing retained Message after Pipeline.stop() must still be valid.
    assert len(retained) == 1
    assert retained[0].payload == {"key": "retained_ok"}
    assert retained[0].source == "src"


def test_metrics_and_log_callback_sink():
    logs = []
    done = threading.Event()

    class MetricFailingSink(nf.Module):
        def process(self, msg: nf.Message) -> None:
            ctx = self.get_context()
            assert ctx is not None
            ctx.metrics.increment_counter("sink.frames", 1)
            ctx.metrics.add_sample("sink.latency_ms", 1.25)
            done.set()
            # Trigger a C++ ERROR log inside this worker thread so LogSink receives it.
            raise RuntimeError("trigger log record")

    src = PassiveSource("src")
    sink = MetricFailingSink("sink")
    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(sink).connect(src, sink)
    pipe = builder.build(edge_queue_capacity=4)

    with pytest.raises(TypeError):
        pipe.context.set_log_callback("not_callable")

    pipe.context.set_log_callback(lambda rec: logs.append(rec))
    with pipe:
        assert pipe.push("src", nf.Message({"hello": "world"})) == nf.PushResult.OK
        assert done.wait(timeout=5.0)

    metrics_dict = pipe.context.metrics.to_dict()
    assert metrics_dict["counters"]["sink.frames"] == 1
    assert metrics_dict["summaries"]["sink.latency_ms"]["itemsTotal"] == 1
    assert abs(metrics_dict["summaries"]["sink.latency_ms"]["average"] - 1.25) < 1e-6

    assert len(logs) >= 1
    assert any("trigger log record" in rec["message"] and rec["level"] == "ERROR" for rec in logs)

    # Clearing sink should work cleanly.
    pipe.context.set_log_callback(None)
