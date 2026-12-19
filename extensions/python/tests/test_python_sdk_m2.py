import threading

import numpy as np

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

    # Now pass through a pure-C++ CppTensorScaleModule (runs without GIL!) into a Python Sink.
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


def test_metrics_and_log_callback_sink():
    logs = []
    done = threading.Event()

    class MetricSink(nf.Module):
        def process(self, msg: nf.Message) -> None:
            ctx = self.get_context()
            assert ctx is not None
            ctx.metrics.increment_counter("sink.frames", 1)
            ctx.metrics.add_sample("sink.latency_ms", 1.25)
            done.set()

    src = PassiveSource("src")
    sink = MetricSink("sink")
    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(sink).connect(src, sink)
    pipe = builder.build(edge_queue_capacity=4)

    pipe.context.set_log_callback(lambda rec: logs.append(rec))
    with pipe:
        assert pipe.push("src", nf.Message({"hello": "world"})) == nf.PushResult.OK
        assert done.wait(timeout=5.0)

    metrics_dict = pipe.context.metrics.to_dict()
    assert metrics_dict["counters"]["sink.frames"] == 1
    assert metrics_dict["summaries"]["sink.latency_ms"]["itemsTotal"] == 1
    assert abs(metrics_dict["summaries"]["sink.latency_ms"]["average"] - 1.25) < 1e-6

    # Clearing sink should work cleanly.
    pipe.context.set_log_callback(None)
