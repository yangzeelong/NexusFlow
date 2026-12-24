import json
import threading
import time

import numpy as np
import pytest

import nexusflow as nf

# Internal test hook: the per-context PyModule registration count. Deliberately not
# re-exported from the package -- it exists only so tests can tell an idempotent
# Init() from one that leaks a count (ContextHasPyModule only reports "> 0").
from nexusflow._nexusflow import _debug_py_context_refcount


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


def test_on_error_hook_exception_is_contained():
    hook_calls = []
    err_event = threading.Event()

    class RaisingOnErrorNode(nf.Module):
        def process(self, msg: nf.Message) -> None:
            raise ValueError("py process boom for on_error")

        def on_error(self, error: nf.ModuleError) -> None:
            hook_calls.append(error.message)
            err_event.set()
            # A raising hook must not escape into the worker loop: Module::NotifyError()
            # contains it, so the run keeps its own control flow.
            raise RuntimeError("intentional on_error boom")

    src = PassiveSource("src")
    boom = RaisingOnErrorNode("boom")

    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(boom).connect(src, boom)
    pipe = builder.build(edge_queue_capacity=4)

    assert pipe.init() == nf.ErrorCode.SUCCESS
    assert pipe.start() == nf.ErrorCode.SUCCESS
    assert pipe.push("src", nf.Message({"k": 1})) == nf.PushResult.OK
    assert err_event.wait(timeout=5.0), "on_error was never invoked"
    # The hook raised above; Stop() must still report success instead of surfacing it.
    assert pipe.stop() == nf.ErrorCode.SUCCESS

    # Snapshot stays readable and the process failure is still the recorded result.
    snap = pipe.get_snapshot()
    assert snap.code == nf.ErrorCode.FAILURE
    assert "boom" in snap.msg
    snap_dict = snap.to_dict()
    assert len(snap_dict["modules"]) == 2
    assert len(snap_dict["edges"]) == 1
    boom_snapshot = [m for m in snap_dict["modules"] if m["name"] == "boom"][0]
    assert boom_snapshot["failedTotal"] >= 1

    assert pipe.deinit() == nf.ErrorCode.SUCCESS
    assert len(hook_calls) >= 1
    assert "py process boom for on_error" in hook_calls[0]


def test_on_dropped_hook_exception_is_contained():
    hook_calls = []
    drop_event = threading.Event()
    gate = threading.Event()

    class DropReportingSource(nf.Module):
        def __init__(self, name: str, total: int):
            super().__init__(name)
            self.total = total
            self.sent = 0

        def has_drop_events(self) -> bool:
            return True

        def on_dropped(self, info: nf.DropInfo) -> None:
            hook_calls.append((info.from_module, info.reason, info.count))
            drop_event.set()
            raise RuntimeError("intentional on_dropped boom")

        def process(self, msg: nf.Message) -> None:
            if self.sent >= self.total:
                return
            self.sent += 1
            self.broadcast(nf.Message({"i": self.sent}, source=self.name))

    class GatedSink(nf.Module):
        def process(self, msg: nf.Message) -> None:
            # Holds the only in-flight slot until the test has seen a drop notice.
            # With edgeQueueCapacity=1 the source's remaining sends must be refused,
            # so the drop is produced by the queue being full, not by a race.
            gate.wait(timeout=10.0)

    src = DropReportingSource("src", total=8)
    sink = GatedSink("sink")
    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(sink).connect(src, sink)
    pipe = builder.build(edge_queue_capacity=1)
    # Read by Start(): a full edge refuses instead of blocking, which is what
    # raises the drop notice the sink cannot drain yet.
    pipe.context.with_queue_full_policy(nf.QueueFullPolicy.DROP_CURRENT)

    # Explicit init()/start()/stop() instead of `with pipe:`: __exit__ discards the
    # Stop() result, so a failing stop would go unnoticed here.
    assert pipe.init() == nf.ErrorCode.SUCCESS
    assert pipe.start() == nf.ErrorCode.SUCCESS
    assert drop_event.wait(timeout=10.0), "on_dropped was never invoked"
    gate.set()
    # The hook raised above; Stop() must still report success instead of surfacing it.
    assert pipe.stop() == nf.ErrorCode.SUCCESS

    snap = pipe.get_snapshot()
    assert snap.code == nf.ErrorCode.SUCCESS
    snap_dict = snap.to_dict()
    assert len(snap_dict["modules"]) == 2
    assert len(snap_dict["edges"]) == 1
    assert snap_dict["edges"][0]["droppedTotal"] >= 1
    assert len(hook_calls) >= 1
    # The notice came from the owner of the refused send, and the reason is the
    # full edge (not a closed queue: the source never sends during stop()).
    assert hook_calls[0][0] == "src"
    assert hook_calls[0][1] == nf.DropReason.QUEUE_FULL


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


def test_python_module_init_failure_aborts_pipeline_init():
    deinit_calls = []

    class InitOkSource(nf.Module):
        def is_passive_source(self) -> bool:
            return True

        def init(self) -> nf.ErrorCode:
            return nf.ErrorCode.SUCCESS

        def deinit(self) -> nf.ErrorCode:
            deinit_calls.append(self.name)
            return nf.ErrorCode.SUCCESS

        def process(self, msg: nf.Message) -> None:
            pass

    class InitFailingSink(nf.Module):
        def init(self) -> nf.ErrorCode:
            # A distinguishable code: Pipeline::Init() must forward it verbatim
            # instead of collapsing it into a generic FAILURE.
            return nf.ErrorCode.FAILED_TO_OPEN_FILE

        def deinit(self) -> nf.ErrorCode:
            # Must never be reached: a module whose Init() failed is not rolled back.
            deinit_calls.append(self.name)
            return nf.ErrorCode.SUCCESS

        def process(self, msg: nf.Message) -> None:
            pass

    src = InitOkSource("src")
    sink = InitFailingSink("sink")
    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(sink).connect(src, sink)
    pipe = builder.build(edge_queue_capacity=4)

    # Pipeline::Init() forwards the module's own error code, not a generic FAILURE.
    assert pipe.init() == nf.ErrorCode.FAILED_TO_OPEN_FILE
    # Modules initialized before the failure are rolled back; the failing one is
    # not, so only "src" is deinitialized here.
    assert deinit_calls == ["src"]
    # A pipeline whose Init() failed is not initialized, so Start() is refused.
    assert pipe.start() == nf.ErrorCode.UNINITIALIZED_ERROR
    # DeInit() on a pipeline that never completed Init() is a no-op.
    assert pipe.deinit() == nf.ErrorCode.SUCCESS


def test_python_module_init_exception_is_retryable():
    # Pipeline::Init() has no try/catch, so a module whose init() raises lets the
    # exception escape with the modules initialized before it still registered and
    # never DeInit'ed. Retrying init() must stay safe: same error, no crash, deinit()
    # still succeeds and the pipeline is still destructible.
    #
    # NOTE: this case does NOT distinguish whether PyModuleTrampoline::Init() guards
    # its context registration. The guard fires when `ctx && m_registeredCtx !=
    # ctx.get()`, i.e. on a retry it first untracks the context left over from the
    # previous attempt and then tracks the current one; the ref count is only ever
    # read as "> 0" (ContextHasPyModule) here, so 1 and N are indistinguishable
    # through this API. The guard itself is covered by
    # test_python_module_context_registration_is_idempotent.
    init_calls = []
    deinit_calls = []

    class RaisingInitSink(nf.Module):
        def init(self) -> nf.ErrorCode:
            init_calls.append(self.name)
            raise RuntimeError("intentional init boom")

        def deinit(self) -> nf.ErrorCode:
            deinit_calls.append(self.name)
            return nf.ErrorCode.SUCCESS

        def process(self, msg: nf.Message) -> None:
            pass

    src = PassiveSource("src")
    sink = RaisingInitSink("sink")
    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(sink).connect(src, sink)
    pipe = builder.build(edge_queue_capacity=4)

    for _ in range(2):
        with pytest.raises(RuntimeError, match="intentional init boom"):
            pipe.init()
        # The failure is repeatable: the pipeline stays uninitialized, so Start() is refused.
        assert pipe.start() == nf.ErrorCode.UNINITIALIZED_ERROR
        # DeInit() on a pipeline that never completed Init() is a no-op.
        assert pipe.deinit() == nf.ErrorCode.SUCCESS

    assert init_calls == ["sink", "sink"]
    # "src" was initialized before the failure and is never rolled back (the exception
    # bypasses Pipeline::Init()'s rollback loop), so it is never deinitialized either.
    assert deinit_calls == []

    # Still destructible after the repeated failures.
    del pipe


def test_python_module_context_registration_is_idempotent():
    # Direct evidence that a retried init() does not accumulate context ref counts.
    # Pipeline::Init() has no try/catch, so a module whose init() raises leaves the
    # modules initialized before it registered and never DeInit'ed. A retried init()
    # re-enters those trampolines with the same context; without the
    # untrack-then-track pair (and the guard that skips it when the context is
    # unchanged) every retry would add a count that no DeInit() ever balances,
    # keeping ContextHasPyModule() true for the pipeline's life.
    #
    # The count is read through the internal _debug_py_context_refcount hook: it is
    # the only way to distinguish 1 from 2, since the public API only exposes "> 0".
    class RaisingInitSink(nf.Module):
        def init(self) -> nf.ErrorCode:
            raise RuntimeError("intentional init boom")

        def process(self, msg: nf.Message) -> None:
            pass

    src = PassiveSource("src")
    sink = RaisingInitSink("sink")
    builder = nf.PipelineBuilder()
    builder.add_module(src).add_module(sink).connect(src, sink)
    pipe = builder.build(edge_queue_capacity=4)

    ctx = pipe.context
    assert _debug_py_context_refcount(ctx) == 0

    with pytest.raises(RuntimeError, match="intentional init boom"):
        pipe.init()
    # "src" registered before the failure and is never rolled back, so exactly one
    # module is registered under this context.
    assert _debug_py_context_refcount(ctx) == 1

    with pytest.raises(RuntimeError, match="intentional init boom"):
        pipe.init()
    # The retry re-enters "src"'s trampoline with the same context. Registration is
    # balanced, so the count stays at 1; without the balancing it would read 2.
    assert _debug_py_context_refcount(ctx) == 1

    # DeInit() on a pipeline that never completed Init() is a no-op, so the count
    # is still 1 here; the trampoline destructor releases it with the pipeline.
    assert pipe.deinit() == nf.ErrorCode.SUCCESS
    assert _debug_py_context_refcount(ctx) == 1


def test_python_configure_failure_aborts_pipeline_build():
    configured = []

    @nf.module(name="PyTestConfigureRefusing", category="source", is_passive_source=True)
    class RefusingSource(nf.Module):
        def is_passive_source(self) -> bool:
            return True

        def configure(self, config: dict) -> nf.ErrorCode:
            configured.append(dict(config))
            # A distinguishable code: ModuleFactory::CreateModule() must forward it
            # verbatim instead of collapsing it into a generic FAILURE.
            return nf.ErrorCode.FAILED_STRICT_MODE_UNSUPPORTED

        def process(self, msg: nf.Message) -> None:
            pass

    @nf.module(name="PyTestConfigureSink", category="sink")
    class ConfigureSink(nf.Module):
        def process(self, msg: nf.Message) -> None:
            pass

    graph_doc = {
        "graph": {
            "name": "json_configure_refusal",
            "messageQueueCapacity": 4,
            "modules": [
                {"name": "src", "class": "PyTestConfigureRefusing", "config": {"probe": 1}},
                {"name": "sink", "class": "PyTestConfigureSink", "config": {}},
            ],
            "connections": [{"from": "src", "to": "sink"}],
        }
    }

    try:
        # Configure() runs at module creation, i.e. while the pipeline is being
        # built, so the refusal surfaces as a build failure carrying the module's
        # own code -- there is no pipeline handle left to call init()/start() on.
        with pytest.raises(RuntimeError, match="FAILED_STRICT_MODE_UNSUPPORTED"):
            nf.Pipeline.create_from_string(json.dumps(graph_doc), source_label="<pytest-configure-refusal>")
    finally:
        nf.unregister_module("PyTestConfigureRefusing")
        nf.unregister_module("PyTestConfigureSink")

    # Called exactly once, with the config the graph declared for that module.
    assert configured == [{"probe": 1}]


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
