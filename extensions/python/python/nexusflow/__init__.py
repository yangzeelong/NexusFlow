"""NexusFlow Python SDK (nanobind extension)."""

from typing import TYPE_CHECKING

from ._nexusflow import (
    CounterSnapshot,
    CppTensorScaleModule as _CppTensorScaleModule,
    DropInfo,
    DropReason,
    EdgeSnapshot,
    ErrorCode,
    Message,
    Metrics,
    Module as _Module,
    ModuleError,
    ModuleSnapshot,
    Pipeline,
    PipelineBuilder,
    PipelineContext,
    PipelineSnapshot,
    PushResult,
    QueueFullPolicy,
    SendResult,
    Summary,
    ThreadPoolMapping,
    ThreadPoolSnapshot,
    list_registered_modules,
    register_module_class,
    unregister_module_class,
)

# Kept out of the block above: the generated stub does not declare module-level
# dunders, so this import is invisible to type checkers.
from ._nexusflow import __version__  # type: ignore[attr-defined]
from .decorators import list_modules_schema, module, unregister_module
from .lifecycle import (
    track_pipeline,
    track_registered_module_class,
    untrack_registered_module_class,
)

if TYPE_CHECKING:
    # The generated stub only knows the C++ binding surface, so the duck-typed
    # hooks a Python module implements are invisible to type checkers. Declare
    # them here: this block never runs, so `Module` stays the nanobind class at
    # runtime while type checkers see the subclass below. `process` is the only
    # required hook; the rest are optional and default to the documented values.
    class Module(_Module):
        def process(self, msg: Message) -> None: ...
        def configure(self, config: dict[str, object]) -> ErrorCode | None: ...
        def init(self) -> ErrorCode | None: ...
        def deinit(self) -> ErrorCode | None: ...
        def is_passive_source(self) -> bool: ...
        def has_drop_events(self) -> bool: ...
        def on_error(self, error: ModuleError) -> None: ...
        def on_dropped(self, info: DropInfo) -> None: ...

    # The generated stub flattens this to the private `_CppModule` base, which
    # would make it unrelated to `Module`; restore the real hierarchy so it can
    # be passed wherever a `Module` is expected.
    class CppTensorScaleModule(Module):
        def __init__(self, name: str, factor: float = 2.0) -> None: ...
        @property
        def name(self) -> str: ...
else:
    Module = _Module
    CppTensorScaleModule = _CppTensorScaleModule

# Wrap direct factory registration so all Python-registered classes are cleaned
# up before Py_Finalize().
_orig_register_module_class = register_module_class
_orig_unregister_module_class = unregister_module_class


def _tracked_register_module_class(class_name: str, module_class: object) -> None:
    _orig_register_module_class(class_name, module_class)
    track_registered_module_class(class_name)


def _tracked_unregister_module_class(class_name: str) -> bool:
    untrack_registered_module_class(class_name)
    return _orig_unregister_module_class(class_name)


register_module_class = _tracked_register_module_class
unregister_module_class = _tracked_unregister_module_class

# Wrap Pipeline construction entry points so every created Pipeline is tracked
# by the atexit guard (ensuring clean stop/deinit before CPython finalizes).
_orig_create_from_yaml = Pipeline.create_from_yaml
_orig_create_from_string = Pipeline.create_from_string
_orig_builder_build = PipelineBuilder.build


@staticmethod  # type: ignore[misc]  # module-level function, kept static for instance access
def _tracked_create_from_yaml(config_path: str) -> Pipeline:
    return track_pipeline(_orig_create_from_yaml(config_path))


@staticmethod  # type: ignore[misc]  # module-level function, kept static for instance access
def _tracked_create_from_string(content: str, source_label: str = "<memory>") -> Pipeline:
    return track_pipeline(_orig_create_from_string(content, source_label))


def _tracked_builder_build(self: PipelineBuilder, edge_queue_capacity: int) -> Pipeline:
    return track_pipeline(_orig_builder_build(self, edge_queue_capacity))


Pipeline.create_from_yaml = _tracked_create_from_yaml  # type: ignore[method-assign]
Pipeline.create_from_string = _tracked_create_from_string  # type: ignore[method-assign]
PipelineBuilder.build = _tracked_builder_build  # type: ignore[method-assign]

__all__ = [
    "__version__",
    "CounterSnapshot",
    "CppTensorScaleModule",
    "DropInfo",
    "DropReason",
    "EdgeSnapshot",
    "ErrorCode",
    "Message",
    "Metrics",
    "Module",
    "ModuleError",
    "ModuleSnapshot",
    "Pipeline",
    "PipelineBuilder",
    "PipelineContext",
    "PipelineSnapshot",
    "PushResult",
    "QueueFullPolicy",
    "SendResult",
    "Summary",
    "ThreadPoolMapping",
    "ThreadPoolSnapshot",
    "list_modules_schema",
    "list_registered_modules",
    "module",
    "register_module_class",
    "unregister_module",
    "unregister_module_class",
]
