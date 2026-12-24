"""NexusFlow Python SDK (nanobind extension)."""

from ._nexusflow import (
    CounterSnapshot,
    CppTensorScaleModule,
    DropInfo,
    DropReason,
    EdgeSnapshot,
    ErrorCode,
    Message,
    Metrics,
    Module,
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
