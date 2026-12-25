"""Process-exit safety registry for live Pipelines and Python-registered Modules."""

from __future__ import annotations

import atexit
import threading
import weakref
from typing import Any, Set, TypeVar

from . import _nexusflow as _nf

_ACTIVE_PIPELINES: "weakref.WeakSet[Any]" = weakref.WeakSet()
_REGISTERED_PY_CLASSES_LOCK = threading.Lock()
_REGISTERED_PY_CLASSES: Set[str] = set()

_T = TypeVar("_T")


def track_pipeline(pipeline: _T) -> _T:
    """Register a Pipeline so interpreter shutdown stops/deinits it before Py_Finalize."""
    if pipeline is not None:
        _ACTIVE_PIPELINES.add(pipeline)
    return pipeline


def track_registered_module_class(class_name: str) -> None:
    """Track Python module classes registered into C++ ModuleFactory for atexit cleanup."""
    with _REGISTERED_PY_CLASSES_LOCK:
        _REGISTERED_PY_CLASSES.add(class_name)


def untrack_registered_module_class(class_name: str) -> None:
    with _REGISTERED_PY_CLASSES_LOCK:
        _REGISTERED_PY_CLASSES.discard(class_name)


def _cleanup_on_exit() -> None:
    # 1. Stop and deinit all live pipelines while Python is still initialized.
    for pipe in list(_ACTIVE_PIPELINES):
        try:
            pipe.stop()
        except Exception:
            pass
        try:
            pipe.deinit()
        except Exception:
            pass
    _ACTIVE_PIPELINES.clear()

    # 2. Unregister Python module classes from the C++ ModuleFactory singleton so
    #    captured PyObject closures are released before Py_Finalize().
    with _REGISTERED_PY_CLASSES_LOCK:
        classes = list(_REGISTERED_PY_CLASSES)
        _REGISTERED_PY_CLASSES.clear()
    for class_name in classes:
        try:
            _nf.unregister_module_class(class_name)
        except Exception:
            pass


atexit.register(_cleanup_on_exit)
