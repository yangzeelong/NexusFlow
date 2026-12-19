"""Process-exit safety registry for live NexusFlow Pipeline instances."""

from __future__ import annotations

import atexit
import weakref
from typing import Any

_ACTIVE_PIPELINES: "weakref.WeakSet[Any]" = weakref.WeakSet()


def track_pipeline(pipeline: Any) -> Any:
    """Register a Pipeline so interpreter shutdown stops/deinits it before Py_Finalize."""
    if pipeline is not None:
        _ACTIVE_PIPELINES.add(pipeline)
    return pipeline


def _cleanup_active_pipelines() -> None:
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


atexit.register(_cleanup_active_pipelines)
