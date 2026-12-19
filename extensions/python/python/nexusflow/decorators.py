from __future__ import annotations

from typing import Any, Callable, Dict, List, Optional, Type

from . import _nexusflow as _nf
from .lifecycle import track_registered_module_class, untrack_registered_module_class

_SCHEMA_REGISTRY: Dict[str, Dict[str, Any]] = {}


def module(
    name: Optional[str] = None,
    *,
    category: str = "transform",
    description: str = "",
    params: Optional[List[Dict[str, Any]]] = None,
    is_passive_source: bool = False,
) -> Callable[[Type[_nf.Module]], Type[_nf.Module]]:
    """Register a Python Module subclass into NexusFlow's ModuleFactory and schema registry."""

    def decorator(cls: Type[_nf.Module]) -> Type[_nf.Module]:
        class_name = name or cls.__name__
        _nf.register_module_class(class_name, cls)
        track_registered_module_class(class_name)
        _SCHEMA_REGISTRY[class_name] = {
            "type": class_name,
            "category": category,
            "description": description or (cls.__doc__ or "").strip(),
            "isPassiveSource": is_passive_source,
            "params": list(params) if params else [],
        }
        return cls

    return decorator


def unregister_module(class_name: str) -> bool:
    """Unregister a module class from both C++ ModuleFactory and Python schema registry."""
    _SCHEMA_REGISTRY.pop(class_name, None)
    untrack_registered_module_class(class_name)
    return _nf.unregister_module_class(class_name)


def list_modules_schema() -> List[Dict[str, Any]]:
    """Return metadata schemas for all registered modules (Python + C++)."""
    result: List[Dict[str, Any]] = []
    for class_name in _nf.list_registered_modules():
        if class_name in _SCHEMA_REGISTRY:
            result.append(dict(_SCHEMA_REGISTRY[class_name]))
        else:
            result.append(
                {
                    "type": class_name,
                    "category": "cpp",
                    "description": "",
                    "isPassiveSource": False,
                    "params": [],
                }
            )
    return result
