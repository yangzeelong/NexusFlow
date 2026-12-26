from __future__ import annotations

import ast
import inspect
import textwrap
from typing import Any, Callable, Dict, List, Optional, Type

from . import _nexusflow as _nf
from .lifecycle import track_registered_module_class, untrack_registered_module_class

_SCHEMA_REGISTRY: Dict[str, Dict[str, Any]] = {}


def _infer_is_passive_source(cls: Type[_nf.Module]) -> bool:
    """Derive isPassiveSource from the Module subclass without instantiating it.

    Checks class-level `IS_PASSIVE_SOURCE` attribute first, then inspects an
    overridden `is_passive_source` method's AST for a literal boolean return
    (`return True` / `return False`). Never instantiates `cls(...)` at
    decoration time. Pass `is_passive_source=True/False` explicitly to
    `@nf.module(...)` for dynamic runtime logic.
    """
    if hasattr(cls, "IS_PASSIVE_SOURCE"):
        return bool(getattr(cls, "IS_PASSIVE_SOURCE"))
    for base in cls.__mro__:
        if base is _nf.Module or base is object:
            break
        if "is_passive_source" in base.__dict__:
            fn = base.__dict__["is_passive_source"]
            try:
                src = textwrap.dedent(inspect.getsource(fn))
                tree = ast.parse(src)
                for node in ast.walk(tree):
                    if isinstance(node, ast.Return) and isinstance(node.value, ast.Constant) and isinstance(node.value.value, bool):
                        return node.value.value
            except (OSError, TypeError, SyntaxError):
                pass
            return False
    return False


def module(
    name: Optional[str] = None,
    *,
    category: str = "transform",
    description: str = "",
    params: Optional[List[Dict[str, Any]]] = None,
    is_passive_source: Optional[bool] = None,
) -> Callable[[Type[_nf.Module]], Type[_nf.Module]]:
    """Register a Python Module subclass into NexusFlow's ModuleFactory and schema registry."""

    def decorator(cls: Type[_nf.Module]) -> Type[_nf.Module]:
        class_name = name or cls.__name__
        _nf.register_module_class(class_name, cls)
        track_registered_module_class(class_name)
        resolved_passive = (
            bool(is_passive_source)
            if is_passive_source is not None
            else _infer_is_passive_source(cls)
        )
        _SCHEMA_REGISTRY[class_name] = {
            "type": class_name,
            "category": category,
            "description": description or (cls.__doc__ or "").strip(),
            "isPassiveSource": resolved_passive,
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
    """Return metadata schemas for all registered modules (C++ ModuleSchemaRegistry + Python)."""
    cpp_schemas: Dict[str, Dict[str, Any]] = {}
    if hasattr(_nf, "list_cpp_module_schemas"):
        for item in _nf.list_cpp_module_schemas():
            cpp_schemas[item["type"]] = dict(item)

    result: List[Dict[str, Any]] = []
    seen = set()
    for class_name in _nf.list_registered_modules():
        seen.add(class_name)
        if class_name in cpp_schemas:
            result.append(cpp_schemas[class_name])
        elif class_name in _SCHEMA_REGISTRY:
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
    # Include C++ schemas registered in ModuleSchemaRegistry even if their
    # factory lives in an external C++ extension (read-only discovery).
    for type_name, schema in cpp_schemas.items():
        if type_name not in seen:
            result.append(schema)
    return result
