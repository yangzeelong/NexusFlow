from __future__ import annotations

import ast
import inspect
import textwrap
import warnings
from typing import Any, Callable, Dict, List, Optional, Type

from . import _nexusflow as _nf
from .lifecycle import track_registered_module_class, untrack_registered_module_class

_SCHEMA_REGISTRY: Dict[str, Dict[str, Any]] = {}


def _eval_const_bool_expr(node: ast.AST) -> Optional[bool]:
    """Evaluate a pure constant boolean AST expression (True/False/not/and/or)."""
    if isinstance(node, ast.Constant) and isinstance(node.value, bool):
        return node.value
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.Not):
        inner = _eval_const_bool_expr(node.operand)
        return (not inner) if inner is not None else None
    if isinstance(node, ast.BoolOp):
        vals = [_eval_const_bool_expr(v) for v in node.values]
        if any(v is None for v in vals):
            return None
        if isinstance(node.op, ast.And):
            return all(vals)
        if isinstance(node.op, ast.Or):
            return any(vals)
    return None


def _infer_is_passive_source(cls: Type[_nf.Module]) -> bool:
    """Derive isPassiveSource from the Module subclass without instantiating it.

    Checks class-level `IS_PASSIVE_SOURCE` attribute first, then inspects an
    overridden `is_passive_source` method ONLY when its body is a single
    constant boolean `return` statement (optionally preceded by a docstring).
    For dynamic or multi-branch implementations, emits a UserWarning and falls
    back to False — pass `is_passive_source=True/False` explicitly in
    `@nf.module(...)` or set `IS_PASSIVE_SOURCE = True/False` on the class.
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
                if len(tree.body) == 1 and isinstance(tree.body[0], ast.FunctionDef):
                    stmts = tree.body[0].body
                    # Skip optional leading docstring.
                    if (
                        stmts
                        and isinstance(stmts[0], ast.Expr)
                        and isinstance(stmts[0].value, ast.Constant)
                        and isinstance(stmts[0].value.value, str)
                    ):
                        stmts = stmts[1:]
                    if len(stmts) == 1 and isinstance(stmts[0], ast.Return) and stmts[0].value is not None:
                        val = _eval_const_bool_expr(stmts[0].value)
                        if val is not None:
                            return val
            except (OSError, TypeError, SyntaxError):
                pass
            warnings.warn(
                f"{cls.__name__}.is_passive_source() is non-trivial; pass "
                f"is_passive_source=True/False to @nf.module(...) or set IS_PASSIVE_SOURCE.",
                UserWarning,
                stacklevel=3,
            )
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
