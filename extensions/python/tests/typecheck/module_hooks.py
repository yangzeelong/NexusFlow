"""Type-level regression check for the Module hook declarations.

This file is not collected by pytest (it has no ``test_`` prefix and lives in its
own directory). It exists so ``mypy --strict`` can prove two things that the
generated stub cannot express on its own:

1. A ``Module`` subclass sees every duck-typed hook with the documented
   signature, so overriding one is checked instead of silently accepted.
2. ``CppTensorScaleModule`` is a ``Module`` subtype, which the generated stub
   flattens to the private ``_CppModule`` base.

The CI ``Type stubs`` step runs mypy over this file. If a hook signature drifts
from ``extensions/python/README.md`` (``## Module Hooks``), this file stops
type-checking.
"""

import nexusflow as nf


class FullModule(nf.Module):
    """Implements every hook with the documented signature."""

    def __init__(self, name: str) -> None:
        super().__init__(name)

    def configure(self, config: dict[str, object]) -> nf.ErrorCode | None:
        return None

    def init(self) -> nf.ErrorCode | None:
        return nf.ErrorCode.SUCCESS

    def deinit(self) -> nf.ErrorCode | None:
        return None

    def is_passive_source(self) -> bool:
        return False

    def has_drop_events(self) -> bool:
        return False

    def process(self, msg: nf.Message) -> None:
        self.broadcast(msg)

    def on_error(self, error: nf.ModuleError) -> None:
        print(error.message)

    def on_dropped(self, info: nf.DropInfo) -> None:
        print(info.reason_name())


def accepts_module(module: nf.Module) -> str:
    return module.name


# A Python module and the C++ tensor module must both satisfy the parameter type.
accepts_module(FullModule("py"))
accepts_module(nf.CppTensorScaleModule("cpp", 2.0))
