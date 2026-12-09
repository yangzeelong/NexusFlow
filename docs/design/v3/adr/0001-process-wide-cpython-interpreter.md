# ADR-0001: Use the Host Python Process Interpreter

- **Status:** Accepted
- **Date:** 2026-12-07
- **Decision owners:** NexusFlow project owner
- **Scope:** NexusFlow 3.0 Python SDK and Python Module execution

## Context

NexusFlow 3.0's first release provides a Python SDK that is imported and used from a user-started Python application. The Python process has already initialized its CPython Interpreter before the user imports `nexusflow`.

The first release supports the Python-hosted extension model (extending Python). It does not embed CPython into a C++-hosted application. Therefore, NexusFlow must attach to and use the host's existing Interpreter; it must not create or finalize that Interpreter.

A Runtime process may host multiple Pipelines. Python Module instances belong to their respective Pipeline lifecycles, while the Interpreter belongs to the host Python process. Pipeline and Worker lifecycles must not independently manage the Interpreter.

## Decision

The first release uses **the existing CPython Interpreter owned by the host Python process**.

1. The Python application starts the process and owns CPython Interpreter initialization and finalization.
2. Importing the NexusFlow Python SDK attaches NexusFlow's bindings and Runtime integration to the already-running Interpreter.
3. All Pipelines and Python Module instances in the same host process use that Interpreter.
4. NexusFlow does not call `Py_Initialize()`, `Py_Finalize()`, or otherwise create or destroy the host Interpreter.
5. Pipeline manages its own Python Module instances according to the Pipeline/Module lifecycle; it does not own the Interpreter.
6. Worker or logical Worker Host instances do not independently create or finalize an Interpreter.
7. NexusFlow must release Python Module instances and all Python object references it owns as part of its own resource teardown, while the host Interpreter is still valid.
8. The first release does not use CPython sub-interpreters and does not provide interpreter-level isolation between Pipelines or Python Modules.
9. The Python SDK does not expose user-facing `global_init()` or `global_deinit()` functions for Interpreter management. Import and normal object lifecycles are sufficient for the first-release Python-hosted model.
10. Embedding CPython in a C++-hosted application is outside the first-release capability boundary. If introduced later, it requires a separate design for Interpreter ownership, initialization, GIL coordination, and shutdown.

## Rationale

- Matches the Python SDK's intended use: users import NexusFlow from an existing Python application.
- Avoids managing an Interpreter that is already owned by the host Python runtime.
- Prevents NexusFlow from accidentally finalizing the Interpreter while other Python libraries or application code still use it.
- Keeps Pipeline and Worker lifecycles separate from process-level Interpreter ownership.
- Avoids adding global initialization APIs that Python users do not need.
- Leaves C++-hosted Python embedding as a separately reviewable future capability rather than silently expanding the first-release scope.

## Alternatives considered

### A. Attach to the host Python Interpreter — accepted

The Python application owns the Interpreter. NexusFlow loads as an extension and manages only its own Runtime and Python-object resources.

### B. Embed and own CPython from a C++ host — out of scope for the first release

This would require NexusFlow to initialize and finalize CPython, coordinate the GIL, define initialization-thread behavior, and carefully sequence shutdown. It is a distinct hosting mode and is not needed for the first-release Python SDK.

### C. One sub-interpreter per Pipeline or Worker Host — not adopted

This adds multi-interpreter compatibility, extension-module support, object-boundary, and GIL-management complexity without being required by the first-release model.

## Consequences

### Positive

- The host Python application remains the sole owner of Interpreter startup and shutdown.
- NexusFlow can coexist with other Python libraries in the same Interpreter.
- NexusFlow does not expose unnecessary global Interpreter lifecycle functions.
- Multiple Pipelines share the same process Interpreter.

### Trade-offs and constraints

- Python Modules in different Pipelines share interpreter-global state, imported modules, and the same process failure domain.
- This decision does not provide security isolation or protection against native-extension crashes.
- NexusFlow must ensure its Python objects and module instances are released before the host Interpreter shuts down.
- GIL acquisition/release policy for Runtime execution threads, Python Module instance reentrancy, and execution serialization remain separate design decisions.
- C++-hosted Python embedding is not supported by this first-release decision.

## Follow-up decisions

The following are intentionally **not decided by this ADR** and require separate review:

1. GIL acquisition/release rules for Python calls from dedicated Worker threads and shared ThreadPool threads.
2. How NexusFlow detects and handles Runtime teardown while Python objects are still alive.
3. Python Module instance reentrancy and execution serialization policy.
4. Whether the recommended binding implementation will be pybind11.
5. Supported CPython versions and Python package/build distribution strategy.

If C++-hosted embedding is proposed in the future, its initialization API, Interpreter ownership, GIL behavior, and shutdown sequence must be decided in a separate ADR.

## Implementation invariants

- In the first release, NexusFlow uses the CPython Interpreter already initialized by the host Python process.
- NexusFlow must not initialize or finalize that host Interpreter.
- The Python SDK must not require users to call `global_init()` or `global_deinit()`.
- Pipeline, Module, Worker, and logical Worker Host lifecycles must not independently create or finalize the Interpreter.
- NexusFlow-owned Python Module instances and Python references must be released while the host Interpreter is still valid.
