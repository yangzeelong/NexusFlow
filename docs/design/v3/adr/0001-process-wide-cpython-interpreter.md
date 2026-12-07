# ADR-0001: Use a Process-wide CPython Interpreter

- **Status:** Accepted
- **Date:** 2026-12-07
- **Decision owners:** NexusFlow project owner
- **Scope:** NexusFlow 3.0 Python Module execution runtime

## Context

NexusFlow 3.0 will execute user-defined Python Modules inside the Runtime process in its first release. The first release does not start a separate Python worker process and does not introduce IPC.

A Runtime process may host multiple Pipelines. Python Module instances belong to their respective Pipeline lifecycles, while the embedded Python interpreter is a process-level execution facility. The interpreter therefore must not be initialized and finalized independently by each Pipeline or by individual Worker instances.

Future process isolation is expected to use a logical Worker Host that groups multiple Python Modules. That future boundary does not require multiple interpreters in the first in-process release.

## Decision

NexusFlow will use **one process-wide CPython Interpreter per Runtime process** in the first release.

1. The process-level Python Runtime owns initialization and finalization of the CPython Interpreter.
2. All Pipelines and all in-process Python Module instances in that Runtime process share the same Interpreter.
3. A Pipeline owns and manages its Python Module instances according to the Pipeline/Module lifecycle; it does not own the Interpreter.
4. A Worker or logical Worker Host does not independently create or finalize an Interpreter.
5. The Runtime must ensure that Python Module instances and all Python object references managed by NexusFlow are released while the Interpreter is still valid, before interpreter finalization.
6. The first release does not use CPython sub-interpreters and does not provide interpreter-level isolation between Pipelines or Python Modules.
7. If process isolation is introduced later, each isolated Worker Host process may own its own process-wide Interpreter. The process boundary and its lifecycle will be designed separately.

## Rationale

- Matches the first-release in-process execution model.
- Supports multiple Pipelines without allowing one Pipeline to shut down an interpreter still used by another.
- Keeps interpreter ownership separate from Pipeline and Worker lifecycles.
- Avoids introducing multi-interpreter complexity before there is a concrete isolation requirement.
- Leaves a straightforward evolution path: an isolated Worker Host process can own its own Interpreter.

## Alternatives considered

### A. One process-wide Interpreter — accepted

All Pipelines and Python Modules share one Interpreter. This provides the simplest ownership and lifecycle model for the first in-process release.

### B. One Interpreter per Pipeline — rejected for the first release

This couples interpreter management to Pipeline lifecycles and introduces multi-interpreter compatibility, extension-module support, object-boundary, and GIL-management complexity. It also makes shared process-level Python resources harder to manage.

### C. One Interpreter per Worker Host — deferred

This aligns conceptually with future Worker Host isolation, but introducing multiple interpreters while all Hosts still live in one process adds complexity without providing process-level fault isolation. Revisit if a concrete in-process interpreter-isolation requirement emerges; otherwise, use one Interpreter per isolated Host process when process isolation is designed.

## Consequences

### Positive

- A single, explicit owner controls Interpreter initialization and finalization.
- Multiple Pipelines can safely share the process-level Python execution facility.
- Pipeline teardown cannot independently finalize the shared Interpreter.
- The future process-isolation model can give each Host process its own Interpreter.

### Trade-offs and constraints

- Python Modules in different Pipelines share interpreter-global state, imported modules, and the same process failure domain.
- This decision does not provide security isolation or protection against native-extension crashes.
- GIL acquisition/release policy, initialization-thread behavior, shutdown sequencing details, Python version support, and pybind11 integration remain separate design decisions.

## Follow-up decisions

The following are intentionally **not decided by this ADR** and require separate review:

1. CPython initialization API and the exact thread that performs initialization.
2. GIL acquisition/release rules for dedicated Worker threads and shared ThreadPool threads.
3. Interpreter shutdown sequence and handling of outstanding Python references.
4. Whether the recommended binding implementation will be pybind11.
5. Python Module instance reentrancy and execution serialization policy.

## Implementation invariants

- There must be at most one active process-wide Interpreter managed by a NexusFlow Runtime process in the first release.
- No Pipeline, Module, Worker, or logical Worker Host may independently finalize that Interpreter.
- Interpreter finalization must occur only after Runtime-owned Python Module instances and Python references have been released.
