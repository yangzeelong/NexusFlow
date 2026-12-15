# 12 - Strict lifecycle

`PipelineContext::EnableStrictLifecycle()` turns `Start()` into a topology and
queue-policy preflight step: the run is either in the certified set (linear
graph, one thread per module, `QueueFullPolicy::kBlock`) or it is refused before
any queue or worker is touched. It does not change `Stop()` semantics: the
single `Stop()` remains synchronous and immediate, and discards the edge
backlog.

| Run | Topology / policy | `Start()` |
| --- | --- | --- |
| 1 | Linear, one thread per module, `kBlock` | `SUCCESS` |
| 2 | Fan-out (`Source -> Left`, `Source -> Right`) | `FAILED_STRICT_MODE_UNSUPPORTED` |
| 3 | Linear, `QueueFullPolicy::kDropCurrent` | `FAILED_STRICT_MODE_UNSUPPORTED` |

Strict mode also refuses a shared thread pool and a join (multi-input) module.

## Run

```bash
./build/examples/12-strict-lifecycle/nexusflow_strict_lifecycle
```

The example exits non-zero if any of the three expectations is not met.
