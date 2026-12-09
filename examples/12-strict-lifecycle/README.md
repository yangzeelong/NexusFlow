# 12 - Strict lifecycle

`PipelineContext::EnableStrictLifecycle()` turns `Start()` into a certification
step: the run is either one the lossless drain contract covers, or it is refused
before any queue or worker is touched.

| Run | Topology / policy | `Start()` |
| --- | --- | --- |
| 1 | Linear, one thread per module, `kBlock` | `SUCCESS` |
| 2 | Fan-out (`Source -> Left`, `Source -> Right`) | `FAILED_STRICT_MODE_UNSUPPORTED` |
| 3 | Linear, `QueueFullPolicy::kDropCurrent` | `FAILED_STRICT_MODE_UNSUPPORTED` |

Strict mode also refuses a shared thread pool and a join (multi-input) module.
The certified set is deliberately small because only that set has a checked
"close entry, drain every stage, then close outputs" stop.

## Run

```bash
./build/examples/12-strict-lifecycle/nexusflow_strict_lifecycle
```

The example exits non-zero if any of the three expectations is not met.
