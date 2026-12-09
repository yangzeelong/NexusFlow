# 16 - Error paths

Four public-API failures, each checked at run time:

| Case | Expected result |
| --- | --- |
| A module's `Init()` returns `FAILURE` | `Pipeline::Init()` returns non-zero and the already-initialized module is de-initialized |
| `Start()` without `Init()` | `UNINITIALIZED_ERROR` |
| `CreateFromYaml()` on a missing file | `nullptr` |
| `CreateFromYaml()` on a cyclic graph | `nullptr` |

The cyclic YAML is written to a temporary file in the working directory and
removed afterwards; the module class it names is registered by the executable.

## Run

```bash
./build/examples/16-error-paths/nexusflow_error_paths
```

The example exits non-zero if any expectation is not met.
