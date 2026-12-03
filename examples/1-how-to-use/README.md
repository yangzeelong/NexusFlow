# 1 - How to use

The entry point of the framework. It builds the same diamond graph twice:

```
            +--> ProcessNode1 --+
InputNode --+                    +--> OutputNode
            +--> ProcessNode2 --+
```

- **Programmatic mode** (no argument): `PipelineBuilder` adds the modules and
  connects them in code.
- **Declarative mode** (one argument): the same graph comes from
  [`config.yaml`](config.yaml) through `Pipeline::CreateFromYaml()`.

## Run

```bash
# Programmatic mode
./build/examples/1-how-to-use/nexusflow_how_to_use

# Declarative mode
./build/examples/1-how-to-use/nexusflow_how_to_use examples/1-how-to-use/config.yaml
```

Both run for 10 seconds and log one line per message as it crosses each stage.

## What to look at

- `PipelineBuilder::Build(capacity)` — the edge depth is stated by the caller,
  never guessed by the framework.
- `NEXUSFLOW_REGISTER_MODULE(...)` at the end of each module header — including
  the header is what makes YAML mode resolve the class in `CreateFromYaml()`.
- `MockInputModule` produces, `MockProcessModule` appends to the message, and
  `MockOutputModule` consumes. Each module only implements `Process()`; the
  framework owns the threads and the queues.
