# 2 - Linear vision pipeline

A five-stage vision pipeline declared entirely in YAML:

```
StreamPuller -> VideoDecoder -> PersonDetector -> BehaviorAnalyzer -> AlarmPusher
```

Every module is a mock: the puller produces frames, the decoder drops frames
(`skipInterval`), the detectors attach boxes, and the alarm pusher writes the
result. No model or video file is needed.

## Run

```bash
./build/examples/2-linear-vision-pipeline/nexusflow_linear_pipeline \
    examples/2-linear-vision-pipeline/config.yaml
```

Runs for 10 seconds, then stops and de-initializes.

## What to look at

- [`config.yaml`](config.yaml) — `graph.messageQueueCapacity` is required; each
  module's `config:` block is handed to its `Configure()`.
- `MyStreamPullerModule` is a source: it has no input edge and produces from
  `Process()`.
- `MyDecoderModule` reads `skipInterval` from its config and drops frames.
- `MyAlarmPusherModule` writes to `savePath` and flushes in `DeInit()`.
