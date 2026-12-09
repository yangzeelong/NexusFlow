# 2 - Vision linear pipeline

A five-stage vision pipeline declared entirely in YAML:

```
StreamPuller -> FrameDecoder -> PersonDetector -> BehaviorAnalyzer -> AlarmPusher
```

Every module is a mock: the puller produces frames, the decoder drops frames
(`skipInterval`), the detectors attach boxes, and the alarm pusher writes the
result. No model or video file is needed.

## Run

```bash
./build/examples/2-vision-linear/nexusflow_vision_linear \
    examples/2-vision-linear/config.yaml
```

Runs for 10 seconds, then stops and de-initializes.

## What to look at

- [`config.yaml`](config.yaml) — `graph.messageQueueCapacity` is required; each
  module's `config:` block is handed to its `Configure()`.
- `StreamPullerModule` is a source: it has no input edge and produces from
  `Process()`.
- `FrameDecoderModule` reads `skipInterval` from its config and drops frames.
- `AlarmPusherModule` writes to `savePath` and flushes in `DeInit()`.
