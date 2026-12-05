# 3 - Joined vision pipeline

A fan-out/fan-in graph with a join stage:

```
StreamPuller -> VideoDecoder --+--> HeadDetector ---+
                               |                     +--> HeadPersonFusion -> BehaviorAnalyzer -> AlarmPusher
                               +--> PersonDetector --+
```

`HeadPersonFusion` has two inputs. With `syncInputs: true` the worker pairs the
two messages that share a `MessageMeta::messageId` and delivers them as one
`std::unordered_map<std::string, Message>`.

## Run

```bash
./build/examples/3-joined-vision-pipeline/nexusflow_joined_pipeline \
    examples/3-joined-vision-pipeline/config.yaml
```

Runs for 10 seconds. The fusion stage logs `Fusion(HEAD-xxx, PERSON-xxx)` for
every joined pair.

## What to look at

- [`config.yaml`](config.yaml) — `syncInputs: true` is read by the worker, not
  by the module.
- The join map is keyed by the **input edge name**
  (`"HeadDetector -> HeadPersonFusion"`), so `MyHeadPersonFusionModule` matches
  its two inputs by prefix rather than by the bare module name.
- `joinTimeoutMs` (not set here) bounds how long a partial group waits before it
  is dropped and reported through `OnDropped`.
