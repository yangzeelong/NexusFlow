# 3 - Vision join pipeline

A fan-out/fan-in graph with a join stage:

```
StreamPuller -> FrameDecoder --+--> HeadDetector ---+
                               |                     +--> HeadPersonFusion -> BehaviorAnalyzer -> AlarmPusher
                               +--> PersonDetector --+
```

`HeadPersonFusion` has two inputs. With `syncInputs: true` the worker pairs the
two messages that share a `MessageMeta::messageId` and delivers them as one
`std::unordered_map<std::string, Message>`.

## Run

```bash
./build/examples/3-vision-join/nexusflow_vision_join \
    examples/3-vision-join/config.yaml
```

Runs for 10 seconds. The fusion stage logs `Fusion(HEAD-xxx, PERSON-xxx)` for
every joined pair.

`HeadDetector` is configured with `dropEvery: 3`, so every third detection is
deliberately skipped while `PersonDetector` still sends its half. That partial
group waits for `joinTimeoutMs` (200 ms here) and is then abandoned:
`HeadPersonFusion` logs

```
[HeadPersonFusion] OnDropped: reason=join-timeout count=1 (partial join group abandoned)
```

The same loss appears in `ModuleSnapshot::joinExpiredTotal` and
`ModuleSnapshot::droppedTotal` for `HeadPersonFusion`; the other two frames of
each three still fuse normally. The timeout abandons messages, so the loss shows
up in `joinExpiredTotal` and `droppedTotal`; the snapshot's `code` stays
`SUCCESS` because no `Process()` threw. Set `dropEvery: 0` for a lossless run.

## What to look at

- [`config.yaml`](config.yaml) — `syncInputs: true` is read by the worker, not
  by the module.
- The join map is keyed by the **input edge name**
  (`"HeadDetector -> HeadPersonFusion"`), so `HeadPersonFusionModule` matches
  its two inputs by prefix rather than by the bare module name.
- `joinTimeoutMs` bounds how long a partial group waits before it is dropped and
  reported through `OnDropped`; `HeadPersonFusion` opts in with
  `HasDropEvents()`. Set `dropEvery: 0` to run the lossless path.
