# Feeding a Running Pipeline

> Part of the [NexusFlow README](../../README.md).


A graph normally feeds itself: every source produces from its own `Process()`. For external
data (a decoder, a socket, a test driver) the source can instead be *passive*: override
`Module::IsPassiveSource()` to return `true`, leave `Process()` empty, and call
`Pipeline::Push()` / `TryPush()` on the running pipeline.

```cpp
class InletModule : public nexusflow::Module {
public:
    InletModule() : Module("inlet") {}
    bool IsPassiveSource() const override { return true; }
    void Process(nexusflow::Message&) override {}   // never produces on its own
};

// ... build the pipeline with InletModule connected downstream, then Init() and Start()
nexusflow::Message msg = nexusflow::MakeMessage(frame, "inlet");  // payload is a shared_ptr
const auto result = pipeline->Push("inlet", msg);   // blocks while an output edge is full
if (result != nexusflow::PushResult::kOk) {
    LOG_WARN("inlet push rejected: {}", static_cast<int>(result));
}
```

`Push()` writes straight into the passive source's output edges; from there the message
travels the graph like any other message, so the sink histograms and counters work
unchanged. `TryPush()` never blocks and reports `kQueueFull` instead, which is what a
non-blocking producer loop wants.

| `PushResult` | Meaning |
| --- | --- |
| `kOk` | every output edge accepted the message |
| `kNotRunning` | `Start()` has not been called, the pipeline is not initialized, or `Stop()` has completed |
| `kUnknownModule` | no module with that name |
| `kNotSource` | the named module has inputs, so it is not a boundary source |
| `kNotPassiveSource` | the source produces on its own; use a passive source instead |
| `kQueueFull` | an output edge is full right now: `TryPush()` under any policy, or `Push()` under `kDropCurrent` |
| `kClosed` | the Push entry is closed or an output edge is shut down, e.g. `Stop()` is in progress |

Rules of the road:

- **One producer thread** may call `Push`/`TryPush` at a time. The edges are single-producer
  queues, so a second caller would be a second producer; serialize it externally.
- **Frozen at `Start()`**: both `IsPassiveSource()` and `QueueFullPolicy` are evaluated
  once per `Pipeline::Start()` (after `Init()`) and cached for the run (see
  [ADR-0013](../adr/0013-start-boundary-freeze-for-source-and-queue-policy.md)).
  Changing either while the pipeline is running has no effect until the next `Start()`.
- A fan-out passive source has several output edges. Push fan-out is not an atomic
  broadcast across edges: if a blocking `Push()` races with `Stop()`, some earlier edges
  may accept the message while a later edge is closed and refuses it. The call returns
  failure as a whole (never reports overall success when any output failed); already
  delivered copies are not rolled back and are cleaned up as normal Stop discards. A
  failed Push must not be interpreted as "no output received the message".
- `Stop()` discards the remaining queue backlog, including messages accepted from a
  passive source: after `Stop()` returns, every accepted-but-unprocessed message is
  counted in `EdgeSnapshot::discardedTotal`.
- The framework does not attach a timestamp to messages. If an application needs event time,
  it carries it in its own payload; the caller decides what the sink's latency histogram measures.

The behavior is covered by `tests/test/pipeline/PipelinePushTest.cpp`.
