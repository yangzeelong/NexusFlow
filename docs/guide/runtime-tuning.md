# Runtime Tuning and Metrics

> Part of the [NexusFlow README](../../README.md).


Every graph edge gets its own bounded message queue, and the queue capacity is the
backpressure depth of the pipeline: how many messages may be in flight between two
stages. Depth is a property of the pipeline, not of the framework, so there is no
default: raise it for throughput-heavy stages and lower it for latency-sensitive
ones.

In YAML (required):

```yaml
graph:
  name: "VideoAnalyticsPipeline"
  messageQueueCapacity: 64   # required, must be positive
  modules:
    # ...
```

Programmatically:

```cpp
auto pipeline = nexusflow::PipelineBuilder()
    .AddModule(source)
    .AddModule(sink)
    .Connect("source", "sink")
    .Build(64);   // required: the builder will not guess an edge capacity
```

`Pipeline::GetEdgeCapacity()` reports the depth the built pipeline used.

`Pipeline::GetSnapshot()` returns a snapshot of the runtime counters without
stopping the pipeline:

```cpp
const nexusflow::PipelineSnapshot snapshot = pipeline->GetSnapshot();

for (const auto& edge : snapshot.edges) {
    // edge.from, edge.to, edge.capacity, edge.size, edge.maxSize,
    // edge.pushedTotal, edge.poppedTotal, edge.droppedTotal, edge.discardedTotal
}
for (const auto& module : snapshot.modules) {
    // module.name, module.processTotal, module.droppedTotal,
    // module.joinExpiredTotal, module.failedTotal
}
std::cout << snapshot.ToString() << std::endl;   // one line, greppable
```

An edge reports `capacity == 0` when it is unbounded, and `maxSize` is the deepest
backlog observed since the last reset. `ResetWatermarks()` resets only those water
marks to the current queue depth: the `*Total` counters are cumulative for the life
of the pipeline and never go back, so differencing two snapshots stays a rate. The
modules are read before the edges, so a reader can take a module and then the edge
it writes into without seeing a message that left the module but has not reached
the edge yet.
