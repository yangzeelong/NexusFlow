# 7. Business timestamp

Timestamps are application data, not framework metadata. `TimedData` carries a
Unix Epoch millisecond event timestamp next to the business value; the source
stamps each frame with `std::chrono::system_clock`, two forwarding modules pass
the original message through, and the sink reads both fields. The sink measures
elapsed time with `std::chrono::steady_clock`, not by subtracting wall-clock
timestamps.

Run:

```bash
./build/examples/7-business-timestamp/nexusflow_business_timestamp
```

On Windows the executable is under `build/examples/7-business-timestamp/Release/`.
