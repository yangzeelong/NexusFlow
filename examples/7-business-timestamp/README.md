# 7. Business timestamp

Timestamps are application data, not framework metadata. `TimedData` carries a
Unix Epoch millisecond timestamp next to the business value; the source stamps
each frame with `std::chrono::system_clock`, two forwarding modules pass the
payload through, and the sink reads both fields and reports the age.

Run:

```bash
./build/examples/7-business-timestamp/nexusflow_business_timestamp
```

On Windows the executable is under `build/examples/7-business-timestamp/Release/`.
