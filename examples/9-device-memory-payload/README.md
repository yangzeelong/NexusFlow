# 9 - Device memory payload

A payload whose `shared_ptr` points at device memory is the case ADR 0009 calls
out: a copy of the payload is not a copy of the device allocation.

- Copying a `Message` shares the payload holder; copying the *payload* duplicates
  the `shared_ptr`, so both copies still point at the same `DeviceMemory`.
  Writing through either is visible through the other.
- `CloneAble<DeviceTensor>` is specialised to allocate a second device buffer and
  copy its contents, standing in for a device-to-device copy. After
  `Message::Clone()`, the two buffers have different `#id`s and do not affect each
  other.
- The `weak_ptr` after the scope shows the original device buffer is released
  once, when the last alias goes away.

## Run

```bash
./build/examples/9-device-memory-payload/nexusflow_device_memory_payload
```

The example uses a host `std::vector` instead of a real device allocation so it
runs without a GPU; only identity (`#id`) and lifetime are demonstrated.
