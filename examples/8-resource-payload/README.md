# 8 - Resource payload

A payload that owns a buffer shows where `Message` stops and the payload starts:

- Copying a `Message` copies the payload holder, so no buffer is allocated and
  every alias observes the same `FrameBuffer`.
- `FrameBuffer` is move-only: copying its bytes is a real data copy, so without a
  `CloneAble` specialisation the default policy refuses it and `IsCloneable()`
  would be `false`.
- `CloneAble<FrameBuffer>` opts in with an explicit buffer copy, so
  `Message::Clone()` produces a message whose buffer is independent.

## Run

```bash
./build/examples/8-resource-payload/nexusflow_resource_payload
```

Watch the log: each buffer logs `released` exactly once, not once per Message
alias, and the cloned buffer is a different `#id`.
