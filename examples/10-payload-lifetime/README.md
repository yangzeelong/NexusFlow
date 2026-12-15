# 10 - Payload lifetime across a pipeline

A resource payload is passed between real modules, not just used inside one
`Process()` call:

```
Source --+--> Annotator --> AnnotatedSink   (clones before writing)
         |
         +--> Inspector                     (reads the untouched original)
```

- Copying a `Message` from one edge to another copies the payload holder, so
  both branches observe the same `FrameBuffer`; no byte is copied.
- `Annotator` calls `Message::Clone()` before writing. `CloneAble<FrameBuffer>`
  allocates a second buffer, so the write stays in that branch.
- `Inspector` reads the source's buffer and verifies byte 0 is still untouched.
- `AnnotatedSink` keeps the last two `Message`s alive after `Process()` until
  the application calls `ReleaseHeld()` after `Stop()`, showing that a payload
  lives while any alias exists and that Stop() calls no module stop callback.

## Run

```bash
./build/examples/10-payload-lifetime/nexusflow_payload_lifetime
```

The example exits non-zero if a clone did not happen, if the annotation leaked
into the shared payload, or if the allocation/release counts differ. Watch the
log: the source and Inspector report the same buffer `#id`, the Annotator
reports a different clone `#id`, and every buffer logs `released` exactly once.
