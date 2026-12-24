# NexusFlow Python SDK Extension (`extensions/python`)

Opt-in `nanobind` extension exposing NexusFlow's C++14 pipeline runtime to Python,
including custom Python `Module` subclasses and JSON/YAML graph construction.

## Build (Linux GCC / Clang)

```bash
python3 -m pip install nanobind pytest numpy
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release -DNEXUSFLOW_EXTENSIONS=python
cmake --build build --target _nexusflow -j$(nproc)
PYTHONPATH=build/extensions/python/python pytest extensions/python/tests -v
```

## Install

After building as shown above, `cmake --install` installs the Python package
files (`__init__.py`, `decorators.py`, `lifecycle.py`) **and** the `_nexusflow`
extension module into the same `nexusflow` directory, so the installed prefix is
importable as-is:

```bash
cmake --install build --prefix /tmp/nf-prefix
PYTHONPATH=/tmp/nf-prefix python3 -c "import nexusflow; print(nexusflow.__version__)"
```

Do **not** narrow that command to `--component nexusflow_python`: that component
holds only the compiled module. The `.py` files live in a separate component
(`nexusflow_python_files`), and `--component` takes a single value, so filtering
needs two commands instead of one:

```bash
cmake --install build --prefix /tmp/nf-prefix --component nexusflow_python
cmake --install build --prefix /tmp/nf-prefix --component nexusflow_python_files
```

Installing a wheel is a separate path: `pip install extensions/python` uses
`scikit-build-core` (`build-backend = "scikit_build_core.build"` in
`pyproject.toml`), which installs only the `nexusflow_python` component and takes
the `.py` files from `wheel.packages`. The two paths therefore never install the
same file twice. Their file sets are not symmetric, though: the CMake directory
rule excludes `__pycache__`, `.pytest_cache` and `*.pyc`
(`extensions/python/CMakeLists.txt`), while `wheel.packages` has no filter list of
its own.

## Payload Sharing

Messages travelling through edge queues and `Broadcast` are **shared payload**
holders: copying a `Message` only copies a `shared_ptr` control block, it does
not copy the payload. Two downstream Python modules therefore receive the *same*
Python object, and in-place mutation of that object is visible to both:

```python
import nexusflow as nf

class Mutate(nf.Module):
    def process(self, msg: nf.Message) -> None:
        msg.payload[0] = 1.0   # visible to every other subscriber of the same Message
        self.broadcast(msg)
```

`Message.clone()` gives the caller its **own** `Message` handle (a new payload
holder plus a copy of `MessageMeta`) instead of aliasing the incoming message
object. It isolates the handle and the metadata only — it does **not** isolate
the payload contents:

```python
class Fork(nf.Module):
    def process(self, msg: nf.Message) -> None:
        own = msg.clone()      # separate Message / payload holder
        self.broadcast(own)
```

Note that `clone()` is **shallow** for reference-typed payloads: for `PyPayload`
the clone points at the same Python object and for `TensorPayload` at the same
buffer (`t.clone().tensor_data_ptr == t.tensor_data_ptr`), so mutating the buffer
in place is still visible across the clone. To get a truly independent buffer,
copy the payload itself and build a new message:

```python
class DeepCopy(nf.Module):
    def process(self, msg: nf.Message) -> None:
        arr = msg.payload
        self.broadcast(nf.Message(arr.copy(), source=self.name))
```

This is the existing `Message` semantics, not a Python-specific behaviour.

Payload sharing is **not** thread-safe. Different downstream modules run on
their own worker threads and receive the *same* Python object, so concurrent
in-place writes to a shared payload are not protected by the framework (the GIL
serialises bytecode, not a read-modify-write on an array buffer). A module that
needs to write the payload should hold its own copy, as in `DeepCopy` above.

## Module Hooks

`process(self, msg)` is the only hook a Python module has to implement; every
other hook below is optional and simply not called when it is missing.

| Hook | Required | Default when absent |
| --- | --- | --- |
| `process(msg)` | yes | — |
| `configure(config)` | no | not called |
| `init()` | no | treated as SUCCESS |
| `deinit()` | no | treated as SUCCESS |
| `is_passive_source()` | no | `False` |
| `has_drop_events()` | no | `False` |
| `on_error(error)` | no | no notifications |
| `on_dropped(info)` | no | no notifications |

- `configure`/`init`/`deinit` may return `None`, which counts as SUCCESS, or a
  `nf.ErrorCode`, whose value is then used as the hook result.
- `configure()` runs **once, and only on the YAML/JSON graph path**. A module
  instance handed to `PipelineBuilder.add_module()` never gets a
  `configure()` call — not even when `set_module_config()` was used for it, in
  which case the config is carried on the node but not applied through that hook.
- `has_drop_events()` is read **once while the graph is built**, so changing it
  in `init()` has no effect. While it returns `False` (its default),
  `on_dropped()` never fires.
- `is_passive_source()` is evaluated **once per `Start()`** and frozen for that
  run. Only a module that returned `True` is a valid target for
  `Pipeline.push()`.
- Each Python module holds the GIL for the whole `process()` call, so several
  Python modules run one after another even though they own separate worker
  threads. `broadcast()` and `send_to()` release the GIL.
- ThreadPool mode (`thread_pool_size > 0`) is mutually exclusive with Python
  modules: `start()` raises `RuntimeError`. That guard lives in the Python
  binding layer only — do not hand a pipeline containing Python modules to the
  thread pool from the C++ side.
- One `process()` call emits **at most one** output. Sending from `on_error()`
  or `on_dropped()` raises `RuntimeError` in Python (a `std::logic_error` in the
  C++ core).
- A non-SUCCESS return from `init()` aborts the whole `Pipeline::Init()`:
  the modules initialized so far are rolled back in reverse order and the
  failing module itself is not rolled back.
- `nf.Message.from_array()` accepts **CPU arrays only**; a non-CPU array is
  rejected with `ValueError`.

Payload sharing semantics are described in `## Payload Sharing` above.

## Benchmark

```bash
PYTHONPATH=build/extensions/python/python python3 extensions/python/benchmarks/bench_python_sdk.py --repeats 3
```

Benchmark scopes are not directly comparable. Scenario 2
(`3-stage PyNumpyScale`) builds messages with `nf.Message(numpy_array)`, i.e. the
`PyPayload` path where the payload stays a Python object manipulated under the
GIL; scenario 3 (`CppTensorScale zero-copy`) builds them with
`nf.Message.from_array(numpy_array)`, i.e. the `TensorPayload` path where the C++
module reads the NumPy buffer without the GIL. The two scenarios measure
different payload paths, so their difference must **not** be read as a "C++
speedup ratio".

## Build (Windows MSVC)

```powershell
python -m pip install nanobind pytest numpy
cmake -S . -B build -G "Visual Studio 17 2022" -A x64 -DCMAKE_BUILD_TYPE=Release -DNEXUSFLOW_EXTENSIONS=python
cmake --build build --config Release --target _nexusflow --parallel 16
```

## Test

```powershell
$env:PYTHONPATH = "build/extensions/python/python"
pytest extensions/python/tests -v
```
