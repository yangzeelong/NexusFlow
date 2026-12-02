# Containers (cs): Header-Only C++14 Containers & Std Extensions

[![ci](https://github.com/yangzeelong/Containers/actions/workflows/ci.yml/badge.svg)](https://github.com/yangzeelong/Containers/actions/workflows/ci.yml)
[![License: MIT](https://img.shields.io/badge/License-MIT-yellow.svg)](https://opensource.org/licenses/MIT)
[![C++_Version](https://img.shields.io/badge/C++-14%2B-blue.svg)]()

**Containers** (friends call it **cs**) is a header-only C++14 library of
Rust-inspired `std` extensions (`stdx/`), general-purpose containers
(`collections/`), concurrency primitives (`concurrency/`) and a command-line
parser (`cli/`). Other C++14 projects consume it as a package.
Everything lives in the `containers::` namespace and installs with
`find_package(Containers CONFIG)`.

The library is deliberately self-contained — it contains no framework runtime, no
pipeline, no executor and no scheduling. Every component is usable on its own, so
the whole surface (copies, detach, queues, blocking, wake-up) runs in unit tests,
in CI, or on a machine with nothing else installed. Third-party dependencies
(googletest for tests, Google Benchmark for benchmarks) are build-time only and
never enter the installed package.

## Features

The include tree mirrors the API groups — `stdx/`, `collections/`,
`concurrency/`, `cli/` — while the namespace stays flat (`containers::`) and every
header is included individually.

### `stdx/` — Rust-inspired std extensions

*   **Type-erased variant** — `containers::Any` is a simplified, C++14-compatible
    `std::any`: typed lookup, deep copy on copy.
*   **Rust-style optional** — `Optional<T>` uses manual placement construction with
    exception-safe `reset()`/assignment (global namespace on purpose, to match the
    interface it was originally extracted from).
*   **Non-owning pointer view** — `ViewPtr<T>` is a zero-cost wrapper explicitly
    modelling "I don't own it", with `std::hash` support for unordered containers.
*   **Non-owning string view** — `containers::StringView` is a C++14 stand-in for
    `std::string_view`: a constexpr-friendly view over any character buffer with
    substring, compare, find/rfind and prefix/suffix checks. It never allocates,
    keeps embedded NUL bytes, and provides `std::hash` plus an `_sv` literal.
*   **Rust-style result** — `containers::Result<T, E>` with a `Result<void, E>`
    specialization, `map` / `mapErr` / `andThen` / `unwrapOr`, plus a `Unit` type
    for empty payloads. C++14, no exceptions required.
*   **Rust-style Cow** — `containers::Cow<T>` is either borrowed or owned; reads
    are free and the first `toMut()` deep-copies, the same contract as
    `std::borrow::Cow`.
*   **Lazy initialization** — `OnceCell<T>` initializes at most once through a
    factory (thread-safe `std::call_once`), `Lazy<T>` wraps it behind `*`/`->`.
*   **Interior mutability** — `Cell<T>` hands out copies and can be updated through
    a const reference, while `RefCell<T>` adds Rust-style runtime borrow checking:
    many shared borrows or one mutable borrow at a time, with throwing `borrow()` /
    `borrowMut()` and non-throwing `tryBorrow()` / `tryBorrowMut()` variants.
*   **Typed bit flags** — `BitFlags<Enum>` wraps an enum's bit pattern with
    `contains` / `insert` / `remove` and `|`, `&`, `^`, `~` operators.
*   **Non-zero integers** — `NonZero<T>` encodes the "never zero" invariant;
    `TryNew` returns an empty `Optional` instead of asserting.
*   **Shared strings** — `SharedStr` is `Arc<str>`: immutable, cheap to clone and
    slice, with content comparison and `SharedStrHash` for unordered containers.
*   **Scope guard** — `ScopedGuard` / `OnScopeExit` runs a callable on scope exit
    unless dismissed, for rollback and cleanup paths that must not be forgotten.

### `collections/` — general-purpose containers

*   **Ref-counted byte buffers** — `Bytes` clones and slices share storage,
    `BytesMut` grows mutably and `freeze()` hands the buffer over without copying.
*   **Small vectors** — `SmallVec<T, N>` stores up to `N` elements inline and
    promotes to a heap vector on the first overflow, like Rust's `smallvec`.
*   **Insertion-ordered map** — `IndexMap<K, V>` is a hash map that iterates in
    insertion order, with O(1) `swapErase` and order-preserving `erase`.
*   **Stable slots** — `SlotMap<T>` hands out generation-tagged `SlotKey`s, so a
    stale key can never alias a reused slot (`clear` invalidates every key).
*   **Growable bitset** — `BitSet` is a dynamically sized bit vector stored in
    64-bit words: `insert` / `remove` / `contains`, automatic growth, `count`,
    `nextSetBit` iteration and bitwise `&`, `|`, `^`, `~` operators.

### `concurrency/` — queues, threads and shared ownership

*   **Blocking concurrent queue** — `ConcurrentQueue<T>` is a mutex/condition-variable
    bounded or unbounded MPMC queue with shutdown wake-up, FIFO order and lifetime counters.
*   **Lock-free SPSC ring queue** — `SpscQueue<T>` is a bounded single-producer/
    single-consumer ring buffer with cache-line-padded hot indices, Dekker-correct
    wake-up handshake and a spin/condition-variable blocking path. A non-positive
    capacity transparently falls back to `ConcurrentQueue`.
*   **Atomic shared_ptr** — `AtomicSharedPtr<T>` is a C++14 stand-in for C++20's
    `std::atomic<std::shared_ptr<T>>` (mutex-based load/store/exchange/CAS).
*   **Bounded lock-free MPSC queue** — `MpscQueue<T>` is a multi-producer /
    single-consumer ring buffer: producers reserve slots through a CAS and publish
    with a release sequence word, the consumer recycles them. `waitAndPop()` parks
    the consumer on a condition variable that producers only touch when it is
    idle, and `close()` wakes a blocked consumer and rejects new pushes.
*   **Join-on-destroy threads** — `Thread` is a move-only RAII wrapper around
    `std::thread` that joins in its destructor instead of terminating the process;
    `ScopedThread` is the non-movable, non-detachable variant for structured
    concurrency, so a worker can never outlive its scope.

### `cli/` — command-line parsing

*   **Python-argparse-style parser** — `CommandParser` registers typed arguments
    with `addArgument<int>("--port", "-p").defaultValue(8080).help("listen port")`
    and flags with `addFlag("--verbose", "-v")`; `parseArgs()` accepts `argc/argv`
    or a `std::vector<std::string>` and returns a namespace-like `CommandArgs`.
    Read values with `args.get<int>("port")`, check `args.isSet("port")` /
    `args.helpRequested()`, and render `usage()` / `help()`.
*   **Template value conversion** — `CommandValue<T>` is the customization point:
    built-in specializations cover integers (with range checks), floating point,
    `bool`, `std::string` and `std::vector<T>` (comma-separated); specialize it to
    parse your own type.
*   **Supported syntax** — `--name value`, `--name=value`, `-n value`, `-nvalue`,
    `-n=value`, combined short flags (`-vq`), `--` and an automatic `--help`.

## Quick Start

```bash
cmake -S . -B build -DCMAKE_BUILD_TYPE=Release
cmake --build build --parallel 16
ctest --test-dir build --output-on-failure
```

First-party test and benchmark targets compile warnings-as-errors
(`-Wall -Wextra -Werror` on GCC/Clang, `/W4 /WX` on MSVC); the exported header-only
target itself stays free of these flags.

The checked-in `examples/consumer/` project is a standalone downstream user: point it
at an install prefix with `find_package(Containers CONFIG)` — exactly what the CI does
for every change:

```bash
cmake --install build --prefix <dir>
cmake -S examples/consumer -B consumer-build -DCMAKE_PREFIX_PATH=<dir>
cmake --build consumer-build
./consumer-build/consumer
```

`examples/consumer/CMakeLists.txt` defaults the single-config build type to
Release (matching the shipped package); pass `-DCMAKE_BUILD_TYPE=Debug` etc. to
override.

## CMake Targets

The library is header-only, so every target is an `INTERFACE` target. Depend on
the narrowest group you need, or on the umbrella target:

| Target | Headers | Depends on |
| --- | --- | --- |
| `Containers::stdx` | `Config.hpp`, `stdx/*.hpp` | — |
| `Containers::collections` | `collections/*.hpp` | `Containers::stdx` |
| `Containers::concurrency` | `concurrency/*.hpp` | `Containers::stdx` |
| `Containers::cli` | `cli/*.hpp` | `Containers::stdx` |
| `Containers::containers` | all of the above (umbrella) | the four group targets |

```cmake
find_package(Containers CONFIG REQUIRED)

target_link_libraries(app PRIVATE Containers::stdx)        # only stdx
target_link_libraries(app PRIVATE Containers::containers)  # everything
```

The in-tree build uses the same split: `containers_tests` and
`containers_benchmarks` link the four group targets directly, so a broken
include path or a missing dependency fails the build instead of hiding behind
the umbrella.

## Repository Layout

| Path | Contents |
| --- | --- |
| `include/containers/stdx/` | Rust-inspired std extensions: `Any.hpp`, `Optional.hpp`, `Result.hpp`, `Unit.hpp`, `Cow.hpp`, `Cell.hpp`, `OnceCell.hpp`, `BitFlags.hpp`, `NonZero.hpp`, `ScopedGuard.hpp`, `SharedStr.hpp`, `StringView.hpp`, `ViewPtr.hpp` |
| `include/containers/collections/` | General-purpose containers: `Bytes.hpp`, `SmallVec.hpp`, `IndexMap.hpp`, `SlotMap.hpp`, `BitSet.hpp` |
| `include/containers/concurrency/` | Queues, threads and shared ownership: `ConcurrentQueue.hpp`, `SpscQueue.hpp`, `MpscQueue.hpp`, `AtomicSharedPtr.hpp`, `Thread.hpp` |
| `include/containers/cli/` | Command-line parsing: `CommandParser.hpp` (`CommandParser`, `CommandOption<T>`, `CommandFlag`, `CommandValue<T>`, `CommandArgs`) |
| `include/containers/Config.hpp` | `CS_NODISCARD` feature shim shared by the headers |
| `tests/` | GoogleTest sources grouped by component (`stdx/`, `collections/`, `concurrency/`, `cli/`) + `gtest_main.cpp` runner |
| `benchmarks/` | `benchmark_main.cpp` + Google Benchmark suites grouped by component (`stdx/`, `collections/`, `concurrency/`) |
| `examples/consumer/` | Standalone downstream project: `find_package(Containers CONFIG)` + install prefix |
| `cmake/` | `include.cmake`, `Utils.cmake`, `Summary.cmake`, `3rdparty/*.cmake`, `ContainersConfig.cmake.in` |
| `.github/workflows/ci.yml` | Linux (gcc, clang) and Windows (MSVC) build + test + install-consume + benchmark smoke; Linux sanitizer jobs (ASan+UBSan, TSan) |

## Testing & Benchmarking

```bash
ctest --test-dir build --output-on-failure                            # 2 tests: unit tests + benchmarks
./build/benchmarks/containers_benchmarks --benchmark_min_time=0.05s   # standalone benchmark run
```

Current suites: `AnyTest`, `OptionalThrowingTest`, `ConcurrentQueueTest`,
`SpscQueueTest`, `MpscQueueTest`, `ResultTest`, `UnitTest`, `ScopedGuardTest`,
`CowTest`, `OnceCellTest`, `CellTest`, `RefCellTest`, `LazyTest`, `BytesTest`,
`BytesMutTest`, `BitFlagsTest`, `NonZeroTest`, `SmallVecTest`,
`AtomicSharedPtrTest`, `ThreadTest`, `ScopedThreadTest`, `SharedStrTest`,
`IndexMapTest`, `SlotMapTest`, `BitSetTest`, `StringViewTest`,
`CommandParserTest`, `CommandValueTest`, `CommandArgsTest`. Test sources
are found by suffix: any `*Test.cpp` under `tests/` is compiled into
`containers_tests`, so a new test file is picked up automatically.

Offline builds can reuse a local google benchmark source tree with
`-DFETCHCONTENT_SOURCE_DIR_GOOGLEBENCHMARK=<googlebenchmark-src>` and a local
googletest tree with `-DFETCHCONTENT_SOURCE_DIR_GOOGLETEST=<googletest-src>`.

## Package

`cmake --install build --prefix <dir>` installs
`include/containers/**/*.hpp` (headers keep their group sub-directories) and
`lib/cmake/Containers/ContainersConfig.cmake`, which exports the umbrella
`Containers::containers` plus the per-group targets listed in
[CMake Targets](#cmake-targets). There is no third-party runtime dependency —
the package is pure C++ headers, so a downstream `find_package(Containers CONFIG)`
pulls nothing extra.

## License

MIT — see [LICENSE](LICENSE). Copyright (c) 2026 yangzeelong.
