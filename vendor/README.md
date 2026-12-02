# Vendored dependencies

Build-time and tooling dependencies are checked in here, so these three need
neither network access nor `-DFETCHCONTENT_SOURCE_DIR_*` paths. The remaining
FetchContent dependencies (spdlog, yaml-cpp) still have to be fetched or
supplied from a local source directory.

| Directory | Project | Version | Commit | License | Used by |
| --- | --- | --- | --- | --- | --- |
| `googletest/` | [google/googletest](https://github.com/google/googletest) | 1.15.2 | `03597a01ee50ed33e9dfd640b249b4be3799d395` | BSD-3-Clause | `nexusflow_tests` |
| `benchmark/` | [google/benchmark](https://github.com/google/benchmark) | 1.8.0 | `2dd015dfef425c866d9a43f2c67d8b52d709acb6` | Apache-2.0 | `nexusflow_benchmarks` |
| `containers/` | [yangzeelong/Containers](https://github.com/yangzeelong/Containers) | `27ddcd2` | `27ddcd2b1ada7d8a9f428c5dcad214044d6cacc6` | MIT | `pipeline_benchmark` CLI |

Each directory keeps the upstream `LICENSE` and a `README.vendor.md` that records
the exact source, what was kept, and any local modification.

## Updating a vendored dependency

1. Replace the directory with the new upstream release, keeping the same
   subset of files (see the dependency's `README.vendor.md`).
2. Update the version/commit in that `README.vendor.md` and in the table above.
3. Reconfigure from a clean build directory and run the full test suite plus the
   benchmark build (`WITH_TESTING=ON`, `WITH_BENCHMARK=ON`).

Do not edit the upstream `CMakeLists.txt` files; the integration lives in
`cmake/3rdparty/*.cmake`.
