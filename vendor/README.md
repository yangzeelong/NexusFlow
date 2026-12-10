# Vendored dependencies

All third-party dependencies are checked in here, so a build needs neither
network access nor `-DFETCHCONTENT_SOURCE_DIR_*` paths.

| Directory | Project | Version | Commit | License | Used by |
| --- | --- | --- | --- | --- | --- |
| `googletest/` | [google/googletest](https://github.com/google/googletest) | 1.15.2 | `03597a01ee50ed33e9dfd640b249b4be3799d395` | BSD-3-Clause | `nexusflow_tests` |
| `benchmark/` | [google/benchmark](https://github.com/google/benchmark) | 1.8.0 | `2dd015dfef425c866d9a43f2c67d8b52d709acb6` | Apache-2.0 | `nexusflow_benchmarks` |
| `containers/` | [yangzeelong/Containers](https://github.com/yangzeelong/Containers) | `27ddcd2` | `27ddcd2b1ada7d8a9f428c5dcad214044d6cacc6` | MIT | `pipeline_benchmark` CLI |
| `spdlog/` | [gabime/spdlog](https://github.com/gabime/spdlog) | 1.10.0 | `76fb40d95455f249bd70824ecfcae7a8f0930fa3` | MIT | `nexusflow` logging |
| `yaml-cpp/` | [jbeder/yaml-cpp](https://github.com/jbeder/yaml-cpp) | 0.8.0 | `f7320141120f720aecc4c32be25586e7da9eb978` | MIT | `nexusflow` YAML graphs |
| `jsoncpp/` | [open-source-parsers/jsoncpp](https://github.com/open-source-parsers/jsoncpp) | 1.9.5 | `5defb4ed1a4293b8e2bf641e16b156fb9de498cc` | MIT | extensions (opt-in) |
| `json/` | [nlohmann/json](https://github.com/nlohmann/json) | 3.11.2 | `0ca0fe433eb70cea0d5761079c0c5b47b736565b` | MIT | extensions (opt-in) |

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
