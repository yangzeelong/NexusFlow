# Vendored: GoogleTest

- Project: google/googletest
- Upstream: https://github.com/google/googletest
- Version: 1.15.2
- Commit: `03597a01ee50ed33e9dfd640b249b4be3799d395`
- License: BSD-3-Clause (see `LICENSE`)

## Purpose

Unit tests (`nexusflow_tests`). Build-time only; not installed or exported.

## Included files

`CMakeLists.txt`, `googletest/` (including its `docs/`, `samples/`, `test/`,
`cmake/`, `include/` and `src/` directories), `LICENSE`, `README.md`.

`googlemock/`, CI configuration and Bazel files are omitted; `BUILD_GMOCK=OFF`
is set in `cmake/3rdparty/gtest.cmake`.

## Local modifications

None.
