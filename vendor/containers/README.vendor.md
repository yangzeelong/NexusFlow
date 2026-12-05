# Vendored: Containers (CLI parser)

- Project: yangzeelong/Containers
- Upstream: https://github.com/yangzeelong/Containers
- Version: `27ddcd2`
- Commit: `27ddcd2b1ada7d8a9f428c5dcad214044d6cacc6`
- License: MIT (see `LICENSE`)

## Purpose

Typed command-line parsing for `pipeline_benchmark`
(`containers/cli/CommandParser.hpp`). Header-only; exposed as the
`Containers::cli` INTERFACE target by `cmake/3rdparty/containers.cmake`.

## Included files

`include/containers/` (the whole header tree, because `CommandParser.hpp`
includes `containers/Config.hpp`, `containers/stdx/Any.hpp` and
`containers/stdx/Result.hpp`), `LICENSE`, `README.md`.

Upstream tests, examples, benchmarks and CMake files are omitted; the project is
not added as a subdirectory.

## Local modifications

None.
