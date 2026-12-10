# Vendored: yaml-cpp

- Project: jbeder/yaml-cpp
- Upstream: https://github.com/jbeder/yaml-cpp
- Version: 0.8.0
- Commit: `f7320141120f720aecc4c32be25586e7da9eb978`
- License: MIT (see `LICENSE`)

## Purpose

YAML parsing for `Pipeline` graph declarations. Built and installed by
`cmake/3rdparty/yaml-cpp.cmake`; the exported NexusFlow package references
`yaml-cpp::yaml-cpp`.

## Included files

`CMakeLists.txt`, `include/`, `src/`, `LICENSE`, `README.md`,
`cmake_uninstall.cmake.in`, `yaml-cpp-config.cmake.in`, `yaml-cpp.pc.in`.

`test/`, `util/`, `docs/`, `.github/` and the Bazel files are omitted.
`YAML_CPP_BUILD_TOOLS=OFF` is set in `cmake/3rdparty/yaml-cpp.cmake`, so the
`util/` tools are not needed.

## Local modifications

None.
