# Vendored: JsonCpp

- Project: open-source-parsers/jsoncpp
- Upstream: https://github.com/open-source-parsers/jsoncpp
- Version: 1.9.5
- Commit: `5defb4ed1a4293b8e2bf641e16b156fb9de498cc`
- License: MIT (see `LICENSE`)

## Purpose

Optional JSON support for extensions. Not used by the framework core; an
extension opts in with
`include(${NEXUSFLOW_ROOT_DIR}/cmake/3rdparty/jsoncpp.cmake)`.

## Included files

`CMakeLists.txt`, `cmake/`, `include/`, `src/`, `pkg-config/`, `LICENSE`,
`README.md`, `AUTHORS`, `version.in`, `jsoncpp-namespaced-targets.cmake`,
`jsoncppConfig.cmake.in`.

`test/`, `src/jsontestrunner/`, `src/test_lib_json/`, `example/`, `doc/`,
`devtools/`, `.github/`, the Meson files and the amalgamation scripts are
omitted. `JSONCPP_WITH_TESTS`,
`JSONCPP_WITH_POST_BUILD_UNITTEST` and `JSONCPP_WITH_EXAMPLE` are forced off in
`cmake/3rdparty/jsoncpp.cmake`.

## Local modifications

`CMakeLists.txt` drops the upstream blocks that would leak into the host build:

- the ccache auto-detection that wrote `CMAKE_CXX_COMPILER_LAUNCHER` /
  `CMAKE_C_COMPILER_LAUNCHER` into the cache with `FORCE`;
- the `CMAKE_*_OUTPUT_DIRECTORY` cache entries, which would redirect the output
  paths of targets created after this subdirectory;
- the default `CMAKE_BUILD_TYPE` cache write, which would override the host's
  build type;
- `option(BUILD_SHARED_LIBS ... ON)`, replaced by a subdirectory-scoped default
  of `OFF` so the host's explicit value is kept and its cache is not touched.
