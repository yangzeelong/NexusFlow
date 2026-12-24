if(NOT TARGET nexusflow)
  message(FATAL_ERROR "python is a NexusFlow extension; configure from the "
                      "repository root with -DNEXUSFLOW_EXTENSIONS=python")
endif()

find_package(Python 3.10 COMPONENTS Interpreter Development.Module REQUIRED)

execute_process(
  COMMAND "${Python_EXECUTABLE}" -m nanobind --cmake_dir
  OUTPUT_STRIP_TRAILING_WHITESPACE
  OUTPUT_VARIABLE nanobind_ROOT
  RESULT_VARIABLE _nb_cmake_result
)
if(NOT _nb_cmake_result EQUAL 0)
  message(FATAL_ERROR
    "Could not locate nanobind via '${Python_EXECUTABLE} -m nanobind --cmake_dir'. "
    "Install nanobind in the active Python environment (pip install nanobind).")
endif()

find_package(nanobind CONFIG REQUIRED)

nanobind_add_module(_nexusflow
  src/module_entry.cpp
  src/py_module.cpp
)

# Core stays C++14; only the nanobind extension target enables C++17.
target_compile_features(_nexusflow PRIVATE cxx_std_17)
target_link_libraries(_nexusflow PRIVATE nexusflow)
target_include_directories(_nexusflow PRIVATE "${CMAKE_CURRENT_SOURCE_DIR}/src")

if(WIN32)
  target_compile_definitions(_nexusflow PRIVATE NOMINMAX WIN32_LEAN_AND_MEAN)
  if(MSVC)
    target_compile_options(_nexusflow PRIVATE /utf-8)
  endif()
endif()

set(_py_stage_dir "${CMAKE_CURRENT_BINARY_DIR}/python/nexusflow")
set_target_properties(_nexusflow PROPERTIES
  LIBRARY_OUTPUT_DIRECTORY "${_py_stage_dir}"
  RUNTIME_OUTPUT_DIRECTORY "${_py_stage_dir}"
  LIBRARY_OUTPUT_DIRECTORY_RELEASE "${_py_stage_dir}"
  RUNTIME_OUTPUT_DIRECTORY_RELEASE "${_py_stage_dir}"
  LIBRARY_OUTPUT_DIRECTORY_RELWITHDEBINFO "${_py_stage_dir}"
  RUNTIME_OUTPUT_DIRECTORY_RELWITHDEBINFO "${_py_stage_dir}"
  LIBRARY_OUTPUT_DIRECTORY_DEBUG "${_py_stage_dir}"
  RUNTIME_OUTPUT_DIRECTORY_DEBUG "${_py_stage_dir}"
)

add_custom_command(TARGET _nexusflow POST_BUILD
  COMMAND ${CMAKE_COMMAND} -E make_directory "${_py_stage_dir}"
  COMMAND ${CMAKE_COMMAND} -E copy_directory
          "${CMAKE_CURRENT_SOURCE_DIR}/python/nexusflow"
          "${_py_stage_dir}"
  COMMENT "Staging nexusflow Python package into ${_py_stage_dir}"
)

# PEP 561 stub for the compiled module.
#
# The stub is generated into the build tree, never into the source tree
# (`python/nexusflow/`): `wheel.packages` already ships that directory, so a
# checked-in `_nexusflow.pyi` would reach the wheel twice (once from
# `wheel.packages`, once from the `nexusflow_python` install component) and trip
# the duplicate-entry check in ci.yml. Generating it here also keeps the stub in
# lockstep with the bindings instead of asking contributors to regenerate it.
#
# `-P` (include private members) is required: `Module` and
# `CppTensorScaleModule` derive from the private `_CppModule` base, and without
# private members the stub would name an undefined base class.
#
# This is a POST_BUILD step of `_nexusflow` rather than `nanobind_add_stub`:
# that helper creates its own ALL target whose custom command DEPENDS on
# `_nexusflow`, so making `_nexusflow` depend on it back would form a
# target-level cycle. A POST_BUILD step additionally guarantees the stub is
# refreshed whenever the module is relinked, which is what `cmake --install`
# (and the build commands in README.md) rely on.
add_custom_command(TARGET _nexusflow POST_BUILD
  COMMAND "${Python_EXECUTABLE}" -m nanobind.stubgen
          -m _nexusflow
          -o "${_py_stage_dir}/_nexusflow.pyi"
          -i "${_py_stage_dir}"
          -P
          -q
  COMMENT "Generating type stub ${_py_stage_dir}/_nexusflow.pyi"
  VERBATIM
)

install(TARGETS _nexusflow
  LIBRARY DESTINATION nexusflow COMPONENT nexusflow_python
  RUNTIME DESTINATION nexusflow COMPONENT nexusflow_python
)

# The stub ships with the compiled module (same component), so a wheel or an
# install of `nexusflow_python` is type-checkable on its own. `py.typed` comes
# from the source directory via `wheel.packages` / the directory rule below.
install(FILES "${_py_stage_dir}/_nexusflow.pyi"
  DESTINATION nexusflow
  COMPONENT nexusflow_python
)

# The binary module above is not enough to `import nexusflow`: the pure-Python
# package files (__init__.py, decorators.py, lifecycle.py) must land in the same
# `nexusflow` directory too.
#
# The component here is deliberately *not* `nexusflow_python`: pyproject.toml
# lists `install.components = ["nexusflow_python"]`, and wheels get the .py files
# from `wheel.packages = ["python/nexusflow"]`. Reusing `nexusflow_python` would
# put the same files at the same wheel paths twice, so the .py directory install
# gets its own component. A plain `cmake --install` (no --component) installs
# both components. Keep the names distinct unless the overlap is resolved.
#
# No FILES_MATCHING "*.py" filter: the whole directory is copied, so that this
# rule and `wheel.packages` install the same file set, including any non-.py data
# file (py.typed, ...) added later.
install(DIRECTORY "${CMAKE_CURRENT_SOURCE_DIR}/python/nexusflow/"
  DESTINATION nexusflow
  COMPONENT nexusflow_python_files
  PATTERN "__pycache__" EXCLUDE
  PATTERN ".pytest_cache" EXCLUDE
  PATTERN "*.pyc" EXCLUDE
)

# Native baseline for benchmarks/bench_python_sdk.py: same topology, edge
# capacity and push protocol, with semantically equivalent but differently
# represented payloads, so the two results differ by the binding layer plus the
# payload representation. Gated on WITH_BENCHMARK because it is a measurement
# tool, not part of the SDK.
if(WITH_BENCHMARK)
  add_executable(nexusflow_python_native_baseline benchmarks/bench_native_baseline.cpp)
  target_link_libraries(nexusflow_python_native_baseline PRIVATE nexusflow)
  if(MSVC)
    # The core headers carry non-ASCII comments; without this MSVC warns C4819.
    target_compile_options(nexusflow_python_native_baseline PRIVATE /utf-8)
  endif()
endif()
