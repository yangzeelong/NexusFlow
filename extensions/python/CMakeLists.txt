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

install(TARGETS _nexusflow
  LIBRARY DESTINATION nexusflow COMPONENT nexusflow_python
  RUNTIME DESTINATION nexusflow COMPONENT nexusflow_python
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
