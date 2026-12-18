# Every benchmark lives directly in benchmarks/ (see AGENTS.md). Two targets:
#
# 1) Google Benchmark cases. A file named Benchmark*.cpp holds cases only, and
#    they all link into one binary next to benchmark_main.cpp.
file(GLOB_RECURSE ALL_BENCHMARK_SOURCES CONFIGURE_DEPENDS "Benchmark*.cpp")
add_executable(nexusflow_benchmarks benchmark_main.cpp ${ALL_BENCHMARK_SOURCES})
nexusflow_enable_warnings(nexusflow_benchmarks)
target_link_libraries(nexusflow_benchmarks PRIVATE nexusflow benchmark::benchmark)

add_test(NAME nexusflow_benchmarks COMMAND nexusflow_benchmarks)

# 2) End-to-end throughput harness. It owns its main() and its own CLI, so it is
#    a separate program and it deliberately does not match the Benchmark*.cpp
#    glob above. Command-line parsing comes from bb-core (formerly Containers,
#    header-only).
add_executable(pipeline_benchmark pipeline_benchmark.cpp)
nexusflow_enable_warnings(pipeline_benchmark)
# --micro-idle-source drives one internal ModuleRuntime::RunStep() per iteration,
# so this target sees src/ the same way tests do.
target_include_directories(pipeline_benchmark PRIVATE ${PROJECT_SOURCE_DIR}/src)
target_link_libraries(pipeline_benchmark PRIVATE nexusflow BB::Core::cli)

# Raw baselines have no framework source, so pacing flags must be rejected
# instead of silently producing an unpaced row.
add_test(NAME pipeline_benchmark_rejects_raw_pacing
         COMMAND pipeline_benchmark --baseline raw --fps 30)
set_tests_properties(pipeline_benchmark_rejects_raw_pacing PROPERTIES WILL_FAIL TRUE)
add_test(NAME pipeline_benchmark_rejects_fps_and_burst
         COMMAND pipeline_benchmark --fps 30 --burst 4)
set_tests_properties(pipeline_benchmark_rejects_fps_and_burst PROPERTIES WILL_FAIL TRUE)
add_test(NAME pipeline_benchmark_rejects_out_of_range_slow_stage
         COMMAND pipeline_benchmark --topology linear --modules 6 --slow-stage 4 --slow-us 50)
set_tests_properties(pipeline_benchmark_rejects_out_of_range_slow_stage PROPERTIES WILL_FAIL TRUE)
add_test(NAME pipeline_benchmark_rejects_slow_us_without_stage
         COMMAND pipeline_benchmark --slow-us 50)
set_tests_properties(pipeline_benchmark_rejects_slow_us_without_stage PROPERTIES WILL_FAIL TRUE)
add_test(NAME pipeline_benchmark_rejects_burst_without_period
         COMMAND pipeline_benchmark --burst 4)
set_tests_properties(pipeline_benchmark_rejects_burst_without_period PROPERTIES WILL_FAIL TRUE)
add_test(NAME pipeline_benchmark_rejects_negative_delay
         COMMAND pipeline_benchmark --workload delay --delay-us -1)
set_tests_properties(pipeline_benchmark_rejects_negative_delay PROPERTIES WILL_FAIL TRUE)
add_test(NAME pipeline_benchmark_rejects_negative_compute_iters
         COMMAND pipeline_benchmark --workload compute --compute-iters -1)
set_tests_properties(pipeline_benchmark_rejects_negative_compute_iters PROPERTIES WILL_FAIL TRUE)
add_test(NAME pipeline_benchmark_rejects_negative_straggler
         COMMAND pipeline_benchmark --straggler-us -1)
set_tests_properties(pipeline_benchmark_rejects_negative_straggler PROPERTIES WILL_FAIL TRUE)

# The comparison harness has its own CLI (common.hpp). These tests only parse
# arguments, so they need neither the framework nor Taskflow/TBB/FastFlow.
add_executable(comparison_cli_parse_test comparison/cli_parse_test.cpp)
nexusflow_enable_warnings(comparison_cli_parse_test)
target_link_libraries(comparison_cli_parse_test PRIVATE BB::Core::cli)

add_test(NAME comparison_cli_parse_accepts_known_payload
         COMMAND comparison_cli_parse_test --payload yuv420-1080p)
add_test(NAME comparison_cli_parse_rejects_unknown_payload
         COMMAND comparison_cli_parse_test --payload definitely-not-a-payload)
set_tests_properties(comparison_cli_parse_rejects_unknown_payload PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_fps_and_burst
         COMMAND comparison_cli_parse_test --fps 30 --burst 4)
set_tests_properties(comparison_cli_parse_rejects_fps_and_burst PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_out_of_range_slow_stage
         COMMAND comparison_cli_parse_test --stages 4 --slow-stage 4 --slow-us 50)
set_tests_properties(comparison_cli_parse_rejects_out_of_range_slow_stage PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_slow_us_without_stage
         COMMAND comparison_cli_parse_test --slow-us 50)
set_tests_properties(comparison_cli_parse_rejects_slow_us_without_stage PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_burst_without_period
         COMMAND comparison_cli_parse_test --burst 4)
set_tests_properties(comparison_cli_parse_rejects_burst_without_period PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_nonpositive_stages
         COMMAND comparison_cli_parse_test --stages 0)
set_tests_properties(comparison_cli_parse_rejects_nonpositive_stages PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_negative_fps
         COMMAND comparison_cli_parse_test --fps -1)
set_tests_properties(comparison_cli_parse_rejects_negative_fps PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_negative_burst
         COMMAND comparison_cli_parse_test --burst -1)
set_tests_properties(comparison_cli_parse_rejects_negative_burst PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_negative_branches
         COMMAND comparison_cli_parse_test --branches -1)
set_tests_properties(comparison_cli_parse_rejects_negative_branches PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_slow_stage_beyond_branches
         COMMAND comparison_cli_parse_test --branches 4 --stages 6 --slow-stage 4 --slow-us 50)
set_tests_properties(comparison_cli_parse_rejects_slow_stage_beyond_branches PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_accepts_branch_slow_stage
         COMMAND comparison_cli_parse_test --branches 4 --slow-stage 3 --slow-us 50)
add_test(NAME comparison_cli_parse_rejects_negative_slow_us
         COMMAND comparison_cli_parse_test --slow-us -1)
set_tests_properties(comparison_cli_parse_rejects_negative_slow_us PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_zero_workers
         COMMAND comparison_cli_parse_test --workers 0)
set_tests_properties(comparison_cli_parse_rejects_zero_workers PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_negative_workers
         COMMAND comparison_cli_parse_test --workers -1)
set_tests_properties(comparison_cli_parse_rejects_negative_workers PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_negative_warmup
         COMMAND comparison_cli_parse_test --warmup-ms -1)
set_tests_properties(comparison_cli_parse_rejects_negative_warmup PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_nonpositive_seconds
         COMMAND comparison_cli_parse_test --seconds 0)
set_tests_properties(comparison_cli_parse_rejects_nonpositive_seconds PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_negative_seconds
         COMMAND comparison_cli_parse_test --seconds -1)
set_tests_properties(comparison_cli_parse_rejects_negative_seconds PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_negative_iters
         COMMAND comparison_cli_parse_test --iters -1)
set_tests_properties(comparison_cli_parse_rejects_negative_iters PROPERTIES WILL_FAIL TRUE)
add_test(NAME comparison_cli_parse_rejects_negative_slow_ms
         COMMAND comparison_cli_parse_test --slow-ms -1)
set_tests_properties(comparison_cli_parse_rejects_negative_slow_ms PROPERTIES WILL_FAIL TRUE)

# Raw C4 runtime regression: the selected branch worker must apply the delay.
# A trace counter keeps the assertion deterministic instead of timing the run.
find_package(Threads REQUIRED)
add_executable(comparison_raw_pipeline comparison/raw_pipeline.cpp)
nexusflow_enable_warnings(comparison_raw_pipeline)
target_link_libraries(comparison_raw_pipeline PRIVATE BB::Core::cli Threads::Threads)
# The slow-stage counters are test-only so normal benchmark builds keep the hot
# path free of extra atomics.
target_compile_definitions(comparison_raw_pipeline PRIVATE NEXUSFLOW_CMP_TRACE)

add_test(NAME comparison_raw_c4_applies_slow_stage
         COMMAND comparison_raw_pipeline --branches 2 --stages 2 --slow-stage 1 --slow-us 20
                 --seconds 0.3 --warmup-ms 0 --iters 50)
set_tests_properties(comparison_raw_c4_applies_slow_stage PROPERTIES
                     ENVIRONMENT "CMP_SLOW_DELAY_TRACE=1"
                     PASS_REGULAR_EXPRESSION "slow_delay_hits=[1-9][0-9]* slow_delay_mask=0x2")

# Shutdown regression: a stage slower than the old 2 s pop timeout with a small
# ring used to let a consumer exit before its producer unblocked.
add_test(NAME comparison_raw_c4_shuts_down_with_slow_stage
         COMMAND comparison_raw_pipeline --branches 2 --stages 2 --slow-stage 1 --slow-us 2100000
                 --seconds 0.1 --warmup-ms 0 --iters 1 --capacity 2)
set_tests_properties(comparison_raw_c4_shuts_down_with_slow_stage PROPERTIES TIMEOUT 60)
