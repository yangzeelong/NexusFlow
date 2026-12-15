#ifndef NEXUSFLOW_ERRORCODE_HPP
#define NEXUSFLOW_ERRORCODE_HPP

namespace nexusflow {

enum ErrorCode {
    SUCCESS = 0,
    FAILURE = SUCCESS + 1,
    FAILED_ALREADY_START,
    FAILED_ALREADY_STOP,
    FAILED_TO_START_WORKER,
    FAILED_TO_STOP_WORKER,
    UNINITIALIZED_ERROR,
    FAILED_TO_OPEN_FILE,
    /// Start() was asked for the strict lifecycle on a topology or queue policy
    /// the strict contract does not cover yet (see PipelineContext).
    FAILED_STRICT_MODE_UNSUPPORTED,
    /// DeInit() was called while the pipeline was still running or a previous
    /// Stop() did not complete successfully. Call Stop() first.
    FAILED_PIPELINE_NOT_STOPPED,
};

} // namespace nexusflow

#endif