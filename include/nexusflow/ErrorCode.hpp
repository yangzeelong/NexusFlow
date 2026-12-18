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

/// Human-readable name for logs and diagnostics. Never returns nullptr; an
/// out-of-range value maps to "UNKNOWN_ERROR_CODE" so logging stays safe.
inline const char* ToString(ErrorCode code) {
    switch (code) {
        case SUCCESS:
            return "SUCCESS";
        case FAILURE:
            return "FAILURE";
        case FAILED_ALREADY_START:
            return "FAILED_ALREADY_START";
        case FAILED_ALREADY_STOP:
            return "FAILED_ALREADY_STOP";
        case FAILED_TO_START_WORKER:
            return "FAILED_TO_START_WORKER";
        case FAILED_TO_STOP_WORKER:
            return "FAILED_TO_STOP_WORKER";
        case UNINITIALIZED_ERROR:
            return "UNINITIALIZED_ERROR";
        case FAILED_TO_OPEN_FILE:
            return "FAILED_TO_OPEN_FILE";
        case FAILED_STRICT_MODE_UNSUPPORTED:
            return "FAILED_STRICT_MODE_UNSUPPORTED";
        case FAILED_PIPELINE_NOT_STOPPED:
            return "FAILED_PIPELINE_NOT_STOPPED";
    }
    return "UNKNOWN_ERROR_CODE";
}

} // namespace nexusflow

#endif