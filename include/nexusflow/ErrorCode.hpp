#ifndef NEXUSFLOW_ERRORCODE_HPP
#define NEXUSFLOW_ERRORCODE_HPP

namespace nexusflow {

/// Outcome of a framework call.
///
/// A scoped enum: it no longer converts to an integer implicitly, so diagnostics
/// that print a numeric code spell `static_cast<int>(code)` and every comparison
/// against an ErrorCode is explicit.
enum class ErrorCode {
    SUCCESS = 0,
    FAILURE = 1,
    /// Start() found a worker of an earlier run that has not exited yet: its
    /// thread is still joinable, its pool slot still held, or its loop still
    /// running. A pipeline that is merely already running is a no-op SUCCESS, so
    /// this never means "this pipeline was already started" -- it means the
    /// previous run is still alive, and Stop() has not completed.
    FAILED_PREVIOUS_RUN_ACTIVE = 2,
    /// Reserved legacy code kept for stable numeric values and ToString().
    /// Pipeline::Stop() is now an idempotent no-op returning SUCCESS when
    /// already stopped, so no framework call currently returns this code.
    FAILED_ALREADY_STOP = 3,
    FAILED_TO_START_WORKER = 4,
    FAILED_TO_STOP_WORKER = 5,
    UNINITIALIZED_ERROR = 6,
    FAILED_TO_OPEN_FILE = 7,
    /// Start() was asked for the strict lifecycle on a topology or queue policy
    /// the strict contract does not cover yet (see PipelineContext).
    FAILED_STRICT_MODE_UNSUPPORTED = 8,
    /// DeInit() was called while the pipeline was still running or a previous
    /// Stop() did not complete successfully. Call Stop() first.
    FAILED_PIPELINE_NOT_STOPPED = 9
};

/// Human-readable name for logs and diagnostics. Never returns nullptr; an
/// out-of-range value maps to "UNKNOWN_ERROR_CODE" so logging stays safe.
inline const char* ToString(ErrorCode code) {
    switch (code) {
        case ErrorCode::SUCCESS:
            return "SUCCESS";
        case ErrorCode::FAILURE:
            return "FAILURE";
        case ErrorCode::FAILED_PREVIOUS_RUN_ACTIVE:
            return "FAILED_PREVIOUS_RUN_ACTIVE";
        case ErrorCode::FAILED_ALREADY_STOP:
            return "FAILED_ALREADY_STOP";
        case ErrorCode::FAILED_TO_START_WORKER:
            return "FAILED_TO_START_WORKER";
        case ErrorCode::FAILED_TO_STOP_WORKER:
            return "FAILED_TO_STOP_WORKER";
        case ErrorCode::UNINITIALIZED_ERROR:
            return "UNINITIALIZED_ERROR";
        case ErrorCode::FAILED_TO_OPEN_FILE:
            return "FAILED_TO_OPEN_FILE";
        case ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED:
            return "FAILED_STRICT_MODE_UNSUPPORTED";
        case ErrorCode::FAILED_PIPELINE_NOT_STOPPED:
            return "FAILED_PIPELINE_NOT_STOPPED";
    }
    return "UNKNOWN_ERROR_CODE";
}

} // namespace nexusflow

#endif
