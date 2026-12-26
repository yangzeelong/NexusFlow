#include "py_module.hpp"
#include "py_payload.hpp"
#include "tensor_payload.hpp"

#include <nanobind/nanobind.h>
#include <nanobind/ndarray.h>
#include <nanobind/stl/map.h>
#include <nanobind/stl/shared_ptr.h>
#include <nanobind/stl/string.h>
#include <nanobind/stl/unique_ptr.h>
#include <nanobind/stl/vector.h>

#include <nexusflow/Config.hpp>
#include <nexusflow/ErrorCode.hpp>
#include <nexusflow/Logging.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Metrics.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>
#include <nexusflow/ModuleSchema.hpp>
#include <nexusflow/ModuleTypes.hpp>
#include <nexusflow/Pipeline.hpp>
#include <nexusflow/PipelineBuilder.hpp>
#include <nexusflow/PipelineContext.hpp>
#include <nexusflow/QueueFullPolicy.hpp>
#include <nexusflow/Stats.hpp>
#include <nexusflow/ThreadPoolMapping.hpp>
#include <nexusflow/Version.hpp>

#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace nb = nanobind;
using namespace nexusflow;
using namespace nexusflow::pybind;

namespace {

/**
 * @brief Python-facing wrapper around nexusflow::Pipeline.
 *
 * Releases the GIL in ~PyPipeline() before destroying the underlying C++
 * Pipeline so even GC-triggered teardown of a running pipeline cannot deadlock
 * worker threads waiting on the GIL.
 */
class PyPipeline {
public:
    explicit PyPipeline(std::unique_ptr<Pipeline> pipeline) : m_pipeline(std::move(pipeline)) {}

    PyPipeline(const PyPipeline&) = delete;
    PyPipeline& operator=(const PyPipeline&) = delete;
    PyPipeline(PyPipeline&&) noexcept = default;
    PyPipeline& operator=(PyPipeline&&) noexcept = default;

    ~PyPipeline() {
        if (m_pipeline) {
            if (Py_IsInitialized()) {
                nb::gil_scoped_release release;
                m_pipeline->Stop();
                m_pipeline->DeInit();
                m_pipeline.reset();
            } else {
                m_pipeline.reset();
            }
        }
    }

    ErrorCode Init() {
        RequireValid();
        nb::gil_scoped_release release;
        return m_pipeline->Init();
    }

    ErrorCode Start() {
        RequireValid();
        auto ctx = m_pipeline->GetContext();
        if (ctx && ctx->GetThreadPoolSize() > 0 && ContextHasPyModule(ctx.get())) {
            throw std::runtime_error(
                "ThreadPool mode (thread_pool_size > 0) is not supported when the pipeline contains Python Modules. "
                "Use dedicated-thread mode (thread_pool_size=0).");
        }
        nb::gil_scoped_release release;
        return m_pipeline->Start();
    }

    ErrorCode Stop() {
        RequireValid();
        nb::gil_scoped_release release;
        return m_pipeline->Stop();
    }

    ErrorCode DeInit() {
        RequireValid();
        nb::gil_scoped_release release;
        return m_pipeline->DeInit();
    }

    PushResult Push(const std::string& sourceName, const Message& msg) {
        RequireValid();
        nb::gil_scoped_release release;
        return m_pipeline->Push(sourceName, msg);
    }

    PushResult TryPush(const std::string& sourceName, const Message& msg) {
        RequireValid();
        nb::gil_scoped_release release;
        return m_pipeline->TryPush(sourceName, msg);
    }

    PipelineSnapshot GetSnapshot() const {
        RequireValid();
        return m_pipeline->GetSnapshot();
    }

    ThreadPoolSnapshot GetThreadPoolStats() const {
        RequireValid();
        return m_pipeline->GetThreadPoolStats();
    }

    void ResetWatermarks() {
        RequireValid();
        m_pipeline->ResetWatermarks();
    }

    int GetEdgeCapacity() const {
        RequireValid();
        return m_pipeline->GetEdgeCapacity();
    }

    std::shared_ptr<PipelineContext> GetContext() const {
        RequireValid();
        return m_pipeline->GetContext();
    }

private:
    void RequireValid() const {
        if (!m_pipeline) {
            throw std::runtime_error("Pipeline handle is null");
        }
    }

    std::unique_ptr<Pipeline> m_pipeline;
};

nb::dict EdgeSnapshotToDict(const EdgeSnapshot& e) {
    nb::dict d;
    d["from"] = e.from;
    d["to"] = e.to;
    d["capacity"] = e.capacity;
    d["size"] = e.size;
    d["maxSize"] = e.maxSize;
    d["pushedTotal"] = e.pushedTotal;
    d["poppedTotal"] = e.poppedTotal;
    d["droppedTotal"] = e.droppedTotal;
    d["discardedTotal"] = e.discardedTotal;
    return d;
}

nb::dict ModuleSnapshotToDict(const ModuleSnapshot& m) {
    nb::dict d;
    d["name"] = m.name;
    d["processTotal"] = m.processTotal;
    d["succeededTotal"] = m.SucceededTotal();
    d["failedTotal"] = m.failedTotal;
    d["droppedTotal"] = m.droppedTotal;
    d["joinExpiredTotal"] = m.joinExpiredTotal;
    d["exitLoopMs"] = m.exitLoopMs;
    return d;
}

nb::dict PipelineSnapshotToDict(const PipelineSnapshot& s) {
    nb::dict d;
    d["name"] = s.name;
    d["code"] = std::string(ToString(s.code));
    d["msg"] = s.msg;
    d["stopPipelineMs"] = s.stopPipelineMs;

    nb::list modules;
    for (const auto& m : s.modules) {
        modules.append(ModuleSnapshotToDict(m));
    }
    d["modules"] = modules;

    nb::list edges;
    for (const auto& e : s.edges) {
        edges.append(EdgeSnapshotToDict(e));
    }
    d["edges"] = edges;
    return d;
}

nb::dict ThreadPoolSnapshotToDict(const ThreadPoolSnapshot& s) {
    nb::dict d;
    d["roundsTotal"] = s.roundsTotal;
    d["turnsTotal"] = s.turnsTotal;
    d["blockedRoundsTotal"] = s.blockedRoundsTotal;
    d["idleRoundsTotal"] = s.idleRoundsTotal;
    return d;
}

nb::dict CounterSnapshotToDict(const CounterSnapshot& c) {
    nb::dict d;
    d["name"] = c.name;
    d["total"] = c.total;
    return d;
}

nb::dict SummaryToDict(const Summary& s) {
    nb::dict d;
    d["name"] = s.name;
    d["itemsTotal"] = s.itemsTotal;
    d["last"] = s.last;
    d["sum"] = s.sum;
    d["average"] = s.average;
    d["min"] = s.min;
    d["max"] = s.max;
    d["p95"] = s.p95;
    d["p99"] = s.p99;
    d["windowSamples"] = s.windowSamples;
    d["windowSpanMs"] = s.windowSpanMs;
    return d;
}

nb::dict MetricsToDict(const Metrics& metrics) {
    nb::dict out;
    nb::dict counters;
    for (const auto& c : metrics.GetAllCounters()) {
        counters[nb::str(c.name.c_str(), c.name.size())] = c.total;
    }
    nb::dict summaries;
    for (const auto& s : metrics.GetAllSummaries()) {
        summaries[nb::str(s.name.c_str(), s.name.size())] = SummaryToDict(s);
    }
    out["counters"] = counters;
    out["summaries"] = summaries;
    return out;
}

const char* LogLevelName(log::Level level) {
    switch (level) {
        case log::Level::TRACE: return "TRACE";
        case log::Level::DEBUG: return "DEBUG";
        case log::Level::INFO: return "INFO";
        case log::Level::WARN: return "WARN";
        case log::Level::ERR: return "ERROR";
        case log::Level::CRITICAL: return "CRITICAL";
        case log::Level::OFF: return "OFF";
    }
    return "INFO";
}

/// Maps the DLPack device_type values a Python array can plausibly carry to their
/// kD* names, so the from_array() error names the device instead of only printing
/// the enum number. Unknown values return nullptr and the caller prints the number.
const char* DLPackDeviceTypeName(int deviceType) {
    switch (deviceType) {
        case 1: return "kdlcpu";
        case 2: return "kdlcuda";
        case 3: return "kdlcuda_host";
        case 8: return "kdlmetal";
        case 10: return "kdlrocm";
        default: return nullptr;
    }
}

class PyCallbackLogSink : public log::LogSink {
public:
    explicit PyCallbackLogSink(nb::object callback) : m_callback(callback.release().ptr()) {}

    ~PyCallbackLogSink() override {
        if (m_callback != nullptr && Py_IsInitialized()) {
            nb::gil_scoped_acquire gil;
            Py_DECREF(m_callback);
        }
        m_callback = nullptr;
    }

    void Write(const log::LogRecord& record) override {
        if (m_callback == nullptr || !Py_IsInitialized()) {
            return;
        }
        nb::gil_scoped_acquire gil;
        try {
            nb::dict d;
            d["level"] = std::string(LogLevelName(record.level));
            d["timestamp"] = record.timestamp;
            d["threadId"] = record.threadId;
            d["file"] = std::string(record.file ? record.file : "");
            d["line"] = record.line;
            d["function"] = std::string(record.function ? record.function : "");
            d["message"] = record.message;
            nb::borrow<nb::object>(m_callback)(d);
        } catch (...) {
            // Never propagate Python callback errors back into C++ worker logging.
        }
    }

private:
    PyObject* m_callback = nullptr;
};

} // namespace

NB_MODULE(_nexusflow, m) {
    m.doc() = "NexusFlow C++14 pipeline framework Python bindings (nanobind)";
    m.attr("__version__") = NEXUSFLOW_RELEASE_VERSION;

    // --- Enums ---
    nb::enum_<ErrorCode>(m, "ErrorCode")
        .value("SUCCESS", ErrorCode::SUCCESS)
        .value("FAILURE", ErrorCode::FAILURE)
        .value("FAILED_PREVIOUS_RUN_ACTIVE", ErrorCode::FAILED_PREVIOUS_RUN_ACTIVE)
        .value("FAILED_ALREADY_STOP", ErrorCode::FAILED_ALREADY_STOP)
        .value("FAILED_TO_START_WORKER", ErrorCode::FAILED_TO_START_WORKER)
        .value("FAILED_TO_STOP_WORKER", ErrorCode::FAILED_TO_STOP_WORKER)
        .value("UNINITIALIZED_ERROR", ErrorCode::UNINITIALIZED_ERROR)
        .value("FAILED_TO_OPEN_FILE", ErrorCode::FAILED_TO_OPEN_FILE)
        .value("FAILED_STRICT_MODE_UNSUPPORTED", ErrorCode::FAILED_STRICT_MODE_UNSUPPORTED)
        .value("FAILED_PIPELINE_NOT_STOPPED", ErrorCode::FAILED_PIPELINE_NOT_STOPPED);

    nb::enum_<PushResult>(m, "PushResult")
        .value("OK", PushResult::kOk)
        .value("NOT_RUNNING", PushResult::kNotRunning)
        .value("UNKNOWN_MODULE", PushResult::kUnknownModule)
        .value("NOT_SOURCE", PushResult::kNotSource)
        .value("NOT_PASSIVE_SOURCE", PushResult::kNotPassiveSource)
        .value("QUEUE_FULL", PushResult::kQueueFull)
        .value("CLOSED", PushResult::kClosed);

    nb::enum_<SendResult>(m, "SendResult")
        .value("OK", SendResult::kOk)
        .value("UNKNOWN_PORT", SendResult::kUnknownPort)
        .value("QUEUE_FULL", SendResult::kQueueFull)
        .value("CLOSED", SendResult::kClosed);

    nb::enum_<QueueFullPolicy>(m, "QueueFullPolicy")
        .value("BLOCK", QueueFullPolicy::kBlock)
        .value("DROP_CURRENT", QueueFullPolicy::kDropCurrent)
        .value("DROP_OLDEST", QueueFullPolicy::kDropOldest);

    nb::enum_<ThreadPoolMapping>(m, "ThreadPoolMapping")
        .value("CONTIGUOUS", ThreadPoolMapping::kContiguous)
        .value("ROUND_ROBIN", ThreadPoolMapping::kRoundRobin);

    nb::enum_<DropReason>(m, "DropReason")
        .value("QUEUE_FULL", DropReason::kQueueFull)
        .value("QUEUE_CLOSED", DropReason::kQueueClosed)
        .value("JOIN_TIMEOUT", DropReason::kJoinTimeout)
        .value("EVICTED", DropReason::kEvicted);

    // --- ModuleError / DropInfo ---
    nb::class_<ModuleError>(m, "ModuleError")
        .def_ro("code", &ModuleError::code)
        .def_ro("message", &ModuleError::message);

    nb::class_<DropInfo>(m, "DropInfo")
        .def_ro("from_module", &DropInfo::from)
        .def_ro("to_module", &DropInfo::to)
        .def_ro("reason", &DropInfo::reason)
        .def_ro("count", &DropInfo::count)
        .def("reason_name", [](const DropInfo& info) { return std::string(info.ReasonName()); });

    // --- Message ---
    nb::class_<Message>(m, "Message")
        .def(nb::init<>())
        .def(
            "__init__",
            [](Message* self, nb::object payload, std::string source) {
                new (self) Message(PyPayload(payload), std::move(source));
            },
            nb::arg("payload"), nb::arg("source") = "")
        .def_static(
            "from_array",
            [](nb::object obj, std::string source) {
                auto arr = nb::cast<nb::ndarray<>>(obj);
                // The CPU-only gate lives here, in the binding layer: TensorPayload keeps
                // its deviceType/deviceId fields and TensorPayloadFromNdArray keeps
                // recording them, so the payload stays ready for non-CPU buffers while the
                // payload-level CPU checks remain a second line of defence for C++ callers.
                // Deleting this `if` is all it takes to let non-CPU arrays through.
                // Not covered by tests: building a non-CPU ndarray needs torch/cupy or a
                // hand-written DLPack capsule, and this repository depends on neither.
                if (arr.device_type() != nb::device::cpu::value) {
                    const int deviceType = arr.device_type();
                    std::string reason =
                        "Message.from_array() currently supports CPU arrays only (got DLPack device_type=";
                    reason += std::to_string(deviceType);
                    if (const char* deviceName = DLPackDeviceTypeName(deviceType)) {
                        reason += " (";
                        reason += deviceName;
                        reason += ")";
                    }
                    reason += "); move the array to host memory first (for example .cpu() on a device tensor)";
                    throw nb::value_error(reason.c_str());
                }
                return Message(TensorPayloadFromNdArray(arr, obj), std::move(source));
            },
            nb::arg("array"), nb::arg("source") = "")
        .def_prop_ro("has_data", &Message::HasData)
        .def_prop_ro("is_tensor", [](const Message& msg) { return msg.HasType<TensorPayload>(); })
        .def_prop_ro("tensor_data_ptr",
                     [](const Message& msg) -> std::uintptr_t {
                         const auto* t = msg.BorrowPtr<TensorPayload>();
                         return t ? t->DataPtrAddress() : 0;
                     })
        .def_prop_ro("message_id", [](const Message& msg) { return msg.GetMetaData().messageId; })
        .def_prop_ro("source", [](const Message& msg) { return msg.GetMetaData().sourceName.str(); })
        .def_prop_ro("timings_ms", [](const Message& msg) { return msg.GetMetaData().GetMessageTimings(); })
        .def("as_numpy",
             [](const Message& msg) {
                 const auto& t = msg.Borrow<TensorPayload>();
                 return TensorPayloadToNumpy(t);
             })
        .def_prop_ro("payload",
                     [](const Message& msg) -> nb::object {
                         if (!msg.HasData()) {
                             return nb::none();
                         }
                         if (const auto* pyPayload = msg.BorrowPtr<PyPayload>()) {
                             return pyPayload->BorrowObject();
                         }
                         if (const auto* t = msg.BorrowPtr<TensorPayload>()) {
                             return nb::cast(TensorPayloadToNumpy(*t));
                         }
                         if (const auto* i = msg.BorrowPtr<int>()) {
                             return nb::int_(*i);
                         }
                         if (const auto* d = msg.BorrowPtr<double>()) {
                             return nb::float_(*d);
                         }
                         if (const auto* s = msg.BorrowPtr<std::string>()) {
                             return nb::str(s->c_str(), s->size());
                         }
                         throw std::runtime_error("Message holds a non-Python C++ payload type");
                     })
        .def("clone", &Message::Clone)
        .def("to_string", &Message::ToString)
        .def("__repr__", &Message::ToString);

    // --- Snapshots ---
    nb::class_<EdgeSnapshot>(m, "EdgeSnapshot")
        .def_ro("from_module", &EdgeSnapshot::from)
        .def_ro("to_module", &EdgeSnapshot::to)
        .def_ro("capacity", &EdgeSnapshot::capacity)
        .def_ro("size", &EdgeSnapshot::size)
        .def_ro("max_size", &EdgeSnapshot::maxSize)
        .def_ro("pushed_total", &EdgeSnapshot::pushedTotal)
        .def_ro("popped_total", &EdgeSnapshot::poppedTotal)
        .def_ro("dropped_total", &EdgeSnapshot::droppedTotal)
        .def_ro("discarded_total", &EdgeSnapshot::discardedTotal)
        .def("name", &EdgeSnapshot::Name)
        .def("to_dict", &EdgeSnapshotToDict);

    nb::class_<ModuleSnapshot>(m, "ModuleSnapshot")
        .def_ro("name", &ModuleSnapshot::name)
        .def_ro("process_total", &ModuleSnapshot::processTotal)
        .def_prop_ro("succeeded_total", &ModuleSnapshot::SucceededTotal)
        .def_ro("failed_total", &ModuleSnapshot::failedTotal)
        .def_ro("dropped_total", &ModuleSnapshot::droppedTotal)
        .def_ro("join_expired_total", &ModuleSnapshot::joinExpiredTotal)
        .def_ro("exit_loop_ms", &ModuleSnapshot::exitLoopMs)
        .def("to_dict", &ModuleSnapshotToDict);

    nb::class_<ThreadPoolSnapshot>(m, "ThreadPoolSnapshot")
        .def_ro("rounds_total", &ThreadPoolSnapshot::roundsTotal)
        .def_ro("turns_total", &ThreadPoolSnapshot::turnsTotal)
        .def_ro("blocked_rounds_total", &ThreadPoolSnapshot::blockedRoundsTotal)
        .def_ro("idle_rounds_total", &ThreadPoolSnapshot::idleRoundsTotal)
        .def("to_dict", &ThreadPoolSnapshotToDict);

    nb::class_<PipelineSnapshot>(m, "PipelineSnapshot")
        .def_ro("name", &PipelineSnapshot::name)
        .def_ro("edges", &PipelineSnapshot::edges)
        .def_ro("modules", &PipelineSnapshot::modules)
        .def_ro("stop_pipeline_ms", &PipelineSnapshot::stopPipelineMs)
        .def_ro("code", &PipelineSnapshot::code)
        .def_ro("msg", &PipelineSnapshot::msg)
        .def("to_string", &PipelineSnapshot::ToString)
        .def("to_dict", &PipelineSnapshotToDict)
        .def("__repr__", &PipelineSnapshot::ToString);

    // --- Metrics ---
    nb::class_<CounterSnapshot>(m, "CounterSnapshot")
        .def_ro("name", &CounterSnapshot::name)
        .def_ro("total", &CounterSnapshot::total)
        .def("to_dict", &CounterSnapshotToDict);

    nb::class_<Summary>(m, "Summary")
        .def_ro("name", &Summary::name)
        .def_ro("items_total", &Summary::itemsTotal)
        .def_ro("last", &Summary::last)
        .def_ro("sum", &Summary::sum)
        .def_ro("average", &Summary::average)
        .def_ro("min", &Summary::min)
        .def_ro("max", &Summary::max)
        .def_ro("p95", &Summary::p95)
        .def_ro("p99", &Summary::p99)
        .def_ro("window_samples", &Summary::windowSamples)
        .def_ro("window_span_ms", &Summary::windowSpanMs)
        .def("to_dict", &SummaryToDict);

    nb::class_<Metrics>(m, "Metrics")
        .def("increment_counter", &Metrics::IncrementCounter, nb::arg("name"), nb::arg("delta") = 1)
        .def("add_sample",
             [](Metrics& self, const std::string& name, double value, std::uint64_t items) {
                 self.AddSample(name, value, items);
             },
             nb::arg("name"), nb::arg("value"), nb::arg("items") = 1)
        .def("get_all_counters", &Metrics::GetAllCounters)
        .def("get_all_summaries", &Metrics::GetAllSummaries)
        .def("reset", &Metrics::Reset)
        .def("to_dict", &MetricsToDict);

    // --- PipelineContext ---
    nb::class_<PipelineContext>(m, "PipelineContext")
        .def_prop_ro("name", &PipelineContext::GetName)
        .def_prop_ro("metrics", &PipelineContext::GetMetrics, nb::rv_policy::reference_internal)
        .def(
            "set_log_callback",
            [](PipelineContext& self, nb::object callback) -> PipelineContext& {
                if (callback.is_none()) {
                    self.SetSink(nullptr);
                } else {
                    if (!PyCallable_Check(callback.ptr())) {
                        throw nb::type_error("set_log_callback expects a callable or None");
                    }
                    self.SetSink(std::make_shared<PyCallbackLogSink>(std::move(callback)));
                }
                return self;
            },
            nb::arg("callback").none(), nb::rv_policy::reference_internal)
        .def("enable_message_metrics", &PipelineContext::EnableMessageMetrics, nb::arg("enabled") = true,
             nb::rv_policy::reference_internal)
        .def_prop_ro("message_metrics_enabled", &PipelineContext::MessageMetricsEnabled)
        .def("with_thread_pool_size", &PipelineContext::WithThreadPoolSize, nb::arg("thread_count"),
             nb::rv_policy::reference_internal)
        .def_prop_ro("thread_pool_size", &PipelineContext::GetThreadPoolSize)
        .def("with_thread_pool_mapping", &PipelineContext::WithThreadPoolMapping, nb::arg("mapping"),
             nb::rv_policy::reference_internal)
        .def_prop_ro("thread_pool_mapping", &PipelineContext::GetThreadPoolMapping)
        .def("with_queue_full_policy", &PipelineContext::WithQueueFullPolicy, nb::arg("policy"),
             nb::rv_policy::reference_internal)
        .def_prop_ro("queue_full_policy", &PipelineContext::GetQueueFullPolicy)
        .def("enable_strict_lifecycle", &PipelineContext::EnableStrictLifecycle, nb::arg("enabled") = true,
             nb::rv_policy::reference_internal)
        .def_prop_ro("strict_lifecycle_enabled", &PipelineContext::StrictLifecycleEnabled);

    // --- Module ---
    nb::class_<Module>(m, "_CppModule");
    nb::class_<CppTensorScaleModule, Module>(m, "CppTensorScaleModule")
        .def(nb::init<std::string, float>(), nb::arg("name"), nb::arg("factor") = 2.0f)
        .def_prop_ro("name", &CppTensorScaleModule::GetModuleName);
    nb::class_<PyModuleBase, Module, PyModuleTrampoline>(m, "Module")
        .def(nb::init<std::string>(), nb::arg("name"))
        .def_prop_ro("name", &PyModuleBase::GetModuleName)
        .def("broadcast", &PyModuleBase::PyBroadcast, nb::arg("msg"), nb::call_guard<nb::gil_scoped_release>())
        .def("send_to", &PyModuleBase::PySendTo, nb::arg("output_name"), nb::arg("msg"),
             nb::call_guard<nb::gil_scoped_release>())
        .def("report_blocked_wait_ended", &PyModuleBase::PyReportBlockedWaitEnded)
        .def("get_context", &PyModuleBase::GetContext);

    // --- Pipeline ---
    nb::class_<PyPipeline>(m, "Pipeline", nb::is_weak_referenceable())
        .def_static(
            "create_from_yaml",
            [](const std::string& configPath) {
                ErrorCode code = ErrorCode::SUCCESS;
                std::unique_ptr<Pipeline> p;
                {
                    nb::gil_scoped_release release;
                    p = Pipeline::CreateFromYaml(configPath, &code);
                }
                if (!p) {
                    throw std::runtime_error("Pipeline::CreateFromYaml failed (" + std::string(ToString(code)) +
                                             "): " + configPath);
                }
                return std::make_unique<PyPipeline>(std::move(p));
            },
            nb::arg("config_path"))
        .def_static(
            "create_from_string",
            [](const std::string& content, const std::string& sourceLabel) {
                ErrorCode code = ErrorCode::SUCCESS;
                std::unique_ptr<Pipeline> p;
                {
                    nb::gil_scoped_release release;
                    p = Pipeline::CreateFromYamlString(content, &code, sourceLabel);
                }
                if (!p) {
                    throw std::runtime_error("Pipeline::CreateFromYamlString failed (" + std::string(ToString(code)) +
                                             ")");
                }
                return std::make_unique<PyPipeline>(std::move(p));
            },
            nb::arg("content"), nb::arg("source_label") = "<memory>")
        .def_static(
            "validate_config_string",
            [](const std::string& content, const std::string& sourceLabel) -> nb::tuple {
                std::string errMsg;
                ErrorCode code = ErrorCode::SUCCESS;
                {
                    nb::gil_scoped_release release;
                    code = Pipeline::ValidateYamlString(content, &errMsg, sourceLabel);
                }
                if (code == ErrorCode::SUCCESS) {
                    return nb::make_tuple(true, nb::none());
                }
                return nb::make_tuple(false, nb::str(errMsg.c_str(), errMsg.size()));
            },
            nb::arg("content"), nb::arg("source_label") = "<memory>")
        .def("init", &PyPipeline::Init)
        .def("start", &PyPipeline::Start)
        .def("stop", &PyPipeline::Stop)
        .def("deinit", &PyPipeline::DeInit)
        .def("push", &PyPipeline::Push, nb::arg("source_name"), nb::arg("msg"))
        .def("try_push", &PyPipeline::TryPush, nb::arg("source_name"), nb::arg("msg"))
        .def("get_snapshot", &PyPipeline::GetSnapshot)
        .def("get_thread_pool_stats", &PyPipeline::GetThreadPoolStats)
        .def("reset_watermarks", &PyPipeline::ResetWatermarks)
        .def_prop_ro("edge_capacity", &PyPipeline::GetEdgeCapacity)
        .def_prop_ro("context", &PyPipeline::GetContext)
        .def("__enter__",
             [](PyPipeline& self) -> PyPipeline& {
                 const ErrorCode initCode = self.Init();
                 if (initCode != ErrorCode::SUCCESS) {
                     throw std::runtime_error("Pipeline.init() failed: " + std::string(ToString(initCode)));
                 }
                 const ErrorCode startCode = self.Start();
                 if (startCode != ErrorCode::SUCCESS) {
                     self.DeInit();
                     throw std::runtime_error("Pipeline.start() failed: " + std::string(ToString(startCode)));
                 }
                 return self;
             },
             nb::rv_policy::reference_internal)
        .def(
            "__exit__",
            [](PyPipeline& self, nb::object, nb::object, nb::object) {
                self.Stop();
                return false;
            },
            nb::arg("exc_type").none(), nb::arg("exc_val").none(), nb::arg("exc_tb").none());

    // --- PipelineBuilder ---
    nb::class_<PipelineBuilder>(m, "PipelineBuilder")
        .def(nb::init<>())
        .def(
            "add_module",
            [](PipelineBuilder& self, nb::object moduleObj) -> PipelineBuilder& {
                self.AddModule(WrapPyModuleObject(std::move(moduleObj)));
                return self;
            },
            nb::arg("module"), nb::rv_policy::reference_internal)
        .def(
            "connect",
            [](PipelineBuilder& self, const std::string& src, const std::string& dst) -> PipelineBuilder& {
                self.Connect(src, dst);
                return self;
            },
            nb::arg("src"), nb::arg("dst"), nb::rv_policy::reference_internal)
        .def(
            "connect",
            [](PipelineBuilder& self, const Module& src, const Module& dst) -> PipelineBuilder& {
                self.Connect(src.GetModuleName(), dst.GetModuleName());
                return self;
            },
            nb::arg("src"), nb::arg("dst"), nb::rv_policy::reference_internal)
        .def(
            "set_module_config",
            [](PipelineBuilder& self, const std::string& moduleName, nb::dict configDict) -> PipelineBuilder& {
                self.SetModuleConfig(moduleName, PyDictToConfig(configDict));
                return self;
            },
            nb::arg("module_name"), nb::arg("config"), nb::rv_policy::reference_internal)
        .def(
            "build",
            [](PipelineBuilder& self, int edgeQueueCapacity) {
                ErrorCode code = ErrorCode::SUCCESS;
                std::unique_ptr<Pipeline> p;
                {
                    nb::gil_scoped_release release;
                    p = self.Build(edgeQueueCapacity, &code);
                }
                if (!p) {
                    throw std::runtime_error("PipelineBuilder::Build failed (" + std::string(ToString(code)) + ")");
                }
                return std::make_unique<PyPipeline>(std::move(p));
            },
            nb::arg("edge_queue_capacity"));

    // --- ModuleFactory registration helpers ---
    m.def(
        "register_module_class",
        [](const std::string& className, nb::object pyClass) {
            PyObject* rawCls = pyClass.release().ptr();
            auto clsHolder = std::shared_ptr<PyObject>(rawCls, [](PyObject* ptr) {
                if (ptr != nullptr && Py_IsInitialized()) {
                    nb::gil_scoped_acquire gil;
                    Py_DECREF(ptr);
                }
            });
            ModuleFactory::GetInstance().RegisterCreator(
                className, [clsHolder](const std::string& instanceName) -> std::shared_ptr<Module> {
                    nb::gil_scoped_acquire gil;
                    try {
                        nb::object cls = nb::borrow<nb::object>(clsHolder.get());
                        nb::object inst = cls(instanceName);
                        return WrapPyModuleObject(std::move(inst));
                    } catch (const nb::python_error& err) {
                        const char* msg = err.what();
                        throw std::runtime_error(msg ? std::string(msg) : std::string("Failed to instantiate Python Module"));
                    }
                });
        },
        nb::arg("class_name"), nb::arg("module_class"));

    m.def(
        "unregister_module_class",
        [](const std::string& className) { return ModuleFactory::GetInstance().Unregister(className); },
        nb::arg("class_name"));

    m.def("list_registered_modules", []() { return ModuleFactory::GetInstance().ListRegisteredClasses(); });

    auto schemaToPyDict = [](const ModuleSchema& schema) -> nb::dict {
        nb::dict d;
        d["type"] = nb::str(schema.typeName.c_str(), schema.typeName.size());
        d["category"] = nb::str(schema.category.c_str(), schema.category.size());
        d["description"] = nb::str(schema.description.c_str(), schema.description.size());
        d["isPassiveSource"] = nb::bool_(schema.isPassiveSource);
        nb::list paramsList;
        for (const auto& p : schema.params) {
            nb::dict pd;
            pd["name"] = nb::str(p.name.c_str(), p.name.size());
            const char* typeStr = "string";
            switch (p.type) {
                case ParamType::kInt: typeStr = "int"; break;
                case ParamType::kFloat: typeStr = "float"; break;
                case ParamType::kBool: typeStr = "bool"; break;
                case ParamType::kString: typeStr = "string"; break;
            }
            pd["type"] = nb::str(typeStr);
            pd["default"] = nb::str(p.defaultValue.c_str(), p.defaultValue.size());
            pd["description"] = nb::str(p.description.c_str(), p.description.size());
            pd["required"] = nb::bool_(p.required);
            paramsList.append(std::move(pd));
        }
        d["params"] = std::move(paramsList);
        return d;
    };

    m.def("list_cpp_module_schemas", [schemaToPyDict]() {
        const auto schemas = ModuleSchemaRegistry::GetInstance().ListAll();
        nb::list out;
        for (const auto& s : schemas) {
            out.append(schemaToPyDict(s));
        }
        return out;
    });

    m.def(
        "get_cpp_module_schema",
        [schemaToPyDict](const std::string& typeName) -> nb::object {
            ModuleSchema s;
            if (!ModuleSchemaRegistry::GetInstance().Find(typeName, s)) {
                return nb::none();
            }
            return schemaToPyDict(s);
        },
        nb::arg("type_name"));

    m.def(
        "_register_cpp_module_schema_for_test",
        [](const std::string& typeName, const std::string& category, const std::string& description,
           bool isPassiveSource) {
            ModuleSchema s;
            s.typeName = typeName;
            s.category = category;
            s.description = description;
            s.isPassiveSource = isPassiveSource;
            ModuleSchemaRegistry::GetInstance().Register(std::move(s));
        },
        nb::arg("type_name"), nb::arg("category") = "cpp", nb::arg("description") = "",
        nb::arg("is_passive_source") = false);

    m.def(
        "_unregister_cpp_module_schema_for_test",
        [](const std::string& typeName) { return ModuleSchemaRegistry::GetInstance().Unregister(typeName); },
        nb::arg("type_name"));

    // Internal, for tests only: exposes the per-context PyModule registration count
    // so a test can tell an idempotent Init() from one that leaks a count.
    m.def(
        "_debug_py_context_refcount",
        [](const PipelineContext* context) { return PyContextRefCount(context); },
        nb::arg("context"), "internal, for tests only");
}
