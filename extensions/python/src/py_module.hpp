#ifndef NEXUSFLOW_PY_MODULE_HPP
#define NEXUSFLOW_PY_MODULE_HPP

#include <nanobind/nanobind.h>
#include <nanobind/trampoline.h>

#include <nexusflow/Config.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/PipelineContext.hpp>

#include <atomic>
#include <cstdint>
#include <memory>
#include <string>

namespace nexusflow {
namespace pybind {

namespace nb = nanobind;

/// Converts a NexusFlow Any to a Python object (caller must hold GIL).
nb::object AnyToPyObject(const Any& value);

/// Converts a Python object to a NexusFlow Any (caller must hold GIL).
Any PyObjectToAny(nb::handle obj);

/// Converts a NexusFlow Config to a Python dict (caller must hold GIL).
nb::dict ConfigToPyDict(const Config& config);

/// Converts a Python dict/mapping to a NexusFlow Config (caller must hold GIL).
Config PyDictToConfig(nb::handle obj);

/// Returns true if any PyModule has initialized under the given PipelineContext.
bool ContextHasPyModule(const PipelineContext* ctx);

/// Returns how many PyModules are currently registered under the given
/// PipelineContext (0 when none). Read-only; exposed to Python as
/// `_debug_py_context_refcount` so tests can observe the registration guard.
int PyContextRefCount(const PipelineContext* ctx);

/**
 * @brief Public-protected accessor shim so Python subclasses can call
 *        Module::Broadcast / SendTo / ReportBlockedWaitEnded.
 */
class PyModuleBase : public Module {
public:
    explicit PyModuleBase(std::string name) : Module(std::move(name)) {}
    ~PyModuleBase() override = default;

    void PyBroadcast(const Message& msg) { Broadcast(msg); }
    SendResult PySendTo(const std::string& outputName, const Message& msg) { return SendTo(outputName, msg); }
    void PyReportBlockedWaitEnded() { ReportBlockedWaitEnded(); }
};

/**
 * @brief nanobind trampoline bridging C++ Module virtuals into Python subclasses.
 *
 * All Python callbacks acquire the GIL and translate nb::python_error into a plain
 * std::runtime_error while holding the GIL so C++ worker threads never touch
 * Python C-API outside the GIL.
 */
class PyModuleTrampoline : public PyModuleBase {
public:
    NB_TRAMPOLINE(PyModuleBase, 8);
    ~PyModuleTrampoline() override;

    ErrorCode Configure(const Config& config) override;
    ErrorCode Init() override;
    ErrorCode DeInit() override;
    bool IsPassiveSource() const override;
    void Process(Message& inputMessage) override;
    void OnError(const ModuleError& error) override;
    void OnDropped(const DropInfo& info) override;
    bool HasDropEvents() const override;

private:
    const PipelineContext* m_registeredCtx = nullptr;
    mutable std::atomic<std::int8_t> m_hasDropEventsCache{-1};
};

/**
 * @brief Wraps a Python Module instance into a std::shared_ptr<Module> whose
 *        deleter keeps the Python object alive and releases it safely under the GIL.
 *        Caller must hold the GIL.
 */
std::shared_ptr<Module> WrapPyModuleObject(nb::object pyInst);

} // namespace pybind
} // namespace nexusflow

#endif // NEXUSFLOW_PY_MODULE_HPP
