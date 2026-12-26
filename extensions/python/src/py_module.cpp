#include "py_module.hpp"

#include <nanobind/stl/string.h>

#include <nexusflow/Logging.hpp>

#include <cstdint>
#include <map>
#include <mutex>
#include <stdexcept>
#include <string>
#include <unordered_map>
#include <vector>

namespace nexusflow {
namespace pybind {

namespace {

std::mutex g_pyContextMutex;
std::unordered_map<const PipelineContext*, int> g_pyContextRefCounts;

void TrackPyModuleContext(const PipelineContext* ctx) {
    if (!ctx) return;
    std::lock_guard<std::mutex> lock(g_pyContextMutex);
    g_pyContextRefCounts[ctx] += 1;
}

void UntrackPyModuleContext(const PipelineContext* ctx) {
    if (!ctx) return;
    std::lock_guard<std::mutex> lock(g_pyContextMutex);
    auto it = g_pyContextRefCounts.find(ctx);
    if (it != g_pyContextRefCounts.end()) {
        if (--(it->second) <= 0) {
            g_pyContextRefCounts.erase(it);
        }
    }
}

std::string FormatPythonErrorLocked(const nb::python_error& err) {
    const char* msg = err.what();
    return msg ? std::string(msg) : std::string("Python exception");
}

} // namespace

bool ContextHasPyModule(const PipelineContext* ctx) {
    if (!ctx) return false;
    std::lock_guard<std::mutex> lock(g_pyContextMutex);
    auto it = g_pyContextRefCounts.find(ctx);
    return it != g_pyContextRefCounts.end() && it->second > 0;
}

int PyContextRefCount(const PipelineContext* ctx) {
    if (!ctx) return 0;
    std::lock_guard<std::mutex> lock(g_pyContextMutex);
    auto it = g_pyContextRefCounts.find(ctx);
    return it == g_pyContextRefCounts.end() ? 0 : it->second;
}

nb::object AnyToPyObject(const Any& value) {
    if (!value.hasValue()) {
        return nb::none();
    }
    if (const auto* b = value.get<bool>()) {
        return nb::bool_(*b);
    }
    if (const auto* i = value.get<int>()) {
        return nb::int_(*i);
    }
    if (const auto* i64 = value.get<std::int64_t>()) {
        return nb::int_(*i64);
    }
    if (const auto* f = value.get<float>()) {
        return nb::float_(static_cast<double>(*f));
    }
    if (const auto* d = value.get<double>()) {
        return nb::float_(*d);
    }
    if (const auto* s = value.get<std::string>()) {
        return nb::str(s->c_str(), s->size());
    }
    if (const auto* vec = value.get<std::vector<Any>>()) {
        nb::list lst;
        for (const auto& item : *vec) {
            lst.append(AnyToPyObject(item));
        }
        return lst;
    }
    if (const auto* mp = value.get<std::map<std::string, Any>>()) {
        nb::dict dct;
        for (const auto& kv : *mp) {
            dct[nb::str(kv.first.c_str(), kv.first.size())] = AnyToPyObject(kv.second);
        }
        return dct;
    }
    return nb::none();
}

Any PyObjectToAny(nb::handle obj) {
    if (obj.is_none()) {
        return Any();
    }
    // Check bool before int because Python bool subclasses int.
    if (nb::isinstance<nb::bool_>(obj)) {
        return Any(nb::cast<bool>(obj));
    }
    if (nb::isinstance<nb::int_>(obj)) {
        const std::int64_t v = nb::cast<std::int64_t>(obj);
        if (v >= INT32_MIN && v <= INT32_MAX) {
            return Any(static_cast<int>(v));
        }
        return Any(v);
    }
    if (nb::isinstance<nb::float_>(obj)) {
        // Match GraphUtils::convertYamlNodeToAny convention (float).
        return Any(static_cast<float>(nb::cast<double>(obj)));
    }
    if (nb::isinstance<nb::str>(obj)) {
        return Any(nb::cast<std::string>(obj));
    }
    if (nb::isinstance<nb::list>(obj) || nb::isinstance<nb::tuple>(obj)) {
        std::vector<Any> vec;
        for (nb::handle item : obj) {
            vec.push_back(PyObjectToAny(item));
        }
        return Any(std::move(vec));
    }
    if (nb::isinstance<nb::dict>(obj)) {
        std::map<std::string, Any> mp;
        for (auto item : nb::cast<nb::dict>(obj)) {
            mp[nb::cast<std::string>(item.first)] = PyObjectToAny(item.second);
        }
        return Any(std::move(mp));
    }
    throw std::invalid_argument("Unsupported Python value type in NexusFlow Config");
}

nb::dict ConfigToPyDict(const Config& config) {
    nb::dict out;
    for (const auto& kv : config.GetConfigMap()) {
        out[nb::str(kv.first.c_str(), kv.first.size())] = AnyToPyObject(kv.second);
    }
    return out;
}

Config PyDictToConfig(nb::handle obj) {
    Config cfg;
    if (obj.is_none()) {
        return cfg;
    }
    nb::dict d = nb::cast<nb::dict>(obj);
    for (auto item : d) {
        cfg.Add(nb::cast<std::string>(item.first), PyObjectToAny(item.second));
    }
    return cfg;
}

PyModuleTrampoline::~PyModuleTrampoline() {
    if (m_registeredCtx) {
        UntrackPyModuleContext(m_registeredCtx);
        m_registeredCtx = nullptr;
    }
}

ErrorCode PyModuleTrampoline::Configure(const Config& config) {
    if (!Py_IsInitialized()) {
        return ErrorCode::SUCCESS;
    }
    nb::gil_scoped_acquire gil;
    try {
        nb::object self = nb::find(static_cast<PyModuleBase*>(this));
        if (!self.is_valid()) {
            // Defensive branch: it only holds when the C++ side constructed this
            // trampoline without a live Python instance behind it. A module created
            // through ModuleFactory (YAML/JSON graph or a registered creator) always
            // owns its Python object, so that path does not reach here.
            LOG_WARN("PyModule '{}' has no live Python instance; configure() is skipped and the module "
                     "will not run any Python callbacks; every Process() call on it will fail",
                     GetModuleName());
            return ErrorCode::SUCCESS;
        }
        if (nb::hasattr(self, "configure")) {
            nb::dict cfgDict = ConfigToPyDict(config);
            nb::object ret = self.attr("configure")(cfgDict);
            if (!ret.is_none() && nb::isinstance<ErrorCode>(ret)) {
                return nb::cast<ErrorCode>(ret);
            }
        }
        return ErrorCode::SUCCESS;
    } catch (const nb::python_error& err) {
        throw std::runtime_error(FormatPythonErrorLocked(err));
    }
}

ErrorCode PyModuleTrampoline::Init() {
    if (!Py_IsInitialized()) {
        return ErrorCode::FAILURE;
    }
    nb::gil_scoped_acquire gil;
    try {
        nb::object self = nb::find(static_cast<PyModuleBase*>(this));
        if (!self.is_valid()) {
            // Defensive branch: it only holds when the C++ side constructed this
            // trampoline without a live Python instance behind it. A module created
            // through ModuleFactory (YAML/JSON graph or a registered creator) always
            // owns its Python object, so that path does not reach here.
            // No context registration happens below, so there is nothing to undo.
            LOG_WARN("PyModule '{}' has no live Python instance; init() is skipped and the module "
                     "will not run any Python callbacks; every Process() call on it will fail",
                     GetModuleName());
            return ErrorCode::SUCCESS;
        }
        // Register the context only once a live Python instance is known to exist, so no
        // ref count is taken for a trampoline that has none: a stray increment keeps
        // ContextHasPyModule() true for the rest of the pipeline's life, which makes
        // PyPipeline::Start() reject the run with the ThreadPool-mode error even though
        // no Python callback can ever execute. Registration still happens before the
        // Python init() call, so the failure paths below stay symmetric.
        auto ctx = GetContext();
        if (ctx && m_registeredCtx != ctx.get()) {
            // Idempotent registration: Pipeline::Init() has no try/catch, so a module whose
            // init() throws lets the exception escape with the modules initialized before it
            // still registered and never DeInit'ed. A retried Init() reaches this trampoline
            // again, and a second TrackPyModuleContext() would leave a count that no DeInit()
            // ever balances (the entry then outlives the pipeline).
            // A module may also be attached to a new pipeline after the previous one was
            // destroyed (ModuleRuntime supports re-attachment), so a pointer left over from
            // the old context must release its count before the new one is registered.
            if (m_registeredCtx) {
                UntrackPyModuleContext(m_registeredCtx);
                // Clear before tracking the new context: if the map insertion below throws
                // bad_alloc, a stale m_registeredCtx would still point at the context that
                // was just untracked, and the later DeInit()/destructor would decrement a
                // count this trampoline no longer owns.
                m_registeredCtx = nullptr;
            }
            // Track before publishing the pointer: if the map insertion throws, a stale
            // m_registeredCtx would later make an untrack remove someone else's count.
            TrackPyModuleContext(ctx.get());
            m_registeredCtx = ctx.get();
        }
        ErrorCode result = ErrorCode::SUCCESS;
        if (nb::hasattr(self, "init")) {
            nb::object ret = self.attr("init")();
            if (!ret.is_none() && nb::isinstance<ErrorCode>(ret)) {
                result = nb::cast<ErrorCode>(ret);
            }
        }
        if (result != ErrorCode::SUCCESS && m_registeredCtx) {
            UntrackPyModuleContext(m_registeredCtx);
            m_registeredCtx = nullptr;
        }
        return result;
    } catch (const nb::python_error& err) {
        if (m_registeredCtx) {
            UntrackPyModuleContext(m_registeredCtx);
            m_registeredCtx = nullptr;
        }
        throw std::runtime_error(FormatPythonErrorLocked(err));
    }
}

ErrorCode PyModuleTrampoline::DeInit() {
    ErrorCode result = ErrorCode::SUCCESS;
    if (Py_IsInitialized()) {
        nb::gil_scoped_acquire gil;
        try {
            nb::object self = nb::find(static_cast<PyModuleBase*>(this));
            if (self.is_valid() && nb::hasattr(self, "deinit")) {
                nb::object ret = self.attr("deinit")();
                if (!ret.is_none() && nb::isinstance<ErrorCode>(ret)) {
                    result = nb::cast<ErrorCode>(ret);
                }
            }
        } catch (const nb::python_error& err) {
            if (m_registeredCtx) {
                UntrackPyModuleContext(m_registeredCtx);
                m_registeredCtx = nullptr;
            }
            throw std::runtime_error(FormatPythonErrorLocked(err));
        }
    }
    if (m_registeredCtx) {
        UntrackPyModuleContext(m_registeredCtx);
        m_registeredCtx = nullptr;
    }
    return result;
}

bool PyModuleTrampoline::IsPassiveSource() const {
    if (!Py_IsInitialized()) {
        return false;
    }
    nb::gil_scoped_acquire gil;
    try {
        nb::object self = nb::find(const_cast<PyModuleBase*>(static_cast<const PyModuleBase*>(this)));
        if (self.is_valid() && nb::hasattr(self, "is_passive_source")) {
            return nb::cast<bool>(self.attr("is_passive_source")());
        }
        return false;
    } catch (const nb::python_error& err) {
        throw std::runtime_error(FormatPythonErrorLocked(err));
    }
}

void PyModuleTrampoline::Process(Message& inputMessage) {
    if (!Py_IsInitialized()) {
        return;
    }
    nb::gil_scoped_acquire gil;
    try {
        nb::object self = nb::find(static_cast<PyModuleBase*>(this));
        if (!self.is_valid()) {
            throw std::runtime_error("Python Module instance is no longer valid");
        }
        // Pass Message by value (copies only the internal shared_ptr control block,
        // still zero-copy for the payload) so Python modules may safely retain `msg`.
        self.attr("process")(nb::cast(inputMessage));
    } catch (const nb::python_error& err) {
        throw std::runtime_error(FormatPythonErrorLocked(err));
    }
}

void PyModuleTrampoline::OnError(const ModuleError& error) {
    if (!Py_IsInitialized()) {
        return;
    }
    nb::gil_scoped_acquire gil;
    try {
        nb::object self = nb::find(static_cast<PyModuleBase*>(this));
        if (self.is_valid() && nb::hasattr(self, "on_error")) {
            self.attr("on_error")(error);
        }
    } catch (const nb::python_error& err) {
        throw std::runtime_error(FormatPythonErrorLocked(err));
    }
}

void PyModuleTrampoline::OnDropped(const DropInfo& info) {
    if (!Py_IsInitialized()) {
        return;
    }
    nb::gil_scoped_acquire gil;
    try {
        nb::object self = nb::find(static_cast<PyModuleBase*>(this));
        if (self.is_valid() && nb::hasattr(self, "on_dropped")) {
            self.attr("on_dropped")(info);
        }
    } catch (const nb::python_error& err) {
        throw std::runtime_error(FormatPythonErrorLocked(err));
    }
}

bool PyModuleTrampoline::HasDropEvents() const {
    const std::int8_t cached = m_hasDropEventsCache.load(std::memory_order_acquire);
    if (cached >= 0) {
        return cached != 0;
    }
    if (!Py_IsInitialized()) {
        return false;
    }
    nb::gil_scoped_acquire gil;
    try {
        nb::object self = nb::find(const_cast<PyModuleBase*>(static_cast<const PyModuleBase*>(this)));
        if (!self.is_valid()) {
            return false;
        }
        bool result = false;
        if (nb::hasattr(self, "has_drop_events")) {
            result = nb::cast<bool>(self.attr("has_drop_events")());
        }
        m_hasDropEventsCache.store(result ? 1 : 0, std::memory_order_release);
        return result;
    } catch (const nb::python_error& err) {
        throw std::runtime_error(FormatPythonErrorLocked(err));
    }
}

std::shared_ptr<Module> WrapPyModuleObject(nb::object pyInst) {
    Module* rawMod = nb::cast<Module*>(pyInst);
    PyObject* rawPy = pyInst.release().ptr();
    return std::shared_ptr<Module>(rawMod, [rawPy](Module*) {
        if (rawPy != nullptr && Py_IsInitialized()) {
            nb::gil_scoped_acquire gil;
            Py_DECREF(rawPy);
        }
    });
}

} // namespace pybind
} // namespace nexusflow
