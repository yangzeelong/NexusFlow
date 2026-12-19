#ifndef NEXUSFLOW_PY_TENSOR_PAYLOAD_HPP
#define NEXUSFLOW_PY_TENSOR_PAYLOAD_HPP

#include <nanobind/nanobind.h>
#include <nanobind/ndarray.h>

#include <nexusflow/Config.hpp>
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>

#include <cstddef>
#include <cstdint>
#include <memory>
#include <stdexcept>
#include <string>
#include <utility>
#include <vector>

namespace nexusflow {
namespace pybind {

namespace nb = nanobind;

/**
 * @brief Zero-copy tensor/buffer payload bridging C++ Modules and Python
 *        NumPy / PyTorch (via nanobind::ndarray & DLPack).
 *
 * The raw pointer and shape/stride metadata are stored in plain C++ fields so
 * C++ worker threads can read/write CPU/GPU buffers without acquiring the GIL.
 * Lifetime of the backing storage is held by `owner` (which may either own a
 * C++ allocation or hold a GIL-safe PyObject* reference).
 */
struct TensorPayload {
    void* data = nullptr;
    std::vector<std::size_t> shape;
    std::vector<std::int64_t> strides;
    nb::dlpack::dtype dtype{};
    std::int32_t deviceType = nb::device::cpu::value;
    std::int32_t deviceId = 0;
    std::shared_ptr<void> owner;

    std::size_t NumElements() const {
        if (shape.empty()) {
            return data ? 1 : 0;
        }
        std::size_t total = 1;
        for (std::size_t d : shape) {
            total *= d;
        }
        return total;
    }

    std::uintptr_t DataPtrAddress() const noexcept { return reinterpret_cast<std::uintptr_t>(data); }

    bool IsCContiguous() const {
        if (shape.empty()) {
            return true;
        }
        if (strides.size() != shape.size()) {
            return false;
        }
        std::int64_t expected = 1;
        for (std::size_t i = shape.size(); i > 0; --i) {
            const std::size_t dim = shape[i - 1];
            if (dim == 0) {
                return true;
            }
            if (dim > 1 && strides[i - 1] != expected) {
                return false;
            }
            expected *= static_cast<std::int64_t>(dim);
        }
        return true;
    }
};

/// Wraps a Python ndarray (NumPy / PyTorch / DLPack-compatible) without copying.
/// Caller must hold the GIL.
inline TensorPayload TensorPayloadFromNdArray(const nb::ndarray<>& arr, nb::handle sourceObj) {
    TensorPayload payload;
    payload.data = arr.data();
    const std::size_t ndim = arr.ndim();
    payload.shape.resize(ndim);
    payload.strides.resize(ndim);
    for (std::size_t i = 0; i < ndim; ++i) {
        payload.shape[i] = arr.shape(i);
        payload.strides[i] = arr.stride(i);
    }
    payload.dtype = arr.dtype();
    payload.deviceType = arr.device_type();
    payload.deviceId = arr.device_id();

    PyObject* rawObj = sourceObj.ptr();
    if (rawObj != nullptr) {
        Py_INCREF(rawObj);
        payload.owner = std::shared_ptr<void>(rawObj, [](void* p) {
            if (p != nullptr && Py_IsInitialized()) {
                nb::gil_scoped_acquire gil;
                Py_DECREF(static_cast<PyObject*>(p));
            }
        });
    }
    return payload;
}

/// Exposes a TensorPayload as a zero-copy NumPy ndarray view. Caller must hold the GIL.
inline nb::ndarray<nb::numpy> TensorPayloadToNumpy(const TensorPayload& payload) {
    if (payload.deviceType != nb::device::cpu::value) {
        throw std::runtime_error("TensorPayload::as_numpy() only supports CPU tensors");
    }
    auto* ownerCopy = new std::shared_ptr<void>(payload.owner);
    nb::capsule cap(ownerCopy, [](void* p) noexcept { delete static_cast<std::shared_ptr<void>*>(p); });
    return nb::ndarray<nb::numpy>(payload.data, payload.shape.size(), payload.shape.data(), cap,
                                  payload.strides.empty() ? nullptr : payload.strides.data(), payload.dtype,
                                  payload.deviceType, payload.deviceId);
}

/**
 * @brief Pure-C++ Module that scales a float32 CPU TensorPayload without touching the GIL.
 *
 * Demonstrates and tests C++ <-> Python zero-copy tensor interop inside one Pipeline.
 */
class CppTensorScaleModule : public Module {
public:
    explicit CppTensorScaleModule(std::string name, float factor = 2.0f)
        : Module(std::move(name)), m_factor(factor) {}

    ErrorCode Configure(const Config& config) override {
        m_factor = config.GetValueOrDefault<float>("factor", m_factor);
        return ErrorCode::SUCCESS;
    }

    void Process(Message& inputMessage) override {
        const auto& src = inputMessage.Borrow<TensorPayload>();
        if (src.deviceType != nb::device::cpu::value) {
            throw std::runtime_error("CppTensorScaleModule only supports CPU tensors");
        }
        if (src.dtype != nb::dtype<float>()) {
            throw std::runtime_error("CppTensorScaleModule expects float32 TensorPayload");
        }
        if (!src.IsCContiguous()) {
            throw std::runtime_error("CppTensorScaleModule requires a C-contiguous TensorPayload");
        }
        const std::size_t n = src.NumElements();
        if (n > 0 && src.data == nullptr) {
            throw std::runtime_error("CppTensorScaleModule received null data pointer for non-empty tensor");
        }
        auto outBuf = std::make_shared<std::vector<float>>(n);
        if (n > 0) {
            const auto* inPtr = static_cast<const float*>(src.data);
            float* outPtr = outBuf->data();
            for (std::size_t i = 0; i < n; ++i) {
                outPtr[i] = inPtr[i] * m_factor;
            }
        }

        TensorPayload out;
        out.data = n > 0 ? outBuf->data() : nullptr;
        out.shape = src.shape;
        // Build C-contiguous element strides.
        out.strides.resize(out.shape.size());
        std::int64_t stride = 1;
        for (std::size_t i = out.shape.size(); i > 0; --i) {
            out.strides[i - 1] = stride;
            stride *= static_cast<std::int64_t>(out.shape[i - 1]);
        }
        out.dtype = nb::dtype<float>();
        out.deviceType = nb::device::cpu::value;
        out.deviceId = 0;
        out.owner = std::move(outBuf);

        Broadcast(Message(std::move(out), GetModuleName()));
    }

private:
    float m_factor = 2.0f;
};

} // namespace pybind
} // namespace nexusflow

#endif // NEXUSFLOW_PY_TENSOR_PAYLOAD_HPP
