#ifndef NEXUSFLOW_PY_PAYLOAD_HPP
#define NEXUSFLOW_PY_PAYLOAD_HPP

#include <nanobind/nanobind.h>

#include <nexusflow/Message.hpp>

#include <utility>

namespace nexusflow {
namespace pybind {

namespace nb = nanobind;

/**
 * @brief GIL-safe holder for an arbitrary Python object inside nexusflow::Message.
 *
 * Copying a Message only copies the internal shared_ptr control block (zero-copy).
 * Destruction may happen on any C++ worker thread or during Pipeline::Stop() queue
 * clearing without the GIL held, so ~PyPayload() acquires the GIL when Python is
 * still initialized before decrementing the refcount.
 */
class PyPayload {
public:
    PyPayload() noexcept : m_ptr(nullptr) {}

    explicit PyPayload(nb::handle h) : m_ptr(h.ptr()) {
        if (m_ptr != nullptr) {
            Py_INCREF(m_ptr);
        }
    }

    PyPayload(const PyPayload& other) : m_ptr(other.m_ptr) {
        if (m_ptr != nullptr && Py_IsInitialized()) {
            nb::gil_scoped_acquire gil;
            Py_INCREF(m_ptr);
        }
    }

    PyPayload(PyPayload&& other) noexcept : m_ptr(other.m_ptr) { other.m_ptr = nullptr; }

    PyPayload& operator=(const PyPayload& other) {
        if (this == &other) {
            return *this;
        }
        Reset();
        m_ptr = other.m_ptr;
        if (m_ptr != nullptr && Py_IsInitialized()) {
            nb::gil_scoped_acquire gil;
            Py_INCREF(m_ptr);
        }
        return *this;
    }

    PyPayload& operator=(PyPayload&& other) noexcept {
        if (this == &other) {
            return *this;
        }
        Reset();
        m_ptr = other.m_ptr;
        other.m_ptr = nullptr;
        return *this;
    }

    ~PyPayload() { Reset(); }

    /// Caller must hold the GIL.
    nb::object BorrowObject() const {
        if (m_ptr == nullptr) {
            return nb::none();
        }
        return nb::borrow<nb::object>(m_ptr);
    }

    bool Empty() const noexcept { return m_ptr == nullptr; }

private:
    void Reset() noexcept {
        if (m_ptr != nullptr && Py_IsInitialized()) {
            nb::gil_scoped_acquire gil;
            Py_DECREF(m_ptr);
        }
        m_ptr = nullptr;
    }

    PyObject* m_ptr = nullptr;
};

} // namespace pybind
} // namespace nexusflow

#endif // NEXUSFLOW_PY_PAYLOAD_HPP
