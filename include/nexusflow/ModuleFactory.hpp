#ifndef NEXUSFLOW_MODULE_FACTORY_HPP
#define NEXUSFLOW_MODULE_FACTORY_HPP

#include <nexusflow/Module.hpp>

#include <functional>
#include <memory>
#include <mutex>
#include <string>
#include <type_traits>
#include <unordered_map>
#include <vector>

namespace nexusflow {

/**
 * @class ModuleFactory
 * @brief A singleton factory for creating Module instances from class names.
 *
 * This factory allows users to register their custom Module-derived classes
 * with a string identifier. The framework can then dynamically create instances
 * of these modules at runtime based on their class name.
 *
 * This version of the factory assumes all registerable modules have a public
 * constructor with the signature: `MyModule(std::string name)`.
 */
class ModuleFactory {
public:
    /// Creator function type: takes a module instance name and returns a Module.
    using CreatorFunc = std::function<std::shared_ptr<Module>(const std::string&)>;

    /**
     * @brief Gets the singleton instance of the factory.
     * @return A reference to the single ModuleFactory instance.
     */
    static ModuleFactory& GetInstance();

    // Delete copy/move constructors and assignment operators for the singleton pattern.
    ModuleFactory(const ModuleFactory&) = delete;
    void operator=(const ModuleFactory&) = delete;

    /**
     * @brief Registers a Module-derived class with the factory.
     *
     * This method is a template and its definition must reside in the header file.
     * It registers a creator function for any class `T` that has a public
     * constructor `T(std::string)`.
     *
     * @tparam T The Module-derived class type to register.
     * @param className The string name to associate with the class.
     *
     * @example
     *   // In your application's setup code:
     *   nexusflow::ModuleFactory::GetInstance().Register<MySimpleModule>("MySimpleModule");
     */
    template <typename T>
    void Register(const std::string& className) {
        // Compile-time check to ensure T is derived from Module.
        static_assert(std::is_base_of<Module, T>::value, "Registered type must be a descendant of nexusflow::Module.");

        // Compile-time check to ensure T has the required constructor T(std::string).
        static_assert(std::is_constructible<T, std::string>::value,
                      "Registered type must have a public constructor like MyModule(std::string name)");

        RegisterCreator(className, [](const std::string& instanceName) { return std::make_shared<T>(instanceName); });
    }

    /**
     * @brief Registers a dynamic creator callback under @p className.
     * @details Intended for language bindings and runtime extensions whose module
     *          classes are not known at C++ compile time. Re-registering an
     *          existing @p className overwrites the previous creator (the replaced
     *          creator is destroyed outside the internal lock). Empty @p className
     *          or empty @p creator is logged and ignored. Thread-safe.
     */
    void RegisterCreator(const std::string& className, CreatorFunc creator);

    /**
     * @brief Removes a previously registered class name. Thread-safe.
     * @return true if an entry existed and was removed.
     */
    bool Unregister(const std::string& className);

    /**
     * @brief Returns all currently registered class names (sorted). Thread-safe.
     */
    std::vector<std::string> ListRegisteredClasses() const;

    /**
     * @brief Creates an instance of a registered module using its class name.
     *
     * The module's Configure() runs here, so a created instance is already
     * configured. Thread-safe.
     *
     * @param className The string name of the class to instantiate.
     * @param moduleName The unique instance name to pass to the module's constructor.
     * @param config The module's configuration.
     * @param outCode Optional: left untouched on success, receives the reason on
     *        failure. SUCCESS is never written, so a caller can pass the address
     *        of a pre-initialised code and only read it when nullptr comes back.
     * @return A std::shared_ptr to the newly created Module instance, or nullptr
     *         when the class name is not registered (FAILURE), when the creator
     *         returned nothing or threw (FAILURE), or when Configure() refused the
     *         configuration (the code Configure() returned; FAILURE when it threw).
     */
    std::shared_ptr<Module> CreateModule(const std::string& className, const std::string& moduleName,
                                         const Config& config, ErrorCode* outCode = nullptr);

private:
    mutable std::mutex m_mutex;

    // A map from class name to its corresponding creator function.
    std::unordered_map<std::string, CreatorFunc> m_creators;

    // Private constructor to enforce the singleton pattern.
    ModuleFactory() = default;
};

} // namespace nexusflow

#define NEXUSFLOW_REGISTER_MODULE(moduleClassName)                                           \
    static bool registrar_##moduleClassName = []() {                                         \
        nexusflow::ModuleFactory::GetInstance().Register<moduleClassName>(#moduleClassName); \
        return true;                                                                         \
    }();

#endif // NEXUSFLOW_MODULEFACTORY_HPP