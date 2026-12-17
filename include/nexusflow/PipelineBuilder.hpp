#ifndef NEXUSFLOW_PIPELINE_BUILDER_HPP
#define NEXUSFLOW_PIPELINE_BUILDER_HPP

#include <nexusflow/Config.hpp>
#include <nexusflow/Module.hpp>

#include <memory>
#include <string>
#include <vector>

namespace nexusflow {

// Forward declaration
class Pipeline;

/**
 * @class PipelineBuilder
 * @brief A utility class to programmatically construct a Pipeline.
 *
 * This class provides a fluent interface to define the topology of a pipeline
 * by adding modules and defining the connections between them, without exposing
 * the internal Graph data structure.
 */
class PipelineBuilder {
public:
    PipelineBuilder();
    ~PipelineBuilder();

    // PipelineBuilder
    PipelineBuilder(const PipelineBuilder&) = delete;
    PipelineBuilder& operator=(const PipelineBuilder&) = delete;

    PipelineBuilder(PipelineBuilder&&) noexcept;
    PipelineBuilder& operator=(PipelineBuilder&&) noexcept;

    /**
     * @brief Adds a module instance to the pipeline definition.
     * @param module A shared_ptr to the module instance.
     * @return A reference to this builder, for method chaining (fluent interface).
     */
    PipelineBuilder& AddModule(const std::shared_ptr<Module>& module);

    /**
     * @brief Adds several module instances in one call.
     * @details Same as calling AddModule() once per instance:
     * `builder.AddModules(a, b, c)`.
     * @return A reference to this builder, for method chaining (fluent interface).
     */
    template <typename... Modules>
    PipelineBuilder& AddModules(const std::shared_ptr<Module>& first, const Modules&... rest) {
        AddModule(first);
        const int expanded[] = {0, (AddModule(rest), 0)...};
        (void)expanded;
        return *this;
    }

    /**
     * @brief Defines a connection from one module to another.
     * @param srcModuleName The name of the source module.
     * @param dstModuleName The name of the destination module.
     * @return A reference to this builder for chaining.
     */
    PipelineBuilder& Connect(const std::string& srcModuleName, const std::string& dstModuleName);

    /**
     * @brief Defines a connection between two module instances.
     * @details Equivalent to Connect(src->GetModuleName(), dst->GetModuleName()).
     * @param srcModule The source module instance.
     * @param dstModule The destination module instance.
     * @return A reference to this builder for chaining.
     */
    PipelineBuilder& Connect(const std::shared_ptr<Module>& srcModule, const std::shared_ptr<Module>& dstModule);

    /**
     * @brief Supplies the per-module config of an already added module.
     * @details A module instance passed to AddModule() has no config of its own,
     * so a worker knob that lives in config (joinTimeoutMs, sourceIdleMs,
     * syncInputs, moduleProfiler…) could not be set from code.
     * YAML nodes carry their config; this is the same thing for a builder.
     * @param moduleName The module's name, as returned by GetModuleName().
     * @param config The config the module's worker reads when it starts.
     * @return A reference to this builder for chaining.
     */
    PipelineBuilder& SetModuleConfig(const std::string& moduleName, const Config& config);

    /**
     * @brief Builds the Pipeline instance from the defined configuration.
     * @param edgeQueueCapacity Maximum in-flight messages per edge. Required:
     * queue depth is a property of the pipeline being built, so the builder
     * will not guess one. Must be positive.
     * @return A unique_ptr to the constructed Pipeline, or nullptr on failure.
     * @note The no-argument overload below is kept only to fail loudly at run
     * time (it logs and returns nullptr); new code must pass the capacity.
     */
    std::unique_ptr<Pipeline> Build(int edgeQueueCapacity);

    /**
     * @brief Rejected overload for callers written before the capacity became
     * required.
     * @details Kept so an old call site fails loudly at run time instead of
     * silently using an arbitrary capacity. New code must call
     * Build(edgeQueueCapacity).
     * @return nullptr, after logging which capacity to pass to Build().
     */
    std::unique_ptr<Pipeline> Build();

private:
    class Impl;
    std::unique_ptr<Impl> m_pImpl;
};

} // namespace nexusflow

#endif