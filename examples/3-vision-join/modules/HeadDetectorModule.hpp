#pragma once

#include "nexusflow/ErrorCode.hpp"
#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class HeadDetectorModule : public nexusflow::Module {
public:
    HeadDetectorModule(const std::string& name);
    ~HeadDetectorModule() override;

    nexusflow::ErrorCode Configure(const nexusflow::Config& config) override;

    nexusflow::ErrorCode Init() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;

private:
    std::string m_modelPath;
    /// Skip every Nth output (0 = never). Leaving the person branch without its
    /// head counterpart is what makes the join timeout visible.
    int m_dropEvery = 0;
    int m_seen = 0;
};

NEXUSFLOW_REGISTER_MODULE(HeadDetectorModule);
