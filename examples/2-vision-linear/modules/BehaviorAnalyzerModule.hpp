#pragma once

#include "nexusflow/ErrorCode.hpp"

#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class BehaviorAnalyzerModule : public nexusflow::Module {
    

public:
    BehaviorAnalyzerModule(const std::string& name);
    ~BehaviorAnalyzerModule() override;

    nexusflow::ErrorCode Configure(const nexusflow::Config& config) override;

    nexusflow::ErrorCode Init() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;

private:
    std::string m_modelPath;
};

NEXUSFLOW_REGISTER_MODULE(BehaviorAnalyzerModule);
