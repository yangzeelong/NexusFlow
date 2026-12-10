#pragma once

#include "nexusflow/ErrorCode.hpp"

#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class PersonDetectorModule : public nexusflow::Module {
    

public:
    PersonDetectorModule(const std::string& name);
    ~PersonDetectorModule() override;

    nexusflow::ErrorCode Configure(const nexusflow::Config& config) override;

    nexusflow::ErrorCode Init() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;

private:
    std::string m_modelPath;
};

NEXUSFLOW_REGISTER_MODULE(PersonDetectorModule);
