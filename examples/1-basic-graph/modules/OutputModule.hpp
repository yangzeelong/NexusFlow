
#pragma once
#include "nexusflow/Message.hpp"
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class OutputModule : public nexusflow::Module {
public:
    OutputModule(const std::string& name);
    ~OutputModule() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;
};

NEXUSFLOW_REGISTER_MODULE(OutputModule);
