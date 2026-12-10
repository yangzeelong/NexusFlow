#pragma once

#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class ProcessModule : public nexusflow::Module {
public:
    ProcessModule(const std::string& name);

    ~ProcessModule() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;

private:
    int m_count = 0;
};

NEXUSFLOW_REGISTER_MODULE(ProcessModule);
