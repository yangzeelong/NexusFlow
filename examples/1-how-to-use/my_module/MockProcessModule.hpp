#pragma once

#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class MockProcessModule : public nexusflow::Module {
public:
    MockProcessModule(const std::string& name);

    ~MockProcessModule() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;

private:
    int m_count = 0;
};

NEXUSFLOW_REGISTER_MODULE(MockProcessModule);
