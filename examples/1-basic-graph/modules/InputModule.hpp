#pragma once

#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class InputModule : public nexusflow::Module {
    

public:
    InputModule(const std::string& name);
    ~InputModule() override;

    nexusflow::ErrorCode Configure(const nexusflow::Config& config) override;

protected:
    void Process(nexusflow::Message& inputMessage) override;

private:
    int m_sendIntervalMs = 1000 / 5; // 5fps
};

NEXUSFLOW_REGISTER_MODULE(InputModule);
