#pragma once

#include <csflow/Message.hpp>
#include <csflow/Module.hpp>

class MockInputModule : public csflow::Module {
    

public:
    MockInputModule(const std::string& name);
    ~MockInputModule() override;

    csflow::ErrorCode Configure(const csflow::Config& config) override;

protected:
    void Process(csflow::Message& inputMessage) override;

private:
    int m_sendIntervalMs = 1000 / 5; // 5fps
};
