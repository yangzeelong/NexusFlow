#pragma once

#include "csflow/ErrorCode.hpp"
#include "csflow/Message.hpp"
#include <csflow/Module.hpp>

class MockProcessModule : public csflow::Module {
public:
    MockProcessModule(const std::string& name);

    ~MockProcessModule() override;

protected:
    void Process(csflow::Message& inputMessage) override;

private:
    int m_count = 0;
};
