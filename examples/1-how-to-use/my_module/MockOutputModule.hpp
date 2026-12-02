
#pragma once
#include "csflow/Message.hpp"
#include <csflow/Module.hpp>

class MockOutputModule : public csflow::Module {
public:
    MockOutputModule(const std::string& name);
    ~MockOutputModule() override;

protected:
    void Process(csflow::Message& inputMessage) override;
};
