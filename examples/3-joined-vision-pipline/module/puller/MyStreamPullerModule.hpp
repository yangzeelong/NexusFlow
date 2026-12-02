#pragma once


#include <csflow/Message.hpp>
#include <csflow/Module.hpp>

class MyStreamPullerModule : public csflow::Module {
    

public:
    MyStreamPullerModule(const std::string& name);
    ~MyStreamPullerModule() override;

protected:
    void Process(csflow::Message& inputMessage) override;
};
