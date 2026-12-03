#pragma once


#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class MyStreamPullerModule : public nexusflow::Module {
    

public:
    MyStreamPullerModule(const std::string& name);
    ~MyStreamPullerModule() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;
};

NEXUSFLOW_REGISTER_MODULE(MyStreamPullerModule);
