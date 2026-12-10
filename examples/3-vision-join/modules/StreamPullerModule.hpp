#pragma once


#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class StreamPullerModule : public nexusflow::Module {
    

public:
    StreamPullerModule(const std::string& name);
    ~StreamPullerModule() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;
};

NEXUSFLOW_REGISTER_MODULE(StreamPullerModule);
