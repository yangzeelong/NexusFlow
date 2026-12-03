#pragma once

#include "../MyMessage.hpp"
#include "nexusflow/ErrorCode.hpp"

#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class MyHeadPersonFusionModule : public nexusflow::Module {
    

public:
    MyHeadPersonFusionModule(const std::string& name);
    ~MyHeadPersonFusionModule() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;

private:
    InferenceMessage DoFusion(const InferenceMessage& headMessage, const InferenceMessage& personMessage) const;
};

NEXUSFLOW_REGISTER_MODULE(MyHeadPersonFusionModule);
