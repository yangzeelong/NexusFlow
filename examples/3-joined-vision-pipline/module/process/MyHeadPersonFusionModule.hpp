#pragma once

#include "../MyMessage.hpp"
#include "csflow/ErrorCode.hpp"

#include <csflow/Message.hpp>
#include <csflow/Module.hpp>

class MyHeadPersonFusionModule : public csflow::Module {
    

public:
    MyHeadPersonFusionModule(const std::string& name);
    ~MyHeadPersonFusionModule() override;

    csflow::ErrorCode Configure(const csflow::Config& config) override;

    csflow::ErrorCode Init() override;

protected:
    void Process(csflow::Message& inputMessage) override;

private:
    InferenceMessage DoFusion(const InferenceMessage& headMessage, const InferenceMessage& personMessage) const;

private:
    std::string m_modelPath;
};
