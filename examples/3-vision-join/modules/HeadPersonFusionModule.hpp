#pragma once

#include "VisionMessages.hpp"
#include "nexusflow/ErrorCode.hpp"

#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class HeadPersonFusionModule : public nexusflow::Module {
    

public:
    HeadPersonFusionModule(const std::string& name);
    ~HeadPersonFusionModule() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;

    /// Opt in: the join worker reports an abandoned partial group here.
    bool HasDropEvents() const override { return true; }
    void OnDropped(const nexusflow::DropInfo& info) override;

private:
    InferenceMessage DoFusion(const InferenceMessage& headMessage, const InferenceMessage& personMessage) const;
};

NEXUSFLOW_REGISTER_MODULE(HeadPersonFusionModule);
