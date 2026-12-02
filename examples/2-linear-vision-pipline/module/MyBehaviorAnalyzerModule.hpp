#pragma once

#include "csflow/ErrorCode.hpp"

#include <csflow/Message.hpp>
#include <csflow/Module.hpp>

class MyBehaviorAnalyzerModule : public csflow::Module {
    

public:
    MyBehaviorAnalyzerModule(const std::string& name);
    ~MyBehaviorAnalyzerModule() override;

    csflow::ErrorCode Configure(const csflow::Config& config) override;

    csflow::ErrorCode Init() override;

protected:
    void Process(csflow::Message& inputMessage) override;

private:
    std::string m_modelPath;
};
