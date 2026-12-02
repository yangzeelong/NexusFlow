#pragma once

#include "csflow/ErrorCode.hpp"
#include <csflow/Message.hpp>
#include <csflow/Module.hpp>

class MyHeadDetectorModule : public csflow::Module {
public:
    MyHeadDetectorModule(const std::string& name);
    ~MyHeadDetectorModule() override;

    csflow::ErrorCode Configure(const csflow::Config& config) override;

    csflow::ErrorCode Init() override;

protected:
    void Process(csflow::Message& inputMessage) override;

private:
    std::string m_modelPath;
};
