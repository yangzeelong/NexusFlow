#pragma once

#include "csflow/ErrorCode.hpp"

#include <csflow/Message.hpp>
#include <csflow/Module.hpp>

class MyPersonDetectorModule : public csflow::Module {
    

public:
    MyPersonDetectorModule(const std::string& name);
    ~MyPersonDetectorModule() override;

    csflow::ErrorCode Configure(const csflow::Config& config) override;

    csflow::ErrorCode Init() override;

protected:
    void Process(csflow::Message& inputMessage) override;

private:
    std::string m_modelPath;
};
