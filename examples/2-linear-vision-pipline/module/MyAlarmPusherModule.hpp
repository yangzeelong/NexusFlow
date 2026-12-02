#pragma once

#include "csflow/ErrorCode.hpp"
#include <fstream>

#include <csflow/Message.hpp>
#include <csflow/Module.hpp>

class MyAlarmPusherModule : public csflow::Module {
    

public:
    MyAlarmPusherModule(const std::string& name);
    ~MyAlarmPusherModule() override;

    csflow::ErrorCode Configure(const csflow::Config& config) override;

    csflow::ErrorCode Init() override;

    csflow::ErrorCode DeInit() override;

protected:
    void Process(csflow::Message& inputMessage) override;

private:
    std::string m_savePath;
    std::ofstream m_outFile;
};
