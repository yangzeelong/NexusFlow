#pragma once

#include "nexusflow/ErrorCode.hpp"
#include <fstream>

#include <nexusflow/Message.hpp>
#include <nexusflow/Module.hpp>
#include <nexusflow/ModuleFactory.hpp>

class AlarmPusherModule : public nexusflow::Module {
    

public:
    AlarmPusherModule(const std::string& name);
    ~AlarmPusherModule() override;

    nexusflow::ErrorCode Configure(const nexusflow::Config& config) override;

    nexusflow::ErrorCode Init() override;

    nexusflow::ErrorCode DeInit() override;

protected:
    void Process(nexusflow::Message& inputMessage) override;

private:
    std::string m_savePath;
    std::ofstream m_outFile;
};

NEXUSFLOW_REGISTER_MODULE(AlarmPusherModule);
