
#include "MyAlarmPusherModule.hpp"
#include "../MyMessage.hpp"
#include <csflow/Logging.hpp>
#include "csflow/ErrorCode.hpp"
#include "csflow/Message.hpp"
#include <thread>

MyAlarmPusherModule::MyAlarmPusherModule(const std::string& name) : Module(name) {
    LOG_TRACE("MyAlarmPusherModule constructor, name={}", name);
}

MyAlarmPusherModule::~MyAlarmPusherModule() { LOG_TRACE("MyAlarmPusherModule destructor, name={}", GetModuleName()); }

csflow::ErrorCode MyAlarmPusherModule::Configure(const csflow::Config& config) {
    m_savePath = config.GetValueOrDefault("savePath", std::string("default-result.txt"));
    LOG_INFO("MyAlarmPusherModule::Configure, name={}, savePath={}", GetModuleName(), m_savePath);
    return csflow::ErrorCode::SUCCESS;
}

csflow::ErrorCode MyAlarmPusherModule::Init() {
    m_outFile.open(m_savePath, std::ios::out);
    if (!m_outFile.is_open()) {
        LOG_ERROR("MyAlarmPusherModule::Init, name={}, open file failed, path={}", GetModuleName(), m_savePath);
        return csflow::ErrorCode::FAILED_TO_OPEN_FILE;
    }

    LOG_INFO("MyAlarmPusherModule::Init, name={}, savePath={}", GetModuleName(), m_savePath);
    return csflow::ErrorCode::SUCCESS;
}

csflow::ErrorCode MyAlarmPusherModule::DeInit() {
    if (m_outFile.is_open()) m_outFile.close();
    LOG_INFO("MyAlarmPusherModule::DeInit, name={}", GetModuleName());
    return csflow::ErrorCode::SUCCESS;
}

void MyAlarmPusherModule::Process(csflow::Message& inputMessage) {
    if (auto* msg = inputMessage.BorrowPtr<InferenceMessage>()) {
        m_outFile << msg->toString() << std::endl;
        Broadcast(inputMessage);
    }
}
