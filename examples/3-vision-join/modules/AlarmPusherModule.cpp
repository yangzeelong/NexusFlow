
#include "AlarmPusherModule.hpp"
#include "VisionMessages.hpp"
#include <nexusflow/Logging.hpp>
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"
#include <thread>

AlarmPusherModule::AlarmPusherModule(const std::string& name) : Module(name) {
    LOG_TRACE("AlarmPusherModule constructor, name={}", name);
}

AlarmPusherModule::~AlarmPusherModule() { LOG_TRACE("AlarmPusherModule destructor, name={}", GetModuleName()); }

nexusflow::ErrorCode AlarmPusherModule::Configure(const nexusflow::Config& config) {
    m_savePath = config.GetValueOrDefault("savePath", std::string("default-result.txt"));
    LOG_INFO("AlarmPusherModule::Configure, name={}, savePath={}", GetModuleName(), m_savePath);
    return nexusflow::ErrorCode::SUCCESS;
}

nexusflow::ErrorCode AlarmPusherModule::Init() {
    m_outFile.open(m_savePath, std::ios::out);
    if (!m_outFile.is_open()) {
        LOG_ERROR("AlarmPusherModule::Init, name={}, open file failed, path={}", GetModuleName(), m_savePath);
        return nexusflow::ErrorCode::FAILED_TO_OPEN_FILE;
    }

    LOG_INFO("AlarmPusherModule::Init, name={}, savePath={}", GetModuleName(), m_savePath);
    return nexusflow::ErrorCode::SUCCESS;
}

nexusflow::ErrorCode AlarmPusherModule::DeInit() {
    if (m_outFile.is_open()) m_outFile.close();
    LOG_INFO("AlarmPusherModule::DeInit, name={}", GetModuleName());
    return nexusflow::ErrorCode::SUCCESS;
}

void AlarmPusherModule::Process(nexusflow::Message& inputMessage) {
    if (auto* msg = inputMessage.BorrowPtr<InferenceMessage>()) {
        m_outFile << msg->toString() << std::endl;
        Broadcast(inputMessage);
    }
}
