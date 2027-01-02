
#include "InputModule.hpp"
#include <nexusflow/Logging.hpp>
#include "PipelineMessage.hpp"
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"
#include <thread>
#include <type_traits>

InputModule::InputModule(const std::string& name) : Module(name) { LOG_TRACE("InputModule constructor, name={}", name); }

InputModule::~InputModule() { LOG_TRACE("InputModule destructor, name={}", GetModuleName()); }

nexusflow::ErrorCode InputModule::Configure(const nexusflow::Config& config) {
    LOG_INFO("Configure init, module={}", GetModuleName());
    m_sendIntervalMs = config.GetOr("send_interval_ms", 1000);
    LOG_INFO("Configure done, m_sendIntervalMs={}", m_sendIntervalMs);
    for (const auto& key : config.Keys()) {
        LOG_INFO("param key={}, type={}", key, nexusflow::ConfigValueTypeName(config.Section(key).Type()));
    }

    return nexusflow::ErrorCode::SUCCESS;
}

void InputModule::Process(nexusflow::Message& inputMessage) {
    // no input message
    if (inputMessage.HasData()) {
        LOG_WARN("InputModule: inputMessage is not nullptr");
        return;
    }

    // mock 5 fps messages.
    std::this_thread::sleep_for(std::chrono::milliseconds(m_sendIntervalMs));
    static int counter = 0;
    PipelineMessage payload;
    payload.addData(GetModuleName() + "_" + std::to_string(counter++));
    LOG_INFO(GetModuleName() + ": send message: {}", payload.toString());

    Broadcast(nexusflow::MakeMessage(std::move(payload)));
}
