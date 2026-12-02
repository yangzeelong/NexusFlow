
#include "MockInputModule.hpp"
#include <csflow/Logging.hpp>
#include "MyMessage.hpp"
#include "csflow/ErrorCode.hpp"
#include "csflow/Message.hpp"
#include <thread>
#include <type_traits>

MockInputModule::MockInputModule(const std::string& name) : Module(name) { LOG_TRACE("MockInputModule constructor, name={}", name); }

MockInputModule::~MockInputModule() { LOG_TRACE("MockInputModule destructor, name={}", GetModuleName()); }

csflow::ErrorCode MockInputModule::Configure(const csflow::Config& config) {
    LOG_INFO("Configure init, module={}", GetModuleName());
    m_sendIntervalMs = config.GetValueOrDefault("send_interval_ms", 1000);
    LOG_INFO("Configure done, m_sendIntervalMs={}", m_sendIntervalMs);
    for (auto& pair : config.GetConfigMap()) {
        LOG_INFO("param key={}, type={}", pair.first, pair.second.getType().name());
    }

    return csflow::ErrorCode::SUCCESS;
}

void MockInputModule::Process(csflow::Message& inputMessage) {
    // no input message
    if (inputMessage.HasData()) {
        LOG_WARN("MockInputModule: inputMessage is not nullptr");
        return;
    }

    // mock 5 fps messages.
    std::this_thread::sleep_for(std::chrono::milliseconds(m_sendIntervalMs));
    static int counter = 0;
    // 因为SeqMessage有std::mutex, 所以包一层shared_ptr
    auto seqMsg = std::make_shared<SeqMessage>();
    seqMsg->addData(GetModuleName() + "_" + std::to_string(counter++));
    LOG_INFO(GetModuleName() + ": send message: {}", seqMsg->toString());

    auto newMsg = csflow::MakeMessage(std::move(seqMsg));
    Broadcast(newMsg);
}
