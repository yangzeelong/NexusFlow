
#include "MyDecoderModule.hpp"
#include "../MyMessage.hpp"
#include <csflow/Logging.hpp>
#include "csflow/ErrorCode.hpp"
#include "csflow/Message.hpp"
#include <thread>
#include <type_traits>

MyDecoderModule::MyDecoderModule(const std::string& name) : Module(name) {
    m_frameIdx = 0;
    LOG_TRACE("MyDecoderModule constructor, name={}", name);
}

MyDecoderModule::~MyDecoderModule() { LOG_TRACE("MyDecoderModule destructor, name={}", GetModuleName()); }

csflow::ErrorCode MyDecoderModule::Configure(const csflow::Config& config) {
    m_skipInterval = config.GetValueOrDefault("skipInterval", 25);
    LOG_INFO("MyDecoderModule::Configure, name={}, skipInterval={}", GetModuleName(), m_skipInterval);
    return csflow::ErrorCode::SUCCESS;
}

void MyDecoderModule::Process(csflow::Message& inputMessage) {
    if (auto* msg = inputMessage.MutPtr<DecoderMessage>()) {
        if (m_frameIdx % m_skipInterval == 0) {
            msg->videoFrame.frameId = m_frameIdx;
            msg->videoFrame.frameData = "frameData-" + std::to_string(m_frameIdx);
            LOG_INFO("'{}' Send message to next module, data={}", GetModuleName(), msg->toString());

            auto outputMessage = ConvertDecoderMessageToInferenceMessage(*msg);
            Broadcast(csflow::MakeMessage(std::move(outputMessage)));
        }
        m_frameIdx++;
    }
}
