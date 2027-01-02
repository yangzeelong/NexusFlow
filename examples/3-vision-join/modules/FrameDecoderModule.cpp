
#include "FrameDecoderModule.hpp"
#include "VisionMessages.hpp"
#include <nexusflow/Logging.hpp>
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"
#include <thread>
#include <type_traits>

FrameDecoderModule::FrameDecoderModule(const std::string& name) : Module(name) {
    m_frameIdx = 0;
    LOG_TRACE("FrameDecoderModule constructor, name={}", name);
}

FrameDecoderModule::~FrameDecoderModule() { LOG_TRACE("FrameDecoderModule destructor, name={}", GetModuleName()); }

nexusflow::ErrorCode FrameDecoderModule::Configure(const nexusflow::Config& config) {
    m_skipInterval = static_cast<uint32_t>(config.GetOr("skipInterval", 25));
    LOG_INFO("FrameDecoderModule::Configure, name={}, skipInterval={}", GetModuleName(), m_skipInterval);
    return nexusflow::ErrorCode::SUCCESS;
}

void FrameDecoderModule::Process(nexusflow::Message& inputMessage) {
    if (auto* msg = inputMessage.MutPtr<DecoderMessage>()) {
        if (m_frameIdx % m_skipInterval == 0) {
            msg->videoFrame.frameId = m_frameIdx;
            msg->videoFrame.frameData = "frameData-" + std::to_string(m_frameIdx);
            LOG_INFO("'{}' Send message to next module, data={}", GetModuleName(), msg->toString());

            auto outputMessage = ToInferenceMessage(*msg);
            Broadcast(nexusflow::MakeMessage(std::move(outputMessage)));
        }
        m_frameIdx++;
    }
}
