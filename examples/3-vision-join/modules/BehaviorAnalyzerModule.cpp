
#include "BehaviorAnalyzerModule.hpp"
#include "VisionMessages.hpp"
#include <nexusflow/Logging.hpp>
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"

BehaviorAnalyzerModule::BehaviorAnalyzerModule(const std::string& name) : Module(name) {
    LOG_TRACE("BehaviorAnalyzerModule constructor, name={}", name);
}

BehaviorAnalyzerModule::~BehaviorAnalyzerModule() { LOG_TRACE("BehaviorAnalyzerModule destructor, name={}", GetModuleName()); }

nexusflow::ErrorCode BehaviorAnalyzerModule::Configure(const nexusflow::Config& config) {
    m_modelPath = config.GetValueOrDefault("modelPath", std::string(""));
    LOG_INFO("BehaviorAnalyzerModule::Configure, name={}, modelPath={}", GetModuleName(), m_modelPath);
    return nexusflow::ErrorCode::SUCCESS;
}

nexusflow::ErrorCode BehaviorAnalyzerModule::Init() {
    LOG_INFO("Tring to load model from {}", m_modelPath);

    LOG_INFO("BehaviorAnalyzerModule::Init, name={}, modelPath={}", GetModuleName(), m_modelPath);
    return nexusflow::ErrorCode::SUCCESS;
}

void BehaviorAnalyzerModule::Process(nexusflow::Message& inputMessage) {
    if (auto* msg = inputMessage.MutPtr<InferenceMessage>()) {
        for (auto& box : msg->boxes) {
            box.clsLabel = 999;
            box.clsScore = 1.0f;
            box.clsLabelName = "Class-" + std::to_string(msg->videoFrame.frameId);
        }
        LOG_INFO("'{}' Send message to next module, data={}", GetModuleName(), msg->toString());
        Broadcast(inputMessage);
    }
}
