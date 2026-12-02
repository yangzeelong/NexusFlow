
#include "MyBehaviorAnalyzerModule.hpp"
#include "../MyMessage.hpp"
#include <csflow/Logging.hpp>
#include "csflow/ErrorCode.hpp"
#include "csflow/Message.hpp"

MyBehaviorAnalyzerModule::MyBehaviorAnalyzerModule(const std::string& name) : Module(name) {
    LOG_TRACE("MyBehaviorAnalyzerModule constructor, name={}", name);
}

MyBehaviorAnalyzerModule::~MyBehaviorAnalyzerModule() { LOG_TRACE("MyBehaviorAnalyzerModule destructor, name={}", GetModuleName()); }

csflow::ErrorCode MyBehaviorAnalyzerModule::Configure(const csflow::Config& config) {
    m_modelPath = config.GetValueOrDefault("modelPath", std::string(""));
    LOG_INFO("MyBehaviorAnalyzerModule::Configure, name={}, modelPath={}", GetModuleName(), m_modelPath);
    return csflow::ErrorCode::SUCCESS;
}

csflow::ErrorCode MyBehaviorAnalyzerModule::Init() {
    LOG_INFO("Tring to load model from {}", m_modelPath);

    LOG_INFO("MyBehaviorAnalyzerModule::Init, name={}, modelPath={}", GetModuleName(), m_modelPath);
    return csflow::ErrorCode::SUCCESS;
}

void MyBehaviorAnalyzerModule::Process(csflow::Message& inputMessage) {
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
