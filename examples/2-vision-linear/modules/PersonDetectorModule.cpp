
#include "PersonDetectorModule.hpp"
#include <nexusflow/Logging.hpp>
#include "VisionMessages.hpp"
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"

namespace {

std::vector<Box> DetectInfer() {
    std::vector<Box> boxes;
    // Generate boxes
    for (int i = 0; i < 10; i++) {
        Box box;
        box.label = 666;
        box.labelName = "Detection-" + std::to_string(box.label);
        box.score = 1.0;
        box.rect.x0 = i * 10;
        box.rect.y0 = i * 10;
        box.rect.x1 = i * 10 + 100;
        box.rect.y1 = i * 10 + 100;
        boxes.push_back(box);
    }
    return boxes;
}

} // namespace

PersonDetectorModule::PersonDetectorModule(const std::string& name) : Module(name) {
    LOG_TRACE("PersonDetectorModule constructor, name={}", name);
}

PersonDetectorModule::~PersonDetectorModule() { LOG_TRACE("PersonDetectorModule destructor, name={}", GetModuleName()); }

nexusflow::ErrorCode PersonDetectorModule::Configure(const nexusflow::Config& config) {
    m_modelPath = config.GetValueOrDefault("modelPath", std::string(""));
    LOG_INFO("PersonDetectorModule::Configure, name={}, modelPath={}", GetModuleName(), m_modelPath);

    return nexusflow::ErrorCode::SUCCESS;
}

nexusflow::ErrorCode PersonDetectorModule::Init() {
    LOG_INFO("Tring to load model from {}", m_modelPath);

    LOG_INFO("PersonDetectorModule::Init, name={}, modelPath={}", GetModuleName(), m_modelPath);
    return nexusflow::ErrorCode::SUCCESS;
}

void PersonDetectorModule::Process(nexusflow::Message& inputMessage) {
    if (auto* msg = inputMessage.MutPtr<InferenceMessage>()) {
        msg->boxes = DetectInfer();
        LOG_INFO("'{}' Send message to next module, data={}", GetModuleName(), msg->toString());
        Broadcast(inputMessage);
    }
}
