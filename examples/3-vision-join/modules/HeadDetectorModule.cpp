
#include "HeadDetectorModule.hpp"
#include "VisionMessages.hpp"
#include <nexusflow/Logging.hpp>
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"

namespace {

std::vector<Box> DetectInfer(uint64_t id) {
    std::vector<Box> boxes;
    // Generate boxes
    for (int i = 0; i < 10; i++) {
        Box box;
        box.label = 333;
        box.labelName = "HEAD-" + std::to_string(id);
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

HeadDetectorModule::HeadDetectorModule(const std::string& name) : Module(name) {
    LOG_TRACE("HeadDetectorModule constructor, name={}", name);
}

HeadDetectorModule::~HeadDetectorModule() { LOG_TRACE("HeadDetectorModule destructor, name={}", GetModuleName()); }

nexusflow::ErrorCode HeadDetectorModule::Configure(const nexusflow::Config& config) {
    m_modelPath = config.GetValueOrDefault("modelPath", std::string(""));
    m_dropEvery = config.GetValueOrDefault("dropEvery", 0);
    LOG_INFO("HeadDetectorModule::Configure, name={}, modelPath={}, dropEvery={}", GetModuleName(), m_modelPath,
             m_dropEvery);
    return nexusflow::ErrorCode::SUCCESS;
}

nexusflow::ErrorCode HeadDetectorModule::Init() {
    LOG_INFO("Tring to load model from {}", m_modelPath);
    LOG_INFO("HeadDetectorModule::Init, name={}, modelPath={}", GetModuleName(), m_modelPath);
    return nexusflow::ErrorCode::SUCCESS;
}

void HeadDetectorModule::Process(nexusflow::Message& inputMessage) {
    const auto* frame = inputMessage.BorrowPtr<InferenceMessage>();
    if (frame == nullptr) {
        return;
    }
    ++m_seen;
    if (m_dropEvery > 0 && m_seen % m_dropEvery == 0) {
        // Deliberately produce nothing for this frame. PersonDetector still
        // sends its half, so the join group stays incomplete until
        // joinTimeoutMs expires and HeadPersonFusion reports kJoinTimeout.
        LOG_INFO("'{}' skipping frame #{} (dropEvery={})", GetModuleName(), frame->videoFrame.frameId, m_dropEvery);
        return;
    }
    // VideoDecoder feeds both detectors the same shared payload; take an own copy
    // before writing (ADR 0009: Mut no longer detaches a shared payload).
    nexusflow::Message detections = inputMessage.Clone();
    auto& message = detections.Mut<InferenceMessage>();
    message.boxes = DetectInfer(frame->videoFrame.frameId);
    LOG_INFO("'{}' Send message to next module, data={}", GetModuleName(), message.toString());

    detections.MetaData().sourceName = GetModuleName();
    Broadcast(detections);
}
