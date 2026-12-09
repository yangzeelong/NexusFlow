
#include "HeadPersonFusionModule.hpp"
#include "VisionMessages.hpp"
#include <nexusflow/Logging.hpp>
#include "nexusflow/ErrorCode.hpp"
#include "nexusflow/Message.hpp"
#include <unordered_map>

HeadPersonFusionModule::HeadPersonFusionModule(const std::string& name) : Module(name) {
    LOG_TRACE("HeadPersonFusionModule constructor, name={}", name);
}

HeadPersonFusionModule::~HeadPersonFusionModule() { LOG_TRACE("HeadPersonFusionModule destructor, name={}", GetModuleName()); }

void HeadPersonFusionModule::Process(nexusflow::Message& inputMessage) {
    // The join worker keys each input by its edge name ("HeadDetector -> HeadPersonFusion"),
    // so match by prefix instead of the bare module name.
    const std::string headPrefix = "HeadDetector";
    const std::string personPrefix = "PersonDetector";

    using InputType = std::unordered_map<std::string, nexusflow::Message>;
    if (const auto* msg = inputMessage.BorrowPtr<InputType>()) {
        const InferenceMessage* headMessage = nullptr;
        const InferenceMessage* personMessage = nullptr;
        for (const auto& pair : *msg) {
            const InferenceMessage* inference = pair.second.BorrowPtr<InferenceMessage>();
            if (inference == nullptr) {
                continue;
            }
            LOG_DEBUG("'{}' Receive message from previous module, data={}", pair.first, inference->toString());
            if (pair.first.rfind(headPrefix, 0) == 0) {
                headMessage = inference;
            } else if (pair.first.rfind(personPrefix, 0) == 0) {
                personMessage = inference;
            }
        }

        if (headMessage == nullptr || personMessage == nullptr) {
            LOG_ERROR("Input message does not contain the required keys");
            return;
        }

        InferenceMessage fusedMessage = DoFusion(*headMessage, *personMessage);

        LOG_INFO("'{}' Send message to next module, data={}", GetModuleName(), fusedMessage.toString());

        Broadcast(nexusflow::MakeMessage(std::move(fusedMessage)));
    }
}

void HeadPersonFusionModule::OnDropped(const nexusflow::DropInfo& info) {
    // reason=join-timeout: one branch never delivered its half of the group.
    // The same loss is counted in ModuleSnapshot::joinExpiredTotal.
    LOG_WARN("'{}' OnDropped: reason={} count={} (partial join group abandoned)", GetModuleName(),
             info.ReasonName(), info.count);
}

InferenceMessage HeadPersonFusionModule::DoFusion(const InferenceMessage& headMessage, const InferenceMessage& personMessage) const {
    InferenceMessage resultMessage;

    // or
    resultMessage.videoFrame = headMessage.videoFrame; // Assuming the video frame is the same for both messages
    // resultMessage.videoFrame = personMessage.videoFrame;

    // mock do fusion

    auto minSize = std::min(headMessage.boxes.size(), personMessage.boxes.size());
    resultMessage.boxes.resize(minSize);

    for (size_t i = 0; i < minSize; ++i) {
        auto& headBox = headMessage.boxes[i];
        auto& personBox = personMessage.boxes[i];
        auto& resultBox = resultMessage.boxes[i];

        resultBox.labelName = "Fusion(" + headBox.labelName + ", " + personBox.labelName + ")";
        resultBox.score = 0;
        resultBox.label = 0;
        resultBox.rect.x0 = resultBox.rect.y0 = resultBox.rect.x1 = resultBox.rect.y1 = 0;
    }

    return resultMessage;
}
