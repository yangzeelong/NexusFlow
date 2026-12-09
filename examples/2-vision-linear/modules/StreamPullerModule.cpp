
#include "StreamPullerModule.hpp"
#include <nexusflow/Logging.hpp>
#include "VisionMessages.hpp"
#include "nexusflow/Message.hpp"
#include <chrono>
#include <thread>

namespace {

DecoderMessage CreateMessage(uint32_t fps) {
    const int sendIntervalMs = 1000 / fps; // 25fps
    std::this_thread::sleep_for(std::chrono::milliseconds(sendIntervalMs));

    static int frameIdx = 0;
    DecoderMessage msg;
    msg.videoPackage = "package-" + std::to_string(frameIdx++);

    auto now = std::chrono::system_clock::now();
    msg.timestamp = std::chrono::duration_cast<std::chrono::milliseconds>(now.time_since_epoch()).count();

    return msg;
}

} // namespace

StreamPullerModule::StreamPullerModule(const std::string& name) : Module(name) {
    LOG_TRACE("StreamPullerModule constructor, name={}", name);
}

StreamPullerModule::~StreamPullerModule() { LOG_TRACE("StreamPullerModule destructor, name={}", GetModuleName()); }

void StreamPullerModule::Process(nexusflow::Message& inputMessage) {
    // no input message
    if (inputMessage.HasData()) {
        LOG_WARN("StreamPullerModule: inputMessage is not nullptr");
        return;
    }

    constexpr uint32_t kFPS = 25;
    auto msg = CreateMessage(kFPS);
    nexusflow::Message dispatchMsg(msg);
    Broadcast(dispatchMsg);
}
