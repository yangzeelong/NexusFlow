#include "ProcessModule.hpp"
#include "PipelineMessage.hpp"
#include "nexusflow/Message.hpp"
#include <nexusflow/Logging.hpp>

ProcessModule::ProcessModule(const std::string& name) : Module(name) {
    LOG_TRACE("ProcessModule constructor, name={}", name);
}

ProcessModule::~ProcessModule() { LOG_TRACE("ProcessModule destructor, name={}", GetModuleName()); }

void ProcessModule::Process(nexusflow::Message& inputMessage) {
    if (!inputMessage.HasType<PipelineMessage>()) {
        return;
    }
    // This graph fans out and back in, so both process nodes hold the same shared
    // payload. Copy it here, otherwise each branch would append to the other
    // branch's message (ADR 0009: Mut no longer detaches).
    const auto& incoming = inputMessage.Borrow<PipelineMessage>();
    LOG_DEBUG("Received message is {}", incoming.toString());

    PipelineMessage payload = incoming;
    payload.addData(GetModuleName() + "_" + std::to_string(m_count++));
    LOG_INFO(GetModuleName() + ": send message: {}", payload.toString());
    Broadcast(nexusflow::MakeMessage(std::move(payload)));
}

// REGISTER_MODULE(ProcessModule);
