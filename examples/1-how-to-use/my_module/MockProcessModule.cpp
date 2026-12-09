#include "MockProcessModule.hpp"
#include "MyMessage.hpp"
#include "nexusflow/Message.hpp"
#include <nexusflow/Logging.hpp>

MockProcessModule::MockProcessModule(const std::string& name) : Module(name) {
    LOG_TRACE("MockProcessModule constructor, name={}", name);
}

MockProcessModule::~MockProcessModule() { LOG_TRACE("MockProcessModule destructor, name={}", GetModuleName()); }

void MockProcessModule::Process(nexusflow::Message& inputMessage) {
    if (auto& seqMsg = inputMessage.Mut<std::shared_ptr<SeqMessage>>()) {
        LOG_DEBUG("Received message is {}", seqMsg->toString());
        // This graph fans out and back in, so both process nodes receive the same
        // shared payload. Detach first, otherwise each branch would append to the
        // other branch's message.
        auto branchPayload = std::make_shared<SeqMessage>(*seqMsg);
        // Add some data to the message
        branchPayload->addData(GetModuleName() + "_" + std::to_string(m_count++));
        LOG_INFO(GetModuleName() + ": send message: {}", branchPayload->toString());
        Broadcast(nexusflow::MakeMessage(std::move(branchPayload)));
    }
}

// REGISTER_MODULE(MockProcessModule);
