
#include "OutputModule.hpp"
#include  <nexusflow/Logging.hpp>
#include "PipelineMessage.hpp"

OutputModule::OutputModule(const std::string& name) : Module(name) {
    LOG_TRACE("OutputModule constructor, name={}", name);
}

OutputModule::~OutputModule() { LOG_TRACE("OutputModule destructor, name={}", GetModuleName()); }

void OutputModule::Process(nexusflow::Message& inputMessage) {
    if (const auto* payload = inputMessage.BorrowPtr<PipelineMessage>()) {
        LOG_INFO(GetModuleName() + " received message: {}", payload->toString());
    }
}

// REGISTER_MODULE(OutputModule);