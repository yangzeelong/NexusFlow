#pragma once


#include <csflow/Message.hpp>
#include <csflow/Module.hpp>

class MyDecoderModule : public csflow::Module {
    

public:
    MyDecoderModule(const std::string& name);
    ~MyDecoderModule() override;

    csflow::ErrorCode Configure(const csflow::Config& config) override;

protected:
    void Process(csflow::Message& inputMessage) override;

private:
    uint32_t m_skipInterval = 1; // skip every n-th message
    uint32_t m_frameIdx = 0; // frame index
};
