# frozen_string_literal: true

# Transport adapts a byte-stream IO (a TCP socket in production) to the
# frame-oriented interface Connection expects. Tested over a real OS pipe.
RSpec.describe RabbitCore::Transport do
  Frame = RabbitCore::Protocol::Frame

  it "reads the 8-byte protocol preamble" do
    r, w = IO.pipe
    w.write("AMQP\x00\x00\x09\x01")
    expect(described_class.new(r).read_preamble).to eq RabbitCore::Protocol::Constants::PROTOCOL_HEADER
  end

  it "reads frames off the stream" do
    r, w = IO.pipe
    w.write(Frame.body(1, "hello").encode + Frame.heartbeat.encode)
    transport = described_class.new(r)
    expect(transport.read_frame).to eq Frame.body(1, "hello")
    expect(transport.read_frame).to eq Frame.heartbeat
  end

  it "writes encoded frames to the stream" do
    r, w = IO.pipe
    described_class.new(w).write_frame(Frame.body(3, "hi"))
    expect(Frame.read(r)).to eq Frame.body(3, "hi")
  end

  it "returns nil from read_frame at EOF" do
    r, w = IO.pipe
    w.close
    expect(described_class.new(r).read_frame).to be_nil
  end
end
