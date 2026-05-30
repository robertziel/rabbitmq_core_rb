# frozen_string_literal: true

# The connection-level state machine: protocol-header preamble, then the
# Start / Start-Ok / Tune / Tune-Ok / Open / Open-Ok handshake, then Close.
RSpec.describe RabbitCore::Connection do
  Frame  = RabbitCore::Protocol::Frame
  Method = RabbitCore::Protocol::Method

  def method_frame(name, channel: 0, **args)
    Frame.method_frame(channel, Method.encode(name, **args))
  end

  let(:start_ok) do
    method_frame(:"connection.start_ok",
                 client_properties: { "product" => "Bunny" },
                 mechanism: "PLAIN", response: "\x00guest\x00guest", locale: "en_GB")
  end
  let(:tune_ok) { method_frame(:"connection.tune_ok", channel_max: 2047, frame_max: 131072, heartbeat: 0) }
  let(:open)    { method_frame(:"connection.open", virtual_host: "/") }

  it "completes the handshake and emits Start, Tune, Open-Ok in order" do
    transport = FakeTransport.new(frames: [start_ok, tune_ok, open])
    conn = described_class.new(transport)

    conn.run

    expect(transport.method_names).to eq %i[connection.start connection.tune connection.open_ok]
    expect(conn.state).to eq :open
  end

  it "advertises only PLAIN auth and AMQP 0-9-1 in connection.start" do
    transport = FakeTransport.new(frames: [start_ok, tune_ok, open])
    described_class.new(transport).run

    start = transport.methods_written.find { |m| m.name == :"connection.start" }
    expect(start.arguments).to include(version_major: 0, version_minor: 9, mechanisms: "PLAIN")
  end

  it "proposes heartbeat=0 (disabled) in connection.tune" do
    transport = FakeTransport.new(frames: [start_ok, tune_ok, open])
    described_class.new(transport).run

    tune = transport.methods_written.find { |m| m.name == :"connection.tune" }
    expect(tune.arguments[:heartbeat]).to eq 0
    expect(tune.arguments[:frame_max]).to be >= 4096
  end

  it "records the negotiated frame_max from the client's tune-ok" do
    transport = FakeTransport.new(frames: [start_ok, tune_ok, open])
    conn = described_class.new(transport)
    conn.run
    expect(conn.frame_max).to eq 131072
  end

  it "rejects a wrong protocol header by returning the supported one and closing" do
    transport = FakeTransport.new(preamble: "AMQP\x00\x00\x00\x09".b, frames: [])
    described_class.new(transport).run

    expect(transport.written).to eq [RabbitCore::Protocol::Constants::PROTOCOL_HEADER]
    expect(transport).to be_closed
    expect(transport.method_names).to be_empty
  end

  it "answers connection.close with close-ok and transitions to :closed" do
    close = method_frame(:"connection.close", reply_code: 200, reply_text: "", class_id: 0, method_id: 0)
    transport = FakeTransport.new(frames: [start_ok, tune_ok, open, close])
    conn = described_class.new(transport)

    conn.run

    expect(transport.method_names.last).to eq :"connection.close_ok"
    expect(conn.state).to eq :closed
  end

  it "ignores heartbeat frames during the session" do
    transport = FakeTransport.new(frames: [start_ok, tune_ok, Frame.heartbeat, open])
    conn = described_class.new(transport)
    expect { conn.run }.not_to raise_error
    expect(conn.state).to eq :open
  end
end
