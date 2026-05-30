# frozen_string_literal: true

# Topology end-to-end over a channel: exchange.declare / queue.declare /
# queue.bind drive the broker registry, and the broker's Result errors become
# channel exceptions (server-initiated channel.close).
RSpec.describe "Topology over a channel" do
  Frame  = RabbitCore::Protocol::Frame
  Method = RabbitCore::Protocol::Method

  let(:broker) { RabbitCore::Broker.new(name_generator: -> { "amq.gen-T" }) }

  def m(name, channel: 0, **args)
    Frame.method_frame(channel, Method.encode(name, **args))
  end

  def handshake
    [m(:"connection.start_ok", client_properties: {}, mechanism: "PLAIN",
       response: "\x00guest\x00guest", locale: "en_GB"),
     m(:"connection.tune_ok", channel_max: 2047, frame_max: 131072, heartbeat: 0),
     m(:"connection.open", virtual_host: "/"),
     m(:"channel.open", channel: 1)]
  end

  def session(*channel_frames)
    transport = FakeTransport.new(frames: handshake + channel_frames)
    RabbitCore::Connection.new(transport, broker: broker).run
    transport
  end

  def replies(transport, channel: 1)
    transport.written
             .select { |f| f.is_a?(Frame) && f.method? && f.channel == channel }
             .map { |f| Method.decode(f.payload) }
  end

  it "declares an exchange and replies exchange.declare-ok" do
    transport = session(m(:"exchange.declare", channel: 1, exchange: "events", type: "topic", durable: true))
    expect(replies(transport).map(&:name)).to include(:"exchange.declare_ok")
    expect(broker.exchange("events").type).to eq :topic
  end

  it "declares a queue and replies queue.declare-ok with its name and counts" do
    transport = session(m(:"queue.declare", channel: 1, queue: "tasks", durable: true))
    ok = replies(transport).find { |x| x.name == :"queue.declare_ok" }
    expect(ok.arguments).to include(queue: "tasks", message_count: 0, consumer_count: 0)
  end

  it "returns the server-generated name in declare-ok for an empty queue name" do
    transport = session(m(:"queue.declare", channel: 1, queue: "", exclusive: true))
    ok = replies(transport).find { |x| x.name == :"queue.declare_ok" }
    expect(ok.arguments[:queue]).to eq "amq.gen-T"
  end

  it "binds a queue to an exchange and replies queue.bind-ok" do
    transport = session(
      m(:"exchange.declare", channel: 1, exchange: "events", type: "topic"),
      m(:"queue.declare", channel: 1, queue: "tasks"),
      m(:"queue.bind", channel: 1, queue: "tasks", exchange: "events", routing_key: "task.*")
    )
    expect(replies(transport).map(&:name)).to include(:"queue.bind_ok")
    expect(broker.exchange("events").bindings.map(&:queue)).to include("tasks")
  end

  it "turns a 406 conflicting redeclare into a channel.close on that channel" do
    transport = session(
      m(:"exchange.declare", channel: 1, exchange: "events", type: "topic"),
      m(:"exchange.declare", channel: 1, exchange: "events", type: "direct")
    )
    closed = replies(transport).find { |x| x.name == :"channel.close" }
    expect(closed.arguments[:reply_code]).to eq 406
  end

  it "binding to a missing exchange fails the channel with 404" do
    transport = session(
      m(:"queue.declare", channel: 1, queue: "tasks"),
      m(:"queue.bind", channel: 1, queue: "tasks", exchange: "ghost", routing_key: "#")
    )
    closed = replies(transport).find { |x| x.name == :"channel.close" }
    expect(closed.arguments[:reply_code]).to eq 404
  end

  it "honours nowait by not replying with declare-ok" do
    transport = session(m(:"queue.declare", channel: 1, queue: "q", nowait: true))
    expect(replies(transport).map(&:name)).not_to include(:"queue.declare_ok")
    expect(broker.queue("q")).not_to be_nil
  end
end
