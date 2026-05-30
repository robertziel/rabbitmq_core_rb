# frozen_string_literal: true

# The publish path end-to-end over a channel: basic.publish (method) + content
# header + body frame(s) are reassembled into a Message and routed.
RSpec.describe "Publish over a channel" do
  Frame  = RabbitCore::Protocol::Frame
  Method = RabbitCore::Protocol::Method
  Header = RabbitCore::Protocol::Header

  let(:broker) { RabbitCore::Broker.new }

  def method_frame(name, channel: 1, **args)
    Frame.method_frame(channel, Method.encode(name, **args))
  end

  def handshake
    [Frame.method_frame(0, Method.encode(:"connection.start_ok", client_properties: {}, mechanism: "PLAIN",
                                         response: "\x00guest\x00guest", locale: "en_GB")),
     Frame.method_frame(0, Method.encode(:"connection.tune_ok", channel_max: 0, frame_max: 131072, heartbeat: 0)),
     Frame.method_frame(0, Method.encode(:"connection.open", virtual_host: "/")),
     Frame.method_frame(1, Method.encode(:"channel.open"))]
  end

  def run(*frames)
    transport = FakeTransport.new(frames: handshake + frames)
    RabbitCore::Connection.new(transport, broker: broker).run
    transport
  end

  def topology
    [method_frame(:"exchange.declare", exchange: "events", type: "topic"),
     method_frame(:"queue.declare", queue: "tasks"),
     method_frame(:"queue.bind", queue: "tasks", exchange: "events", routing_key: "task.*")]
  end

  it "reassembles a published message and routes it to the bound queue" do
    run(*topology,
        method_frame(:"basic.publish", exchange: "events", routing_key: "task.created"),
        Frame.header(1, Header.encode(5, content_type: "text/plain", delivery_mode: 2)),
        Frame.body(1, "hello"))

    queue = broker.queue("tasks")
    expect(queue.message_count).to eq 1
    message = queue.dequeue
    expect(message.body).to eq "hello"
    expect(message.routing_key).to eq "task.created"
    expect(message.properties).to include(content_type: "text/plain", delivery_mode: 2)
  end

  it "rejoins a body that arrives across multiple body frames" do
    run(*topology,
        method_frame(:"basic.publish", exchange: "events", routing_key: "task.big"),
        Frame.header(1, Header.encode(2000, {})),
        Frame.body(1, "a" * 1000),
        Frame.body(1, "b" * 1000))

    expect(broker.queue("tasks").dequeue.body).to eq(("a" * 1000) + ("b" * 1000))
  end

  it "handles a zero-length body (header says 0, no body frame follows)" do
    run(*topology,
        method_frame(:"basic.publish", exchange: "events", routing_key: "task.empty"),
        Frame.header(1, Header.encode(0, content_type: "application/json")))

    expect(broker.queue("tasks").dequeue.body).to eq ""
  end

  it "drops an unroutable message without raising" do
    expect do
      run(method_frame(:"exchange.declare", exchange: "void", type: "topic"),
          method_frame(:"basic.publish", exchange: "void", routing_key: "nope"),
          Frame.header(1, Header.encode(1, {})),
          Frame.body(1, "x"))
    end.not_to raise_error
    expect(broker.queue("tasks")).to be_nil
  end
end
