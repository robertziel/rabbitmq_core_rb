# frozen_string_literal: true

# Acknowledgement semantics: manual ack removes a message for good; nack/reject
# with requeue put it back (redelivered); prefetch bounds in-flight deliveries;
# and anything still unacked when a channel/connection drops is redelivered.
RSpec.describe "Acknowledgements & delivery semantics" do
  Frame  = RabbitCore::Protocol::Frame
  Method = RabbitCore::Protocol::Method
  Header = RabbitCore::Protocol::Header

  def mf(name, channel: 1, **args) = Frame.method_frame(channel, Method.encode(name, **args))

  def handshake
    [Frame.method_frame(0, Method.encode(:"connection.start_ok", client_properties: {}, mechanism: "PLAIN",
                                         response: "\x00guest\x00guest", locale: "en_GB")),
     Frame.method_frame(0, Method.encode(:"connection.tune_ok", channel_max: 0, frame_max: 131072, heartbeat: 0)),
     Frame.method_frame(0, Method.encode(:"connection.open", virtual_host: "/")),
     Frame.method_frame(1, Method.encode(:"channel.open"))]
  end

  def publish(body, routing_key: "q")
    [mf(:"basic.publish", exchange: "", routing_key: routing_key),
     Frame.header(1, Header.encode(body.bytesize, {})),
     Frame.body(1, body)]
  end

  def run(broker, *frames)
    transport = FakeTransport.new(frames: handshake + frames)
    RabbitCore::Connection.new(transport, broker: broker).run
    transport
  end

  def server_methods(transport)
    transport.written.select { |f| f.is_a?(Frame) && f.method? && f.channel == 1 }.map { |f| Method.decode(f.payload) }
  end

  def delivered_bodies(transport)
    transport.written.select { |f| f.is_a?(Frame) && f.channel == 1 && f.body? }.map(&:payload)
  end

  def deliveries(transport)
    server_methods(transport).select { |m| %i[basic.deliver basic.get_ok].include?(m.name) }
  end

  let(:broker) { RabbitCore::Broker.new }

  it "acks a message so it is gone for good (not requeued on disconnect)" do
    run(broker, mf(:"queue.declare", queue: "q"), *publish("once"),
        mf(:"basic.consume", queue: "q", consumer_tag: "c", no_ack: false),
        mf(:"basic.ack", delivery_tag: 1, multiple: false))

    expect(broker.queue("q").message_count).to eq 0 # acked + connection closed: nothing requeued
  end

  it "requeues an unacked message when the channel closes" do
    run(broker, mf(:"queue.declare", queue: "q"), *publish("orphan"),
        mf(:"basic.consume", queue: "q", consumer_tag: "c", no_ack: false))
    # connection ends with the delivery unacked -> requeued
    expect(broker.queue("q").message_count).to eq 1
  end

  it "limits in-flight deliveries to the prefetch count and refills on ack" do
    transport = run(broker, mf(:"queue.declare", queue: "q"),
                    *publish("m1"), *publish("m2"), *publish("m3"),
                    mf(:"basic.qos", prefetch_size: 0, prefetch_count: 1, global: false),
                    mf(:"basic.consume", queue: "q", consumer_tag: "c", no_ack: false))
    expect(delivered_bodies(transport)).to eq %w[m1] # only one in flight

    transport2 = run(broker, mf(:"basic.qos", prefetch_size: 0, prefetch_count: 1, global: false),
                     mf(:"basic.consume", queue: "q", consumer_tag: "c2", no_ack: false),
                     mf(:"basic.ack", delivery_tag: 1, multiple: false))
    # m1 was requeued when the first connection dropped; c2 gets it, acks, then m2
    expect(delivered_bodies(transport2)).to eq %w[m1 m2]
  end

  it "nack with requeue redelivers the same message (redelivered=true)" do
    transport = run(broker, mf(:"queue.declare", queue: "q"), *publish("again"),
                    mf(:"basic.consume", queue: "q", consumer_tag: "c", no_ack: false),
                    mf(:"basic.nack", delivery_tag: 1, multiple: false, requeue: true))

    delivers = deliveries(transport)
    expect(delivers.size).to eq 2
    expect(delivers.last.arguments[:redelivered]).to be true
    expect(delivered_bodies(transport)).to eq %w[again again]
  end

  it "reject without requeue discards the message" do
    transport = run(broker, mf(:"queue.declare", queue: "q"), *publish("trash"),
                    mf(:"basic.consume", queue: "q", consumer_tag: "c", no_ack: false),
                    mf(:"basic.reject", delivery_tag: 1, requeue: false))
    expect(deliveries(transport).size).to eq 1 # delivered once, then dropped
    expect(broker.queue("q").message_count).to eq 0
  end

  it "redelivers an unacked message to a NEW consumer after the first disconnects" do
    # Connection A consumes (manual ack), receives, never acks, then disconnects.
    run(broker, mf(:"queue.declare", queue: "q"), *publish("survive"),
        mf(:"basic.consume", queue: "q", consumer_tag: "A", no_ack: false))

    # Connection B subscribes to the same queue and should get it, redelivered.
    transport_b = run(broker, mf(:"basic.consume", queue: "q", consumer_tag: "B", no_ack: true))

    deliver = server_methods(transport_b).find { |m| m.name == :"basic.deliver" }
    expect(deliver.arguments[:redelivered]).to be true
    expect(delivered_bodies(transport_b)).to eq %w[survive]
  end
end
