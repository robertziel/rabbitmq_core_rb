# frozen_string_literal: true

# The consume path: basic.get (pull) and basic.consume (push). Both turn a
# stored Message back into a method frame + content header + body frame(s).
RSpec.describe "Consume over a channel" do
  Frame  = RabbitCore::Protocol::Frame
  Method = RabbitCore::Protocol::Method
  Header = RabbitCore::Protocol::Header

  let(:broker) { RabbitCore::Broker.new }

  def mf(name, channel: 1, **args) = Frame.method_frame(channel, Method.encode(name, **args))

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

  # one queue "q" bound to the default exchange by its own name
  def declare_q = [mf(:"queue.declare", queue: "q")]

  def publish(body, routing_key: "q", exchange: "")
    [mf(:"basic.publish", exchange: exchange, routing_key: routing_key),
     Frame.header(1, Header.encode(body.bytesize, content_type: "text/plain")),
     Frame.body(1, body)]
  end

  def server_methods(transport, channel: 1)
    transport.written.select { |f| f.is_a?(Frame) && f.method? && f.channel == channel }.map { |f| Method.decode(f.payload) }
  end

  def delivered_bodies(transport, channel: 1)
    transport.written.select { |f| f.is_a?(Frame) && f.channel == channel && f.body? }.map(&:payload)
  end

  describe "basic.get (pull)" do
    it "returns a queued message as get-ok + content header + body" do
      transport = run(*declare_q, *publish("hello"), mf(:"basic.get", queue: "q", no_ack: true))

      names = server_methods(transport).map(&:name)
      expect(names).to include(:"basic.get_ok")
      get_ok = server_methods(transport).find { |m| m.name == :"basic.get_ok" }
      expect(get_ok.arguments).to include(routing_key: "q", redelivered: false)
      expect(delivered_bodies(transport)).to include("hello")
    end

    it "replies get-empty when the queue is empty" do
      transport = run(*declare_q, mf(:"basic.get", queue: "q", no_ack: true))
      expect(server_methods(transport).map(&:name)).to include(:"basic.get_empty")
    end

    it "fails the channel 404 when getting from a missing queue" do
      transport = run(mf(:"basic.get", queue: "ghost", no_ack: true))
      close = server_methods(transport).find { |m| m.name == :"channel.close" }
      expect(close.arguments[:reply_code]).to eq 404
    end
  end

  describe "basic.consume (push)" do
    it "acknowledges with consume-ok and drains already-queued messages" do
      transport = run(*declare_q, *publish("a"), *publish("b"),
                      mf(:"basic.consume", queue: "q", consumer_tag: "ctag", no_ack: true))

      names = server_methods(transport).map(&:name)
      expect(names).to include(:"basic.consume_ok")
      expect(names.count { |n| n == :"basic.deliver" }).to eq 2
      expect(delivered_bodies(transport)).to eq %w[a b] # FIFO
    end

    it "delivers messages published after the subscription" do
      transport = run(*declare_q,
                      mf(:"basic.consume", queue: "q", consumer_tag: "ctag", no_ack: true),
                      *publish("later"))
      expect(delivered_bodies(transport)).to eq %w[later]
    end

    it "stamps each basic.deliver with an incrementing per-channel delivery tag" do
      transport = run(*declare_q,
                      mf(:"basic.consume", queue: "q", consumer_tag: "ctag", no_ack: true),
                      *publish("one"), *publish("two"))
      tags = server_methods(transport).select { |m| m.name == :"basic.deliver" }.map { |m| m.arguments[:delivery_tag] }
      expect(tags).to eq [1, 2]
    end

    it "carries the routing key and consumer tag in basic.deliver" do
      transport = run(*declare_q,
                      mf(:"basic.consume", queue: "q", consumer_tag: "ctag", no_ack: true),
                      *publish("x"))
      deliver = server_methods(transport).find { |m| m.name == :"basic.deliver" }
      expect(deliver.arguments).to include(consumer_tag: "ctag", routing_key: "q", redelivered: false)
    end

    it "generates a consumer tag when the client supplies none" do
      transport = run(*declare_q, mf(:"basic.consume", queue: "q", consumer_tag: "", no_ack: true))
      consume_ok = server_methods(transport).find { |m| m.name == :"basic.consume_ok" }
      expect(consume_ok.arguments[:consumer_tag]).to start_with("amq.ctag-")
    end
  end
end
