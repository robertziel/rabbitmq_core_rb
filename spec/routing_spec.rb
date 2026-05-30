# frozen_string_literal: true

# Routing is the broker's identity: an exchange + routing key selects which
# queues a message is enqueued into, by exchange type.
RSpec.describe "Routing (Broker#publish)" do
  let(:broker) { RabbitCore::Broker.new }

  def msg(exchange, routing_key, body = "x")
    RabbitCore::Message.new(exchange: exchange, routing_key: routing_key, properties: {}, body: body)
  end

  def names(queues) = queues.map(&:name)

  describe "direct exchange — exact routing key" do
    before do
      broker.declare_exchange(name: "d", type: "direct")
      %w[q1 q2].each { |q| broker.declare_queue(name: q) }
      broker.bind_queue(queue: "q1", exchange: "d", routing_key: "info")
      broker.bind_queue(queue: "q2", exchange: "d", routing_key: "warn")
    end

    it "delivers only to queues bound with the exact key" do
      expect(names(broker.publish(msg("d", "info")))).to eq %w[q1]
    end

    it "delivers to every queue sharing the key" do
      broker.bind_queue(queue: "q2", exchange: "d", routing_key: "info")
      expect(names(broker.publish(msg("d", "info")))).to contain_exactly("q1", "q2")
    end
  end

  describe "fanout exchange — ignore the routing key" do
    before do
      broker.declare_exchange(name: "f", type: "fanout")
      %w[a b].each { |q| broker.declare_queue(name: q); broker.bind_queue(queue: q, exchange: "f", routing_key: "ignored") }
    end

    it "delivers to all bound queues regardless of key" do
      expect(names(broker.publish(msg("f", "anything")))).to contain_exactly("a", "b")
    end
  end

  describe "topic exchange — wildcard routing key" do
    before do
      broker.declare_exchange(name: "t", type: "topic")
      broker.declare_queue(name: "stars"); broker.bind_queue(queue: "stars", exchange: "t", routing_key: "*.orange.*")
      broker.declare_queue(name: "lazy");  broker.bind_queue(queue: "lazy", exchange: "t", routing_key: "lazy.#")
    end

    it "routes quick.orange.rabbit to the '*' binding only" do
      expect(names(broker.publish(msg("t", "quick.orange.rabbit")))).to eq %w[stars]
    end

    it "routes lazy.brown.fox to the '#' binding only" do
      expect(names(broker.publish(msg("t", "lazy.brown.fox")))).to eq %w[lazy]
    end

    it "drops a key that matches nothing" do
      expect(broker.publish(msg("t", "quick.brown.fox"))).to be_empty
    end
  end

  describe "default exchange — implicit binding by queue name" do
    before { broker.declare_queue(name: "direct-q") }

    it "routes by the queue's own name" do
      expect(names(broker.publish(msg("", "direct-q")))).to eq %w[direct-q]
    end

    it "drops a message whose key is no queue name" do
      expect(broker.publish(msg("", "no-such-queue"))).to be_empty
    end
  end

  it "actually enqueues the message body into each matched queue (FIFO)" do
    broker.declare_exchange(name: "fan", type: "fanout")
    %w[a b].each { |q| broker.declare_queue(name: q); broker.bind_queue(queue: q, exchange: "fan", routing_key: "") }
    broker.publish(msg("fan", "k", "payload-1"))
    broker.publish(msg("fan", "k", "payload-2"))

    expect(broker.queue("a").message_count).to eq 2
    expect(broker.queue("b").dequeue.body).to eq "payload-1" # FIFO
  end
end
