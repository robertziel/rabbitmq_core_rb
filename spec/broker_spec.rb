# frozen_string_literal: true

# The in-memory registry of exchanges, queues and bindings. Declares return
# Result objects (Ok/Err) — expected failures map to AMQP reply codes; only
# bugs raise. RabbitMQ guarantees declares are idempotent for equivalent
# redeclares and fail (406) for conflicting ones.
RSpec.describe RabbitCore::Broker do
  Reply = RabbitCore::Protocol::Constants::Reply

  # Deterministic server-generated names for tests (DI of the name source).
  subject(:broker) { described_class.new(name_generator: -> { "amq.gen-TEST" }) }

  describe "default topology" do
    it "predeclares the default '' exchange and the standard amq.* exchanges" do
      expect(broker.exchange("")).not_to be_nil
      expect(broker.exchange("amq.topic").type).to eq :topic
      expect(broker.exchange("amq.fanout").type).to eq :fanout
      expect(broker.exchange("amq.direct").type).to eq :direct
    end
  end

  describe "#declare_exchange" do
    it "creates a new topic exchange" do
      expect(broker.declare_exchange(name: "events", type: "topic")).to be_ok
      expect(broker.exchange("events").type).to eq :topic
    end

    it "is idempotent for an equivalent redeclare" do
      broker.declare_exchange(name: "events", type: "topic", durable: true)
      expect(broker.declare_exchange(name: "events", type: "topic", durable: true)).to be_ok
    end

    it "fails 406 (precondition-failed) on a conflicting redeclare" do
      broker.declare_exchange(name: "events", type: "topic")
      result = broker.declare_exchange(name: "events", type: "direct")
      expect(result).to be_err
      expect(result.code).to eq Reply::PRECONDITION_FAILED
    end

    it "fails 404 for a passive declare of a missing exchange" do
      expect(broker.declare_exchange(name: "ghost", type: "topic", passive: true).code).to eq Reply::NOT_FOUND
    end

    it "rejects an unsupported exchange type with 503 (command-invalid)" do
      expect(broker.declare_exchange(name: "weird", type: "headers").code).to eq Reply::COMMAND_INVALID
    end
  end

  describe "#declare_queue" do
    it "creates a named queue" do
      result = broker.declare_queue(name: "tasks")
      expect(result).to be_ok
      expect(result.value.name).to eq "tasks"
    end

    it "generates a name for a server-named (empty) queue" do
      expect(broker.declare_queue(name: "").value.name).to eq "amq.gen-TEST"
    end

    it "fails 404 for a passive declare of a missing queue" do
      expect(broker.declare_queue(name: "ghost", passive: true).code).to eq Reply::NOT_FOUND
    end

    it "fails 406 on a conflicting redeclare (durability mismatch)" do
      broker.declare_queue(name: "tasks", durable: true)
      expect(broker.declare_queue(name: "tasks", durable: false).code).to eq Reply::PRECONDITION_FAILED
    end
  end

  describe "#bind_queue" do
    before do
      broker.declare_exchange(name: "events", type: "topic")
      broker.declare_queue(name: "tasks")
    end

    it "binds a queue to an exchange under a routing key" do
      expect(broker.bind_queue(queue: "tasks", exchange: "events", routing_key: "task.*")).to be_ok
      expect(broker.exchange("events").bindings.map(&:queue)).to include("tasks")
    end

    it "is idempotent — binding the same triple twice stores it once" do
      2.times { broker.bind_queue(queue: "tasks", exchange: "events", routing_key: "task.*") }
      expect(broker.exchange("events").bindings.size).to eq 1
    end

    it "fails 404 when the queue does not exist" do
      expect(broker.bind_queue(queue: "ghost", exchange: "events", routing_key: "#").code).to eq Reply::NOT_FOUND
    end

    it "fails 404 when the exchange does not exist" do
      expect(broker.bind_queue(queue: "tasks", exchange: "ghost", routing_key: "#").code).to eq Reply::NOT_FOUND
    end
  end
end
