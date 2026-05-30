# frozen_string_literal: true

require "set"

module RabbitCore
  # A queue: immutable identity plus mutable runtime state — a FIFO of ready
  # messages and a round-robin set of consumers. A requeued message is tracked
  # (by object identity) so its next delivery carries redelivered=true. All
  # mutation happens under the Broker's monitor.
  class Queue
    attr_reader :name, :durable, :exclusive, :auto_delete, :arguments, :owner

    def initialize(name:, durable: false, exclusive: false, auto_delete: false, arguments: {}, owner: nil)
      @name        = name.dup.freeze
      @durable     = durable
      @exclusive   = exclusive
      @auto_delete = auto_delete
      @arguments   = arguments
      @owner       = owner
      @messages    = []           # FIFO of ready messages
      @consumers   = []           # round-robin push subscribers
      @redelivered = Set.new      # object_ids of messages put back via requeue
      @round_robin = 0
    end

    def message_count  = @messages.size
    def consumer_count = @consumers.size
    def empty?         = @messages.empty?

    def enqueue(message) = @messages.push(message)
    def dequeue          = @messages.shift

    # Put a message back at the front; its next delivery is a redelivery.
    def requeue(message)
      @redelivered << message.object_id
      @messages.unshift(message)
    end

    # Was this message requeued? Consumes the flag (call once at delivery time).
    def take_redelivered(message) = !@redelivered.delete?(message.object_id).nil?

    def add_consumer(consumer) = @consumers.push(consumer)
    def remove_consumer(tag)   = @consumers.reject! { |c| c.tag == tag }
    def consumer?(tag)         = @consumers.any? { |c| c.tag == tag }

    # Assign ready messages to available consumers (round-robin, honouring each
    # consumer's prefetch limit). Returns [[consumer, message, redelivered], ...];
    # the caller performs socket delivery outside the registry lock.
    def collect_deliveries
      deliveries = []
      while @messages.any? && (consumer = next_available_consumer)
        message = @messages.shift
        consumer.took!
        deliveries << [consumer, message, take_redelivered(message)]
      end
      deliveries
    end

    def equivalent?(durable:, exclusive:, auto_delete:, arguments: {})
      @durable == durable && @exclusive == exclusive && @auto_delete == auto_delete
    end

    private

    # Next consumer with spare prefetch capacity, or nil if all are saturated.
    def next_available_consumer
      size = @consumers.size
      return nil if size.zero?

      size.times do
        consumer = @consumers[@round_robin % size]
        @round_robin += 1
        return consumer if consumer.available?
      end
      nil
    end
  end
end
