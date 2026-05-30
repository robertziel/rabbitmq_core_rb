# frozen_string_literal: true

module RabbitCore
  # An exchange: an immutable identity (name, type, durability) plus a mutable
  # set of bindings. Routing (turning a routing key into matching queues) is
  # added in M5; here we only register topology.
  class Exchange
    SUPPORTED_TYPES = %i[direct fanout topic].freeze

    attr_reader :name, :type, :durable, :auto_delete, :internal, :arguments, :bindings

    def initialize(name:, type:, durable: false, auto_delete: false, internal: false, arguments: {})
      @name        = name.dup.freeze
      @type        = type.to_sym
      @durable     = durable
      @auto_delete = auto_delete
      @internal    = internal
      @arguments   = arguments
      @bindings    = [] # Array<Binding>
    end

    def bind(queue_name, routing_key, arguments = {})
      binding = Binding.new(queue: queue_name, routing_key: routing_key, arguments: arguments)
      @bindings << binding unless @bindings.include?(binding) # value equality => dedupe
      binding
    end

    def unbind(queue_name, routing_key, arguments = {})
      @bindings.delete(Binding.new(queue: queue_name, routing_key: routing_key, arguments: arguments))
    end

    # The names of queues this routing key reaches, by exchange type. The
    # default ('') exchange's implicit binding-by-name is handled in Broker.
    def matching_queues(routing_key)
      case @type
      when :fanout then @bindings.map(&:queue)
      when :direct then @bindings.select { |b| b.routing_key == routing_key }.map(&:queue)
      when :topic  then @bindings.select { |b| TopicMatcher.match?(b.routing_key, routing_key) }.map(&:queue)
      else []
      end.uniq
    end

    # Equivalence for idempotent redeclares. RabbitMQ also compares arguments;
    # the learning broker compares the structural attributes only.
    def equivalent?(type:, durable:, auto_delete:, internal:, arguments: {})
      @type == type.to_sym && @durable == durable &&
        @auto_delete == auto_delete && @internal == internal
    end
  end
end
