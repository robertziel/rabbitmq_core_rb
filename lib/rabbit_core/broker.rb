# frozen_string_literal: true

require "monitor"
require "securerandom"

module RabbitCore
  # The shared, in-memory registry of exchanges, queues and bindings — one per
  # broker, shared across all connection threads (guarded by a Monitor). All
  # declare/bind operations return Result objects; expected failures carry an
  # AMQP reply code.
  #
  # Simplifications: single vhost, no persistence, no per-user permissions,
  # reserved "amq.*" names are not access-protected.
  class Broker
    Reply = Protocol::Constants::Reply

    def initialize(name_generator: nil)
      @exchanges      = {}
      @queues         = {}
      @monitor        = Monitor.new
      @name_generator = name_generator || -> { "amq.gen-#{SecureRandom.urlsafe_base64(16)}" }
      declare_default_exchanges
    end

    def declare_exchange(name:, type:, passive: false, durable: false,
                         auto_delete: false, internal: false, arguments: {})
      @monitor.synchronize do
        existing = @exchanges[name]
        return existing ? Result.ok(existing) : not_found("exchange", name) if passive

        unless Exchange::SUPPORTED_TYPES.include?(type.to_sym)
          return Result.err(Reply::COMMAND_INVALID, "unknown exchange type '#{type}'")
        end

        if existing
          return Result.ok(existing) if existing.equivalent?(
            type:, durable:, auto_delete:, internal:, arguments:
          )

          return inequivalent("exchange", name)
        end

        @exchanges[name] = Exchange.new(name:, type:, durable:, auto_delete:, internal:, arguments:)
        Result.ok(@exchanges[name])
      end
    end

    def declare_queue(name:, passive: false, durable: false, exclusive: false,
                      auto_delete: false, arguments: {}, owner: nil)
      @monitor.synchronize do
        name = @name_generator.call if name.nil? || name.empty?
        existing = @queues[name]
        return existing ? Result.ok(existing) : not_found("queue", name) if passive

        if existing
          return Result.ok(existing) if existing.equivalent?(durable:, exclusive:, auto_delete:, arguments:)

          return inequivalent("queue", name)
        end

        @queues[name] = Queue.new(name:, durable:, exclusive:, auto_delete:, arguments:, owner:)
        Result.ok(@queues[name])
      end
    end

    def bind_queue(queue:, exchange:, routing_key:, arguments: {})
      @monitor.synchronize do
        return Result.err(Reply::ACCESS_REFUSED, "cannot bind to the default exchange") if exchange == ""

        q = @queues[queue]       or return not_found("queue", queue)
        x = @exchanges[exchange] or return not_found("exchange", exchange)
        x.bind(q.name, routing_key, arguments)
        Result.ok(q)
      end
    end

    # Queues a routing key reaches (Queue objects), honouring the default
    # exchange's implicit "every queue is bound by its own name" rule.
    def route(exchange_name, routing_key)
      @monitor.synchronize { route_unlocked(exchange_name, routing_key) }
    end

    # Route + enqueue a message, then push to any waiting consumers. Returns
    # the queues it was routed to. Delivery (socket IO) happens OUTSIDE the
    # registry lock to keep the lock ordering monitor-before-write-lock and
    # avoid blocking all publishing on one slow consumer.
    def publish(message)
      deliveries = []
      routed = @monitor.synchronize do
        queues = route_unlocked(message.exchange, message.routing_key)
        queues.each do |q|
          q.enqueue(message)
          deliveries.concat(q.collect_deliveries)
        end
        queues
      end
      deliver_all(deliveries)
      routed
    end

    # Register a consumer and immediately drain any ready messages to it.
    def subscribe(queue_name, consumer)
      deliveries = @monitor.synchronize do
        q = @queues[queue_name]
        q ? (q.add_consumer(consumer); q.collect_deliveries) : []
      end
      deliver_all(deliveries)
    end

    def unsubscribe(queue_name, tag)
      @monitor.synchronize { @queues[queue_name]&.remove_consumer(tag) }
    end

    # Pull one message (basic.get). Returns [message_or_nil, redelivered, remaining].
    def get(queue_name)
      @monitor.synchronize do
        q = @queues[queue_name]
        message = q&.dequeue
        message ? [message, q.take_redelivered(message), q.message_count] : [nil, false, 0]
      end
    end

    # A consumer acked: free one prefetch slot and push any newly-eligible message.
    def acknowledge(consumer)
      deliver_all(@monitor.synchronize { consumer.released!; consumer.queue.collect_deliveries })
    end

    # A rejected / nacked delivery: free the slot, optionally requeue, then re-push.
    def settle(queue, message, consumer, requeue:)
      deliveries = @monitor.synchronize do
        consumer&.released!
        queue.requeue(message) if requeue
        queue.collect_deliveries
      end
      deliver_all(deliveries)
    end

    # Requeue a dying channel's unacked messages (redelivered=true), preserving
    # order, then re-push to whatever consumers remain. entries: [{queue:, message:}].
    def requeue_unacked(entries)
      deliveries = @monitor.synchronize do
        by_queue = entries.group_by { |e| e[:queue] }
        by_queue.each do |queue, es|
          es.map { |e| e[:message] }.reverse_each { |m| queue.requeue(m) }
        end
        by_queue.keys.flat_map(&:collect_deliveries)
      end
      deliver_all(deliveries)
    end

    def exchange(name) = @monitor.synchronize { @exchanges[name] }
    def queue(name)    = @monitor.synchronize { @queues[name] }
    def queues         = @monitor.synchronize { @queues.values }

    private

    def route_unlocked(exchange_name, routing_key)
      exchange = @exchanges[exchange_name] or return []
      names = exchange_name.empty? ? [routing_key] : exchange.matching_queues(routing_key)
      names.uniq.filter_map { |n| @queues[n] }
    end

    def deliver_all(deliveries)
      deliveries.each { |consumer, message, redelivered| consumer.deliver(message, redelivered: redelivered) }
    end

    def declare_default_exchanges
      @exchanges[""] = Exchange.new(name: "", type: :direct, durable: true)
      { "amq.direct" => :direct, "amq.fanout" => :fanout, "amq.topic" => :topic }.each do |n, t|
        @exchanges[n] = Exchange.new(name: n, type: t, durable: true)
      end
    end

    def not_found(kind, name)    = Result.err(Reply::NOT_FOUND, "no #{kind} '#{name}'")
    def inequivalent(kind, name) = Result.err(Reply::PRECONDITION_FAILED, "inequivalent redeclare of #{kind} '#{name}'")
  end
end
