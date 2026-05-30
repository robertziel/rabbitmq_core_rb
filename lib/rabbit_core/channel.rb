# frozen_string_literal: true

require "securerandom"

module RabbitCore
  # One channel: an independent, ordered conversation inside a Connection.
  # Owns the per-channel delivery-tag counter, its consumers, and its unacked
  # deliveries. Broker Result errors become channel exceptions; only bugs raise.
  class Channel
    Reply  = Protocol::Constants::Reply
    Frame  = Protocol::Frame
    Header = Protocol::Header

    attr_reader :id, :state

    def initialize(id, connection, broker: nil)
      @id           = id
      @connection   = connection
      @broker       = broker
      @state        = :open
      @publish      = nil # pending basic.publish awaiting its content header
      @incoming     = nil # message being reassembled from header + body frames
      @consumers    = {}  # consumer_tag => Consumer
      @unacked      = {}  # delivery_tag => { queue:, message:, consumer: }
      @delivery_tag = 0   # per-channel monotonic counter
      @prefetch     = 0   # basic.qos prefetch_count (0 = unlimited)
    end

    def open?   = @state == :open
    def closed? = @state == :closed

    def handle(info)
      return if @state == :closing && info.name != :"channel.close_ok"

      case info.name
      when :"channel.close"     then on_channel_close
      when :"channel.close_ok"  then @state = :closed
      when :"exchange.declare"  then on_exchange_declare(info)
      when :"queue.declare"     then on_queue_declare(info)
      when :"queue.bind"        then on_queue_bind(info)
      when :"basic.publish"     then on_basic_publish(info)
      when :"basic.get"         then on_basic_get(info)
      when :"basic.consume"     then on_basic_consume(info)
      when :"basic.cancel"      then on_basic_cancel(info)
      when :"basic.qos"         then on_basic_qos(info)
      when :"basic.ack"         then on_basic_ack(info)
      when :"basic.reject"      then on_basic_reject(info)
      when :"basic.nack"        then on_basic_nack(info)
      else
        @connection.close_connection(Reply::NOT_IMPLEMENTED, "method #{info.name} not implemented",
                                     class_id: info.class_id, method_id: info.method_id)
      end
    end

    # Content header/body frames always belong to an in-progress basic.publish.
    def handle_content(frame)
      case frame.type
      when :header then on_content_header(frame)
      when :body   then on_content_body(frame)
      end
    end

    def send_method(name, **args) = @connection.send_method(@id, name, **args)

    # Push one message to a consumer: basic.deliver + content, atomically.
    def deliver_to_consumer(consumer, message, redelivered: false)
      @connection.synchronize_write do
        tag = next_delivery_tag
        send_method(:"basic.deliver", consumer_tag: consumer.tag, delivery_tag: tag,
                                      redelivered: redelivered, exchange: message.exchange,
                                      routing_key: message.routing_key)
        write_content(message)
        @unacked[tag] = { queue: consumer.queue, message: message, consumer: consumer } unless consumer.no_ack
      end
    end

    # Connection/channel down: drop our consumers, then requeue everything still
    # unacknowledged so it can be redelivered elsewhere (redelivered=true).
    def tear_down
      @consumers.each_value { |c| @broker.unsubscribe(c.queue.name, c.tag) }
      @consumers.clear
      @connection.synchronize_write do
        @broker.requeue_unacked(@unacked.values) unless @unacked.empty?
        @unacked.clear
      end
    end

    private

    # --- topology (M4) ---

    def on_exchange_declare(info)
      result = @broker.declare_exchange(
        name: info[:exchange], type: info[:type], passive: info[:passive],
        durable: info[:durable], auto_delete: info[:auto_delete],
        internal: info[:internal], arguments: info[:arguments]
      )
      on_result(result, info) { send_method(:"exchange.declare_ok") unless info[:nowait] }
    end

    def on_queue_declare(info)
      result = @broker.declare_queue(
        name: info[:queue], passive: info[:passive], durable: info[:durable],
        exclusive: info[:exclusive], auto_delete: info[:auto_delete],
        arguments: info[:arguments], owner: @connection
      )
      on_result(result, info) do |queue|
        next if info[:nowait]

        send_method(:"queue.declare_ok", queue: queue.name,
                                         message_count: queue.message_count,
                                         consumer_count: queue.consumer_count)
      end
    end

    def on_queue_bind(info)
      result = @broker.bind_queue(
        queue: info[:queue], exchange: info[:exchange],
        routing_key: info[:routing_key], arguments: info[:arguments]
      )
      on_result(result, info) { send_method(:"queue.bind_ok") unless info[:nowait] }
    end

    # --- publish path (M5) ---

    def on_basic_publish(info)
      @publish = { exchange: info[:exchange], routing_key: info[:routing_key],
                   mandatory: info[:mandatory], immediate: info[:immediate] }
    end

    def on_content_header(frame)
      return unexpected_frame unless @publish

      body_size, properties = Header.decode(frame.payload)
      @incoming = { properties: properties, body_size: body_size,
                    body: String.new(encoding: Encoding::BINARY) }
      finalize_publish if body_size.zero?
    end

    def on_content_body(frame)
      return unexpected_frame unless @incoming

      @incoming[:body] << frame.payload
      finalize_publish if @incoming[:body].bytesize >= @incoming[:body_size]
    end

    def finalize_publish
      message = Message.new(exchange: @publish[:exchange], routing_key: @publish[:routing_key],
                            properties: @incoming[:properties], body: @incoming[:body])
      queues = @broker.publish(message)
      # SIMPLIFICATION: unroutable mandatory messages should return via
      # basic.return; the learning broker logs and drops instead.
      @connection.log("unroutable #{message.exchange.inspect}/#{message.routing_key.inspect}") if queues.empty?
      @publish = nil
      @incoming = nil
    end

    # --- consume path (M6) ---

    def on_basic_get(info)
      queue = @broker.queue(info[:queue]) or return not_found_queue(info)

      message, redelivered, remaining = @broker.get(queue.name)
      return send_method(:"basic.get_empty") if message.nil?

      @connection.synchronize_write do
        tag = next_delivery_tag
        send_method(:"basic.get_ok", delivery_tag: tag, redelivered: redelivered,
                                     exchange: message.exchange, routing_key: message.routing_key,
                                     message_count: remaining)
        write_content(message)
        @unacked[tag] = { queue: queue, message: message, consumer: nil } unless info[:no_ack]
      end
    end

    def on_basic_consume(info)
      queue = @broker.queue(info[:queue]) or return not_found_queue(info)

      tag = info[:consumer_tag]
      tag = "amq.ctag-#{SecureRandom.urlsafe_base64(16)}" if tag.nil? || tag.empty?
      if @consumers.key?(tag)
        return close_channel(Reply::NOT_ALLOWED, "consumer tag '#{tag}' already in use",
                             class_id: info.class_id, method_id: info.method_id)
      end

      consumer = Consumer.new(tag: tag, channel: self, queue: queue, no_ack: info[:no_ack], prefetch: @prefetch)
      @consumers[tag] = consumer
      send_method(:"basic.consume_ok", consumer_tag: tag) unless info[:nowait]
      @broker.subscribe(queue.name, consumer) # registers, then drains ready messages
    end

    def on_basic_cancel(info)
      tag = info[:consumer_tag]
      consumer = @consumers.delete(tag)
      @broker.unsubscribe(consumer.queue.name, tag) if consumer
      send_method(:"basic.cancel_ok", consumer_tag: tag) unless info[:nowait]
    end

    # --- acknowledgements + qos (M7) ---

    def on_basic_qos(info)
      @prefetch = info[:prefetch_count].to_i # applied to consumers created after this
      send_method(:"basic.qos_ok")
    end

    def on_basic_ack(info)
      settle(info[:delivery_tag], multiple: info[:multiple]) do |entry|
        @broker.acknowledge(entry[:consumer]) if entry[:consumer]
      end
    end

    def on_basic_reject(info)
      settle(info[:delivery_tag], multiple: false) do |entry|
        @broker.settle(entry[:queue], entry[:message], entry[:consumer], requeue: info[:requeue])
      end
    end

    def on_basic_nack(info)
      settle(info[:delivery_tag], multiple: info[:multiple]) do |entry|
        @broker.settle(entry[:queue], entry[:message], entry[:consumer], requeue: info[:requeue])
      end
    end

    # Remove the targeted unacked deliveries (one, or all up to delivery_tag when
    # multiple) under the write lock, then run the settlement for each.
    def settle(delivery_tag, multiple:)
      entries = @connection.synchronize_write do
        tags = if multiple
                 delivery_tag.zero? ? @unacked.keys : @unacked.keys.select { |t| t <= delivery_tag }
               elsif @unacked.key?(delivery_tag)
                 [delivery_tag]
               else
                 []
               end
        tags.map { |t| @unacked.delete(t) }
      end
      entries.each { |entry| yield entry }
    end

    # --- content emission ---

    def write_content(message)
      @connection.write_frame(Frame.header(@id, Header.encode(message.body.bytesize, message.properties)))
      each_body_frame(message.body) { |chunk| @connection.write_frame(Frame.body(@id, chunk)) }
    end

    def each_body_frame(body)
      return if body.empty?

      limit  = [@connection.frame_max - 8, 1].max # 8 bytes of framing overhead
      offset = 0
      while offset < body.bytesize
        yield body.byteslice(offset, limit)
        offset += limit
      end
    end

    def next_delivery_tag = (@delivery_tag += 1)

    # --- helpers / lifecycle ---

    def on_result(result, info)
      return yield(result.value) if result.ok?

      close_channel(result.code, result.text, class_id: info.class_id, method_id: info.method_id)
    end

    def not_found_queue(info)
      close_channel(Reply::NOT_FOUND, "no queue '#{info[:queue]}'",
                    class_id: info.class_id, method_id: info.method_id)
    end

    def on_channel_close
      tear_down
      @state = :closed
      send_method(:"channel.close_ok")
    end

    def close_channel(code, text, class_id: 0, method_id: 0)
      @state = :closing
      send_method(:"channel.close", reply_code: code, reply_text: text,
                                    class_id: class_id, method_id: method_id)
    end

    def unexpected_frame
      @connection.close_connection(Reply::UNEXPECTED_FRAME, "unexpected content frame on channel #{id}")
    end
  end
end
