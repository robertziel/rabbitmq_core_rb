# frozen_string_literal: true

module RabbitCore
  module Protocol
    # The AMQP method layer. Each method is identified by (class-id, method-id)
    # and carries a typed list of arguments. Rather than hand-code dozens of
    # near-identical encoders, we keep a declarative SPEC table — one row per
    # method, straight from amqp0-9-1.xml — and drive a single generic codec
    # off it. The field *type* symbols are deliberately the same names as the
    # Encoder/Decoder methods (octet, short, longstr, bit, table, ...), so the
    # codec is just `public_send(type)`. This is data, not metaprogramming:
    # adding a method = adding a row.
    module Method
      Spec = Data.define(:name, :class_id, :method_id, :fields, :has_content) do
        def has_content? = has_content
      end

      # The decoded result: a method name plus its arguments hash.
      Info = Data.define(:name, :class_id, :method_id, :arguments) do
        def [](key) = arguments[key]
        def has_content? = Method.spec(name).has_content?
      end

      # Defaults let callers omit reserved/derived fields when encoding.
      DEFAULTS = { octet: 0, short: 0, long: 0, longlong: 0, shortstr: "",
                   longstr: "", bit: false, table: {}, timestamp: 0 }.freeze

      # name => [class-id, method-id, [[field, type], ...], has_content]
      # (only the subset bunny exercises through Gate A; more land in M4-M7)
      SPECS = [
        Spec.new(:"connection.start",    10, 10, [[:version_major, :octet], [:version_minor, :octet],
                                                   [:server_properties, :table], [:mechanisms, :longstr],
                                                   [:locales, :longstr]], false),
        Spec.new(:"connection.start_ok", 10, 11, [[:client_properties, :table], [:mechanism, :shortstr],
                                                   [:response, :longstr], [:locale, :shortstr]], false),
        Spec.new(:"connection.tune",     10, 30, [[:channel_max, :short], [:frame_max, :long],
                                                   [:heartbeat, :short]], false),
        Spec.new(:"connection.tune_ok",  10, 31, [[:channel_max, :short], [:frame_max, :long],
                                                   [:heartbeat, :short]], false),
        Spec.new(:"connection.open",     10, 40, [[:virtual_host, :shortstr], [:reserved_1, :shortstr],
                                                   [:reserved_2, :bit]], false),
        Spec.new(:"connection.open_ok",  10, 41, [[:reserved_1, :shortstr]], false),
        Spec.new(:"connection.close",    10, 50, [[:reply_code, :short], [:reply_text, :shortstr],
                                                   [:class_id, :short], [:method_id, :short]], false),
        Spec.new(:"connection.close_ok", 10, 51, [], false),
        Spec.new(:"channel.open",        20, 10, [[:reserved_1, :shortstr]], false),
        Spec.new(:"channel.open_ok",     20, 11, [[:reserved_1, :longstr]], false),
        Spec.new(:"channel.close",       20, 40, [[:reply_code, :short], [:reply_text, :shortstr],
                                                   [:class_id, :short], [:method_id, :short]], false),
        Spec.new(:"channel.close_ok",    20, 41, [], false),

        # --- M4: topology ---
        Spec.new(:"exchange.declare",    40, 10, [[:reserved_1, :short], [:exchange, :shortstr],
                                                   [:type, :shortstr], [:passive, :bit], [:durable, :bit],
                                                   [:auto_delete, :bit], [:internal, :bit], [:nowait, :bit],
                                                   [:arguments, :table]], false),
        Spec.new(:"exchange.declare_ok", 40, 11, [], false),
        Spec.new(:"queue.declare",       50, 10, [[:reserved_1, :short], [:queue, :shortstr],
                                                   [:passive, :bit], [:durable, :bit], [:exclusive, :bit],
                                                   [:auto_delete, :bit], [:nowait, :bit],
                                                   [:arguments, :table]], false),
        Spec.new(:"queue.declare_ok",    50, 11, [[:queue, :shortstr], [:message_count, :long],
                                                   [:consumer_count, :long]], false),
        Spec.new(:"queue.bind",          50, 20, [[:reserved_1, :short], [:queue, :shortstr],
                                                   [:exchange, :shortstr], [:routing_key, :shortstr],
                                                   [:nowait, :bit], [:arguments, :table]], false),
        Spec.new(:"queue.bind_ok",       50, 21, [], false),

        # --- M5: publish (content-bearing) ---
        Spec.new(:"basic.publish",       60, 40, [[:reserved_1, :short], [:exchange, :shortstr],
                                                   [:routing_key, :shortstr], [:mandatory, :bit],
                                                   [:immediate, :bit]], true),

        # --- M6: consume ---
        Spec.new(:"basic.consume",       60, 20, [[:reserved_1, :short], [:queue, :shortstr],
                                                   [:consumer_tag, :shortstr], [:no_local, :bit],
                                                   [:no_ack, :bit], [:exclusive, :bit], [:nowait, :bit],
                                                   [:arguments, :table]], false),
        Spec.new(:"basic.consume_ok",    60, 21, [[:consumer_tag, :shortstr]], false),
        Spec.new(:"basic.cancel",        60, 30, [[:consumer_tag, :shortstr], [:nowait, :bit]], false),
        Spec.new(:"basic.cancel_ok",     60, 31, [[:consumer_tag, :shortstr]], false),
        Spec.new(:"basic.deliver",       60, 60, [[:consumer_tag, :shortstr], [:delivery_tag, :longlong],
                                                   [:redelivered, :bit], [:exchange, :shortstr],
                                                   [:routing_key, :shortstr]], true),
        Spec.new(:"basic.get",           60, 70, [[:reserved_1, :short], [:queue, :shortstr],
                                                   [:no_ack, :bit]], false),
        Spec.new(:"basic.get_ok",        60, 71, [[:delivery_tag, :longlong], [:redelivered, :bit],
                                                   [:exchange, :shortstr], [:routing_key, :shortstr],
                                                   [:message_count, :long]], true),
        Spec.new(:"basic.get_empty",     60, 72, [[:reserved_1, :shortstr]], false),

        # --- M7: acknowledgements + qos ---
        Spec.new(:"basic.qos",           60, 10, [[:prefetch_size, :long], [:prefetch_count, :short],
                                                   [:global, :bit]], false),
        Spec.new(:"basic.qos_ok",        60, 11, [], false),
        Spec.new(:"basic.ack",           60, 80, [[:delivery_tag, :longlong], [:multiple, :bit]], false),
        Spec.new(:"basic.reject",        60, 90, [[:delivery_tag, :longlong], [:requeue, :bit]], false),
        Spec.new(:"basic.nack",          60, 120, [[:delivery_tag, :longlong], [:multiple, :bit],
                                                    [:requeue, :bit]], false)
      ].freeze

      BY_NAME = SPECS.to_h { |s| [s.name, s] }.freeze
      BY_ID   = SPECS.to_h { |s| [[s.class_id, s.method_id], s] }.freeze

      module_function

      def spec(name) = BY_NAME.fetch(name) { raise ArgumentError, "unknown method #{name.inspect}" }

      # name + keyword arguments -> method-frame payload (class-id, method-id, fields).
      def encode(name, **arguments)
        s   = spec(name)
        enc = Encoder.new.short(s.class_id).short(s.method_id)
        s.fields.each { |field, type| enc.public_send(type, arguments.fetch(field) { DEFAULTS.fetch(type) }) }
        enc.to_s
      end

      # method-frame payload -> Info(name, class/method ids, arguments hash).
      def decode(payload)
        dec       = Decoder.new(payload)
        class_id  = dec.short
        method_id = dec.short
        s = BY_ID.fetch([class_id, method_id]) do
          raise DecodeError, format("unknown method class=%d method=%d", class_id, method_id)
        end
        args = s.fields.to_h { |field, type| [field, dec.public_send(type)] }
        Info.new(s.name, class_id, method_id, args)
      end
    end
  end
end
