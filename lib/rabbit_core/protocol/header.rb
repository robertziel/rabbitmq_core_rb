# frozen_string_literal: true

module RabbitCore
  module Protocol
    # The content header frame carried by content-bearing methods (basic.*).
    # Layout: class-id (short), weight (short, 0), body-size (longlong), a
    # property-flags short, then each *present* property's value in order.
    #
    # The flag for property i is (1 << (15 - i)) — MSB first, content_type at
    # bit 15. Basic's 14 properties fit a single flags short, so we do not
    # implement the continuation-flag chain (bit 0), which RabbitMQ never sets
    # for the Basic class.
    module Header
      BASIC_CLASS_ID = 60

      # canonical order + wire type (type symbols are Encoder/Decoder methods)
      PROPERTIES = [
        [:content_type, :shortstr], [:content_encoding, :shortstr], [:headers, :table],
        [:delivery_mode, :octet], [:priority, :octet], [:correlation_id, :shortstr],
        [:reply_to, :shortstr], [:expiration, :shortstr], [:message_id, :shortstr],
        [:timestamp, :timestamp], [:type, :shortstr], [:user_id, :shortstr],
        [:app_id, :shortstr], [:cluster_id, :shortstr]
      ].freeze

      module_function

      def encode(body_size, properties)
        properties ||= {}
        flags  = 0
        values = Encoder.new
        PROPERTIES.each_with_index do |(name, type), i|
          value = properties[name]
          next if value.nil?

          flags |= (1 << (15 - i))
          values.public_send(type, value)
        end
        Encoder.new.short(BASIC_CLASS_ID).short(0).longlong(body_size).short(flags)
               .raw(values.to_s).to_s
      end

      def decode(payload)
        dec = Decoder.new(payload)
        dec.short # class-id (60)
        dec.short # weight (0, unused)
        body_size = dec.longlong
        flags     = dec.short

        properties = {}
        PROPERTIES.each_with_index do |(name, type), i|
          properties[name] = dec.public_send(type) unless (flags & (1 << (15 - i))).zero?
        end
        [body_size, properties]
      end
    end
  end
end
