# frozen_string_literal: true

module RabbitCore
  module Protocol
    # AMQP field tables — the nested key/value maps in Connection.Start
    # peer-properties and in *.Declare arguments. This is a notorious
    # silent-failure zone: a single wrong byte and bunny closes the connection
    # with no useful error.
    #
    # Layout: uint32 byte-length of the body, then a sequence of entries.
    # Entry: 1-byte key length, key bytes, 1-byte type tag, then the value.
    # We implement RabbitMQ's field-table type set (the one amq-protocol uses),
    # which differs from the original 0-9-1 grammar.
    module Table
      extend self

      def encode(hash)
        body = String.new(encoding: Encoding::BINARY)
        (hash || {}).each do |key, value|
          k = key.to_s.b
          raise EncodeError, "table key exceeds 255 bytes: #{k.inspect}" if k.bytesize > 255

          body << [k.bytesize].pack("C") << k
          body << encode_value(value)
        end
        [body.bytesize].pack("N") << body
      end

      def decode(string)
        decode_from(Decoder.new(string))
      end

      # Decode a table at the decoder's current offset, advancing it past the
      # whole table (used for both top-level tables and nested 'F' values).
      def decode_from(decoder)
        fields = {}
        bounded(decoder) { fields[decode_key(decoder)] = decode_value(decoder) }
        fields
      end

      # Encode a single field value: type tag byte + payload.
      def encode_value(value)
        case value
        when String  then "S".b << [value.b.bytesize].pack("N") << value.b
        when Symbol  then encode_value(value.to_s)
        when true    then "t\x01".b
        when false   then "t\x00".b
        when Integer then "l".b << [value].pack("q>")  # signed int64
        when Float   then "d".b << [value].pack("G")   # float64 BE
        when nil     then "V".b                        # void
        when Time    then "T".b << [value.to_i].pack("q>")
        when Hash    then "F".b << encode(value)        # nested table
        when Array   then "A".b << encode_array(value)
        else raise EncodeError, "unsupported table value #{value.class}: #{value.inspect}"
        end
      end

      private

      def encode_array(array)
        body = String.new(encoding: Encoding::BINARY)
        array.each { |v| body << encode_value(v) }
        [body.bytesize].pack("N") << body
      end

      def decode_key(decoder)
        decoder.read(decoder.read(1).unpack1("C"))
      end

      def decode_value(decoder)
        case decoder.read(1)
        when "S", "x" then decoder.longstr                # long string / byte array
        when "t"      then decoder.read(1) != "\x00".b    # boolean
        when "b"      then decoder.read(1).unpack1("c")   # signed int8
        when "B"      then decoder.read(1).unpack1("C")   # unsigned int8
        when "s"      then decoder.read(2).unpack1("s>")  # signed int16
        when "u"      then decoder.read(2).unpack1("n")   # unsigned int16
        when "I"      then decoder.read(4).unpack1("l>")  # signed int32 (server-sent)
        when "i"      then decoder.read(4).unpack1("N")   # unsigned int32
        when "l"      then decoder.read(8).unpack1("q>")  # signed int64
        when "f"      then decoder.read(4).unpack1("g")   # float32 BE
        when "d"      then decoder.read(8).unpack1("G")   # float64 BE
        when "T"      then decoder.read(8).unpack1("q>")  # timestamp (epoch seconds)
        when "V"      then nil                            # void
        when "F"      then decode_from(decoder)           # nested table
        when "A"      then decode_array(decoder)          # array
        when "D"      then decode_decimal(decoder)        # decimal
        else raise DecodeError, "unknown field-table type tag"
        end
      end

      def decode_array(decoder)
        items = []
        bounded(decoder) { items << decode_value(decoder) }
        items
      end

      # Read a uint32 byte-length, then yield until that many bytes are consumed.
      # The single home of table/array boundary math — the silent-failure zone.
      def bounded(decoder)
        length = decoder.long # counts only the body that follows
        stop   = decoder.offset + length
        yield while decoder.offset < stop
      end

      def decode_decimal(decoder)
        scale = decoder.read(1).unpack1("C")
        decoder.read(4).unpack1("l>") / (10.0**scale)
      end
    end
  end
end
