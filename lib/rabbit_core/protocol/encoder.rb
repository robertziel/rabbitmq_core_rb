# frozen_string_literal: true

module RabbitCore
  module Protocol
    # A sequential writer for AMQP 0-9-1 wire types over Array#pack.
    #
    # All multi-byte integers are big-endian (network order). `bit` fields are
    # accumulated LSB-first and packed into octets, flushing on the next
    # non-bit write or at #to_s — exactly as the AMQP method grammar requires.
    class Encoder
      def initialize
        @buf = String.new(encoding: Encoding::BINARY)
        @bit_buffer = 0
        @bit_count  = 0
      end

      def octet(int)    = append([int].pack("C"))   # uint8
      def short(int)    = append([int].pack("n"))   # uint16 BE
      def long(int)     = append([int].pack("N"))   # uint32 BE
      def longlong(int) = append([int].pack("Q>"))  # uint64 BE
      def timestamp(t)  = longlong(t.respond_to?(:to_i) ? t.to_i : t)

      def shortstr(str)
        s = str.to_s.b
        raise EncodeError, "shortstr exceeds 255 bytes (#{s.bytesize})" if s.bytesize > 255

        append([s.bytesize].pack("C") << s)
      end

      def longstr(str)
        s = str.to_s.b
        append([s.bytesize].pack("N") << s)
      end

      # Accumulate one bit; packed LSB-first into the current octet.
      def bit(flag)
        @bit_buffer |= (1 << @bit_count) if flag
        @bit_count += 1
        flush_bits if @bit_count == 8
        self
      end

      def table(hash) = append(Table.encode(hash))

      # Append already-encoded bytes verbatim (e.g. a method's class/method id).
      def raw(bytes) = append(bytes.b)

      def to_s
        flush_bits
        @buf.dup
      end
      alias_method :to_str, :to_s

      def bytesize
        flush_bits
        @buf.bytesize
      end

      private

      def append(bytes)
        flush_bits
        @buf << bytes
        self
      end

      def flush_bits
        return if @bit_count.zero?

        @buf << [@bit_buffer].pack("C")
        @bit_buffer = 0
        @bit_count  = 0
      end
    end
  end
end
