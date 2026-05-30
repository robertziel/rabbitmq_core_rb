# frozen_string_literal: true

module RabbitCore
  module Protocol
    # A sequential reader for AMQP 0-9-1 wire types. Wraps a binary String and
    # an advancing offset. Mirrors Encoder: big-endian ints, LSB-first bits.
    class Decoder
      attr_reader :offset

      def initialize(data)
        @data    = data.to_s.b
        @offset  = 0
        @bits    = nil # current bit octet being consumed, or nil
        @bit_pos = 0
      end

      def octet    = (reset_bits; read(1).unpack1("C"))
      def short    = (reset_bits; read(2).unpack1("n"))
      def long     = (reset_bits; read(4).unpack1("N"))
      def longlong = (reset_bits; read(8).unpack1("Q>"))
      def timestamp = longlong

      def shortstr = (reset_bits; read(read(1).unpack1("C")))
      def longstr  = (reset_bits; read(read(4).unpack1("N")))

      # Read one bit. Consecutive calls pull successive bits LSB-first from the
      # same octet; any non-bit read resets the cursor to the next octet.
      def bit
        if @bits.nil?
          @bits = read(1).unpack1("C")
          @bit_pos = 0
        end
        flag = @bits[@bit_pos] == 1
        @bit_pos += 1
        @bits = nil if @bit_pos == 8
        flag
      end

      def table
        reset_bits
        Table.decode_from(self)
      end

      # Low-level: read exactly n bytes, advancing the offset.
      def read(n)
        raise DecodeError, "unexpected EOF (wanted #{n} bytes at #{@offset}/#{@data.bytesize})" if @offset + n > @data.bytesize

        slice = @data.byteslice(@offset, n)
        @offset += n
        slice
      end

      def rest  = @data.byteslice(@offset..) || "".b
      def eof?  = @offset >= @data.bytesize

      private

      def reset_bits
        @bits = nil
        @bit_pos = 0
      end
    end
  end
end
