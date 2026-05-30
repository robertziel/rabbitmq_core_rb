# frozen_string_literal: true

module RabbitCore
  module Protocol
    # An AMQP 0-9-1 frame: an immutable value object carrying a type, a channel
    # number, and a raw payload. Framing is identical for all four types:
    #
    #   +------+-----------+-----------+ +-----------+ +-----------+
    #   | type | channel   |   size    | |  payload  | | frame-end |
    #   | 1 B  |   2 B     |   4 B     | |  size B   | |  0xCE     |
    #   +------+-----------+-----------+ +-----------+ +-----------+
    #
    # The trailing 0xCE is mandatory; a wrong terminator is a fatal frame error.
    Frame = Data.define(:type, :channel, :payload) do
      HEADER_SIZE = 7 # 1 type + 2 channel + 4 size

      class << self
        def method_frame(channel, payload) = new(:method, channel, payload.b)
        def header(channel, payload)        = new(:header, channel, payload.b)
        def body(channel, payload)          = new(:body, channel, payload.b)
        def heartbeat(channel = 0)          = new(:heartbeat, channel, "".b)

        # Incrementally parse one frame from the front of +buffer+.
        # Returns [frame, remaining_bytes], or nil if more bytes are needed.
        # Raises FrameError on an invalid type byte or a bad terminator.
        def parse(buffer)
          buffer = buffer.b
          return nil if buffer.bytesize < HEADER_SIZE

          type_id, channel, size = buffer.unpack("CnN")
          name = Constants::FRAME_NAMES[type_id] or raise FrameError, "unknown frame type byte #{type_id}"
          return nil if buffer.bytesize < HEADER_SIZE + size + 1

          payload = buffer.byteslice(HEADER_SIZE, size)
          assert_frame_end!(buffer.getbyte(HEADER_SIZE + size))
          [new(name, channel, payload), buffer.byteslice((HEADER_SIZE + size + 1)..) || "".b]
        end

        # Read exactly one frame from a blocking IO. Returns nil at clean EOF.
        def read(io)
          header = io.read(HEADER_SIZE)
          return nil if header.nil? || header.empty?
          raise FrameError, "truncated frame header" if header.bytesize < HEADER_SIZE

          type_id, channel, size = header.unpack("CnN")
          name = Constants::FRAME_NAMES[type_id] or raise FrameError, "unknown frame type byte #{type_id}"

          payload = size.zero? ? "".b : io.read(size)
          raise FrameError, "truncated frame payload" if payload.nil? || payload.bytesize < size

          terminator = io.read(1)
          assert_frame_end!(terminator&.getbyte(0))
          new(name, channel, payload)
        end

        private

        def assert_frame_end!(byte)
          return if byte == Constants::FRAME_END

          raise FrameError, format("expected frame-end 0xCE, got %s", byte.nil? ? "EOF" : "0x%02X" % byte)
        end
      end

      def encode
        type_id = Constants::FRAME_TYPES[type] or raise FrameError, "unknown frame type #{type.inspect}"
        [type_id, channel, payload.bytesize].pack("CnN") << payload.b << Constants::FRAME_END.chr
      end

      def method?    = type == :method
      def header?    = type == :header
      def body?      = type == :body
      def heartbeat? = type == :heartbeat
    end
  end
end
