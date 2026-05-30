# frozen_string_literal: true

module RabbitCore
  # Adapts a binary byte-stream IO (a TCP socket) to the frame interface the
  # Connection state machine drives. The only place that touches raw IO.
  class Transport
    PREAMBLE_SIZE = 8

    def initialize(io)
      @io = io
      @io.binmode if @io.respond_to?(:binmode)
    end

    # The 8-byte "AMQP\x00\x00\x09\x01" header the client sends first.
    def read_preamble = @io.read(PREAMBLE_SIZE)

    # Next frame, or nil at EOF. Raises Protocol::FrameError on a bad frame.
    def read_frame = Protocol::Frame.read(@io)

    def write_frame(frame) = write(frame.encode)

    def write(bytes)
      @io.write(bytes)
      @io.flush if @io.respond_to?(:flush)
      self
    end

    def close
      @io.close unless @io.closed?
    rescue IOError
      # already closed by the peer; nothing to do
    end

    def closed? = @io.closed?
  end
end
