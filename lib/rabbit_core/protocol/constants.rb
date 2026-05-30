# frozen_string_literal: true

module RabbitCore
  module Protocol
    # Wire constants from the AMQP 0-9-1 spec (amqp0-9-1.xml). These are the
    # fixed magic numbers the protocol is built on.
    module Constants
      # Every frame ends with this byte. Get it wrong and bunny silently hangs.
      FRAME_END       = 0xCE # 206
      FRAME_MIN_SIZE  = 4096
      # The 8-byte preamble bunny sends before any frames: "AMQP" + 0,0,9,1.
      PROTOCOL_HEADER = "AMQP\x00\x00\x09\x01".b.freeze

      # frame type byte <=> name
      FRAME_TYPES = { method: 1, header: 2, body: 3, heartbeat: 8 }.freeze
      FRAME_NAMES = FRAME_TYPES.invert.freeze

      # class-id => class name (the subset bunny exercises)
      CLASSES = { 10 => :connection, 20 => :channel, 40 => :exchange,
                  50 => :queue, 60 => :basic }.freeze

      # AMQP reply codes (channel/connection exceptions).
      module Reply
        SUCCESS             = 200
        CONTENT_TOO_LARGE   = 311
        NO_CONSUMERS        = 313
        CONNECTION_FORCED   = 320
        ACCESS_REFUSED      = 403
        NOT_FOUND           = 404
        RESOURCE_LOCKED     = 405
        PRECONDITION_FAILED = 406
        FRAME_ERROR         = 501
        SYNTAX_ERROR        = 502
        COMMAND_INVALID     = 503
        CHANNEL_ERROR       = 504
        UNEXPECTED_FRAME    = 505
        RESOURCE_ERROR      = 506
        NOT_ALLOWED         = 530
        NOT_IMPLEMENTED     = 540
        INTERNAL_ERROR      = 541
      end
    end
  end
end
