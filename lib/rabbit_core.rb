# frozen_string_literal: true

# RabbitCore — a from-scratch, single-node AMQP 0-9-1 broker in pure Ruby
# stdlib, built test-first to understand RabbitMQ's core mechanisms.
#
# Lazy-loaded with stdlib `autoload` (no Zeitwerk — pure stdlib constraint).
module RabbitCore
  # Base class for all errors the broker raises deliberately.
  class Error < StandardError; end

  autoload :VERSION,    "rabbit_core/version"
  autoload :Result,       "rabbit_core/result"
  autoload :Binding,      "rabbit_core/binding"
  autoload :Exchange,     "rabbit_core/exchange"
  autoload :Queue,        "rabbit_core/queue"
  autoload :Message,      "rabbit_core/message"
  autoload :TopicMatcher, "rabbit_core/topic_matcher"
  autoload :Broker,       "rabbit_core/broker"
  autoload :Connection, "rabbit_core/connection"
  autoload :Channel,    "rabbit_core/channel"
  autoload :Consumer,   "rabbit_core/consumer"
  autoload :Transport,  "rabbit_core/transport"
  autoload :Server,     "rabbit_core/server"

  # The AMQP 0-9-1 wire protocol: frame framing + typed primitive codec.
  module Protocol
    # Raised when we cannot serialize a value to the wire.
    class EncodeError < RabbitCore::Error; end
    # Raised when incoming bytes are malformed (maps to reply code 501 frame-error).
    class DecodeError < RabbitCore::Error; end
    # Raised when framing is violated (bad type byte or missing 0xCE terminator).
    class FrameError  < RabbitCore::Error; end

    autoload :Constants, "rabbit_core/protocol/constants"
    autoload :Encoder,   "rabbit_core/protocol/encoder"
    autoload :Decoder,   "rabbit_core/protocol/decoder"
    autoload :Table,     "rabbit_core/protocol/table"
    autoload :Frame,     "rabbit_core/protocol/frame"
    autoload :Method,    "rabbit_core/protocol/method"
    autoload :Header,    "rabbit_core/protocol/header"
  end
end
