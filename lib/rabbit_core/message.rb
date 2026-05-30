# frozen_string_literal: true

module RabbitCore
  # An immutable message as it travels through the broker: where it was
  # published (exchange + routing key), its content header properties, and its
  # reassembled body. Delivery-time concerns (delivery tag, redelivered flag)
  # are layered on at consume time (M6/M7), not stored here.
  Message = Data.define(:exchange, :routing_key, :properties, :body) do
    def persistent? = properties[:delivery_mode] == 2
  end
end
