# frozen_string_literal: true

module RabbitCore
  # A binding's identity: which queue, under which routing key/pattern, with
  # which arguments. An immutable value object — value equality lets the
  # exchange dedupe repeated binds for free.
  Binding = Data.define(:queue, :routing_key, :arguments)
end
