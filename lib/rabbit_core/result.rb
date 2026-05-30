# frozen_string_literal: true

module RabbitCore
  # Result objects for *expected* failures. Broker operations return Ok(value)
  # or Err(code, text); the Err code is an AMQP reply code that the channel
  # turns into a channel/connection exception. Bugs still raise — this is only
  # for outcomes the protocol expects (no such queue, conflicting redeclare...).
  module Result
    Ok = Data.define(:value) do
      def ok?  = true
      def err? = false
    end

    Err = Data.define(:code, :text) do
      def ok?  = false
      def err? = true
    end

    module_function

    def ok(value = nil) = Ok.new(value)
    def err(code, text) = Err.new(code, text)
  end
end
