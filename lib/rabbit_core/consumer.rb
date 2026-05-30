# frozen_string_literal: true

module RabbitCore
  # A push subscription: a consumer tag bound to a channel and a queue. Tracks
  # its prefetch limit and how many deliveries are currently outstanding
  # (delivered but unacknowledged) so the queue can stop feeding a consumer
  # that has hit its limit. Prefetch is ignored for auto-ack (no_ack) consumers
  # — there are no acks to gate on. All counters mutate under the Broker monitor.
  class Consumer
    attr_reader :tag, :channel, :queue, :no_ack, :prefetch, :outstanding

    def initialize(tag:, channel:, queue:, no_ack:, prefetch: 0)
      @tag         = tag
      @channel     = channel
      @queue       = queue
      @no_ack      = no_ack
      @prefetch    = prefetch # 0 => unlimited
      @outstanding = 0
    end

    def available? = no_ack || prefetch.zero? || @outstanding < prefetch
    def took!      = (@outstanding += 1 unless no_ack)
    def released!  = (@outstanding -= 1 if @outstanding.positive?)

    def deliver(message, redelivered: false) = @channel.deliver_to_consumer(self, message, redelivered:)
  end
end
