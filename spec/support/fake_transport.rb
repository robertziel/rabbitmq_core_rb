# frozen_string_literal: true

# A scripted, in-memory Transport for driving Connection through the protocol
# without real sockets. Feed it a preamble + a list of incoming frames; it
# records every frame the connection writes back.
class FakeTransport
  Frame  = RabbitCore::Protocol::Frame
  Method = RabbitCore::Protocol::Method

  attr_reader :written

  def initialize(preamble: RabbitCore::Protocol::Constants::PROTOCOL_HEADER, frames: [])
    @preamble = preamble
    @incoming = frames.dup
    @written  = []
    @closed   = false
  end

  # --- Transport interface used by Connection ---
  def read_preamble       = @preamble
  def read_frame          = @incoming.shift # nil => EOF
  def write_frame(frame)  = (@written << frame)
  def write(bytes)        = (@written << bytes)
  def close               = (@closed = true)
  def closed?             = @closed

  # --- test conveniences ---
  def methods_written
    @written.select { |f| f.is_a?(Frame) && f.method? }.map { |f| Method.decode(f.payload) }
  end

  def method_names = methods_written.map(&:name)

  def feed(*frames) = @incoming.concat(frames)
end
