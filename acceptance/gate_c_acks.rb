# frozen_string_literal: true

# GATE C — a real bunny manual-ack consumer with prefetch=1 consumes and acks
# one message, leaves a second unacked, then disconnects. The unacked message
# must be requeued and redelivered (redelivered=true) to a fresh connection.
#   ruby -Ilib acceptance/gate_c_acks.rb

require "rabbit_core"
require "bunny"
require "timeout"

log = ->(m) { warn("  broker> #{m}") if m =~ /basic\.(ack|nack|consume|deliver|get|qos)|requeue|unacked/ }
server = RabbitCore::Server.new(host: "127.0.0.1", port: 0, logger: log)
server.listen
Thread.new { server.run }
port = server.port

# --- Connection 1: prefetch 1, manual ack; ack m1, leave m2 unacked ---
conn1 = Bunny.new(host: "127.0.0.1", port: port, automatically_recover: false)
conn1.start
ch1 = conn1.create_channel
ch1.prefetch(1)
q1 = ch1.queue("work", durable: true)
q1.publish("m1")
q1.publish("m2")

inbox = Thread::Queue.new
q1.subscribe(manual_ack: true) do |di, _props, body|
  inbox << body
  ch1.ack(di.delivery_tag) if body == "m1" # ack m1 only; m2 stays unacked
end

got = Timeout.timeout(5) { [inbox.pop, inbox.pop] } # prefetch=1 refills after the m1 ack
puts "consumer 1 received: #{got.inspect} (acked only m1)"
conn1.close # disconnect with m2 unacknowledged -> must be requeued
puts "connection 1 closed with m2 unacked\n\n"

# --- Connection 2: should receive the redelivered m2 ---
conn2 = Bunny.new(host: "127.0.0.1", port: port, automatically_recover: false)
conn2.start
ch2 = conn2.create_channel
di, _props, body = nil
Timeout.timeout(5) do
  loop do
    di, _props, body = ch2.basic_get("work", manual_ack: true)
    break if di
    sleep 0.05
  end
end
ch2.ack(di.delivery_tag)
puts "consumer 2 basic_get received: #{body.inspect}, redelivered=#{di.redelivered}"

ok = got == %w[m1 m2] && body == "m2" && di.redelivered == true
puts(ok ? "\n== Gate C PASSED ==" : "\n!! Gate C FAILED")

conn2.close
server.stop
