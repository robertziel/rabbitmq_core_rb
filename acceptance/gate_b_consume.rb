# frozen_string_literal: true

# GATE B — a real bunny client publishes, then receives the same message two
# ways: basic.get (pull) and a basic.consume subscriber (push).
#   ruby -Ilib acceptance/gate_b_consume.rb

require "rabbit_core"
require "bunny"
require "timeout"

logger = ->(m) { warn("  broker> #{m}") }
server = RabbitCore::Server.new(host: "127.0.0.1", port: 0, logger: logger)
server.listen
Thread.new { server.run }

conn = Bunny.new(host: "127.0.0.1", port: server.port, automatically_recover: false)
conn.start
ch = conn.create_channel
ex = ch.topic("ex")

pull = ch.queue("pull").bind(ex, routing_key: "demo.get")
push = ch.queue("push").bind(ex, routing_key: "demo.push")

puts "\n--- basic.get (pull) ---"
ex.publish("hello-via-get", routing_key: "demo.get")
sleep 0.05
_di, _props, got_body = ch.basic_get("pull", manual_ack: false)
puts "bunny basic_get received: #{got_body.inspect}"

puts "\n--- basic.consume (push) ---"
inbox = Thread::Queue.new
push.subscribe(manual_ack: false) { |_di, _props, body| inbox << body }
ex.publish("hello-via-consume", routing_key: "demo.push")
pushed_body = Timeout.timeout(5) { inbox.pop }
puts "bunny subscriber received: #{pushed_body.inspect}"

ok = got_body == "hello-via-get" && pushed_body == "hello-via-consume"
puts(ok ? "\n== Gate B PASSED ==" : "\n!! Gate B FAILED")

conn.close
server.stop
