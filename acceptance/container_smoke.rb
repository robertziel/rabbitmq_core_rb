# frozen_string_literal: true

# Smoke test against a RUNNING broker (the container).  HOST/PORT via env.
#   ruby acceptance/container_smoke.rb
require "bunny"
require "timeout"

host = ENV.fetch("RABBIT_HOST", "localhost")
port = Integer(ENV.fetch("RABBIT_PORT", "5672"))

conn = Bunny.new(host: host, port: port, automatically_recover: false)
conn.start
puts "connected to #{host}:#{port} (open=#{conn.open?})"

ch = conn.create_channel
ch.prefetch(5)
x  = ch.topic("smoke.events")
q  = ch.queue("smoke.q", durable: true).bind(x, routing_key: "smoke.*")

x.publish("hello-container", routing_key: "smoke.test", persistent: true)

inbox = Thread::Queue.new
q.subscribe(manual_ack: true) { |di, _p, body| inbox << [di, body] }
di, body = Timeout.timeout(5) { inbox.pop }
ch.ack(di.delivery_tag)

puts "received #{body.inspect} (redelivered=#{di.redelivered})"
puts(body == "hello-container" ? "== container smoke OK ==" : "!! FAILED")

conn.close
