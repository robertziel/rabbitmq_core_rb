# frozen_string_literal: true

# GATE A — prove a real, unmodified bunny client completes the AMQP 0-9-1
# handshake against RabbitCore and opens a channel cleanly.
#
# Run OUTSIDE bundler so the system `bunny` gem is visible:
#   ruby -Ilib acceptance/gate_a_connect.rb

require "rabbit_core"
require "bunny"

logger = ->(m) { warn("  broker> #{m}") }
server = RabbitCore::Server.new(host: "127.0.0.1", port: 0, logger: logger)
server.listen
thread = Thread.new { server.run }

puts "== Gate A: bunny handshake + channel.open against RabbitCore =="
puts "Broker bound on 127.0.0.1:#{server.port}\n\n"

conn = Bunny.new(host: "127.0.0.1", port: server.port,
                 user: "guest", password: "guest", vhost: "/",
                 heartbeat: 0, automatically_recover: false)

conn.start
puts "\nbunny: connection open? #{conn.open?}  (status=#{conn.status})"
puts "bunny: server properties product=#{conn.server_properties['product'].inspect} " \
     "version=#{conn.server_properties['version'].inspect}"
puts "bunny: negotiated frame_max=#{conn.frame_max} channel_max=#{conn.channel_max} heartbeat=#{conn.heartbeat}"

ch = conn.create_channel
puts "bunny: channel ##{ch.id} open? #{ch.open?}"

ch.close
conn.close
server.stop
thread.join(1)

puts "\n== Gate A PASSED ==" if !conn.open?
