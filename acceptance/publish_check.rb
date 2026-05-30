# frozen_string_literal: true

# M5 check: bunny publishes across routing keys; we confirm topic routing by
# reading each queue's message_count via a passive re-declare.
#   ruby -Ilib acceptance/publish_check.rb
require "rabbit_core"
require "bunny"

server = RabbitCore::Server.new(host: "127.0.0.1", port: 0, logger: ->(_m) {})
server.listen
Thread.new { server.run }

conn = Bunny.new(host: "127.0.0.1", port: server.port, automatically_recover: false)
conn.start
ch = conn.create_channel

x   = ch.topic("logs")
all = ch.queue("all").bind(x, routing_key: "#")
ker = ch.queue("kern").bind(x, routing_key: "kern.*")

keys = %w[kern.info kern.crit auth.info cron.warn]
keys.each { |k| x.publish("msg for #{k}", routing_key: k) }
puts "published #{keys.size} messages: #{keys.join(', ')}"

# passive re-declare returns the server-side message count
all_count = ch.queue("all", passive: true).message_count
ker_count = ch.queue("kern", passive: true).message_count
puts "queue 'all'  (# binding)     -> #{all_count} messages"
puts "queue 'kern' (kern.* binding) -> #{ker_count} messages"

ok = all_count == 4 && ker_count == 2
puts(ok ? "\n== M5 publish + topic routing OK ==" : "\n!! routing MISMATCH")

conn.close
server.stop
