# frozen_string_literal: true

# M4 check: a real bunny client declares a topic exchange, queues and a
# binding against RabbitCore.  ruby -Ilib acceptance/topology_check.rb
require "rabbit_core"
require "bunny"

server = RabbitCore::Server.new(host: "127.0.0.1", port: 0, logger: ->(m) { warn("  broker> #{m}") })
server.listen
Thread.new { server.run }

conn = Bunny.new(host: "127.0.0.1", port: server.port, automatically_recover: false)
conn.start
ch = conn.create_channel

x = ch.topic("events", durable: true)
q = ch.queue("tasks", durable: true)
q.bind(x, routing_key: "task.*")
gen = ch.queue("", exclusive: true)

puts "\nexchange declared: #{x.name.inspect} (#{x.type})"
puts "queue declared:    #{q.name.inspect}"
puts "server-named queue: #{gen.name.inspect}"
puts "bound #{q.name.inspect} -> #{x.name.inspect} on 'task.*'"
puts "\n== M4 topology OK ==" if x.name == "events" && q.name == "tasks" && gen.name.start_with?("amq.gen-")

conn.close
server.stop
