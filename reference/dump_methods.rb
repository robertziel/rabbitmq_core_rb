# frozen_string_literal: true

# Out-of-band: dump the method-frame PAYLOADS (class-id + method-id + args)
# bunny sends, as hex, to use as golden fixtures for the method codec.
# Run: ruby reference/dump_methods.rb   (NOT under bundler)

require "amq/protocol"
P = AMQ::Protocol

def hx(label, bytes) = puts(format("%-26s %s", label, bytes.b.unpack1("H*").scan(/../).join(" ")))

# --- methods the BROKER decodes (bunny -> broker): dump payload bytes ---
hx "start_ok", P::Connection::StartOk.encode(
  { product: "Bunny", platform: "ruby" }, "PLAIN", "\x00guest\x00guest", "en_GB"
).payload
hx "tune_ok",       P::Connection::TuneOk.encode(2047, 131072, 0).payload
hx "conn_open",     P::Connection::Open.encode("/").payload
hx "channel_open",  P::Channel::Open.encode(1, "").payload
hx "channel_close", P::Channel::Close.encode(1, 200, "OK", 0, 0).payload
hx "conn_close",    P::Connection::Close.encode(200, "bye", 0, 0).payload

# --- methods the BROKER encodes (broker -> bunny): oracle round-trip ---
# Build the payload the way the broker will, decode with amq-protocol, print fields.
puts "--- oracle round-trips (broker-encoded -> amq-protocol decode) ---"

tune_payload = [10, 30].pack("n2") + [2047].pack("n") + [131072].pack("N") + [0].pack("n")
t = P::Connection::Tune.decode(tune_payload[4..])
puts "Tune    -> channel_max=#{t.channel_max} frame_max=#{t.frame_max} heartbeat=#{t.heartbeat}"

openok_payload = [10, 41].pack("n2") + "".bytesize.chr + "" # reserved shortstr ""
o = P::Connection::OpenOk.decode(openok_payload[4..])
puts "OpenOk  -> known_hosts=#{o.known_hosts.inspect}"

chopenok_payload = [20, 11].pack("n2") + [0].pack("N") # reserved longstr ""
c = P::Channel::OpenOk.decode(chopenok_payload[4..])
puts "ChOpenOk-> channel_id=#{c.channel_id.inspect}"

puts "--- M4 topology payloads (bunny -> broker) ---"
hx "exchange_declare", P::Exchange::Declare.encode(1, "events", "topic", false, true, false, false, false, {}).payload
hx "queue_declare",    P::Queue::Declare.encode(1, "tasks", false, true, false, false, false, {}).payload
hx "queue_declare_srv",P::Queue::Declare.encode(1, "", false, false, true, true, false, {}).payload
hx "queue_bind",       P::Queue::Bind.encode(1, "tasks", "events", "task.*", false, {}).payload
# queue.declare-ok the broker sends back -> oracle decode
dok = [50, 11].pack("n2") + "tasks".bytesize.chr + "tasks" + [3].pack("N") + [0].pack("N")
d = P::Queue::DeclareOk.decode(dok[4..])
puts "DeclareOk -> queue=#{d.queue.inspect} messages=#{d.message_count} consumers=#{d.consumer_count}"
