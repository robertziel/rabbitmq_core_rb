# frozen_string_literal: true

# Out-of-band: dump content-header payloads + a full basic.publish frameset.
#   ruby reference/dump_content.rb
require "amq/protocol"
P = AMQ::Protocol

def hx(label, bytes) = puts(format("%-22s %s", label, bytes.b.unpack1("H*").scan(/../).join(" ")))

# Content header payload: class(60) weight(0) body_size flags + present props
hx "hdr ct+dm",    P::Basic.encode_properties(5, content_type: "text/plain", delivery_mode: 2)
hx "hdr empty",    P::Basic.encode_properties(0, {})
hx "hdr ct only",  P::Basic.encode_properties(11, content_type: "application/json")

# Full basic.publish frameset bunny emits (method + header + body)
frames = P::Basic::Publish.encode(1, "hello", { content_type: "text/plain", delivery_mode: 2 },
                                  "events", "task.created", false, false, 131_072)
frames.each_with_index do |f, i|
  hx "publish frame #{i} (#{f.class.name.split('::').last})", f.encode
end
