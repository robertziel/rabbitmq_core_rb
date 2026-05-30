# frozen_string_literal: true

# The content header frame: class-id, weight, body-size, a property-flags
# short (one bit per present property, MSB-first), then the present property
# values in canonical order. Verified against amq-protocol's encode_properties.
RSpec.describe RabbitCore::Protocol::Header do
  H = RabbitCore::Protocol::Header

  describe ".encode" do
    it "encodes content-type + delivery-mode (flags 0x9000) byte-for-byte" do
      payload = H.encode(5, content_type: "text/plain", delivery_mode: 2)
      expect(payload).to eq bytes("00 3c 00 00 00 00 00 00 00 00 00 05 90 00 0a 74 65 78 74 2f 70 6c 61 69 6e 02")
    end

    it "encodes an empty property set (flags 0x0000)" do
      expect(H.encode(0, {})).to eq bytes("00 3c 00 00 00 00 00 00 00 00 00 00 00 00")
    end

    it "omits nil-valued properties from the flags and body" do
      # only content_type present -> flags 0x8000
      expect(H.encode(11, content_type: "application/json", delivery_mode: nil))
        .to eq bytes("00 3c 00 00 00 00 00 00 00 00 00 0b 80 00 10 61 70 70 6c 69 63 61 74 69 6f 6e 2f 6a 73 6f 6e")
    end
  end

  describe ".decode" do
    it "recovers body size and properties" do
      payload = bytes("00 3c 00 00 00 00 00 00 00 00 00 05 90 00 0a 74 65 78 74 2f 70 6c 61 69 6e 02")
      body_size, props = H.decode(payload)
      expect(body_size).to eq 5
      expect(props).to eq(content_type: "text/plain", delivery_mode: 2)
    end

    it "round-trips a rich property set including a headers table and timestamp" do
      props = { content_type: "application/json", content_encoding: "utf-8",
                headers: { "x-retry" => 3, "trace" => true }, delivery_mode: 2,
                priority: 5, correlation_id: "abc", reply_to: "rpc", message_id: "m-1",
                timestamp: 1_700_000_000, type: "event", app_id: "tester" }
      body_size, decoded = H.decode(H.encode(42, props))
      expect(body_size).to eq 42
      expect(decoded).to eq props
    end
  end
end
