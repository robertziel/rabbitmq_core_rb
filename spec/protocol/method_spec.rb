# frozen_string_literal: true

# The method layer: (class-id, method-id) + a typed field list <-> a name and
# an arguments hash. Driven by a declarative spec table, verified against the
# exact method payloads bunny sends (captured in reference/dump_methods.rb).
RSpec.describe RabbitCore::Protocol::Method do
  M = RabbitCore::Protocol::Method

  describe ".decode" do
    it "identifies connection.tune-ok and its arguments" do
      m = M.decode(bytes("00 0a 00 1f 07 ff 00 02 00 00 00 00"))
      expect(m.name).to eq :"connection.tune_ok"
      expect(m.arguments).to eq(channel_max: 2047, frame_max: 131072, heartbeat: 0)
    end

    it "decodes the real connection.start-ok bunny sends, table and all" do
      m = M.decode(bytes(
        "00 0a 00 0b 00 00 00 24 07 70 72 6f 64 75 63 74 53 00 00 00 05 42 75 6e 6e 79 " \
        "08 70 6c 61 74 66 6f 72 6d 53 00 00 00 04 72 75 62 79 " \
        "05 50 4c 41 49 4e 00 00 00 0c 00 67 75 65 73 74 00 67 75 65 73 74 05 65 6e 5f 47 42"
      ))
      expect(m.name).to eq :"connection.start_ok"
      expect(m.arguments[:mechanism]).to eq "PLAIN"
      expect(m.arguments[:response]).to eq "\x00guest\x00guest"
      expect(m.arguments[:locale]).to eq "en_GB"
      expect(m.arguments[:client_properties]).to include("product" => "Bunny", "platform" => "ruby")
    end

    it "decodes connection.open with its bit field" do
      m = M.decode(bytes("00 0a 00 28 01 2f 00 00"))
      expect(m.name).to eq :"connection.open"
      expect(m.arguments[:virtual_host]).to eq "/"
      expect(m.arguments[:reserved_2]).to be false
    end

    it "decodes channel.open" do
      expect(M.decode(bytes("00 14 00 0a 00")).name).to eq :"channel.open"
    end

    it "decodes channel.close reply code and text" do
      m = M.decode(bytes("00 14 00 28 00 c8 02 4f 4b 00 00 00 00"))
      expect(m.name).to eq :"channel.close"
      expect(m.arguments).to include(reply_code: 200, reply_text: "OK")
    end

    it "raises for an unknown (class-id, method-id)" do
      expect { M.decode(bytes("00 63 00 63")) }.to raise_error(RabbitCore::Protocol::DecodeError)
    end
  end

  describe ".encode" do
    it "encodes connection.tune byte-for-byte" do
      payload = M.encode(:"connection.tune", channel_max: 2047, frame_max: 131072, heartbeat: 0)
      expect(payload).to eq bytes("00 0a 00 1e 07 ff 00 02 00 00 00 00")
    end

    it "encodes connection.open-ok, defaulting the reserved shortstr to empty" do
      expect(M.encode(:"connection.open_ok")).to eq bytes("00 0a 00 29 00")
    end

    it "encodes channel.open-ok, defaulting the reserved longstr to empty" do
      expect(M.encode(:"channel.open_ok")).to eq bytes("00 14 00 0b 00 00 00 00")
    end

    it "encodes connection.start (server -> client) with octet/octet/table/longstr/longstr" do
      payload = M.encode(:"connection.start",
                         version_major: 0, version_minor: 9,
                         server_properties: { "product" => "RabbitCore" },
                         mechanisms: "PLAIN", locales: "en_US")
      m = M.decode(payload) # round-trips through our own codec
      expect(m.name).to eq :"connection.start"
      expect(m.arguments).to include(version_major: 0, version_minor: 9, mechanisms: "PLAIN", locales: "en_US")
      expect(m.arguments[:server_properties]).to eq("product" => "RabbitCore")
    end
  end

  it "round-trips connection.close through encode/decode" do
    payload = M.encode(:"connection.close", reply_code: 320, reply_text: "shutdown", class_id: 0, method_id: 0)
    expect(M.decode(payload).arguments).to include(reply_code: 320, reply_text: "shutdown")
  end

  describe "topology methods (M4)" do
    it "decodes the exact exchange.declare bunny sends for a durable topic exchange" do
      m = M.decode(bytes("00 28 00 0a 00 00 06 65 76 65 6e 74 73 05 74 6f 70 69 63 02 00 00 00 00"))
      expect(m.name).to eq :"exchange.declare"
      expect(m.arguments).to include(exchange: "events", type: "topic",
                                     passive: false, durable: true, auto_delete: false,
                                     internal: false, nowait: false, arguments: {})
    end

    it "decodes the 5-bit flags of a server-named, exclusive, auto-delete queue.declare" do
      m = M.decode(bytes("00 32 00 0a 00 00 00 0c 00 00 00 00")) # bits 0x0c = exclusive|auto_delete
      expect(m.name).to eq :"queue.declare"
      expect(m.arguments).to include(queue: "", passive: false, durable: false,
                                     exclusive: true, auto_delete: true, nowait: false)
    end

    it "decodes queue.bind with its routing key" do
      m = M.decode(bytes("00 32 00 14 00 00 05 74 61 73 6b 73 06 65 76 65 6e 74 73 06 74 61 73 6b 2e 2a 00 00 00 00 00"))
      expect(m.name).to eq :"queue.bind"
      expect(m.arguments).to include(queue: "tasks", exchange: "events", routing_key: "task.*")
    end

    it "encodes queue.declare-ok with name, message and consumer counts" do
      payload = M.encode(:"queue.declare_ok", queue: "tasks", message_count: 3, consumer_count: 0)
      expect(payload).to eq bytes("00 32 00 0b 05 74 61 73 6b 73 00 00 00 03 00 00 00 00")
    end
  end
end
