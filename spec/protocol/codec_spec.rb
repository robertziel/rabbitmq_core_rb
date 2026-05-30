# frozen_string_literal: true

# AMQP 0-9-1 primitive wire types + the field table, verified byte-for-byte
# against fixtures captured from amq-protocol (the serializer bunny uses).
RSpec.describe "RabbitCore::Protocol codec" do
  Encoder = RabbitCore::Protocol::Encoder
  Decoder = RabbitCore::Protocol::Decoder
  Table   = RabbitCore::Protocol::Table

  describe Encoder do
    it("writes an octet (uint8)")       { expect(Encoder.new.octet(206).to_s).to eq bytes("ce") }
    it("writes a short (uint16 BE)")    { expect(Encoder.new.short(2047).to_s).to eq bytes("07 ff") }
    it("writes a long (uint32 BE)")     { expect(Encoder.new.long(131072).to_s).to eq bytes("00 02 00 00") }
    it("writes a longlong (uint64 BE)") { expect(Encoder.new.longlong(5).to_s).to eq bytes("00 00 00 00 00 00 00 05") }

    it "writes a shortstr (1-byte length prefix)" do
      expect(Encoder.new.shortstr("PLAIN").to_s).to eq bytes("05 50 4c 41 49 4e")
    end

    it "writes a longstr (4-byte length prefix)" do
      expect(Encoder.new.longstr("en_GB").to_s).to eq bytes("00 00 00 05 65 6e 5f 47 42")
    end

    it "rejects a shortstr longer than 255 bytes" do
      expect { Encoder.new.shortstr("x" * 256) }.to raise_error(RabbitCore::Protocol::EncodeError)
    end

    it "packs consecutive bits LSB-first into one octet" do
      # false,true,false,true -> 0b1010 = 0x0a
      expect(Encoder.new.bit(false).bit(true).bit(false).bit(true).to_s).to eq bytes("0a")
    end

    it "flushes a partial bit octet when a non-bit field follows" do
      # one bit (true) -> 0x01, then octet 0xff
      expect(Encoder.new.bit(true).octet(255).to_s).to eq bytes("01 ff")
    end

    it "starts a fresh octet after 8 bits" do
      enc = Encoder.new
      8.times { enc.bit(true) } # 0xff
      enc.bit(true)             # 0x01 in a new octet
      expect(enc.to_s).to eq bytes("ff 01")
    end
  end

  describe Decoder do
    it "reads primitives back in order" do
      dec = Decoder.new(bytes("ce 07 ff 00 02 00 00"))
      expect(dec.octet).to eq 206
      expect(dec.short).to eq 2047
      expect(dec.long).to eq 131072
      expect(dec.eof?).to be true
    end

    it "reads a shortstr and a longstr" do
      dec = Decoder.new(bytes("05 50 4c 41 49 4e 00 00 00 05 65 6e 5f 47 42"))
      expect(dec.shortstr).to eq "PLAIN"
      expect(dec.longstr).to eq "en_GB"
    end

    it "reads consecutive bits LSB-first" do
      dec = Decoder.new(bytes("0a"))
      expect([dec.bit, dec.bit, dec.bit, dec.bit]).to eq [false, true, false, true]
    end

    it "resets the bit cursor when a non-bit field is read" do
      dec = Decoder.new(bytes("01 ff"))
      expect(dec.bit).to be true
      expect(dec.octet).to eq 255 # next octet, not remaining bits of 0x01
    end
  end

  describe "encode/decode round-trips" do
    it "round-trips every primitive" do
      blob = Encoder.new
        .octet(7).short(40_000).long(3_000_000_000).longlong(2**40)
        .shortstr("hello").longstr("world" * 100).to_s
      dec = Decoder.new(blob)
      expect(dec.octet).to eq 7
      expect(dec.short).to eq 40_000
      expect(dec.long).to eq 3_000_000_000
      expect(dec.longlong).to eq 2**40
      expect(dec.shortstr).to eq "hello"
      expect(dec.longstr).to eq "world" * 100
    end
  end

  describe Table do
    describe ".encode (matches amq-protocol byte-for-byte)" do
      it { expect(Table.encode({})).to eq bytes("00 00 00 00") }
      it { expect(Table.encode("x" => true)).to eq bytes("00 00 00 04 01 78 74 01") }

      it "encodes a string value with the 'S' (longstr) tag" do
        expect(Table.encode("host" => "localhost"))
          .to eq bytes("00 00 00 13 04 68 6f 73 74 53 00 00 00 09 6c 6f 63 61 6c 68 6f 73 74")
      end

      it "encodes an integer value with the 'l' (signed int64) tag" do
        expect(Table.encode("n" => 42)).to eq bytes("00 00 00 0b 01 6e 6c 00 00 00 00 00 00 00 2a")
      end

      it "encodes a nested table with the 'F' tag" do
        expect(Table.encode("caps" => { "ok" => true }))
          .to eq bytes("00 00 00 0f 04 63 61 70 73 46 00 00 00 05 02 6f 6b 74 01")
      end
    end

    describe ".decode" do
      it "decodes the empty table" do
        expect(Table.decode(bytes("00 00 00 00"))).to eq({})
      end

      it "round-trips a heterogeneous, nested table" do
        original = {
          "product"      => "RabbitCore",
          "version"      => "0.0.1",
          "count"        => 42,
          "enabled"      => true,
          "disabled"     => false,
          "nothing"      => nil,
          "capabilities" => { "publisher_confirms" => true, "basic.nack" => true }
        }
        expect(Table.decode(Table.encode(original))).to eq(original)
      end

      it "decodes the exact client-properties table bunny sends" do
        # captured from amq-protocol: nested 'capabilities' table of booleans + string fields
        table = Table.decode(bytes(
          "00 00 01 07 0c 63 61 70 61 62 69 6c 69 74 69 65 73 46 00 00 00 8c " \
          "12 70 75 62 6c 69 73 68 65 72 5f 63 6f 6e 66 69 72 6d 73 74 01 " \
          "16 63 6f 6e 73 75 6d 65 72 5f 63 61 6e 63 65 6c 5f 6e 6f 74 69 66 79 74 01 " \
          "1a 65 78 63 68 61 6e 67 65 5f 65 78 63 68 61 6e 67 65 5f 62 69 6e 64 69 6e 67 73 74 01 " \
          "0a 62 61 73 69 63 2e 6e 61 63 6b 74 01 " \
          "12 63 6f 6e 6e 65 63 74 69 6f 6e 2e 62 6c 6f 63 6b 65 64 74 01 " \
          "1c 61 75 74 68 65 6e 74 69 63 61 74 69 6f 6e 5f 66 61 69 6c 75 72 65 5f 63 6c 6f 73 65 74 01 " \
          "07 70 72 6f 64 75 63 74 53 00 00 00 05 42 75 6e 6e 79 " \
          "08 70 6c 61 74 66 6f 72 6d 53 00 00 00 04 72 75 62 79 " \
          "07 76 65 72 73 69 6f 6e 53 00 00 00 05 33 2e 31 2e 30 " \
          "0b 69 6e 66 6f 72 6d 61 74 69 6f 6e 53 00 00 00 22 " \
          "68 74 74 70 73 3a 2f 2f 67 69 74 68 75 62 2e 63 6f 6d 2f 72 75 62 79 2d 61 6d 71 70 2f 62 75 6e 6e 79"
        ))
        expect(table["product"]).to eq "Bunny"
        expect(table["platform"]).to eq "ruby"
        expect(table["capabilities"]).to eq(
          "publisher_confirms" => true, "consumer_cancel_notify" => true,
          "exchange_exchange_bindings" => true, "basic.nack" => true,
          "connection.blocked" => true, "authentication_failure_close" => true
        )
      end
    end

    it "is reachable through the Encoder/Decoder as a first-class type" do
      blob = Encoder.new.table("a" => 1).to_s
      expect(Decoder.new(blob).table).to eq("a" => 1)
    end
  end
end
