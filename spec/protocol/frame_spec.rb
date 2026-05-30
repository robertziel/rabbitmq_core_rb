# frozen_string_literal: true

require "stringio"

# Frame framing: 1-byte type, uint16 channel, uint32 size, payload, then the
# mandatory 0xCE terminator. Verified against golden frames captured from
# amq-protocol.
RSpec.describe RabbitCore::Protocol::Frame do
  Frame = RabbitCore::Protocol::Frame

  describe "#encode" do
    it "frames a heartbeat (type 8, channel 0, empty payload)" do
      expect(Frame.heartbeat.encode).to eq bytes("08 00 00 00 00 00 00 ce")
    end

    it "frames a body frame on channel 1" do
      expect(Frame.body(1, "hello").encode).to eq bytes("03 00 01 00 00 00 05 68 65 6c 6c 6f ce")
    end

    it "frames a method frame (channel.open on channel 1) byte-for-byte" do
      payload = bytes("00 14 00 0a 00") # class=20 method=10 + reserved shortstr ""
      expect(Frame.method_frame(1, payload).encode).to eq bytes("01 00 01 00 00 00 05 00 14 00 0a 00 ce")
    end

    it "raises for an unknown frame type" do
      expect { Frame.new(:bogus, 0, "").encode }.to raise_error(RabbitCore::Protocol::FrameError)
    end
  end

  describe ".parse (incremental, for the socket read loop)" do
    it "parses a complete frame and returns the trailing bytes" do
      frame, rest = Frame.parse(bytes("08 00 00 00 00 00 00 ce") + bytes("ab cd"))
      expect(frame.type).to eq :heartbeat
      expect(frame.channel).to eq 0
      expect(frame.payload).to eq ""
      expect(rest).to eq bytes("ab cd")
    end

    it "decodes type, channel and payload of a method frame" do
      frame, = Frame.parse(bytes("01 00 01 00 00 00 05 00 14 00 0a 00 ce"))
      expect(frame.type).to eq :method
      expect(frame.channel).to eq 1
      expect(frame.payload).to eq bytes("00 14 00 0a 00")
    end

    it "returns nil when the header is incomplete (need more bytes)" do
      expect(Frame.parse(bytes("08 00 00"))).to be_nil
    end

    it "returns nil when the payload/terminator has not fully arrived" do
      expect(Frame.parse(bytes("03 00 01 00 00 00 05 68 65"))).to be_nil # body says 5, only 2 here
    end

    it "raises FrameError when the 0xCE terminator is wrong" do
      expect { Frame.parse(bytes("08 00 00 00 00 00 00 ff")) }
        .to raise_error(RabbitCore::Protocol::FrameError, /CE|terminat/i)
    end

    it "raises FrameError for an unknown frame type byte" do
      expect { Frame.parse(bytes("07 00 00 00 00 00 00 ce")) }
        .to raise_error(RabbitCore::Protocol::FrameError)
    end

    it "peels frames one at a time from a concatenated stream" do
      stream = Frame.heartbeat.encode + Frame.body(2, "hi").encode
      f1, rest = Frame.parse(stream)
      f2, rest = Frame.parse(rest)
      expect(f1.type).to eq :heartbeat
      expect(f2).to eq Frame.body(2, "hi")
      expect(rest).to eq ""
    end
  end

  describe ".read (from an IO, blocking)" do
    it "reads exactly one frame and leaves the rest in the IO" do
      io = StringIO.new(Frame.body(1, "hello").encode + Frame.heartbeat.encode)
      frame = Frame.read(io)
      expect(frame).to eq Frame.body(1, "hello")
      expect(Frame.read(io).type).to eq :heartbeat
    end

    it "returns nil at clean EOF" do
      expect(Frame.read(StringIO.new(""))).to be_nil
    end

    it "raises FrameError on a corrupt terminator" do
      bad = bytes("03 00 01 00 00 00 05 68 65 6c 6c 6f ff")
      expect { Frame.read(StringIO.new(bad)) }.to raise_error(RabbitCore::Protocol::FrameError)
    end
  end

  it "round-trips every frame type through encode/parse" do
    [Frame.method_frame(1, "\x00\x14\x00\x0a\x00"), Frame.header(3, "hdr"),
     Frame.body(3, "body"), Frame.heartbeat].each do |original|
      parsed, = Frame.parse(original.encode)
      expect(parsed).to eq original
    end
  end
end
