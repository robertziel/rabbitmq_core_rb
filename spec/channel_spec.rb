# frozen_string_literal: true

# Channels are independent, ordered conversations multiplexed over one TCP
# connection by the frame's channel number. Channel 0 is the connection itself.
RSpec.describe "Channel multiplexing" do
  Frame  = RabbitCore::Protocol::Frame
  Method = RabbitCore::Protocol::Method

  def m(name, channel: 0, **args)
    Frame.method_frame(channel, Method.encode(name, **args))
  end

  def handshake
    [m(:"connection.start_ok", client_properties: {}, mechanism: "PLAIN",
       response: "\x00guest\x00guest", locale: "en_GB"),
     m(:"connection.tune_ok", channel_max: 2047, frame_max: 131072, heartbeat: 0),
     m(:"connection.open", virtual_host: "/")]
  end

  def run(*channel_frames)
    transport = FakeTransport.new(frames: handshake + channel_frames)
    conn = RabbitCore::Connection.new(transport)
    conn.run
    [conn, transport]
  end

  # methods written by the broker on a given channel
  def written_on(transport, channel)
    transport.written
             .select { |f| f.is_a?(Frame) && f.method? && f.channel == channel }
             .map { |f| Method.decode(f.payload).name }
  end

  it "opens independent channels, acking each with channel.open-ok on its own channel" do
    conn, transport = run(m(:"channel.open", channel: 1), m(:"channel.open", channel: 3))

    expect(written_on(transport, 1)).to include(:"channel.open_ok")
    expect(written_on(transport, 3)).to include(:"channel.open_ok")
    expect(conn.channel(1).state).to eq :open
    expect(conn.channel(3).state).to eq :open
  end

  it "closes one channel without disturbing the others" do
    conn, transport = run(
      m(:"channel.open", channel: 1),
      m(:"channel.open", channel: 2),
      m(:"channel.close", channel: 1, reply_code: 200, reply_text: "", class_id: 0, method_id: 0)
    )

    expect(written_on(transport, 1).last).to eq :"channel.close_ok"
    expect(conn.channel(1)).to be_nil          # forgotten after close
    expect(conn.channel(2).state).to eq :open  # untouched
  end

  it "fails the connection (504) when a method targets an unopened channel" do
    _conn, transport = run(
      m(:"channel.close", channel: 9, reply_code: 200, reply_text: "", class_id: 0, method_id: 0)
    )
    close = transport.methods_written.find { |x| x.name == :"connection.close" }
    expect(close.arguments[:reply_code]).to eq 504
  end

  it "fails the connection (504) when re-opening an already open channel" do
    _conn, transport = run(m(:"channel.open", channel: 1), m(:"channel.open", channel: 1))
    close = transport.methods_written.find { |x| x.name == :"connection.close" }
    expect(close.arguments[:reply_code]).to eq 504
  end

  it "fails the connection (503) for a connection-level method on a non-zero channel" do
    _conn, transport = run(m(:"connection.open", channel: 1, virtual_host: "/"))
    close = transport.methods_written.find { |x| x.name == :"connection.close" }
    expect(close.arguments[:reply_code]).to eq 503
  end
end
