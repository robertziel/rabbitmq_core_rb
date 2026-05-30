# frozen_string_literal: true

require "monitor"

module RabbitCore
  # One AMQP connection over one TCP socket. Owns the connection-level state
  # machine and multiplexes channels (by the frame's channel number) onto
  # Channel objects. Transport and Broker are injected (DI).
  #
  # Lifecycle: new -> (preamble) -> awaiting_start_ok -> awaiting_tune_ok
  #                -> awaiting_open -> open -> closed
  class Connection
    Method    = Protocol::Method
    Frame     = Protocol::Frame
    Constants = Protocol::Constants
    Reply     = Protocol::Constants::Reply

    CONNECTION_CLASS_ID = 10
    DEFAULT_FRAME_MAX   = 131_072 # generous; matches bunny's default
    DEFAULT_CHANNEL_MAX = 2047

    attr_reader :state, :frame_max, :channel_max, :heartbeat, :user, :vhost, :broker

    def initialize(transport, broker: nil, log: nil)
      @transport   = transport
      @broker      = broker || Broker.new # a private registry when none is shared in
      @log         = log
      @state       = :new
      @frame_max   = DEFAULT_FRAME_MAX
      @channel_max = DEFAULT_CHANNEL_MAX
      @heartbeat   = 0
      @channels    = {} # channel number => Channel
      # Push deliveries are written from *other* connections' threads, so every
      # write to this socket is serialised through a reentrant monitor.
      @write_lock  = Monitor.new
    end

    # Blocking: negotiate the preamble, then pump frames until close or EOF.
    def run
      return unless negotiate_preamble

      while (frame = @transport.read_frame)
        handle_frame(frame)
        break if @state == :closed
      end
    ensure
      @channels.each_value(&:tear_down) # drop consumers pointing at this socket
      @transport.close
    end

    def channel(id) = @channels[id]

    # Run a block holding the write lock — used to emit a multi-frame delivery
    # (basic.deliver + header + body) atomically with respect to other writers.
    def synchronize_write(&block) = @write_lock.synchronize(&block)

    # Write one method frame on +channel+. Public so Channel objects can reply.
    def send_method(channel, name, **args)
      log("send ch=#{channel} #{name} #{args.inspect}")
      synchronize_write { @transport.write_frame(Frame.method_frame(channel, Method.encode(name, **args))) }
    end

    # Write a raw frame (content header/body); used by the publish/deliver path.
    def write_frame(frame) = synchronize_write { @transport.write_frame(frame) }

    # Emit a diagnostic line through the injected logger (no-op if none).
    def log(message) = @log&.call(message)

    # Tear the whole connection down with an AMQP connection exception.
    def close_connection(code, text, class_id: 0, method_id: 0)
      log("closing connection: #{code} #{text}")
      send_method(0, :"connection.close",
                  reply_code: code, reply_text: text, class_id: class_id, method_id: method_id)
      @state = :closing
    end

    private

    def negotiate_preamble
      preamble = @transport.read_preamble
      unless preamble == Constants::PROTOCOL_HEADER
        log("bad protocol header #{preamble.inspect}; offering AMQP 0-9-1 and closing")
        @transport.write(Constants::PROTOCOL_HEADER)
        return false
      end
      send_method(0, :"connection.start",
                  version_major: 0, version_minor: 9,
                  server_properties: server_properties,
                  mechanisms: "PLAIN", locales: "en_US")
      @state = :awaiting_start_ok
      true
    end

    def handle_frame(frame)
      case frame.type
      when :heartbeat
        log("recv heartbeat (ignored)")
      when :method
        info = Method.decode(frame.payload)
        log("recv ch=#{frame.channel} #{info.name} #{info.arguments.inspect}")
        dispatch(frame.channel, info)
      else # :header / :body — content frames, routed to the channel (M5)
        route_content(frame)
      end
    end

    # Route each method to the connection (channel 0) or to a Channel (>0),
    # enforcing that connection.* lives on channel 0 and nothing else does.
    def dispatch(channel_id, info)
      connection_level = info.class_id == CONNECTION_CLASS_ID

      if connection_level && channel_id.zero?
        dispatch_connection(info)
      elsif !connection_level && channel_id.positive?
        dispatch_channel(channel_id, info)
      else
        close_connection(Reply::COMMAND_INVALID,
                         "#{info.name} not allowed on channel #{channel_id}",
                         class_id: info.class_id, method_id: info.method_id)
      end
    end

    def dispatch_connection(info)
      case info.name
      when :"connection.start_ok" then on_start_ok(info)
      when :"connection.tune_ok"  then on_tune_ok(info)
      when :"connection.open"     then on_connection_open(info)
      when :"connection.close"    then on_connection_close(info)
      when :"connection.close_ok" then @state = :closed
      else
        close_connection(Reply::COMMAND_INVALID, "unexpected #{info.name}",
                         class_id: info.class_id, method_id: info.method_id)
      end
    end

    def dispatch_channel(channel_id, info)
      if info.name == :"channel.open"
        open_channel(channel_id)
      elsif (channel = @channels[channel_id])
        channel.handle(info)
        @channels.delete(channel_id) if channel.closed?
      else
        close_connection(Reply::CHANNEL_ERROR,
                         "#{info.name} on unopened channel #{channel_id}",
                         class_id: info.class_id, method_id: info.method_id)
      end
    end

    def open_channel(channel_id)
      if @channels.key?(channel_id)
        return close_connection(Reply::CHANNEL_ERROR, "channel #{channel_id} already open")
      end

      @channels[channel_id] = Channel.new(channel_id, self, broker: @broker)
      send_method(channel_id, :"channel.open_ok")
    end

    def route_content(frame)
      channel = @channels[frame.channel]
      return log("content frame on unopened channel #{frame.channel} (ignored)") unless channel

      channel.handle_content(frame)
    end

    # --- connection.* handlers ---

    def on_start_ok(info)
      @client_properties = info[:client_properties]
      @mechanism         = info[:mechanism]
      # PLAIN credentials are "\0username\0password". Single-user learning
      # broker: we parse but accept anyone (effectively guest/guest).
      _authzid, @user, = info[:response].to_s.split("\x00", 3)
      send_method(0, :"connection.tune",
                  channel_max: DEFAULT_CHANNEL_MAX, frame_max: DEFAULT_FRAME_MAX, heartbeat: 0)
      @state = :awaiting_tune_ok
    end

    def on_tune_ok(info)
      @channel_max = nonzero(info[:channel_max], DEFAULT_CHANNEL_MAX)
      @frame_max   = nonzero(info[:frame_max], DEFAULT_FRAME_MAX)
      @heartbeat   = info[:heartbeat].to_i
      @state       = :awaiting_open
    end

    def on_connection_open(info)
      @vhost = info[:virtual_host]
      send_method(0, :"connection.open_ok")
      @state = :open
      log("connection open (user=#{@user.inspect} vhost=#{@vhost.inspect} frame_max=#{@frame_max})")
    end

    def on_connection_close(_info)
      send_method(0, :"connection.close_ok")
      @state = :closed
    end

    # --- helpers ---

    def server_properties
      {
        "product"     => "RabbitCore",
        "version"     => RabbitCore::VERSION,
        "platform"    => "Ruby #{RUBY_VERSION}",
        "information" => "A from-scratch AMQP 0-9-1 learning broker",
        "capabilities" => {
          "basic.nack"                   => true,
          "consumer_cancel_notify"       => true,
          "publisher_confirms"           => false,
          "exchange_exchange_bindings"   => false,
          "connection.blocked"           => false,
          "authentication_failure_close" => true
        }
      }
    end

    def nonzero(value, fallback) = value.to_i.zero? ? fallback : value.to_i
  end
end
