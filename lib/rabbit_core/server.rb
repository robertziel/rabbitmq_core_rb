# frozen_string_literal: true

require "socket"

module RabbitCore
  # A single-node TCP listener. Accepts connections and runs each in its own
  # thread (the real-RabbitMQ simplification: Erlang would use lightweight
  # processes). One Broker registry is shared across all connections.
  class Server
    attr_reader :host, :port

    def initialize(host: "0.0.0.0", port: 5672, broker: nil, logger: nil)
      @host    = host
      @port    = port
      @broker  = broker || Broker.new # one shared registry for all connections
      @logger  = logger
      @threads = []
      @running = false
    end

    # Bind the listening socket and resolve the real port (synchronous, so a
    # caller can read #port with no race before spawning #run in a thread).
    def listen
      @server  = TCPServer.new(@host, @port)
      @port    = @server.addr[1] # resolve the real port when 0 was requested
      @running = true
      log("RabbitCore #{RabbitCore::VERSION} listening on #{@host}:#{@port}")
      self
    end

    # Accept connections until #stop. Blocking.
    def run = accept_loop

    # Convenience: bind then serve (blocking).
    def start
      listen
      run
    end

    def stop
      @running = false
      @server&.close
    end

    private

    def accept_loop
      while @running
        socket = @server.accept
        @threads << Thread.new(socket) { |s| serve(s) }
      end
    rescue IOError, Errno::EBADF
      # listening socket was closed by #stop — clean shutdown
    end

    def serve(socket)
      peer = peer_label(socket)
      log("accepted #{peer}")
      Connection.new(Transport.new(socket), broker: @broker,
                                            log: ->(m) { log("[#{peer}] #{m}") }).run
    rescue Protocol::FrameError => e
      log("[#{peer}] frame error: #{e.message}")
    rescue StandardError => e
      log("[#{peer}] error: #{e.class}: #{e.message}")
    ensure
      socket.close
      log("closed #{peer}")
    end

    def peer_label(socket)
      addr = socket.peeraddr
      "#{addr[3]}:#{addr[1]}"
    rescue StandardError
      "client"
    end

    def log(message)
      @logger ? @logger.call(message) : warn(message)
    end
  end
end
