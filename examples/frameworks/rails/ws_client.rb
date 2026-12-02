# A small Action Cable client over websocket-driver, the WebSocket library
# Action Cable itself depends on: connects, subscribes, performs actions and
# collects every message except pings.
require "socket"
require "uri"
require "json"
require "websocket/driver"

class CableClient
  attr_reader :url

  def initialize(url)
    @url = url
    uri = URI(url)
    @socket = TCPSocket.new(uri.host, uri.port)
    @messages = Thread::Queue.new
    @closed = false
    @driver = WebSocket::Driver.client(self)
    @driver.on(:message) do |event|
      msg = JSON.parse(event.data)
      @messages << msg unless msg["type"] == "ping"
    end
    @driver.on(:close) { @closed = true }
    @driver.start
    @reader = Thread.new do
      loop { @driver.parse(@socket.readpartial(16_384)) }
    rescue IOError, SystemCallError
      @closed = true
    end
  end

  def write(data)
    @socket.write(data)
  end

  def closed?
    @closed
  end

  def identifier(room)
    {channel: "ChatChannel", room: room}.compact.to_json
  end

  def subscribe(room)
    send_json(command: "subscribe", identifier: identifier(room))
  end

  def unsubscribe(room)
    send_json(command: "unsubscribe", identifier: identifier(room))
  end

  def perform(room, action, data = {})
    send_json(command: "message", identifier: identifier(room), data: data.merge(action: action).to_json)
  end

  # The next message matching the block, within timeout; nil otherwise.
  # Messages that don't match are kept, in order.
  def receive(timeout = 5, &match)
    match ||= ->(_) { true }
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    skipped = []
    found = nil
    loop do
      left = deadline - Process.clock_gettime(Process::CLOCK_MONOTONIC)
      break if left <= 0
      msg = @messages.pop(timeout: left)
      break if msg.nil?
      if match.call(msg)
        found = msg
        break
      end
      skipped << msg
    end
    rest = []
    rest << @messages.pop until @messages.empty?
    (skipped + rest).each { |m| @messages << m }
    found
  end

  # Broadcasts received on a room, by the room's identifier.
  def broadcast_on(room, timeout = 5)
    id = identifier(room)
    receive(timeout) { |m| m["identifier"] == id && m.key?("message") }&.fetch("message")
  end

  def close
    @driver.close
    @socket.close
  rescue IOError, SystemCallError
    nil
  end

  private

  def send_json(hash)
    @driver.text(hash.to_json)
  end
end
