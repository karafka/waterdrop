# frozen_string_literal: true

# Closing an FD polling producer whose poller cannot drain its event queue must still finish.
# The close reports the drain error as `error.occurred` and does not wait for polls to succeed.
#
# Every poll of the producer raises and its queue never empties. The close must finish within a
# few seconds, with the producer closed and the poller stopped.

require "waterdrop"

BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")
BACKOFF_MS = 10_000

WaterDrop::Polling::Config.setup do |config|
  config.backoff_min = BACKOFF_MS
  config.backoff_max = BACKOFF_MS
  config.poll_timeout = 100
end

topic = generate_topic("fd-close-drain-error")
poller = WaterDrop::Polling::Poller.new

producer = WaterDrop::Producer.new do |config|
  config.deliver = true
  config.kafka = { "bootstrap.servers": BOOTSTRAP_SERVERS }
  config.polling.mode = :fd
  config.polling.poller = poller
end

poll_errors = Queue.new

producer.monitor.subscribe("error.occurred") do |event|
  poll_errors << event[:error] if event[:type] == "poller.polling_loop"
end

producer.produce_sync(topic: topic, payload: "x")

producer.client.define_singleton_method(:events_poll_nb_each) do |*|
  raise StandardError, "poll failure"
end

producer.client.define_singleton_method(:queue_size) { 1 }

if poll_errors.pop(timeout: 5).nil?
  exit(1)
end

closer = Thread.new { producer.close }

unless closer.join(5)
  exit(1)
end

unless producer.status.closed?
  exit(1)
end

if poll_errors.pop(timeout: 5).nil?
  exit(1)
end

unless poller.count.zero?
  exit(1)
end
