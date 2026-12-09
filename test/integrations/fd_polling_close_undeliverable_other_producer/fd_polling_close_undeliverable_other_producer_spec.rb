# frozen_string_literal: true

# Closing an FD polling producer whose messages cannot be delivered must not hold the shared
# poller. Other producers on that poller keep getting delivery reports while the close waits for
# the messages to time out.
#
# One producer points at an unreachable broker, with `max_wait_timeout` below
# `message.timeout.ms`. While it closes, a second producer on the same poller produces
# synchronously: many of its deliveries must complete before the close returns.

require "waterdrop"

BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")

topic = generate_topic("fd-close-undeliverable")
poller = WaterDrop::Polling::Poller.new

healthy = WaterDrop::Producer.new do |config|
  config.deliver = true
  config.kafka = { "bootstrap.servers": BOOTSTRAP_SERVERS }
  config.polling.mode = :fd
  config.polling.poller = poller
end

undeliverable = WaterDrop::Producer.new do |config|
  config.deliver = true
  config.max_wait_timeout = 500
  config.kafka = {
    "bootstrap.servers": "127.0.0.1:9",
    "message.timeout.ms": 5_000
  }
  config.polling.mode = :fd
  config.polling.poller = poller
end

healthy.produce_sync(topic: topic, payload: "warmup")
handle = undeliverable.produce_async(topic: topic, payload: "x")

closer = Thread.new { undeliverable.close }
delivered_during_close = 0

until closer.join(0)
  healthy.produce_sync(topic: topic, payload: "x")
  delivered_during_close += 1 if closer.alive?
  sleep(0.1)
end

healthy.close

unless undeliverable.status.closed?
  exit(1)
end

if handle.pending? || handle.create_result.error.nil?
  exit(1)
end

unless delivered_during_close >= 10
  exit(1)
end
