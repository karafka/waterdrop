# frozen_string_literal: true

# Closing an FD polling producer while its poller waits out an error backoff must not wait for
# the backoff to end. The poller wakes from the backoff, drains the producer and closes it.
#
# Polls of the producer raise until the poller enters a 10 second backoff. The close that comes
# during that backoff must finish within a few seconds.

require "waterdrop"

BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")
BACKOFF_MS = 10_000

WaterDrop::Polling::Config.setup do |config|
  config.backoff_min = BACKOFF_MS
  config.backoff_max = BACKOFF_MS
  config.poll_timeout = 100
end

topic = generate_topic("fd-close-error-backoff")

producer = WaterDrop::Producer.new do |config|
  config.deliver = true
  config.kafka = { "bootstrap.servers": BOOTSTRAP_SERVERS }
  config.polling.mode = :fd
  config.polling.poller = WaterDrop::Polling::Poller.new
end

poll_errors = Queue.new

producer.monitor.subscribe("error.occurred") do |event|
  poll_errors << event[:error] if event[:type] == "poller.polling_loop"
end

producer.produce_sync(topic: topic, payload: "x")

failing = true
original_events_poll_nb_each = producer.client.method(:events_poll_nb_each)

producer.client.define_singleton_method(:events_poll_nb_each) do |*args, &block|
  raise StandardError, "poll failure" if failing

  original_events_poll_nb_each.call(*args, &block)
end

if poll_errors.pop(timeout: 5).nil?
  warn "FAIL: poller did not report a polling error"
  exit(1)
end

failing = false
# Let the polling thread enter its backoff wait
sleep(0.5)

started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
producer.close
elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - started

unless elapsed < 5
  warn "FAIL: close took #{elapsed.round(2)} s during a #{BACKOFF_MS} ms error backoff"
  exit(1)
end

unless producer.status.closed?
  warn "FAIL: producer is not closed"
  exit(1)
end
