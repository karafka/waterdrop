# frozen_string_literal: true

# Integration test for a Datadog metrics listener configured with a metric scope it does not
# support.
#
# `rd_kafka_metrics` is user-configurable, so a metric can carry a scope the listener does not
# handle (e.g. the typo `:topic` for `:topics`). On each statistics emission such a metric makes
# the listener raise `WaterDrop::Errors::UnsupportedCaseError` with the scope as the message, and
# WaterDrop reports it as an `error.occurred` of type `callbacks.statistics.error`.

require "waterdrop"
require "waterdrop/instrumentation/vendors/datadog/metrics_listener"

BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")
STATISTICS_INTERVAL_MS = 100
MAX_WAIT_SECONDS = 15

# Stub for the `dogstatsd-ruby` client (not a dependency). The listener reports message and
# error events through it; this spec does not check those calls.
dd_client = Class.new do
  %i[count gauge histogram increment decrement].each do |name|
    define_method(name) { |*| }
  end
end.new

listener = WaterDrop::Instrumentation::Vendors::Datadog::MetricsListener.new do |config|
  config.client = dd_client
  config.rd_kafka_metrics = [
    WaterDrop::Instrumentation::Vendors::Datadog::MetricsListener::RdKafkaMetric.new(
      :gauge,
      :topic,
      "topics.batchcnt.avg",
      %w[batchcnt avg]
    )
  ]
end

errors = []
errors_mutex = Mutex.new

producer = WaterDrop::Producer.new do |config|
  config.kafka = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "statistics.interval.ms": STATISTICS_INTERVAL_MS
  }
end

producer.monitor.subscribe(listener)

producer.monitor.subscribe("error.occurred") do |event|
  errors_mutex.synchronize { errors << event }
end

topic = generate_topic("dd-scope")
create_topic(topic)

producer.produce_sync(topic: topic, payload: "stats")

error_event = nil
deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + MAX_WAIT_SECONDS

while Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
  error_event = errors_mutex.synchronize do
    errors.find { |event| event[:type] == "callbacks.statistics.error" }
  end
  break if error_event

  sleep 0.1
end

producer.close

unless error_event
  warn "FAIL: no error.occurred of type callbacks.statistics.error within #{MAX_WAIT_SECONDS}s"
  exit(1)
end

error = error_event[:error]

unless error.is_a?(WaterDrop::Errors::UnsupportedCaseError)
  warn "FAIL: expected UnsupportedCaseError, got #{error.inspect}"
  exit(1)
end

unless error.message == "topic"
  warn "FAIL: expected the scope as the message, got #{error.message.inspect}"
  exit(1)
end
