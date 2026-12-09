# frozen_string_literal: true

# Integration test for WaterDrop Producer Testing API
# Tests the fatal error injection and query capabilities using the Testing module
# to validate real librdkafka fatal error behavior without requiring broker-side issues.
#
# This test verifies:
# 1. Fatal error injection using trigger_test_fatal_error
# 2. Fatal error state query using fatal_error
# 3. Producer with reload enabled can recover and produce after fatal error
# 4. Producer without reload cannot produce after fatal error

require "waterdrop"
require "waterdrop/producer/testing"
require "logger"
require "securerandom"

BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")

topic_name = generate_topic("testing-api")

# Test 1: Producer with reload disabled - should NOT recover
producer_no_reload = WaterDrop::Producer.new do |config|
  config.kafka = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "enable.idempotence": true
  }
  config.max_wait_timeout = 30_000
  config.reload_on_idempotent_fatal_error = false
  config.logger = Logger.new($stdout, level: Logger::ERROR)
end

producer_no_reload.singleton_class.include(WaterDrop::Producer::Testing)

# Verify producer works initially
report = producer_no_reload.produce_sync(topic: topic_name, payload: "before-fatal")
unless report.is_a?(Rdkafka::Producer::DeliveryReport) && report.error.nil?
  warn "FAIL: no-reload producer: produce before the fatal error gave #{report.inspect}"
  exit(1)
end

# Verify no fatal error initially
unless producer_no_reload.fatal_error.nil?
  warn "FAIL: no-reload producer: fatal error before the injection: #{producer_no_reload.fatal_error.inspect}"
  exit(1)
end

# Trigger fatal error
result = producer_no_reload.trigger_test_fatal_error(47, "Test no-reload behavior")
unless result.zero?
  warn "FAIL: no-reload producer: trigger_test_fatal_error returned #{result}, expected 0"
  exit(1)
end

# Verify fatal error is present
fatal_error = producer_no_reload.fatal_error
unless fatal_error && fatal_error[:error_code] == 47
  warn "FAIL: no-reload producer: fatal error after the injection: #{fatal_error.inspect}, expected code 47"
  exit(1)
end
unless fatal_error[:error_string].is_a?(String) && !fatal_error[:error_string].empty?
  warn "FAIL: no-reload producer: fatal error string #{fatal_error[:error_string].inspect}, expected a non-empty string"
  exit(1)
end

# Try to produce after fatal error - should fail
produce_failed = false
begin
  after_fatal_report = producer_no_reload.produce_sync(topic: topic_name, payload: "after-fatal")
rescue WaterDrop::Errors::ProduceError => e
  produce_failed = true
  # Verify the error contains fatal librdkafka error
  unless e.cause.is_a?(Rdkafka::RdkafkaError) && e.cause.fatal?
    warn "FAIL: no-reload producer: produce after the fatal error failed with cause #{e.cause.inspect}, expected a fatal RdkafkaError"
    exit(1)
  end
end

unless produce_failed
  warn "FAIL: no-reload producer: produce after the fatal error succeeded: #{after_fatal_report.inspect}"
  exit(1)
end

# Fatal error should still be present
unless producer_no_reload.fatal_error&.fetch(:error_code) == 47
  warn "FAIL: no-reload producer: fatal error after the failed produce: #{producer_no_reload.fatal_error.inspect}, expected code 47"
  exit(1)
end

producer_no_reload.close

# Test 2: Producer with reload enabled - should recover
reload_events = []
reloaded_events = []

producer_with_reload = WaterDrop::Producer.new do |config|
  config.kafka = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "enable.idempotence": true
  }
  config.max_wait_timeout = 30_000
  config.reload_on_idempotent_fatal_error = true
  config.wait_backoff_on_idempotent_fatal_error = 100
  config.max_attempts_on_idempotent_fatal_error = 3
  config.logger = Logger.new($stdout, level: Logger::ERROR)
end

producer_with_reload.singleton_class.include(WaterDrop::Producer::Testing)

producer_with_reload.monitor.subscribe("producer.reload") { |event| reload_events << event }
producer_with_reload.monitor.subscribe("producer.reloaded") { |event| reloaded_events << event }

# Verify producer works initially
report = producer_with_reload.produce_sync(topic: topic_name, payload: "before-fatal-2")
unless report.is_a?(Rdkafka::Producer::DeliveryReport) && report.error.nil?
  warn "FAIL: reload producer: produce before the fatal error gave #{report.inspect}"
  exit(1)
end

# Trigger fatal error
result = producer_with_reload.trigger_test_fatal_error(47, "Test reload behavior")
unless result.zero?
  warn "FAIL: reload producer: trigger_test_fatal_error returned #{result}, expected 0"
  exit(1)
end

# Verify fatal error is present
fatal_error = producer_with_reload.fatal_error
unless fatal_error && fatal_error[:error_code] == 47
  warn "FAIL: reload producer: fatal error after the injection: #{fatal_error.inspect}, expected code 47"
  exit(1)
end

# Try to produce after fatal error - should succeed after reload
begin
  report = producer_with_reload.produce_sync(topic: topic_name, payload: "after-fatal-reload")
  unless report.is_a?(Rdkafka::Producer::DeliveryReport)
    warn "FAIL: reload producer: produce after the reload gave #{report.inspect}"
    exit(1)
  end
rescue WaterDrop::Errors::ProduceError => e
  # Should not fail - reload should allow recovery
  warn "FAIL: reload producer: produce after the fatal error raised #{e.inspect} (cause: #{e.cause.inspect}), " \
       "reload events: #{reload_events.size}, reloaded events: #{reloaded_events.size}"
  exit(1)
end

# Verify reload events were emitted
unless reload_events.size >= 1 && reloaded_events.size >= 1
  warn "FAIL: reload producer: #{reload_events.size} producer.reload and #{reloaded_events.size} producer.reloaded events, expected at least 1 each"
  exit(1)
end

# Verify reload event contains proper error information
reload_event = reload_events.first
unless reload_event[:error].is_a?(Rdkafka::RdkafkaError) && reload_event[:error].fatal?
  warn "FAIL: reload producer: producer.reload event error #{reload_event[:error].inspect}, expected a fatal RdkafkaError"
  exit(1)
end

producer_with_reload.close

exit(0)
