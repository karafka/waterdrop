# frozen_string_literal: true

# A client reload after an idempotent fatal error keeps the WaterDrop buffer. Messages buffered
# through the producer or a variant are still in the buffer after the reload, no `buffer.purged`
# event is emitted, and the next flush delivers them.
#
# The fatal error is injected with `WaterDrop::Producer::Testing#trigger_test_fatal_error`.

require "waterdrop"
require "waterdrop/producer/testing"
require "logger"
require "securerandom"

BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")

topic_name = generate_topic("idempotent-reload-keeps-buffer")
reloads = []
buffer_purges = []

producer = WaterDrop::Producer.new do |config|
  config.kafka = {
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "enable.idempotence": true
  }
  config.max_wait_timeout = 30_000
  config.reload_on_idempotent_fatal_error = true
  config.wait_backoff_on_idempotent_fatal_error = 100
  config.max_attempts_on_idempotent_fatal_error = 3
  config.logger = Logger.new(nil)
end

producer.singleton_class.include(WaterDrop::Producer::Testing)
producer.monitor.subscribe("producer.reloaded") { |event| reloads << event }
producer.monitor.subscribe("buffer.purged") { |event| buffer_purges << event }

producer.produce_sync(topic: topic_name, payload: "warmup")

producer.buffer(topic: topic_name, payload: "buffered")
producer
  .with(topic_config: { "compression.codec": "gzip" })
  .buffer(topic: topic_name, payload: "buffered-variant")

result = producer.trigger_test_fatal_error(
  Rdkafka::Bindings::RD_KAFKA_RESP_ERR_INVALID_PRODUCER_EPOCH,
  "idempotent reload keeps buffer"
)
exit(1) unless result.zero?

producer.produce_sync(topic: topic_name, payload: "after-fatal")

exit(1) unless reloads.size == 1
exit(1) unless buffer_purges.empty?
exit(1) unless producer.messages.map { |message| message[:payload] } == %w[buffered buffered-variant]

handles = producer.flush_sync
producer.close

exit(1) unless handles.size == 2 && handles.map(&:wait).all? { |report| report.error.nil? }
