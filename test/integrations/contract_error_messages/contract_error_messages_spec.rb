# frozen_string_literal: true

# Integration test for the texts of the validation errors that users get from the public API.
#
# An invalid producer, poller or variant setting, an invalid message and an invalid transactional
# offset commit message raise an error that names the invalid key and says what it must be.

require "waterdrop"

KAFKA = { "bootstrap.servers": "127.0.0.1:9092" }.freeze

producer = WaterDrop::Producer.new do |config|
  config.deliver = false
  config.kafka = KAFKA
  config.max_payload_size = 10
end

idempotent_producer = WaterDrop::Producer.new do |config|
  config.deliver = false
  config.kafka = KAFKA.merge("enable.idempotence": true)
end

transactional_producer = WaterDrop::Producer.new do |config|
  config.deliver = false
  config.kafka = KAFKA.merge("transactional.id": "contract-error-messages")
end

consumer = Struct.new(:consumer_group_metadata_pointer).new(nil)

calls = {
  { max_payload_size: "must be an integer that is greater than or equal to 1" } => lambda {
    WaterDrop::Producer.new do |config|
      config.kafka = KAFKA
      config.max_payload_size = 0
    end
  },
  { wait_timeout_on_transaction_abort: "must be a numeric that is greater than or equal to 0" } => lambda {
    WaterDrop::Producer.new do |config|
      config.kafka = KAFKA
      config.wait_timeout_on_transaction_abort = "na"
    end
  },
  { "kafka.client.id": "must be set with a symbol key" } => lambda {
    WaterDrop::Producer.new { |config| config.kafka = KAFKA.merge("client.id" => "test") }
  },
  { "polling.poller": "must be nil unless polling.mode is :fd" } => lambda {
    WaterDrop::Producer.new do |config|
      config.kafka = KAFKA
      config.polling.mode = :thread
      config.polling.poller = WaterDrop::Polling::Poller.new
    end
  },
  { backoff_max: "must be greater than or equal to backoff_min" } => lambda {
    WaterDrop::Polling::Config.setup do |config|
      config.backoff_min = 100
      config.backoff_max = 10
    end
  },
  { "kafka.batch.size": "must not be set on a per topic basis" } => lambda {
    producer.with(topic_config: { "batch.size": 1 })
  },
  { "kafka.acks": "must not be redefined for a transactional or idempotent producer" } => lambda {
    idempotent_producer.with(topic_config: { acks: 1 })
  },
  { topic: "must match the allowed topic format" } => lambda {
    producer.produce_sync(topic: "invalid topic!", payload: "test")
  },
  { payload: "must not be larger than the `max_payload_size` config value" } => lambda {
    producer.produce_sync(topic: "test", payload: "a" * 11)
  },
  { headers: "must have only strings as keys" } => lambda {
    producer.produce_sync(topic: "test", payload: "test", headers: { a: "b" })
  },
  { headers: "must have only strings or arrays of strings as values" } => lambda {
    producer.produce_sync(topic: "test", payload: "test", headers: { "a" => 1 })
  },
  { message: "must respond to #topic and #partition" } => lambda {
    transactional_producer.transaction do
      transactional_producer.transaction_mark_as_consumed(consumer, Object.new)
    end
  }
}

calls.each do |expected, call|
  error = nil

  begin
    call.call
  rescue WaterDrop::Errors::BaseError => e
    error = e
  end

  next if error&.message == expected.to_s

  warn "FAIL: expected #{expected}, got #{error.inspect}"
  exit(1)
end

producer.close
idempotent_producer.close
transactional_producer.close
