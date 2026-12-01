# frozen_string_literal: true

# A client reload after a transactional fatal error keeps the WaterDrop buffer. Messages
# buffered through the producer or a variant, and a batch that a failed `flush_sync` inside a
# transaction puts back, are still in the buffer after the reload, no `buffer.purged` event is
# emitted, and the next flush delivers them.
#
# Fencing with `non_reloadable_errors = []` triggers the reload.

require "waterdrop"
require "logger"
require "securerandom"

BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")

def build_producer(transactional_id)
  WaterDrop::Producer.new do |config|
    config.kafka = {
      "bootstrap.servers": BOOTSTRAP_SERVERS,
      "transactional.id": transactional_id,
      "transaction.timeout.ms": 30_000,
      "message.timeout.ms": 30_000
    }
    config.max_wait_timeout = 10_000
    config.logger = Logger.new(nil)
    config.non_reloadable_errors = []
    config.max_attempts_on_transaction_fatal_error = 1
    config.wait_backoff_on_transaction_fatal_error = 10
  end
end

def committed_payloads(topic_name)
  consumer = Rdkafka::Config.new(
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": SecureRandom.uuid,
    "auto.offset.reset": "earliest",
    "isolation.level": "read_committed",
    "enable.partition.eof": false
  ).consumer

  consumer.subscribe(topic_name)
  payloads = []
  deadline = Time.now + 10

  while Time.now < deadline
    message = consumer.poll(250)
    payloads << message.payload if message
  end

  consumer.close
  payloads
end

# Fences the first producer of the pair and returns it with its reload and buffer purge events
def fenced_pair(topic_name)
  transactional_id = "reload-keeps-buffer-#{SecureRandom.uuid}"
  producer = build_producer(transactional_id)
  fencer = build_producer(transactional_id)
  reloads = []
  buffer_purges = []
  producer.monitor.subscribe("producer.reloaded") { |event| reloads << event }
  producer.monitor.subscribe("buffer.purged") { |event| buffer_purges << event }

  producer.transaction { producer.produce_sync(topic: topic_name, payload: "warmup") }
  fencer.transaction { fencer.produce_sync(topic: topic_name, payload: "fencer") }
  fencer.close

  [producer, reloads, buffer_purges]
end

# Messages buffered before an unrelated transaction fails with a fatal error
topic_name = generate_topic("reload-keeps-buffer")
producer, reloads, buffer_purges = fenced_pair(topic_name)

producer.buffer(topic: topic_name, payload: "buffered")
producer
  .with(topic_config: { "compression.codec": "gzip" })
  .buffer(topic: topic_name, payload: "buffered-variant")

begin
  producer.transaction { producer.produce_sync(topic: topic_name, payload: "unrelated") }
  exit(1)
rescue Rdkafka::RdkafkaError => e
  exit(1) unless e.code == :fenced
end

exit(1) unless reloads.size == 1
exit(1) unless buffer_purges.empty?
exit(1) unless producer.messages.map { |message| message[:payload] } == %w[buffered buffered-variant]

producer.flush_sync
producer.close

exit(1) unless (committed_payloads(topic_name) & %w[buffered buffered-variant]).size == 2

# A batch that a failed `flush_sync` inside a transaction puts back into the buffer
topic_name = generate_topic("reload-keeps-requeued")
producer, reloads, buffer_purges = fenced_pair(topic_name)

producer.buffer_many([{ topic: topic_name, payload: "b1" }, { topic: topic_name, payload: "b2" }])

begin
  producer.transaction { producer.flush_sync }
  exit(1)
rescue Rdkafka::RdkafkaError => e
  exit(1) unless e.code == :fenced
end

exit(1) unless reloads.size == 1
exit(1) unless buffer_purges.empty?
exit(1) unless producer.messages.map { |message| message[:payload] } == %w[b1 b2]

producer.flush_sync
producer.close

exit(1) unless (committed_payloads(topic_name) & %w[b1 b2]).size == 2
