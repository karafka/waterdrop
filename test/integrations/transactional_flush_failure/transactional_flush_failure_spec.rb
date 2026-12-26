# frozen_string_literal: true

# A flush that fails partway through its batch inside a user transaction must neither duplicate nor
# lose messages, with `flush_sync` and `flush_async` alike.
#
# The batch is `first`, `bad`, `last`, where `bad` targets a partition the topic does not have, so
# librdkafka rejects it inline after `first` has been dispatched:
#
#   - The user rescues the error and the transaction commits: `first` is committed, so only `bad`
#     and `last` are buffered again.
#   - The user aborts with `WaterDrop::AbortTransaction`: `first` is rolled back too, so the whole
#     batch is buffered again.
#
# The user then fixes `bad` and flushes again. A `read_committed` consumer must see each message
# exactly once.

require "waterdrop"

BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")

def committed_payloads(topic, expected)
  consumer = Rdkafka::Config.new(
    "bootstrap.servers": BOOTSTRAP_SERVERS,
    "group.id": SecureRandom.uuid,
    "auto.offset.reset": "earliest",
    "isolation.level": "read_committed",
    "enable.auto.commit": false
  ).consumer

  consumer.subscribe(topic)

  payloads = []
  idle = 0
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + 30

  # Keeps polling past the expected count, so a duplicate shows up too
  while idle < 5 && Process.clock_gettime(Process::CLOCK_MONOTONIC) < deadline
    message = consumer.poll(500)

    if message
      payloads << message.payload
      idle = 0
    elsif payloads.size >= expected
      idle += 1
    end
  end

  payloads.sort
ensure
  consumer&.close
end

%i[flush_sync flush_async].each do |flush|
  { commit: %w[bad last], abort: %w[first bad last] }.each do |outcome, rebuffered|
    topic = generate_topic("tx-flush-#{outcome}")
    create_topic(topic, partitions: 2)

    producer = WaterDrop::Producer.new do |config|
      config.deliver = true
      config.kafka = {
        "bootstrap.servers": BOOTSTRAP_SERVERS,
        "transactional.id": SecureRandom.uuid
      }
    end

    # A delivered message makes the client know the topic partitions, so librdkafka rejects the
    # unknown one inline, mid-batch, instead of queueing it. Aborted, so no consumer sees it.
    producer.transaction do
      producer.produce_sync(topic: topic, payload: "warm-up")
      raise WaterDrop::AbortTransaction
    end

    bad = { topic: topic, payload: "bad", partition: 7 }
    producer.buffer_many([{ topic: topic, payload: "first" }, bad, { topic: topic, payload: "last" }])

    producer.transaction do
      producer.public_send(flush)
    rescue WaterDrop::Errors::ProduceManyError
      raise WaterDrop::AbortTransaction if outcome == :abort
    end

    buffered = producer.messages.map { |message| message[:payload] }

    unless buffered == rebuffered
      warn "FAIL: #{flush} #{outcome}: buffer holds #{buffered}"
      exit(1)
    end

    bad.delete(:partition)
    producer.flush_sync
    producer.close

    payloads = committed_payloads(topic, 3)

    unless payloads == %w[bad first last]
      warn "FAIL: #{flush} #{outcome}: read_committed sees #{payloads}"
      exit(1)
    end
  end
end
