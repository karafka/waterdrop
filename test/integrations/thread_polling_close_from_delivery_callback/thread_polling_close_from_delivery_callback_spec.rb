# frozen_string_literal: true

# Closing a `:thread` polling producer from its own delivery callback must fail fast and leave the
# rdkafka client open and usable, instead of half-closing it.
#
# In `:thread` mode the delivery callback runs on librdkafka's polling thread, and closing the
# rdkafka producer there would have to join that very thread. karafka-rdkafka used to raise
# `ThreadError` only after it had marked the handle closed and stopped the polling thread, so the
# native client was never destroyed and the process crashed at exit. It now raises before
# changing anything.
#
# `:fd` mode handles this case itself, see `fd_polling_deadlock_prevention`.

require "waterdrop"

BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")
CALLBACK_TIMEOUT = 30

topic = generate_topic("thread-close-from-callback")
failed = false

producer = WaterDrop::Producer.new do |config|
  config.deliver = true
  config.kafka = { "bootstrap.servers": BOOTSTRAP_SERVERS }
  config.polling.mode = :thread
  config.max_wait_timeout = 5_000
end

close_results = Queue.new

producer.monitor.subscribe("message.acknowledged") do |_event|
  next unless close_results.empty?

  begin
    producer.close
    close_results << nil
  rescue => e
    close_results << e
  end
end

# Async on purpose: a close waits for in-flight operations, and a `produce_sync` waiting for this
# very delivery report would be one
producer.produce_async(topic: topic, payload: "close-from-callback")

error = close_results.pop(timeout: CALLBACK_TIMEOUT)
client = producer.client

if error.nil?
  puts "Close from the delivery callback did not raise or the callback never ran"
  failed = true
elsif !error.is_a?(ThreadError) || !error.message.include?("polling thread")
  puts "Expected a ThreadError naming the polling thread, got: #{error.class}: #{error.message}"
  failed = true
end

if client.closed?
  puts "The rdkafka client was left half-closed by the rejected close"
  failed = true
else
  # Still fully usable: the polling thread keeps serving delivery reports
  report = client.produce(topic: topic, payload: "after-rejected-close").wait(max_wait_timeout_ms: 5_000)

  unless report.error.nil?
    puts "Producing after the rejected close failed: #{report.error}"
    failed = true
  end

  # A close from a thread that can finish it does the whole job
  client.close

  unless client.closed?
    puts "The rdkafka client did not close from the main thread"
    failed = true
  end
end

exit(failed ? 1 : 0)
