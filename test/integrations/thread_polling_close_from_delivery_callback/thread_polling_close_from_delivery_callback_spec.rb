# frozen_string_literal: true

# Closing a `:thread` polling producer from its own delivery callback must close it fully.
#
# In `:thread` mode callbacks run on the rdkafka polling thread, and closing the rdkafka client
# there would have to join the thread it runs on. Depending on the karafka-rdkafka version that
# either half-closed the client (it was never destroyed and the process crashed at exit) or
# raised, leaving the producer stuck in `:closing` so no later close could finish it. The close is
# now handed over to another thread, the same as in the `:fd` mode
# (see `fd_polling_deadlock_prevention`).

require "waterdrop"

BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")
TIMEOUT = 30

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
    close_results << :returned
  rescue => e
    close_results << e
  end
end

client = producer.client

# Async on purpose: a close waits for in-flight operations, and a `produce_sync` waiting for this
# very delivery report would be one
producer.produce_async(topic: topic, payload: "close-from-callback")

result = close_results.pop(timeout: TIMEOUT)

unless result == :returned
  puts "Close from the delivery callback did not return: #{result.inspect}"
  failed = true
end

deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + TIMEOUT
sleep(0.1) until producer.status.closed? || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

unless producer.status.closed?
  puts "Producer did not close, status: #{producer.status}"
  failed = true
end

unless client.closed?
  puts "The rdkafka client was not closed"
  failed = true
end

# Closing again from the main thread is a no-op
producer.close

exit(failed ? 1 : 0)
