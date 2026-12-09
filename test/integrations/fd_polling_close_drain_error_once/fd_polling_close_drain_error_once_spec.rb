# frozen_string_literal: true

# A drain error during the close of an FD polling producer must not drop the events still queued.
# The poller retries the drain, so every in-flight message gets its delivery report.
#
# Messages wait for an unreachable broker until `message.timeout.ms`. The first poll of the close
# drain raises. After the close, every delivery handle must be resolved with an error.

require "waterdrop"

MESSAGES = 5

WaterDrop::Polling::Config.setup do |config|
  config.backoff_min = 100
  config.backoff_max = 100
end

producer = WaterDrop::Producer.new do |config|
  config.deliver = true
  config.max_wait_timeout = 100
  config.kafka = {
    "bootstrap.servers": "127.0.0.1:9",
    "message.timeout.ms": 3_000
  }
  config.polling.mode = :fd
  config.polling.poller = WaterDrop::Polling::Poller.new
end

handles = Array.new(MESSAGES) do
  producer.produce_async(topic: "fd-close-drain-error-once", payload: "x")
end

draining = false
drain_failed = false
original_queue_size = producer.client.method(:queue_size)
original_events_poll_nb_each = producer.client.method(:events_poll_nb_each)

# Only the close drain checks the queue size
producer.client.define_singleton_method(:queue_size) do
  draining = true
  original_queue_size.call
end

producer.client.define_singleton_method(:events_poll_nb_each) do |*args, &block|
  if draining && !drain_failed
    drain_failed = true
    raise StandardError, "poll failure"
  end

  original_events_poll_nb_each.call(*args, &block)
end

producer.close

unless drain_failed
  exit(1)
end

unless handles.none?(&:pending?)
  exit(1)
end

unless handles.all? { |handle| handle.create_result.error }
  exit(1)
end
