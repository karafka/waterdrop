# frozen_string_literal: true

# When the OAUTHBEARER token listener is running while the producer closes and then raises, the
# callback must not report the failure to that closing producer: on karafka-rdkafka 0.32.3
# close joins the polling thread while holding the lock the report needs, so reporting hangs
# the shutdown forever. A closing producer needs no new token anyway. The refresh error is
# still published and close finishes as soon as the listener returns.
#
# The polling mode is :thread, because its polling thread is the one running the callback and
# waiting for it during close. The close runs in its own thread, like shutdown paths that do not
# run on the thread that polled. The test broker has no SASL listener. The first listener call
# sets a short-lived token, so librdkafka asks for a new one while the producer is in use.

require "waterdrop"

class Listener
  class << self
    def requests
      @requests ||= []
    end

    def inside?
      @inside ||= false
    end

    def inside!
      @inside = true
    end
  end

  def on_oauthbearer_token_refresh(event)
    Listener.requests << Time.now

    if Listener.requests.size == 1
      event[:bearer].oauthbearer_set_token(
        token: "fake-token",
        lifetime_ms: (Time.now.to_f * 1000).to_i + 4_000,
        principal_name: "test"
      )
      return
    end

    Listener.inside!
    sleep(3)
    raise StandardError, "token endpoint down"
  end
end

errors = []

producer = WaterDrop::Producer.new do |config|
  config.kafka = {
    "bootstrap.servers": ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092"),
    "security.protocol": "sasl_plaintext",
    "sasl.mechanisms": "OAUTHBEARER"
  }
  config.oauth.token_provider_listener = Listener.new
  config.polling.mode = :thread
end

producer.monitor.subscribe("error.occurred") do |event|
  errors << [event[:type], event[:error].to_s]
end

# Building the client triggers the first token refresh request
producer.client

deadline = Time.now + 60
sleep(0.1) until Listener.inside? || Time.now > deadline

unless Listener.inside?
  puts "FAIL: the listener never ran a second time"
  exit(1)
end

block_end = Time.now
close_thread = Thread.new { producer.close }
closed = close_thread.join(10)
close_time = Time.now

unless closed
  puts "FAIL: producer close did not finish within 10s, expected about the 3s the listener sleeps"
  exit(1)
end

if close_time - block_end >= 10
  puts "FAIL: producer close took #{(close_time - block_end).round(1)}s, expected under 10s"
  exit(1)
end

# Give the callback a moment to publish anything it still wants to, so the checks below are
# deterministic: without the guard, reporting to a client that is already gone publishes a
# second error right after close returns (karafka-rdkafka >= 0.32.4) or hangs close (0.32.3)
sleep(1)

refresh_errors = errors.select { |error| error.first == "callbacks.oauthbearer_token_refresh.error" }

unless refresh_errors.size == 1 && refresh_errors.first.last == "token endpoint down"
  puts "FAIL: expected one callbacks.oauthbearer_token_refresh.error with the listener message"
  exit(1)
end

# The failure is not reported to the closing producer, so no second error comes
report_errors = errors.select { |error| error.first == "callbacks.oauthbearer_set_token_failure.error" }

unless report_errors.empty?
  puts "FAIL: expected no callbacks.oauthbearer_set_token_failure.error for a closing producer"
  exit(1)
end

exit(0)
