# frozen_string_literal: true

# When the OAUTHBEARER token listener sets a token and then raises, WaterDrop reports the
# failure too: librdkafka keeps the set token but schedules a new refresh in about 10 seconds
# and reports an authentication error, so requests keep coming about every 10 seconds while
# the listener keeps raising, instead of only after 80% of the token lifetime.
#
# The test broker has no SASL listener, so with a token set the connection attempts fail; only
# the refresh requests and the token refresh errors are asserted.

require "waterdrop"

class Listener
  class << self
    def requests
      @requests ||= []
    end
  end

  def on_oauthbearer_token_refresh(event)
    Listener.requests << Time.now
    event[:bearer].oauthbearer_set_token(
      token: "fake-token",
      lifetime_ms: (Time.now.to_f * 1000).to_i + 3_600_000,
      principal_name: "test"
    )
    raise StandardError, "boom after setting the token"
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
end

producer.monitor.subscribe("error.occurred") do |event|
  errors << [event[:type], event[:error].to_s]
end

# Building the client triggers the first token refresh request
producer.client

auth_errors = lambda do
  errors.count do |error|
    error.first == "librdkafka.error" &&
      error.last.include?("Failed to acquire SASL OAUTHBEARER token")
  end
end

deadline = Time.now + 45
sleep(0.1) until (Listener.requests.size >= 3 && auth_errors.call >= 3) || Time.now > deadline

if Listener.requests.size < 3
  puts "FAIL: refresh requests did not keep coming about every 10 seconds after a raise on top of a set token"
  exit(1)
end

if errors.count { |error| error.first == "callbacks.oauthbearer_token_refresh.error" } < 3
  puts "FAIL: expected a callbacks.oauthbearer_token_refresh.error for each raising listener call"
  exit(1)
end

if auth_errors.call < 3
  puts "FAIL: expected a librdkafka.error authentication failure for each cycle"
  exit(1)
end

producer.close
exit(0)
