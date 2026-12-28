# frozen_string_literal: true

# When the OAUTHBEARER token listener raises, WaterDrop reports the failure to librdkafka, so it
# requests a new token about 10 seconds later instead of never asking again. The error is still
# published as callbacks.oauthbearer_token_refresh.error and librdkafka reports the failure as a
# librdkafka.error authentication error. The refresh error event carries the id of the producer
# whose refresh failed.
#
# The test broker has no SASL listener. Without a token the producer never connects to it, so
# the token refresh errors are the only ones.

require "waterdrop"

class Listener
  class << self
    def requests
      @requests ||= []
    end
  end

  def on_oauthbearer_token_refresh(_event)
    Listener.requests << Time.now
    raise StandardError, "token endpoint down" if Listener.requests.size == 1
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
  errors << [event[:type], event[:error].to_s, event[:producer_id]]
end

# Building the client triggers the first token refresh request
producer.client

deadline = Time.now + 60
sleep(0.1) until Listener.requests.size >= 2 || Time.now > deadline

if Listener.requests.size < 2
  puts "FAIL: no second token refresh request after the listener raised"
  exit(1)
end

refresh_errors = errors.select { |error| error.first == "callbacks.oauthbearer_token_refresh.error" }

unless refresh_errors.size == 1 && refresh_errors.first[1] == "token endpoint down" &&
    refresh_errors.first[2] == producer.id
  puts "FAIL: expected one refresh error with the listener message and the producer id"
  exit(1)
end

auth_errors = errors.select { |error| error.first == "librdkafka.error" }

unless auth_errors.size == 1 &&
    auth_errors.first[1].include?("Failed to acquire SASL OAUTHBEARER token: StandardError")
  puts "FAIL: expected one librdkafka.error reporting the token failure to librdkafka"
  exit(1)
end

producer.close
exit(0)
