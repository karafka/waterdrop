# frozen_string_literal: true

# Integration test for the deprecated `WaterDrop::Errors::MessageInvalidError` name.
#
# `rescue WaterDrop::Errors::MessageInvalidError` catches the error that a producer raises for an
# invalid message.

require "waterdrop"

producer = WaterDrop::Producer.new do |config|
  config.deliver = false
  config.kafka = { "bootstrap.servers": "127.0.0.1:9092" }
end

error = nil

begin
  producer.produce_sync(topic: "invalid topic!", payload: "test")
rescue WaterDrop::Errors::MessageInvalidError => e
  error = e
end

producer.close

if error.nil?
  warn "FAIL: an invalid message raised no error"
  exit(1)
end
