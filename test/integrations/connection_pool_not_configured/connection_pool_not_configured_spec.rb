# frozen_string_literal: true

# Integration test for the global connection pool guard.
#
# `WaterDrop::ConnectionPool.with`, `.transaction` and the `WaterDrop.with` and
# `WaterDrop.transaction` aliases raise `WaterDrop::Errors::ConnectionPoolNotConfiguredError`
# when no global pool is configured. The error is a `WaterDrop::Errors::BaseError`, so
# `rescue WaterDrop::Errors::BaseError` catches it.

require "waterdrop"

EXPECTED_MESSAGE = "No global connection pool configured. Call setup first."

calls = {
  "ConnectionPool.with" => -> { WaterDrop::ConnectionPool.with { |_producer| nil } },
  "ConnectionPool.transaction" => -> { WaterDrop::ConnectionPool.transaction { |_producer| nil } },
  "WaterDrop.with" => -> { WaterDrop.with { |_producer| nil } },
  "WaterDrop.transaction" => -> { WaterDrop.transaction { |_producer| nil } }
}

calls.each do |label, call|
  error = nil

  begin
    call.call
  rescue => e
    error = e
  end

  unless error.is_a?(WaterDrop::Errors::ConnectionPoolNotConfiguredError)
    warn "FAIL: #{label}: expected ConnectionPoolNotConfiguredError, got #{error.inspect}"
    exit(1)
  end

  unless error.is_a?(WaterDrop::Errors::BaseError)
    warn "FAIL: #{label}: ConnectionPoolNotConfiguredError is not a BaseError"
    exit(1)
  end

  unless error.message == EXPECTED_MESSAGE
    warn "FAIL: #{label}: unexpected message: #{error.message}"
    exit(1)
  end
end
