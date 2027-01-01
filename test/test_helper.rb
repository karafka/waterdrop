# frozen_string_literal: true

$VERBOSE = true

require "warning"

# Enable all opt-in warning categories. Warning.categories is available since Ruby 3.4;
# on older Rubies this is a no-op.
if Warning.respond_to?(:categories)
  (Warning.categories - %i[experimental]).each do |cat|
    Warning[cat] = true
  end
end

Warning.process do |warning|
  next unless warning.include?(Dir.pwd)
  next if warning.include?("vendor/bundle")
  # Allow OpenStruct usage only in tests
  next if warning.include?("OpenStruct use") && warning.include?("_test")
  next if warning.include?("$CHILD_STATUS")
  # Allow method redefinition in tests (e.g. define_singleton_method on OpenStruct mocks)
  next if warning.include?("method redefined") && warning.include?("_test")
  next if warning.include?("previous definition") && warning.include?("_test")

  raise "Warning in your code: #{warning}"
end

require "ostruct"
require "securerandom"
require "logger"

coverage = !ENV.key?("GITHUB_WORKFLOW")
coverage = true if ENV["GITHUB_COVERAGE"] == "true"
# Coverage runs only on Ruby 4.1. The Gemfile does not install SimpleCov on other versions
coverage = false unless RUBY_ENGINE == "ruby" && RUBY_VERSION.start_with?("4.1.")

# Used to point out to Kafka location
# Useful when we run tests on non-local clusters for extended testing
BOOTSTRAP_SERVERS = ENV.fetch("BOOTSTRAP_SERVERS", "127.0.0.1:9092")

if coverage
  require "simplecov"

  # Don't include unnecessary stuff into rcov
  SimpleCov.start do
    command_name "Minitest-#{(ENV["THREAD_POLLING"] == "true") ? "thread" : "fiber"}"

    skip "/test/"
    skip "/vendor/"
    skip "/gems/"
    skip "/.bundle/"
    skip "/doc/"
    skip "/config/"
    skip "/lib/waterdrop/patches/"

    merge_timeout 600
    # Per-run minimum is 0; merged coverage is checked in the CI coverage job
    minimum_coverage 0
    enable_coverage :branch
  end
end

require "minitest/autorun"
require "minitest/spec"
require "mocha/minitest"

# Add `context` as an alias for `describe` in minitest/spec
class Minitest::Spec
  class << self
    alias_method :context, :describe
  end

  # Provide RSpec-compatible described_class by walking up the describe hierarchy
  # to find the first Class or Module passed to describe/describe_current
  def described_class
    klass = self.class

    while klass.respond_to?(:desc)
      return klass.desc if klass.desc.is_a?(Module)

      klass = klass.superclass
    end

    nil
  end
end

require_relative "support/spec_hash"
require_relative "support/consumption"
require_relative "support/factories"
require_relative "support/factories/message"
require_relative "support/factories/producer"

class Minitest::Spec
  include Consumption
  include Factories
  include Factories::Message
  include Factories::Producer

  # Track all producers created via build() so we can close them in teardown.
  # This prevents leaking producers when nested before blocks override @producer.
  # @param factory_name [Symbol, String] factory to build
  # @param attributes [Object] factory attribute overrides
  def build(factory_name, **attributes)
    instance = super

    if instance.is_a?(WaterDrop::Producer)
      @_created_producers ||= []
      @_created_producers << instance
    end

    instance
  end

  # Polls until the given events array has at least +count+ entries or the timeout expires.
  # Use this instead of bare sleep() when waiting for async events (e.g. disconnect threads).
  def wait_for_events(events, count: 1, timeout: 5)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
    sleep(0.01) until events.size >= count || Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
  end

  # Polls the given block until it returns a truthy value or the timeout expires, then returns
  # the last value yielded by the block. Use this instead of a bare sleep() when waiting for an
  # async condition to settle (e.g. Kafka metadata to propagate) so tests wake up as soon as the
  # condition holds rather than always paying a fixed delay.
  # @param timeout [Numeric] maximum number of seconds to wait
  # @param interval [Numeric] delay in seconds between successive checks
  # @yield block evaluated on each poll; its return value is inspected for truthiness
  # @return [Object] the last value returned by the block
  def wait_until(timeout: 5, interval: 0.1)
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout

    loop do
      value = yield
      return value if value
      return value if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline

      sleep(interval)
    end
  end

  # Starts closing the producer from another thread while its client handles the `nth` produce
  # call, so the messages after it in the same batch meet a closing producer. The close blocks
  # the next dispatch on the operating lock, so that dispatch raises once the close has finished.
  # @param producer [WaterDrop::Producer] producer to close mid-batch
  # @param nth [Integer] number of the produce call during which the close starts
  def close_during_produce(producer, nth)
    calls = 0
    waiter = method(:wait_until)

    producer.client.define_singleton_method(:produce) do |**args|
      calls += 1

      if calls == nth
        Thread.new { producer.close }
        waiter.call { producer.status.closing? }
      end

      super(**args)
    end
  end

  # Waits until a topic is reported by the cluster metadata and returns its partition count.
  #
  # Requesting metadata for a missing topic also nudges broker-side auto-creation
  # (`allow.auto.create.topics`) along, so this doubles as a reliable way to wait out lazy topic
  # creation without racing its async propagation. It reads authoritative broker metadata through a
  # fresh admin client, so - unlike `Producer#partition_count` - it is unaffected by any per-producer
  # partition-count caching (which briefly caches a "not found" result for a topic being created).
  # @param topic_name [String] the topic to wait for
  # @param timeout [Numeric] maximum number of seconds to wait
  # @param interval [Numeric] delay in seconds between successive polls
  # @return [Integer] the topic's partition count once it becomes available
  # @raise [RuntimeError] if the topic does not become available before the timeout expires
  def wait_for_topic(topic_name, timeout: 30, interval: 0.2)
    admin = Rdkafka::Config.new("bootstrap.servers": BOOTSTRAP_SERVERS).admin
    deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout

    loop do
      partition_count =
        begin
          metadata = admin.metadata(topic_name).topics.find { |topic| topic[:topic_name] == topic_name }
          metadata && metadata[:partition_count]
        rescue Rdkafka::RdkafkaError => e
          # A lookup for a topic the broker has not finished creating yet can surface as
          # unknown_topic_or_part; treat it as "not ready yet" and keep polling.
          raise unless e.code == :unknown_topic_or_part

          nil
        end

      return partition_count if partition_count&.positive?

      if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
        raise "Topic #{topic_name} did not become available within #{timeout}s"
      end

      sleep(interval)
    end
  ensure
    admin&.close
  end

  # Clean up the Poller singleton after each test to prevent mock leakage
  # Reset the Poller singleton between tests to prevent state leakage
  def teardown
    super

    # Close any producers created via build() that are still open
    @_created_producers&.each do |producer|
      producer.close unless producer.status.closed?
    end

    unless ENV["THREAD_POLLING"] == "true"
      WaterDrop::Polling::Poller.instance.shutdown!
    end
  end
end

require "karafka/core/helpers/minitest_locator"
extend Karafka::Core::Helpers::MinitestLocator.new(__FILE__, "Waterdrop" => "WaterDrop")

require "waterdrop"
require "waterdrop/producer/testing"
require "waterdrop/instrumentation/vendors/datadog/metrics_listener"
