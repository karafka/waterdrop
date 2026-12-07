# frozen_string_literal: true

describe_current do
  # Since Poller is a singleton, we need to be careful with testing
  # We'll test the instance methods through the singleton
  before do
    @producer_id = "test-producer-#{SecureRandom.hex(6)}"

    # Build config using real WaterDrop config structure
    @producer_config = WaterDrop::Config.new.tap do |cfg|
      cfg.configure do |c|
        c.kafka = { "bootstrap.servers": "localhost:9092" }
        c.polling.mode = :fd
        c.polling.fd.max_time = 100
        c.polling.fd.periodic_poll_interval = 1000
      end
    end

    @instrument_calls = []
    @monitor = OpenStruct.new
    @monitor.define_singleton_method(:instrument) do |*args, **kwargs|
      # no-op for testing
    end

    @client = OpenStruct.new(queue_size: 0)
    @client.define_singleton_method(:enable_queue_io_events) { |*| nil }
    @client.define_singleton_method(:events_poll_nb_each) { |*| nil }

    @producer = OpenStruct.new(
      id: @producer_id,
      config: @producer_config.config,
      monitor: @monitor
    )

    @poller = described_class.instance

    # Reset singleton state before each test to avoid mock leaking
    @poller.shutdown!
  end

  after { @poller.shutdown! }

  describe "#register" do
    it "adds the producer to the registry" do
      @poller.register(@producer, @client)

      assert_equal(1, @poller.count)
    end

    it "starts the polling thread" do
      @poller.register(@producer, @client)

      assert_predicate(@poller, :alive?)
    end

    it "instruments producer registration" do
      instrument_calls = []
      @monitor.define_singleton_method(:instrument) do |*args, **kwargs|
        instrument_calls << [args, kwargs]
      end

      @poller.register(@producer, @client)

      registered_call = instrument_calls.find { |call| call[0].include?("poller.producer_registered") }

      refute_nil(registered_call)
      assert_equal(@producer_id, registered_call[1][:producer_id])
    end
  end

  describe "#unregister" do
    before do
      @poller.register(@producer, @client)
    end

    it "instruments producer unregistration" do
      instrument_calls = []
      @monitor.define_singleton_method(:instrument) do |*args, **kwargs|
        instrument_calls << [args, kwargs]
      end

      @poller.unregister(@producer)

      unregistered_call = instrument_calls.find { |call| call[0].include?("poller.producer_unregistered") }

      refute_nil(unregistered_call)
      assert_equal(@producer_id, unregistered_call[1][:producer_id])
    end
  end

  describe "thread lifecycle" do
    before do
      @poller.register(@producer, @client)
    end

    it "stops the polling thread when last producer unregisters" do
      assert_predicate(@poller, :alive?)

      @poller.unregister(@producer)
      wait_until { !@poller.alive? }

      refute_predicate(@poller, :alive?)
    end

    it "starts a fresh polling thread when a producer registers after the thread had stopped" do
      assert_predicate(@poller, :alive?)

      @poller.unregister(@producer)
      wait_until { !@poller.alive? }

      refute_predicate(@poller, :alive?)

      # Registering again, once the thread has stopped, must spin a new polling thread up rather
      # than leaving the producer unpolled.
      @poller.register(@producer, @client)

      assert_predicate(@poller, :alive?)
    end

    it "sets thread priority from Config" do
      original_priority = WaterDrop::Polling::Config.config.thread_priority

      begin
        WaterDrop::Polling::Config.setup do |config|
          config.thread_priority = -1
        end

        @poller.shutdown!
        @poller.register(@producer, @client)

        # Access thread via instance variable (acceptable for testing internals)
        thread = @poller.instance_variable_get(:@thread)

        assert_equal(-1, thread.priority)
      ensure
        WaterDrop::Polling::Config.setup do |config|
          config.thread_priority = original_priority
        end
      end
    end
  end

  describe "#alive?" do
    describe "when no producers are registered" do
      it "returns false" do
        refute_predicate(@poller, :alive?)
      end
    end

    describe "when a producer is registered" do
      before { @poller.register(@producer, @client) }

      it "returns true" do
        assert_predicate(@poller, :alive?)
      end
    end
  end

  describe "#count" do
    describe "when no producers are registered" do
      it "returns 0" do
        assert_equal(0, @poller.count)
      end
    end

    describe "when producers are registered" do
      before do
        @producer2 = OpenStruct.new(
          id: "test-producer-2",
          config: @producer_config.config,
          monitor: @monitor
        )

        @poller.register(@producer, @client)
        @poller.register(@producer2, @client)
      end

      it "returns the number of registered producers" do
        assert_equal(2, @poller.count)
      end
    end
  end

  describe "#shutdown!" do
    before { @poller.register(@producer, @client) }

    it "stops the polling thread" do
      assert_predicate(@poller, :alive?)
      @poller.shutdown!

      refute_predicate(@poller, :alive?)
    end

    it "clears all producers" do
      assert_equal(1, @poller.count)
      @poller.shutdown!

      assert_equal(0, @poller.count)
    end

    it "can be called multiple times safely" do
      3.times { @poller.shutdown! }
    end
  end

  describe "#in_poller_thread?" do
    describe "when called from main thread" do
      it "returns false" do
        refute_predicate(@poller, :in_poller_thread?)
      end
    end
  end

  describe "#id" do
    it "returns a unique incremental integer" do
      assert_kind_of(Integer, @poller.id)
    end
  end

  describe ".new" do
    it "creates a new poller instance (not the singleton)" do
      custom_poller = described_class.new

      refute_equal(@poller, custom_poller)
    end

    it "assigns incremental IDs to new instances" do
      poller1 = described_class.new
      poller2 = described_class.new

      assert_operator(poller2.id, :>, poller1.id)
    end

    it "includes the ID in the thread name" do
      custom_poller = described_class.new
      custom_poller.register(@producer, @client)

      thread = custom_poller.instance_variable_get(:@thread)

      assert_equal("waterdrop.poller##{custom_poller.id}", thread.name)

      custom_poller.shutdown!
    end
  end

  describe "#polling_loop error backoff" do
    before do
      @old_backoff_min = WaterDrop::Polling::Config.config.backoff_min
      @old_backoff_max = WaterDrop::Polling::Config.config.backoff_max
    end

    after do
      @backoff_poller&.shutdown!

      WaterDrop::Polling::Config.setup do |config|
        config.backoff_min = @old_backoff_min
        config.backoff_max = @old_backoff_max
      end
    end

    # Test double running the real polling thread: each poll takes the next outcome from a
    # script (:fail raises, :ok returns) and the loop stops once the script runs out. Sleeps are
    # recorded instead of slept.
    #
    # @param outcomes [Array<Symbol>] :fail or :ok for each consecutive poll
    # @return [WaterDrop::Polling::Poller] poller running the given poll script
    def build_backoff_poller(outcomes)
      Class.new(WaterDrop::Polling::Poller) do
        # Class-level ivars are not inherited; the inherited next_id needs its own counter.
        @id_counter = 0

        attr_reader :sleeps

        def initialize(outcomes)
          super()
          @outcomes = outcomes.dup
          @sleeps = []
        end

        private

        # A non-empty readable list keeps the loop past its empty-snapshot check;
        # the select itself is replaced below, so the entries are never used.
        def collect_readable_ios
          [[nil], {}]
        end

        def poll_with_select(_readable_ios, _io_to_state)
          case @outcomes.shift
          when :fail then raise StandardError, "poll boom"
          when nil then @mutex.synchronize { @shutdown = true }
          end
        end

        def backoff_sleep(backoff_ms)
          @sleeps << (backoff_ms / 1_000.0)
        end
      end.new(outcomes)
    end

    # @param outcomes [Array<Symbol>] :fail or :ok for each consecutive poll
    # @param backoff_max [Integer] backoff cap in ms
    # @return [Array<Float>] the sleeps of the polling thread once the script ran out
    def run_polls(outcomes, backoff_max: 1_000)
      WaterDrop::Polling::Config.setup do |config|
        config.backoff_min = 100
        config.backoff_max = backoff_max
      end

      @backoff_poller = build_backoff_poller(outcomes)
      @backoff_poller.register(@producer, @client)

      assert(wait_until(interval: 0.01) { !@backoff_poller.alive? }, "polling thread did not stop")

      @backoff_poller.sleeps
    end

    it "doubles the backoff between consecutive poll errors" do
      assert_equal([0.1, 0.2, 0.4], run_polls(%i[fail fail fail]))
    end

    it "restarts the backoff at backoff_min after a poll completes" do
      assert_equal([0.1, 0.2, 0.1], run_polls(%i[fail fail ok fail]))
    end

    it "caps the backoff at backoff_max" do
      assert_equal([0.1, 0.2, 0.3, 0.3], run_polls(%i[fail fail fail fail], backoff_max: 300))
    end
  end

  describe "#polling_loop error backoff wait" do
    before do
      @old_poll_timeout = WaterDrop::Polling::Config.config.poll_timeout
      @old_backoff_min = WaterDrop::Polling::Config.config.backoff_min
      @old_backoff_max = WaterDrop::Polling::Config.config.backoff_max

      @errors = []
      errors_mutex = Mutex.new
      errors = @errors
      @monitor.define_singleton_method(:instrument) do |event, **payload|
        next unless event == "error.occurred"

        errors_mutex.synchronize { errors << Process.clock_gettime(Process::CLOCK_MONOTONIC) }
      end

      @client.define_singleton_method(:events_poll_nb_each) { |*| raise StandardError, "poll boom" }
    end

    after do
      @backoff_poller&.shutdown!

      WaterDrop::Polling::Config.setup do |config|
        config.poll_timeout = @old_poll_timeout
        config.backoff_min = @old_backoff_min
        config.backoff_max = @old_backoff_max
      end
    end

    # Starts a poller whose every poll raises, so it stays in an error streak
    # @param backoff [Integer] backoff_min and backoff_max in ms
    def start_failing_poller(backoff)
      WaterDrop::Polling::Config.setup do |config|
        config.poll_timeout = 10
        config.backoff_min = backoff
        config.backoff_max = backoff
      end

      @backoff_poller = described_class.new
      @backoff_poller.register(@producer, @client)
    end

    # Runs the first call until it sees an empty wakeup queue and parks it there, then runs the
    # second call until it blocks or ends, then lets the first call go on
    # @param first_call [Proc] call parked right after its wakeup queue empty check
    # @param second_call [Proc] call that races it
    def race_on_empty_check(first_call, second_call)
      gate = Queue.new
      parked = Queue.new
      trace = TracePoint.new(:c_return) do |tp|
        next unless tp.method_id == :empty? && tp.return_value == true
        next unless Thread.current[:park_after_empty_check]

        Thread.current[:park_after_empty_check] = false
        parked << true
        gate.pop
      end
      trace.enable

      threads = []

      begin
        threads << Thread.new do
          Thread.current[:park_after_empty_check] = true
          first_call.call
        end

        assert(parked.pop(timeout: 5), "first call did not see an empty wakeup queue")
        threads << Thread.new { second_call.call }
        wait_until(interval: 0.01) { threads.last.status == "sleep" || !threads.last.alive? }
      ensure
        gate << true
        trace.disable
      end

      threads.each { |thread| thread.join(5) }
    end

    it "waits the backoff between polls when no close signal comes" do
      start_failing_poller(300)

      assert(wait_until(interval: 0.01) { @errors.size >= 3 }, "poller did not keep failing")

      @errors.each_cons(2) { |prev, curr| assert_operator(curr - prev, :>=, 0.29) }
    end

    it "returns from unregister without waiting out the backoff" do
      start_failing_poller(10_000)

      assert(wait_until(interval: 0.01) { @errors.size >= 1 }, "poller did not fail")
      # Let the polling thread enter its backoff wait
      sleep(0.2)

      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      @backoff_poller.unregister(@producer)

      assert_operator(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 2)
      assert_equal(0, @backoff_poller.count)
      assert_equal(1, @errors.size)
    end

    it "keeps the backoff while a close keeps failing" do
      @client.queue_size = 1
      start_failing_poller(300)

      assert(wait_until(interval: 0.01) { @errors.size >= 1 }, "poller did not fail")

      closing = Thread.new { @backoff_poller.unregister(@producer) }
      first = @errors.size

      assert(wait_until(interval: 0.01) { @errors.size >= first + 4 }, "close did not keep failing")

      @errors.drop(first).each_cons(2) do |prev, curr|
        assert_operator(curr - prev, :>=, 0.29)
      end

      @backoff_poller.shutdown!
      closing.join(5)
    end

    it "keeps the backoff of a later error streak after many closes" do
      failing = false
      @client.define_singleton_method(:events_poll_nb_each) do |*|
        raise StandardError, "poll boom" if failing
      end
      start_failing_poller(300)

      20.times do
        @backoff_poller.unregister(@producer)
        @backoff_poller.register(@producer, @client)
      end

      failing = true

      assert(wait_until(interval: 0.01) { @errors.size >= 4 }, "poller did not keep failing")

      @errors.drop(1).each_cons(2) { |prev, curr| assert_operator(curr - prev, :>=, 0.29) }
    end

    it "keeps the backoff of a later error streak after many shutdowns" do
      failing = false
      @client.define_singleton_method(:events_poll_nb_each) do |*|
        raise StandardError, "poll boom" if failing
      end
      start_failing_poller(300)

      20.times do
        @backoff_poller.shutdown!
        @backoff_poller.register(@producer, @client)
      end

      failing = true

      assert(wait_until(interval: 0.01) { @errors.size >= 4 }, "poller did not keep failing")

      @errors.drop(1).each_cons(2) { |prev, curr| assert_operator(curr - prev, :>=, 0.29) }
    end

    it "keeps the backoff of a later error streak after two closes race" do
      failing = false
      @client.define_singleton_method(:events_poll_nb_each) do |*|
        raise StandardError, "poll boom" if failing
      end
      start_failing_poller(300)

      first = OpenStruct.new(id: "#{@producer_id}-a", config: @producer.config, monitor: @monitor)
      second = OpenStruct.new(id: "#{@producer_id}-b", config: @producer.config, monitor: @monitor)
      @backoff_poller.register(first, @client)
      @backoff_poller.register(second, @client)

      race_on_empty_check(
        -> { @backoff_poller.unregister(first) },
        -> { @backoff_poller.unregister(second) }
      )

      failing = true

      assert(wait_until(interval: 0.01) { @errors.size >= 4 }, "poller did not keep failing")

      @errors.drop(1).each_cons(2) { |prev, curr| assert_operator(curr - prev, :>=, 0.29) }
    end

    it "keeps the backoff of a later error streak after a shutdown and a close race" do
      failing = false
      @client.define_singleton_method(:events_poll_nb_each) do |*|
        raise StandardError, "poll boom" if failing
      end
      start_failing_poller(300)

      other = OpenStruct.new(id: "#{@producer_id}-a", config: @producer.config, monitor: @monitor)
      @backoff_poller.register(other, @client)

      race_on_empty_check(
        -> { @backoff_poller.shutdown! },
        -> { @backoff_poller.unregister(other) }
      )

      @backoff_poller.register(@producer, @client)
      failing = true

      assert(wait_until(interval: 0.01) { @errors.size >= 4 }, "poller did not keep failing")

      @errors.drop(1).each_cons(2) { |prev, curr| assert_operator(curr - prev, :>=, 0.29) }
    end

    it "shuts down without waiting out the backoff" do
      start_failing_poller(10_000)

      assert(wait_until(interval: 0.01) { @errors.size >= 1 }, "poller did not fail")
      sleep(0.2)

      started = Process.clock_gettime(Process::CLOCK_MONOTONIC)
      @backoff_poller.shutdown!

      assert_operator(Process.clock_gettime(Process::CLOCK_MONOTONIC) - started, :<, 2)
      refute_predicate(@backoff_poller, :alive?)
    end
  end
end
