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
      start_poller(backoff, [@producer, @client])
    end

    # Starts a poller with the given producers, registered in order
    # @param backoff [Integer] backoff_min and backoff_max in ms
    # @param registrations [Array<Array(OpenStruct, OpenStruct)>] producer and client pairs
    def start_poller(backoff, *registrations)
      WaterDrop::Polling::Config.setup do |config|
        config.poll_timeout = 10
        config.backoff_min = backoff
        config.backoff_max = backoff
      end

      @backoff_poller = described_class.new
      registrations.each { |producer, client| @backoff_poller.register(producer, client) }
    end

    # Builds a producer whose every poll keeps its pipe readable and raises, so each select
    # returns it ahead of producers registered after it
    # @param gate [Queue, nil] when given, the first poll waits for a value from it
    # @return [Array(OpenStruct, OpenStruct)] producer and client
    def build_readable_failing_producer(gate = nil)
      fd = nil
      producer, client = build_producer("failing") do |*|
        gate&.pop
        gate = nil
        IO.for_fd(fd, autoclose: false).write_nonblock("W", exception: false)
        raise StandardError, "poll boom"
      end
      client.define_singleton_method(:enable_queue_io_events) { |io_fd| fd ||= io_fd }

      [producer, client]
    end

    # Builds a producer and its client
    # @param name [String] suffix of the producer id
    # @param queue_size [Integer] queue size the client reports
    # @param monitor [OpenStruct] producer monitor
    # @param poll [Proc] body of the client's `events_poll_nb_each`
    # @return [Array(OpenStruct, OpenStruct)] producer and client
    def build_producer(name, queue_size: 0, monitor: @monitor, &poll)
      poll ||= proc { |*| }
      client = OpenStruct.new(queue_size: queue_size)
      client.define_singleton_method(:enable_queue_io_events) { |*| nil }
      client.define_singleton_method(:events_poll_nb_each, &poll)

      producer = OpenStruct.new(
        id: "#{@producer_id}-#{name}",
        config: @producer_config.config,
        monitor: monitor
      )

      [producer, client]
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

    it "releases unregister after the close drain fails five times" do
      drains = 0
      @client.define_singleton_method(:queue_size) { drains += 1 }
      start_failing_poller(50)

      assert(wait_until(interval: 0.01) { @errors.size >= 1 }, "poller did not fail")

      closing = Thread.new { @backoff_poller.unregister(@producer) }

      assert(closing.join(5), "unregister did not return")
      assert_equal(0, @backoff_poller.count)
      assert_equal(5, drains)
    end

    it "drains the rest of the queue after a close drain raises once" do
      remaining = 1
      draining = false
      drain_errors = 0
      @client.define_singleton_method(:queue_size) do
        draining = true
        remaining
      end
      @client.define_singleton_method(:events_poll_nb_each) do |*|
        next unless draining

        if drain_errors.zero?
          drain_errors += 1
          raise StandardError, "poll boom"
        end

        remaining = 0
      end

      start_failing_poller(50)
      closing = Thread.new { @backoff_poller.unregister(@producer) }

      assert(closing.join(5), "unregister did not return")
      assert_equal(0, remaining)
      assert_equal(0, @backoff_poller.count)
      assert(wait_until(interval: 0.01) { @errors.size == 1 }, "drain error not reported")
    end

    it "releases unregister while polls of another producer keep raising" do
      failing_producer, failing_client = build_readable_failing_producer
      @client.define_singleton_method(:events_poll_nb_each) { |*| nil }

      start_poller(10_000, [failing_producer, failing_client], [@producer, @client])

      assert(wait_until(interval: 0.01) { @errors.size >= 1 }, "poller did not fail")

      closing = Thread.new { @backoff_poller.unregister(@producer) }

      assert(closing.join(2), "unregister did not return")
      assert_equal(1, @backoff_poller.count)
    end

    it "closes other pending producers without waiting out the backoff of a failing close" do
      gate = Queue.new
      failing_producer, failing_client = build_readable_failing_producer(gate)

      @client.queue_size = 1
      other_producer, other_client = build_producer("other")

      start_poller(
        10_000,
        [failing_producer, failing_client],
        [@producer, @client],
        [other_producer, other_client]
      )

      # Both closes must be pending when the poller next looks for them
      assert(wait_until(interval: 0.01) { gate.num_waiting == 1 }, "poller did not poll")

      closing, other_closing = [@producer, other_producer].map do |producer|
        Thread.new { @backoff_poller.unregister(producer) }
      end

      assert(
        wait_until(interval: 0.01) { [closing, other_closing].all? { |t| t.status == "sleep" } },
        "unregister did not wait"
      )

      gate << true

      assert(other_closing.join(2), "unregister did not return")
      assert_equal(2, @backoff_poller.count)
      assert_predicate(closing, :alive?)
    end

    it "reports the close drain error to a producer registered during the backoff" do
      messages = Queue.new
      monitor = OpenStruct.new
      monitor.define_singleton_method(:instrument) do |event, **payload|
        messages << payload[:error].message if event == "error.occurred"
      end
      producer, client = build_producer("late", queue_size: 1, monitor: monitor) do |*|
        raise StandardError, "late drain boom"
      end

      start_failing_poller(2_000)

      assert(wait_until(interval: 0.01) { @errors.size >= 1 }, "poller did not fail")

      # The poller rebuilds its cache only after the backoff, so it does not hold this producer
      @backoff_poller.register(producer, client)
      Thread.new { @backoff_poller.unregister(producer) }

      assert_equal("late drain boom", messages.pop(timeout: 5))
    end

    it "reports the drain error of every failing close" do
      messages = Queue.new
      @monitor.define_singleton_method(:instrument) do |event, **payload|
        messages << payload[:error].message if event == "error.occurred"
      end

      gate = Queue.new
      failing_producer, failing_client = build_readable_failing_producer(gate)
      closing_producers = %w[first second].map do |name|
        build_producer(name, queue_size: 1) { |*| raise StandardError, "#{name} drain boom" }
      end

      start_poller(10_000, [failing_producer, failing_client], *closing_producers)

      assert(wait_until(interval: 0.01) { gate.num_waiting == 1 }, "poller did not poll")

      closing = closing_producers.map do |producer, _client|
        Thread.new { @backoff_poller.unregister(producer) }
      end

      assert(
        wait_until(interval: 0.01) { closing.all? { |thread| thread.status == "sleep" } },
        "unregister did not wait"
      )

      gate << true
      seen = []

      assert(
        wait_until(interval: 0.01) do
          seen << messages.pop until messages.empty?
          (%w[first second].map { |name| "#{name} drain boom" } - seen).empty?
        end,
        "drain errors not reported"
      )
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

  describe "#unregister while the closing producer queue does not empty" do
    before do
      @old_poll_timeout = WaterDrop::Polling::Config.config.poll_timeout

      queue = @queue = { size: 1, checks: 0 }
      @client.define_singleton_method(:queue_size) do
        queue[:checks] += 1
        queue[:size]
      end

      @other_polls = Queue.new
      other_polls = @other_polls
      @other_client = OpenStruct.new(queue_size: 0)
      @other_client.define_singleton_method(:enable_queue_io_events) { |*| nil }
      @other_client.define_singleton_method(:events_poll_nb_each) { |*| other_polls << queue[:checks] }
      @other_producer = OpenStruct.new(
        id: "#{@producer_id}-other",
        config: @producer_config.config,
        monitor: @monitor
      )
    end

    after do
      if @close_poller
        # A poller thread blocked in a long select sees the shutdown only once a signal wakes it
        Thread.new { @close_poller.unregister(@other_producer) }.join(5)
        @close_poller.shutdown!
      end

      WaterDrop::Polling::Config.setup { |config| config.poll_timeout = @old_poll_timeout }
    end

    # Registers both producers on a new poller and starts closing the first one
    # @param poll_timeout [Integer] poller select timeout in ms
    # @param in_select [Boolean] start the close only once the poller thread waits in its select
    def start_close(poll_timeout: 10, in_select: false)
      WaterDrop::Polling::Config.setup { |config| config.poll_timeout = poll_timeout }

      @close_poller = described_class.new
      @close_poller.register(@producer, @client)
      @close_poller.register(@other_producer, @other_client)

      if in_select
        name = "waterdrop.poller##{@close_poller.id}"
        thread = Thread.list.find { |candidate| candidate.name == name }

        assert(wait_until(interval: 0.01) { thread.status == "sleep" }, "poller did not wait")
      end

      @closing = Thread.new { @close_poller.unregister(@producer) }
    end

    it "keeps polling the other producers until the queue empties" do
      start_close

      assert(wait_until(interval: 0.01) { @closing.status == "sleep" }, "unregister did not wait")

      @other_polls.clear

      assert(wait_until(interval: 0.01) { @other_polls.size >= 3 }, "other producer not polled")
      assert_predicate(@closing, :alive?)

      @queue[:size] = 0

      assert(@closing.join(5), "unregister did not return")
      assert_equal(1, @close_poller.count)
    end

    it "does not drain the closing producer in a loop between polls of the other producers" do
      start_close

      assert(wait_until(interval: 0.01) { @closing.status == "sleep" }, "unregister did not wait")

      @other_polls.clear
      checks = Array.new(4) { @other_polls.pop(timeout: 5) }

      assert_equal(4, checks.compact.size, "other producer not polled")
      checks.each_cons(2) { |prev, curr| assert_operator(curr - prev, :<=, 4) }
      assert_predicate(@closing, :alive?)
    end

    it "drains again without waiting for the select timeout when a drain hits the time limit" do
      queue = @queue
      polls = 0
      @client.define_singleton_method(:events_poll_nb_each) do |&block|
        polls += 1

        # The close signal and the next loop iteration each start one drain without a select
        # timeout; only a continue signal starts the third one early
        if polls <= 2
          nil until block.call(1) == :stop
        else
          queue[:size] = 0
        end
      end

      start_close(poll_timeout: 10_000)

      assert(@closing.join(5), "unregister did not return")
      assert_equal(1, @close_poller.count)
    end

    it "removes the producer right after a drain at the loop start empties the queue" do
      queue = @queue
      polls = 0
      # The close signal starts the first drain; the second one runs at the next loop start,
      # with no signal left to end the select that follows
      @client.define_singleton_method(:events_poll_nb_each) do |*|
        polls += 1
        queue[:size] = 0 if polls >= 2
      end

      start_close(poll_timeout: 10_000, in_select: true)

      assert(@closing.join(5), "unregister did not return")
      assert_equal(1, @close_poller.count)
    end

    it "closes the producer when its client is already closed" do
      @client.define_singleton_method(:queue_size) do
        raise Rdkafka::ClosedProducerError, :queue_size
      end

      start_close

      assert(@closing.join(5), "unregister did not return")
      assert_equal(1, @close_poller.count)
    end
  end
end
