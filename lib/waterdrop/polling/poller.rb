# frozen_string_literal: true

module WaterDrop
  module Polling
    # Global poller singleton that manages a single polling thread for all FD-mode producers
    # This replaces librdkafka's native background polling threads with a single Ruby thread
    # that uses IO.select for efficient multiplexing
    #
    # Spawning one thread per producer is acceptable for 1-2 producers but in case of a system
    # with several (transactional for example) the cost becomes bigger and bigger.
    #
    # This implementation handles things by being event-driven instead of GVL releasing blocking.
    #
    # @note Newly registered producers may experience up to 1 second delay before their first
    #   poll cycle, as the poller thread only rebuilds its IO list when IO.select times out.
    #   This is acceptable because producers are expected to be long-lived and the initial
    #   connection overhead to Kafka typically exceeds this delay anyway.
    class Poller
      include Singleton
      include ::Karafka::Core::Helpers::Time

      # Make new public so users can create dedicated poller instances for isolation
      # The singleton instance remains available via Poller.instance for the default behavior
      public_class_method :new

      # Mutex for thread-safe ID generation - initialized at class load time
      # to avoid race conditions with lazy initialization
      ID_MUTEX = Mutex.new

      # Failed close drains after which a closing producer is closed without a full drain
      CLOSE_DRAIN_ATTEMPTS = 5

      private_constant :CLOSE_DRAIN_ATTEMPTS

      # Counter for generating unique poller IDs
      @id_counter = 0

      class << self
        # Generates incremental IDs for poller instances (starting from 0)
        # @return [Integer] next poller ID
        def next_id
          ID_MUTEX.synchronize do
            id = @id_counter
            @id_counter += 1
            id
          end
        end
      end

      # @return [Integer] unique identifier for this poller instance
      attr_reader :id

      # Initializes an empty poller with no registered producers. The background thread is
      # not started until the first producer is registered.
      def initialize
        @id = self.class.next_id
        @mutex = Mutex.new
        # Closes outside an error streak skip at most one later backoff
        @wakeup = SizedQueue.new(1)
        @producers = {}
        @thread = nil
        @shutdown = false
        @closes_pending = false
        @pid = Process.pid

        # Cached collections - rebuilt only when producers change
        @cached_ios = []
        @cached_io_to_state = {}
        @cached_states = []
        @cached_result = nil
        @ios_dirty = true
      end

      # Checks if the current thread is the poller thread
      # Used to detect when close is called from within a callback to avoid deadlock
      # @return [Boolean] true if current thread is the poller thread
      def in_poller_thread?
        Thread.current == @thread
      end

      # Checks if the poller thread is alive
      # @return [Boolean] true if the poller thread is running
      def alive?
        @thread&.alive? || false
      end

      # Returns the number of registered producers
      # @return [Integer] number of producers
      def count
        @mutex.synchronize { @producers.size }
      end

      # Shuts down the poller and resets state
      # @note This is primarily for testing to reset singleton state between tests
      def shutdown!
        @mutex.synchronize { @shutdown = true }
        push_wakeup

        thread = @thread
        if thread&.alive?
          thread.join(5)
          thread.kill if thread.alive?
        end

        @mutex.synchronize do
          @producers.each_value { |state| state.close unless state.closed? }
          @producers.clear
          @thread = nil
          @shutdown = false
          @ios_dirty = true
          @cached_ios = []
          @cached_io_to_state = {}
          @cached_states = []
          @cached_result = nil
          @poll_timeout_s = nil
        end
      end

      # Registers a producer with the poller
      # @param producer [WaterDrop::Producer] the producer instance
      # @param client [Rdkafka::Producer] the rdkafka client
      def register(producer, client)
        ensure_same_process!

        state = State.new(
          producer.id,
          client,
          producer.monitor,
          producer.config.polling.fd.max_time,
          producer.config.polling.fd.periodic_poll_interval
        )

        @mutex.synchronize do
          @producers[producer.id] = state
          @ios_dirty = true
          # Reset shutdown flag in case thread is exiting but hasn't yet
          # This prevents race where new producer is closed by exiting thread
          @shutdown = false
          ensure_thread_running!
        end

        producer.monitor.instrument(
          "poller.producer_registered",
          producer_id: producer.id
        )
      end

      # Unregisters a producer from the poller
      # This method blocks until the producer is fully removed from the poller
      # to prevent race conditions when disconnect/reconnect happens in quick succession
      # This matches the threaded polling behavior which drains without timeout
      # @param producer [WaterDrop::Producer] the producer instance
      def unregister(producer)
        ensure_same_process!

        state, thread = @mutex.synchronize { [@producers[producer.id], @thread] }

        return unless state

        # Signal the poller thread to handle removal
        state.signal_close
        @closes_pending = true
        push_wakeup

        # Wait for the state to be fully closed by the poller thread
        # This prevents race conditions where a new registration with the same
        # producer_id could be deleted by a pending close signal
        # Skip waiting if called from within the poller thread itself (e.g., from a callback)
        # to avoid deadlock - the poller thread can't wait for itself
        # The cleanup will happen after the callback returns
        state.wait_for_close unless Thread.current == thread

        producer.monitor.instrument(
          "poller.producer_unregistered",
          producer_id: producer.id
        )
      end

      private

      # Ensures we're in the same process (for fork safety)
      def ensure_same_process!
        return if @pid == Process.pid

        # Reset state after fork - parent's thread and producers are not valid in child
        @mutex = Mutex.new
        @wakeup = SizedQueue.new(1)
        @producers = {}
        @thread = nil
        @shutdown = false
        @closes_pending = false
        @pid = Process.pid
        @cached_ios = []
        @cached_io_to_state = {}
        @cached_states = []
        @cached_result = nil
        @ios_dirty = true
      end

      # Ensures the polling thread is running. Must be called within @mutex.synchronize
      def ensure_thread_running!
        return if @thread&.alive?

        @shutdown = false
        @thread = Thread.new { polling_loop }
        @thread.name = "waterdrop.poller##{@id}"
        @thread.priority = Config.config.thread_priority
      end

      # Main polling loop that runs in a dedicated thread
      def polling_loop
        backoff_ms = 0
        clean_exit = false

        loop do
          # Decide whether to stop AND clear @thread in a single critical section. This is what
          # closes the register/shutdown race: a concurrent `register` is serialized by @mutex, so
          # it either runs before this block (we observe its producer plus `@shutdown = false` and
          # keep polling) or after it (it finds `@thread` already nil and starts a fresh thread).
          # Previously the exit decision and the `@thread = nil` teardown were separate and
          # unsynchronized, so a producer registered in that gap was treated as already served by
          # this exiting thread and then closed by its cleanup - left registered but never polled.
          stop = @mutex.synchronize do
            if @shutdown || @producers.empty?
              @thread = nil
              true
            else
              false
            end
          end

          if stop
            clean_exit = true
            break
          end

          # Apply backoff from previous error
          backoff_sleep(backoff_ms) if backoff_ms > 0

          # Closes run before any poll: their pipe byte may be drained already and polls of other
          # producers may keep raising
          if @closes_pending
            # Errors are reported to the cached states, so they must include the closing ones
            collect_readable_ios
            close_pending_states
          end

          # Collect readable IOs (queue FDs)
          readable_ios, io_to_state = collect_readable_ios

          # A producer may have registered right after the stop check above; if the cached snapshot
          # is momentarily empty, loop to rebuild it instead of selecting on an empty set.
          next if readable_ios.empty?

          poll_with_select(readable_ios, io_to_state)
          # A poll ran to completion: the error streak is over, so the next
          # error backs off from the minimum again.
          backoff_ms = 0
        rescue => e
          # Report error and apply exponential backoff to prevent spam
          broadcast_error("poller.polling_loop", e)
          backoff_ms =
            if backoff_ms.zero?
              Config.config.backoff_min
            else
              [backoff_ms * 2, Config.config.backoff_max].min
            end
        end
      ensure
        # A normal exit already cleared @thread above with an empty registry, so there is nothing to
        # release - and skipping cleanup here is what keeps a producer registered in the exit gap
        # from being closed: its fresh thread owns it now. Only an abnormal exit (an exception
        # escaped the loop) can leave producers registered with callers blocked in `unregister`;
        # release those so they don't hang.
        close_all_states unless clean_exit
      end

      # Sleeps the error backoff, returning early when `unregister` or `shutdown!` pushes a
      # wakeup token
      # @param backoff_ms [Integer] backoff in milliseconds
      def backoff_sleep(backoff_ms)
        @wakeup.pop(timeout: backoff_ms / 1_000.0)
      end

      # Pushes a wakeup token without blocking. A full queue drops it: the stored token already
      # ends the next backoff
      def push_wakeup
        @wakeup.push(true, true)
      rescue ThreadError
        nil
      end

      # Broadcasts an error to all registered producers' monitors
      # @param type [String] error type identifier
      # @param error [Exception] the error to report
      def broadcast_error(type, error)
        @cached_states.each do |state|
          state.monitor.instrument(
            "error.occurred",
            type: type,
            error: error,
            producer_id: state.producer_id
          )
        end
      end

      # Collects all IOs to monitor and builds a mapping from IO to State
      # Uses cached arrays when possible to avoid allocations in the hot path
      # @return [Array<Array<IO>, Hash{IO => State}, Array<State>>] tuple of ios, io-to-state map,
      #   states
      def collect_readable_ios
        # Fast path: return cached result if not dirty (no mutex needed)
        # Safe because @cached_result is frozen and assigned atomically
        return @cached_result unless @ios_dirty

        @mutex.synchronize do
          @cached_ios = []
          @cached_io_to_state = {}
          @cached_states = []

          @producers.each_value do |state|
            io = state.io
            @cached_ios << io
            @cached_io_to_state[io] = state
            @cached_states << state
          end

          @cached_result = [@cached_ios, @cached_io_to_state, @cached_states].freeze
          @ios_dirty = false
        end

        @cached_result
      end

      # Poll producers using IO.select for efficient multiplexing
      # @param readable_ios [Array<IO>] IOs to monitor
      # @param io_to_state [Hash{IO => State}] mapping from IO to state
      def poll_with_select(readable_ios, io_to_state)
        begin
          ready = IO.select(readable_ios, nil, nil, poll_timeout_s)
        rescue IOError, Errno::EBADF
          # An IO was closed - mark dirty to rebuild on next iteration
          @ios_dirty = true
          return
        end

        if ready.nil?
          # Timeout: poll ALL producers to ensure OAuth/stats fire
          poll_all_producers
        else
          # FDs ready: handle close signals and poll active producers
          any_polled = false

          ready[0].each do |io|
            state = io_to_state[io]
            next unless state

            # Drain the pipe first (clears librdkafka signals + our signals)
            state.drain

            # Check if this producer is closing (flag set before signal)
            if state.closing?
              handle_close_signal(state)
            else
              poll_producer(state)
              # Check if callback signaled close while we were polling
              # (e.g., user code closed producer from within delivery callback)
              if state.closing?
                handle_close_signal(state)
              else
                any_polled = true
              end
            end
          end

          # Check for stale producers when actively polling
          # Skip when single producer (most common case) - no other producers to become stale
          # (ensures OAuth/stats fire for idle producers when others are busy)
          poll_stale_producers if any_polled && @cached_states.size > 1
        end
      end

      # Polls all registered producers. Called when IO.select times out to ensure periodic polling
      # happens. This ensures OAuth token refresh and statistics callbacks fire for all producers
      def poll_all_producers
        @cached_states.each { |state| poll_producer(state) }
      end

      # Polls producers that haven't been polled recently
      # Called when processing continue signals to prevent starvation of idle producers
      # when one producer is very busy
      # Each State internally throttles the check to avoid excessive overhead
      def poll_stale_producers
        @cached_states.each do |state|
          poll_producer(state) if state.needs_periodic_poll?
        end
      end

      # Drains the producer's event queue by polling until empty or time quanta exceeded
      # @param state [State] the producer state
      def poll_producer(state)
        # state.poll returns:
        # - true when queue is empty (fully drained)
        # - false when timeout hit (more events may remain)
        drained = state.poll
        state.mark_polled!

        # Hit time limit but still have events - signal to continue polling
        state.signal_continue unless drained
      rescue Rdkafka::ClosedProducerError
        # Producer was closed, will be cleaned up
      end

      # Handles closes requested by `unregister`. Every pending close runs before the first error
      # is raised, so one failing close does not hold the others for a backoff
      def close_pending_states
        @closes_pending = false
        errors = []

        @mutex.synchronize { @producers.values.select(&:closing?) }.each do |state|
          handle_close_signal(state)
        rescue => e
          errors << e
        end

        return if errors.empty?

        errors.drop(1).each { |error| broadcast_error("poller.polling_loop", error) }

        raise errors.first
      end

      # Handles a close signal from a producer. The producer is removed once its queue is empty.
      # Until then the close stays pending and is retried each loop iteration, so the other
      # producers keep being polled. A drain that raises also leaves the close pending, so the
      # events still queued get their callbacks, until the drain fails `CLOSE_DRAIN_ATTEMPTS` times
      # @param state [State] the producer state
      def handle_close_signal(state)
        if drain_producer_queue(state)
          remove_state(state)
        else
          @closes_pending = true
        end
      rescue
        if state.drain_failed! >= CLOSE_DRAIN_ATTEMPTS
          remove_state(state)
        else
          @closes_pending = true
        end

        raise
      end

      # Removes a closing producer from the registry and releases its `unregister`
      # @param state [State] the producer state
      def remove_state(state)
        # Remove producer from registry and clean up
        # If this was the last producer, signal shutdown to stop the thread immediately
        @mutex.synchronize do
          @producers.delete(state.producer_id)
          @ios_dirty = true

          # Stop thread immediately when last producer unregisters to prevent resource leakage
          @shutdown = true if @producers.empty?
        end

        state.close
      end

      # Releases any producer states still registered when the poller thread exits ABNORMALLY (an
      # exception escaped the loop), so callers blocked in `unregister` waiting on their latch are
      # not left hanging. A normal exit clears the registry through the loop and never calls this,
      # which is why no thread-ownership check is needed here.
      def close_all_states
        states = @mutex.synchronize do
          @thread = nil
          to_close = @producers.values
          @producers = {}
          @ios_dirty = true
          to_close
        end

        states.each do |state|
          state.close unless state.closed?
        rescue
          # Ignore errors during cleanup
        end
      end

      # Polls a closing producer's event queue once. Like rdkafka's native polling thread, the
      # close waits until the queue is empty, but undelivered messages can keep it non-empty until
      # `message.timeout.ms`, so one call must not wait for that
      # @param state [State] the producer state
      # @return [Boolean] true when the queue is empty
      def drain_producer_queue(state)
        return true if state.queue_empty?

        state.signal_continue unless state.poll

        state.queue_empty?
      rescue Rdkafka::ClosedProducerError
        # Producer was already closed, nothing more to drain
        true
      end

      # @return [Float] poll_timeout converted to seconds (cached)
      def poll_timeout_s
        @poll_timeout_s ||= Config.config.poll_timeout / 1_000.0
      end
    end
  end
end
