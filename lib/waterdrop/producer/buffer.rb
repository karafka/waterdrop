# frozen_string_literal: true

module WaterDrop
  class Producer
    # Component for buffered operations
    #
    # The buffer belongs to the producer, not to a transaction: messages buffered but not flushed
    # in a transaction that aborts stay in the buffer and go out with a later flush.
    #
    # A flush that fails partway through its batch inside a transaction re-buffers its messages
    # when the transaction ends: on commit only those not dispatched before the failure (the
    # dispatched ones are committed), on abort all of them.
    #
    # @note A client reload purges the whole buffer and emits `buffer.purged`, the batches of
    #   failed flushes included. With `reload_on_transaction_fatal_error` (default) it runs when a
    #   transaction fails on a librdkafka error not listed in `non_reloadable_errors`, and with
    #   `reload_on_idempotent_fatal_error` on a fatal error of an idempotent producer.
    module Buffer
      # Adds given message into the internal producer buffer without flushing it to Kafka
      #
      # @param message [Hash] hash that complies with the {Contracts::Message} contract
      # @raise [Errors::InvalidMessageError] When provided message details are invalid and the
      #   message could not be sent to Kafka
      def buffer(message)
        ensure_active!

        # The append runs under @buffer_mutex because flush/purge/close swap @messages for a fresh
        # array under the same lock. Without it, a concurrent swap between reading @messages and
        # appending would land the message in the orphaned old array and silently lose it.
        #
        # The liveness check is repeated under the same lock because `close` marks the producer
        # `:closing` before its final flush acquires @buffer_mutex. Checking only above the lock
        # would let a close complete in between, stranding the message in a closed producer's
        # buffer while this call returned success.
        @monitor.instrument(
          "message.buffered",
          producer_id: id,
          message: message,
          buffer: @messages
        ) do
          @buffer_mutex.synchronize do
            ensure_active!
            @messages_mutex.synchronize { @messages << message }
          end
        end
      end

      # Adds given messages into the internal producer buffer without flushing them to Kafka
      #
      # @param messages [Array<Hash>] array with messages that comply with the
      #   {Contracts::Message} contract
      # @raise [Errors::InvalidMessageError] When any of the provided messages details are invalid
      #   and the message could not be sent to Kafka
      def buffer_many(messages)
        ensure_active!

        # The concat runs under @buffer_mutex for the same reason as #buffer: flush/purge/close swap
        # @messages under the lock, so an unguarded concat could append into an array that has just
        # been captured for dispatch (or discarded), silently losing the messages. The liveness
        # check is repeated under the lock for the same reason as in #buffer: a close that
        # completes between the check above and the lock would otherwise strand the batch.
        @monitor.instrument(
          "messages.buffered",
          producer_id: id,
          messages: messages,
          buffer: @messages
        ) do
          @buffer_mutex.synchronize do
            ensure_active!
            @messages_mutex.synchronize { @messages.concat(messages) }
          end

          messages
        end
      end

      # Flushes the internal buffer to Kafka in an async way
      # @return [Array<Rdkafka::Producer::DeliveryHandle>] delivery handles for messages that were
      #   flushed
      def flush_async
        @monitor.instrument(
          "buffer.flushed_async",
          producer_id: id,
          messages: messages
        ) { flush_buffer(false) }
      end

      alias_method :flush, :flush_async

      # Flushes the internal buffer to Kafka in a sync way
      # @return [Array<Rdkafka::Producer::DeliveryHandle>] delivery handles for messages that were
      #   flushed (handles are in final state, call `#create_result` to get delivery report)
      def flush_sync
        @monitor.instrument(
          "buffer.flushed_sync",
          producer_id: id,
          messages: messages
        ) { flush_buffer(true) }
      end

      alias_method :flush!, :flush_sync

      private

      # Method for triggering the buffer
      # @param sync [Boolean] should it flush in a sync way
      # @return [Array<Rdkafka::Producer::DeliveryHandle>] delivery handles (in final state for
      #   sync, pending for async)
      # @raise [Errors::ProduceManyError] when there was a failure in flushing
      # @raise [Errors::ProducerClosedError] when the producer got closed during flushing
      # @note We use this method underneath to provide a different instrumentation for sync and
      #   async flushing within the public API
      def flush_buffer(sync)
        fresh = nil
        requeued = nil
        data_for_dispatch = []

        @buffer_mutex.synchronize do
          @messages_mutex.synchronize do
            requeued = @requeued
            @requeued = []
            fresh = @messages
            @messages = []
          end
        end

        # Middleware runs exactly once per message: on the fresh messages here, never again on the
        # already-transformed ones coming back from a failed flush, which a second pass would
        # corrupt.
        #
        # A middleware step raising here (a serializer, encryptor or schema lookup failing) would
        # otherwise destroy both buffers, since they were emptied above and nothing has been
        # dispatched yet to recover them from. Messages are run one by one so that on failure the
        # ones whose chain completed are kept as returned and are not transformed again, while the
        # failing one and those after it stay on the middleware path. The failing one is not
        # requeued because that would dispatch it without the rest of its chain.
        #
        # Known edge case (#46840): the failing message is re-buffered in whatever state its chain
        # left it. Copy-style steps leave it untouched, but in-place steps that ran before the
        # raising one leave it partially transformed, and the next flush runs its full chain again.
        # We accept this rather than snapshotting every message before its run, which would cost a
        # copy per message on the success path as well. See Middleware#run.
        processed = []

        begin
          fresh.each { |message| processed << middleware.run(message) }
        rescue
          restore_undispatched(fresh.drop(processed.size), requeued.concat(processed))

          raise
        end

        data_for_dispatch = requeued.concat(processed)

        # Do nothing if nothing to flush
        return data_for_dispatch if data_for_dispatch.empty?

        # Messages buffered through a variant carry its topic config (see Variant#buffer). The rest
        # were buffered through the producer and must not pick up the flushing variant's one.
        unless current_variant.default?
          default_topic_config = @default_variant.topic_config

          data_for_dispatch = data_for_dispatch.map do |message|
            next message if message.key?(:topic_config)

            message = message.dup
            message[:topic_config] = default_topic_config
            message
          end
        end

        if sync
          produce_many_sync(data_for_dispatch, run_middleware: false)
        else
          produce_many_async(data_for_dispatch, run_middleware: false)
        end
      rescue Errors::ProduceManyError, Errors::ProducerClosedError => e
        # A dispatch failed partway through the batch, either on an inline error or because a
        # concurrent close stopped it. Re-buffer the messages that never reached librdkafka so a
        # partial failure does not silently drop valid buffered messages. For a regular producer
        # `e.dispatched` holds the handles already created, so only the remainder is restored. The
        # transaction `produce_many_*` opened for this flush alone has already been aborted, so all
        # of it is restored. Inside a user transaction, its outcome decides whether the dispatched
        # messages reach consumers, so the re-buffer waits until it ends (see
        # #transactional_requeue_unflushed).
        if transaction_open?
          @buffer_mutex.synchronize do
            @messages_mutex.synchronize do
              @transaction_unflushed << [data_for_dispatch, e.dispatched.size]
            end
          end
        else
          requeue_unflushed(transactional? ? data_for_dispatch : data_for_dispatch.drop(e.dispatched.size))
        end

        raise
      rescue Errors::InvalidMessageError, Errors::InvalidConfigurationError
        # Validation (of messages, or of the kafka config when the client is built) runs before
        # anything is dispatched, so nothing reached librdkafka. Restore the whole batch instead of
        # dropping valid messages.
        requeue_unflushed(data_for_dispatch)

        raise
      end

      # Puts both sets back after a failure that happened before anything reached librdkafka. They
      # go to different buffers because middleware has run on one of them and not the other, which
      # is what keeps it applied exactly once per message.
      #
      # @param fresh [Array<Hash>] messages whose middleware chain has not completed
      # @param requeued [Array<Hash>] already middleware-processed messages
      def restore_undispatched(fresh, requeued)
        @buffer_mutex.synchronize do
          @messages_mutex.synchronize do
            @messages.unshift(*fresh)
            @requeued.unshift(*requeued)
          end
        end
      end

      # Puts not-yet-dispatched messages back at the front of the retry buffer (preserving their
      # original order relative to each other), so a failed flush does not lose them.
      #
      # @param messages [Array<Hash>] already middleware-processed messages to restore
      def requeue_unflushed(messages)
        return if messages.empty?

        @buffer_mutex.synchronize do
          @messages_mutex.synchronize { @requeued.unshift(*messages) }
        end
      end

      # Re-buffers the batches of the flushes that failed inside the user transaction that has just
      # ended. A commit made the messages dispatched before each failure visible, so sending them
      # again would duplicate them and only the rest is restored. An abort rolled them back, so all
      # of each batch is restored.
      #
      # @param committed [Boolean] did the transaction commit
      def transactional_requeue_unflushed(committed)
        return if @transaction_unflushed.empty?

        @buffer_mutex.synchronize do
          @messages_mutex.synchronize do
            messages = @transaction_unflushed.flat_map do |batch, dispatched|
              committed ? batch.drop(dispatched) : batch
            end

            @transaction_unflushed = []
            @requeued.unshift(*messages)
          end
        end
      end
    end
  end
end
