# frozen_string_literal: true

module WaterDrop
  class Producer
    # Transactions related producer functionalities
    module Transactions
      # Contract to validate that input for transactional offset storage is correct
      CONTRACT = Contracts::TransactionalOffset.new

      private_constant :CONTRACT

      # Creates a transaction.
      #
      # Karafka transactions work in a similar manner to SQL db transactions though there are some
      # crucial differences. When you start a transaction, all messages produced during it will
      # be delivered together or will fail together. The difference is, that messages from within
      # a single transaction can be delivered and will have a delivery handle but will be then
      # compacted prior to moving the LSO forward. This means, that not every delivery handle for
      # async dispatches will emit a queue purge error. None for sync as the delivery has happened
      # but they will never be visible by the transactional consumers.
      #
      # Transactions **are** thread-safe however they lock a mutex. This means, that for
      # high-throughput transactional messages production in multiple threads
      # (for example in Karafka), it may be much better to use few instances that can work in
      # parallel.
      #
      # Please note, that if a producer is configured as transactional, it **cannot** produce
      # messages outside of transactions, that is why by default all dispatches will be wrapped
      # with a transaction. One transaction per single dispatch and for `produce_many` it will be
      # a single transaction wrapping all messages dispatches (not one per message).
      #
      # The buffer is producer-level, not transaction-scoped: an abort does not discard messages
      # buffered but not flushed, they go out with a later flush. A flush failing inside the
      # transaction re-buffers what the transaction outcome did not deliver (see {Buffer}). A client
      # reload after a librdkafka error (`reload_on_transaction_fatal_error`) purges the whole
      # buffer.
      #
      # @return Block result or `nil` in case of early break/return
      #
      # @example Simple transaction
      #   producer.transaction do
      #     producer.produce_async(topic: 'topic', payload: 'data')
      #   end
      #
      # @example Aborted transaction - messages producer won't be visible by consumers
      #   producer.transaction do
      #     producer.produce_sync(topic: 'topic', payload: 'data')
      #     raise WaterDrop::AbortTransaction
      #   end
      #
      # @example Use block result last handler to wait on all messages ack
      #   handler = producer.transaction do
      #               producer.produce_async(topic: 'topic', payload: 'data')
      #             end
      #
      #   handler.wait
      def transaction
        unless transactional?
          raise(Errors::ProducerNotTransactionalError, id)
        end

        # This will safely allow us to support one operation transactions so a transactional
        # producer can work without the transactional block if needed
        return yield if @transaction_mutex.owned?

        @transaction_mutex.synchronize do
          committed = false

          ensure_active!

          transactional_instrument(:finished) do
            with_transactional_error_handling(:begin) do
              transactional_instrument(:started) do
                client.begin_transaction
                # Set before the `started` listeners run, so an error raised by one of them still
                # aborts the transaction that has begun
                @transaction_open = true
              end
            end

            result = nil
            finished = false

            begin
              result = yield
              finished = true
            rescue Exception => e
              raise(e)
            ensure
              if !e && !finished
                raise(Errors::EarlyTransactionExitNotAllowedError, id)
              end
            end

            with_transactional_error_handling(:commit) do
              transactional_instrument(:committed) do
                client.commit_transaction
                # Set before the `committed` listeners run, so an error raised by one of them does
                # not re-buffer what has been committed
                committed = true
              end
            end

            # Reset attempts counter on successful transaction commit
            @transaction_fatal_error_attempts = 0

            result
          # We need to handle any interrupt including critical in order not to have the transaction
          # running. This will also handle things like `IRB::Abort`
          rescue Exception => e
            # Neither a transaction that never began nor one the error handling already aborted
            # (abortable error) has anything left to abort: aborting again would fail with an
            # invalid state error that replaces the original one
            unless @transaction_open
              transactional_reload_client_if_needed(e)

              raise
            end

            # This code is a bit tricky. We have an error and when it happens we try to rollback
            # the transaction. However we may end up in a state where transaction aborting itself
            # produces error. In such case we also want to handle it as fatal and reload client.
            # This is why we catch this here
            begin
              with_transactional_error_handling(:abort) do
                # Outside of the `aborted` instrumentation on purpose: that event is supposed to
                # measure `client.abort_transaction`, not our wait
                transactional_await_first_delivery(e)

                transactional_instrument(:aborted) { client.abort_transaction }
              end
            rescue => e
              # If something from rdkafka leaks here, it means there was a non-retryable error that
              # bubbled up. In such cases if we should, we do reload the underling client
              transactional_reload_client_if_needed(e)

              raise
            end

            transactional_reload_client_if_needed(e)

            raise unless e.is_a?(WaterDrop::Errors::AbortTransaction)
          ensure
            @transaction_open = false

            # The first delivery handle is scoped to the transaction that produced it and is only
            # ever read by the abort path (which runs in the rescue above, before this). Clearing it
            # here - on commit, on abort and on a re-raise alike - keeps it from outliving its
            # transaction: otherwise a committed transaction would leave its handle (and everything
            # the delivery report references) pinned to the producer until the next one begins.
            @transaction_first_handle = nil

            # After the rescue above, so a client reload there purges these batches with the rest
            # of the buffer
            transactional_requeue_unflushed(committed)
          end
        end
      end

      # @return [Boolean] true if we are in an active transaction
      def transaction?
        @transaction_mutex.owned?
      end

      # @return [Boolean] Is this producer a transactional one
      def transactional?
        return @transactional unless @transactional.nil?

        @transactional = config.kafka.to_h.key?(:"transactional.id")
      end

      # Checks if we can still retry reloading after a transactional fatal error
      #
      # @return [Boolean] true if we haven't exceeded the max reload attempts yet
      def transactional_retryable?
        @transaction_fatal_error_attempts < config.max_attempts_on_transaction_fatal_error
      end

      # Marks given message as consumed inside of a transaction.
      #
      # @param consumer [#consumer_group_metadata_pointer] any consumer from which we can obtain
      #   the librdkafka consumer group metadata pointer
      # @param message [Karafka::Messages::Message] karafka message
      # @param offset_metadata [String] offset metadata or nil if none
      def transaction_mark_as_consumed(consumer, message, offset_metadata = nil)
        raise Errors::TransactionRequiredError unless @transaction_mutex.owned?

        CONTRACT.validate!(
          {
            consumer: consumer,
            message: message,
            offset_metadata: offset_metadata
          },
          Errors::InvalidTransactionalOffsetError
        )

        details = { message: message, offset_metadata: offset_metadata }

        transactional_instrument(:marked_as_consumed, details) do
          tpl = Rdkafka::Consumer::TopicPartitionList.new
          partition = Rdkafka::Consumer::Partition.new(
            message.partition,
            # +1 because this is next offset from which we will start processing from
            message.offset + 1,
            0,
            offset_metadata
          )

          tpl.add_topic_and_partitions_with_offsets(message.topic, [partition])

          with_transactional_error_handling(:store_offset) do
            client.send_offsets_to_transaction(
              consumer,
              tpl,
              current_variant.max_wait_timeout
            )
          end
        end
      end

      private

      # @return [Boolean] true if the current thread runs a transaction that has begun and was not
      #   aborted yet
      def transaction_open?
        @transaction_open && @transaction_mutex.owned?
      end

      # Runs provided code with a transaction wrapper if transactions are enabled.
      # This allows us to simplify the async and sync batch dispatchers because we can ensure that
      # their internal dispatches will be wrapped only with a single transaction and not
      # a transaction per message
      def with_transaction_if_transactional(...)
        transactional? ? transaction(...) : yield
      end

      # Instruments the transactional operation with producer id
      #
      # @param key [Symbol] transaction operation key
      # @param details [Hash] additional instrumentation details
      def transactional_instrument(key, details = EMPTY_HASH, ...)
        @monitor.instrument("transaction.#{key}", details.merge(producer_id: id), ...)
      end

      # Error handling for transactional operations is a bit special. There are three types of
      # errors coming from librdkafka:
      #   - retryable - indicates that a given operation (like offset commit) can be retried after
      #     a backoff and that is should be operating later as expected. We try to retry those
      #     few times before finally failing.
      #   - fatal - errors that will not recover no matter what (for example being fenced out)
      #   - abortable - error from which we cannot recover but for which we should abort the
      #     current transaction.
      #
      # The code below handles this logic also publishing the appropriate notifications via our
      # notifications pipeline.
      #
      # @param action [Symbol] action type
      # @param allow_abortable [Boolean] should we allow for the abortable flow. This is set to
      #   false internally to prevent attempts to abort from failed abort operations
      def with_transactional_error_handling(action, allow_abortable: true)
        attempt ||= 0
        attempt += 1

        yield
      rescue ::Rdkafka::RdkafkaError => e
        # Decide if there is a chance to retry given error
        do_retry = e.retryable? && attempt < config.max_attempts_on_transaction_command

        @monitor.instrument(
          "error.occurred",
          producer_id: id,
          caller: self,
          error: e,
          type: "transaction.#{action}",
          retry: do_retry,
          attempt: attempt
        )

        if e.fatal?
          # Reload the client on fatal errors if requested
          transactional_reload_client_if_needed(e)

          raise
        end

        if do_retry
          # Backoff more and more before retries
          sleep((config.wait_backoff_on_transaction_command / 1_000.0) * attempt)

          retry
        end

        if e.abortable? && allow_abortable
          # Always attempt to abort but if aborting fails with an abortable error, do not attempt
          # to abort from abort as this could create an infinite loop
          #
          # We deliberately do NOT wait for the first delivery here (unlike the abort in
          # `#transaction`): we only get here because librdkafka reported an abortable error, so the
          # transaction is already in an error state where it no longer delivers. The queued messages
          # are purged by the abort itself, so the handle would never resolve and we would just stall
          # for the whole `wait_timeout_on_transaction_abort` on a path that is already recovering.
          with_transactional_error_handling(:abort, allow_abortable: false) do
            transactional_instrument(:aborted) { client.abort_transaction }
          end

          @transaction_open = false
        end

        raise
      end

      # Waits (bounded) for the first delivery of the current transaction before we abort it.
      #
      # librdkafka only marks a transaction as ongoing at the coordinator once the
      # `AddPartitionsToTxn` **response** comes back, but it fires `EndTxn` as soon as that request
      # has merely been **sent** (it gates on `txn_req_cnt`, bumped on send). Aborting with the
      # first produce still in flight can therefore reach a coordinator that does not yet consider
      # the transaction started, which fails the abort with a fatal `INVALID_TXN_STATE`. See
      # https://github.com/confluentinc/librdkafka/issues/4849
      #
      # A delivered message proves its partition completed registration, and that alone puts the
      # transaction in an `ongoing` state at the coordinator - so a single acknowledged delivery is
      # enough to make `EndTxn` valid, regardless of how many partitions the transaction spans.
      #
      # This is best-effort and never fatal: if the delivery does not materialize within the timeout
      # (broker down, message timeout, purge) we abort exactly as before rather than hanging. The
      # fatal, should it still happen, remains recoverable through the client reload.
      #
      # @param error [Exception] the error that is causing us to abort this transaction
      def transactional_await_first_delivery(error)
        handle = @transaction_first_handle
        timeout = config.wait_timeout_on_transaction_abort

        return if handle.nil?
        return if timeout.zero?
        # Only worth waiting when the transaction is still healthy, that is when we abort because the
        # user asked us to (`AbortTransaction`) or because their own code raised. Once librdkafka
        # itself reported an error, the transaction no longer delivers: the queued messages are
        # purged by the abort, so this handle would never resolve and we would stall for the full
        # timeout on a path that is already recovering from an error.
        return if transactional_error?(error)

        # An already delivered handle (the common case - any sync dispatch, or a transaction that did
        # some work before aborting) short-circuits inside `#wait` itself, so there is nothing to
        # guard against here: it returns immediately without blocking.
        wait(handle, max_wait_timeout: timeout, raise_response_error: false)
      rescue ::Rdkafka::AbstractHandle::WaitTimeoutError, ::Rdkafka::RdkafkaError
        # These two mean the same thing for us: we could not confirm the registration, either because
        # the delivery did not arrive in time or because it failed outright. Aborting is still the
        # right move, we just lose the mitigation for this one transaction.
        #
        # Deliberately narrow. A broader rescue would also swallow bugs of our own making (a
        # `NoMethodError` on a handle we mis-tracked, say) and turn them into a silently skipped
        # mitigation that nobody would ever notice.
        nil
      end

      # @param error [Exception] error that caused the abort
      # @return [Boolean] did this error come from librdkafka, meaning the transaction is already in
      #   an error state and will not deliver anything anymore
      def transactional_error?(error)
        return true if error.is_a?(::Rdkafka::RdkafkaError)

        error.cause.is_a?(::Rdkafka::RdkafkaError)
      end

      # Reloads the underlying client instance if needed and allowed
      #
      # This should be used only in transactions as only then we can get fatal transactional
      # errors and we can safely reload the client.
      #
      # @param error [Exception] any error that was raised
      #
      # @note We only reload on rdkafka errors that are a cause on messages dispatches.
      # Because we reload on any errors where cause is `Rdkafka::RdkafkaError` (minus exclusions)
      # this in theory can cause reload if it was something else that raised those in transactions,
      # for example Karafka. This is a trade-off. Since any error anyhow will cause a rollback,
      # putting aside performance implication of closing and reconnecting, this should not be an
      # issue.
      def transactional_reload_client_if_needed(error)
        rd_error = error.is_a?(Rdkafka::RdkafkaError) ? error : error.cause

        return unless rd_error.is_a?(Rdkafka::RdkafkaError)
        return unless config.reload_on_transaction_fatal_error
        return if config.non_reloadable_errors.include?(rd_error.code)

        # Check if we've exceeded max reload attempts
        return unless transactional_retryable?
        # We bubble up transactional errors, so there are cases where when fencing is not
        # considered a non-reloadable, two layers of error handling would attempt to reload the
        # client causing double reload. This halts reload if we're in a configured state as it
        # means, we've already reloaded and we are not even yet connected
        return if @status.configured?

        # Increment attempts before reload
        @transaction_fatal_error_attempts += 1

        @operating_mutex.synchronize do
          # Emit producer.reload event before reload
          # Users can subscribe to this event and modify event[:caller].config.kafka to change
          # producer config. This is useful for escaping fencing loops by changing transactional.id
          @monitor.instrument(
            "producer.reload",
            producer_id: id,
            error: rd_error,
            attempt: @transaction_fatal_error_attempts,
            caller: self
          )

          # Clear cached state that depends on config
          # We always clear @transactional as it might have been modified via the event
          @transactional = nil

          @monitor.instrument(
            "producer.reloaded",
            producer_id: id,
            attempt: @transaction_fatal_error_attempts
          ) do
            reload!
          end
        end

        # Wait before continuing to avoid rapid reload loops
        sleep(config.wait_backoff_on_transaction_fatal_error / 1_000.0)
      end
    end
  end
end
