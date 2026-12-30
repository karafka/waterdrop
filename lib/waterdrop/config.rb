# frozen_string_literal: true

# Configuration and descriptions are based on the delivery boy zendesk gem
# @see https://github.com/zendesk/delivery_boy
module WaterDrop
  # Configuration object for setting up all options required by WaterDrop
  class Config
    include ::Karafka::Core::Configurable

    # Defaults for kafka settings, that will be overwritten only if not present already
    KAFKA_DEFAULTS = {
      "client.id": "waterdrop",
      # emit librdkafka statistics every five seconds. This is used in instrumentation.
      # When disabled, part of metrics will not be published and available.
      "statistics.interval.ms": 5_000,
      # We set it to a value that is lower than `max_wait_timeout` to have a final verdict upon
      # sync delivery
      "message.timeout.ms": 150_000,
      # Must be more or equal to `message.timeout.ms` defaults
      "transaction.timeout.ms": 165_000,
      # Lowers latency. Default in newer librdkafka but we want to make sure it is shipped to
      # users despite what librdkafka they run on
      "socket.nagle.disable": true
    }.freeze

    private_constant :KAFKA_DEFAULTS

    # WaterDrop options
    #
    # option [String] id of the producer. This can be helpful when building producer specific
    #   instrumentation or loggers. It is not the kafka client id. It is an id that should be
    #   unique for each of the producers
    setting(
      :id,
      default: false,
      constructor: ->(id) { id || "waterdrop-#{SecureRandom.hex(6)}" }
    )
    # option [Instance] logger that we want to use
    # Due to how rdkafka works, this setting is global for all the producers
    setting(
      :logger,
      default: false,
      constructor: ->(logger) { logger || Logger.new($stdout, level: Logger::WARN) }
    )
    # option [Instance] monitor that we want to use. See instrumentation part of the README for
    #   more details
    setting(
      :monitor,
      default: false,
      constructor: ->(monitor) { monitor || WaterDrop::Instrumentation::Monitor.new }
    )
    # option [Integer] max payload size allowed for delivery to Kafka
    setting :max_payload_size, default: 1_000_012
    # option [Integer] Wait that long for the delivery report or raise an error if this takes
    #   longer than the timeout ms.
    setting :max_wait_timeout, default: 180_000
    # option [Boolean] should we upon detecting full librdkafka queue backoff and retry or should
    #   we raise an exception.
    #   When this is set to `true`, upon full queue, we won't raise an error. There will be error
    #   in the `error.occurred` notification pipeline with a proper type as while this is
    #   recoverable, in a high number it still may mean issues.
    #   Waiting is one of the recommended strategies.
    setting :wait_on_queue_full, default: true
    # option [Integer] how long (in ms) should we backoff before a retry when queue is full
    #   The retry will happen with the same message and backoff should give us some time to
    #   dispatch previously buffered messages.
    setting :wait_backoff_on_queue_full, default: 100
    # option [Numeric] how many ms should we wait with the backoff on queue having space for
    # more messages before re-raising the error.
    setting :wait_timeout_on_queue_full, default: 10_000
    # option [Boolean] should we instrument non-critical, retryable queue full errors
    setting :instrument_on_wait_queue_full, default: true
    # option [Numeric] How long to wait before retrying a retryable transaction related error
    setting :wait_backoff_on_transaction_command, default: 500
    # option [Numeric] How many times to retry a retryable transaction related error before
    #   giving up
    setting :max_attempts_on_transaction_command, default: 5
    # When a fatal transactional error occurs, should we close and recreate the underlying producer
    # to keep going or should we stop. Since we will open a new instance and the failed transaction
    # anyhow rolls back, we should be able to safely reload.
    setting :reload_on_transaction_fatal_error, default: true
    # option [Boolean] When a fatal error occurs on idempotent producer, should we automatically
    #   close and recreate the underlying producer to recover and continue sending messages. This
    #   allows automatic recovery from fatal librdkafka errors in idempotent producers.
    setting :reload_on_idempotent_fatal_error, default: false
    # option [Numeric] How long to wait (in ms) before retrying after reloading on idempotent
    #   fatal error. This backoff prevents rapid reload loops from overloading the system.
    setting :wait_backoff_on_idempotent_fatal_error, default: 5_000
    # option [Integer] How many times to attempt reloading on idempotent fatal error before giving
    #   up. This prevents infinite reload loops if the producer never recovers.
    setting :max_attempts_on_idempotent_fatal_error, default: 5
    # option [Numeric] How long to wait (in ms) before continuing after reloading on transactional
    #   fatal error. This backoff prevents rapid reload loops from overloading the system.
    setting :wait_backoff_on_transaction_fatal_error, default: 1_000
    # option [Integer] How many times to attempt reloading on transactional fatal error before
    #   giving up. This prevents infinite reload loops if the producer never recovers.
    setting :max_attempts_on_transaction_fatal_error, default: 10
    # option [Numeric] How long to wait **at most** (in ms) for the first delivery of a transaction
    #   to be acknowledged before we abort that transaction. `0` (the default) disables the wait.
    #
    #   This is a ceiling, not a fixed delay: the wait ends as soon as the delivery is acknowledged,
    #   which under normal conditions is immediate. The full timeout is only ever spent when the
    #   delivery never arrives at all.
    #
    #   This is an opt-in mitigation for a librdkafka defect. librdkafka only flags a transaction as
    #   ongoing at the coordinator once the `AddPartitionsToTxn` **response** arrives, but it sends
    #   `EndTxn` as soon as that request has merely been **sent**. Aborting with the first produce
    #   still in flight can therefore hit a coordinator that does not consider the transaction
    #   started yet, failing the abort with a fatal `INVALID_TXN_STATE`. The abort can also fail
    #   silently: if the `AddPartitionsToTxn` response lands only as the abort runs, librdkafka
    #   skips `EndTxn` and reports success while the coordinator keeps the transaction open. A
    #   later transaction usually closes that open one; only if none completes before
    #   `transaction.timeout.ms` does the coordinator time it out and fence the producer.
    #   See https://github.com/confluentinc/librdkafka/issues/4849 (fixed upstream in
    #   https://github.com/confluentinc/librdkafka/pull/5678, planned for its 2.17.0 release).
    #
    #   A single acknowledged delivery proves its partition completed registration, and that alone
    #   makes the coordinator accept `EndTxn` - no matter how many partitions the transaction spans.
    #   So waiting for one delivery before aborting closes the race and prevents both outcomes.
    #
    #   It is off by default because it changes abort semantics: waiting for that ack means the
    #   first message is actually **delivered** (aborted, so invisible to `read_committed`
    #   consumers) instead of being **purged**. Its delivery handle then reports a real offset
    #   rather than a `Purged in queue` error, and no `message.purged` event is emitted for it,
    #   while the remaining messages of the same transaction are still purged. Enable this only if
    #   you hit the defect and prefer that trade over the fatal (which stays recoverable through
    #   `reload_on_transaction_fatal_error` either way).
    #
    #   The wait is bounded and best-effort: if it expires (broker down, message timeout) we abort
    #   exactly as if it were disabled.
    setting :wait_timeout_on_transaction_abort, default: 0
    # option [Array<Symbol>] List of fatal error codes that should NOT trigger producer reload.
    #   These errors represent states that cannot be recovered by simply recreating the client.
    #
    #   WARNING: Modifying this setting can cause infinite reload loops if not properly understood.
    #   The default includes :fenced errors because:
    #   - Fencing occurs when another producer with the same transactional.id takes over
    #   - Fencing also occurs when the broker aborts a transaction that exceeded
    #     `transaction.timeout.ms`. Both cases raise the same :fenced error, so WaterDrop cannot
    #     tell them apart
    #   - After a takeover this is an unrecoverable state - reloading won't help as the other
    #     producer is active
    #   - Attempting to reload on fenced errors creates: produce -> fenced -> reload -> produce ->
    #     fenced -> reload (infinite loop)
    #
    #   Only remove :fenced from this list if each transactional.id is used by one producer at a
    #   time (e.g., coordinated transactional.id assignment). Otherwise a reload fences the newer
    #   producer and the two can keep fencing each other for as long as both run. In most cases,
    #   you should keep the default value.
    setting :non_reloadable_errors, default: %i[fenced]
    # option [Integer] Idle disconnect timeout in milliseconds. When set to 0, idle disconnection
    #   is disabled. When set to a positive value, WaterDrop will automatically disconnect
    #   producers that haven't sent any messages for the specified time period. This helps preserve
    #   TCP connections in low-intensity scenarios. Minimum value is 30 seconds (30_000 ms) to
    #   prevent overly aggressive disconnections.
    setting :idle_disconnect_timeout, default: 0
    # option [Integer, nil] Time-to-live (in ms) of the partition count cache used to route
    #   messages with `partition_key`. When `nil` (default), the karafka-rdkafka value is left
    #   untouched. Due to how rdkafka works, this setting is global for all the producers and the
    #   last producer set up with a non-nil value wins.
    setting :partition_count_cache_ttl_ms, default: nil

    # option [Karafka::Core::Monitoring::StatisticsDecorator] decorator instance used to compute
    #   deltas (_d) and freeze durations (_fd) on raw librdkafka statistics. The default is
    #   pre-configured with `only_keys` covering keys used by the built-in Datadog metrics
    #   listener and `excluded_keys` skipping subtrees not needed by producers (topics, broker
    #   window stats). Users who need additional decorated keys or full decoration can provide
    #   a custom decorator instance.
    setting(
      :statistics_decorator,
      default: false,
      constructor: lambda { |decorator|
        decorator || ::Karafka::Core::Monitoring::StatisticsDecorator.new(
          only_keys: %w[tx txretries txerrs rxerrs],
          excluded_keys: %w[int_latency outbuf_latency rtt throttle req toppars topics]
        )
      }
    )

    # option [Boolean] should we send messages. Setting this to false can be really useful when
    #   testing and or developing because when set to false, won't actually ping Kafka but will
    #   run all the validations, etc
    setting :deliver, default: true
    # option [Class] class for usage when creating the underlying client used to dispatch messages
    setting :client_class, default: Clients::Rdkafka
    # rdkafka options
    # See https://github.com/edenhill/librdkafka/blob/master/CONFIGURATION.md
    setting :kafka, default: {}
    # Middleware chain that can be expanded with useful middleware steps
    setting(
      :middleware,
      default: false,
      constructor: ->(middleware) { middleware || WaterDrop::Middleware.new }
    )

    # Namespace for oauth related configuration
    setting :oauth do
      # option [false, #call] Listener for using oauth bearer. This listener will be able to
      #   get the client name to decide whether to use a single multi-client token refreshing
      #   or have separate tokens per instance.
      setting :token_provider_listener, default: false
    end

    # Namespace for polling configuration
    setting :polling do
      # option [Symbol] Polling mode for handling producer callbacks
      # :fd - uses a single global Ruby thread with IO.select-based multiplexing (default)
      # :thread - uses librdkafka's native background polling threads
      setting :mode, default: :fd

      # option [WaterDrop::Polling::Poller, nil] Custom poller instance for isolation
      # When nil (default), uses the global singleton poller shared by all FD-mode producers
      # When set to a Poller instance, uses that dedicated poller for this producer only
      # This allows isolating producers from each other's callback processing
      # Only valid when mode is :fd
      setting :poller, default: nil

      # Namespace for FD-based polling configuration (only used when mode is :fd)
      setting :fd do
        # option [Integer] Max milliseconds to poll a single producer before rotating to the next
        # This prevents any single producer from monopolizing the polling thread
        setting :max_time, default: 100

        # option [Integer] Interval in milliseconds for periodic polling of idle producers
        # When one producer is busy, other producers still need to be polled periodically
        # to ensure OAuth token refresh and statistics callbacks fire on time
        setting :periodic_poll_interval, default: 1_000
      end
    end

    # Configuration method
    # @yield Runs a block of code providing a config singleton instance to it
    # @yieldparam [WaterDrop::Config] WaterDrop config instance
    def setup
      configure do |config|
        yield(config)

        merge_kafka_defaults!(config)

        Contracts::Config.new.validate!(config.to_h, Errors::InvalidConfigurationError)

        ::Rdkafka::Config.logger = config.logger

        if config.partition_count_cache_ttl_ms
          ::Rdkafka::Config.partition_count_cache_ttl_ms = config.partition_count_cache_ttl_ms
        end
      end

      self
    end

    private

    # Propagates the kafka setting defaults unless they are already present
    # This makes it easier to set some values that users usually don't change but still allows them
    # to overwrite the whole hash if they want to
    # @param config [Karafka::Core::Configurable::Node] config of this producer
    def merge_kafka_defaults!(config)
      # Duplicate the kafka config so we can mutate it internally if needed without polluting the
      # user provided object
      config.kafka = config.kafka.dup

      KAFKA_DEFAULTS.each do |key, value|
        next if config.kafka.key?(key)

        config.kafka[key] = value
      end
    end
  end
end
