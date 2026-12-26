# frozen_string_literal: true

describe WaterDrop::Producer::Buffer do
  before do
    @producer = build(:producer)
    @invalid_error = WaterDrop::Errors::InvalidMessageError
  end

  after do
    @producer.purge
    @producer.close
  end

  # Drives the race this guards against: a producer that is closed after #buffer/#buffer_many pass
  # their liveness check but before the append acquires @buffer_mutex. Holding the mutex parks the
  # buffering thread exactly in that window, so the close it would otherwise race with is observed
  # deterministically rather than by timing luck.
  def buffer_racing_close(producer)
    buffer_mutex = producer.instance_variable_get(:@buffer_mutex)
    status = producer.instance_variable_get(:@status)
    error = nil

    buffer_mutex.lock

    thread = Thread.new do
      yield
    rescue WaterDrop::Errors::ProducerClosedError => e
      error = e
    end

    # Parked on @buffer_mutex means the liveness check above it has already passed
    wait_until { thread.status == "sleep" }

    # What `close` reaches before its final flush takes the same mutex
    status.closing!
    status.closed!

    buffer_mutex.unlock
    thread.join

    error
  end

  describe "#buffer" do
    context "when producer is closed" do
      before { @producer.close }

      it do
        @message = build(:valid_message)
        assert_raises(WaterDrop::Errors::ProducerClosedError) { @producer.buffer(@message) }
      end
    end

    context "when the producer is closed between the liveness check and the append" do
      it "expect to raise instead of stranding the message in a closed producer" do
        @message = build(:valid_message)

        error = buffer_racing_close(@producer) { @producer.buffer(@message) }

        assert_instance_of(WaterDrop::Errors::ProducerClosedError, error)
        assert_empty(@producer.instance_variable_get(:@messages))
      end
    end

    context "when message is invalid" do
      before do
        @message = build(:invalid_message)
      end

      it { @producer.buffer(@message) }

      it "expect to raise on attempt to flush" do
        @producer.buffer(@message)
        assert_raises(@invalid_error) { @producer.flush_async }
      end
    end

    context "when message is valid" do
      before do
        @message = build(:valid_message)
      end

      it { assert_includes(@producer.buffer(@message), @message) }
    end

    context "with middleware" do
      before do
        @message = build(:valid_message)

        @middleware = lambda do |message|
          message[:payload] += "test "
          message
        end

        @producer.middleware.append(@middleware)
      end

      it "expect to run middleware only once during the flow" do
        @producer.buffer(@message)
        @producer.flush_async

        assert_equal(1, @message[:payload].scan("test").size)
      end
    end
  end

  describe "#buffer_many" do
    context "when the producer is closed between the liveness check and the append" do
      it "expect to raise instead of stranding the messages in a closed producer" do
        @messages = [build(:valid_message)]

        error = buffer_racing_close(@producer) { @producer.buffer_many(@messages) }

        assert_instance_of(WaterDrop::Errors::ProducerClosedError, error)
        assert_empty(@producer.instance_variable_get(:@messages))
      end
    end

    context "when producer is closed" do
      before { @producer.close }

      it do
        @messages = [build(:valid_message)]
        assert_raises(WaterDrop::Errors::ProducerClosedError) { @producer.buffer_many(@messages) }
      end
    end

    context "when we have several invalid messages" do
      before do
        @messages = Array.new(10) { build(:invalid_message) }
      end

      it { @producer.buffer_many(@messages) }

      it "expect to validate on flush" do
        @producer.buffer_many(@messages)
        assert_raises(@invalid_error) { @producer.flush_async }
      end
    end

    context "when the last message out of a batch is invalid" do
      before do
        @messages = [build(:valid_message), build(:invalid_message)]
      end

      it { @producer.buffer_many(@messages) }

      it "expect to validate on flush" do
        @producer.buffer_many(@messages)
        assert_raises(@invalid_error) { @producer.flush_async }
      end
    end

    context "when we have several valid messages" do
      before do
        @messages = Array.new(10) { build(:valid_message) }
      end

      it "expect all the results to be buffered" do
        assert_equal(@messages, @producer.buffer_many(@messages))
      end
    end

    context "with middleware" do
      before do
        @message = build(:valid_message)

        @middleware = lambda do |message|
          message[:payload] += "test "
          message
        end

        @producer.middleware.append(@middleware)
      end

      it "expect to run middleware only once during the flow" do
        @producer.buffer_many([@message])
        @producer.flush_async

        assert_equal(1, @message[:payload].scan("test").size)
      end
    end
  end

  # Regression for the lost-update race: #buffer / #buffer_many must mutate the shared @messages
  # buffer under @buffer_mutex. flush/purge/close swap @messages for a fresh array under that lock,
  # so an unguarded append could land in the orphaned old array and be silently dropped. We prove
  # the guard deterministically by holding @buffer_mutex and asserting the mutation cannot proceed
  # until it is released (without the guard it completes immediately despite the held lock).
  describe "buffer mutation locking" do
    it "performs the #buffer append while holding @buffer_mutex" do
      buffer_mutex = @producer.instance_variable_get(:@buffer_mutex)
      done = false

      buffer_mutex.lock

      worker = Thread.new do
        @producer.buffer(build(:valid_message))
        done = true
      end

      # Give the worker ample time to reach (and, with the guard, block on) the append.
      sleep(0.2)
      blocked = !done

      buffer_mutex.unlock
      worker.join(5)

      assert(blocked, "#buffer must block on @buffer_mutex while it is held")
      assert(done)
      refute_empty(@producer.messages)
    end

    it "performs the #buffer_many concat while holding @buffer_mutex" do
      buffer_mutex = @producer.instance_variable_get(:@buffer_mutex)
      done = false

      buffer_mutex.lock

      worker = Thread.new do
        @producer.buffer_many([build(:valid_message), build(:valid_message)])
        done = true
      end

      sleep(0.2)
      blocked = !done

      buffer_mutex.unlock
      worker.join(5)

      assert(blocked, "#buffer_many must block on @buffer_mutex while it is held")
      assert(done)
      assert_equal(2, @producer.messages.size)
    end
  end

  describe "buffer snapshots for readers" do
    context "when threads buffer while others read #messages" do
      it "expect readers not to fail and no message to be lost" do
        producer = @producer
        errors = Queue.new

        message = build(:valid_message)

        writers = Array.new(4) do
          Thread.new { 2_000.times { producer.buffer(message) } }
        end

        readers = Array.new(2) do
          Thread.new do
            while writers.any?(&:alive?)
              begin
                errors << "nil entry" if producer.messages.any?(&:nil?)
              rescue => e
                errors << e
              end
            end
          end
        end

        writers.each(&:join)
        readers.each(&:join)

        assert_empty(Array.new(errors.size) { errors.pop })
        assert_equal(8_000, producer.messages.size)
      end
    end

    context "when disconnect holds the buffer lock" do
      before { @producer.produce_sync(build(:valid_message)) }

      it "expect a listener on its thread to read #messages" do
        read = nil
        @producer.monitor.subscribe("producer.disconnecting") { read = @producer.messages }

        assert(@producer.disconnect)
        assert_equal([], read)
      end

      it "expect another thread to read #messages without waiting for it" do
        producer = @producer
        reader = nil
        joined = nil
        producer.monitor.subscribe("producer.disconnecting") do
          reader = Thread.new { producer.messages }
          joined = reader.join(5)
        end

        assert(producer.disconnect)
        assert(joined, "the reader must not wait for the lock held by disconnect")
        assert_equal([], reader.value)
      end
    end

    context "when #messages is called from a signal trap" do
      before { @previous_trap = Signal.trap("USR1", "DEFAULT") }

      after { Signal.trap("USR1", @previous_trap) }

      it "expect it to return the buffer" do
        producer = @producer
        message = build(:valid_message)
        producer.buffer(message)
        result = nil
        Signal.trap("USR1") do
          result = producer.messages
        rescue => e
          result = e
        end

        Process.kill("USR1", Process.pid)
        wait_until(timeout: 5, interval: 0.01) { result }

        assert_equal([message], result)
      end
    end
  end

  describe "#flush_async" do
    context "when there are no messages in the buffer" do
      it { assert_equal([], @producer.flush_async) }
    end

    context "when there are messages in the buffer" do
      before { @producer.buffer(build(:valid_message)) }

      it { assert_kind_of(Rdkafka::Producer::DeliveryHandle, @producer.flush_async[0]) }
      it { assert_empty(@producer.tap(&:flush_async).messages) }
    end

    context "when an error occurred during flushing" do
      before do
        @error = Rdkafka::RdkafkaError.new(0)
      end

      it do
        @producer.client.stubs(:produce).raises(@error)
        @producer.buffer(build(:valid_message))
        assert_raises(WaterDrop::Errors::ProduceManyError) { @producer.flush_async }
      end
    end
  end

  describe "#flush_sync" do
    context "when there are no messages in the buffer" do
      it { assert_equal([], @producer.flush_sync) }
    end

    context "when there are messages in the buffer" do
      before { @producer.buffer(build(:valid_message)) }

      it { assert_kind_of(Rdkafka::Producer::DeliveryHandle, @producer.flush_sync[0]) }
      it { assert_empty(@producer.tap(&:flush_sync).messages) }
    end

    context "when an error occurred during flushing" do
      before do
        @error = Rdkafka::RdkafkaError.new(0)
      end

      it do
        @producer.client.stubs(:produce).raises(@error)
        @producer.buffer(build(:valid_message))
        assert_raises(WaterDrop::Errors::ProduceManyError) { @producer.flush_sync }
      end
    end
  end

  context "when we have data in the buffer" do
    before { @producer.buffer(build(:valid_message)) }

    it "expect not to allow for a disconnect" do
      refute(@producer.disconnect)
    end
  end

  describe "a flush racing close" do
    before do
      @batch = Array.new(5) { build(:valid_message) }
      @producer.buffer_many(@batch)
      close_during_produce(@producer, 2)
    end

    it "restores only the undispatched remainder on flush_sync" do
      error = assert_raises(WaterDrop::Errors::ProducerClosedError) { @producer.flush_sync }

      assert_equal(2, error.dispatched.size)
      assert_equal(@batch.drop(2), @producer.messages)
    end

    it "restores only the undispatched remainder on flush_async" do
      error = assert_raises(WaterDrop::Errors::ProducerClosedError) { @producer.flush_async }

      assert_equal(2, error.dispatched.size)
      assert_equal(@batch.drop(2), @producer.messages)
    end
  end

  describe "a flush failing inside a transaction" do
    before do
      # A client reload purges the whole buffer, so it is off where the abort must keep the batch
      @producer = build(:transactional_producer, reload_on_transaction_fatal_error: false)
      @topic = generate_topic
      create_topic(@topic, partitions: 2)
      warm_up(@producer)

      @first = build(:valid_message, topic: @topic, payload: "first")
      @bad = build(:valid_message, topic: @topic, payload: "bad").merge(partition: 7)
      @last = build(:valid_message, topic: @topic, payload: "last")
      @producer.buffer_many([@first, @bad, @last])
    end

    # A delivered message makes the client know the topic partitions, so librdkafka rejects the
    # unknown one inline, mid-batch, instead of queueing it. Aborted, so no consumer sees it.
    def warm_up(producer)
      producer.transaction do
        producer.produce_sync(topic: @topic, payload: "warm-up")
        raise WaterDrop::AbortTransaction
      end
    end

    def flush_rescued(flush)
      @producer.public_send(flush)
    rescue WaterDrop::Errors::ProduceManyError => e
      e
    end

    def retry_flush
      @bad.delete(:partition)
      @producer.flush_sync
    end

    def committed_payloads
      consume_payloads(@topic, isolation_level: "read_committed", expect: 3).sort
    end

    %i[flush_sync flush_async].each do |flush|
      it "re-buffers only the undispatched messages when the transaction commits (#{flush})" do
        error = nil
        @producer.transaction { error = flush_rescued(flush) }

        assert_equal(1, error.dispatched.size)
        assert_equal([@bad, @last], @producer.messages)

        retry_flush

        assert_empty(@producer.messages)
        assert_equal(%w[bad first last], committed_payloads)
      end

      it "re-buffers the whole batch when the transaction aborts on the error (#{flush})" do
        assert_raises(WaterDrop::Errors::ProduceManyError) do
          @producer.transaction { @producer.public_send(flush) }
        end

        assert_equal([@first, @bad, @last], @producer.messages)

        retry_flush

        assert_equal(%w[bad first last], committed_payloads)
      end

      it "re-buffers the whole batch on WaterDrop::AbortTransaction (#{flush})" do
        @producer.transaction do
          flush_rescued(flush)
          raise WaterDrop::AbortTransaction
        end

        assert_equal([@first, @bad, @last], @producer.messages)
      end

      it "reports the dispatched messages in error.occurred (#{flush})" do
        dispatched = []
        @producer.monitor.subscribe("error.occurred") do |event|
          dispatched << event[:dispatched] if event[:type].start_with?("messages.produce_many")
        end

        @producer.transaction { flush_rescued(flush) }

        assert_equal(1, dispatched.size)
        assert_equal(1, dispatched.first.size)
        assert_kind_of(Rdkafka::Producer::DeliveryHandle, dispatched.first.first)
      end
    end

    it "keeps the failed batch out of the buffer until the transaction ends" do
      inside = nil

      @producer.transaction do
        flush_rescued(:flush_sync)
        inside = @producer.messages
      end

      assert_empty(inside)
      assert_equal([@bad, @last], @producer.messages)
    end

    it "reports the dispatched messages in error.occurred of produce_many_sync" do
      dispatched = []
      @producer.monitor.subscribe("error.occurred") do |event|
        dispatched << event[:dispatched] if event[:type] == "messages.produce_many_sync"
      end

      @producer.transaction do
        @producer.produce_many_sync([@first, @bad, @last])
      rescue WaterDrop::Errors::ProduceManyError
        raise WaterDrop::AbortTransaction
      end

      assert_equal([1], dispatched.map(&:size))
    end

    it "re-buffers at once a failed flush of another thread while a transaction is open" do
      opened = Queue.new
      release = Queue.new
      dispatched = []
      other = nil
      other_opened = nil

      # Runs after the flushing thread's own transaction has ended, but before it re-buffers
      @producer.monitor.subscribe("error.occurred") do |event|
        next unless event[:type] == "messages.produce_many_sync"
        next if other

        dispatched << event[:dispatched]
        other = Thread.new do
          @producer.transaction do
            opened << true
            release.pop(timeout: 10)
          end
        end
        other_opened = opened.pop(timeout: 10)
      end

      begin
        assert_raises(WaterDrop::Errors::ProduceManyError) { @producer.flush_sync }
        buffered = @producer.messages
      ensure
        release << true
        other&.join(10)
      end

      assert(other_opened)
      assert_equal([@first, @bad, @last], buffered)
      assert_equal([[]], dispatched)
      assert_equal([@first, @bad, @last], @producer.messages)
    end

    it "keeps the messages buffered but not flushed when the transaction aborts" do
      @producer.transaction do
        @producer.buffer(@last)
        raise WaterDrop::AbortTransaction
      end

      assert_equal([@first, @bad, @last, @last], @producer.messages)
    end

    it "re-buffers the whole batch when it fails without a user transaction" do
      assert_raises(WaterDrop::Errors::ProduceManyError) { @producer.flush_sync }

      assert_equal([@first, @bad, @last], @producer.messages)
    end

    it "keeps the whole batch buffered when the final flush of close fails" do
      @producer.close

      assert_equal([@first, @bad, @last], @producer.messages)
    end

    it "re-buffers the remainders of every failed flush of a committed transaction in order" do
      second_bad = build(:valid_message, topic: @topic, payload: "bad-2").merge(partition: 7)
      second_last = build(:valid_message, topic: @topic, payload: "last-2")

      @producer.transaction do
        flush_rescued(:flush_sync)
        @producer.buffer_many([second_bad, second_last])
        flush_rescued(:flush_async)
      end

      assert_equal([@bad, @last, second_bad, second_last], @producer.messages)
    end

    it "re-buffers ahead of the messages re-buffered later in the transaction" do
      invalid = build(:valid_message, topic: "bad topic!", payload: "invalid")

      @producer.transaction do
        flush_rescued(:flush_sync)
        @producer.buffer(invalid)
        assert_raises(@invalid_error) { @producer.flush_sync }
      end

      assert_equal([@bad, @last, invalid], @producer.messages)
    end

    it "re-buffers the whole batch when the commit fails" do
      small_topic = generate_topic
      create_topic(small_topic, "max.message.bytes": 128)

      assert_raises(Rdkafka::RdkafkaError) do
        @producer.transaction do
          flush_rescued(:flush_sync)
          @producer.produce_async(topic: small_topic, payload: "x" * 512)
        end
      end

      assert_equal([@first, @bad, @last], @producer.messages)
    end

    it "re-buffers only the undispatched messages when a committed listener raises" do
      @producer.monitor.subscribe("transaction.committed") { raise "listener failure" }

      assert_raises(Rdkafka::RdkafkaError, RuntimeError) do
        @producer.transaction { flush_rescued(:flush_sync) }
      end

      assert_equal([@bad, @last], @producer.messages)
    end

    it "purges the failed batch with the buffer when the abort reloads the client" do
      producer = build(:transactional_producer)
      warm_up(producer)
      producer.buffer_many([@first, @bad, @last])
      purged = []
      producer.monitor.subscribe("buffer.purged") { |event| purged << event }

      assert_raises(WaterDrop::Errors::ProduceManyError) do
        producer.transaction do
          producer.flush_sync
        ensure
          producer.buffer(@last)
        end
      end

      assert_equal(1, purged.size)
      assert_empty(producer.messages)
    end

    it "runs middleware once on the messages re-buffered when the transaction ends" do
      @producer.purge
      @producer.middleware.append(
        lambda do |message|
          message[:payload] += "-mw"
          message
        end
      )
      @producer.buffer_many([@first, @bad, @last])

      @producer.transaction { flush_rescued(:flush_sync) }
      retry_flush

      assert_equal(%w[bad-mw last-mw], [@bad[:payload], @last[:payload]])
      assert_equal(%w[bad-mw first-mw last-mw], committed_payloads)
    end
  end

  # Regression guard for #474 resurfacing through the #892 requeue path.
  describe "middleware on the failed-flush retry path" do
    before do
      @middleware = lambda do |message|
        message[:payload] += "-mw"
        message
      end

      @producer.middleware.append(@middleware)
    end

    it "does not re-apply middleware to a message re-buffered after a ProduceManyError" do
      message = build(:valid_message, payload: "value")

      # The first flush fails during dispatch, so the message is re-buffered for a retry
      @producer.client.stubs(:produce).raises(Rdkafka::RdkafkaError.new(0))
      @producer.buffer(message)
      assert_raises(WaterDrop::Errors::ProduceManyError) { @producer.flush_sync }

      # The retry succeeds; middleware must not run a second time on the re-buffered message
      @producer.client.unstub(:produce)
      @producer.flush_sync

      assert_equal("value-mw", message[:payload])
      assert_equal(1, message[:payload].scan("-mw").size)
    end

    it "does not re-apply middleware to messages re-buffered after an InvalidMessageError" do
      valid = build(:valid_message, payload: "value")
      # Valid payload but invalid topic, so validation aborts the batch before anything dispatches
      invalid = build(:valid_message, topic: "bad topic!", payload: "bad")
      @producer.buffer_many([valid, invalid])

      assert_raises(@invalid_error) { @producer.flush_sync }
      assert_equal("value-mw", valid[:payload])

      # The invalid message keeps the retry failing, but middleware must not run again on either
      assert_raises(@invalid_error) { @producer.flush_sync }
      assert_equal("value-mw", valid[:payload])
      assert_equal(1, valid[:payload].scan("-mw").size)
    end
  end

  # #892 restored the buffer for the two error types it enumerated. Anything else raised before a
  # message reaches librdkafka still emptied both buffers and lost the batch outright.
  describe "a pre-dispatch failure" do
    before do
      @boom = ->(_message) { raise "boom from middleware" }
    end

    it "keeps the whole batch buffered when a middleware step raises" do
      @producer.buffer_many(Array.new(5) { build(:valid_message) })
      @producer.middleware.append(@boom)

      assert_raises(RuntimeError) { @producer.flush_async }

      assert_equal(5, @producer.messages.size)
    end

    it "keeps the whole batch buffered when the kafka config is invalid" do
      producer = build(:producer, kafka: { "bootstrap.servers": "" })
      producer.buffer_many(Array.new(3) { build(:valid_message) })

      assert_raises(WaterDrop::Errors::InvalidConfigurationError) { producer.flush_sync }

      assert_equal(3, producer.messages.size)
    ensure
      producer&.purge
    end

    it "restores the fresh and the already-processed messages to their own buffers" do
      transform = lambda do |message|
        message[:payload] += "-mw"
        message
      end

      @producer.middleware.append(transform)

      # A failed dispatch puts this one in the retry buffer, already middleware-processed
      retried = build(:valid_message, payload: "retried")
      @producer.client.stubs(:produce).raises(Rdkafka::RdkafkaError.new(0))
      @producer.buffer(retried)
      assert_raises(WaterDrop::Errors::ProduceManyError) { @producer.flush_sync }

      # Raise ahead of the transforming step, so the fresh message is untouched when it unwinds
      fresh = build(:valid_message, payload: "fresh")
      @producer.buffer(fresh)
      @producer.middleware.prepend(@boom)

      assert_raises(RuntimeError) { @producer.flush_sync }

      # Fresh messages go back un-transformed so middleware still runs on them exactly once later,
      # while the retried one keeps the single pass it already had
      assert_equal([fresh], @producer.instance_variable_get(:@messages))
      assert_equal("fresh", fresh[:payload])
      assert_equal([retried], @producer.instance_variable_get(:@requeued))
      assert_equal(1, retried[:payload].scan("-mw").size)
    end

    context "when the step raises part-way through the batch" do
      before do
        @armed = true
        @boom_on_m2 = lambda do |message|
          raise "boom from middleware" if @armed && message[:payload].start_with?("m2")

          message
        end

        @messages = Array.new(5) { |i| build(:valid_message, payload: "m#{i}") }
      end

      it "does not transform the already-processed messages again on retry" do
        transform = lambda do |message|
          message[:payload] += "-mw"
          message
        end

        @producer.middleware.append(@boom_on_m2)
        @producer.middleware.append(transform)
        @producer.buffer_many(@messages)

        assert_raises(RuntimeError) { @producer.flush_sync }

        assert_equal(@messages[0..1], @producer.instance_variable_get(:@requeued))
        assert_equal(@messages[2..], @producer.instance_variable_get(:@messages))

        @armed = false
        @producer.flush_sync

        assert_empty(@producer.messages)
        assert_equal(%w[m0-mw m1-mw m2-mw m3-mw m4-mw], @messages.map { |message| message[:payload] })
      end

      it "keeps the transformed copies returned by copy-style middleware" do
        @producer.middleware.append(@boom_on_m2)
        @producer.middleware.append(->(message) { message.merge(payload: "#{message[:payload]}-mw") })
        @producer.buffer_many(@messages)

        assert_raises(RuntimeError) { @producer.flush_sync }

        requeued = @producer.instance_variable_get(:@requeued)

        assert_equal(%w[m0-mw m1-mw], requeued.map { |message| message[:payload] })
        assert_equal(%w[m2 m3 m4], @producer.instance_variable_get(:@messages).map { |m| m[:payload] })
      end

      # Requeueing the failing message would dispatch it without the rest of its chain, so it stays
      # on the middleware path even though the steps before the raise already ran on it
      it "keeps the message whose step raised on the middleware path" do
        transform = lambda do |message|
          message[:payload] += "-mw"
          message
        end

        @producer.middleware.append(transform)
        @producer.middleware.append(->(message) { message[:payload].start_with?("m2") ? raise("boom") : message })
        @producer.buffer_many(@messages)

        assert_raises(RuntimeError) { @producer.flush_sync }

        assert_equal(@messages[0..1], @producer.instance_variable_get(:@requeued))
        assert_same(@messages[2], @producer.instance_variable_get(:@messages).first)
      end

      # Pins the documented non-atomic chain run (see Middleware#run): an in-place step that ran
      # before the raising one is not rolled back, so the failing message gets it twice
      it "re-applies an in-place step to the message whose later step raised" do
        transform = lambda do |message|
          message[:payload] += "-mw"
          message
        end

        @producer.middleware.append(transform)
        @producer.middleware.append(@boom_on_m2)
        @producer.buffer_many(@messages)

        assert_raises(RuntimeError) { @producer.flush_sync }

        assert_equal(%w[m2-mw m3 m4], @producer.instance_variable_get(:@messages).map { |m| m[:payload] })

        @armed = false
        @producer.flush_sync

        assert_empty(@producer.messages)
        assert_equal(%w[m0-mw m1-mw m2-mw-mw m3-mw m4-mw], @messages.map { |message| message[:payload] })
      end
    end
  end

  describe "#flush" do
    before do
      @events = []
      @producer.monitor.subscribe("buffer.flushed_async") { |event| @events << event }
      @producer.buffer(build(:valid_message))
    end

    it "expect to flush async" do
      assert_kind_of(Rdkafka::Producer::DeliveryHandle, @producer.flush[0])
      assert_empty(@producer.messages)
      assert_equal(1, @events.size)
    end
  end

  describe "#flush!" do
    before do
      @events = []
      @producer.monitor.subscribe("buffer.flushed_sync") { |event| @events << event }
      @producer.buffer(build(:valid_message))
    end

    it "expect to flush sync" do
      assert_kind_of(Rdkafka::Producer::DeliveryHandle, @producer.flush![0])
      assert_empty(@producer.messages)
      assert_equal(1, @events.size)
    end
  end
end
