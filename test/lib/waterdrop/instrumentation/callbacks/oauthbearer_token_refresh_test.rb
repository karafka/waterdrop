# frozen_string_literal: true

describe_current do
  before do
    @producer_id = SecureRandom.uuid
    @bearer = OpenStruct.new(name: "test_bearer", closed?: false)
    @monitor = WaterDrop::Instrumentation::Monitor.new
    @logger = Logger.new(File::NULL)
    @callback = described_class.new(@producer_id, @bearer, @monitor, @logger)
    @rd_config = Rdkafka::Config.new
    @bearer_name = "test_bearer"
  end

  describe "#call" do
    describe "when the bearer name matches" do
      it "instruments an oauthbearer.token_refresh event" do
        @monitor.expects(:instrument).with(
          "oauthbearer.token_refresh",
          bearer: @bearer,
          caller: @callback
        )

        @callback.call(@rd_config, @bearer_name)
      end
    end

    describe "when the bearer name does not match" do
      before do
        @bearer_name = "different_bearer"
      end

      it "does not instrument any event" do
        @monitor.expects(:instrument).never

        @callback.call(@rd_config, @bearer_name)
      end
    end

    describe "when oauth bearer handler contains error" do
      before do
        @tracked_errors = []

        @monitor.subscribe("oauthbearer.token_refresh") do
          raise
        end

        local_errors = @tracked_errors

        @monitor.subscribe("error.occurred") do |event|
          local_errors << event
        end

        @bearer.stubs(:oauthbearer_set_token_failure)
      end

      it "expect to contain in, notify and continue as we do not want to crash rdkafka" do
        @callback.call(@rd_config, @bearer_name)

        assert_equal(1, @tracked_errors.size)
        assert_equal("callbacks.oauthbearer_token_refresh.error", @tracked_errors.first[:type])
      end
    end

    describe "when the listener raises" do
      before do
        @tracked_errors = []

        @monitor.subscribe("oauthbearer.token_refresh") do
          raise StandardError, "token endpoint down"
        end

        local_errors = @tracked_errors

        @monitor.subscribe("error.occurred") do |event|
          local_errors << event
        end

        @bearer.expects(:oauthbearer_set_token_failure).with("StandardError")
      end

      it "reports the error class to librdkafka so it asks for a new token again" do
        @callback.call(@rd_config, @bearer_name)

        assert_equal(1, @tracked_errors.size)
        assert_equal("callbacks.oauthbearer_token_refresh.error", @tracked_errors.first[:type])
        assert_equal(@producer_id, @tracked_errors.first[:producer_id])
      end
    end

    describe "when the listener raises an error whose message contains a NUL byte" do
      before do
        @monitor.subscribe("oauthbearer.token_refresh") do
          raise StandardError, "body \x00 with binary"
        end

        @bearer.expects(:oauthbearer_set_token_failure).with("StandardError")
      end

      it "reports the class, because librdkafka refuses strings with a NUL byte" do
        @callback.call(@rd_config, @bearer_name)
      end
    end

    describe "when the listener raises an anonymous error with an empty message" do
      before do
        @anonymous_error = Class.new(StandardError)

        @monitor.subscribe("oauthbearer.token_refresh") do
          raise @anonymous_error.new("")
        end

        @bearer.expects(:oauthbearer_set_token_failure).with(@anonymous_error.to_s)
      end

      it "reports a non-empty reason, because librdkafka refuses an empty one" do
        @callback.call(@rd_config, @bearer_name)
      end
    end

    describe "when the listener raises an error whose message raises" do
      before do
        @broken_message_error = Class.new(StandardError) do
          def message
            raise "message unavailable"
          end
        end

        @monitor.subscribe("oauthbearer.token_refresh") do
          raise @broken_message_error.new
        end

        @bearer.expects(:oauthbearer_set_token_failure).with(@broken_message_error.to_s)
      end

      it "reports the class without touching the message" do
        @callback.call(@rd_config, @bearer_name)
      end
    end

    describe "when the listener reports the failure itself and then raises" do
      before do
        @monitor.subscribe("oauthbearer.token_refresh") do
          @bearer.oauthbearer_set_token_failure("endpoint down")
          raise StandardError, "boom"
        end

        @bearer.expects(:oauthbearer_set_token_failure).with("endpoint down")
        @bearer.expects(:oauthbearer_set_token_failure).with("StandardError")
      end

      it "reports the raised error as a second failure too" do
        @callback.call(@rd_config, @bearer_name)
      end
    end

    describe "when reporting the failure to librdkafka raises" do
      before do
        @tracked_errors = []

        @monitor.subscribe("oauthbearer.token_refresh") do
          raise StandardError, "token endpoint down"
        end

        local_errors = @tracked_errors

        @monitor.subscribe("error.occurred") do |event|
          local_errors << event
        end

        @bearer.stubs(:oauthbearer_set_token_failure).raises(RuntimeError, "failure report refused")
      end

      it "publishes both errors and does not let either escape the callback" do
        @callback.call(@rd_config, @bearer_name)

        assert_equal(2, @tracked_errors.size)
        assert_equal("callbacks.oauthbearer_token_refresh.error", @tracked_errors.first[:type])
        assert_equal(
          "callbacks.oauthbearer_set_token_failure.error",
          @tracked_errors.last[:type]
        )
        assert_instance_of(RuntimeError, @tracked_errors.last[:error])
        @tracked_errors.each do |event|
          assert_equal(@producer_id, event[:producer_id])
        end
      end
    end

    describe "when the bearer is closing" do
      before do
        @tracked_errors = []

        @monitor.subscribe("oauthbearer.token_refresh") do
          raise StandardError, "token endpoint down"
        end

        local_errors = @tracked_errors

        @monitor.subscribe("error.occurred") do |event|
          local_errors << event
        end

        @bearer.stubs(:closed?).returns(true)
        @bearer.expects(:oauthbearer_set_token_failure).never
      end

      it "publishes the refresh error but does not report, because close would hang on it" do
        @callback.call(@rd_config, @bearer_name)

        assert_equal(1, @tracked_errors.size)
        assert_equal("callbacks.oauthbearer_token_refresh.error", @tracked_errors.first[:type])
      end
    end

    describe "when a subscriber raises on the failure-report error" do
      before do
        @tracked_errors = []
        @logged_errors = []

        @monitor.subscribe("oauthbearer.token_refresh") do
          raise StandardError, "token endpoint down"
        end

        local_errors = @tracked_errors

        @monitor.subscribe("error.occurred") do |event|
          local_errors << event
          if event[:type] == "callbacks.oauthbearer_set_token_failure.error"
            raise "subscriber down"
          end
        end

        @logger.stubs(:error).with { |*args| @logged_errors << args }

        @bearer.stubs(:oauthbearer_set_token_failure).raises(RuntimeError, "failure report refused")
      end

      it "keeps the subscriber error inside the callback" do
        @callback.call(@rd_config, @bearer_name)

        assert_equal(2, @tracked_errors.size)
      end

      it "logs both errors, because the logger is the last resort" do
        @callback.call(@rd_config, @bearer_name)

        assert_equal(1, @logged_errors.size)
        assert_match(/RuntimeError: subscriber down/, @logged_errors.first.join)
        assert_match(/RuntimeError: failure report refused/, @logged_errors.first.join)
      end
    end

    describe "when the logger raises on the last-resort report" do
      before do
        @tracked_errors = []

        @monitor.subscribe("oauthbearer.token_refresh") do
          raise StandardError, "token endpoint down"
        end

        local_errors = @tracked_errors

        @monitor.subscribe("error.occurred") do |event|
          local_errors << event
          if event[:type] == "callbacks.oauthbearer_set_token_failure.error"
            raise "subscriber down"
          end
        end

        @logger.stubs(:error).raises(RuntimeError, "logger down")

        @bearer.stubs(:oauthbearer_set_token_failure).raises(RuntimeError, "failure report refused")
      end

      it "keeps the logger error inside the callback" do
        @callback.call(@rd_config, @bearer_name)

        assert_equal(2, @tracked_errors.size)
      end
    end
  end
end
