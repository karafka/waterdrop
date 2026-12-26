# frozen_string_literal: true

describe_current do
  before do
    @bearer = OpenStruct.new(name: "test_bearer")
    @monitor = WaterDrop::Instrumentation::Monitor.new
    @callback = described_class.new(@bearer, @monitor)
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

        @bearer.expects(:oauthbearer_set_token_failure).with("token endpoint down")
      end

      it "reports the error message to librdkafka so it asks for a new token again" do
        @callback.call(@rd_config, @bearer_name)

        assert_equal(1, @tracked_errors.size)
        assert_equal("callbacks.oauthbearer_token_refresh.error", @tracked_errors.first[:type])
      end
    end

    describe "when the listener raises with an empty message" do
      before do
        @monitor.subscribe("oauthbearer.token_refresh") do
          raise StandardError, ""
        end

        @bearer.expects(:oauthbearer_set_token_failure).with("StandardError")
      end

      it "reports the error class because librdkafka rejects an empty reason" do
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
        @bearer.expects(:oauthbearer_set_token_failure).with("boom")
      end

      it "reports the raised error too, so librdkafka keeps retrying" do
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

        @bearer.stubs(:oauthbearer_set_token_failure).raises(RuntimeError, "closing client")
      end

      it "still publishes the refresh error and does not crash the rdkafka thread" do
        @callback.call(@rd_config, @bearer_name)

        assert_equal(1, @tracked_errors.size)
        assert_equal("callbacks.oauthbearer_token_refresh.error", @tracked_errors.first[:type])
      end
    end
  end
end
