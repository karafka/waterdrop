# frozen_string_literal: true

describe_current do
  before do
    @message_stub = Struct.new(:topic, :partition, :offset, keyword_init: true)
    @consumer = OpenStruct.new(consumer_group_metadata_pointer: true)
    @topic = "test_topic"
    @partition = 0
    @offset = 10
    @message = @message_stub.new(topic: @topic, partition: @partition, offset: @offset)
    @offset_metadata = "metadata"
    @input = {
      consumer: @consumer,
      message: @message,
      offset_metadata: @offset_metadata
    }
    @contract_result = described_class.new.call(@input)
  end

  describe "when all inputs are valid" do
    it { assert_predicate @contract_result, :success? }
  end

  describe "when consumer is invalid" do
    before do
      @input[:consumer] = nil
      @contract_result = described_class.new.call(@input)
    end

    it { refute_predicate @contract_result, :success? }
  end

  describe "when message is invalid" do
    describe "when message is a string" do
      before do
        @input[:message] = "test"
        @contract_result = described_class.new.call(@input)
      end

      it { refute_predicate @contract_result, :success? }

      it "expect to name only #topic and #partition" do
        assert_equal(
          { message: "must respond to #topic and #partition" },
          @contract_result.errors.to_h
        )
      end
    end

    describe "when message responds to #topic but not to #partition" do
      before do
        # Not a Struct: Struct includes Enumerable, which defines #partition
        message = Class.new do
          attr_reader :topic

          def initialize(topic)
            @topic = topic
          end
        end
        @input[:message] = message.new(@topic)
        @contract_result = described_class.new.call(@input)
      end

      it { refute_predicate @contract_result, :success? }

      it "expect to name only #topic and #partition" do
        assert_equal(
          { message: "must respond to #topic and #partition" },
          @contract_result.errors.to_h
        )
      end
    end
  end

  describe "when message responds to #topic and #partition but not to #offset" do
    before do
      @input[:message] = Struct.new(:topic, :partition).new(@topic, @partition)
      @contract_result = described_class.new.call(@input)
    end

    it { assert_predicate @contract_result, :success? }
  end

  describe "when offset_metadata is invalid" do
    describe "when offset_metadata is not a string or nil" do
      before do
        @input[:offset_metadata] = 123
        @contract_result = described_class.new.call(@input)
      end

      it { refute_predicate @contract_result, :success? }
    end
  end
end
