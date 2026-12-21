# frozen_string_literal: true

describe_current do
  it "expect a read that never reaches `expect` to run to the timeout and return what arrived" do
    topic = generate_topic
    create_topic(topic)
    producer = build(:producer)
    producer.produce_sync(topic: topic, payload: "one")

    start = Process.clock_gettime(Process::CLOCK_MONOTONIC)
    payloads = consume_payloads(topic, isolation_level: "read_committed", expect: 2, timeout: 10)
    elapsed = Process.clock_gettime(Process::CLOCK_MONOTONIC) - start

    assert_equal(["one"], payloads)
    # The loop can only leave on the deadline: `expect` is never reached, so a correct read always
    # runs the full 10 s. A read that ended on the idle streak instead would return after about
    # one idle window and hide data still on its way.
    assert_operator(elapsed, :>, 9)
  end

  it "expect a read to return once the expected number of payloads has arrived" do
    topic = generate_topic
    create_topic(topic)
    producer = build(:producer)
    producer.produce_sync(topic: topic, payload: "one")

    payloads = consume_payloads(topic, isolation_level: "read_committed", expect: 1)

    assert_equal(["one"], payloads)
  end
end
