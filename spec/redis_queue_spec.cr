# RedisQueueAdapter spec (Iteration 7): queue contract subset —
# enqueue/claim FIFO, scheduled gating, recurring dedup, perform
# roundtrip. Requires redis-server; skips when absent.

require "spec"
require "../src/active_job_cr"
require "../src/adapters/redis_queue"

# Probed with the adapter's own client, not a `redis-cli` shell-out —
# the CLI does not exist on Windows runners.
RQ_URL = ENV.fetch("REDIS_URL_TEST", "redis://127.0.0.1:6379/14")

RQ_OK = begin
  ::Redis::Client.new(URI.parse(RQ_URL)).ping
  true
rescue ex
  STDERR.puts "redis_queue_spec: redis at #{RQ_URL} not available " \
              "(#{ex.class.name}: #{ex.message.try &.lines.first?})"
  false
end

RQ_ADAPTER = RQ_OK ? ActiveJob::RedisQueueAdapter.new(url: RQ_URL) : nil

def rq_adapter
  RQ_ADAPTER.not_nil!
end

RQ_LOG = [] of String

class RqA < ActiveJob::Base
  def perform(x = nil)
    RQ_LOG << "A:#{x}"
    nil
  end
end

class RqLow < ActiveJob::Base
  queue_as :low

  def perform(x = nil)
    RQ_LOG << "L:#{x}"
    nil
  end
end

# Saved at hook time, not at load time: spec files load in glob order,
# so at load time the oracle's adapter may not be set yet.
rq_prev_adapter : ActiveJob::Adapter? = nil

if RQ_OK
  describe ActiveJob::RedisQueueAdapter do
    before_each do
      rq_prev_adapter = ActiveJob.adapter
      ActiveJob.adapter = rq_adapter
      rq_adapter.clear
      RQ_LOG.clear
    end

    after_each do
      ActiveJob.adapter = rq_prev_adapter.not_nil!
    end

    it "enqueue → claim FIFO" do
      RqA.perform_later(1)
      RqA.perform_later(2)
      RqA.perform_later(3)
      claimed = rq_adapter.claim("default", 10)
      claimed.map(&.["job_class"].as(String)).should eq ["RqA", "RqA", "RqA"]
      args = claimed.map { |d| d["arguments"].as(Array(ActiveJob::ArgValue))[0] }
      args.should eq [1, 2, 3]
    end

    it "claim respects queue list and limit" do
      RqLow.perform_later(1)
      RqA.perform_later(1)
      claimed = rq_adapter.claim(["low", "default"], 1)
      claimed.size.should eq 1
      claimed.first["queue_name"].should eq "low"
      rest = rq_adapter.claim(["low", "default"], 10)
      rest.map(&.["queue_name"].as(String)).should eq ["default"]
    end

    it "scheduled not claimable until due" do
      RqA.set(wait_until: Time.utc + 1.hour).perform_later
      rq_adapter.claim("default", 10).size.should eq 0
      rq_adapter.scheduled_count.should eq 1
    end

    it "scheduled promoted when due" do
      RqA.set(wait_until: Time.utc - 1.second).perform_later
      claimed = rq_adapter.claim("default", 10)
      claimed.size.should eq 1
      rq_adapter.scheduled_count.should eq 0
    end

    it "perform roundtrip" do
      RqA.perform_later(9)
      rq_adapter.perform_one(rq_adapter.claim("default", 1).first)
      RQ_LOG.should eq ["A:9"]
      rq_adapter.pending_count.should eq 0
    end

    it "recurring enqueue dedups on task_key+run_at" do
      record = ActiveJob::EnqueuedJob.new("RqA", "default", nil,
        [] of ActiveJob::ArgValue, 0, {} of String => Int32,
        Time.utc, RqA)
      at = Time.utc(2031, 1, 1)
      2.times { rq_adapter.enqueue_recurring("sweep", at, record) }
      rq_adapter.claim("default", 10).size.should eq 1
    end
  end
else
  # A bare `pending` (an `it` wrapping one would raise "Can't nest").
  pending "redis queue adapter (requires redis-server)"
end
