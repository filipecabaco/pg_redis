# The jobs the scenario enqueues, loaded by every `sidekiq -r ./jobs.rb`
# process and by the scenario itself. Each job leaves its trace in Redis
# under `e2e:*`, so the scenario can check what ran, where and how often.
require "sidekiq"
require "sidekiq/job/iterable"

redis = {url: ENV.fetch("REDIS_URL")}

Sidekiq.configure_client { |config| config.redis = redis }

Sidekiq.configure_server do |config|
  config.redis = redis
  # Poll the schedule and retry sets every second or so instead of every five,
  # and skip the poller's initial 10 seconds: the scenario waits on them.
  config[:poll_interval_average] = 1
  config.logger.level = Logger::WARN
end

module Trace
  def trace(list, value)
    Sidekiq.redis { |c| c.call("RPUSH", "e2e:#{list}", value) }
  end

  def count(key)
    Sidekiq.redis { |c| c.call("INCR", "e2e:#{key}") }
  end
end

# Records the queue it ran from, in order of execution.
class RecordJob
  include Sidekiq::Job
  include Trace

  def perform(tag)
    trace("order", "#{tag}")
  end
end

# A bulk-enqueued job: adds its argument to a running total.
class SumJob
  include Sidekiq::Job

  def perform(n)
    Sidekiq.redis { |c| c.call("INCRBY", "e2e:sum", n) }
  end
end

# A scheduled job: records when it ran, to compare with when it was due.
class ScheduledJob
  include Sidekiq::Job
  include Trace

  def perform(name, due)
    trace("scheduled", "#{name}:#{due}:#{Time.now.to_f}")
  end
end

# Fails on its first attempt, then succeeds: goes to the retry set, comes
# back through the poller after its backoff.
class FlakyJob
  include Sidekiq::Job
  include Trace
  sidekiq_options retry: 3
  sidekiq_retry_in { |_count, _exception, _msg| 1 }

  def perform(name)
    attempt = count("attempts:#{name}")
    raise "flaky failure #{attempt}" if attempt == 1
    trace("flaky", "#{name}:#{attempt}")
  end
end

# Fails until the scenario sets e2e:fixed. `retry: 0` sends a failure straight
# to the dead set; retrying it from there with the API runs it again.
class DoomedJob
  include Sidekiq::Job
  include Trace
  sidekiq_options retry: 0

  def perform(name)
    count("attempts:#{name}")
    fixed = Sidekiq.redis { |c| c.call("GET", "e2e:fixed") }
    raise "not fixed yet" unless fixed
    trace("doomed", name)
  end
end

# Fails with a backoff far in the future: stays in the retry set until the
# API moves it.
class ParkedRetryJob
  include Sidekiq::Job
  include Trace
  sidekiq_options retry: 5
  sidekiq_retry_in { |_count, _exception, _msg| 3600 }

  def perform(name)
    attempt = count("attempts:#{name}")
    raise "first attempt fails" if attempt == 1
    trace("parked", "#{name}:#{attempt}")
  end
end

# Runs for `seconds` the first time it is attempted and returns at once on
# later attempts: the job that is in progress when a process is stopped.
class SlowJob
  include Sidekiq::Job
  include Trace
  sidekiq_options queue: "slow", retry: 0

  def perform(name, seconds)
    attempt = count("attempts:#{name}")
    trace("started", "#{name}:#{attempt}")
    sleep seconds if attempt == 1
    trace("finished", "#{name}:#{attempt}")
  end
end

# An iterable job over 0...count, one item every `pause` seconds. Interrupted
# by a shutdown, it saves its cursor in Redis and pushes itself back; the next
# process resumes from the cursor.
class IterJob
  include Sidekiq::IterableJob
  include Trace
  sidekiq_options queue: "slow", retry: 0

  def build_enumerator(_name, count, _pause, cursor:)
    array_enumerator((0...count).to_a, cursor: cursor)
  end

  def each_iteration(item, name, _count, pause)
    trace("iter:#{name}", item)
    sleep pause
  end

  def on_resume
    trace("iter_resumed", "#{arguments.first}:#{cursor}")
  end

  def on_cancel
    trace("iter_cancelled", arguments.first)
  end

  def on_complete
    trace("iter_done", arguments.first)
  end
end
