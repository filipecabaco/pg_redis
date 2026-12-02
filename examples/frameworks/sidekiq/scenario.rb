# Sidekiq end to end: real `sidekiq` processes run jobs enqueued here, through
# weighted and strict queues, the schedule and retry sets and their poller,
# the dead set, a graceful and a hard shutdown, and the API and Web UI that
# read and change it all. Every check prints a line; any failure exits 1.
require_relative "jobs"
require "sidekiq/api"
require "sidekiq/deploy"
require "sidekiq/metrics/query"
require "sidekiq/web"
require "rack/mock_request"
require "timeout"

$failures = 0
$workers = {}

def check(name, ok, detail = nil)
  puts "#{ok ? "ok  " : "FAIL"} #{name}#{detail.nil? ? "" : " (#{detail})"}"
  $failures += 1 unless ok
  ok
end

def section(name)
  puts "\n-- #{name}"
end

def wait_until(timeout = 20)
  deadline = Process.clock_gettime(Process::CLOCK_MONOTONIC) + timeout
  loop do
    value = yield
    return value if value
    return nil if Process.clock_gettime(Process::CLOCK_MONOTONIC) > deadline
    sleep 0.1
  end
end

def redis(*cmd)
  Sidekiq.redis { |c| c.call(*cmd) }
end

def traced(list)
  redis("LRANGE", "e2e:#{list}", 0, -1)
end

def process_tagged(tag)
  Sidekiq::ProcessSet.new(false).find { |p| p["tag"] == tag }
end

# Starts `sidekiq` as a child process, tagged so the API can tell them apart,
# and waits for its first heartbeat.
def start_worker(tag, *args)
  pid = Process.spawn("bundle", "exec", "sidekiq", "-r", "./jobs.rb", "-g", tag, *args,
    out: "/tmp/#{tag}.log", err: [:child, :out])
  $workers[tag] = pid
  up = wait_until(30) { process_tagged(tag) }
  check("process #{tag} is up and heartbeating", !!up)
  pid
end

def wait_exit(tag, timeout = 20)
  pid = $workers.fetch(tag)
  status = Timeout.timeout(timeout) { Process.wait2(pid).last }
  $workers.delete(tag)
  status
rescue Timeout::Error
  nil
end

def stop_worker(tag)
  Process.kill("TERM", $workers.fetch(tag))
  status = wait_exit(tag)
  check("process #{tag} exits cleanly on TERM", status&.success?, status.inspect)
end

def dump_logs
  Dir["/tmp/*.log"].each do |f|
    puts "\n== #{f}"
    puts File.read(f).lines.last(40).join
  end
end

at_exit do
  $workers.each_value { |pid| Process.kill("KILL", pid) rescue nil }
end

def web_get(path)
  Rack::MockRequest.new(Sidekiq::Web.new).get(path, "rack.session" => {})
end

# Never shared with another run: the harness flushes the database first.
check("database starts empty", redis("DBSIZE") == 0)

# ---------------------------------------------------------------------------
section "strict queue priority (sidekiq -q critical -q default -q low)"

jids = {}
%w[low default critical].each do |q|
  3.times { |i| jids["#{q}-#{i}"] = RecordJob.set(queue: q).perform_async("#{q}-#{i}") }
end

stats = Sidekiq::Stats.new
check("Stats#enqueued counts 9 jobs", stats.enqueued == 9, stats.enqueued)
check("Stats#queues has 3 per queue", stats.queues == {"critical" => 3, "default" => 3, "low" => 3}, stats.queues)
check("Queue.all lists the three queues", Sidekiq::Queue.all.map(&:name).sort == %w[critical default low])
critical = Sidekiq::Queue.new("critical")
check("Queue#size", critical.size == 3)
check("Queue#find_job finds a job by jid", critical.find_job(jids["critical-1"])&.args == ["critical-1"])
check("Queue#each walks the queue oldest first", critical.map { |j| j.args.first }.reverse == %w[critical-0 critical-1 critical-2])
sleep 0.2
check("Queue#latency measures the oldest job's wait", critical.latency > 0.1, critical.latency)

start_worker("strict", "-c", "1", "-q", "critical", "-q", "default", "-q", "low")
wait_until { traced("order").size >= 9 }
order = traced("order")
expected = %w[critical default low].flat_map { |q| 3.times.map { |i| "#{q}-#{i}" } }
check("a strictly ordered process drains critical, then default, then low, FIFO within each", order == expected, order.join(","))
check("Stats#enqueued is 0 once drained", Sidekiq::Stats.new.enqueued == 0)
stop_worker("strict")
check("a stopped process leaves the process set", process_tagged("strict").nil?)
redis("DEL", "e2e:order")

# ---------------------------------------------------------------------------
section "weighted queues (sidekiq -q critical,10 -q low,1)"

Sidekiq::Client.push_bulk("class" => RecordJob, "queue" => "low", "args" => 30.times.map { ["low"] })
Sidekiq::Client.push_bulk("class" => RecordJob, "queue" => "critical", "args" => 30.times.map { ["critical"] })
start_worker("weighted", "-c", "1", "-q", "critical,10", "-q", "low,1")
weighted = process_tagged("weighted")
check("ProcessSet reports the queue weights", weighted&.weights == {"critical" => 10, "low" => 1}, weighted&.weights)
wait_until(30) { traced("order").size >= 60 }
order = traced("order")
check("all 60 weighted jobs ran", order.size == 60, order.size)
first_half = order.first(30).count("critical")
check("the heavier queue is fetched first most of the time", first_half >= 20, "#{first_half}/30 critical in the first 30")
check("the lighter queue is not starved", order.count("low") == 30)
stop_worker("weighted")
redis("DEL", "e2e:order")

# ---------------------------------------------------------------------------
section "hard kill (kill -9) mid-job: what Sidekiq OSS loses"

killed_jid = SlowJob.perform_async("killed", 60)
start_worker("doomed", "-c", "1", "-q", "slow")
wait_until { traced("started").include?("killed:1") }
# The work set is written by the heartbeat, every 10 seconds.
work = wait_until(15) { Sidekiq::WorkSet.new.find_work(killed_jid) }
check("WorkSet shows the job in progress", !!work, work&.queue)
check("WorkSet#size counts the busy thread", Sidekiq::WorkSet.new.size == 1)
identity = process_tagged("doomed")&.identity
Process.kill("KILL", $workers["doomed"])
status = wait_exit("doomed")
check("the process is gone", status && status.signaled? && status.termsig == 9, status.inspect)
check("BRPOP took the job off the queue: nothing is left to run", Sidekiq::Queue.new("slow").size == 0)
check("the job is in no retry, schedule or dead set",
  [Sidekiq::RetrySet, Sidekiq::ScheduledSet, Sidekiq::DeadSet].all? { |s| s.new.find_job(killed_jid).nil? })
ttl = redis("TTL", identity.to_s)
check("the dead process's heartbeat lingers until its 60 s TTL runs out", ttl > 0 && ttl <= 60, ttl)
check("and the API still lists it and its job, stale", !!process_tagged("doomed") && !!Sidekiq::WorkSet.new.find_work(killed_jid))
# An operator, or super_fetch in Sidekiq Pro, would recover the job; OSS
# cannot. Remove the stale process as ProcessSet#cleanup would after its TTL.
redis("UNLINK", identity, "#{identity}:work")
redis("SREM", "processes", identity)

# ---------------------------------------------------------------------------
section "graceful shutdown (TERM, -t 3) mid-job"

slow_jid = SlowJob.perform_async("term", 60)
iter_jid = IterJob.perform_async("term", 40, 0.2)
start_worker("graceful", "-c", "2", "-q", "slow", "-t", "3")
wait_until { traced("started").include?("term:1") && traced("iter:term").size >= 3 }
Process.kill("TERM", $workers["graceful"])
status = wait_exit("graceful")
check("TERM: the process exits after the 3 s timeout", status&.success?, status.inspect)
check("the unfinished job did not finish", !traced("finished").include?("term:1"))
queued = Sidekiq::Queue.new("slow").map(&:jid)
check("the job that outlived the timeout was pushed back to its queue", queued.include?(slow_jid), queued)
check("the iterable job saved its cursor and pushed itself back", queued.include?(iter_jid))
state = redis("HGETALL", "it-#{iter_jid}")
done_before = traced("iter:term").size
check("its cursor in Redis is the first item it did not process", state["c"].to_i == done_before, state)
check("graceful process left the process set", process_tagged("graceful").nil?)

# ---------------------------------------------------------------------------
section "the main process: bulk, scheduled, retries, the dead set"

# Enqueued before it starts, so the API sees them waiting.
SumJob.perform_bulk((1..500).map { |n| [n] }, batch_size: 100)
check("perform_bulk enqueued 500 jobs", Sidekiq::Queue.new("default").size == 500)

now = Time.now.to_f
in_jid = ScheduledJob.perform_in(2, "in", now + 2)
at_jid = ScheduledJob.perform_at(now + 3, "at", now + 3)
gone_jid = ScheduledJob.perform_in(3, "deleted", now + 3)
later_jid = ScheduledJob.perform_in(3600, "rescheduled", now + 4)
scheduled = Sidekiq::ScheduledSet.new
check("ScheduledSet holds the four", scheduled.size == 4)
check("ScheduledSet#find_job and its score", (scheduled.find_job(at_jid)&.score.to_f - (now + 3)).abs < 0.01)
scheduled.find_job(gone_jid).delete
check("SortedEntry#delete removes a scheduled job", scheduled.size == 3 && scheduled.find_job(gone_jid).nil?)
scheduled.find_job(later_jid).reschedule(Time.at(now + 4))
check("SortedEntry#reschedule moves one an hour earlier", (scheduled.find_job(later_jid).score - (now + 4)).abs < 0.01)

flaky_jid = FlakyJob.perform_async("flaky")
doomed_jid = DoomedJob.perform_async("doomed")
parked_jid = ParkedRetryJob.perform_async("parked")
parked2_jid = ParkedRetryJob.perform_async("parked2")
parked3_jid = ParkedRetryJob.perform_async("parked3")
nobody_jids = 3.times.map { |i| RecordJob.set(queue: "nobody").perform_async("never-#{i}") }
cancel_jid = IterJob.perform_async("cancelled", 10, 0)
check("Client#cancel! marks an iterable job cancelled", Sidekiq::Client.new.cancel!(cancel_jid) > 0)
Sidekiq::Deploy.mark!("e2e deploy")

start_worker("main", "-c", "5", "-q", "critical,3", "-q", "default,2", "-q", "low,1", "-q", "slow,1")
# A second process to drive remotely, through the API's signals.
start_worker("remote", "-c", "1", "-q", "remote")
process_tagged("remote").quiet!

main = process_tagged("main")
check("ProcessSet: concurrency and queues of the running process",
  main && main["concurrency"] == 5 && main.queues.sort == %w[critical default low slow], main&.queues)
check("ProcessSet#size counts both processes", Sidekiq::ProcessSet.new.size == 2)
check("Stats#processes_size", Sidekiq::Stats.new.processes_size == 2)
check("ProcessSet[identity] looks one process up", Sidekiq::ProcessSet[main.identity]&.tag == "main")

check("perform_bulk: all 500 ran", wait_until(30) { redis("GET", "e2e:sum").to_i == 125_250 }, redis("GET", "e2e:sum"))

# Retries: a failure lands in the retry set with its backoff, then the poller
# (the zpopbyscore script) sends it back to its queue.
entry = wait_until { Sidekiq::RetrySet.new.find_job(flaky_jid) }
check("a failed job lands in the retry set", !!entry)
if entry
  check("with its error and retry count", entry["error_message"] == "flaky failure 1" && entry["retry_count"] == 0)
  check("scheduled at least its 1 s backoff after the failure", entry.score >= entry["failed_at"] / 1000.0 + 1, entry.score - entry["failed_at"] / 1000.0)
end
check("and runs again once due, through the poller", wait_until(30) { traced("flaky") == ["flaky:2"] }, traced("flaky"))
check("the retry set is empty of it", Sidekiq::RetrySet.new.find_job(flaky_jid).nil?)

ran = wait_until(15) { traced("scheduled").size >= 3 && traced("scheduled") }
ran ||= traced("scheduled")
check("the scheduled jobs ran: perform_in, perform_at, rescheduled", ran.map { |r| r.split(":").first }.sort == %w[at in rescheduled], ran)
ran.each do |r|
  name, due, at = r.split(":")
  check("  #{name} ran no earlier than due", at.to_f >= due.to_f - 0.01, (at.to_f - due.to_f).round(2))
end
check("the deleted scheduled job never ran", ran.none? { |r| r.start_with?("deleted") })
check("the schedule set is empty", Sidekiq::ScheduledSet.new.size == 0)

dead = wait_until { Sidekiq::DeadSet.new.find_job(doomed_jid) }
check("a retry: 0 failure goes straight to the dead set", !!dead && Sidekiq::RetrySet.new.find_job(doomed_jid).nil?)
check("after one attempt", redis("GET", "e2e:attempts:doomed") == "1")

parked = wait_until { Sidekiq::RetrySet.new.find_job(parked_jid) }
parked2 = wait_until { Sidekiq::RetrySet.new.find_job(parked2_jid) }
parked3 = wait_until { Sidekiq::RetrySet.new.find_job(parked3_jid) }
check("a failure with an hour's backoff waits in the retry set", parked && parked.at > Time.now + 3500)
check("Stats#retry_size and #dead_size", Sidekiq::Stats.new.retry_size == 3 && Sidekiq::Stats.new.dead_size == 1)

check("a cancelled iterable job stops before its first item", wait_until { traced("iter_cancelled") == ["cancelled"] } && traced("iter:cancelled").empty?, traced("iter_cancelled"))
check("the interrupted iterable job resumed from its cursor", wait_until(20) { traced("iter_done").include?("term") } && traced("iter_resumed") == ["term:#{done_before}"], traced("iter_resumed"))
items = traced("iter:term").map(&:to_i)
check("each of its 40 items ran exactly once across both processes", items == (0...40).to_a, items.size)
check("its state is removed from Redis when it completes", redis("EXISTS", "it-#{iter_jid}") == 0)
check("the job pushed back by the TERM ran again and finished", wait_until { traced("finished").include?("term:2") })

# The Web UI renders from the same Redis keys.
section "Web UI"
%w[/ /busy /queues /queues/nobody /retries /morgue /scheduled /metrics /stats].each do |path|
  res = web_get(path)
  check("GET #{path} renders", res.status == 200, res.status)
end
retries = web_get("/retries").body
check("/retries lists the parked jobs", retries.include?("ParkedRetryJob"))
check("/morgue lists the dead job", web_get("/morgue").body.include?("DoomedJob"))
check("/stats reports redis info", JSON.parse(web_get("/stats").body).dig("redis", "redis_version").to_s != "")

section "API mutations"
redis("SET", "e2e:fixed", "1")
Sidekiq::DeadSet.new.find_job(doomed_jid).retry
check("DeadSet entry #retry runs the dead job again", wait_until { traced("doomed") == ["doomed"] })
check("and takes it out of the dead set", Sidekiq::DeadSet.new.size == 0)
Sidekiq::RetrySet.new.find_job(parked_jid).retry
check("RetrySet entry #retry runs it now", wait_until { traced("parked") == ["parked:2"] }, traced("parked"))
Sidekiq::RetrySet.new.find_job(parked2_jid).kill
check("RetrySet entry #kill moves it to the dead set", Sidekiq::DeadSet.new.find_job(parked2_jid) && Sidekiq::RetrySet.new.size == 1)
Sidekiq::DeadSet.new.retry_all
check("DeadSet#retry_all runs every dead job again", wait_until { traced("parked").include?("parked2:2") } && Sidekiq::DeadSet.new.size == 0, traced("parked"))
Sidekiq::RetrySet.new.kill_all
check("RetrySet#kill_all moves the rest to the dead set", Sidekiq::RetrySet.new.size == 0 && Sidekiq::DeadSet.new.find_job(parked3_jid))
Sidekiq::DeadSet.new.clear
check("DeadSet#clear", Sidekiq::DeadSet.new.size == 0)
summaries = Sidekiq::Stats.new.queue_summaries
check("Stats#queue_summaries", summaries.find { |q| q.name == "nobody" }&.size == 3 && summaries.none?(&:paused), summaries.map(&:to_h))
nobody = Sidekiq::Queue.new("nobody")
check("an unwatched queue keeps its jobs", nobody.size == 3)
nobody.find_job(nobody_jids[1]).delete
check("JobRecord#delete removes one queued job", nobody.size == 2 && nobody.find_job(nobody_jids[1]).nil?)
nobody.clear
check("Queue#clear empties it and forgets the queue", nobody.size == 0 && !Sidekiq::Queue.all.map(&:name).include?("nobody"))

# Remote control: quiet! and stop! go through Redis, picked up by the
# process's heartbeat.
section "remote control through the API"
quiet = wait_until(25) { process_tagged("remote")&.stopping? }
check("Process#quiet! quiets the remote process", !!quiet)
RecordJob.set(queue: "remote").perform_async("while-quiet")
sleep 2
check("a quiet process fetches no new jobs", Sidekiq::Queue.new("remote").size == 1)
process_tagged("remote").stop!
status = wait_exit("remote", 25)
check("Process#stop! stops it", status&.success?, status.inspect)
check("the job it never fetched is still queued", Sidekiq::Queue.new("remote").size == 1)

stop_worker("main")

section "stats and metrics"
# Counters are flushed by the heartbeat and when a process stops; all
# processes are stopped now (the killed one lost its unflushed counts).
stats = Sidekiq::Stats.new
check("Stats#failed counts every failed attempt", stats.failed >= 4, stats.failed)
check("Stats#processed counts every attempt", stats.processed >= 500 + 60 + 9, stats.processed)
history = Sidekiq::Stats::History.new(1)
check("Stats::History has today's counts", history.processed.values.first == stats.processed && history.failed.values.first == stats.failed,
  [history.processed, history.failed])
sum = Sidekiq::Metrics::Query.new.for_job("SumJob")
result = sum.job_results["SumJob"]
check("Metrics: SumJob processed 500 times", result.totals["p"] == 500, result.totals)
check("Metrics: execution time recorded", result.totals["ms"] > 0)
hist = result.hist.values.flatten.sum
check("Metrics: the BITFIELD histogram counts 500 executions", hist == 500, hist)
top = Sidekiq::Metrics::Query.new.top_jobs
check("Metrics#top_jobs lists the job classes", (%w[SumJob RecordJob FlakyJob] - top.job_results.keys).empty?, top.job_results.keys)
check("Metrics: failures by class", top.job_results["FlakyJob"].totals["f"] == 1)
check("deploy marks are read back", sum.marks.map(&:label).include?("e2e deploy"))
stats.reset
check("Stats#reset zeroes the counters", Sidekiq::Stats.new.processed == 0 && Sidekiq::Stats.new.failed == 0)

puts
if $failures.zero?
  puts "sidekiq: all checks passed"
else
  dump_logs
  puts "sidekiq: #{$failures} check(s) failed"
  exit 1
end
