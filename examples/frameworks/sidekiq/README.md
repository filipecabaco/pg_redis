Real `sidekiq` processes run weighted and strict queues, bulk, scheduled, retried and dead jobs, a TERM and a `kill -9` mid-job, iterable jobs, and the API, metrics and Web UI that read and change them.

# Sidekiq

Ruby 4.0.10, Sidekiq 8.1.8 (OSS) with redis-client 0.31.0, locked in
`Gemfile.lock`. `jobs.rb` holds the jobs, loaded by every `sidekiq -r ./jobs.rb`
process; `scenario.rb` enqueues, starts and stops those processes as children,
and checks the outcome through Redis and Sidekiq's own API.

## What it checks

- **Strict queues** (`-q critical -q default -q low`, one thread): the queues
  drain in order, FIFO within each. Before the process starts, `Stats`
  (`enqueued`, `queues`), `Queue.all`, `Queue#size`, `#find_job`, `#each` and
  `#latency` see the waiting jobs.
- **Weighted queues** (`-q critical,10 -q low,1`): all 60 jobs run, the
  heavier queue is fetched first most of the time, the lighter one is not
  starved; `ProcessSet` reports the weights.
- **Hard kill** (`kill -9` mid-job): `WorkSet` showed the job in progress; after
  the kill the job is in no queue nor set, because `BRPOP` took it off the
  queue and OSS keeps no in-progress copy (Sidekiq Pro's `super_fetch` would).
  The dead process's heartbeat lingers until its 60 s TTL, and the API lists it
  and its job, stale.
- **Graceful shutdown** (`TERM`, `-t 3`): a job that outlives the timeout is
  pushed back to its queue, unfinished, and runs to the end on the next
  process; an iterable job saves its cursor in Redis, pushes itself back, and
  the next process resumes from the cursor so each of its 40 items runs exactly
  once; its state is removed when it completes. `Client#cancel!` stops another
  iterable job before its first item.
- **Bulk**: `perform_bulk` of 500 jobs in batches of 100; all run.
- **Scheduled jobs**: `perform_in` and `perform_at`, a deleted one
  (`SortedEntry#delete`) that never runs, and one moved an hour earlier
  (`#reschedule`, `ZINCRBY`); each runs no earlier than due, through the
  poller and its `zpopbyscore` Lua script (`EVALSHA` after `SCRIPT LOAD`).
- **Retries**: a failure lands in the retry set with its error, retry count and
  a score at least its 1 s backoff after the failure, and runs again once due
  through the same poller. `retry: 0` sends a failure straight to the dead set.
- **API mutations**: a dead job retried (`entry.retry`), a retry retried early,
  one killed into the dead set, `DeadSet#retry_all` (`ZPOPMIN`),
  `RetrySet#kill_all`, `DeadSet#clear`, `JobRecord#delete` (`LREM`),
  `Queue#clear`, `Stats#queue_summaries`, `ProcessSet[identity]`.
- **Remote control**: `Process#quiet!` and `#stop!` reach another process
  through its signal list, picked up by its heartbeat; quiet, it fetches no new
  job, and it exits on `stop!` leaving that job queued.
- **Web UI**: `/`, `/busy`, `/queues`, `/queues/:name`, `/retries`, `/morgue`,
  `/scheduled`, `/metrics` and `/stats` render (through `Rack::MockRequest`)
  and show the parked and dead jobs and the server's `INFO`.
- **Stats and metrics**, once every process has stopped and flushed:
  `Stats#processed`/`#failed`, `Stats::History`, `Metrics::Query#for_job` and
  `#top_jobs` (per-minute hashes and the `BITFIELD` execution-time histogram,
  read back with `BITFIELD_RO`: 500 executions of the bulk job), a
  `Sidekiq::Deploy.mark!`, and `Stats#reset`.

## Not exercised

Commands and features Sidekiq 8.1.8 (OSS) can use that the scenario does not
trigger:

- `TYPE`: `Paginator` asks it only for keys outside its built-in cache (`retry`,
  `schedule`, `dead`, `queue:*`), which the shipped Web UI pages never page.
- The profiler (`HSET`/`ZADD`/`EXPIRE` of `profiles`, read by `ProfileSet`):
  needs the `vernier` gem and a job with the `profile` option.
- The `NOSCRIPT` path of the poller (reload the script, then `EVALSHA` again):
  only taken after `SCRIPT FLUSH` or a server restart while a process runs.
- Web UI form posts (retry, delete, kill, quiet, stop from the browser): the
  same API calls the scenario makes directly, behind CSRF.
- Pro and Enterprise features: `super_fetch` (reliable fetch that recovers the
  job lost to `kill -9`), queue pausing (only the `SISMEMBER paused` read is in
  OSS), batches, unique jobs, rate limiters, periodic jobs, leader election.
- Active Job's Sidekiq adapter: the Rails app covers Rails' Redis users.
