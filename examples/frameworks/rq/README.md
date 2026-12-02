RQ workers, scheduler and cron: results, retries, dependencies, scheduled and repeated jobs, TTLs, stop and cancel, uniqueness, rate limits, groups, and workers killed mid-job whose abandoned jobs are retried or failed.

# RQ

Python 3.13, RQ 3.0.1 with redis-py 8.2.0 (`requirements.txt` pins every package). No
rq-scheduler: RQ's built-in scheduler (`rq worker --with-scheduler`) and `rq cron`.

`main.py` starts real `rq worker` processes and `rq cron`, and checks:

- **Results**: a return value read with a blocking `latest_result(timeout=)` (`XREAD BLOCK` on the
  results stream), `return_value()`, `FinishedJobRegistry`, `Job.fetch`/`fetch_many`, job meta
  saved by the running job.
- **Suspension and queue order**: `suspend()` while a worker is busy, so it takes nothing more
  and reads as `suspended`; `at_front`; queue counts; after `resume()` the worker drains its
  queues in the order it was given.
- **Failures and retries**: a raising job lands in `FailedJobRegistry` with its traceback and its
  `failure_ttl`; `Retry(max=3, interval=[1, 1])` waits as a scheduled job between attempts and
  finishes on the third; a job returning `Retry` runs again with both results kept
  (`Result.count`); a job past its retries is failed, then requeued from the registry and
  finishes.
- **Callbacks**: `on_success` gets the result, `on_failure` the exception, `on_stopped` is called
  for a stopped job.
- **Dependencies**: a dependent job waits in `DeferredJobRegistry` and runs after its parent;
  `Dependency(allow_failure=True)` runs after a failed parent while a strict dependent stays
  deferred; a job depending on two.
- **Scheduled and repeated jobs**: `enqueue_in` and `enqueue_at` park the job in
  `ScheduledJobRegistry` and run it no earlier than its second (RQ schedules to whole seconds);
  `Repeat(times=2, interval=1)` runs a job three times.
- **TTLs**: a queued job's `ttl`, `result_ttl=2` (the finished job's TTL, then gone),
  `result_ttl=0`.
- **Cancel, stop and uniqueness**: `cancel()` moves a job to `CanceledJobRegistry`;
  `send_stop_job_command` stops a running job over pub/sub (`STOPPED`); `unique=True` refuses a
  second job with the same id, enqueued or scheduled; `Queue.empty()`.
- **Rate limits and groups**: `RateLimit(concurrency=1)` keeps three jobs on two workers from
  overlapping, the waiting ones `rate_limited`; cancelling the slot holder promotes the waiter
  (Lua); a `--burst` worker drains a queue and exits; a `Group` of five jobs, fetched back by name.
- **Cron**: `rq cron` enqueues an interval job repeatedly and the workers run it.
- **Workers**: `Worker.find_by_key` with queues, a recent heartbeat, job counters, `Worker.count`.
- **Workers killed mid-job**: two workers are killed with SIGKILL while running a job each. The
  jobs stay `STARTED` until their heartbeat lapses (job monitoring interval 2 s, plus RQ's minute
  of grace), then a newly started worker's maintenance finds them abandoned: the job with a retry
  left is requeued and finishes on the new worker, the other moves to `FailedJobRegistry` through
  `AbandonedJobError` with its failure callback called; the dead workers drop out of the worker
  registry. This wait makes the run about 65 s long.
- **Shutdown**: `send_shutdown_command` stops each worker with exit code 0, and they unregister.

`TTL` in the recorded commands is the app's own check of job TTLs.

## Not exercised

Compared with the commands in RQ's source and Lua scripts:

- `LPOP` sent directly: `Queue.dequeue_any` without a timeout over several queues, and
  `Queue.compact()`. A burst worker on a single queue uses `LMOVE`, which is exercised; the
  rate-limit scripts' `LPOP` is exercised.
- `LPUSH` inside the rate-limit script: only for a promoted job enqueued with `at_front`.
- `SCARD`: the count of a worker's executions, read by the `rq worker-pool` supervisor.
- `HEXISTS`: a worker registering under the name of one that is still alive.
- `CLIENT LIST`: a worker's fallback for its own address when `CLIENT INFO` fails; `CLIENT INFO`
  answers here.
- Webhooks: HTTP calls, no Redis commands of their own.
- Sentinel and TLS: connection options, not separate commands.
