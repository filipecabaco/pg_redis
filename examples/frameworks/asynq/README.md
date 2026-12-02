Go task queue: priorities, schedules, retries, the archive, uniqueness, timeouts, cancellation, groups, the Inspector, and a worker killed mid-task.

# asynq

- Language: Go 1.27.4
- Framework: [asynq](https://github.com/hibiken/asynq) v0.26.0, on go-redis v9.14.1 (pinned in `go.mod` / `go.sum`)
- Client protocol: go-redis sends `HELLO 3`, so every connection runs on RESP3

One binary is both the scenario and, run as `app worker <role>`, the asynq
workers it starts as subprocesses: real `asynq.Server`s, not inline handlers.
Handlers record each start, success and error to a file the scenario reads;
everything else is read back through asynq's own `Inspector`.

## What the scenario checks

- **Worker killed hard**: a worker takes a task and is `SIGKILL`ed. The task
  stays `active`; once its 30s lease has lapsed (and asynq's 30s clock-skew
  allowance), the other worker's recoverer hands it back as a retry and it
  completes on the second attempt (about 62s after the kill; the rest of the
  scenario runs meanwhile).
- **Priorities**: nine tasks across `critical`, `default` and `low`, enqueued
  before any worker serves them, run in strict priority order.
- **Results and retention**: a handler's `ResultWriter` output is read back
  from a `completed` task.
- **Scheduling**: `ProcessIn` and `ProcessAt` tasks are listed as scheduled and
  do not run before they are due (asynq keeps due times in whole seconds).
- **Retries and the archive**: a task that fails twice succeeds on its third
  attempt, with the gaps the server's custom `RetryDelayFunc` sets; tasks out of
  retries, `MaxRetry(0)` and `SkipRetry` are archived with their last error;
  `RevokeTask` leaves no trace. `RunTask` re-runs an archived task, `DeleteTask`
  and `DeleteAllArchivedTasks` remove them.
- **Uniqueness**: `Unique(ttl)` refuses a duplicate with `ErrDuplicateTask`,
  accepts a different payload, and releases the lock when the task is deleted;
  a reused `TaskID` gets `ErrTaskIDConflict`.
- **Timeouts and deadlines**: `Timeout` and `Deadline` end the handler's
  context, and the task is archived with `context deadline exceeded`.
- **Cancellation**: `Inspector.CancelProcessing` (pub/sub) cancels a running
  handler's context.
- **Pause**: a paused queue holds its task; unpausing runs it.
- **Groups**: three tasks in a group of maximum size 3 are aggregated into one
  task; a lone task in another group is aggregated after the 5s grace period.
- **Scheduler**: a periodic `@every 1s` task runs repeatedly; the Inspector
  lists the scheduler entry and its enqueue events.
- **Inspector**: `UpdateTaskPayload`, `ArchiveTask`, `ArchiveAll*`,
  `RunAll*`, `DeleteAll*`, `DeleteQueue` (refused on a non-empty queue), the
  queue list, `GetQueueInfo` counters (processed, failed, memory usage),
  `History`, `Servers` and `ListCompletedTasks`.
- **Graceful shutdown**: `SIGTERM` gives the in-flight task back to `pending`,
  and the stopped servers leave the server list.

## Not exercised

Compared against the commands asynq v0.26.0 can send (its Go calls and the
`redis.call`s in its Lua scripts), the scenario reaches all of them except:

- `INFO`, from the internal `RDB.RedisInfo`, which nothing in the library
  calls; asynq's separate CLI module (`asynq stats`) does.
- `CLUSTER INFO`, `CLUSTER SLOTS`, `CLUSTER KEYSLOT`, `CLUSTER NODES`
  (`Inspector.ClusterKeySlot` / `ClusterNodes`): need a Redis Cluster.
- `KEYS`, `TTL`, `HGETALL`, and `ZCARD`/`ZRANGE` sent directly rather than
  from a script: only asynq's test utilities send them.
- `GroupMaxDelay`: the aggregation path for a group held past a maximum delay
  is the same script as the grace-period path the scenario runs, on another
  branch.
- Sentinel and cluster connection options (`RedisFailoverClientOpt`,
  `RedisClusterClientOpt`).
