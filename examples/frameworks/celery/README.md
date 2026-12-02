Celery workers on a Redis broker and result backend: queues, retries, ETAs, revokes, chords, remote control, events, priorities, and a worker killed mid-task whose task is redelivered.

# Celery

Python 3.13, Celery 5.7.0 with kombu 5.7.0 and redis-py 8.2.0 (`requirements.txt` pins every
package). Redis is both the broker (kombu's `redis` transport) and the result backend.

`main.py` starts real `celery worker` processes (prefork pool, events on) and checks:

- **Workers**: two workers answer a broadcast `ping`.
- **Results**: return values, `SUCCESS` state, the stored result's TTL equals `result_expires`,
  extended results (task name and args), several results read together, `forget()` deletes it.
- **Routing**: tasks sent to `high` and `low` run from those queues; `task_routes` sends a task to
  its queue.
- **Retries**: a task that fails twice succeeds on its third attempt after two one-second
  countdowns, with `retries == 2`; past `max_retries` a task is `FAILURE` with its exception and
  traceback.
- **Countdown and ETA**: the worker holds a countdown task as scheduled (`inspect().scheduled()`),
  runs it no earlier than asked; an `eta` task likewise; a task past its `expires` is `REVOKED`.
- **Revoke**: a revoke reaches the worker by broadcast (`inspect().revoked()`) and the task never
  runs; `revoke(terminate=True)` kills a running task.
- **Canvas**: a group of ten, a saved and restored `GroupResult`, a chord (the backend's Lua
  scripts count the header results and claim the callback) whose counters are cleaned up, a chain,
  a chord whose header fails, a chain through a group into a callback.
- **Remote control**: `active_queues`, `stats`, `registered`, `rate_limit`, `add_consumer` (a task
  then runs from the new queue), `cancel_consumer`.
- **Purge**: three messages on an unconsumed queue, `purge()` removes them.
- **Priorities**: six tasks queued with priorities while nobody consumes, then drained by a
  one-process worker in priority order (0 first, ties in order), from the transport's per-priority
  lists.
- **Worker killed mid-task**: an `acks_late` task's worker is killed with SIGKILL. The message sits
  in the transport's `unacked` hash until the visibility timeout (8 s here), then another worker
  restores it and runs it; it ran exactly twice and `unacked` is empty again.
- **Events**: a `Receiver` sees `task-sent/received/started/succeeded`, `task-retried`,
  `task-failed`, worker heartbeats and `worker-online` (fanout over pub/sub).
- **Shutdown**: a broadcast `shutdown` stops both workers with exit code 0.

`HLEN`, `HKEYS`, `HGET`, `KEYS` and `TTL` in the recorded commands come partly from the app's own
checks (reading `unacked`, the chord keys and result TTLs), not from Celery.

## Known failure

A run fails now and then on pg_redis (either database) with `TimeoutError` from
`AsyncResult.get()`, and never on Redis 7.2. Celery's result consumer keeps one pub/sub connection
and sends a `SUBSCRIBE celery-task-meta-<id>` on it for each task it sends, without waiting for
the reply; the worker stores the result and `PUBLISH`es it. pg_redis takes 50 to 110 ms to process
a `SUBSCRIBE` sent on an already subscribed connection (Redis: under 1 ms), so a task that
finishes sooner publishes to nobody: the result is stored, but `get()` never hears of it. In a
loop of 40 `add.delay().get(timeout=3)`, 9 timed out on pg_redis with all 9 results stored, and
none on Redis 7.2.

## Not exercised

Compared with what kombu's `redis` transport and Celery's `redis` result backend can send:

- `RPOP`: kombu's non-blocking `basic_get` (`SimpleQueue.get_nowait`, `Queue.get`). Celery
  workers consume with `BRPOP` only.
- `PEXPIRE`: set on a queue declared with `x-expires` when the declaring channel publishes to it.
  Celery's pidbox reply queues have `x-expires`, but replies are published by the worker, whose
  channel did not declare them; the expiry is instead kept by the binding-refresh Lua script.
- `LRANGE`/`RPUSH`/`LLEN` in the chord script: only with `result_chord_ordered=False` (the
  default, used here, keeps chord results in a sorted set).
- `EXPIRE` sent directly by the backend (`expire()`): used for group results saved with an
  expiry outside a chord; the chord scripts' `EXPIRE` is exercised.
- Sentinel (`sentinel://`), TLS (`rediss://`), `global_keyprefix`, streaming credential
  re-authentication: connection options, not separate commands.
- Redis Cluster: kombu's Redis transport does not support it.
