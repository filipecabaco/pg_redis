Laravel's redis cache, locks, rate limiters, sessions and broadcasting, then jobs on `queue:work` workers (priorities, delays, backoff, failed jobs, a worker killed mid-job, uniqueness, overlap, batches) and on Horizon, read back through its dashboard API.

# Laravel and Horizon

PHP 8.4.28, Laravel 13.45.0, Horizon 5.52.0, phpredis 6.3.0 (Laravel's default
`redis.client`), Guzzle 7.17.2 for the HTTP calls. `composer.json` pins the
direct dependencies and `composer.lock` every package; the image installs them
from Packagist and phpredis from PECL. Only the app is in this directory: its
`artisan`, `bootstrap/`, `config/`, `routes/`, `public/index.php` and `app/`
are written for this scenario, not copied from Laravel's skeleton.

Both Redis connections Laravel separates (`default` for queues, sessions,
locks and broadcasting, `cache` for the cache store) point at `REDIS_DB`.
What Laravel keeps in SQL (`failed_jobs`, `job_batches`) is in SQLite inside
the container, and so is the scenario's own record of what each job did, so
the commands counted are Laravel's and Horizon's.

`php artisan e2e` runs it, starting real processes beside itself:
`queue:work` workers, `horizon`, `serve` for the HTTP side, and two
broadcast listeners.

## What it checks

- **Cache** (`redis` store): `flush`, `put`/`get` with the TTL on the key,
  `add` (its Lua script), `remember`, `increment`/`decrement`, `forever`,
  `putMany`/`many`, `pull`, `forget`, `touch`, expiry, tags (put, forever,
  increment, flushing one tag and then the shared one) and
  `cache:prune-stale-tags`.
- **Locks**: acquire, refused to a second owner, `isLocked`, release by owner
  only, `refresh`, `restoreLock`, `forceRelease`, `block` until the holder's
  lock expires, `get(callback)`, `Cache::withoutOverlapping`, `Cache::funnel`.
- **Rate limiters**: `RateLimiter::attempt`/`tooManyAttempts`/`remaining`/
  `availableIn`/`clear`; `Redis::throttle` (3 of 5 allowed) and
  `Redis::funnel` (2 slots, a third refused, freed after), both Lua.
- **Sessions** over HTTP with the redis driver: a visit counter across
  requests, the payload in Redis, a second client's own session, `invalidate`
  deleting the old key.
- **Broadcasting** with the redis broadcaster: an `OrderShipped` event
  broadcast at once and an `OrderQueued` one from a worker, to a public and a
  private channel (the broadcaster's Lua `PUBLISH`); one listener on
  `SUBSCRIBE`, one on `PSUBSCRIBE`, as an Echo server listens, both receiving
  both events and leaving.
- **`queue:work`**: jobs on three queues pushed before any worker (and three
  more with `Queue::bulk`, a `MULTI`/`EXEC`), sizes, `pendingJobs`,
  `totalSize` (`KEYS queues:*`); one worker serves `high,default,low` in
  priority order. Then two workers: a delayed job waits in the delayed sorted
  set and runs when due (the migration Lua script); a job failing twice is
  retried after its backoff and succeeds on its third try; a job out of tries
  lands in `failed_jobs` with `failed()` called, and `queue:retry all` runs it
  again; `ShouldBeUnique` queues a job once while it is pending and again once
  it ran; `WithoutOverlapping` and `Redis::funnel` in jobs run two jobs one
  after the other; `RateLimitedWithRedis` (2 a second) releases and later
  runs all six; a batch finishes with its `then` and `finally` callbacks; a
  chain runs in order; `queue:pause`/`queue:resume`; `queue:monitor`;
  `queue:clear`; `queue:restart` stops every worker.
- **A worker killed mid-job**: a job hangs, it is in the reserved sorted set,
  its worker gets `SIGKILL`; a new worker (on a connection with
  `retry_after` 4 s and `block_for` 1, so it pops with `BLPOP`) takes it again
  only once `retry_after` has passed, as attempt 2, and nothing is left
  reserved.
- **Horizon**: two supervisors start (`auto` balancing by queue size on
  `default,hz-emails`, `simple` with 2 processes on `hz-notify`); 24 slow jobs
  make the auto-balanced pool grow (seen in `/masters` and in the worker
  PIDs). Read back over HTTP, through the `web` middleware with the
  dashboard's XSRF cookie: `/stats` (status, processes, recent and failed
  counts, busiest queue), `/masters`, `/workload`, `/jobs/completed`,
  `/jobs/silenced` (a job in `horizon.silenced`), `/jobs/pending`,
  `/jobs/{id}` with its tags, `/jobs/failed` and `/jobs/failed/{id}` with its
  exception, `POST /jobs/retry/{id}` and the retry recorded on the failed
  job, `POST`/`GET`/`DELETE /monitoring` for a tag and the jobs it collected,
  `/batches` and `/batches/{id}`, and after `horizon:snapshot`
  `/metrics/jobs`, `/metrics/jobs/{class}`, `/metrics/queues`,
  `/metrics/queues/{queue}`. Commands: `horizon:status`, `horizon:purge`,
  `horizon:pause` (nothing runs), `horizon:clear` on a queue,
  `horizon:continue`, `horizon:forget`, `horizon:terminate` (exits 0, its
  master leaves the dashboard).

`PING`, `TTL` and `PUBSUB NUMSUB`/`NUMPAT` in the recorded commands are the
scenario's own: waiting for the server, checking a TTL, waiting for the
listeners to subscribe.

## Not exercised

Searched in the installed `laravel/framework` (`Queue`, `Cache`, `Redis`,
`Broadcasting`, `Session`) and `laravel/horizon` sources, Lua scripts
included:

- `PERSIST`, in the lock refresh script: only when a lock is refreshed with
  no expiry (`refresh(0)`); the scenario refreshes with a TTL.
- `HDEL` on Horizon's orphaned-process hash: only when `horizon:purge` finds
  orphaned worker processes and later sees them gone. The scenario runs it
  with none.
- `INCR job_id` and `EXISTS` in Horizon (`RedisJobRepository::nextJobId`,
  `Lock::exists`): defined, but nothing in Horizon 5.52 calls them.
- Horizon's long-wait notifications (`LongWaitDetected`, through its `Lock`):
  need a mail or Slack route.
- `PUBLISH` sent directly, and the cluster paths of `bulk` and `scanQueueKeys`
  (`SCAN` per node): only on a Redis Cluster connection.
- `EVALSHA` / `SCRIPT LOAD`, `HSCAN`, `SSCAN`: wrappers on Laravel's
  `PhpRedisConnection` for application code; the framework itself uses
  `EVAL`, and `SCAN`/`ZSCAN`.
- `Cache::flushLocks` (`FLUSHDB` on the lock connection): would empty
  `REDIS_DB`, which both connections share here.
- `Cache::flexible` (stale-while-revalidate, refreshed in a deferred callback
  after the response), session blocking (`->block()` on a route) and
  `ThrottlesExceptionsWithRedis`: the same locks and duration-limiter script
  the scenario already runs.
- The predis client, Sentinel and TLS: the scenario uses phpredis over
  plain TCP.
