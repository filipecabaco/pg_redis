# Frameworks

The frameworks teams run on Redis, run unchanged against pg_redis, each once
on a memory database (0) and once on a logged one (8). They are end-to-end
tests of the extension as much as examples: every one runs a real scenario,
checks what happened, failures and recovery included, and CI fails when a
check does.

| Framework | Language | What the app does |
|---|---|---|
<!-- frameworks:start -->
| [Sidekiq](https://github.com/filipecabaco/pg_redis/tree/main/examples/frameworks/sidekiq) | Ruby | Real `sidekiq` processes run weighted and strict queues, bulk, scheduled, retried and dead jobs, a TERM and a `kill -9` mid-job, iterable jobs, and the API, metrics and Web UI that read and change them. |
| [Rails (cache, Kredis, Action Cable)](https://github.com/filipecabaco/pg_redis/tree/main/examples/frameworks/rails) | Ruby | Rails.cache on the Redis cache store, every Kredis type, and Action Cable broadcasting across two Puma servers through the Redis adapter, including a dropped subscriber connection and a remote disconnect. |
| [Celery](https://github.com/filipecabaco/pg_redis/tree/main/examples/frameworks/celery) | Python | Celery workers on a Redis broker and result backend: queues, retries, ETAs, revokes, chords, remote control, events, priorities, and a worker killed mid-task whose task is redelivered. |
| [RQ](https://github.com/filipecabaco/pg_redis/tree/main/examples/frameworks/rq) | Python | RQ workers, scheduler and cron: results, retries, dependencies, scheduled and repeated jobs, TTLs, stop and cancel, uniqueness, rate limits, groups, and workers killed mid-job whose abandoned jobs are retried or failed. |
| [Django (cache, sessions, Channels)](https://github.com/filipecabaco/pg_redis/tree/main/examples/frameworks/django) | Python | Django's Redis cache and cache-backed sessions, and Channels on channels_redis: two daphne servers and a Channels worker, websocket clients on each, group messages crossing servers on both channel layers. |
| [Laravel (queues, Horizon, cache)](https://github.com/filipecabaco/pg_redis/tree/main/examples/frameworks/laravel) | PHP | Laravel's redis cache, locks, rate limiters, sessions and broadcasting, then jobs on `queue:work` workers (priorities, delays, backoff, failed jobs, a worker killed mid-job, uniqueness, overlap, batches) and on Horizon, read back through its dashboard API. |
| [Spring Boot (Session, Cache, Data Redis)](https://github.com/filipecabaco/pg_redis/tree/main/examples/frameworks/spring) | Java | Spring Boot web app: indexed HTTP sessions with expiry events, Redis caching, repositories, streams, pub/sub, transactions and Lua through Lettuce on RESP3. |
| [asynq](https://github.com/filipecabaco/pg_redis/tree/main/examples/frameworks/asynq) | Go | Go task queue: priorities, schedules, retries, the archive, uniqueness, timeouts, cancellation, groups, the Inspector, and a worker killed mid-task. |
<!-- frameworks:end -->

Each app lives in `examples/frameworks/<name>/` with its own `Dockerfile`,
which installs the framework from its package registry at a pinned version.
Nothing from the frameworks is kept in this repository.

## What they send

While the apps run, a `MONITOR` client records every command each one sends.
The table is what the last run recorded (`elixir examples/frameworks/run.exs
--docs`): the commands a framework sends directly, and the ones it sends from
inside its Lua scripts. MONITOR does not show admin commands (`CONFIG`, most
of `CLIENT`, `DEBUG`), as in Redis.

<!-- coverage:start -->
| Framework | Commands | Sent directly | Sent from scripts |
|---|---:|---|---|
| asynq | 22 | `CLIENT SETINFO`, `DEL`, `EVAL`, `EVALSHA`, `GET`, `HELLO`, `HSET`, `HVALS`, `LRANGE`, `PING`, `PUBLISH`, `SADD`, `SELECT`, `SETNX`, `SISMEMBER`, `SMEMBERS`, `SREM`, `SUBSCRIBE`, `ZADD`, `ZREM`, `ZREVRANGE`, `ZSCORE` | `DEL`, `EXISTS`, `EXPIRE`, `EXPIREAT`, `GET`, `HDEL`, `HGET`, `HMGET`, `HSET`, `INCR`, `LLEN`, `LPUSH`, `LRANGE`, `LREM`, `MEMORY USAGE`, `RPOPLPUSH`, `RPUSH`, `SADD`, `SET`, `SETEX`, `SMEMBERS`, `SREM`, `ZADD`, `ZCARD`, `ZRANGE`, `ZRANGEBYSCORE`, `ZREM`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZREVRANGE`, `ZSCORE` |
| celery | 40 | `BRPOP`, `CLIENT SETINFO`, `DEL`, `EVALSHA`, `EXEC`, `EXISTS`, `GET`, `HDEL`, `HELLO`, `HGET`, `HKEYS`, `HLEN`, `HSET`, `INCRBY`, `KEYS`, `LLEN`, `LPUSH`, `LRANGE`, `MGET`, `MULTI`, `PING`, `PSUBSCRIBE`, `PUBLISH`, `PUNSUBSCRIBE`, `RPUSH`, `SADD`, `SCRIPT EXISTS`, `SCRIPT LOAD`, `SELECT`, `SET`, `SETEX`, `SMEMBERS`, `SREM`, `SUBSCRIBE`, `TTL`, `UNSUBSCRIBE`, `WATCH`, `ZADD`, `ZRANGE`, `ZREM` | `DEL`, `EXPIRE`, `GET`, `SADD`, `SET`, `SISMEMBER`, `TIME`, `ZADD`, `ZCOUNT`, `ZRANGEBYSCORE` |
| django | 30 | `BZPOPMIN`, `CLIENT SETINFO`, `DBSIZE`, `DEL`, `EVAL`, `EXEC`, `EXISTS`, `EXPIRE`, `FLUSHDB`, `GET`, `HELLO`, `INCRBY`, `KEYS`, `MGET`, `MSET`, `MULTI`, `PERSIST`, `PUBLISH`, `SELECT`, `SET`, `SUBSCRIBE`, `TTL`, `UNSUBSCRIBE`, `ZADD`, `ZCARD`, `ZCOUNT`, `ZPOPMIN`, `ZRANGE`, `ZREM`, `ZREMRANGEBYSCORE` | `DEL`, `EXPIRE`, `KEYS`, `ZADD`, `ZCOUNT`, `ZRANGE` |
| laravel | 51 | `AUTH`, `BLPOP`, `DECRBY`, `DEL`, `EVAL`, `EXEC`, `EXPIRE`, `EXPIREAT`, `FLUSHDB`, `GET`, `HGET`, `HGETALL`, `HKEYS`, `HMGET`, `HMSET`, `HSET`, `INCRBY`, `KEYS`, `LINDEX`, `LLEN`, `LRANGE`, `LTRIM`, `MGET`, `MULTI`, `PING`, `PSUBSCRIBE`, `PUBSUB NUMPAT`, `PUBSUB NUMSUB`, `PUNSUBSCRIBE`, `RPUSH`, `SADD`, `SCAN`, `SELECT`, `SET`, `SETEX`, `SETNX`, `SMEMBERS`, `SREM`, `SUBSCRIBE`, `TTL`, `UNSUBSCRIBE`, `ZADD`, `ZCARD`, `ZCOUNT`, `ZRANGE`, `ZREM`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZREVRANGE`, `ZREVRANGEBYSCORE`, `ZSCAN` | `DEL`, `EXISTS`, `EXPIRE`, `GET`, `HGET`, `HINCRBY`, `HMGET`, `HMSET`, `HSETNX`, `LLEN`, `LPOP`, `MGET`, `PUBLISH`, `RPUSH`, `SADD`, `SET`, `SETEX`, `ZADD`, `ZCARD`, `ZRANGEBYSCORE`, `ZREM`, `ZREMRANGEBYRANK`, `ZSCAN` |
| rails | 61 | `AUTH`, `CLIENT KILL`, `CLIENT LIST`, `CLIENT SETNAME`, `DBSIZE`, `DECR`, `DECRBY`, `DEL`, `EVALSHA`, `EXEC`, `EXISTS`, `EXPIRE`, `EXPIREAT`, `FLUSHDB`, `GET`, `HDEL`, `HGET`, `HGETALL`, `HKEYS`, `HMGET`, `HSET`, `HVALS`, `INCR`, `INCRBY`, `INFO`, `LPUSH`, `LRANGE`, `LREM`, `LTRIM`, `MGET`, `MULTI`, `PTTL`, `PUBLISH`, `PUBSUB CHANNELS`, `PUBSUB NUMSUB`, `RPUSH`, `SADD`, `SCAN`, `SCARD`, `SCRIPT LOAD`, `SELECT`, `SET`, `SISMEMBER`, `SMEMBERS`, `SMOVE`, `SPOP`, `SRANDMEMBER`, `SREM`, `STRLEN`, `SUBSCRIBE`, `TIME`, `TTL`, `UNLINK`, `UNSUBSCRIBE`, `UNWATCH`, `WATCH`, `ZADD`, `ZRANGE`, `ZREM`, `ZREMRANGEBYRANK`, `ZSCORE` | `GET`, `SETNX` |
| rq | 53 | `BLMOVE`, `BLPOP`, `CLIENT INFO`, `CLIENT SETINFO`, `CLIENT SETNAME`, `DEL`, `EVALSHA`, `EXEC`, `EXISTS`, `EXPIRE`, `GET`, `HELLO`, `HGET`, `HGETALL`, `HINCRBY`, `HINCRBYFLOAT`, `HSET`, `INCRBY`, `INFO`, `LLEN`, `LMOVE`, `LPUSH`, `LRANGE`, `LREM`, `MULTI`, `PERSIST`, `PUBLISH`, `RPUSH`, `SADD`, `SCRIPT EXISTS`, `SCRIPT LOAD`, `SELECT`, `SET`, `SMEMBERS`, `SREM`, `SUBSCRIBE`, `TTL`, `UNSUBSCRIBE`, `UNWATCH`, `WATCH`, `XADD`, `XLEN`, `XREAD`, `XREVRANGE`, `ZADD`, `ZCARD`, `ZRANGE`, `ZRANGEBYSCORE`, `ZREM`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZREVRANGE`, `ZSCORE` | `DEL`, `EXISTS`, `EXPIRE`, `GET`, `HGET`, `HMGET`, `HSET`, `LPOP`, `RPUSH`, `SADD`, `SET`, `SREM`, `ZADD`, `ZCARD`, `ZCOUNT`, `ZPOPMIN`, `ZREM` |
| sidekiq | 51 | `BITFIELD`, `BITFIELD_RO`, `BRPOP`, `CLIENT SETINFO`, `DBSIZE`, `DEL`, `EVALSHA`, `EXEC`, `EXISTS`, `EXPIRE`, `GET`, `HELLO`, `HGET`, `HGETALL`, `HINCRBY`, `HMGET`, `HSET`, `HSETNX`, `INCR`, `INCRBY`, `INFO`, `LINDEX`, `LLEN`, `LPUSH`, `LRANGE`, `LREM`, `MGET`, `MSET`, `MULTI`, `PING`, `RPOP`, `RPUSH`, `SADD`, `SCARD`, `SCRIPT LOAD`, `SELECT`, `SET`, `SISMEMBER`, `SREM`, `SSCAN`, `TTL`, `UNLINK`, `ZADD`, `ZCARD`, `ZINCRBY`, `ZPOPMIN`, `ZRANGE`, `ZREM`, `ZREMRANGEBYRANK`, `ZREMRANGEBYSCORE`, `ZSCAN` | `ZRANGE`, `ZREM` |
| spring | 73 | `APPEND`, `BLPOP`, `CLIENT INFO`, `CLIENT SETINFO`, `CONFIG GET`, `CONFIG SET`, `DEL`, `EVAL`, `EVALSHA`, `EXEC`, `EXISTS`, `EXPIRE`, `GET`, `GETEX`, `GETSET`, `HDEL`, `HELLO`, `HGETALL`, `HINCRBY`, `HLEN`, `HMSET`, `HSETNX`, `INCRBY`, `KEYS`, `LMOVE`, `LPOP`, `LPUSH`, `LRANGE`, `LTRIM`, `MGET`, `MSET`, `MULTI`, `PEXPIRE`, `PING`, `PSUBSCRIBE`, `PUBLISH`, `PUNSUBSCRIBE`, `RENAME`, `RPUSH`, `SADD`, `SCAN`, `SCARD`, `SCRIPT FLUSH`, `SDIFF`, `SELECT`, `SET`, `SINTER`, `SISMEMBER`, `SMEMBERS`, `SREM`, `SUBSCRIBE`, `TTL`, `TYPE`, `UNLINK`, `UNSUBSCRIBE`, `WATCH`, `XACK`, `XADD`, `XCLAIM`, `XGROUP CREATE`, `XINFO CONSUMERS`, `XINFO GROUPS`, `XLEN`, `XPENDING`, `XREADGROUP`, `XTRIM`, `ZADD`, `ZCARD`, `ZINCRBY`, `ZRANGEBYSCORE`, `ZREMRANGEBYSCORE`, `ZREVRANGE`, `ZREVRANK` | `GET`, `SET` |
<!-- coverage:end -->

## What they found

Running them found three differences from Redis that no test here had
caught, all fixed in
[#37](https://github.com/filipecabaco/pg_redis/pull/37):

- A `SUBSCRIBE` on a connection already subscribed took milliseconds to take
  effect, so a `PUBLISH` sent right after it reached nobody. Celery's result
  consumer and Django Channels' pub/sub layer both lost messages to it.
- `MONITOR` did not show what a subscribed client sends, `UNSUBSCRIBE` and
  `PUNSUBSCRIBE` among it (Rails, Laravel).
- `CLIENT INFO` reported `resp=2` after `HELLO 3` (Spring, through Lettuce).

## Run them

pg_redis must be running, starting connections on database 0 as Redis does
(most clients send no `SELECT 0`); the apps join its container's network, so no port
needs publishing:

```sh
PG_REDIS_DEFAULT_DB=0 docker compose up -d --wait postgres
elixir examples/frameworks/run.exs                  # all of them
elixir examples/frameworks/run.exs sidekiq celery   # some
mise run frameworks                                 # all, with the stack
```

`--docs` rewrites the coverage table above from the run, and
`examples/frameworks/coverage.json` keeps the per-database counts.
