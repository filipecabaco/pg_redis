Spring Boot web app: indexed HTTP sessions with expiry events, Redis caching, repositories, streams, pub/sub, transactions and Lua through Lettuce on RESP3.

# Spring

- Language: Java 25 (Eclipse Temurin), built with Maven 3.10.2
- Framework: Spring Boot 4.2.0, which pins Spring Data Redis 4.2.0 (release
  train 2026.1.0), Spring Session Data Redis 4.2.0, Lettuce 7.8.0 and Spring
  Framework 7.1.0
- Client protocol: Lettuce's default, `HELLO 3` (RESP3) with the password

The app is a real Spring Boot web application on a random port with
`@EnableRedisIndexedHttpSession`, `@EnableCaching` and
`@EnableRedisRepositories`. Once the context is up, `Scenario` drives it over
HTTP and through the Spring Data Redis APIs, prints each check and exits
non-zero if any fails.

## What the scenario checks

- **Connection**: Lettuce negotiated RESP3 (`CLIENT INFO` reports `resp=3`),
  and Spring Session's default `ConfigureNotifyKeyspaceEventsAction` applied its
  `CONFIG SET notify-keyspace-events` (read back with `CONFIG GET`). The
  action is left at its default: `ConfigureRedisAction.NO_OP` is only for
  servers that refuse `CONFIG` (some managed Redis services), and pg_redis
  accepts it.
- **Sessions** (`RedisIndexedSessionRepository`, over HTTP with cookies):
  `SessionCreatedEvent` arrives over pub/sub for each login; attributes persist
  across requests; the session hash and its expiry key are stored as Spring
  Session lays them out; `findByPrincipalName` uses the principal index;
  `changeSessionId` renames the session and its index entry; `invalidate` fires
  `SessionDeletedEvent` and drops the index entry; a session with a 2s inactive
  interval fires `SessionExpiredEvent` from the keyspace `expired` notification
  and is no longer served.
- **Cache** (`RedisCacheManager`): `@Cacheable` loads once per key and stores
  with the configured TTL; `@CachePut` replaces; `@CacheEvict` removes one key;
  a 2s-TTL cache expires and reloads; a time-to-idle cache pushes its expiry
  back on read (`GETEX`); `allEntries` eviction clears by `SCAN` on the
  non-locking writer and by `KEYS` on the locking one; `sync = true` loads once
  across eight threads; hit, miss and put statistics. With Lettuce, Spring Data
  Redis 4 writes the cache asynchronously, so the checks wait for writes to
  land.
- **Repositories** (`@RedisHash`): save, count, a finder on an `@Indexed`
  field, `@TimeToLive` expiry raising `RedisKeyExpiredEvent` and cleaning the
  index, and delete updating it.
- **Templates**: strings (TTL, `SET NX`, `INCRBY`, `MSET`/`MGET`, `APPEND`,
  `GETSET`), hashes, lists (including `LMOVE` and a `BLPOP` woken by a push
  from another connection), sets, sorted sets, and a pipeline.
- **Streams**: two consumers in a group read through
  `StreamMessageListenerContainer`, each entry delivered once and acknowledged;
  `XPENDING`, `XINFO`, an unacknowledged entry claimed by another consumer, and
  `XTRIM`.
- **Pub/sub**: `RedisMessageListenerContainer` delivers channel and pattern
  messages, and nothing else.
- **Transactions**: a `SessionCallback` transfer under `WATCH`/`MULTI`/`EXEC`
  commits; a second one whose watched key another connection changes aborts.
- **Lua**: `RedisScript` compare-and-set (sent as `EVALSHA`, falling back to
  `EVAL`), reloaded after `SCRIPT FLUSH`, and a script returning a table.

Fails on pg_redis until the server reports `resp=3` in `CLIENT INFO` for a
RESP3 connection (it speaks RESP3 correctly; only the reported field is
wrong).

## Not exercised

Spring Data Redis wraps nearly every Redis command in `RedisTemplate`, so the
list below is the commands the Spring features themselves (Spring Session,
the cache writer, repositories, the listener containers) can send that the
scenario does not trigger, plus template families left out:

- `CONFIG SET`: sent, but MONITOR does not show it (it is checked in-app).
- `PERSIST`: Spring Session and repositories send it only for a session or
  entity with no expiry (negative inactive interval, no `@TimeToLive`, after
  one had been set).
- The minute-based expiration store's cleanup cron (`0 * * * * *`), which
  touches each session due in the past minute (`SMEMBERS`, `EXISTS`, `DEL`):
  the run is shorter than its first tick. The alternative
  `SortedSetRedisSessionExpirationStore` (`ZADD`, `ZRANGEBYSCORE`, `ZREM`) is
  opt-in.
- `RedisSessionRepository` (the non-indexed repository: `HMSET`, `EXPIREAT`,
  `RENAME`) and the reactive session repositories for WebFlux.
- Cache `putIfAbsent` (`SET NX` and `GET`) and `RedisCacheManager` with
  `transactionAware()`.
- Repository features beyond a simple index: geospatial indexes (`GEOADD`,
  `GEORADIUS`), partial updates, query by example, and `OR` finders (`SUNION`).
- Template families not used here: geo, HyperLogLog, bitmaps and `BITFIELD`,
  `SORT`, `OBJECT`, `DUMP`/`RESTORE`, and cluster and Sentinel topologies.
