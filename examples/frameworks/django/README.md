Django's Redis cache and cache-backed sessions, and Channels on channels_redis: two daphne servers and a Channels worker, websocket clients on each, group messages crossing servers on both channel layers.

# Django and Channels

Python 3.13, Django 6.1.4, Channels 4.3.2, channels_redis 4.3.0, daphne 4.2.3, redis-py 8.2.0, and
websockets 17.4 as the test client (`requirements.txt` pins every package). Everything uses the
database in `REDIS_URL`.

`main.py` checks, with `django.core.cache.backends.redis.RedisCache`:

- **Cache**: `set`/`get`, the key prefix and version in the stored key, the default `TIMEOUT` as
  the key's TTL, `add`, `get_or_set` computing once, `incr`/`decr` (stored as plain integers),
  `incr` of a missing key raising, `set_many`/`get_many`, `delete_many`, `has_key`, `delete`,
  pickled Python objects.
- **Timeouts**: `timeout=None` (no TTL), `timeout=0` (not stored), `touch` extending and
  `touch(None)` persisting a key, a one-second key expiring.
- **Versions and prefixes**: another version is another key, `incr_version`/`decr_version`, a
  second cache alias with its own `KEY_PREFIX` and `VERSION`; the async API (`aset`, `aincr`,
  `aget`, `aget_or_set`, `ahas_key`); `clear()` empties the database.
- **Sessions** (`SESSION_ENGINE = cache`): a saved session is a cache key with
  `SESSION_COOKIE_AGE` as TTL, loaded by key, `exists`, `cycle_key`, `set_expiry` then expiry,
  `flush`; over HTTP, a session set by server a is read by server b.

Then it starts two `daphne` servers and a `runworker tasks` process, and checks with
`channels_redis.core.RedisChannelLayer`:

- A websocket client on each server joins a group (a sorted set); a `group_send` from a view on
  server b reaches the clients on both servers; `send()` to one channel reaches only its client;
  `group_discard` and disconnecting leave the group.
- The worker process consumes the `tasks` channel, writes the cache and replies with a
  `group_send` that reaches a websocket.
- Per-channel `capacity` raises `ChannelFull`, `receive()` returns messages in order, a message
  older than `expiry` is dropped, `flush()` removes the layer's keys.

and with `channels_redis.pubsub.RedisPubSubChannelLayer`: a `group_send` from server b reaches
clients on both servers, `send()` to one channel, a group still reaching the remaining client
after the other leaves, `flush()`.

redis-py 8 gives connections a 5 s socket timeout by default, and channels_redis blocks in
`BZPOPMIN` for 5 s, so its reads time out as the reply arrives, against Redis 7.2 as well. The
channel layers are configured with `socket_timeout: 10` in their host entry.

## Known failure

`RedisPubSubChannelLayer`: "and the client on server b" fails on pg_redis (both databases) and
passes on Redis 7.2. The consumer on server b subscribes to the group with a second `SUBSCRIBE`
on a connection already in subscribed mode, without waiting for the reply (redis-py does not), and
the view publishes a few milliseconds later. pg_redis takes 50 to 110 ms to process a `SUBSCRIBE`
sent on an already subscribed connection (Redis: under 1 ms), so that `PUBLISH` reaches 0
subscribers and the message is lost.

## Not exercised

Compared with what Django's Redis cache and channels_redis can send:

- Django's cache with several `LOCATION`s (writes to the first server, reads from replicas): one
  server here; the same commands.
- channels_redis sharding over several hosts, Sentinel hosts, and `symmetric_encryption_keys`:
  configuration, not separate commands.
- `ZPOPMIN` on a channel's backup queue (`_clean_receive_backup`): only after a `receive()` is
  cancelled between taking a message and handing it over.
- `group_expiry`: a group member expiring after a day (`ZREMRANGEBYSCORE` on the group is run on
  every `group_send`, which is exercised).
