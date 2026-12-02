Rails.cache on the Redis cache store, every Kredis type, and Action Cable broadcasting across two Puma servers through the Redis adapter, including a dropped subscriber connection and a remote disconnect.

# Rails

Ruby 4.0.10, Rails 8.1.4.1 (railties, Action Cable, Active Support), redis-rb
5.4.1 (the newest Kredis accepts), Kredis 1.8.0 and Puma 8.1.4, locked in
`Gemfile.lock`. `app.rb` is a minimal Rails application with no database;
`config/cable.yml` and `config/redis/shared.yml` are the standard Rails files
that point Action Cable and Kredis at Redis. `scenario.rb` loads the
application to use the cache and Kredis, and starts it twice under Puma as two
Action Cable servers; `ws_client.rb` is a WebSocket client on websocket-driver,
the library Action Cable itself depends on.

## What it checks

**`Rails.cache` (`RedisCacheStore`, namespace `e2e-cache`, a pool of 5)**:
read/write of strings and structured values under the namespace; `exist?`;
`fetch` running its block on a miss only, and `force: true`; `expires_in`
setting the key's TTL and the entry gone after it; `unless_exist` (`SET NX`);
`race_condition_ttl` keeping the key past its expiry and serving the stale
value to a second caller while the first recomputes; `write_multi` with a TTL,
`read_multi`, `fetch_multi` computing only the missing keys;
`increment`/`decrement`/`read_counter`, `expires_in` on a counter through
`EXPIRE NX` that a later increment does not reset; compression of a large
value; cache versioning; `with_local_cache` serving repeated reads from memory;
`delete`, `delete_multi`, `delete_matched` over 100 keys (`SCAN` + `UNLINK`);
`stats` (`INFO`); `clear` with a namespace deleting only the namespace, and
without one flushing the database.

**Kredis**: `counter` (with expiry and a default), `integer`, `string` with
`expires_in`, `expire_in` and `expire_at`, `json`, `datetime`, `boolean`,
`flag` (marked with an expiry, `force: false`), `list`, `unique_list` with a
limit (dedup and trim from either end, in `MULTI`), `set` (`SPOP`,
`SRANDMEMBER`, `SMOVE`, replace), `ordered_set` with a limit (scores from
`TIME`), `hash`, `cycle`, `enum` (default, ignores values outside its list,
reset), `slots` and `slot`, `limiter` resetting with its window; model
attributes under the model's key, a default set under `WATCH`; an
`after_change` callback; `Kredis::Migration.migrate_all` (its Lua copy script,
`EVALSHA` in `MULTI`, not overwriting existing keys) and `delete_all`.

**Action Cable, two Puma servers, one Redis** (`channel_prefix: e2e`):
connections on server a and server b; each server subscribes its streams and
its connections' internal channels in Redis, one subscriber per server per
stream (`PUBSUB CHANNELS`/`NUMSUB`); a broadcast sent through server b reaches
a client on server a; a channel action performed on server a reaches a client
on server b; rooms are isolated; a rejected subscription and a rejected
connection; unsubscribing the last local listener unsubscribes the server in
Redis; after `CLIENT KILL` of server a's subscriber connection (found in
`CLIENT LIST` by the name the adapter gives it), the adapter reconnects,
resubscribes and broadcasts reach the client again;
`remote_connections.where(user:).disconnect` sent through server b closes the
user's socket on server a; both servers stop on `TERM`.

The scenario itself sends a few commands to look underneath (`DBSIZE`,
`PTTL`, `TTL`, `STRLEN`, `PUBSUB`, `CLIENT LIST`, `CLIENT KILL`, plain
`GET`/`SET`/`MGET`/`SCAN`/`EXISTS`/`LRANGE`); the rest are the frameworks'.

## Not exercised

- `UNSUBSCRIBE`: Action Cable sends it (the check that server a leaves the
  stream passes), but pg_redis's `MONITOR` does not show it, so it is missing
  from the recorded commands. Redis 7.2's `MONITOR` shows `UNSUBSCRIBE` and
  `PUNSUBSCRIBE`.
- The cache store's sharded mode (`url:` given several servers, through
  `Redis::Distributed`): client-side sharding over several servers.
- The cache store's counter path for servers older than Redis 7
  (`INCRBY` + `TTL`, then `EXPIRE`): pg_redis reports 7.2, so `EXPIRE NX` is
  used.
- The cache store's `error_handler` on connection failures: no command reaches
  the server.
- Kredis `clear_all` (`KEYS` + `DEL`, or `FLUSHDB`), a test-suite helper, and
  `ZCARD`, which Kredis proxies but no public method calls.
- Active Job on Sidekiq: covered by the sidekiq app.
