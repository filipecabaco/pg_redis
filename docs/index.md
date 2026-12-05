---
template: home.html
title: pg_redis — Redis, spoken by Postgres
hide:
  - navigation
  - toc
---

<!-- Rendered by overrides/home.html. This body is not shown on the page but
     still feeds the site search, so keep it accurate. -->

# pg_redis

A PostgreSQL extension that lets you connect to Postgres using the **Redis protocol (RESP2 and RESP3)**. Existing Redis clients work unchanged. Data lives in shared memory or in PostgreSQL tables, chosen per database to match your performance and durability needs.

Built with [pgrx](https://github.com/pgcentralfoundation/pgrx) in Rust.

## Quick start

```bash
redis-cli -p 6379

127.0.0.1:6379> SET greeting "hello from postgres"
OK

127.0.0.1:6379> GET greeting
"hello from postgres"

127.0.0.1:6379> SET session:token abc123 EX 3600
OK
```

Switch to a durable, SQL-visible database with `SELECT durable`:

```bash
127.0.0.1:6379> SELECT durable
OK
127.0.0.1:6379> SET greeting "durable hello"
OK
```

```sql
SELECT key, value, expires_at FROM redis.strings WHERE db = 8;
```

## How it works

`pg_redis` starts a pool of TCP background workers inside PostgreSQL that listen for Redis clients on port 6379. Incoming RESP2 commands are parsed and translated to SPI queries against regular PostgreSQL tables inside the `redis` schema, or handled entirely in shared memory with no transaction overhead.

Data is stored across 16 databases (0–15), mirroring Redis's native database model. Each has
its own storage policy, which can be changed at runtime while clients keep using it:

| Policy | Where the data is | Survives a crash | Default for |
|--------|-------------------|------------------|-------------|
| `memory` | Shared memory, bounded by `redis.maxmemory` | No | 0–7 (`SELECT cache`) |
| `memory+snapshot` | Shared memory, snapshotted to a logged table | Up to the last snapshot | |
| `logged` | WAL-logged PostgreSQL tables | Yes (all of it under the default `appendfsync always`) | 8–15 (`SELECT durable`) |

```sql
SELECT * FROM redis.policies();
SELECT redis.set_policy(3, 'logged');
```

See [Storage policies](STORAGE.md) for migration and snapshots.

## Redis commands from SQL and HTTP

`redis.exec` runs a Redis command from SQL and `redis.pipeline` runs several, on the same data
the Redis port serves. On a `logged` database the write commits or rolls back with the caller's
transaction. Through PostgREST or a Supabase Data API they give the store an HTTP interface. The
functions are revoked from `PUBLIC`; grant a narrow function of your own instead.

```sql
SELECT redis.exec(ARRAY['SET', 'greeting', 'hello']);       -- "OK"
SELECT redis.exec(ARRAY['INCR', 'visits'], 8);              -- 1, on database 8
SELECT redis.pipeline('[["SET","a","1"],["INCR","a"]]');    -- [{"result": "OK"}, {"result": 2}]
```

See [Redis from SQL and HTTP](sql-api.md).

## Memory

Memory databases share `redis.maxmemory` (256 MB by default), with Redis's eight eviction
policies. Values are stored compactly, the way Redis encodes them: small collections packed into
one buffer, short strings and integers inside the key's entry, and keys and hash values of up to
256 bytes in a byte buffer per page of keys. Counted in allocator bytes it still takes more than
Redis: a set of 200 UUIDs takes about 15 KB against 11 KB in Redis 7.2, and a sorted set keeps
each member twice ([measurements](IMPLEMENTATION.md#longer-strings-in-their-pages-bytes)).

`INFO memory` reports `allocator_allocated` next to `used_memory`, and SQL shows which keys take
the memory:

```sql
SELECT * FROM redis.memory_top_keys(0, 10);        -- the largest keys of database 0
SELECT * FROM redis.memory_by_prefix(0, ':', 2);   -- keys and bytes per namespace
SELECT redis.info('memory');                       -- INFO as jsonb
```

See [Where the memory goes](operations.md#where-the-memory-goes).

## Next steps

- [Installation](installation.md): Docker, an existing server, or from source
- [Configuration](configuration.md): GUC reference and worker tuning
- [Examples](examples.md): caches, sessions joined with SQL, queues, streams, pub/sub into tables
- [Frameworks](frameworks.md): eight frameworks run unchanged against pg_redis in CI
- [Operating in production](operations.md): crashes, backups, memory, querying from SQL, security
- [Storage policies](STORAGE.md): per-database storage, online migration, snapshots
- [Redis from SQL and HTTP](sql-api.md): `redis.exec`, `redis.pipeline` and a REST API
- [Commands](commands.md): supported Redis commands with behaviour notes
- [Command coverage](command-coverage.md): full compatibility matrix
- [Implementation](IMPLEMENTATION.md): architecture, the shared-memory backend, limits, testing, open work
- [Parity roadmap](PARITY.md): how parity with Redis was closed, and why each decision was made
