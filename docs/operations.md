# Operating in production

This page is for the DBA running PostgreSQL with pg_redis loaded. It covers what each storage
policy keeps through restarts and failures, how pg_redis fits into backups, memory sizing, the
cost of `logged` databases, and how to read the data from SQL.

## What survives what

Each of the 16 databases has a storage policy. By default 0–7 are `memory` and 8–15 are
`logged`, and any of them can be changed with `redis.set_policy` ([Storage policies](./STORAGE.md)).
The policy assignments themselves are stored in `redis.db_policy`, a logged table, so they
survive all three events below.

| Policy | Clean restart | Crash | Failover to a physical standby |
|--------|---------------|-------|--------------------------------|
| `memory` | Lost | Lost | Lost |
| `memory+snapshot` | Kept: snapshotted at shutdown, reloaded at start | Reloaded from the last snapshot | Planned switchover: kept. Unplanned: reloaded from the last snapshot the standby had replayed |
| `logged` | Kept | Kept, by WAL replay | Kept, up to what the standby had replayed |

A `memory+snapshot` database is copied to `redis.snapshot` every `redis.snapshot_interval`
seconds (60 by default), and on demand with `SAVE` or `BGSAVE`. `redis.snapshot` is a logged
table, so it is replicated like any other. On a clean shutdown the last worker to stop takes
one more snapshot, after every worker has stopped writing, and PostgreSQL waits for it before
its shutdown checkpoint and streams it to standbys before it stops. A restart or a planned
switchover therefore keeps every write. A crash, or the unplanned loss of the primary, loses
the writes since the last snapshot. The reload happens when the workers start.

The workers are registered to start once recovery has finished, so they do not run on a
standby while it is in recovery. They start when it is promoted.

## Crashes

Each pg_redis worker is a PostgreSQL background worker with access to shared memory. If one
dies on a signal, a segfault for example, the postmaster treats it like any crashed backend:
it terminates every other server process, reinitialises shared memory and runs crash recovery.
That empties every `memory` database and the in-memory copy of every `memory+snapshot` one. A
crash of any other backend does the same.

The workers come back on their own. Each is registered with a five-second restart time, so
once the postmaster has reset shared memory it starts them again; they reload
`memory+snapshot` databases from their snapshots before serving. A worker that exits with an
error is restarted the same way, after five seconds. A worker stopped with
`redis.remove_workers` or `pg_terminate_backend` exits cleanly and is not restarted.

## Backups

`pg_dump` and `pg_dumpall` include pg_redis data. The extension marks every logged table in
the `redis` schema with `pg_extension_config_dump`, so a dump carries the `logged` databases,
the snapshots of `memory+snapshot` databases, the policy table, `FUNCTION` libraries and
pub/sub routes. Restoring it runs `CREATE EXTENSION pg_redis` and then loads those rows. The
script cache (`redis.scripts`) is left out: it is an unlogged cache, which Redis does not
persist either.

Physical backups include the same data, because the tables are ordinary relations in the
data directory: `pg_basebackup`, file-system level backups, point-in-time recovery and
physical replicas.

`memory` databases are in no backup of either kind. A `memory+snapshot` database is backed up
as of its last snapshot; run `SAVE` first to take one.

## Memory

There is no single setting for all the memory pg_redis uses. Two settings bound its own shared
memory, and the logged databases use PostgreSQL's:

| What | Bounded by | Default |
|------|------------|---------|
| Keys in `memory` and `memory+snapshot` databases | `redis.maxmemory`, plus headroom of a quarter of it or 32 MB, whichever is larger | 256 MB + 64 MB |
| Pub/sub subscriptions and undelivered messages, the client tracking table, ACL users and log | `redis.pubsub_memory` | 128 MB |
| Keys in `logged` databases | Nothing of pg_redis's: they are table rows, cached in `shared_buffers` like any table's and on disk past it | |

Both pg_redis regions are reserved in PostgreSQL's main shared memory segment when the server
starts, and both count toward `shared_memory_size`: with the defaults, about 448 MB on top of
`shared_buffers` and PostgreSQL's own structures. A few small fixed tables (the `WATCH`
counters, the `SCAN` cursors of logged databases, their keys' access times) add a little more.
Check the total after changing anything:

```sql
SHOW shared_memory_size;
```

Without huge pages, the operating system backs a page of either region only once it is written,
so resident memory grows with the data, not with the reservation. With `huge_pages` in use, the
whole segment, both pg_redis regions included, is reserved from the huge page pool when the
server starts. Size `vm.nr_hugepages` from `SHOW shared_memory_size_in_huge_pages`.

Past `redis.maxmemory`, a write that could grow memory is refused with `OOM`, or keys are
evicted first if `redis.maxmemory_policy` allows it. Past `redis.pubsub_memory`, the command
that needs more gets `OOM`; a slow subscriber is disconnected by `client-output-buffer-limit
pubsub` long before that. Each worker also has the memory of an ordinary backend, `work_mem`
included, and a thread per connection; `redis.workers` and `redis.max_connections` bound those.

To give pg_redis 1 GB of keys in memory and 256 MB for pub/sub:

```sql
ALTER SYSTEM SET redis.maxmemory = '1GB';
ALTER SYSTEM SET redis.pubsub_memory = '256MB';
-- restart, then: SHOW shared_memory_size;  -- about 1.5 GB on top of shared_buffers
```

`redis.maxmemory` and `redis.pubsub_memory` need a restart to change. `CONFIG SET maxmemory` can
lower the limit at runtime, and raise it again up to `redis.maxmemory`.

### Where the memory goes

`INFO memory` reports two totals for both regions together:

| Field | What it counts |
|-------|----------------|
| `used_memory` | The bytes the data asked for. This is what `maxmemory` is checked against. |
| `allocator_allocated` | The bytes the allocator really holds for them. Each block also takes an 8-byte tag and is rounded up to a multiple of 32 bytes, so a 1-byte block takes 32 and a 25-byte block takes 64. |
| `allocator_frag_ratio`, `allocator_frag_bytes` | `allocator_allocated` divided by `used_memory`, and the difference between them: what small blocks cost on top of the data. |
| `used_memory_rss`, `mem_fragmentation_ratio`, `mem_fragmentation_bytes` | The same figures. The shared regions have no resident size of their own to read, so `allocator_allocated` stands in for it. It is the least they keep resident. |

Redis computes `allocator_frag_*` from jemalloc's active pages, so the numbers are not directly
comparable with a Redis server's. A ratio well above 1 means many small values. Keeping them in
fewer, larger keys, such as fields of one hash instead of one string key each, wastes less.

Three functions show which keys take the memory. The first two read a `memory` or
`memory+snapshot` database a page of keys at a time, as `redis.memory_keys` does, but they don't
copy any values. A database that isn't in memory returns no rows.

```sql
-- The 20 largest keys of database 0: key, kind, bytes, elements, expires_at_us
SELECT * FROM redis.memory_top_keys(0);
SELECT * FROM redis.memory_top_keys(0, 100);

-- Keys and bytes per namespace, largest first: 'user:' at depth 1, 'user:42:' at depth 2
SELECT convert_from(prefix, 'UTF8'), keys, bytes FROM redis.memory_by_prefix(0);
SELECT * FROM redis.memory_by_prefix(0, ':', 2);

-- INFO as jsonb: {"memory": {"used_memory": 1048576, ...}, ...}
SELECT redis.info('memory') -> 'memory' ->> 'allocator_frag_ratio';
SELECT redis.info();  -- the default sections, as INFO with no argument
```

- **`bytes` is the `MEMORY USAGE` value**, an estimate rather than an allocator measurement: the
  length of the key's `DUMP` payload plus the key's length plus 48. Both read the key in place,
  so the function and the command always return the same number.
- **`elements`** is a string's length in bytes, the number of members or fields in a collection
  (counting hash fields past their TTL, which still take memory), or the number of entries in a
  stream.
- **`memory_top_keys`** keeps only the `n` largest keys while it reads, so it is cheap at any
  database size. Keys of equal size are sorted by name.
- **`memory_by_prefix`** groups a key by everything up to and including its `depth`-th
  separator. A key with fewer separators is grouped up to its last one: `user:42` is in `user:`
  at depth 2. A key with no separator is a group of its own. The separator stays in the prefix,
  so a key named `user` is not grouped with `user:`.
- **`redis.info(section)`** runs INFO with the arguments INFO takes, such as a section, `all`,
  `everything`, or several separated by spaces. It returns one object per section. Numbers are
  JSON numbers, a value made of `name=value` pairs (`db0:keys=1,expires=0,avg_ttl=0`, a
  `cmdstat_*` line) is an object, and anything else is a string.

These functions read every key of a database or describe the whole server, so `EXECUTE` on them
is revoked from `PUBLIC`. Grant it to the roles that monitor the server:

```sql
GRANT EXECUTE ON FUNCTION redis.memory_top_keys(int, int),
                          redis.memory_by_prefix(int, text, int),
                          redis.info(text) TO monitoring;
```

## The cost of logged databases

A `logged` database stores its data in WAL-logged tables, and every command runs through SQL:

- Every write is a row insert, update or delete, with the WAL record that goes with it. It is
  replicated and archived like any other table change.
- `FLUSHDB` and `FLUSHALL` truncate the database's tables: they are empty at once, with no dead
  rows left for vacuum. `TRUNCATE` waits for any SQL session reading those tables to finish,
  and fires a table's `TRUNCATE` triggers rather than its row `DELETE` triggers.
- `SWAPDB` of two logged databases swaps their tables, renaming them in one transaction, so it
  moves no row whatever the databases hold. A trigger, a view of your own or a foreign key on
  one of those tables follows the table, and so the data, to its new database number.
- `LINSERT` moves every element after the insertion point, updating each of those rows twice.
  An `LREM` that removes anything renumbers the whole list, updating every row in it twice.
  Long lists that see these commands produce a lot of WAL and dead tuples.
- Each worker runs an expiry sweep about once a second, deleting expired keys from every
  `logged` database in one statement per database.
- Each worker groups the commands its clients send into one transaction, up to
  `redis.batch_size` commands (64 by default). With `redis.appendfsync = always`, the default, a
  client gets its reply after that transaction's WAL is on disk, so an acknowledged write
  survives a crash, and the disk sets the write rate. With `everysec` or `no` the reply does not
  wait for the disk (`synchronous_commit = off`): on the benchmark rig a single client's logged
  `SET`s went from 623 to 7,614 a second, and fifty clients' from 13,268 to 87,977. PostgreSQL
  writes the WAL out within three times `wal_writer_delay` (600 ms by default), so a crash can
  lose the writes acknowledged in that window, as Redis's `appendfsync everysec` can lose a
  second. It never leaves a write half done, and replicas and backups stay consistent.
- Workers' transactions lock the rows they write until they commit, so clients writing the same
  keys through different workers wait for each other. A transaction of `SET`s and `MSET`s alone
  is one statement that writes its keys in order, so two of them can wait for each other but
  never deadlock. Other multi-key writes, `HSET` with several fields or a mix of commands on the
  same keys, can: PostgreSQL breaks the deadlock after `deadlock_timeout` (1 s by default) and
  pg_redis runs the losing command again, so the client sees a slow reply, not an error, but the
  workers queued behind it wait that long too.

Commands on `memory` and `memory+snapshot` databases are served from shared memory and write no
table rows. The snapshot of a `memory+snapshot` database is the exception.

## Querying from SQL

The views and tables below read and write the data directly. To run Redis commands from SQL
instead, on any database whatever its policy, use `redis.exec` and `redis.pipeline`
([Redis from SQL and HTTP](sql-api.md)).

### Views

The views read every database's tables at once, with the database as the `db` column. Keys,
fields, members and values are text, `NULL` where the bytes are not UTF-8, and the `*_bytes`
columns hold them exactly. Only live keys are listed: one past its expiry is gone, as it is for
Redis, even before the sweep deletes its rows. The same goes for a hash field past its own TTL
(`field_expires_at`).

| View | Columns |
|------|---------|
| `redis.strings` | `db`, `key`, `value`, `key_bytes`, `value_bytes`, `expires_at` |
| `redis.hashes` | `db`, `key`, `field`, `value`, `field_bytes`, `value_bytes`, `seq`, `key_bytes`, `expires_at`, `field_expires_at` |
| `redis.lists` | `db`, `key`, `position`, `value`, `value_bytes`, `key_bytes`, `expires_at` |
| `redis.sets` | `db`, `key`, `member`, `member_bytes`, `seq`, `key_bytes`, `expires_at` |
| `redis.zsets` | `db`, `key`, `member`, `score`, `member_bytes`, `key_bytes`, `expires_at` |
| `redis.streams` | `db`, `key`, `key_bytes`, `expires_at` |
| `redis.keys` | `db`, `key`, `type`, `value`, `key_bytes`, `expires_at` |

```sql
-- Strings in database 8
SELECT key, value, expires_at FROM redis.strings WHERE db = 8;

-- A hash's fields, in the order HGETALL returns them, each with the TTL of
-- its own HEXPIRE gave it
SELECT field, value, field_expires_at FROM redis.hashes WHERE db = 8 AND key = 'user:1'
 ORDER BY seq;

-- A list, LRANGE 0 -1
SELECT value FROM redis.lists WHERE db = 8 AND key = 'jobs' ORDER BY position;
```

`redis.keys` has every key once, with its type and its whole value as `jsonb`: a string is a
JSON string, a hash an object, a list an array, a set an array in insertion order, and a sorted
set an array of `[member, score]` pairs by score. Bytes that are not UTF-8 are
`{"base64": "..."}`. A stream's value is `NULL`; `XRANGE` reads it.

```sql
SELECT key, type, value FROM redis.keys WHERE db = 8 AND key LIKE 'user:%';
```

A filter on `db` reads only that database's tables. A filter on `key` decodes every key of the
type to compare it; `key_bytes` uses the index, so for one key in a large database write
`key_bytes = 'user:1'`.

`memory` and `memory+snapshot` databases have no rows in tables. `redis.memory_keys(db)` reads
one from shared memory, in the shape of `redis.keys`, without changing it: an expired key is
skipped and not deleted, and no key's idle time or access frequency is touched. It walks the
whole database, so it is for inspection, not for a hot path. It returns every value, whoever
wrote it, so it and the functions it reads, `redis.memory_entries` and `redis.memory_deadlines`,
are not granted to `PUBLIC`. Grant them to the roles that may read the whole server:

```sql
GRANT EXECUTE ON FUNCTION redis.memory_keys(int), redis.memory_entries(int),
  redis.memory_deadlines(int) TO ops;
```

```sql
SELECT key, type, value, expires_at FROM redis.memory_keys(0);
```

### Tables

The views are not writable. Writes go to the tables they read: every database has its own set,
with the database number as the suffix, holding data only while that database's policy is
`logged`. Their columns are `bytea`, as Redis's keys and values are bytes; a string literal is
taken as its bytes, so `WHERE key = 'user:1'` and `SET value = 'on'` work as written.

| Table | Columns | Holds |
|-------|---------|-------|
| `redis.kv_N` | `key`, `value`, `expires_at` | Strings, with their expiry |
| `redis.hash_N` | `key`, `field`, `value`, `seq` | Hashes, one row per field |
| `redis.list_N` | `key`, `pos`, `value` | Lists, one row per element, ordered by `pos` |
| `redis.set_N` | `key`, `member`, `seq` | Sets, one row per member |
| `redis.zset_N` | `key`, `member`, `score` | Sorted sets, one row per member |
| `redis.stream_N` | `key`, `value` | Streams, one serialised value per stream |
| `redis.expiry_N` | `key`, `expires_at` | The expiry of every hash, list, set, sorted set and stream key that has one |
| `redis.encoding_N` | `key`, `encoding` | The encoding of a hash, set or sorted set whose contents no longer show it |

A string's expiry is the `expires_at` column of `redis.kv_N`, `NULL` when it has none. The
other types keep theirs in `redis.expiry_N`, and a key with no expiry has no row there. A key
past its expiry can still be in the tables until the next sweep removes it.

A hash's fields and a set's members come back in the order Redis would give
them, and `seq` records it: it is set when a field or member is added and kept
when a field's value changes, so `ORDER BY seq` is insertion order. A set of
integers that Redis would keep as an intset comes back sorted by value
instead. `redis.encoding_N` holds a row only for a key whose encoding its
contents no longer show: `3` for a hash or set that grew past Redis's listpack
limits and stays a hash table, `4` for such a sorted set, and `1` for a
listpack set that holds an integer. `OBJECT ENCODING` reads it
([Order and encodings](IMPLEMENTATION.md#order-and-encodings)). Neither needs
setting by hand: a row written from SQL takes the next `seq`, and a key with
no encoding row is in the encoding its contents imply.

```sql
-- A flag every application reads with GET
INSERT INTO redis.kv_8 (key, value) VALUES ('feature:checkout-v2', 'on')
ON CONFLICT (key) DO UPDATE SET value = EXCLUDED.value, expires_at = NULL;
```

A `memory+snapshot` database's snapshot is in `redis.snapshot`, as one serialised `DUMP`
payload per key.

## Security

The Redis port does not go through `pg_hba.conf` or PostgreSQL roles. It binds to
`redis.listen_address`, which defaults to `127.0.0.1`, and requires `AUTH` only when the
`default` user has a password (`redis.password`) or is off. The workers connect as the
superuser created by `initdb`, so a client that logs in as a user with every permission can read
and write every `redis.*` table. The listener speaks plain TCP. pg_redis has no TLS support, so
keep the port on a trusted network.

To give applications less than that, create ACL users with the commands, keys and channels
they need ([Users](./configuration.md#users)) and save them with `ACL SAVE`. Refused commands
and failed logins are listed by `ACL LOG` and counted in `INFO stats`
(`acl_access_denied_*`). Saved users are in the ACL file `redis.aclfile` names, with passwords
stored only as SHA-256 hashes; keep it readable by the PostgreSQL server's user alone, as you
would any file holding credentials. `ACL SETUSER`'s arguments are hidden from `SLOWLOG`, as in
Redis.

`redis.password` set with `ALTER SYSTEM` is stored in plain text in `postgresql.auto.conf`, and
a reload that changes it writes the new value to the server log
(`parameter "redis.password" changed to ...`).

Before widening the listener, read [Exposing the listener](./configuration.md#exposing-the-listener).
