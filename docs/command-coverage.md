# Command coverage

Every command pg_redis accepts, grouped by family. Anything absent is not
implemented and replies with an error. The Redis 7.2 commands that are missing
are listed under [Not implemented](#not-implemented).

This page is checked against the parser by a test, so a command cannot be
implemented without appearing here, or listed here without existing.

Behaviour is identical under every storage policy unless a note says otherwise.
The limits that apply only to databases in memory are described once, in
[Limits](IMPLEMENTATION.md#7-limits).


## Connection

| Command | Notes |
|---------|-------|
| `PING` |  |
| `ECHO` |  |
| `SELECT` | Also accepts the names `cache` (db 0) and `durable` (db 8) |
| `AUTH` | `AUTH <password>` for the `default` user, whose password is `redis.password`, and `AUTH <user> <password>` for any ACL user; failures go to `ACL LOG` |
| `HELLO` | `HELLO 3` switches the connection to RESP3 replies and pub/sub push frames; `AUTH <user> <password>` and `SETNAME` as in Redis, the last of each winning |
| `RESET` |  |
| `QUIT` |  |
| `CLIENT` | `ID`, `INFO`, `LIST`, `KILL`, `GETNAME`/`SETNAME`, `SETINFO`, `REPLY`, `PAUSE`/`UNPAUSE`, `UNBLOCK`, `NO-EVICT`, `NO-TOUCH`, across every worker; `LIST` and `INFO` show each client's `user=`, `KILL USER` closes a user's clients; `TRACKING` (standard, `BCAST`, `OPTIN`/`OPTOUT`, `NOLOOP`, `REDIRECT`), `CACHING`, `GETREDIR`, `TRACKINGINFO` |
| `COMMAND` | With no subcommand, Redis 7.2's command-table entry for every command on this page. `INFO`, `DOCS`, `LIST`, `GETKEYS` and `GETKEYSANDFLAGS` answer from the same table, for the same commands; `COUNT` reports the number of rows on this page |
| `CONFIG` | `GET`/`SET` over Redis 7.2's parameter table, validated as Redis validates; most parameters describe Redis internals and change nothing here, but `maxmemory`, `maxmemory-policy` and its tuning, `appendfsync` (when a write to a logged database is acknowledged) and the client and pub/sub limits act as in Redis. `RESETSTAT`; `REWRITE` reports no config file |
| `INFO` | Every section; `commandstats`, `errorstats` and `latencystats` are counted across workers, and `keyspace_hits` / `keyspace_misses` count every read lookup as Redis does |
| `TIME` | Seconds and microseconds, from one clock reading |

## Server and administration

| Command | Notes |
|---------|-------|
| `SLOWLOG` | `GET`, `LEN`, `RESET`, honouring `slowlog-log-slower-than` and `slowlog-max-len` |
| `LATENCY` | `HISTOGRAM` from per-command latencies; no spike sampling, so `LATEST` and `HISTORY` are empty |
| `ACL` | Redis 7.2's users, rules, selectors and checks on every command, script call and `EXEC`; `SETUSER`, `GETUSER`, `DELUSER`, `LIST`, `USERS`, `WHOAMI`, `CAT`, `GENPASS`, `LOG`, `DRYRUN`, `HELP`; `SAVE` and `LOAD` write and read the ACL file `redis.aclfile` names, as Redis's `aclfile` |
| `DEBUG` | `OBJECT`, `POPULATE`, `SLEEP`, `SET-ACTIVE-EXPIRE`, `PROTOCOL` with every RESP3 type (big numbers, attributes, pushes); `RELOAD`, `LOADAOF` and the tuning subcommands are accepted |
| `LASTSAVE` | Unix time, in seconds, of the last snapshot of a `memory+snapshot` database, or of the last `SAVE` or `BGSAVE` that found none to take. Before either, the server's start |
| `SAVE` | Snapshots every `memory+snapshot` database before replying. With none, there is nothing to save, since `logged` databases are already in PostgreSQL and `memory` ones keep no disk image |
| `BGSAVE` | Makes every `memory+snapshot` database's snapshot due at the workers' next round, and replies at once |
| `BGREWRITEAOF` | Accepted |
| `ROLE` | Always `master` |
| `REPLICAOF` | Only `NO ONE`; replicate with PostgreSQL instead |
| `SLAVEOF` | As `REPLICAOF` |
| `WAIT` | No replicas, so 0 at once |
| `WAITAOF` | Refused, as Redis does with `appendonly no` |
| `READONLY` | Cluster support is disabled |
| `READWRITE` | As `READONLY` |
| `CLUSTER` | As `READONLY`; every subcommand answers as a stand-alone Redis does |
| `ASKING` | As `READONLY` |
| `FAILOVER` | No replicas to fail over to |
| `SHUTDOWN` | Refused; stop PostgreSQL instead |
| `LOLWUT` |  |
| `MONITOR` | Every worker's commands, admin and scripting commands excluded and passwords redacted as Redis does |

## Strings

| Command | Notes |
|---------|-------|
| `GET` |  |
| `SET` | NX, XX, GET, EX, PX, EXAT, PXAT and KEEPTTL |
| `SETEX` |  |
| `PSETEX` |  |
| `SETNX` |  |
| `MSETNX` |  |
| `MGET` |  |
| `MSET` |  |
| `APPEND` |  |
| `STRLEN` |  |
| `GETSET` |  |
| `GETDEL` |  |
| `INCR` |  |
| `DECR` |  |
| `INCRBY` |  |
| `DECRBY` |  |
| `INCRBYFLOAT` |  |
| `GETEX` | EX, PX, EXAT, PXAT and PERSIST |
| `SETRANGE` | Pads the gap with NUL bytes, as in Redis |
| `GETRANGE` |  |
| `SUBSTR` | Older name of `GETRANGE`; a separate command, as in Redis's own table |
| `SETBIT` |  |
| `GETBIT` |  |
| `BITCOUNT` | BYTE and BIT ranges; bits are numbered from the most significant |
| `LCS` | `LEN`, `IDX`, `MINMATCHLEN` and `WITHMATCHLEN`, ranges reported in Redis's order |
| `BITOP` | `AND`, `OR`, `XOR`, `NOT`; shorter inputs read as zero-padded |
| `BITPOS` | `BYTE` and `BIT` ranges |
| `BITFIELD` | `GET`, `SET`, `INCRBY`, <code>OVERFLOW WRAP&#124;SAT&#124;FAIL</code>, `#N` offsets; keeps the key's TTL |
| `BITFIELD_RO` | `GET` only |

## Keys

| Command | Notes |
|---------|-------|
| `DEL` |  |
| `UNLINK` |  |
| `EXISTS` |  |
| `TOUCH` | Counts as `EXISTS` does and updates each key's access field, also for a client in `CLIENT NO-TOUCH` mode |
| `TYPE` |  |
| `KEYS` | Full scan, as in Redis, over keys of every type. Glob matching is done in-process, outside SQL |
| `SCAN` | Incremental, with Redis's guarantee: a full iteration returns every key present from its start to its end at least once. `COUNT` (default 10) is the work per call; `MATCH` and `TYPE` filter each page afterwards, so a page can be empty before the end. Cursor values differ from Redis's. See [Cursors](IMPLEMENTATION.md#scan-cursors) |
| `RANDOMKEY` | Uniform over every live key, whatever table holds it |
| `DUMP` | Redis's serialisation format, version 11, streams included; restores into a real 7.2 |
| `RESTORE` | REPLACE, ABSTTL, IDLETIME and FREQ honoured; Redis stream payloads of every format since 5.0; refuses payloads newer than version 11 and pre-7 compact encodings |
| `RENAME` |  |
| `RENAMENX` |  |
| `COPY` | `DB` may name a database on the other storage half |
| `OBJECT` | `ENCODING` reports the encoding Redis would use. `IDLETIME` and `FREQ` read Redis's 24-bit access field, with its errors under the wrong policy; on a `logged` database from a lossy table in shared memory. `REFCOUNT` is 2147483647 for a shared small integer, else 1 |
| `MEMORY` | `USAGE` is an estimate: the length of the key's `DUMP` payload plus the key's length plus 48, worked out in place on a memory database, the same number `redis.memory_top_keys` gives ([Where the memory goes](operations.md#where-the-memory-goes)); `SAMPLES` accepted and ignored. `DOCTOR`, `PURGE` and `MALLOC-STATS` answer as a server with nothing to report; `STATS` answers every field as 0 |
| `DBSIZE` | Counts keys of every type |
| `FLUSHDB` | Runs immediately either way; `ASYNC` counts its keys in `lazyfreed_objects`, as Redis does |
| `FLUSHALL` | The same, over all sixteen databases, the durable half included |
| `MOVE` | Across the storage halves too; the TTL moves with the key |
| `MODULE` | As a Redis with no modules loaded: `LIST` is empty, `LOAD` and `LOADEX` fail as a failed load does |
| `MIGRATE` | To another Redis or pg_redis, with `COPY`, `REPLACE`, `AUTH`, `AUTH2` and `KEYS`; each key is dumped and restored there, then deleted here |
| `SORT` | `BY` (with `->field`), `LIMIT`, `GET`, `ASC`/`DESC`, `ALPHA`, `STORE` |
| `SORT_RO` | `SORT` without `STORE` |
| `SWAPDB` | Any two databases, across the storage halves too; a key the target half cannot hold puts both back and fails. Two databases in tables swap their tables, moving no row |

## Expiry

| Command | Notes |
|---------|-------|
| `EXPIRE` | Applies to a key of any type; `NX`, `XX`, `GT` and `LT` on all four. A hash's fields have TTLs of their own: [`HEXPIRE`](#hashes) and its kin |
| `PEXPIRE` |  |
| `EXPIREAT` |  |
| `PEXPIREAT` |  |
| `TTL` |  |
| `PTTL` |  |
| `PERSIST` |  |
| `EXPIRETIME` |  |
| `PEXPIRETIME` |  |

## Hashes

| Command | Notes |
|---------|-------|
| `HGET` |  |
| `HSET` |  |
| `HSETNX` |  |
| `HDEL` |  |
| `HGETALL` |  |
| `HMGET` |  |
| `HMSET` |  |
| `HKEYS` |  |
| `HVALS` |  |
| `HLEN` |  |
| `HEXISTS` |  |
| `HSTRLEN` |  |
| `HINCRBY` |  |
| `HINCRBYFLOAT` |  |
| `HRANDFIELD` | A negative count repeats; WITHVALUES interleaves |
| `HSCAN` | Incremental, as `SCAN` is; `COUNT` and `MATCH` honoured |
| `HEXPIRE` | Valkey 9. A TTL per field: `NX`, `XX`, `GT`, `LT`, `XX` with `GT` or `LT`, `FIELDS numfields`; replies `-2`, `0`, `1`, or `2` when the time has already passed and the field is deleted |
| `HPEXPIRE` |  |
| `HEXPIREAT` |  |
| `HPEXPIREAT` |  |
| `HTTL` | Valkey 9. `-2` for no such field, `-1` for no TTL; seconds rounded to the nearest |
| `HPTTL` |  |
| `HEXPIRETIME` |  |
| `HPEXPIRETIME` |  |
| `HPERSIST` | Valkey 9. `1` removed, `-1` no TTL, `-2` no such field |

The field-TTL commands are newer than Redis 7.2, and behave as Valkey 9.2.1's
do. A field past its TTL is hidden from every read but still counted by
`HLEN` until the once-a-second expiry cycle removes it, raising `hexpired`
(and `del` for an emptied hash) and counting in INFO's `expired_fields`; a
write naming it takes it as a new field. `HSET`, `HSETNX` and `HMSET` clear a
field's TTL, `HINCRBY` and `HINCRBYFLOAT` keep it. A TTL changes neither a
hash's encoding nor its order. `DUMP` (Valkey's `RDB_TYPE_HASH_2`),
`RESTORE`, `COPY`, `RENAME`, `MOVE`, `SWAPDB`, snapshots and policy changes
carry the TTLs. See [Hashes](commands.md#hashes).

## Lists

| Command | Notes |
|---------|-------|
| `LPUSH` |  |
| `RPUSH` |  |
| `LPUSHX` |  |
| `RPUSHX` |  |
| `LPOP` |  |
| `RPOP` |  |
| `LLEN` |  |
| `LRANGE` |  |
| `LINDEX` |  |
| `LSET` |  |
| `LINSERT` | Rewrites the list to keep positions contiguous, so it is O(n) |
| `LREM` | Same rewrite as LINSERT |
| `LTRIM` |  |
| `LPOS` | RANK, COUNT and MAXLEN supported, including negative RANK |
| `LMOVE` |  |
| `RPOPLPUSH` | `LMOVE src dst RIGHT LEFT`, under its older name |
| `LMPOP` | `LEFT`/`RIGHT` and `COUNT` |
| `BLPOP` | Blocks across workers; waiters on a key are served oldest first. Inside MULTI it runs once, as in Redis |
| `BRPOP` | As `BLPOP` |
| `BLMOVE` | As `BLPOP`; a destination of the wrong type is WRONGTYPE and the element stays put |
| `BRPOPLPUSH` | `BLMOVE src dst RIGHT LEFT` |
| `BLMPOP` | As `LMPOP`, blocking |

## Sets

| Command | Notes |
|---------|-------|
| `SADD` |  |
| `SREM` |  |
| `SMEMBERS` |  |
| `SCARD` |  |
| `SISMEMBER` |  |
| `SMISMEMBER` |  |
| `SPOP` |  |
| `SRANDMEMBER` |  |
| `SMOVE` |  |
| `SUNION` |  |
| `SINTER` |  |
| `SDIFF` |  |
| `SUNIONSTORE` |  |
| `SINTERSTORE` |  |
| `SDIFFSTORE` |  |
| `SINTERCARD` | `LIMIT 0` means no limit |
| `SSCAN` | Incremental, as `SCAN` is; `COUNT` and `MATCH` honoured |

## Sorted sets

| Command | Notes |
|---------|-------|
| `ZADD` |  |
| `ZREM` |  |
| `ZSCORE` |  |
| `ZMSCORE` |  |
| `ZINCRBY` |  |
| `ZCARD` |  |
| `ZCOUNT` |  |
| `ZLEXCOUNT` |  |
| `ZRANK` |  |
| `ZREVRANK` |  |
| `ZRANGE` |  |
| `ZREVRANGE` |  |
| `ZRANGEBYSCORE` |  |
| `ZREVRANGEBYSCORE` |  |
| `ZRANGEBYLEX` |  |
| `ZREVRANGEBYLEX` |  |
| `ZPOPMIN` |  |
| `ZPOPMAX` |  |
| `ZRANDMEMBER` |  |
| `ZREMRANGEBYRANK` |  |
| `ZREMRANGEBYSCORE` |  |
| `ZREMRANGEBYLEX` |  |
| `ZUNION` |  |
| `ZINTER` |  |
| `ZINTERCARD` | `LIMIT 0` means no limit, as `SINTERCARD` |
| `ZDIFF` |  |
| `ZUNIONSTORE` |  |
| `ZINTERSTORE` |  |
| `ZDIFFSTORE` |  |
| `ZSCAN` | Incremental, as `SCAN` is; `COUNT` and `MATCH` honoured |
| `ZRANGESTORE` | Every `ZRANGE` form: by rank, `BYSCORE`, `BYLEX`, `REV`, `LIMIT` |
| `ZMPOP` | `MIN`/`MAX` and `COUNT` |
| `BZPOPMIN` | As `BLPOP`, for sorted sets |
| `BZPOPMAX` | As `BZPOPMIN` |
| `BZMPOP` | As `ZMPOP`, blocking |

## HyperLogLog

Values are Redis's own `HYLL` strings, sparse and dense encodings included, so
`GET`, `DUMP` and a real Redis all agree on them.

| Command | Notes |
|---------|-------|
| `PFADD` |  |
| `PFCOUNT` | One key returns and stores the cached cardinality; several count their union |
| `PFMERGE` | The destination is one of the inputs, as in Redis |
| `PFDEBUG` | `GETREG`, `DECODE`, `ENCODING`, `TODENSE` |
| `PFSELFTEST` |  |

## GEO

A GEO set is a sorted set whose scores are Redis's 52-bit geohashes, so it
works on both halves and `ZRANGE` and friends see it as Redis would. Scores,
hashes, distances and the order results come back in match Redis 7.2.

| Command | Notes |
|---------|-------|
| `GEOADD` | `NX`, `XX`, `CH` |
| `GEODIST` | `M`, `KM`, `FT`, `MI` |
| `GEOHASH` |  |
| `GEOPOS` |  |
| `GEOSEARCH` | `FROMMEMBER`/`FROMLONLAT`, `BYRADIUS`/`BYBOX`, `ASC`/`DESC`, `COUNT [ANY]`, `WITHCOORD`/`WITHDIST`/`WITHHASH` |
| `GEOSEARCHSTORE` | `STOREDIST` |
| `GEORADIUS` | Deprecated in Redis, kept for clients that still send it; `STORE`/`STOREDIST` |
| `GEORADIUS_RO` |  |
| `GEORADIUSBYMEMBER` |  |
| `GEORADIUSBYMEMBER_RO` |  |

## Streams

A stream is held whole as one value per key and loaded, changed and stored
back by each command, so a command costs time proportional to the stream's
size. Behaviour follows Redis 7.2 for IDs, ranges, consumer groups, pending lists,
claiming and lag. Streams keep Redis's node layout, so approximate trimming and
`XINFO STREAM`'s `radix-tree-keys` match too. `DUMP` writes a stream in Redis
7.2's own stream format, so the payload restores into a real Redis 7.2.
`RESTORE` reads that format and the older ones of Redis 5.0 and 7.0.

| Command | Notes |
|---------|-------|
| `XADD` | `NOMKSTREAM`, `MAXLEN`/`MINID` with `=`/`~` and `LIMIT`, `ms-*` IDs |
| `XLEN` |  |
| `XRANGE` | Exclusive `(` bounds and `COUNT` |
| `XREVRANGE` |  |
| `XDEL` |  |
| `XTRIM` |  |
| `XREAD` | `BLOCK` across workers, `$` resolved when the read first runs |
| `XREADGROUP` | `NOACK`, history reads, `BLOCK` |
| `XGROUP` | `CREATE` (`MKSTREAM`, `ENTRIESREAD`), `SETID`, `DESTROY`, `CREATECONSUMER`, `DELCONSUMER` |
| `XACK` |  |
| `XPENDING` | Summary and extended forms, `IDLE` |
| `XCLAIM` | `IDLE`, `TIME`, `RETRYCOUNT`, `FORCE`, `JUSTID`, `LASTID` |
| `XAUTOCLAIM` | Reports entries deleted while pending |
| `XINFO` | `STREAM [FULL [COUNT]]`, `GROUPS`, `CONSUMERS` |
| `XSETID` | `ENTRIESADDED`, `MAXDELETEDID` |

## Pub/Sub

| Command | Notes |
|---------|-------|
| `SUBSCRIBE` |  |
| `UNSUBSCRIBE` |  |
| `PSUBSCRIBE` |  |
| `PUNSUBSCRIBE` |  |
| `PUBLISH` | Optionally also inserts into a table; see Pub/Sub routing |
| `PUBSUB` | CHANNELS, NUMSUB, NUMPAT, SHARDCHANNELS, SHARDNUMSUB |
| `SPUBLISH` | Sharded pub/sub, with its own namespace, as on a stand-alone Redis |
| `SSUBSCRIBE` |  |
| `SUNSUBSCRIBE` |  |

## Transactions

| Command | Notes |
|---------|-------|
| `MULTI` |  |
| `EXEC` | Holds every database the queue touches exclusive, so no other client's command on them runs between the queued ones, on any worker. On a table-backed database each queued command runs in its own subtransaction |
| `DISCARD` |  |
| `WATCH` | Requires `shared_preload_libraries`; see Transactions in Commands |
| `UNWATCH` |  |

## Scripting and functions

Lua 5.1, run whole on the dispatcher, holding its database exclusive, so no
other client's command on that database runs on any worker until the script
ends. `redis.call` reaches both storage halves and
any database a script `SELECT`s. The libraries are Redis's own: `cjson`,
`cmsgpack`, `struct` and `bit` come from its C sources. Globals are read-only,
as in Redis. The script cache and the function libraries are shared by every
worker through `redis.scripts` and `redis.functions`.

| Command | Notes |
|---------|-------|
| `EVAL` | Shebang flags (`#!lua flags=no-writes,...`) honoured; atomic across workers, as below |
| `EVALSHA` |  |
| `EVAL_RO` |  |
| `EVALSHA_RO` |  |
| `SCRIPT` | LOAD, EXISTS, FLUSH, KILL, HELP; DEBUG answers NO only |
| `FUNCTION` | LOAD, DELETE, FLUSH, LIST, DUMP, RESTORE, STATS, KILL, HELP |
| `FCALL` |  |
| `FCALL_RO` |  |

A script past `busy-reply-threshold` (default 5 s) makes every other client
get BUSY, on every worker, until it ends or `SCRIPT KILL` / `FUNCTION KILL`
stops it. A script whose source names `SELECT`, `MOVE`, `COPY`, `SWAPDB` or
`FLUSHALL` holds every database while it runs; see
[Atomicity across workers](IMPLEMENTATION.md#atomicity-across-workers).

## Not implemented

Redis 7.2 has 242 top-level commands, and pg_redis accepts 237 of them, one
per row above. The five it does not accept are `PSYNC`, `REPLCONF`,
`RESTORE-ASKING`, `SYNC` and `SENTINEL`, and they are deliberate non-goals:
`PSYNC`, `SYNC` and `REPLCONF` are Redis replication's protocol, and
PostgreSQL's streaming replication is what replicates a logged database;
`RESTORE-ASKING` moves keys between the nodes of a cluster, and there is no
cluster to migrate ([non-goals](PARITY.md#deliberate-non-goals)). Sentinel is
out of scope.

Commands added after 7.2 are outside that count, and are compared against
Valkey 9.2.1, the BSD-licensed fork of Redis, never against a Redis newer
than 7.2 ([The Valkey run](PARITY.md#the-valkey-run)). The nine per-field hash
TTL commands are implemented, as Valkey 9.2.1 has them, and are the nine rows
past the 237 (see [Hashes](#hashes)). The hash commands Valkey 9 built on
them, `HGETDEL`, `HGETEX` and `HSETEX`, are not implemented.

A test asserts that the parser rejects every command named here except
`RESTORE-ASKING`, which it skips, so this paragraph cannot go stale unnoticed. It did once, naming as absent two commands that had
since been implemented.

