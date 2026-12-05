# Redis commands from SQL and HTTP

`redis.exec` and `redis.pipeline` run Redis commands from SQL. Anything that can call a
PostgreSQL function can use them: `psql`, a trigger, a migration, a job, and an HTTP API
that exposes functions, such as [PostgREST](https://postgrest.org) or a Supabase Data API.
That last one gives a Redis store an HTTP interface, so it can be used from places a Redis
connection cannot be opened from: edge functions, serverless functions, the browser.

```sql
SELECT redis.exec(ARRAY['SET', 'greeting', 'hello']);       -- "OK"
SELECT redis.exec(ARRAY['GET', 'greeting']);                -- "hello"
SELECT redis.exec(ARRAY['INCR', 'visits'], 8);              -- 1, on database 8
SELECT redis.pipeline('[["SET","a","1"],["INCR","a"],["LPUSH","a","x"]]');
-- [{"result": "OK"}, {"result": 2}, {"error": "WRONGTYPE Operation against a key ..."}]
```

The commands run in the calling backend, on the same data, locks and engine the Redis port
serves: a key set from SQL is read by a Redis client at once, and the other way round.

## Functions

| Function | Returns |
|---|---|
| `redis.exec(command text[], db int DEFAULT 0)` | The reply, as `jsonb` |
| `redis.exec(command bytea[], db int DEFAULT 0)` | The same, for binary arguments |
| `redis.pipeline(commands jsonb, db int DEFAULT 0)` | One `{"result": ...}` or `{"error": "..."}` per command, in order |

`db` is the Redis database, 0 to 15. A pipeline's commands are an array of arrays, each
argument a JSON string or number: `[["SET","k",1],["GET","k"]]`.

`INFO` needs a connection, so it can't be sent through `redis.exec`. Use `redis.info(section)`,
which returns it as `jsonb`. It is described with `redis.memory_top_keys` and
`redis.memory_by_prefix` under
[Where the memory goes](operations.md#where-the-memory-goes).

### Replies

| Redis reply | JSON |
|---|---|
| Simple string, bulk string | string (`"OK"`, `"hello"`) |
| Bytes that are not UTF-8 | `{"base64": "..."}`, as `redis.keys` gives them |
| Integer | number |
| Nil | `null` |
| Array, set | array |
| Map (`HGETALL` and others under RESP3) | object when every key is text, else an array of `[key, value]` |
| Double | number; `NaN` and the infinities as strings |
| Error | `redis.exec` raises it as an ERROR; `redis.pipeline` answers `{"error": ...}` |

## Transactions

A command from SQL is part of the caller's transaction where the storage can be:

- **Logged databases** (8–15 by default) write rows, in the caller's transaction. They commit
  with it and roll back with it. Other clients see the write once it commits, and that is
  when it breaks their `WATCH`es and invalidates client-side caches (`CLIENT TRACKING`).
  A rolled-back write breaks nothing.
- **Memory databases** (0–7 by default) have no rollback, in pg_redis or in Redis. A write
  is seen by everyone at once and stays even if the caller's transaction aborts.

So `redis.exec` on a logged database is a way to change a Redis key atomically with a table:

```sql
BEGIN;
UPDATE plans SET tier = 'pro' WHERE org_id = 42;
SELECT redis.exec(ARRAY['HSET', 'org:42', 'tier', 'pro'], 8);
COMMIT;  -- both, or neither
```

A `redis.exec` that raises (a Redis error such as `WRONGTYPE`) aborts the transaction, as
any SQL error does; use `redis.pipeline` to get errors as values instead. A pipeline is not
a transaction: each command stands alone, and another client's command can run between two
of them.

## What needs a connection

These are refused, because they belong to a connection that a SQL call does not have:
`SELECT` (pass `db`), `AUTH`, `HELLO`, `MULTI`/`EXEC`/`DISCARD`, `WATCH`/`UNWATCH`, the
blocking commands (`BLPOP` and the rest), `SUBSCRIBE` and the other pub/sub commands,
`PUBLISH`, `EVAL`/`FCALL`, `CLIENT`, `CONFIG` and the other admin commands, `MONITOR`,
`QUIT`, `RESET`.

## Privileges

Who may call these is decided by PostgreSQL's `GRANT`, not by Redis's ACL users. The
functions are revoked from `PUBLIC` when the extension is created, so only superusers can
call them until you grant them.

Grant a narrow function rather than the raw command, so a caller can only do what you
mean them to. Through a Data API that passes the caller's identity (Supabase puts it in
`request.jwt.claims`), the key can be scoped to the caller:

```sql
CREATE FUNCTION api.rate_limit(bucket text, max_hits int, window_s int)
RETURNS jsonb LANGUAGE plpgsql SECURITY DEFINER SET search_path = ''
AS $$
DECLARE
  who text := current_setting('request.jwt.claims', true)::jsonb ->> 'sub';
  r jsonb;
BEGIN
  r := redis.pipeline(jsonb_build_array(
         jsonb_build_array('SET', 'rl:' || who || ':' || bucket, '0', 'EX', window_s, 'NX'),
         jsonb_build_array('INCR', 'rl:' || who || ':' || bucket)), 0);
  RETURN jsonb_build_object('count', (r -> 1 ->> 'result')::int,
                            'allowed', (r -> 1 ->> 'result')::int <= max_hits);
END $$;
GRANT EXECUTE ON FUNCTION api.rate_limit(text, int, int) TO authenticated;
```

```sh
curl -X POST https://<project>/rest/v1/rpc/rate_limit \
  -H "Authorization: Bearer $USER_JWT" -H "apikey: $ANON_KEY" \
  -d '{"bucket": "search", "max_hits": 100, "window_s": 60}'
```

To give a trusted server the whole command set over HTTP, wrap `redis.exec` and grant the
wrapper to that server's role only:

```sql
CREATE FUNCTION api.redis(cmd text[], db int DEFAULT 0)
RETURNS jsonb LANGUAGE sql SECURITY DEFINER SET search_path = ''
AS $$ SELECT redis.exec(cmd, db) $$;
REVOKE EXECUTE ON FUNCTION api.redis(text[], int) FROM PUBLIC;
GRANT EXECUTE ON FUNCTION api.redis(text[], int) TO service_role;
```

## Things to know

- **The database.** Logged databases are tables in the database `redis.database` names; a
  call that reaches one from another database is refused. Memory databases can be reached
  from any database on the server.
- **Read-only transactions and replicas.** In a read-only transaction (`BEGIN READ ONLY`,
  `default_transaction_read_only`, every transaction on a hot standby) reads run and writes
  answer `READONLY You can't write against a read only replica.`, on both halves, as Redis
  answers on a replica. A standby's logged databases are the primary's, replicated; its
  memory databases are its own and start empty. The functions are `VOLATILE`, so a Data API
  sends them to the primary; do not route them to a replica unless only logged reads go
  there.
- **Long transactions.** A logged write holds its row until the transaction ends. A Redis
  client writing the same key waits for it, and while it waits so does every other client of
  that worker. Keep transactions that write logged Redis keys short, as you would any
  transaction holding hot rows.
- **Scripts and `EXEC`.** A script or a `MULTI`/`EXEC` holds its databases exclusively while it
  runs. A SQL call waits for it, without blocking (it retries), and answers
  `BUSY a script or transaction holds the database; try again` after two seconds.
- **Two-phase commit.** A transaction that wrote a logged database cannot be `PREPARE`d.
- **Triggers.** A trigger on a table pg_redis writes (the `redis.*` tables, or a pub/sub
  routing target) cannot call `redis.exec`: it would run inside the Redis command that fired
  it.
- **Observability.** Commands from SQL are counted in `INFO commandstats` and update
  keyspace hits and misses like any other. They do not appear in `MONITOR`, `CLIENT LIST` or
  the slow log, which describe connections.
- **Cost.** Each call is a SQL statement: parsing, planning a call, a snapshot. A pipeline
  shares that cost between its commands. Through HTTP, the API's own per-request work (the
  role switch, the claims, the transaction) dominates; see [Performance](#performance).

## Performance

From `mise run bench-sqlapi` (`docker/bench/sqlapi.exs`, the full report in
`docker/bench/results/sqlapi-baseline.md`): PostgreSQL 17 with pg_redis pinned to 2 CPUs and
PostgREST to 1, on an Apple M5 Pro under Docker; 50 clients, 64-byte values, 10-second runs,
median of three. Absolute numbers depend on the machine; the ratios are the point.

**Over SQL, against RESP and a plain table** (calls per second, p50/p99 in ms):

| | RESP | `redis.exec` | plain table |
|---|---|---|---|
| GET, memory | 201,613 (0.21/0.57) | 171,061 (0.11/3.45) | 125,990 (0.38/0.82) |
| SET, memory | 204,778 (0.20/0.59) | 170,437 (0.09/3.40) | 21,127 (1.51/7.58) |
| GET, logged | 86,856 (0.46/2.03) | 78,985 (0.61/1.25) | |
| SET, logged | 21,403 (2.05/5.74) | 19,372 (2.43/5.47) | |
| pipeline of 10, memory | | 32,745 calls: 327,450 commands | |

A memory command from SQL costs about what a `SELECT` of one row by primary key costs, and
a memory write is eight times faster than an upsert into an ordinary table, which waits for
its commit. A logged database costs what a table does, since it is one.

**The tail grows with the number of backends, not the number of calls.** The memory engine
holds a database's lock for each command. Over RESP only the four workers take it, and each
takes it once for a batch of commands; over SQL every backend calling `redis.exec` takes it
for every command. While there are more such backends than CPUs, one is preempted holding
the lock and the rest queue behind it:

| `GET` on a memory database, from SQL | calls/s | p50 ms | p99 ms |
|---|---|---|---|
| 8 clients | 192,382 | 0.04 | 0.09 |
| 50 clients | 171,061 | 0.11 | 3.45 |
| 200 clients | 159,097 | 0.09 | 18.83 |
| RESP, 200 clients | 210,822 | 0.82 | 2.31 |

Keep the number of connections calling the functions near the number of CPUs, which a
connection pool does: PostgREST's (`db-pool`) and Supavisor's already bound it.

**Through PostgREST,** the API is the cost; the Redis command is a small part of it:

| `POST /rpc/...` | calls/s | p50 ms | p99 ms |
|---|---|---|---|
| a function that does nothing | 16,591 | 2.92 | 5.41 |
| `GET`, memory | 14,778 | 3.25 | 8.07 |
| `SET`, memory | 14,818 | 3.25 | 8.07 |
| `GET` on a plain table | 15,470 | 3.12 | 6.39 |
| upsert on a plain table | 6,041 | 5.97 | 28.15 |
| pipeline of 10, memory | 12,435 calls: 124,350 commands | 3.76 | 8.52 |
| `rate_limit` above (2 commands) | 12,937 | 3.67 | 7.94 |
| nothing, 1 client | 4,594 | 0.21 | 0.31 |
| `GET`, memory, 1 client | 3,846 | 0.25 | 0.38 |

With one client, a Redis `GET` adds 40 µs to a request; with fifty, the API's own CPU is
the limit. Two consequences:

- **Batch over HTTP.** A pipeline of ten costs a request and a quarter: eight times the
  commands per second of one command per request.
- **Writes are where it pays.** Through the API a memory `GET` is no faster than reading a
  table row, since both are dwarfed by the request; a memory `SET` serves 2.5 times the
  requests of a table upsert, with a p99 a quarter as long.

**Beside a database's own work.** pgbench's TPC-B ran at 3,350 transactions per second alone
and 2,786 with an unthrottled `redis.exec` memory-`SET` load beside it (118,152 calls/s), or
1,938 beside logged `SET`s. The commands run in backends, which share the CPUs with the
database's other work on equal terms; over RESP the load stays in the four workers. On this
2-CPU rig TPC-B beside unthrottled RESP load measured *higher* than alone (4,483), which says
the TPC-B baseline itself was noisy here. Read these rows as "a saturating cache load takes
CPU from the database", not as a percentage to plan with.
