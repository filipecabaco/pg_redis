# Frameworks

The frameworks teams run on Redis, run unchanged against pg_redis, each once
on a memory database (0) and once on a logged one (8). They are end-to-end
tests of the extension as much as examples: every one runs a real scenario,
checks what happened, failures and recovery included, and CI fails when a
check does.

| Framework | Language | What the app does |
|---|---|---|
<!-- frameworks:start -->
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
<!-- coverage:end -->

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
