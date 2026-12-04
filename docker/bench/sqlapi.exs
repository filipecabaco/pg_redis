# Benchmark the three ways to reach pg_redis: RESP (a Redis client on 6379),
# SQL (`redis.exec` / `redis.pipeline` from a PostgreSQL connection), and
# HTTP (the same functions through PostgREST, as a Supabase Data API serves
# them), next to the baselines that say what each layer costs on its own.
#
#   mise run bench-sqlapi            # or: elixir docker/bench/sqlapi.exs
#
# Rig: docker/bench/sqlapi/compose.yml. The server is pinned as in the main
# suite (docker/bench/compose.yml); PostgREST and the load generators get
# CPUs of their own. Every measurement is repeated and the median kept; every
# run is recorded in docker/bench/results/sqlapi-<timestamp>.{json,md}.
#
# Groups:
#   resp      redis-benchmark GET/SET on a memory and a logged database
#   sql       pgbench running redis.exec / redis.pipeline, `SELECT 1`, and the
#             same GET/SET on a plain table
#   http      PostgREST RPC calls to the same, and to a function that does
#             nothing (what the API alone costs)
#   contend   pgbench's TPC-B alone, then with Redis load beside it over RESP
#             and over SQL: what a busy cache takes from the database
#
# Environment:
#   BENCH_REPS     repetitions per measurement (default 3)
#   BENCH_SECONDS  length of each timed run (default 10)
#   BENCH_CLIENTS  concurrent clients (default 50)
#   BENCH_ONLY     comma-separated groups (default all)
#   BENCH_KEEP     leave the rig running afterwards when set
#   BENCH_OUT      report path without extension
#   BENCH_IMAGE, BENCH_POSTGREST_IMAGE, BENCH_*_CPUS: see the compose file

defmodule Rig do
  @compose ["compose", "-f", "docker/bench/sqlapi/compose.yml", "-p", "pgrsqlapi"]

  def compose(args, opts \\ []) do
    {out, status} = System.cmd("docker", @compose ++ args, stderr_to_stdout: true)

    if status != 0 and Keyword.get(opts, :check, true) do
      raise "docker compose #{Enum.join(args, " ")} failed (#{status}):\n#{out}"
    end

    out
  end

  def exec(service, cmd, opts \\ []), do: compose(["exec", "-T", service | cmd], opts)
  def up, do: compose(["up", "-d", "--wait", "pg_redis", "postgrest", "load", "redis-load", "http"])
  def down, do: compose(["down", "-v"], check: false)

  def psql(sql, db \\ "postgres"),
    do: exec("pg_redis", ["psql", "-U", "postgres", "-d", db, "-qAtX", "-c", sql]) |> String.trim()
end

defmodule B do
  @reps String.to_integer(System.get_env("BENCH_REPS", "3"))
  @secs String.to_integer(System.get_env("BENCH_SECONDS", "10"))
  @clients String.to_integer(System.get_env("BENCH_CLIENTS", "50"))

  def reps, do: @reps
  def secs, do: @secs
  def clients, do: @clients

  def log(msg), do: IO.puts(:stderr, "[#{Time.utc_now() |> Time.truncate(:second)}] #{msg}")

  def median(values) do
    sorted = Enum.sort(values)
    len = length(sorted)

    if rem(len, 2) == 1,
      do: Enum.at(sorted, div(len, 2)),
      else: (Enum.at(sorted, div(len, 2) - 1) + Enum.at(sorted, div(len, 2))) / 2
  end

  def repeat(fun) do
    runs = for _ <- 1..@reps, do: fun.()
    good = Enum.reject(runs, &Map.has_key?(&1, :error))

    if good == [] do
      %{runs: runs, error: hd(runs)[:error]}
    else
      Map.merge(%{runs: runs}, Map.new(~w(rps p50_ms p99_ms)a, &{&1, median(Enum.map(good, fn r -> r[&1] end))}))
    end
  end

  # ── RESP ──────────────────────────────────────────────────────────────────

  def resp(test, db, opts \\ []) do
    n = Keyword.get(opts, :n, 30_000 * @secs)
    c = Keyword.get(opts, :c, @clients)

    out =
      Rig.exec("redis-load", [
        "redis-benchmark", "-h", "pg_redis", "-a", "bench", "--dbnum", "#{db}", "--csv",
        "-t", test, "-n", "#{n}", "-c", "#{c}", "-d", "64", "-r", "100000"
      ], check: false)

    line =
      out
      |> String.split(["\n", "\r"], trim: true)
      |> Enum.find(&(String.starts_with?(&1, "\"") and not String.starts_with?(&1, "\"test\"")))

    case line && line |> String.split(",") |> Enum.map(&String.trim(&1, "\"")) do
      [_name, rps, _avg, _min, p50, _p95, p99 | _] -> %{rps: num(rps), p50_ms: num(p50), p99_ms: num(p99)}
      _ -> %{error: String.slice(out, 0, 300)}
    end
  end

  # ── SQL ───────────────────────────────────────────────────────────────────

  # pgbench, prepared statements, a sample of per-transaction latencies logged
  # for the percentiles pgbench does not print.
  def sql(script, opts \\ []) do
    c = Keyword.get(opts, :c, @clients)
    secs = Keyword.get(opts, :secs, @secs)
    db = Keyword.get(opts, :db, "postgres")

    args =
      case script do
        "tpcb" -> "-b tpcb-like"
        f -> "-f /pgbench/#{f}.sql"
      end

    cmd =
      "rm -f /tmp/pgb*; cd /tmp && PGPASSWORD=postgres pgbench -h pg_redis -U postgres -n -M prepared " <>
        "-c #{c} -j 4 -T #{secs} #{args} -l --sampling-rate=0.05 --log-prefix=pgb #{db} 2>&1; " <>
        "echo '--samples--'; cat /tmp/pgb* 2>/dev/null"

    out = Rig.exec("load", ["sh", "-c", cmd], check: false)
    [summary, samples] = String.split(out, "--samples--", parts: 2)

    with [_, tps] <- Regex.run(~r/tps = ([\d.]+)/, summary),
         lat = samples |> String.split("\n", trim: true) |> Enum.flat_map(&sample/1) |> Enum.sort(),
         true <- lat != [] do
      n = length(lat)
      pct = fn p -> Enum.at(lat, min(n - 1, trunc(n * p))) / 1000 end
      %{rps: num(tps), p50_ms: pct.(0.5), p99_ms: pct.(0.99)}
    else
      _ -> %{error: String.slice(summary, 0, 400)}
    end
  end

  defp sample(line) do
    case String.split(line, " ") do
      [_client, _txn, us | _] -> [String.to_integer(us)]
      _ -> []
    end
  end

  # ── HTTP ──────────────────────────────────────────────────────────────────

  def http(path, body, opts \\ []) do
    c = Keyword.get(opts, :c, @clients)

    out =
      Rig.exec("http", [
        "elixir", "/http.exs", "--host", "postgrest", "--port", "3000", "--path", path,
        "--body", body, "--keys", "100000", "--concurrency", "#{c}", "--seconds", "#{@secs}"
      ], check: false)

    case out |> String.split("\n", trim: true) |> List.last() |> JSON.decode() do
      {:ok, %{"rps" => rps, "p50_ms" => p50, "p99_ms" => p99, "errors" => 0}} ->
        %{rps: rps, p50_ms: p50, p99_ms: p99}

      {:ok, %{"errors" => e}} ->
        %{error: "#{e} requests failed"}

      _ ->
        %{error: String.slice(out, 0, 400)}
    end
  end

  def num(s) do
    case Float.parse(s) do
      {f, _} -> f
      :error -> nil
    end
  end
end

# ── Run ──────────────────────────────────────────────────────────────────────

groups =
  case System.get_env("BENCH_ONLY") do
    nil -> ~w(resp sql http contend)
    s -> String.split(s, ",", trim: true)
  end

B.log("starting the rig")
Rig.down()
Rig.up()

# Every key the reads ask for exists, in both databases and the table.
B.log("seeding 100,000 keys in databases 0 and 8")

for db <- [0, 8] do
  Rig.exec("redis-load", [
    "redis-benchmark", "-h", "pg_redis", "-a", "bench", "--dbnum", "#{db}", "-q",
    "-t", "set", "-n", "300000", "-c", "50", "-d", "64", "-r", "100000"
  ])
end

Rig.psql("CREATE DATABASE tpcb")
Rig.exec("load", ["sh", "-c", "PGPASSWORD=postgres pgbench -h pg_redis -U postgres -i -q -s 20 tpcb"])
Rig.psql("VACUUM ANALYZE")

meta = %{
  started_at: DateTime.utc_now() |> DateTime.to_iso8601(),
  pg_redis_commit: System.cmd("git", ["rev-parse", "--short", "HEAD"]) |> elem(0) |> String.trim(),
  pg_redis_dirty: System.cmd("git", ["status", "--porcelain"]) |> elem(0) |> String.trim() != "",
  postgres: Rig.psql("SHOW server_version"),
  host_cpu:
    case :os.type() do
      {:unix, :darwin} -> System.cmd("sysctl", ["-n", "machdep.cpu.brand_string"]) |> elem(0) |> String.trim()
      _ -> File.read!("/proc/cpuinfo") |> then(&Regex.run(~r/model name\s*:\s*(.+)/, &1)) |> Enum.at(1)
    end,
  server_cpus: System.get_env("BENCH_SERVER_CPUS", "0-3"),
  api_cpus: System.get_env("BENCH_API_CPUS", "4-7"),
  load_cpus: System.get_env("BENCH_LOAD_CPUS", "8-13"),
  reps: B.reps(),
  seconds: B.secs(),
  clients: B.clients(),
  settings: "redis.workers=4, redis.maxmemory=1024MB, shared_buffers=1GB, appendfsync always, PostgREST pool 20"
}

row = fn group, label, fun ->
  B.log("  #{group}: #{label}")
  Map.merge(%{group: group, label: label}, B.repeat(fun))
end

v64 = String.duplicate("x", 64)

pipe10 = fn db ->
  gets = for _ <- 1..5, do: ~s(["GET","key:{n}"])
  sets = for _ <- 1..5, do: ~s(["SET","key:{n}","#{v64}"])
  ~s({"db":#{db},"cmds":[#{Enum.join(gets ++ sets, ",")}]})
end

results =
  Enum.flat_map(groups, fn
    "resp" ->
      for {db, half} <- [{0, "memory"}, {8, "logged"}], op <- ~w(get set) do
        row.("resp", "#{String.upcase(op)} #{half}", fn -> B.resp(op, db) end)
      end

    "sql" ->
      [
        row.("sql", "SELECT 1 (baseline)", fn -> B.sql("select1") end),
        row.("sql", "table GET (baseline)", fn -> B.sql("table_get") end),
        row.("sql", "table SET (baseline)", fn -> B.sql("table_set") end)
      ] ++
        for {h, half} <- [{"mem", "memory"}, {"log", "logged"}], op <- ~w(get set pipe10) do
          label = if op == "pipe10", do: "pipeline of 10 #{half}", else: "#{String.upcase(op)} #{half}"
          row.("sql", label, fn -> B.sql("#{h}_#{op}") end)
        end ++
        # The memory engine takes one lock per database for each command:
        # over RESP four workers contend for it, over SQL every backend does.
        for c <- [8, 200] do
          row.("sql", "GET memory, #{c} clients", fn -> B.sql("mem_get", c: c) end)
        end ++
        [row.("sql", "RESP GET memory, 200 clients (reference)", fn -> B.resp("get", 0, c: 200) end)]

    "http" ->
      [
        row.("http", "noop (baseline)", fn -> B.http("/rpc/noop", "{}") end),
        # Latency with nothing queued: one client.
        row.("http", "noop, 1 client", fn -> B.http("/rpc/noop", "{}", c: 1) end),
        row.("http", "GET memory, 1 client", fn ->
          B.http("/rpc/redis", ~s({"db":0,"cmd":["GET","key:{n}"]}), c: 1)
        end),
        row.("http", "table GET (baseline)", fn -> B.http("/rpc/kv_get", ~s({"k":"key:{n}"})) end),
        row.("http", "table SET (baseline)", fn -> B.http("/rpc/kv_set", ~s({"k":"key:{n}","v":"#{v64}"})) end)
      ] ++
        for {db, half} <- [{0, "memory"}, {8, "logged"}] do
          [
            row.("http", "GET #{half}", fn -> B.http("/rpc/redis", ~s({"db":#{db},"cmd":["GET","key:{n}"]})) end),
            row.("http", "SET #{half}", fn ->
              B.http("/rpc/redis", ~s({"db":#{db},"cmd":["SET","key:{n}","#{v64}"]}))
            end),
            row.("http", "pipeline of 10 #{half}", fn -> B.http("/rpc/redis_pipeline", pipe10.(db)) end)
          ]
        end
        |> List.flatten()
        |> Kernel.++([
          row.("http", "rate_limit (2 commands)", fn ->
            B.http("/rpc/rate_limit", ~s({"bucket":"b{n}","max_hits":100,"window_s":60}))
          end)
        ])

    "contend" ->
      tpcb = fn -> B.sql("tpcb", c: 16, db: "tpcb") end

      beside = fn load ->
        fn ->
          task = Task.async(load)
          Process.sleep(500)
          r = tpcb.()
          other = Task.await(task, :infinity)
          Map.put(r, :beside, other)
        end
      end

      long = B.secs() + 2

      # A first run fills the caches and lets a checkpoint pass, untimed.
      B.log("  contend: warming up TPC-B")
      B.sql("tpcb", c: 16, db: "tpcb", secs: 2 * B.secs())

      [
        row.("contend", "TPC-B alone", tpcb),
        row.("contend", "TPC-B beside RESP SET memory",
          beside.(fn -> B.resp("set", 0, n: 40_000 * long) end)),
        row.("contend", "TPC-B beside SQL SET memory",
          beside.(fn -> B.sql("mem_set", secs: long) end)),
        row.("contend", "TPC-B beside SQL SET logged",
          beside.(fn -> B.sql("log_set", secs: long) end))
      ]
  end)

out =
  System.get_env("BENCH_OUT") ||
    "docker/bench/results/sqlapi-#{Calendar.strftime(DateTime.utc_now(), "%Y%m%d-%H%M%S")}"

File.mkdir_p!(Path.dirname(out))
File.write!(out <> ".json", JSON.encode!(%{meta: meta, results: results}))

fmt = fn
  nil -> "—"
  n when is_float(n) and n >= 100 -> :erlang.float_to_binary(n, decimals: 0)
  n when is_number(n) -> :erlang.float_to_binary(n * 1.0, decimals: 2)
end

md =
  [
    "# pg_redis over RESP, SQL and HTTP\n",
    "#{meta.started_at}, commit #{meta.pg_redis_commit}#{if meta.pg_redis_dirty, do: " (dirty)"}, " <>
      "PostgreSQL #{meta.postgres}, #{meta.host_cpu}. Server on CPUs #{meta.server_cpus}, PostgREST on " <>
      "#{meta.api_cpus}, load on #{meta.load_cpus}. #{meta.clients} clients, #{meta.seconds}s runs, " <>
      "median of #{meta.reps}. #{meta.settings}.\n",
    "| group | measurement | calls/s | p50 ms | p99 ms | beside it |",
    "|---|---|---:|---:|---:|---|"
  ] ++
    for r <- results do
      beside =
        case r[:runs] |> List.first() |> Map.get(:beside) do
          %{rps: rps} -> "#{fmt.(rps)} calls/s"
          _ -> ""
        end

      if r[:error],
        do: "| #{r.group} | #{r.label} | error: #{String.slice(to_string(r.error), 0, 80)} | | | |",
        else: "| #{r.group} | #{r.label} | #{fmt.(r.rps)} | #{fmt.(r.p50_ms)} | #{fmt.(r.p99_ms)} | #{beside} |"
    end

File.write!(out <> ".md", Enum.join(md, "\n") <> "\n")
IO.puts(Enum.join(md, "\n"))
B.log("report: #{out}.{json,md}")

unless System.get_env("BENCH_KEEP"), do: Rig.down()
