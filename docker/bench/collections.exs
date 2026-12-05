# What a change to the memory engine's collections costs and saves: two builds of pg_redis,
# and Redis beside them, on the pinned rig of the main suite (docker/bench/compose.yml).
#
#   git archive main | docker build -q -t pg_redis:main -
#   docker compose build postgres                       # this checkout, as pg_redis:latest
#   elixir docker/bench/collections.exs                 # or: mise run bench-collections
#
# Two measurements, each on memory database 0:
#
#   memory   bytes per key, from INFO's used_memory, for collections of the sizes a cache
#            holds (a session hash, a tag set, a leaderboard, a job list) and past the
#            packing limits; with the encoding OBJECT ENCODING gives
#   speed    redis-benchmark on commands over many small collections, and on one large
#            collection of each kind, so the packed path and the hash-table path both show
#
# The shapes and the memory measurement are in docker/bench/shapes.exs, which the CI memory
# gate (docker/bench/memory_check.exs) measures too.
#
# Environment:
#   BENCH_IMAGES   comma-separated images to compare (default pg_redis:main,pg_redis:latest)
#   BENCH_REPS     repetitions per speed measurement, the median kept (default 3)
#   BENCH_N        requests per speed measurement (default 300000)
#   BENCH_SERVER_CPUS, BENCH_LOAD_CPUS  the CPU pins (default 0-1 and 2-4)
#   BENCH_OUT      report path without extension (default docker/bench/results/collections-<ts>)

Code.require_file("shapes.exs", __DIR__)

reps = String.to_integer(System.get_env("BENCH_REPS", "3"))
n = System.get_env("BENCH_N", "300000")

log = fn msg -> IO.puts(:stderr, "[#{Time.utc_now() |> Time.truncate(:second)}] #{msg}") end

median = fn vs ->
  s = Enum.sort(vs)
  Enum.at(s, div(length(s), 2))
end

memory = &Shapes.memory/2

# Commands over 100,000 small collections (seeded first) and over one large one.
speed_tests = [
  {"HSET, 5-field hashes", "HSET h:__rand_int__ name user email u@example.com plan pro seats 5 region eu", nil},
  {"HGET, 5-field hashes", "HGET h:__rand_int__ email", "HSET h:__rand_int__ name user email u@example.com plan pro seats 5 region eu"},
  {"HINCRBY, 5-field hashes", "HINCRBY h:__rand_int__ seats 1", nil},
  {"HGETALL, 5-field hashes", "HGETALL h:__rand_int__", nil},
  {"SADD, 5-member sets", "SADD s:__rand_int__ tag-a tag-b tag-c tag-d tag-e", nil},
  {"SISMEMBER, 5-member sets", "SISMEMBER s:__rand_int__ tag-c", nil},
  {"HSET, one large hash", "HSET big field:__rand_int__ value", nil},
  {"HGET, one large hash", "HGET big field:__rand_int__", nil},
  {"SADD, one large set", "SADD bigset member:__rand_int__", nil},
  {"ZADD, 5-member sorted sets", "ZADD z:__rand_int__ 1 a 2 b 3 c 4 d 5 e", nil},
  {"ZSCORE, 5-member sorted sets", "ZSCORE z:__rand_int__ c", nil},
  {"SET, strings", "SET k:__rand_int__ xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx", nil},
  {"GET, strings", "GET k:__rand_int__", nil},
  {"SET, uuid keys", "SET session:7f1c2a90-55e3-4c1b-9d2e-__rand_int__ v", nil},
  {"GET, uuid keys", "GET session:7f1c2a90-55e3-4c1b-9d2e-__rand_int__", nil},
  {"DEL, uuid keys", "DEL session:7f1c2a90-55e3-4c1b-9d2e-__rand_int__", nil},
  {"HSET, one large hash, 40-byte values", "HSET bigv field:__rand_int__ value-0000000000000000000000000000000000", nil}
]

bench = fn image, host, cmd ->
  out =
    Rig.compose(
      ["exec", "-T", "load", "sh", "-c",
       "redis-benchmark -h #{host} -a bench --dbnum 0 --csv -n #{n} -c 50 -r 100000 #{cmd}"],
      Rig.env(image),
      check: false
    )

  case out |> String.split(["\n", "\r"], trim: true) |> Enum.find(&String.starts_with?(&1, "\"#{String.split(cmd) |> hd()}")) do
    nil ->
      nil

    line ->
      [_, rps, _, _, p50, _, p99 | _] = line |> String.split(",") |> Enum.map(&String.trim(&1, "\""))
      %{rps: String.to_float(rps), p50_ms: String.to_float(p50), p99_ms: String.to_float(p99)}
  end
end

speed = fn image, host ->
  Rig.cli(image, host, ["flushdb"])

  for {label, cmd, seed} <- speed_tests, into: %{} do
    if seed, do: bench.(image, host, seed)
    runs = for _ <- 1..reps, do: bench.(image, host, cmd)
    good = Enum.reject(runs, &is_nil/1)
    log.("    #{label}")

    {label,
     %{
       rps: median.(Enum.map(good, & &1.rps)),
       p50_ms: median.(Enum.map(good, & &1.p50_ms)),
       p99_ms: median.(Enum.map(good, & &1.p99_ms))
     }}
  end
end

images = System.get_env("BENCH_IMAGES", "pg_redis:main,pg_redis:latest") |> String.split(",", trim: true)

targets =
  Enum.map(images, &{&1, "pg_redis", &1}) ++ [{"Redis 7.2", "redis", hd(images)}]

results =
  for {label, server, image} <- targets, into: %{} do
    log.("#{label}")
    Rig.up(image, server)
    m = memory.(image, server)
    s = speed.(image, server)
    Rig.down(image)
    {label, %{memory: m, speed: s}}
  end

meta = %{
  started_at: DateTime.utc_now() |> DateTime.to_iso8601(),
  commit: System.cmd("git", ["rev-parse", "--short", "HEAD"]) |> elem(0) |> String.trim(),
  images: images,
  reps: reps,
  requests: n,
  server_cpus: System.get_env("BENCH_SERVER_CPUS", "0-1"),
  load_cpus: System.get_env("BENCH_LOAD_CPUS", "2-4")
}

out =
  System.get_env("BENCH_OUT") ||
    "docker/bench/results/collections-#{Calendar.strftime(DateTime.utc_now(), "%Y%m%d-%H%M%S")}"

File.mkdir_p!(Path.dirname(out))
File.write!(out <> ".json", JSON.encode!(%{meta: meta, results: results}))

cols = Enum.map(targets, &elem(&1, 0))
head = fn first -> "| #{first} | " <> Enum.join(cols, " | ") <> " |\n|---|" <> String.duplicate("---:|", length(cols)) end

md =
  [
    "# Collections: memory and speed\n",
    "#{meta.started_at}, commit #{meta.commit}. Server on CPUs #{meta.server_cpus}, load on #{meta.load_cpus}. " <>
      "Speed: redis-benchmark, 50 clients, #{n} requests, median of #{reps}.\n",
    "## Bytes per key, as the allocator holds them (encoding)\n",
    "INFO's allocator_allocated: the bytes asked for plus the allocator's rounding and tags. " <>
      "Redis's used_memory is this figure; \"n/a\" is a build that does not report it.\n",
    head.("shape")
  ] ++
    for {shape, _} <- Shapes.all() do
      "| #{shape} | " <>
        Enum.map_join(cols, " | ", fn c ->
          m = results[c].memory[shape]
          "#{m.allocated_per_key || "n/a"} (#{m.encoding})"
        end) <> " |"
    end ++
    ["\n## Bytes per key, used_memory\n", head.("shape")] ++
    for {shape, _} <- Shapes.all() do
      "| #{shape} | " <>
        Enum.map_join(cols, " | ", fn c -> "#{results[c].memory[shape].bytes_per_key}" end) <> " |"
    end ++
    ["\n## Requests per second (p99 ms)\n", head.("command")] ++
    for {label, _, _} <- speed_tests do
      "| #{label} | " <>
        Enum.map_join(cols, " | ", fn c ->
          s = results[c].speed[label]
          "#{round(s.rps)} (#{s.p99_ms})"
        end) <> " |"
    end

File.write!(out <> ".md", Enum.join(md, "\n") <> "\n")
IO.puts(Enum.join(md, "\n"))
log.("report: #{out}.{json,md}")
