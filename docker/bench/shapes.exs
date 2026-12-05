# The collection shapes the memory benchmarks fill, and how they measure bytes per key.
# Shared by docker/bench/collections.exs (main vs this checkout vs Redis, memory and speed)
# and docker/bench/memory_check.exs (this checkout against a committed baseline, memory only):
#
#   Code.require_file("shapes.exs", __DIR__)
#
# Both run on the rig in docker/bench/compose.yml, on memory database 0.

defmodule Rig do
  # BENCH_PROJECT keeps two scripts' rigs apart on one Docker host.
  defp base, do: ["compose", "-f", "docker/bench/compose.yml", "-p", System.get_env("BENCH_PROJECT", "pgrcoll")]

  def compose(args, env, opts \\ []) do
    {out, status} = System.cmd("docker", base() ++ args, stderr_to_stdout: true, env: env)

    if status != 0 and Keyword.get(opts, :check, true),
      do: raise("docker compose #{Enum.join(args, " ")} failed (#{status}):\n#{out}")

    out
  end

  def env(image) do
    [
      {"BENCH_IMAGE", image},
      {"BENCH_SERVER_CPUS", System.get_env("BENCH_SERVER_CPUS", "0-1")},
      {"BENCH_LOAD_CPUS", System.get_env("BENCH_LOAD_CPUS", "2-4")}
    ]
  end

  def up(image, server) do
    compose(["down", "-v"], env(image), check: false)
    compose(["up", "-d", "--wait", "load", server], env(image))
  end

  def down(image), do: compose(["down", "-v"], env(image), check: false)

  def cli(image, host, args),
    do: compose(["exec", "-T", "load", "redis-cli", "-h", host, "-a", "bench", "--no-auth-warning", "-n", "0" | args], env(image))

  def sh(image, cmd), do: compose(["exec", "-T", "load", "sh", "-c", cmd], env(image))
end

defmodule Shapes do
  # One command per key, as awk prints it for `redis-cli --pipe`.
  def gen("string"), do: ~S[printf "SET k:%d xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx\n", i]
  def gen("hash, 5 fields"),
    do: ~S[printf "HSET k:%d name user%d email user%d@example.com plan pro seats 5 region eu-west-1\n", i, i, i]
  def gen("hash, 50 fields"),
    do: ~S[printf "HSET k:%d", i; for (j = 0; j < 50; j++) printf " field%d value-%d", j, j; printf "\n"]
  def gen("set, 5 integers"), do: ~S[printf "SADD k:%d 1 2 3 4 5\n", i]
  def gen("set, 5 strings"), do: ~S[printf "SADD k:%d tag-a tag-b tag-c tag-d tag-e\n", i]
  def gen("set, 200 strings"),
    do: ~S[printf "SADD k:%d", i; for (j = 0; j < 200; j++) printf " member-%d", j; printf "\n"]
  def gen("sorted set, 5 members"), do: ~S[printf "ZADD k:%d 1 a 2 b 3 c 4 d 5 e\n", i]
  def gen("list, 5 items"), do: ~S[printf "RPUSH k:%d job-a job-b job-c job-d job-e\n", i]
  def gen("counter"), do: ~S[printf "SET k:%d %d\n", i, i * 7]
  def gen("string, 20 bytes"), do: ~S[printf "SET k:%d session-%013d\n", i, i]

  def gen("hash, 200 fields"),
    do: ~S[printf "HSET k:%d", i; for (j = 0; j < 200; j++) printf " f%d v%d", j, j; printf "\n"]

  def gen("sorted set, 200 members"),
    do: ~S[printf "ZADD k:%d", i; for (j = 0; j < 200; j++) printf " %d m%d", j, j; printf "\n"]

  def gen("list, 2000 items"),
    do: ~S[printf "RPUSH k:%d", i; for (j = 0; j < 2000; j++) printf " job-%06d", j; printf "\n"]

  # Keys and members of a UUID's length, as real ones are: past what an entry holds in
  # place (22 bytes), so they show what a long string costs.
  def gen("string, uuid key"),
    do: ~S[printf "SET k:%d:session:7f1c2a90-55e3-4c1b-9d2e-4a5b6c7d8e9f v%d\n", i, i]

  def gen("set, 200 uuid members"),
    do: ~S[printf "SADD k:%d", i; for (j = 0; j < 200; j++) printf " 7f1c2a90-55e3-4c1b-9d2e-%012d", j; printf "\n"]

  # Past every hash-max-listpack-entries a config here sets, so a hash table.
  def gen("hash, 1000 fields, 40-byte values"),
    do: ~S[printf "HSET k:%d", i; for (j = 0; j < 1000; j++) printf " field:%d value-%034d", j, j; printf "\n"]

  def gen("sorted set, 200 uuid members"),
    do: ~S[printf "ZADD k:%d", i; for (j = 0; j < 200; j++) printf " %d 7f1c2a90-55e3-4c1b-9d2e-%012d", j, j; printf "\n"]

  # The key OBJECT ENCODING is asked about.
  def probe("string, uuid key"), do: "k:1:session:7f1c2a90-55e3-4c1b-9d2e-4a5b6c7d8e9f"
  def probe(_), do: "k:1"

  def all,
    do: [
      {"string", 100_000},
      {"hash, 5 fields", 100_000},
      {"hash, 50 fields", 10_000},
      {"set, 5 integers", 100_000},
      {"set, 5 strings", 100_000},
      {"set, 200 strings", 2_000},
      {"sorted set, 5 members", 100_000},
      {"list, 5 items", 100_000},
      {"counter", 100_000},
      {"string, 20 bytes", 100_000},
      {"hash, 200 fields", 2_000},
      {"sorted set, 200 members", 2_000},
      {"list, 2000 items", 200},
      {"string, uuid key", 100_000},
      {"set, 200 uuid members", 2_000},
      {"hash, 1000 fields, 40-byte values", 500},
      {"sorted set, 200 uuid members", 2_000}
    ]

  # INFO memory's used_memory, and allocator_allocated: what the allocator holds for it,
  # its rounding and tags included. Redis's used_memory already counts jemalloc's rounding;
  # pg_redis's counts the bytes asked for, so allocator_allocated is the figure to set beside
  # Redis's. A build without the field reports nil for it.
  def used(image, host) do
    info = Rig.cli(image, host, ["info", "memory"])

    field = fn name ->
      case Regex.run(~r/^#{name}:(\d+)/m, info) do
        [_, n] -> String.to_integer(n)
        nil -> nil
      end
    end

    %{used: field.("used_memory"), allocated: field.("allocator_allocated")}
  end

  defp per_key(nil, _, _), do: nil
  defp per_key(_, nil, _), do: nil
  defp per_key(after_, before, count), do: div(after_ - before, count)

  # Bytes per key for each shape, and the encoding a key of it has: FLUSHDB, read INFO,
  # load `count` keys of the shape through `redis-cli --pipe`, read INFO again.
  def memory(image, host) do
    for {shape, count} <- all() do
      Rig.cli(image, host, ["flushdb"])
      Process.sleep(500)
      before = used(image, host)
      awk = "awk 'BEGIN{for (i = 0; i < #{count}; i++) { #{gen(shape)} }}'"
      Rig.sh(image, "#{awk} | redis-cli -h #{host} -a bench --no-auth-warning -n 0 --pipe > /dev/null")
      after_ = used(image, host)
      enc = Rig.cli(image, host, ["object", "encoding", probe(shape)]) |> String.trim()

      {shape,
       %{
         bytes_per_key: per_key(after_.used, before.used, count),
         allocated_per_key: per_key(after_.allocated, before.allocated, count),
         encoding: enc
       }}
    end
    |> Map.new()
  end
end
