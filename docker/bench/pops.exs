# How the cost of a pop or a random draw grows with the collection it reads.
#
#   elixir docker/bench/pops.exs [--image pg_redis:latest] [--sizes 1000,100000,1000000]
#
# Redis pops and draws in O(1) (SPOP, SRANDMEMBER, ZRANDMEMBER, LPOP) or O(log n) (ZPOPMIN,
# ZPOPMAX), so a per-command time that grows with the collection is a complexity defect,
# whatever the machine. This seeds a set, a sorted set and a list of each size on a memory
# database (0) and a logged one (8), then times each command, pipelined in batches of 50,
# for about two seconds or --ops commands, and reports microseconds per command. The logged
# tables are ANALYZEd after seeding, as autovacuum would. Read the
# columns against each other, not as absolute figures: the machine may be shared.
#
# Runs its own pg_redis from docker/bench/compose.yml under the project name pgr-pops, with
# the Redis port published on a free local port, and takes it down afterwards.

Mix.install([{:redix, "~> 1.5"}])

defmodule Pops do
  @project "pgr-pops"
  @override "/tmp/pgr-pops-ports.yml"

  def compose(image, args) do
    File.write!(@override, "services:\n  pg_redis:\n    ports: [\"127.0.0.1::6379\"]\n")

    {out, status} =
      System.cmd(
        "docker",
        ["compose", "-p", @project, "-f", "docker/bench/compose.yml", "-f", @override | args],
        env: [{"BENCH_IMAGE", image}],
        stderr_to_stdout: true
      )

    if status != 0, do: raise("docker compose #{Enum.join(args, " ")}: #{out}")
    out
  end

  def run(argv) do
    {opts, _} =
      OptionParser.parse!(argv, strict: [image: :string, sizes: :string, ops: :integer, dbs: :string])

    image = Keyword.get(opts, :image, "pg_redis:latest")
    sizes = opts |> Keyword.get(:sizes, "1000,100000,1000000") |> ints()
    dbs = opts |> Keyword.get(:dbs, "0,8") |> ints()
    max_ops = Keyword.get(opts, :ops, 20_000)

    compose(image, ["up", "-d", "--wait", "pg_redis"])

    try do
      [_, port] = Regex.run(~r/:(\d+)\s*$/, compose(image, ["port", "pg_redis", "6379"]))
      {:ok, c} = Redix.start_link(host: "127.0.0.1", port: String.to_integer(port), password: "bench")
      IO.puts("image #{image}\n")

      for db <- dbs do
        {:ok, _} = Redix.command(c, ["SELECT", "#{db}"])
        Redix.command(c, ["CONFIG", "SET", "appendfsync", "everysec"])
        IO.puts("db #{db} (#{if db < 8, do: "memory", else: "logged"}), microseconds per command")
        IO.puts(String.pad_trailing("command", 22) <> Enum.map_join(sizes, &String.pad_leading("#{&1}", 12)))

        rows =
          for size <- sizes do
            seed(c, size)
            if db >= 8, do: analyze(image, db)
            for {name, cmd} <- commands(), into: %{}, do: {name, time(c, cmd, size, max_ops)}
          end

        for {name, _} <- commands() do
          cells = Enum.map_join(rows, fn r -> String.pad_leading(:erlang.float_to_binary(r[name], decimals: 1), 12) end)
          IO.puts(String.pad_trailing(name, 22) <> cells)
        end

        IO.puts("")
      end
    after
      compose(image, ["down", "-v"])
    end
  end

  defp ints(s), do: s |> String.split(",") |> Enum.map(&String.to_integer/1)

  # Each pop is followed in the same pipeline by a push of what it took, so the collection
  # keeps its size however many run; the push costs the same at every size.
  defp commands do
    [
      {"SPOP", {["SPOP", "s"], fn m -> ["SADD", "s", m] end}},
      {"SRANDMEMBER", {["SRANDMEMBER", "s"], nil}},
      {"SRANDMEMBER 10", {["SRANDMEMBER", "s", "10"], nil}},
      {"SRANDMEMBER -10", {["SRANDMEMBER", "s", "-10"], nil}},
      {"ZPOPMIN", {["ZPOPMIN", "z"], :zadd}},
      {"ZPOPMAX", {["ZPOPMAX", "z"], :zadd}},
      {"ZRANDMEMBER", {["ZRANDMEMBER", "z"], nil}},
      {"ZRANDMEMBER 10", {["ZRANDMEMBER", "z", "10"], nil}},
      {"ZRANGE -10 -1", {["ZRANGE", "z", "-10", "-1"], nil}},
      {"LPOP", {["LPOP", "l"], fn v -> ["RPUSH", "l", v] end}},
      {"RPOP", {["RPOP", "l"], fn v -> ["LPUSH", "l", v] end}},
      {"SET (calibration)", {["SET", "cal", "x"], nil}}
    ]
  end

  # The steady state, as autovacuum leaves it: statistics for the tables as seeded. Without
  # this, plans cached while a table was a thousand rows stay in use for up to a minute
  # after it grows a hundredfold, until autovacuum's ANALYZE invalidates them, and the
  # middle column measures that rather than the statements.
  defp analyze(image, db) do
    tables = Enum.map_join(~w(set zset list), ", ", &"redis.#{&1}_#{db}")
    compose(image, ["exec", "-T", "pg_redis", "psql", "-U", "postgres", "-c", "ANALYZE #{tables}"])
  end

  defp seed(c, size) do
    {:ok, _} = Redix.command(c, ["DEL", "s", "z", "l"], timeout: 120_000)

    0..(size - 1)
    |> Stream.chunk_every(1000)
    |> Stream.chunk_every(10)
    |> Enum.each(fn chunks ->
      cmds =
        Enum.flat_map(chunks, fn ids ->
          [
            ["SADD", "s" | Enum.map(ids, &"member:#{&1}")],
            ["ZADD", "z" | Enum.flat_map(ids, &["#{:rand.uniform(1_000_000_000)}", "member:#{&1}"])],
            ["RPUSH", "l" | Enum.map(ids, &"v#{&1}")]
          ]
        end)

      {:ok, _} = Redix.pipeline(c, cmds, timeout: 120_000)
    end)
  end

  @batch 50
  defp time(c, {cmd, put_back}, _size, max_ops) do
    deadline = System.monotonic_time(:millisecond) + 2000
    loop(c, cmd, put_back, max_ops, deadline, 0, 0)
  end

  defp loop(c, cmd, put_back, left, deadline, ops, us) do
    if left <= 0 or (ops > 0 and System.monotonic_time(:millisecond) > deadline) do
      us / max(ops, 1)
    else
      t0 = System.monotonic_time(:microsecond)
      {:ok, replies} = Redix.pipeline(c, List.duplicate(cmd, @batch), timeout: 600_000)
      spent = System.monotonic_time(:microsecond) - t0
      restore(c, put_back, replies)
      loop(c, cmd, put_back, left - @batch, deadline, ops + @batch, us + spent)
    end
  end

  defp restore(_c, nil, _), do: :ok

  defp restore(c, :zadd, replies) do
    cmds = for [m, s] <- replies, do: ["ZADD", "z", s, m]
    if cmds != [], do: {:ok, _} = Redix.pipeline(c, cmds, timeout: 120_000)
  end

  defp restore(c, f, replies) do
    cmds = for r <- replies, is_binary(r), do: f.(r)
    if cmds != [], do: {:ok, _} = Redix.pipeline(c, cmds, timeout: 120_000)
  end
end

Pops.run(System.argv())
