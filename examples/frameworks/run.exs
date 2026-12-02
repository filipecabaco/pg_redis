#!/usr/bin/env elixir
# Runs the framework apps in examples/frameworks against a running pg_redis,
# each once on a memory database (0) and once on a logged one (8), and
# records every command each run sent, with MONITOR.
#
#   elixir examples/frameworks/run.exs                    # every framework
#   elixir examples/frameworks/run.exs sidekiq celery     # some
#   elixir examples/frameworks/run.exs --docs             # and rewrite the
#                                                         # coverage in docs/frameworks.md
#
# pg_redis must be up: `docker compose up -d --wait postgres`. The container is
# found with `docker compose ps -q postgres`, or named with --container; every
# app, the MONITOR client and the markers join its network namespace, so no
# port needs publishing. Each app is built from its own directory's Dockerfile,
# which installs the framework from its package registry at a pinned version:
# nothing upstream is kept in this repository.
#
# An app reads REDIS_HOST, REDIS_PORT, REDIS_PASSWORD, REDIS_DB and REDIS_URL,
# runs its scenario, checks what happened, and exits non-zero when a check
# fails. Its database is flushed before it starts.
#
# No dependencies: JSON and regexes are built in.

defmodule Frameworks do
  @root Path.expand("../..", __DIR__)
  @dir Path.join(@root, "examples/frameworks")
  @docs Path.join(@root, "docs/frameworks.md")
  @marker "pg_redis-fw"
  # Commands whose first argument is a subcommand: counted as `CLIENT SETNAME`.
  @containers ~w(ACL CLIENT CLUSTER COMMAND CONFIG FUNCTION MEMORY OBJECT PUBSUB SCRIPT XGROUP XINFO)

  def run(argv) do
    {opts, names} =
      OptionParser.parse!(argv,
        strict: [container: :string, password: :string, dbs: :string, docs: :boolean]
      )

    names = if names == [], do: all(), else: names
    password = opts[:password] || System.get_env("REDIS_PASSWORD", "testpass")
    dbs = (opts[:dbs] || "0,8") |> String.split(",") |> Enum.map(&String.to_integer/1)
    container = opts[:container] || find_container()
    net = "container:#{container}"
    check_default_db(net, password)

    monitor = start_monitor(net, password)

    results =
      for name <- names do
        image = "pg_redis-fw-#{name}"
        IO.puts(IO.ANSI.bright() <> "\n== #{name}: building" <> IO.ANSI.reset())

        case docker(["build", "-t", image, Path.join(@dir, name)], echo: true) do
          {_, 0} ->
            runs =
              for db <- dbs do
                cli(net, password, ["-n", to_string(db), "FLUSHDB"])
                cli(net, password, ["ECHO", "#{@marker}:begin #{name} #{db}"])
                IO.puts(IO.ANSI.bright() <> "== #{name}: db #{db}" <> IO.ANSI.reset())
                {_, status} = docker(["run", "--rm", "--network", net] ++ env(password, db) ++ [image], echo: true)
                cli(net, password, ["ECHO", "#{@marker}:end #{name} #{db}"])
                {db, status}
              end

            {name, runs}

          {_, _} ->
            {name, Enum.map(dbs, &{&1, :build_failed})}
        end
      end

    Process.sleep(500)
    {log, _} = docker(["logs", monitor])
    docker(["rm", "-f", monitor])

    coverage = coverage(log)
    write_json(results, coverage)
    if opts[:docs], do: write_docs(results, coverage)
    summary(results, coverage)
  end

  defp all do
    @dir
    |> File.ls!()
    |> Enum.filter(&File.exists?(Path.join([@dir, &1, "Dockerfile"])))
    |> Enum.sort()
  end

  defp find_container do
    compose = System.get_env("COMPOSE", "docker compose") |> String.split()
    {out, 0} = System.cmd(hd(compose), tl(compose) ++ ["ps", "-q", "postgres"], cd: @root)

    case String.trim(out) do
      "" -> halt("pg_redis is not running: start it with `docker compose up -d --wait postgres`")
      id -> id |> String.split() |> hd()
    end
  end

  # Most clients send no SELECT for database 0, Redis's default, so a run
  # meant for db 0 lands on whatever the server starts a connection on. The
  # compose stack starts them on 8 (`redis.default_db`) unless told otherwise.
  defp check_default_db(net, password) do
    {out, _} = cli(net, password, ["CLIENT", "INFO"])

    case Regex.run(~r/\bdb=(\d+)/, out) do
      [_, "0"] ->
        :ok

      [_, db] ->
        halt(
          "pg_redis starts connections on database #{db}, not 0, so a db 0 run would land there. " <>
            "Start it with PG_REDIS_DEFAULT_DB=0 (e.g. `PG_REDIS_DEFAULT_DB=0 docker compose up -d --wait postgres`)."
        )

      nil ->
        halt("could not read the connection's database from CLIENT INFO: #{out}")
    end
  end

  defp env(password, db) do
    auth = if password == "", do: "", else: ":#{password}@"

    [
      {"REDIS_HOST", "127.0.0.1"},
      {"REDIS_PORT", "6379"},
      {"REDIS_PASSWORD", password},
      {"REDIS_DB", to_string(db)},
      {"REDIS_URL", "redis://#{auth}127.0.0.1:6379/#{db}"},
      {"DATABASE_URL", "postgres://postgres:postgres@127.0.0.1:5432/postgres"}
    ]
    |> Enum.flat_map(fn {k, v} -> ["-e", "#{k}=#{v}"] end)
  end

  defp auth(""), do: []
  defp auth(password), do: ["-a", password, "--no-auth-warning"]

  defp start_monitor(net, password) do
    {id, 0} =
      docker(["run", "-d", "--network", net, "redis:7.2", "redis-cli"] ++ auth(password) ++ ["MONITOR"])

    # MONITOR must be listening before the first marker.
    Process.sleep(500)
    String.trim(id)
  end

  defp cli(net, password, args) do
    docker(["run", "--rm", "--network", net, "redis:7.2", "redis-cli"] ++ auth(password) ++ args)
  end

  defp docker(args, opts \\ []) do
    if opts[:echo] do
      System.cmd("docker", args, stderr_to_stdout: true, into: IO.stream())
    else
      System.cmd("docker", args, stderr_to_stdout: true)
    end
  end

  # MONITOR lines: `1733150000.123456 [0 127.0.0.1:53210] "SET" "k" "v"`, or
  # `[0 lua]` for what a script runs. Between a run's begin and end markers,
  # every command is that run's.
  @line ~r/^\d+\.\d+ \[(\d+) ([^\]]+)\] "((?:[^"\\]|\\.)*)"(?: "((?:[^"\\]|\\.)*)")?/

  defp coverage(log) do
    {_, acc} =
      log
      |> String.split(["\r\n", "\n"])
      |> Enum.reduce({nil, %{}}, fn line, {current, acc} ->
        case Regex.run(@line, line) do
          [_, _db, _origin, "ECHO", @marker <> ":begin " <> run] -> {key(run), acc}
          # The end marker's client authenticated just before it, inside the
          # run: that AUTH is the harness's, not the framework's.
          [_, _db, _origin, "ECHO", @marker <> ":end " <> _] -> {nil, drop_auth(acc, current)}
          [_ | _] when current == nil -> {current, acc}
          [_, _db, origin, cmd | rest] -> {current, count(acc, current, origin, cmd, rest)}
          nil -> {current, acc}
        end
      end)

    acc
  end

  defp drop_auth(acc, run) do
    case get_in(acc, [run, :direct, "AUTH"]) do
      nil -> acc
      1 -> update_in(acc, [run, :direct], &Map.delete(&1, "AUTH"))
      n -> put_in(acc, [run, :direct, "AUTH"], n - 1)
    end
  end

  defp key(run) do
    [name, db] = String.split(run)
    {name, String.to_integer(db)}
  end

  defp count(acc, run, origin, cmd, rest) do
    cmd = String.upcase(cmd)

    name =
      case rest do
        [sub | _] when cmd in @containers -> "#{cmd} #{String.upcase(sub)}"
        _ -> cmd
      end

    kind = if origin == "lua", do: :scripted, else: :direct
    update_in(acc, [Access.key(run, %{direct: %{}, scripted: %{}}), kind], &Map.update(&1, name, 1, fn n -> n + 1 end))
  end

  defp write_json(results, coverage) do
    data =
      for {name, runs} <- results, into: %{} do
        {name,
         for {db, status} <- runs, into: %{} do
           c = Map.get(coverage, {name, db}, %{direct: %{}, scripted: %{}})
           {"db#{db}", %{status: status(status), commands: c.direct, scripted: c.scripted}}
         end}
      end

    File.write!(Path.join(@dir, "coverage.json"), JSON.encode!(data) <> "\n")
  end

  defp status(0), do: "pass"
  defp status(:build_failed), do: "build failed"
  defp status(_), do: "fail"

  # The table in docs/frameworks.md between its coverage markers: per
  # framework, every command it sent across both databases, and the ones it
  # sent from inside a script.
  defp write_docs(results, coverage) do
    rows =
      for {name, runs} <- results do
        merged =
          Enum.reduce(runs, %{direct: MapSet.new(), scripted: MapSet.new()}, fn {db, _}, m ->
            c = Map.get(coverage, {name, db}, %{direct: %{}, scripted: %{}})

            %{
              direct: MapSet.union(m.direct, MapSet.new(Map.keys(c.direct))),
              scripted: MapSet.union(m.scripted, MapSet.new(Map.keys(c.scripted)))
            }
          end)

        list = fn set -> set |> Enum.sort() |> Enum.map_join(", ", &"`#{&1}`") end
        scripted = if MapSet.size(merged.scripted) == 0, do: "—", else: list.(merged.scripted)
        "| #{name} | #{MapSet.size(merged.direct)} | #{list.(merged.direct)} | #{scripted} |"
      end

    table =
      Enum.join(
        [
          "| Framework | Commands | Sent directly | Sent from scripts |",
          "|---|---:|---|---|" | rows
        ],
        "\n"
      )

    docs = File.read!(@docs)

    [before, rest] = String.split(docs, "<!-- coverage:start -->\n", parts: 2)
    [_, after_] = String.split(rest, "<!-- coverage:end -->", parts: 2)
    File.write!(@docs, before <> "<!-- coverage:start -->\n" <> table <> "\n<!-- coverage:end -->" <> after_)
  end

  defp summary(results, coverage) do
    IO.puts("\n" <> IO.ANSI.bright() <> "Summary" <> IO.ANSI.reset())

    failed =
      for {name, runs} <- results, {db, status} <- runs, reduce: 0 do
        n ->
          c = Map.get(coverage, {name, db}, %{direct: %{}, scripted: %{}})
          s = status(status)
          color = if s == "pass", do: IO.ANSI.green(), else: IO.ANSI.red()

          IO.puts(
            "  #{String.pad_trailing(name, 10)} db #{String.pad_trailing(to_string(db), 2)} " <>
              color <> String.pad_trailing(s, 13) <> IO.ANSI.reset() <>
              "#{map_size(c.direct)} commands, #{map_size(c.scripted)} from scripts"
          )

          if s == "pass", do: n, else: n + 1
      end

    if failed > 0, do: System.halt(1)
  end

  defp halt(message) do
    IO.puts(:stderr, message)
    System.halt(1)
  end
end

Frameworks.run(System.argv())
