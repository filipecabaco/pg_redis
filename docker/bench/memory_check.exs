# The memory gate: bytes per key of each collection shape on the memory engine, against the
# baseline committed in docker/bench/memory-baseline.json. No Redis and no speed tests; the
# shapes and the measurement are collections.exs's own (docker/bench/shapes.exs).
#
#   docker compose build postgres                    # this checkout, as pg_redis:latest
#   elixir docker/bench/memory_check.exs             # or: mise run memory-check
#   elixir docker/bench/memory_check.exs --update    # or: mise run memory-baseline
#
# The gate is allocator_allocated per key: what talc really holds, rounding and tags
# included. used_memory per key (the bytes asked for) is shown beside it but never fails the
# run. Both are deterministic for a fixed workload on a fresh server, unlike throughput, so
# the tolerance only has to absorb the integer division, not noise.
#
# Fails when any shape's allocated bytes per key grows by more than MEMORY_TOLERANCE percent.
# A shape that shrank by more than that passes, with a note to re-record the baseline so the
# saving is locked in.
#
# Environment:
#   MEMORY_IMAGE      the image to measure (default pg_redis:latest)
#   MEMORY_BASELINE   the baseline file (default docker/bench/memory-baseline.json)
#   MEMORY_TOLERANCE  percent growth allowed per shape (default 1)
#   MEMORY_OUT        also write the markdown report here
#   GITHUB_STEP_SUMMARY  when set, the report is appended to it

Code.require_file("shapes.exs", __DIR__)

# Two CPUs each, what a four-CPU CI runner has. Memory does not depend on the pins.
for {var, default} <- [{"BENCH_SERVER_CPUS", "0-1"}, {"BENCH_LOAD_CPUS", "2-3"}, {"BENCH_PROJECT", "pgrmem"}],
    System.get_env(var) in [nil, ""],
    do: System.put_env(var, default)

update? = "--update" in System.argv()
image = System.get_env("MEMORY_IMAGE", "pg_redis:latest")
baseline_path = System.get_env("MEMORY_BASELINE", "docker/bench/memory-baseline.json")
tolerance = System.get_env("MEMORY_TOLERANCE", "1") |> Float.parse() |> elem(0)

log = fn msg -> IO.puts(:stderr, "[#{Time.utc_now() |> Time.truncate(:second)}] #{msg}") end

log.("measuring #{image}")
Rig.up(image, "pg_redis")

measured =
  try do
    Shapes.memory(image, "pg_redis")
  rescue
    e ->
      # The rig is torn down below, so its logs are only readable now.
      IO.puts(:stderr, Rig.compose(["logs", "pg_redis"], Rig.env(image), check: false))
      reraise e, __STACKTRACE__
  after
    Rig.down(image)
  end

if update? do
  shapes =
    for {shape, count} <- Shapes.all() do
      m = measured[shape]

      %{
        shape: shape,
        keys: count,
        allocated_per_key: m.allocated_per_key,
        used_per_key: m.bytes_per_key,
        encoding: m.encoding
      }
    end

  baseline = %{
    note:
      "Bytes per key per shape on the memory engine (db 0), from docker/bench/memory_check.exs. " <>
        "Regenerate with `mise run memory-baseline` when a change is meant to move these.",
    commit: System.cmd("git", ["rev-parse", "--short", "HEAD"]) |> elem(0) |> String.trim(),
    recorded_at: Date.utc_today() |> Date.to_iso8601(),
    shapes: shapes
  }

  # One shape per line, so a re-recorded baseline diffs as the shapes that moved.
  json =
    "{\n" <>
      Enum.map_join([:note, :commit, :recorded_at], "", &"  #{JSON.encode!(&1)}: #{JSON.encode!(baseline[&1])},\n") <>
      "  \"shapes\": [\n" <>
      Enum.map_join(shapes, ",\n", fn s ->
        "    {" <>
          Enum.map_join([:shape, :keys, :allocated_per_key, :used_per_key, :encoding], ", ", &"#{JSON.encode!(&1)}: #{JSON.encode!(s[&1])}") <>
          "}"
      end) <> "\n  ]\n}\n"

  File.write!(baseline_path, json)
  log.("wrote #{baseline_path}: commit it with the change it measures")

  for s <- shapes, do: IO.puts("#{s.shape}: #{s.allocated_per_key} allocated, #{s.used_per_key} used (#{s.encoding})")
  System.halt(0)
end

baseline =
  baseline_path
  |> File.read!()
  |> JSON.decode!()
  |> Map.fetch!("shapes")
  |> Map.new(&{&1["shape"], &1})

pct = fn
  _now, nil -> nil
  _now, 0 -> nil
  now, base -> (now - base) * 100 / base
end

fmt_pct = fn
  nil -> "n/a"
  p -> :erlang.float_to_binary(p * 1.0, decimals: 1) |> then(&if(p > 0, do: "+" <> &1, else: &1)) |> Kernel.<>("%")
end

rows =
  for {shape, _} <- Shapes.all() do
    m = measured[shape]
    b = baseline[shape]
    base_alloc = b && b["allocated_per_key"]
    base_used = b && b["used_per_key"]
    d = pct.(m.allocated_per_key, base_alloc)

    status =
      cond do
        is_nil(m.allocated_per_key) -> :missing
        is_nil(b) -> :new
        d > tolerance -> :grew
        d < -tolerance -> :shrank
        true -> :ok
      end

    %{
      shape: shape,
      base_alloc: base_alloc,
      now_alloc: m.allocated_per_key,
      delta: d,
      base_used: base_used,
      now_used: m.bytes_per_key,
      used_delta: pct.(m.bytes_per_key, base_used),
      encoding: m.encoding,
      base_encoding: b && b["encoding"],
      status: status
    }
  end

mark = %{ok: "", grew: "**over**", shrank: "smaller", new: "new", missing: "**no figure**"}

table =
  [
    "| shape | encoding | allocated/key, baseline | now | change | used/key, baseline | now | change | |",
    "|---|---|---:|---:|---:|---:|---:|---:|---|"
  ] ++
    for r <- rows do
      enc =
        if r.base_encoding && r.base_encoding != r.encoding,
          do: "#{r.base_encoding} -> #{r.encoding}",
          else: r.encoding

      "| #{r.shape} | #{enc} | #{r.base_alloc || "-"} | #{r.now_alloc || "-"} | #{fmt_pct.(r.delta)} | " <>
        "#{r.base_used || "-"} | #{r.now_used || "-"} | #{fmt_pct.(r.used_delta)} | #{mark[r.status]} |"
    end

failed = Enum.filter(rows, &(&1.status in [:grew, :missing]))
shrank = Enum.filter(rows, &(&1.status == :shrank))
added = Enum.filter(rows, &(&1.status == :new))

verdict =
  cond do
    failed != [] ->
      "**Memory regression.** Allocated bytes per key grew by more than #{tolerance}% for: " <>
        Enum.map_join(failed, ", ", & &1.shape) <>
        ". If the growth is intended, run `mise run memory-baseline` and commit `#{baseline_path}` with the change."

    true ->
      "No shape's allocated bytes per key grew by more than #{tolerance}%."
  end

notes =
  (if shrank != [],
     do: [
       "Smaller by more than #{tolerance}%: " <> Enum.map_join(shrank, ", ", & &1.shape) <>
         ". Run `mise run memory-baseline` and commit `#{baseline_path}` to lock the saving in."
     ],
     else: []) ++
    if added != [],
      do: ["Not in the baseline yet: " <> Enum.map_join(added, ", ", & &1.shape) <> ". Run `mise run memory-baseline` to add them."],
      else: []

report =
  Enum.join(
    ["## Memory per key (memory engine, db 0)", "", verdict, ""] ++
      Enum.flat_map(notes, &[&1, ""]) ++
      table ++
      [
        "",
        "`allocator_allocated` per key gates (tolerance #{tolerance}%); `used_memory` per key is informational. " <>
          "Image `#{image}`, baseline `#{baseline_path}`."
      ],
    "\n"
  ) <> "\n"

IO.puts(report)

if out = System.get_env("MEMORY_OUT"), do: File.write!(out, report)

case System.get_env("GITHUB_STEP_SUMMARY") do
  nil -> :ok
  "" -> :ok
  path -> File.write!(path, report, [:append])
end

System.halt(if failed == [], do: 0, else: 1)
