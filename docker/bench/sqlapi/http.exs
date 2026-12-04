#!/usr/bin/env elixir
# HTTP load for the Data API path, with no dependencies: `--concurrency`
# keep-alive connections each POST one PostgREST RPC body after another for
# `--seconds`. Prints one JSON line: requests/s and latency percentiles.
#
#   elixir http.exs --host postgrest --port 3000 --path /rpc/redis \
#     --body '{"cmd":["GET","key:{n}"]}' --keys 100000 --concurrency 50 --seconds 10
#
# `{n}` in the body becomes a random key number from 1 to `--keys`, padded to
# twelve digits as redis-benchmark's `key:__rand_int__` is, per
# request, as redis-benchmark's `-r` does. Run inside the bench rig
# (docker/bench/sqlapi.exs runs it in a pinned container), so the numbers
# are the server's, not Docker Desktop's port forwarding.

defmodule HttpLoad do
  def run(argv) do
    {o, _} =
      OptionParser.parse!(argv,
        strict: [
          host: :string,
          port: :integer,
          path: :string,
          body: :string,
          keys: :integer,
          concurrency: :integer,
          seconds: :integer
        ]
      )

    host = Keyword.get(o, :host, "localhost")
    port = Keyword.get(o, :port, 3000)
    path = Keyword.fetch!(o, :path)
    body = Keyword.fetch!(o, :body)
    keys = Keyword.get(o, :keys, 100_000)
    conc = Keyword.get(o, :concurrency, 50)
    secs = Keyword.get(o, :seconds, 10)

    # Every `{n}` in a body gets the same number: a pipeline's commands
    # share a key.
    pieces = String.split(body, "{n}")

    request = fn ->
      n = String.pad_leading(Integer.to_string(:rand.uniform(keys)), 12, "0")
      b = Enum.intersperse(pieces, n)
      len = IO.iodata_length(b)

      [
        "POST ", path, " HTTP/1.1\r\nHost: ", host,
        "\r\nContent-Type: application/json\r\nContent-Length: ", Integer.to_string(len),
        "\r\n\r\n", b
      ]
    end

    # One warm-up request that must succeed.
    {:ok, s} = connect(host, port)
    {status, reply} = roundtrip(s, request.())
    if status >= 300, do: raise("HTTP #{status}: #{reply}")
    :gen_tcp.close(s)

    stop = System.monotonic_time(:millisecond) + secs * 1000
    parent = self()

    for _ <- 1..conc do
      spawn_link(fn ->
        {:ok, s} = connect(host, port)
        send(parent, {:done, loop(s, request, stop, [], 0)})
      end)
    end

    {lat, errors} =
      Enum.reduce(1..conc, {[], 0}, fn _, {l, e} ->
        receive do
          {:done, {l2, e2}} -> {l2 ++ l, e + e2}
        end
      end)

    lat = Enum.sort(lat)
    n = length(lat)
    pct = fn p -> Enum.at(lat, min(n - 1, trunc(n * p))) / 1000 end

    IO.puts(
      JSON.encode!(%{
        rps: n / secs,
        p50_ms: pct.(0.5),
        p99_ms: pct.(0.99),
        errors: errors
      })
    )
  end

  defp connect(host, port) do
    :gen_tcp.connect(String.to_charlist(host), port, [:binary, active: false, nodelay: true, packet: :raw])
  end

  defp loop(s, request, stop, acc, errors) do
    if System.monotonic_time(:millisecond) >= stop do
      {acc, errors}
    else
      t = System.monotonic_time(:microsecond)
      {status, _} = roundtrip(s, request.())
      dt = System.monotonic_time(:microsecond) - t
      if status >= 300, do: loop(s, request, stop, acc, errors + 1),
        else: loop(s, request, stop, [dt | acc], errors)
    end
  end

  # Send one request and read one response: the head, then Content-Length
  # bytes of body (PostgREST answers with a length, never chunked for RPC).
  defp roundtrip(s, req) do
    :ok = :gen_tcp.send(s, req)
    read_head(s, "")
  end

  defp read_head(s, buf) do
    case :binary.split(buf, "\r\n\r\n") do
      [head, rest] ->
        [status_line | headers] = String.split(head, "\r\n")
        status = status_line |> String.split(" ") |> Enum.at(1) |> String.to_integer()

        len =
          Enum.find_value(headers, 0, fn h ->
            case String.split(h, ":", parts: 2) do
              [k, v] -> if String.downcase(k) == "content-length", do: String.to_integer(String.trim(v))
              _ -> nil
            end
          end)

        {status, read_body(s, rest, len)}

      [_] ->
        {:ok, more} = :gen_tcp.recv(s, 0)
        read_head(s, buf <> more)
    end
  end

  defp read_body(_s, buf, len) when byte_size(buf) >= len, do: buf

  defp read_body(s, buf, len) do
    {:ok, more} = :gen_tcp.recv(s, 0)
    read_body(s, buf <> more, len)
  end
end

HttpLoad.run(System.argv())
