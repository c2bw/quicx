Code.require_file("../test/support/certs.ex", __DIR__)

defmodule Quicx.Bench do
  def run(count, streams, iterations) do
    ctx = Quicx.Certs.create()

    try do
      {:ok, e} = Quicx.listen(0, ctx.server)
      {:ok, {_, port}} = Quicx.sockname(e)
      parent = self()
      monitor = Task.async(fn -> sample(System.monotonic_time(:microsecond), 0, 0) end)

      {time, connections} =
        :timer.tc(fn ->
          for _ <- 1..count do
            t =
              Task.async(fn ->
                {:ok, s} = Quicx.accept(e)
                :ok = Quicx.controlling_process(s, parent)
                s
              end)

            {:ok, c} = Quicx.connect("localhost", port, ctx.client)
            server = Task.await(t)

            pairs =
              for _ <- 1..streams do
                {:ok, a} = Quicx.open_stream(c, :bidi)
                :ok = Quicx.send(a, "x")
                {:ok, b} = Quicx.accept_stream(server)
                {:ok, "x"} = Quicx.recv(b, 1)
                {a, b}
              end

            {c, server, pairs}
          end
        end)

      [{client, _, [{a, b} | _]} | _] = connections

      IO.inspect(%{
        connections: count,
        streams: count * streams,
        setup_ms: div(time, 1000),
        beam_bytes: :erlang.memory(:total),
        rss: rss()
      })

      for size <- [64, 1_048_576] do
        data = :binary.copy("a", size)

        times =
          for _ <- 1..if(size == 64, do: iterations, else: 10) do
            {us, :ok} =
              :timer.tc(fn ->
                {:ok, r} = Quicx.send_async(a, data)
                :ok = receive_bytes(b, size)

                receive do
                  {:quicx_reply, ^r, :ok} -> :ok
                after
                  5000 -> raise "write timeout"
                end

                :ok = Quicx.send(b, "!")
                {:ok, "!"} = Quicx.recv(a, 1)
                :ok
              end)

            us
          end
          |> Enum.sort()

        IO.inspect(%{
          bytes: size,
          samples: length(times),
          p50_us: Enum.at(times, div(length(times), 2)),
          p99_us: Enum.at(times, ceil(length(times) * 0.99) - 1),
          mib_s: size * length(times) * 1_000_000 / Enum.sum(times) / 1_048_576
        })
      end

      IO.inspect(Quicx.stats(client))
      send(monitor.pid, :done)
      IO.inspect(Task.await(monitor))

      for {c, s, _} <- connections,
          do:
            (
              Quicx.close(c)
              Quicx.close(s)
            )

      Quicx.close(e)
    after
      File.rm_rf!(ctx.dir)
    end
  end

  defp rss do
    case File.read("/proc/self/status") do
      {:ok, doc} -> Regex.run(~r/VmRSS:.*kB/, doc)
      _ -> nil
    end
  end

  defp sample(prev, gap, depth) do
    receive do
      :done -> %{max_1ms_timer_gap_us: gap, max_run_queue: depth}
    after
      1 ->
        now = System.monotonic_time(:microsecond)
        sample(now, max(gap, now - prev), max(depth, :erlang.statistics(:run_queue)))
    end
  end

  defp receive_bytes(_, 0), do: :ok

  defp receive_bytes(s, n) do
    {:ok, b} = Quicx.recv(s, n)
    receive_bytes(s, n - byte_size(b))
  end
end

[n, m, it] = Enum.map(System.argv(), &String.to_integer/1)
Quicx.Bench.run(n, m, it)
