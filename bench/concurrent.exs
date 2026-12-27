Code.require_file("../test/support/certs.ex", __DIR__)

defmodule Quicx.Concurrent do
  def run(count, streams, rounds) do
    :ets.new(:admission, [:named_table, :public])
    :ets.insert(:admission, {:busy, 0})
    ctx = Quicx.Certs.create()

    try do
      {:ok, e} = Quicx.listen(0, Keyword.put(ctx.server, :max_streams, streams))
      {:ok, {_, port}} = Quicx.sockname(e)
      parent = self()
      # Independent server and client owners. The server echoes the request
      # verbatim so it does not depend on the order of incoming connections.
      servers =
        for _ <- 1..count,
            do:
              Task.async(fn ->
                {:ok, s} = Quicx.accept(e, 30_000)

                handlers =
                  for _ <- 1..streams do
                    {:ok, b} = retry(fn -> Quicx.accept_stream(s, 30_000) end)

                    worker =
                      spawn_link(fn ->
                        receive do
                          {:stream, b} -> serve(b, rounds)
                        end
                      end)

                    :ok = retry(fn -> Quicx.controlling_process(b, worker) end)
                    send(worker, {:stream, b})
                    worker
                  end

                send(parent, :ready)

                receive do
                  :stop ->
                    Enum.each(handlers, &send(&1, :closed))
                    Quicx.close(s)
                end
              end)

      clients =
        for i <- 1..count,
            do:
              Task.async(fn ->
                {:ok, c} =
                  Quicx.connect("localhost", port, Keyword.put(ctx.client, :timeout, 30_000))

                workers =
                  for j <- 1..streams,
                      do:
                        Task.async(fn ->
                          {:ok, a} = retry(fn -> Quicx.open_stream(c, :bidi, 30_000) end)
                          :ok = retry(fn -> Quicx.send(a, "!") end)

                          receive do
                            :go -> :ok
                          end

                          for n <- 1..rounds do
                            data = <<i::32, j::32, n::32, 0::416>>
                            {:ok, r} = retry(fn -> Quicx.send_async(a, data) end)
                            ^data = read(a, 64)

                            receive do
                              {:quicx_reply, ^r, :ok} -> :ok
                            after
                              10_000 -> raise "missing completion"
                            end
                          end

                          :ok = retry(fn -> Quicx.finish(a) end)
                          :eof = retry(fn -> Quicx.recv(a, 0, 10_000) end)

                          receive do
                            {:quicx_reply, _, _} -> raise "duplicate completion"
                          after
                            0 -> :ok
                          end
                        end)

                send(parent, :ready)

                receive do
                  :go -> Enum.each(workers, &send(&1.pid, :go))
                end

                Task.await_many(workers, 60_000)
                send(parent, :done)

                receive do
                  :stop -> Quicx.close(c)
                end
              end)

      wait_for(:ready, count * 2)
      start = System.monotonic_time(:microsecond)
      Enum.each(clients, &send(&1.pid, :go))
      wait_for(:done, count)
      elapsed = System.monotonic_time(:microsecond) - start
      Enum.each(clients ++ servers, &send(&1.pid, :stop))
      Task.await_many(clients ++ servers, 30_000)
      :ok = Quicx.close(e)

      IO.inspect(%{
        retries: :ets.lookup_element(:admission, :busy, 2),
        connections: count,
        concurrent_streams: count * streams,
        echoes: count * streams * rounds,
        elapsed_us: elapsed,
        echoes_per_second: count * streams * rounds * 1_000_000 / elapsed
      })
    after
      :ets.delete(:admission)
      File.rm_rf!(ctx.dir)
    end
  end

  # Retry only rejected submissions, never accepted bytes.
  defp retry(f, n \\ 1000) do
    case f.() do
      {:error, :busy} when n > 0 ->
        :ets.update_counter(:admission, :busy, 1)
        Process.sleep(1)
        retry(f, n - 1)

      result ->
        result
    end
  end

  defp wait_for(event, n) do
    for _ <- 1..n do
      receive do
        ^event -> :ok
      after
        60_000 -> raise "barrier timeout"
      end
    end
  end

  defp serve(b, rounds) do
    "!" = read(b, 1)

    for _ <- 1..rounds do
      payload = read(b, 64)
      :ok = retry(fn -> Quicx.send(b, payload, 10_000) end)
    end

    :eof = retry(fn -> Quicx.recv(b, 0, 10_000) end)
    :ok = retry(fn -> Quicx.finish(b) end)
    # Retain the sending owner until the client has drained its FIN.
    receive do
      :closed -> :ok
    after
      10000 -> :ok
    end
  end

  defp read(_, 0), do: ""

  defp read(s, n) do
    {:ok, b} = retry(fn -> Quicx.recv(s, n, 30_000) end)
    b <> read(s, n - byte_size(b))
  end
end

[n, m, r] = Enum.map(System.argv(), &String.to_integer/1)
Quicx.Concurrent.run(n, m, r)
