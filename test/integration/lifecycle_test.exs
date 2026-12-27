defmodule Quicx.LifecycleTest do
  use ExUnit.Case
  import Quicx.Pair

  setup_all do
    setup()
  end

  test "invalid configuration never binds", ctx do
    for bad <- [
          [chunk_size: 0],
          [max_streams: -1],
          [ip: "bad"],
          [timeout: -1],
          [alpn: [""]],
          [alpn: []],
          [unknown: true],
          [datagrams: 1],
          [congestion_control: :reno],
          [keep_alive_interval: 50],
          [max_idle_timeout: -1],
          [keylog: false],
          [keylog: ""]
        ] do
      assert {:error, :invalid_options} = Quicx.listen(0, Keyword.merge(ctx.server, bad))
    end

    assert {:error, {:tls, _}} =
             Quicx.listen(0, Keyword.put(ctx.server, :keyfile, Path.join(ctx.dir, "absent")))

    assert {:error, {:tls, _}} =
             Quicx.listen(
               0,
               Keyword.put(ctx.server, :keylog, Path.join(ctx.dir, "no_such_dir/keylog"))
             )
  end

  test "release after cancellation and rebind", ctx do
    {:ok, e} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(e)
    parent = self()

    task =
      Task.async(fn ->
        send(parent, :accepting)
        Quicx.accept(e, :infinity)
      end)

    assert_receive :accepting
    :ok = Quicx.close(e)
    assert {:error, :closed} = Task.await(task)
    assert {:ok, again} = retry(fn -> Quicx.listen(port, ctx.server) end, :bind)
    :ok = Quicx.close(again)
  end

  test "peer application code and repeated reconnection", ctx do
    for n <- 1..20 do
      {e, c, s} = pair(ctx)
      :ok = Quicx.close(c, n, "done")
      assert {:error, {:peer_closed, ^n}} = Quicx.accept_stream(s)
      :ok = Quicx.close(e)
    end
  end

  test "remote STOP_SENDING cancels a blocked write", ctx do
    {_e, c, s} = pair(ctx, stream_window: 1024)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    {:ok, r} = Quicx.send_async(a, :binary.copy("a", 1_048_576))
    {:ok, b} = Quicx.accept_stream(s)
    :ok = Quicx.stop_sending(b, 33)
    assert_receive {:quicx_reply, ^r, {:error, {:partial, n, {:stopped, 33}}}}, 2000
    assert n > 0
    :ok = Quicx.send(b, "ok", fin: true)
    assert {:ok, "ok"} = Quicx.recv(a, 0)
  end

  test "application stop completes infinite waits and supports restart", ctx do
    {:ok, e} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(e)
    task = Task.async(fn -> Quicx.accept(e, :infinity) end)

    try do
      :ok = Application.stop(:quicx)
      assert {:error, :closed} = Task.await(task, 3000)
    after
      {:ok, _} = Application.ensure_all_started(:quicx)
    end

    assert {:ok, _} = retry(fn -> Quicx.listen(port, ctx.server) end, :bind)
    assert {:error, :closed} = Quicx.sockname(e)
  end

  test "runtime limits are configurable via application env on restart", ctx do
    try do
      :ok = Application.stop(:quicx)
      Application.put_env(:quicx, :workers, 2)
      Application.put_env(:quicx, :max_blocking_threads, 1)
      Application.put_env(:quicx, :max_dns_lookups, 1)
      {:ok, _} = Application.ensure_all_started(:quicx)

      assert %{workers: 2, max_blocking_threads: 1, max_dns_lookups: 1} = Quicx.capabilities()

      {e, c, s} = pair(ctx)
      {:ok, a} = Quicx.open_stream(c, :uni)
      :ok = Quicx.send(a, "ok", fin: true)
      {:ok, b} = Quicx.accept_stream(s)
      assert {:ok, "ok"} = Quicx.recv(b, 0)
      assert :eof = Quicx.recv(b, 0)
      :ok = Quicx.close(c)
      :ok = Quicx.close(e)
    after
      :ok = Application.stop(:quicx)

      for key <- [:workers, :max_blocking_threads, :max_dns_lookups] do
        Application.delete_env(:quicx, key)
      end

      {:ok, _} = Application.ensure_all_started(:quicx)
    end
  end

  test "verified stream survives UDP delay, jitter, reordering and loss", ctx do
    {:ok, e} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(e)
    parent = self()

    proxy =
      spawn_link(fn ->
        {:ok, sock} = :gen_udp.open(0, [:binary, ip: {127, 0, 0, 1}, active: true])
        {:ok, local} = :inet.port(sock)
        send(parent, {:proxy, local})
        forward(sock, port, nil, 1, %{}, 0)
      end)

    assert_receive {:proxy, local}

    task =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c} = Quicx.connect("localhost", local, ctx.client)
    server = Task.await(task)
    {:ok, a} = Quicx.open_stream(c, :uni)
    data = :crypto.strong_rand_bytes(131_072)
    :ok = Quicx.send(a, data)
    :ok = Quicx.finish(a)
    {:ok, b} = Quicx.accept_stream(server)
    assert {:ok, ^data} = Quicx.Echo.read_until_eof(b)
    assert {:ok, %{lost_packets: n}} = Quicx.stats(c)
    assert n > 0
    send(proxy, {:stop, parent})
    assert_receive {:reordered, count}, 1000
    assert count > 0
    :ok = Quicx.close(e)
  end

  defp forward(sock, port, client, i, latest, reordered) do
    receive do
      {:udp, ^sock, ip, from, b} ->
        {dest, client} = if from == port, do: {client, client}, else: {port, from}
        # Fixed loss schedule and bounded 3–15 ms per-packet delay in each direction.
        if rem(i, 17) != 0 do
          Process.send_after(self(), {:forward, ip, dest, b, i}, 3 + rem(7 * i, 13))
        end

        forward(sock, port, client, i + 1, latest, reordered)

      {:forward, ip, dest, b, sequence} ->
        :ok = :gen_udp.send(sock, ip, dest, b)
        previous = Map.get(latest, dest, 0)
        n = if sequence < previous, do: reordered + 1, else: reordered
        forward(sock, port, client, i, Map.put(latest, dest, max(previous, sequence)), n)

      {:stop, parent} ->
        send(parent, {:reordered, reordered})
    after
      10000 -> :ok
    end
  end

  defp retry(f, err, n \\ 100) do
    case f.() do
      {:error, ^err} when n > 0 ->
        Process.sleep(10)
        retry(f, err, n - 1)

      result ->
        result
    end
  end
end
