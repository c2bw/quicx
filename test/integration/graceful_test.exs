defmodule Quicx.GracefulTest do
  use ExUnit.Case
  import Quicx.Pair
  @behaviour Quicx.Listener

  setup do
    setup()
  end

  # Serves streams until told to stop, the way the README recommends.
  @impl true
  def handle_connection(c, test) do
    send(test, :accepting)

    case Quicx.accept_stream(c, :infinity) do
      {:ok, s} ->
        with {:ok, command} <- Quicx.recv(s, 0), do: run(command, s, test)
        handle_connection(c, test)

      {:error, reason} ->
        send(test, {:accept_ended, reason})
    end
  end

  defp run("crash", _, _), do: exit(:crashed_on_purpose)
  defp run("die", _, _), do: Process.exit(self(), :kill)

  defp run(command, s, test) do
    send(test, {:working, self()})
    if command == "hang", do: Process.sleep(:infinity)

    receive do
      :continue -> :ok = Quicx.send(s, "answer", fin: true)
    end
  end

  defp listener(ctx, opts \\ []) do
    defaults = [
      name: :quicx_graceful,
      port: 0,
      handler: __MODULE__,
      handler_arg: self(),
      transport: ctx.server
    ]

    children = [{Quicx.Listener, Keyword.merge(defaults, opts)}]

    start_supervised!(%{
      id: :supervisor,
      start: {Supervisor, :start_link, [children, [strategy: :one_for_one, name: __MODULE__]]},
      restart: :temporary,
      type: :supervisor
    })

    {:ok, {_, port}} = Quicx.Listener.sockname(:quicx_graceful)
    port
  end

  defp request(c, command) do
    {:ok, s} = Quicx.open_stream(c, :bidi)
    :ok = Quicx.send(s, command, fin: true)
    s
  end

  defp stop_listener, do: Task.async(fn -> Supervisor.stop(__MODULE__) end)

  test "a stopping listener finishes requests, ends idle connections and refuses new ones", ctx do
    port = listener(ctx, shutdown_timeout: 10_000)
    {:ok, busy} = Quicx.connect("localhost", port, ctx.client)
    {:ok, idle} = Quicx.connect("localhost", port, ctx.client)
    s = request(busy, "work")
    assert_receive {:working, handler}, 1_000
    # Both have a handler, rather than waiting to be accepted.
    for _ <- 1..2, do: assert_receive(:accepting, 1_000)

    stop = stop_listener()
    assert {:ok, {:peer_closed, 3, "server shutting down"}} = Quicx.wait_closed(idle, 2_000)
    assert_receive {:accept_ended, :closed}
    assert {:error, _} = Quicx.connect("localhost", port, ctx.client)
    assert {:ok, nil} = Quicx.close_reason(busy)

    send(handler, :continue)
    assert {:ok, "answer"} = Quicx.recv(s, 0)
    assert :eof = Quicx.recv(s, 0)
    assert :ok = Task.await(stop, 2_000)
    assert {:ok, {:peer_closed, 3, _}} = Quicx.wait_closed(busy, 2_000)
  end

  test "a stopping listener ends handlers that miss the deadline", ctx do
    port = listener(ctx, shutdown_timeout: 300)
    {:ok, c} = Quicx.connect("localhost", port, ctx.client)
    s = request(c, "hang")
    assert_receive {:working, handler}, 1_000
    ref = Process.monitor(handler)

    {us, :ok} = :timer.tc(fn -> Task.await(stop_listener(), 3_000) end)
    assert us >= 300_000
    assert_receive {:DOWN, ^ref, _, _, _}
    assert {:ok, {:peer_closed, 3, "server shutting down"}} = Quicx.wait_closed(c, 2_000)
    assert {:error, {:peer_closed, 3}} = Quicx.recv(s, 0)
  end

  test "supervisors allow for the shutdown timeout" do
    shutdown = fn opts -> Quicx.Listener.child_spec([port: 0] ++ opts).shutdown end
    assert shutdown.([]) > 3_000
    assert shutdown.(shutdown_timeout: 60_000) > 60_000
    assert shutdown.(shutdown_timeout: :infinity) == :infinity
  end

  test "peers can tell why a listener closed their connection", ctx do
    port = listener(ctx)

    closed_by = fn command ->
      {:ok, c} = Quicx.connect("localhost", port, ctx.client)
      s = request(c, command)
      {:ok, reason} = Quicx.wait_closed(c, 2_000)
      _ = Quicx.close(s)
      reason
    end

    capture = fn command ->
      {reason, _log} = ExUnit.CaptureLog.with_log(fn -> closed_by.(command) end)
      reason
    end

    assert {:peer_closed, 1, "internal error"} = capture.("crash")
    # Nothing runs in a killed handler, so only the code is known.
    assert {:peer_closed, 1, ""} = capture.("die")
  end

  test "clients learn that a listener is full", ctx do
    port = listener(ctx, max_connections: 1)
    {:ok, c} = Quicx.connect("localhost", port, ctx.client)
    s = request(c, "work")
    assert_receive {:working, handler}, 1_000

    case Quicx.connect("localhost", port, ctx.client) do
      {:ok, extra} ->
        assert {:ok, {:peer_closed, 2, "server full"}} = Quicx.wait_closed(extra, 2_000)

      error ->
        assert error == {:error, {:peer_closed, 2}}
    end

    send(handler, :continue)
    assert {:ok, "answer"} = Quicx.recv(s, 0)
  end

  test "close codes are configurable and validated", ctx do
    Process.flag(:trap_exit, true)
    opts = [port: 0, handler: __MODULE__, transport: ctx.server]

    for codes <- [[full: -1], [other: 1], [full: 2 ** 62], :x] do
      assert {:error, :invalid_options} =
               Quicx.Listener.start_link(opts ++ [close_codes: codes])
    end

    listener(ctx, close_codes: [shutdown: 77], shutdown_timeout: 1_000)
    {:ok, {_, port}} = Quicx.Listener.sockname(:quicx_graceful)
    {:ok, c} = Quicx.connect("localhost", port, ctx.client)
    # The code can only be sent once the server has finished the handshake too.
    assert_receive :accepting, 1_000
    :ok = Task.await(stop_listener())
    assert {:ok, {:peer_closed, 77, _}} = Quicx.wait_closed(c, 2_000)
  end

  test "exit_code tells the peer that a connection's owner is gone", ctx do
    {e, c, s} = pair(ctx, [], exit_code: 9)
    owner = spawn(fn -> Process.sleep(:infinity) end)
    :ok = Quicx.controlling_process(c, owner)
    Process.exit(owner, :kill)
    assert {:ok, {:peer_closed, 9, ""}} = Quicx.wait_closed(s, 2_000)
    for h <- [c, s, e], do: Quicx.close(h)
  end

  test "stop_accepting keeps connections and streams that already exist", ctx do
    {e, c, s} = pair(ctx)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    :ok = Quicx.send(a, "before")
    {:ok, b} = Quicx.accept_stream(s)
    {:ok, waiting} = Quicx.connect("localhost", elem(elem(Quicx.sockname(e), 1), 1), ctx.client)
    accept = Task.async(fn -> Quicx.accept_stream(s, 5_000) end)
    Process.sleep(50)

    assert :ok = Quicx.stop_accepting(e, 5, "bye")
    assert :ok = Quicx.stop_accepting(e)
    assert {:ok, {:peer_closed, 5, "bye"}} = Quicx.wait_closed(waiting, 2_000)
    assert {:error, :closed} = Task.await(accept)
    assert {:error, :closed} = Quicx.accept(e)

    :ok = Quicx.setopts(s, active_streams: 5)
    assert_receive {:quicx, ^s, {:error, :closed}}, 1_000

    :ok = Quicx.send(b, "after", fin: true)
    assert {:ok, "before"} = Quicx.recv(b, 0)
    assert {:ok, "after"} = Quicx.recv(a, 0)
    assert {:ok, d} = Quicx.open_stream(s, :uni)
    :ok = Quicx.send(d, "server", fin: true)
    {:ok, from_server} = Quicx.accept_stream(c)
    assert {:ok, "server"} = Quicx.recv(from_server, 0)

    assert {:error, :invalid_handle} = Quicx.stop_accepting(c)
    assert {:error, :invalid_options} = Quicx.stop_accepting(e, -1)
    for h <- [a, b, d, c, s, e], do: Quicx.close(h)
  end

  test "sends have no size limit", ctx do
    {e, c, s} = pair(ctx)
    data = :crypto.strong_rand_bytes(3_000_001)
    {:ok, a} = Quicx.open_stream(c, :uni)
    send = Task.async(fn -> Quicx.send(a, [data, "x"]) end)
    {:ok, b} = Quicx.accept_stream(s)
    assert read(b, 3_000_002) == data <> "x"
    assert :ok = Task.await(send)

    {:ok, ref} = Quicx.send_async(a, data, fin: true)
    assert read(b, 3_000_001) == data
    assert_receive {:quicx_reply, ^ref, :ok}, 1_000
    for h <- [a, b, c, s, e], do: Quicx.close(h)
  end

  defp read(s, n, acc \\ []) do
    if n == 0 do
      IO.iodata_to_binary(acc)
    else
      {:ok, bytes} = Quicx.recv(s, n)
      read(s, n - byte_size(bytes), [acc, bytes])
    end
  end

  test "a slow certificate reload holds up neither the listener nor its deadline", ctx do
    listener(ctx)
    fifo = Path.join(ctx.dir, "fifo")
    {_, 0} = System.cmd("mkfifo", [fifo])
    opts = [certfile: fifo, keyfile: fifo, timeout: 1_500]
    reload = Task.async(fn -> Quicx.Listener.reload_certs(:quicx_graceful, opts) end)
    Process.sleep(100)
    {us, {:ok, _}} = :timer.tc(fn -> Quicx.Listener.sockname(:quicx_graceful) end)
    assert us < 1_000_000
    assert {:error, :timeout} = Task.await(reload)
    # Lets the native thread finish reading.
    File.write!(fifo, "", [:append])
  end

  test "migrate rejects addresses that cannot reach the peer", ctx do
    {:ok, e} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(e)
    opts = ctx.client ++ [server_name: "localhost"]
    {:ok, c} = Quicx.connect("127.0.0.1", port, opts)
    {:ok, s} = Quicx.accept(e)
    assert {:error, :address_family} = Quicx.migrate(c, ip: "::1")
    assert {:ok, _} = Quicx.migrate(c, ip: "::")
    assert {:error, :address_family} = Quicx.migrate(c, ip: "::1")

    {:ok, client} = Quicx.open_client()
    assert {:error, :address_family} = Quicx.migrate(client, ip: "::1")
    {:ok, dual} = Quicx.open_client(ip: "::")
    assert {:error, :address_family} = Quicx.migrate(dual, ip: "127.0.0.1")
    assert {:ok, _} = Quicx.migrate(dual)

    {:ok, a} = Quicx.open_stream(c, :uni)
    :ok = Quicx.send(a, "still here", fin: true)
    {:ok, b} = Quicx.accept_stream(s)
    assert {:ok, "still here"} = Quicx.recv(b, 0)
    for h <- [a, b, c, s, client, dual, e], do: Quicx.close(h)
  end

  test "socket buffer sizes are validated", ctx do
    assert {:ok, e} = Quicx.listen(0, ctx.server ++ [recbuf: 65_536, sndbuf: 65_536])
    assert {:ok, client} = Quicx.open_client(recbuf: 65_536, sndbuf: 65_536)
    for h <- [e, client], do: :ok = Quicx.close(h)

    for bad <- [[recbuf: 0], [sndbuf: "1"], [recbuf: 2 ** 31]] do
      assert {:error, :invalid_options} = Quicx.listen(0, ctx.server ++ bad)
      assert {:error, :invalid_options} = Quicx.open_client(bad)
    end
  end
end
