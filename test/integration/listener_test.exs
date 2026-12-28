defmodule Quicx.ListenerTest do
  use ExUnit.Case
  @behaviour Quicx.Listener
  @impl true
  def handle_connection(c, parent) do
    :ok = Quicx.controlling_process(c, self())
    send(parent, {:handler, self()})

    receive do
      :stop -> :ok
    end
  end

  test "isolates failures, restarts acceptors and shuts down" do
    ctx = Quicx.Pair.setup()

    listener =
      start_supervised!(
        {Quicx.Listener,
         name: :quicx_isolated,
         port: 0,
         acceptors: 1,
         handler: __MODULE__,
         handler_arg: self(),
         transport: ctx.server}
      )

    {:ok, {_, port}} = Quicx.Listener.sockname(listener)
    {:ok, _} = Quicx.connect("localhost", port, ctx.client)
    assert_receive {:handler, pid}, 1000
    Process.exit(pid, :kill)
    [acceptor] = Map.values(:sys.get_state(listener).acceptors)
    # A connection handed to a dying acceptor closes with it, so let it die first.
    acceptor_ref = Process.monitor(acceptor)
    Process.exit(acceptor, :kill)
    assert_receive {:DOWN, ^acceptor_ref, :process, ^acceptor, _}, 1000
    {:ok, _} = Quicx.connect("localhost", port, ctx.client)
    assert_receive {:handler, next}, 2000
    rotated = Quicx.Certs.issue_server(ctx.dir, "listener-rot", "localhost")
    {rotated_der, _} = Quicx.Certs.der_and_sha256(rotated.certfile)

    assert :ok =
             Quicx.Listener.reload_certs(listener,
               certfile: rotated.certfile,
               keyfile: rotated.keyfile
             )

    {:ok, rotated_conn} = Quicx.connect("localhost", port, ctx.client)
    assert {:ok, ^rotated_der} = Quicx.peercert(rotated_conn)
    assert_receive {:handler, _}, 2000
    :ok = Quicx.close(rotated_conn)
    ref = Process.monitor(next)
    :ok = stop_supervised(:quicx_isolated)
    assert_receive {:DOWN, ^ref, :process, ^next, _}, 1000
  end

  test "replacing an acceptor of a full listener keeps the limit and the listener" do
    ctx = Quicx.Pair.setup()

    listener =
      start_supervised!(
        {Quicx.Listener,
         port: 0,
         acceptors: 2,
         max_connections: 1,
         handler: __MODULE__,
         handler_arg: self(),
         transport: ctx.server}
      )

    {:ok, {_, port}} = Quicx.Listener.sockname(listener)
    assert {:ok, %{connections: 0, completed: 0}} = Quicx.Listener.stats(listener)
    {:ok, c} = Quicx.connect("localhost", port, ctx.client)
    assert_receive {:handler, handler}, 2_000
    assert {:ok, %{connections: 1, completed: 1}} = Quicx.Listener.stats(listener)

    # While the listener is held up, the other acceptor could take the free place.
    [acceptor | _] = Map.values(:sys.get_state(listener).acceptors)
    ref = Process.monitor(acceptor)
    :sys.suspend(listener)
    Process.exit(acceptor, :kill)
    assert_receive {:DOWN, ^ref, _, _, _}, 1_000

    case Quicx.connect("localhost", port, ctx.client) do
      {:ok, extra} -> assert {:ok, {:peer_closed, 2, _}} = Quicx.wait_closed(extra, 2_000)
      error -> assert error == {:error, {:peer_closed, 2}}
    end

    refute_received {:handler, _}
    :sys.resume(listener)
    assert map_size(:sys.get_state(listener).acceptors) == 2
    assert {:ok, nil} = Quicx.close_reason(c)

    ref = Process.monitor(handler)
    send(handler, :stop)
    assert_receive {:DOWN, ^ref, _, _, _}, 2_000
    assert {:ok, %{connections: 0}} = Quicx.Listener.stats(listener)
  end

  test "bounded telemetry" do
    ctx = Quicx.Pair.setup()
    {_e, c, s} = Quicx.Pair.pair(ctx)
    id = make_ref()
    :ok = :telemetry.attach(id, [:quicx, :operation, :stop], &__MODULE__.report/4, self())
    on_exit(fn -> :telemetry.detach(id) end)
    :ok = Quicx.send_datagram(c, ["h", ?i])
    assert_receive {%{duration: d, bytes: 2}, %{operation: :send_datagram, result: :ok} = meta}
    assert d >= 0 and map_size(meta) == 2
    assert {:ok, "hi"} = Quicx.recv_datagram(s)
    assert {:ok, _} = Quicx.stats(c)
    assert_receive {%{duration: sd, bytes: 0}, %{operation: :stats, result: :ok}}
    assert sd >= 0
  end

  test "listener emits rejected telemetry at max_connections and supports early_data" do
    ctx = Quicx.Pair.setup()
    id = make_ref()
    :ok = :telemetry.attach(id, [:quicx, :listener, :rejected], &__MODULE__.report/4, self())
    on_exit(fn -> :telemetry.detach(id) end)

    listener =
      start_supervised!(
        {Quicx.Listener,
         port: 0,
         acceptors: 1,
         max_connections: 1,
         early_data: true,
         shutdown_timeout: 2_000,
         handler: __MODULE__,
         handler_arg: self(),
         transport: ctx.server}
      )

    {:ok, {_, port}} = Quicx.Listener.sockname(listener)
    {:ok, store} = Quicx.new_session_store(16)
    client_opts = Keyword.put(ctx.client, :session_store, store)

    # First connection occupies the single handler slot.
    {:ok, c1} = Quicx.connect("localhost", port, client_opts)
    assert_receive {:handler, h1}, 2_000

    # Second connection triggers max_connections shedding and telemetry.
    # The close can reach the client during connect or just after it.
    shed = Quicx.connect("localhost", port, client_opts)
    assert_receive {%{count: 1}, %{reason: :max_connections}}, 2_000

    case shed do
      {:ok, c2} ->
        assert {:ok, reason} = Quicx.wait_closed(c2, 2_000)
        assert reason in [{:peer_closed, 2, "server full"}, :transport]

      {:error, reason} ->
        assert reason in [{:peer_closed, 2}, :transport]
    end

    # Free the slot so a warm 0-RTT connection succeeds through the listener.
    send(h1, :stop)
    assert {:ok, _} = Quicx.wait_closed(c1, 2_000)
    assert {:ok, c3, true} = Quicx.connect_0rtt("localhost", port, client_opts)
    assert {:ok, true} = Quicx.wait_handshake(c3, 2_000)
    assert_receive {:handler, h3}, 2_000
    send(h3, :stop)
    :ok = Quicx.close(c3)
  end

  def report(_, measurements, meta, pid), do: send(pid, {measurements, meta})
end
