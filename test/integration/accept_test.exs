defmodule Quicx.AcceptTest do
  use ExUnit.Case
  @behaviour Quicx.Listener

  setup_all do
    Quicx.Pair.setup()
  end

  @impl true
  def handle_connection(conn, {:greet, parent}) do
    send(parent, {:greeting, Quicx.peercert(conn)})

    with {:ok, stream} <- Quicx.open_stream(conn, :uni),
         do: Quicx.send(stream, "secret", fin: true)

    Quicx.wait_closed(conn, 2_000)
  end

  def handle_connection(conn, _), do: Quicx.wait_closed(conn, :infinity)

  test "stalled handshakes do not block other clients", ctx do
    port = start_listener(ctx, acceptors: 1)
    sockets = for _ <- 1..8, do: stall(ctx, port)
    assert {:ok, c} = Quicx.connect("localhost", port, ctx.client ++ [timeout: 2_000])
    :ok = Quicx.close(c)
    Enum.each(sockets, &:gen_udp.close/1)
  end

  test "an accept deadline does not abort a handshake in progress", ctx do
    {:ok, e} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(e)
    {relay, relay_port} = relay(port, 60)

    client =
      Task.async(fn ->
        {:ok, c} =
          Quicx.connect("127.0.0.1", relay_port, ctx.client ++ [server_name: "localhost"])

        {c, Quicx.wait_closed(c, 500)}
      end)

    # Expires after the first flight arrives and before the handshake finishes.
    assert_receive {:relayed, :to_server, _}, 2_000
    assert {:error, :timeout} = Quicx.accept(e, 100)
    assert {:ok, server} = Quicx.accept(e, 2_000)
    assert {_, {:error, :timeout}} = Task.await(client)
    :ok = Quicx.close(server)
    send(relay, :stop)
    :ok = Quicx.close(e)
  end

  test "stalled handshakes expire and release their backlog slot", ctx do
    limits = [max_pending_handshakes: 1, handshake_timeout: 1_000]
    {:ok, e} = Quicx.listen(0, ctx.server ++ limits)
    {:ok, {_, port}} = Quicx.sockname(e)
    socket = stall(ctx, port)
    Process.sleep(50)
    # The only slot is taken, so new connections are refused rather than queued.
    assert {:error, :transport} =
             Quicx.connect("localhost", port, ctx.client ++ [timeout: 700])

    Process.sleep(1_100)
    assert {:ok, _} = Quicx.connect("localhost", port, ctx.client ++ [timeout: 2_000])
    assert {:ok, _} = Quicx.accept(e, 2_000)
    assert {:ok, %{completed: 1, timed_out: 1, refused: refused}} = Quicx.stats(e)
    assert refused >= 1
    :gen_udp.close(socket)
    :ok = Quicx.close(e)
  end

  test "retry: :always validates the client address before the handshake", ctx do
    for {mode, expected} <- [always: true, never: false] do
      {:ok, e} = Quicx.listen(0, ctx.server ++ [retry: mode])
      {:ok, {_, port}} = Quicx.sockname(e)
      {relay, relay_port} = relay(port, 0)

      assert {:ok, c} =
               Quicx.connect("127.0.0.1", relay_port, ctx.client ++ [server_name: "localhost"])

      assert_receive {:relayed, :to_client, <<first, _::binary>>}, 1_000
      # QUIC v1 long header packet type 3 is Retry.
      assert Bitwise.band(first, 0xF0) == 0xF0 == expected
      {:ok, %{retried: retried}} = Quicx.stats(e)
      assert retried >= 1 == expected
      :ok = Quicx.close(c)
      send(relay, :stop)
      :ok = Quicx.close(e)
      flush()
    end
  end

  test "backlog options are validated", ctx do
    for bad <- [
          [handshake_timeout: 0],
          [handshake_timeout: :infinity],
          [max_pending_handshakes: 0],
          [max_pending_handshakes: 65_537],
          [retry: true]
        ] do
      assert {:error, :invalid_options} = Quicx.listen(0, ctx.server ++ bad)
    end
  end

  test "a listener stays open until its owner exits, even if its handle is unused", ctx do
    parent = self()

    owner =
      spawn(fn ->
        {:ok, {_, port}} = leak_listener(ctx)
        :erlang.garbage_collect()
        send(parent, {:port, port})
        Process.sleep(:infinity)
      end)

    assert_receive {:port, port}, 5_000
    assert {:ok, c} = Quicx.connect("localhost", port, ctx.client)
    assert {:error, :bind} = Quicx.listen(port, ctx.server)
    Process.exit(owner, :kill)
    assert {:ok, {:peer_closed, 0, ""}} = Quicx.wait_closed(c, 2_000)
    assert {:ok, e} = rebind(ctx, port, 100)
    :ok = Quicx.close(e)
  end

  for mode <- [:required, :optional] do
    test "early_data never exposes a connection before client auth (#{mode})", ctx do
      id = Quicx.Certs.issue_client(ctx.dir, "early-#{unquote(mode)}")
      {der, _} = Quicx.Certs.der_and_sha256(id.certfile)

      port =
        start_listener(ctx,
          early_data: true,
          handler_arg: {:greet, self()},
          transport: ctx.server ++ [verify_client: unquote(mode), cacertfile: ctx.cafile]
        )

      {:ok, c} = Quicx.connect("localhost", port, ctx.client ++ Map.to_list(id))
      assert {:ok, stream} = Quicx.accept_stream(c, 2_000)
      assert {:ok, "secret"} = Quicx.recv(stream, 0)
      assert_receive {:greeting, {:ok, ^der}}, 1_000
      :ok = Quicx.close(c)

      if unquote(mode) == :required do
        with {:ok, anonymous} <- Quicx.connect("localhost", port, ctx.client),
             do: assert({:error, _} = Quicx.accept_stream(anonymous, 1_000))

        refute_received {:greeting, _}
      end
    end
  end

  @tag capture_log: true
  test "the listener stops when its endpoint is gone", ctx do
    Process.flag(:trap_exit, true)

    {:ok, listener} =
      Quicx.Listener.start_link(port: 0, handler: __MODULE__, transport: ctx.server)

    :ok = Quicx.close(:sys.get_state(listener).endpoint)
    assert_receive {:EXIT, ^listener, :endpoint_closed}, 2_000
  end

  test "a session store honours a CA file replaced in place", ctx do
    port = start_listener(ctx, [])
    other = Quicx.Certs.create()
    on_exit(fn -> File.rm_rf!(other.dir) end)
    ca = Path.join(ctx.dir, "rotating-ca.pem")
    File.cp!(ctx.cafile, ca)
    {:ok, store} = Quicx.new_session_store()
    opts = [cacertfile: ca, alpn: ["echo/1"], session_store: store]

    assert {:ok, c} = Quicx.connect("localhost", port, opts)
    :ok = Quicx.close(c)
    File.cp!(other.cafile, ca)
    assert {:error, {:tls, _}} = Quicx.connect("localhost", port, opts)
    File.cp!(ctx.cafile, ca)
    assert {:ok, c} = Quicx.connect("localhost", port, opts)
    :ok = Quicx.close(c)
  end

  defp start_listener(ctx, opts) do
    defaults = [port: 0, handler: __MODULE__, transport: ctx.server]
    pid = start_supervised!({Quicx.Listener, Keyword.merge(defaults, opts)})
    {:ok, {_, port}} = Quicx.Listener.sockname(pid)
    port
  end

  defp leak_listener(ctx) do
    {:ok, e} = Quicx.listen(0, ctx.server)
    Quicx.sockname(e)
  end

  defp rebind(ctx, port, tries) do
    case Quicx.listen(port, ctx.server) do
      {:error, :bind} when tries > 0 ->
        Process.sleep(10)
        rebind(ctx, port, tries - 1)

      result ->
        result
    end
  end

  # Delivers one genuine first flight and never answers the server.
  defp stall(ctx, port) do
    {:ok, sink} = :gen_udp.open(0, [:binary, active: false, ip: {127, 0, 0, 1}])
    {:ok, sink_port} = :inet.port(sink)
    opts = ctx.client ++ [server_name: "localhost"]
    # Capture the hello while connecting; giving up early sends a close instead.
    client = Task.async(fn -> Quicx.connect("127.0.0.1", sink_port, opts) end)
    {:ok, {_, _, packet}} = :gen_udp.recv(sink, 0, 2_000)
    Task.shutdown(client, :brutal_kill)
    :ok = :gen_udp.send(sink, {127, 0, 0, 1}, port, packet)
    sink
  end

  defp relay(server_port, delay) do
    parent = self()

    pid =
      spawn_link(fn ->
        {:ok, sock} = :gen_udp.open(0, [:binary, active: true, ip: {127, 0, 0, 1}])
        {:ok, port} = :inet.port(sock)
        send(parent, {:relay, port})
        relay_loop(sock, server_port, nil, delay, parent)
      end)

    assert_receive {:relay, port}, 1_000
    {pid, port}
  end

  defp relay_loop(sock, server, client, delay, parent) do
    receive do
      {:udp, ^sock, _, ^server, data} ->
        Process.send_after(self(), {:out, :to_client, client, data}, delay)
        relay_loop(sock, server, client, delay, parent)

      {:udp, ^sock, _, from, data} ->
        Process.send_after(self(), {:out, :to_server, server, data}, delay)
        relay_loop(sock, server, from, delay, parent)

      {:out, direction, to, data} ->
        :gen_udp.send(sock, {127, 0, 0, 1}, to, data)
        send(parent, {:relayed, direction, data})
        relay_loop(sock, server, client, delay, parent)

      :stop ->
        :gen_udp.close(sock)
    end
  end

  defp flush do
    receive do
      {:relayed, _, _} -> flush()
    after
      0 -> :ok
    end
  end
end
