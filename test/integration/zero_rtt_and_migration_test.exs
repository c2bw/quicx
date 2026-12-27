defmodule Quicx.ZeroRttAndMigrationTest do
  use ExUnit.Case

  setup_all do
    Quicx.Pair.setup()
  end

  test "0-RTT session resumption delivers early data and handles cold start", ctx do
    assert {:error, :invalid_options} = Quicx.new_session_store(0)
    assert {:error, :invalid_options} = Quicx.new_session_store(100_000)
    assert {:ok, store} = Quicx.new_session_store(64)
    assert inspect(store) == "#Quicx.SessionStore<>"

    {:ok, e} = Quicx.listen(0, Keyword.put(ctx.server, :early_data, true))
    {:ok, {_, port}} = Quicx.sockname(e)
    client_opts = Keyword.put(ctx.client, :session_store, store)
    parent = self()

    # 1. Cold start: no cached ticket yet -> falls back to 1-RTT (zero_rtt = false).
    t1 =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        {:ok, b} = Quicx.accept_stream(s)
        {:ok, "warm"} = Quicx.recv(b, 0)
        :ok = Quicx.send(b, "ticket", fin: true)
        :ok = Quicx.controlling_process(b, parent)
        :ok = Quicx.controlling_process(s, parent)
        {s, b}
      end)

    assert {:ok, c1, false} = Quicx.connect_0rtt("localhost", port, client_opts)
    assert {:ok, false} = Quicx.wait_handshake(c1)
    {:ok, a1} = Quicx.open_stream(c1, :bidi)
    :ok = Quicx.send(a1, "warm", fin: true)
    assert {:ok, "ticket"} = Quicx.recv(a1, 0)
    assert :eof = Quicx.recv(a1, 0)
    {s1, _b1} = Task.await(t1)
    :ok = Quicx.close(c1)
    :ok = Quicx.close(s1)

    # 2. Warm 0-RTT reconnect: enters 0-RTT immediately and server accepts early data.
    t2 =
      Task.async(fn ->
        {:ok, s} = Quicx.accept_0rtt(e)
        {:ok, b} = Quicx.accept_stream(s)
        {:ok, "early-hello"} = Quicx.recv(b, 0)
        :eof = Quicx.recv(b, 0)
        :ok = Quicx.send(b, "early-ack", fin: true)
        {:ok, _} = Quicx.wait_handshake(s)
        :ok = Quicx.controlling_process(b, parent)
        :ok = Quicx.controlling_process(s, parent)
        {s, b}
      end)

    assert {:ok, c2, true} = Quicx.connect_0rtt("localhost", port, client_opts)
    {:ok, a2} = Quicx.open_stream(c2, :bidi)
    :ok = Quicx.send(a2, "early-hello", fin: true)
    assert {:ok, "early-ack"} = Quicx.recv(a2, 0)
    assert :eof = Quicx.recv(a2, 0)
    assert {:ok, true} = Quicx.wait_handshake(c2)
    {s2, _b2} = Task.await(t2)
    :ok = Quicx.close(c2)
    :ok = Quicx.close(s2)

    # 3. 0-RTT over a reusable client endpoint (connect_0rtt/4).
    {:ok, client_ep} = Quicx.open_client(ip: "127.0.0.1")

    t3 =
      Task.async(fn ->
        {:ok, s} = Quicx.accept_0rtt(e)
        {:ok, b} = Quicx.accept_stream(s)
        {:ok, "mux-0rtt"} = Quicx.recv(b, 0)
        :ok = Quicx.send(b, "ok", fin: true)
        :ok = Quicx.controlling_process(b, parent)
        :ok = Quicx.controlling_process(s, parent)
        {s, b}
      end)

    assert {:ok, c3, true} =
             Quicx.connect_0rtt(
               client_ep,
               "127.0.0.1",
               port,
               Keyword.put(client_opts, :server_name, "localhost")
             )

    {:ok, a3} = Quicx.open_stream(c3, :bidi)
    :ok = Quicx.send(a3, "mux-0rtt", fin: true)
    assert {:ok, "ok"} = Quicx.recv(a3, 0)
    assert {:ok, true} = Quicx.wait_handshake(c3)
    {s3, _b3} = Task.await(t3)
    :ok = Quicx.close(client_ep)
    :ok = Quicx.close(s3)
    :ok = Quicx.close(e)
  end

  test "0-RTT rejection reports false on wait_handshake and :zero_rtt_rejected on early stream",
       ctx do
    {:ok, store} = Quicx.new_session_store(16)
    {:ok, e1} = Quicx.listen(0, Keyword.put(ctx.server, :early_data, true))
    {:ok, {_, port}} = Quicx.sockname(e1)
    client_opts = Keyword.put(ctx.client, :session_store, store)

    parent = self()

    # Obtain a valid 0-RTT ticket from e1.
    t1 =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e1)
        {:ok, b} = Quicx.accept_stream(s)
        {:ok, "hi"} = Quicx.recv(b, 0)
        :ok = Quicx.send(b, "bye", fin: true)
        :ok = Quicx.controlling_process(b, parent)
        :ok = Quicx.controlling_process(s, parent)
        {s, b}
      end)

    {:ok, c1} = Quicx.connect("localhost", port, client_opts)
    {:ok, a1} = Quicx.open_stream(c1, :bidi)
    :ok = Quicx.send(a1, "hi", fin: true)
    {:ok, "bye"} = Quicx.recv(a1, 0)
    {_s1, _b1} = Task.await(t1)
    :ok = Quicx.close(c1)
    :ok = Quicx.close(e1)

    # Start e2 on a fresh port with early_data disabled behind a gated UDP relay
    # on a fresh ephemeral port (TLS 1.3 tickets are keyed by SNI hostname, not port)
    # so the 0-RTT stream is guaranteed to open before any 1-RTT reply.
    {:ok, e2} = Quicx.listen(0, Keyword.put(ctx.server, :early_data, false))
    {:ok, {_, e2_port}} = Quicx.sockname(e2)

    relay =
      spawn_link(fn ->
        {:ok, sock} = :gen_udp.open(0, [:binary, ip: {127, 0, 0, 1}, active: true])
        {:ok, relay_port} = :inet.port(sock)
        send(parent, {:relay_ready, relay_port})
        hold_and_forward(sock, e2_port, nil, [])
      end)

    assert_receive {:relay_ready, relay_port}, 2_000

    t2 =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e2)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    assert {:ok, c2, true} = Quicx.connect_0rtt("localhost", relay_port, client_opts)
    {:ok, early_stream} = Quicx.open_stream(c2, :bidi)
    :ok = Quicx.send(early_stream, "maybe-rejected", fin: true)
    send(relay, :release)

    assert {:ok, false} = Quicx.wait_handshake(c2)
    assert {:error, :zero_rtt_rejected} = Quicx.recv(early_stream, 0)

    # Fresh 1-RTT streams on the same connection succeed cleanly.
    s2 = Task.await(t2)
    {:ok, a2} = Quicx.open_stream(c2, :uni)
    :ok = Quicx.send(a2, "after-fallback", fin: true)
    {:ok, b2} = Quicx.accept_stream(s2)
    assert {:ok, "after-fallback"} = Quicx.recv(b2, 0)
    assert :eof = Quicx.recv(b2, 0)
    :ok = Quicx.close(c2)
    send(relay, :stop)
    :ok = Quicx.close(e2)
  end

  test "client connection migration preserves active streams and updates addresses", ctx do
    {:ok, e} = Quicx.listen(0, Keyword.put(ctx.server, :ip, "127.0.0.1"))
    {:ok, {_, port}} = Quicx.sockname(e)
    parent = self()

    t =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c} =
      Quicx.connect("127.0.0.1", port, Keyword.put(ctx.client, :server_name, "localhost"))

    s = Task.await(t)
    {:ok, {_, old_port}} = Quicx.sockname(c)
    assert {:ok, {{127, 0, 0, 1}, ^old_port}} = Quicx.peername(s)

    {:ok, a} = Quicx.open_stream(c, :bidi)
    :ok = Quicx.send(a, "before")
    {:ok, b} = Quicx.accept_stream(s)
    assert {:ok, "before"} = Quicx.recv(b, 0)

    # Server listener, server connection, and stream cannot be migrated.
    assert {:error, :invalid_handle} = Quicx.migrate(e)
    assert {:error, :invalid_handle} = Quicx.migrate(s)
    assert {:error, :invalid_handle} = Quicx.migrate(a)

    # Migrate standalone client connection to a new local UDP socket.
    assert {:ok, {_, new_port}} = Quicx.migrate(c)
    assert new_port != old_port
    assert {:ok, {_, ^new_port}} = Quicx.sockname(c)
    assert {:ok, {_, ^new_port}} = Quicx.sockname(a)

    # Same open stream continues transferring seamlessly; server observes migrated peer port.
    :ok = Quicx.send(a, "after", fin: true)
    assert {:ok, "after"} = Quicx.recv(b, 0)
    assert :eof = Quicx.recv(b, 0)
    :ok = Quicx.send(b, "echoed", fin: true)
    assert {:ok, "echoed"} = Quicx.recv(a, 0)
    assert :eof = Quicx.recv(a, 0)
    assert {:ok, {{127, 0, 0, 1}, ^new_port}} = Quicx.peername(s)

    :ok = Quicx.close(c)
    :ok = Quicx.close(e)
  end

  test "migrating a shared client endpoint migrates all multiplexed connections", ctx do
    {:ok, e} = Quicx.listen(0, Keyword.put(ctx.server, :ip, "127.0.0.1"))
    {:ok, {_, port}} = Quicx.sockname(e)
    {:ok, client_ep} = Quicx.open_client(ip: "127.0.0.1")
    {:ok, {_, old_port}} = Quicx.sockname(client_ep)
    parent = self()

    accept_one = fn ->
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)
    end

    t1 = accept_one.()

    {:ok, c1} =
      Quicx.connect(
        client_ep,
        "127.0.0.1",
        port,
        Keyword.put(ctx.client, :server_name, "localhost")
      )

    s1 = Task.await(t1)

    t2 = accept_one.()

    {:ok, c2} =
      Quicx.connect(
        client_ep,
        "127.0.0.1",
        port,
        Keyword.put(ctx.client, :server_name, "localhost")
      )

    s2 = Task.await(t2)

    # Child connection cannot migrate individually; migrate the shared client_ep instead.
    assert {:error, :invalid_handle} = Quicx.migrate(c1)
    assert {:ok, {{127, 0, 0, 1}, new_port}} = Quicx.migrate(client_ep, ip: "127.0.0.1")
    assert new_port != old_port
    assert {:ok, {{127, 0, 0, 1}, ^new_port}} = Quicx.sockname(client_ep)
    assert {:ok, {{127, 0, 0, 1}, ^new_port}} = Quicx.sockname(c1)
    assert {:ok, {{127, 0, 0, 1}, ^new_port}} = Quicx.sockname(c2)

    for {c, s, msg} <- [{c1, s1, "one"}, {c2, s2, "two"}] do
      {:ok, a} = Quicx.open_stream(c, :bidi)
      :ok = Quicx.send(a, msg, fin: true)
      {:ok, b} = Quicx.accept_stream(s)
      assert {:ok, ^msg} = Quicx.recv(b, 0)
      :ok = Quicx.send(b, msg, fin: true)
      assert {:ok, ^msg} = Quicx.recv(a, 0)
      assert {:ok, {{127, 0, 0, 1}, ^new_port}} = Quicx.peername(s)
    end

    :ok = Quicx.close(client_ep)
    :ok = Quicx.close(e)
  end

  defp hold_and_forward(sock, server_port, client_port, held) do
    receive do
      {:udp, ^sock, ip, from, data} ->
        hold_and_forward(sock, server_port, from, [{ip, data} | held])

      :release ->
        for {ip, data} <- Enum.reverse(held), do: :gen_udp.send(sock, ip, server_port, data)
        forward(sock, server_port, client_port)

      :stop ->
        :gen_udp.close(sock)
    after
      5_000 -> :gen_udp.close(sock)
    end
  end

  defp forward(sock, server_port, client_port) do
    receive do
      {:udp, ^sock, ip, from, data} ->
        {dest, client_port} =
          if from == server_port, do: {client_port, client_port}, else: {server_port, from}

        if dest, do: :gen_udp.send(sock, ip, dest, data)
        forward(sock, server_port, client_port)

      :stop ->
        :gen_udp.close(sock)
    after
      5_000 -> :gen_udp.close(sock)
    end
  end
end
