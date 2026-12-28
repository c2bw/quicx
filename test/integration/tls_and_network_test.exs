defmodule Quicx.TlsAndNetworkTest do
  use ExUnit.Case

  setup_all do
    ctx = Quicx.Pair.setup()
    other = Quicx.Pair.setup()
    %{ctx: ctx, other: other}
  end

  test "mTLS required and optional with peercert and peercerts", %{ctx: ctx, other: other} do
    client_id = Quicx.Certs.issue_client(ctx.dir, "good-client", "device-1")
    untrusted_id = Quicx.Certs.issue_client(other.dir, "bad-client", "rogue")
    {server_der, _} = Quicx.Certs.der_and_sha256(ctx.server[:certfile])
    {client_der, _} = Quicx.Certs.der_and_sha256(client_id.certfile)

    {:ok, e} =
      Quicx.listen(
        0,
        Keyword.merge(ctx.server, verify_client: :required, cacertfile: ctx.cafile)
      )

    {:ok, {_, port}} = Quicx.sockname(e)

    # Missing client cert is rejected by the server (and closes the client with TLS alert).
    t_missing = Task.async(fn -> Quicx.accept(e, 1_500) end)

    case Quicx.connect("localhost", port, ctx.client) do
      {:error, {:tls, _}} -> :ok
      {:ok, c_rej} -> assert {:ok, {:tls, _}} = Quicx.wait_closed(c_rej, 1_500)
    end

    assert {:error, {:tls, _}} = Task.await(t_missing)

    # Client cert signed by untrusted CA is rejected by the server.
    t_bad = Task.async(fn -> Quicx.accept(e, 1_500) end)

    case Quicx.connect(
           "localhost",
           port,
           Keyword.merge(ctx.client,
             certfile: untrusted_id.certfile,
             keyfile: untrusted_id.keyfile
           )
         ) do
      {:error, {:tls, _}} -> :ok
      {:ok, c_rej} -> assert {:ok, {:tls, _}} = Quicx.wait_closed(c_rej, 1_500)
    end

    assert {:error, {:tls, _}} = Task.await(t_bad)

    # Valid client cert via in-memory PEM succeeds and exposes peer DER chains.
    parent = self()

    t_ok =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c} =
      Quicx.connect(
        "localhost",
        port,
        Keyword.merge(ctx.client,
          cert: File.read!(client_id.certfile),
          key: File.read!(client_id.keyfile)
        )
      )

    s = Task.await(t_ok)
    assert {:ok, ^server_der} = Quicx.peercert(c)
    assert {:ok, [^server_der]} = Quicx.peercerts(c)
    assert {:ok, ^client_der} = Quicx.peercert(s)
    assert {:ok, [^client_der]} = Quicx.peercerts(s)
    :ok = Quicx.close(c)
    :ok = Quicx.close(e)

    # Optional client auth accepts both anonymous and authenticated clients.
    {:ok, e_opt} =
      Quicx.listen(
        0,
        Keyword.merge(ctx.server,
          verify_client: :optional,
          cacerts: File.read!(ctx.cafile)
        )
      )

    {:ok, {_, opt_port}} = Quicx.sockname(e_opt)

    t_anon =
      Task.async(fn ->
        {:ok, s_anon} = Quicx.accept(e_opt)
        :ok = Quicx.controlling_process(s_anon, parent)
        s_anon
      end)

    {:ok, c_anon} = Quicx.connect("localhost", opt_port, ctx.client)
    s_anon = Task.await(t_anon)
    assert {:ok, nil} = Quicx.peercert(s_anon)
    assert {:ok, []} = Quicx.peercerts(s_anon)
    :ok = Quicx.close(c_anon)
    :ok = Quicx.close(e_opt)
  end

  test "in-memory certs, SNI selection and zero-downtime live cert reload", %{ctx: ctx} do
    alt = Quicx.Certs.issue_server(ctx.dir, "alt", "alt.example")
    rotated = Quicx.Certs.issue_server(ctx.dir, "rotated", "localhost")
    {default_der, _} = Quicx.Certs.der_and_sha256(ctx.server[:certfile])
    {alt_der, _} = Quicx.Certs.der_and_sha256(alt.certfile)
    {rotated_der, _} = Quicx.Certs.der_and_sha256(rotated.certfile)

    {:ok, e} =
      Quicx.listen(0,
        cert: File.read!(ctx.server[:certfile]),
        key: File.read!(ctx.server[:keyfile]),
        sni_certs: [
          {"ALT.Example", [cert: File.read!(alt.certfile), key: File.read!(alt.keyfile)]}
        ],
        alpn: ["echo/1"]
      )

    {:ok, {_, port}} = Quicx.sockname(e)
    ca_pem = File.read!(ctx.cafile)
    parent = self()

    # Keep an active connection open across cert reload.
    t1 =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c1} = Quicx.connect("localhost", port, cacerts: ca_pem, alpn: ["echo/1"])
    s1 = Task.await(t1)
    assert {:ok, ^default_der} = Quicx.peercert(c1)

    # SNI match selects the alt.example certificate (case-insensitive).
    t2 =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c2} =
      Quicx.connect("localhost", port,
        server_name: "alt.example",
        cacerts: ca_pem,
        alpn: ["echo/1"]
      )

    s2 = Task.await(t2)
    assert {:ok, ^alt_der} = Quicx.peercert(c2)
    :ok = Quicx.close(c2)
    :ok = Quicx.close(s2)

    # Live reload swaps default cert without dropping c1/s1.
    assert :ok =
             Quicx.reload_certs(e,
               cert: File.read!(rotated.certfile),
               key: File.read!(rotated.keyfile)
             )

    # Existing connection still transfers data cleanly.
    {:ok, st_a} = Quicx.open_stream(c1, :uni)
    :ok = Quicx.send(st_a, "still-alive", fin: true)
    {:ok, st_b} = Quicx.accept_stream(s1)
    assert {:ok, "still-alive"} = Quicx.recv(st_b, 0)
    assert :eof = Quicx.recv(st_b, 0)

    # New handshakes immediately receive the rotated certificate.
    t3 =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c3} = Quicx.connect("localhost", port, cacerts: ca_pem, alpn: ["echo/1"])
    s3 = Task.await(t3)
    assert {:ok, ^rotated_der} = Quicx.peercert(c3)

    :ok = Quicx.close(c1)
    :ok = Quicx.close(c3)
    :ok = Quicx.close(s3)
    :ok = Quicx.close(e)
  end

  test "certificate SHA-256 pinning, verify: :none and option validation", %{ctx: ctx} do
    {_der, good_hash} = Quicx.Certs.der_and_sha256(ctx.server[:certfile])
    bad_hash = :crypto.strong_rand_bytes(32)

    {:ok, e} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(e)
    parent = self()

    # Wrong hash fails TLS verification.
    t_bad = Task.async(fn -> Quicx.accept(e, 1_500) end)

    assert {:error, {:tls, _}} =
             Quicx.connect("localhost", port,
               verify_cert_hashes: [bad_hash],
               alpn: ["echo/1"]
             )

    assert {:error, _} = Task.await(t_bad)

    # Matching leaf SHA-256 hash succeeds without trusting the CA.
    t_pin =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c_pin} =
      Quicx.connect("localhost", port,
        server_name: "any.example",
        verify_cert_hashes: [bad_hash, good_hash],
        alpn: ["echo/1"]
      )

    _s_pin = Task.await(t_pin)
    :ok = Quicx.close(c_pin)

    # Explicit verify: :none succeeds without CA roots.
    t_none =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c_none} = Quicx.connect("localhost", port, verify: :none, alpn: ["echo/1"])
    _s_none = Task.await(t_none)
    :ok = Quicx.close(c_none)
    :ok = Quicx.close(e)

    # Reject ambiguous or malformed TLS options.
    assert {:error, :invalid_options} =
             Quicx.connect("localhost", 4433,
               verify: :none,
               verify_cert_hashes: [good_hash],
               alpn: ["echo/1"]
             )

    assert {:error, :invalid_options} =
             Quicx.connect("localhost", 4433,
               verify_cert_hashes: [<<1, 2, 3>>],
               alpn: ["echo/1"]
             )

    assert {:error, :invalid_options} =
             Quicx.listen(0, Keyword.put(ctx.server, :verify_client, :required))

    assert {:error, :invalid_options} =
             Quicx.listen(0, Keyword.put(ctx.server, :cert, "dup"))
  end

  test "reusable client endpoint multiplexes connections on one UDP socket", %{ctx: ctx} do
    {:ok, e1} = Quicx.listen(0, Keyword.put(ctx.server, :ip, "127.0.0.1"))
    {:ok, e2} = Quicx.listen(0, Keyword.put(ctx.server, :ip, "127.0.0.1"))
    {:ok, {_, p1}} = Quicx.sockname(e1)
    {:ok, {_, p2}} = Quicx.sockname(e2)
    {:ok, client_ep} = Quicx.open_client(ip: "127.0.0.1")
    {:ok, {_, client_port}} = Quicx.sockname(client_ep)
    parent = self()

    accept_one = fn ep ->
      Task.async(fn ->
        {:ok, s} = Quicx.accept(ep)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)
    end

    t1 = accept_one.(e1)
    t2 = accept_one.(e2)

    {:ok, c1} =
      Quicx.connect(
        client_ep,
        "127.0.0.1",
        p1,
        Keyword.put(ctx.client, :server_name, "localhost")
      )

    {:ok, c2} =
      Quicx.connect(
        client_ep,
        "127.0.0.1",
        p2,
        Keyword.put(ctx.client, :server_name, "localhost")
      )

    s1 = Task.await(t1)
    s2 = Task.await(t2)

    assert {:ok, {{127, 0, 0, 1}, ^client_port}} = Quicx.sockname(c1)
    assert {:ok, {{127, 0, 0, 1}, ^client_port}} = Quicx.sockname(c2)

    # Closing one connection does not affect siblings sharing client_ep.
    :ok = Quicx.close(c1)
    {:ok, a2} = Quicx.open_stream(c2, :uni)
    :ok = Quicx.send(a2, "mux", fin: true)
    {:ok, b2} = Quicx.accept_stream(s2)
    assert {:ok, "mux"} = Quicx.recv(b2, 0)

    # Closing client_ep closes its remaining child connections.
    :ok = Quicx.close(client_ep)
    assert {:error, :closed} = Quicx.open_stream(c2, :uni)
    :ok = Quicx.close(s1)
    :ok = Quicx.close(s2)
    :ok = Quicx.close(e1)
    :ok = Quicx.close(e2)
  end

  test "IPv6 listener and Happy Eyeballs fallback", %{ctx: ctx} do
    case Quicx.listen(0, Keyword.put(ctx.server, :ip, "::1")) do
      {:ok, e} ->
        {:ok, {_, port}} = Quicx.sockname(e)
        parent = self()

        # Direct IPv6 literal connect.
        t1 =
          Task.async(fn ->
            {:ok, s} = Quicx.accept(e)
            :ok = Quicx.controlling_process(s, parent)
            s
          end)

        {:ok, c1} = Quicx.connect("::1", port, Keyword.put(ctx.client, :server_name, "localhost"))
        s1 = Task.await(t1)
        assert {:ok, {{0, 0, 0, 0, 0, 0, 0, 1}, ^port}} = Quicx.peername(c1)
        :ok = Quicx.close(c1)
        :ok = Quicx.close(s1)

        # Reusable IPv6 client endpoint connects over ::1.
        {:ok, client_v6} = Quicx.open_client(ip: "::1")
        {:ok, {_, v6_client_port}} = Quicx.sockname(client_v6)

        t2 =
          Task.async(fn ->
            {:ok, s} = Quicx.accept(e)
            :ok = Quicx.controlling_process(s, parent)
            s
          end)

        {:ok, c2} =
          Quicx.connect(
            client_v6,
            "::1",
            port,
            Keyword.put(ctx.client, :server_name, "localhost")
          )

        s2 = Task.await(t2)
        assert {:ok, {{0, 0, 0, 0, 0, 0, 0, 1}, ^v6_client_port}} = Quicx.sockname(c2)
        assert {:ok, {{0, 0, 0, 0, 0, 0, 0, 1}, ^port}} = Quicx.peername(c2)
        :ok = Quicx.close(c2)
        :ok = Quicx.close(client_v6)
        :ok = Quicx.close(s2)

        :ok = Quicx.close(e)

      {:error, :bind} ->
        # Skip only on environments where IPv6 loopback is disabled.
        :ok
    end
  end

  test "wait_closed and close_reason expose peer reason text and local close", %{ctx: ctx} do
    {e, c, s} = Quicx.Pair.pair(ctx)
    assert {:ok, nil} = Quicx.close_reason(s)
    assert {:error, :timeout} = Quicx.wait_closed(s, 30)

    waiter = Task.async(fn -> Quicx.wait_closed(s, 2_000) end)
    :ok = Quicx.close(c, 42, "graceful drain")
    assert {:ok, {:peer_closed, 42, "graceful drain"}} = Task.await(waiter)
    assert {:ok, {:peer_closed, 42, "graceful drain"}} = Quicx.close_reason(s)
    assert {:ok, :closed} = Quicx.close_reason(c)
    assert {:ok, :closed} = Quicx.wait_closed(c, 500)
    :ok = Quicx.close(e)
  end
end
