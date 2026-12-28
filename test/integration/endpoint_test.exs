defmodule Quicx.EndpointTest do
  use ExUnit.Case

  setup_all do
    certs = Quicx.Certs.create()
    on_exit(fn -> File.rm_rf!(certs.dir) end)
    certs
  end

  test "native version and capabilities" do
    assert Quicx.version() == to_string(Application.spec(:quicx, :vsn))

    assert %{
             workers: 4,
             nif: "2.16",
             max_blocking_threads: 8,
             max_dns_lookups: 32,
             streams: true,
             datagrams: true,
             mtls: true,
             cert_reload: true,
             cert_pinning: true,
             zero_rtt: true,
             migration: true,
             congestion_controls: [:cubic, :bbr, :new_reno]
           } = Quicx.capabilities()
  end

  test "verified TLS, addresses, conflict, cancel and rebind", ctx do
    assert {:ok, e} = Quicx.listen(0, ctx.server)
    assert {:ok, {_, port}} = Quicx.sockname(e)
    assert {:error, :bind} = Quicx.listen(port, ctx.server)
    assert {:error, :timeout} = Quicx.accept(e, 10)
    parent = self()

    t =
      Task.async(fn ->
        {:ok, c} = Quicx.accept(e)
        :ok = Quicx.controlling_process(c, parent)
        c
      end)

    assert {:ok, c} = Quicx.connect("localhost", port, ctx.client)
    server = Task.await(t)
    assert {:ok, "echo/1"} = Quicx.negotiated_protocol(server)
    assert {:ok, {{127, 0, 0, 1}, ^port}} = Quicx.peername(c)
    assert inspect(e) == "#Quicx.Endpoint<>"
    assert inspect(c) == "#Quicx.Connection<>"

    assert {:ok,
            %{
              rtt_us: rtt,
              min_rtt_us: min_rtt,
              cwnd_bytes: cwnd,
              current_mtu: mtu,
              congestion_events: ce,
              sent_packets: sp,
              pending_operations: 0
            }} = Quicx.stats(c)

    assert rtt >= 0 and min_rtt >= 0 and cwnd > 0 and mtu >= 1200 and ce >= 0 and sp > 0
    assert :ok = Quicx.close(c)
    assert :ok = Quicx.close(c)
    assert :ok = Quicx.close(server)
    assert {:error, :closed} = Quicx.stats(c)
    assert {:error, :closed} = Quicx.peername(c)
    assert {:error, :closed} = Quicx.negotiated_protocol(c)
    assert {:error, :invalid_handle} = Quicx.sockname(:not_a_handle)
    t = Task.async(fn -> Quicx.accept(e, :infinity) end)
    assert :ok = Quicx.close(e)
    assert {:error, :closed} = Task.await(t)
  end

  test "congestion control algorithms, keylog file and idle timeout/keepalive", ctx do
    keylog = Path.join(ctx.dir, "tls.keylog")

    for cc <- [:cubic, :bbr, :new_reno] do
      server_opts =
        Keyword.merge(ctx.server,
          congestion_control: cc,
          max_idle_timeout: :infinity
        )

      client_opts =
        Keyword.merge(ctx.client,
          congestion_control: cc,
          max_idle_timeout: :infinity,
          keylog: if(cc == :bbr, do: keylog, else: nil)
        )

      {:ok, e} = Quicx.listen(0, server_opts)
      {:ok, {_, port}} = Quicx.sockname(e)
      parent = self()

      t =
        Task.async(fn ->
          {:ok, s} = Quicx.accept(e)
          :ok = Quicx.controlling_process(s, parent)
          s
        end)

      {:ok, c} = Quicx.connect("localhost", port, client_opts)
      s = Task.await(t)
      {:ok, a} = Quicx.open_stream(c, :bidi)
      :ok = Quicx.send(a, "ping", fin: true)
      {:ok, b} = Quicx.accept_stream(s)
      assert {:ok, "ping"} = Quicx.recv(b, 0)
      assert :eof = Quicx.recv(b, 0)
      :ok = Quicx.close(c)
      :ok = Quicx.close(e)
    end

    contents = File.read!(keylog)
    assert contents =~ "CLIENT_HANDSHAKE_TRAFFIC_SECRET "
    assert contents =~ "CLIENT_TRAFFIC_SECRET_0 "

    # Short idle timeout without keepalive closes the idle connection.
    {:ok, e1} = Quicx.listen(0, Keyword.put(ctx.server, :max_idle_timeout, 200))
    {:ok, {_, port1}} = Quicx.sockname(e1)
    parent = self()

    t1 =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e1)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c1} = Quicx.connect("localhost", port1, Keyword.put(ctx.client, :max_idle_timeout, 200))
    s1 = Task.await(t1)
    assert {:error, :timeout} = Quicx.accept_stream(c1, 2_000)
    # Used here so that its handle is not collected, which would close it early.
    :ok = Quicx.close(s1)
    :ok = Quicx.close(e1)

    # Keepalive keeps the connection alive past max_idle_timeout.
    {:ok, e2} = Quicx.listen(0, Keyword.put(ctx.server, :max_idle_timeout, 1_500))
    {:ok, {_, port2}} = Quicx.sockname(e2)
    parent = self()

    t2 =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e2)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c2} =
      Quicx.connect(
        "localhost",
        port2,
        Keyword.merge(ctx.client, max_idle_timeout: 1_500, keep_alive_interval: 100)
      )

    s2 = Task.await(t2)
    Process.sleep(2_000)
    {:ok, a2} = Quicx.open_stream(c2, :uni)
    :ok = Quicx.send(a2, "alive", fin: true)
    {:ok, b2} = Quicx.accept_stream(s2)
    assert {:ok, "alive"} = Quicx.recv(b2, 0)
    assert :eof = Quicx.recv(b2, 0)
    :ok = Quicx.close(c2)
    :ok = Quicx.close(e2)
  end

  test "rejects hostname, roots and ALPN mismatch", ctx do
    other = Quicx.Certs.create()
    on_exit(fn -> File.rm_rf!(other.dir) end)
    {:ok, e} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(e)

    for bad <- [[server_name: "wrong.example"], other.client, [alpn: ["other"]]] do
      task = Task.async(fn -> Quicx.accept(e, 1000) end)

      assert {:error, {:tls, _}} =
               Quicx.connect("localhost", port, Keyword.merge(ctx.client, bad))

      assert {:error, _} = Task.await(task)
    end
  end
end
