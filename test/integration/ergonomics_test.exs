defmodule Quicx.ErgonomicsTest do
  use ExUnit.Case
  @behaviour Quicx.Listener

  setup_all do
    Quicx.Pair.setup()
  end

  @impl true
  def handle_connection(conn, _), do: Quicx.wait_closed(conn, :infinity)

  test "named listeners share a supervisor", ctx do
    children =
      for name <- [:quicx_one, :quicx_two],
          do: {Quicx.Listener, name: name, port: 0, handler: __MODULE__, transport: ctx.server}

    assert {:ok, sup} = Supervisor.start_link(children, strategy: :one_for_one)
    assert {:ok, {_, a}} = Quicx.Listener.sockname(:quicx_one)
    assert {:ok, {_, b}} = Quicx.Listener.sockname(:quicx_two)
    assert a != b
    Supervisor.stop(sup)

    ids = for port <- [4433, 4434], do: Quicx.Listener.child_spec(port: port).id
    assert length(Enum.uniq(ids)) == 2
  end

  test "TLS errors say what went wrong", ctx do
    file = fn name, contents ->
      path = Path.join(ctx.dir, name)
      File.write!(path, contents)
      path
    end

    missing = Path.join(ctx.dir, "absent.pem")
    other = Quicx.Certs.issue_server(ctx.dir, "detail-other", "other.example")

    for {override, detail} <- [
          {[certfile: missing], :cert_unreadable},
          {[certfile: file.("empty.pem", "")], :cert_invalid},
          {[keyfile: missing], :key_unreadable},
          {[keyfile: file.("junk.key", "junk")], :key_invalid},
          {[keyfile: other.keyfile], :key_mismatch},
          {[verify_client: :required, cacertfile: missing], :ca_unreadable},
          {[verify_client: :required, cacertfile: file.("ca-empty.pem", "")], :ca_invalid},
          {[keylog: Path.join(missing, "keylog")], :keylog}
        ] do
      assert {override, {:error, {:tls, detail}}} ==
               {override, Quicx.listen(0, Keyword.merge(ctx.server, override))}
    end

    {:ok, e} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(e)
    stranger = Quicx.Certs.create("StrangerCA")
    on_exit(fn -> File.rm_rf!(stranger.dir) end)

    for {override, detail} <- [
          {[alpn: ["other/1"]], :no_application_protocol},
          {[cacertfile: stranger.cafile], :unknown_ca},
          {[server_name: "other.example"], :bad_certificate}
        ] do
      assert {override, {:error, {:tls, detail}}} ==
               {override, Quicx.connect("localhost", port, Keyword.merge(ctx.client, override))}
    end

    :ok = Quicx.close(e)
  end

  test "addresses can be tuples", ctx do
    {:ok, e} = Quicx.listen(0, ctx.server ++ [ip: {127, 0, 0, 1}])
    {:ok, {{127, 0, 0, 1} = ip, port}} = Quicx.sockname(e)
    opts = ctx.client ++ [server_name: "localhost"]
    assert {:ok, c} = Quicx.connect(ip, port, opts)
    {:ok, client} = Quicx.open_client(ip: ip)
    assert {:ok, c2} = Quicx.connect(client, ip, port, opts)
    assert {:ok, {^ip, _}} = Quicx.migrate(client, ip: ip)
    for h <- [c, c2, client, e], do: :ok = Quicx.close(h)
    assert {:error, :invalid_options} = Quicx.connect({1, 2, 3}, port, opts)
    assert {:error, :invalid_options} = Quicx.listen(0, ctx.server ++ [ip: {127, 0, 0, 256}])
  end

  test "setopts applies several options and rejects invalid lists untouched", ctx do
    {e, c, s} = Quicx.Pair.pair(ctx)

    for bad <- [[], [active: 1, active: 2], [active: 1, nope: true], [notify_close: 1]],
        do: assert({:error, :invalid_options} = Quicx.setopts(c, bad))

    assert :ok = Quicx.setopts(c, active: 1, active_streams: :once, notify_close: true)
    {:ok, a} = Quicx.open_stream(s, :uni)
    :ok = Quicx.send(a, "x", fin: true)
    :ok = Quicx.send_datagram(s, "d")
    assert_receive {:quicx, ^c, {:stream, stream}}, 1_000
    assert_receive {:quicx, ^c, {:datagram, "d"}}, 1_000
    assert {:error, :invalid_options} = Quicx.setopts(stream, active: 1, notify_close: true)
    assert {:ok, "x"} = Quicx.recv(stream, 0)
    :ok = Quicx.close(s)
    assert_receive {:quicx, ^c, {:closed, _}}, 1_000
    :ok = Quicx.close(e)
  end

  test "handshake outcomes are counted and reported", ctx do
    id = make_ref()
    :ok = :telemetry.attach(id, [:quicx, :listener, :stats], &__MODULE__.report/4, self())
    on_exit(fn -> :telemetry.detach(id) end)

    {:ok, listener} =
      Quicx.Listener.start_link(
        name: :quicx_stats,
        port: 0,
        handler: __MODULE__,
        stats_interval: 50,
        transport: ctx.server
      )

    {:ok, {_, port}} = Quicx.Listener.sockname(listener)
    {:ok, c} = Quicx.connect("localhost", port, ctx.client)
    {:error, {:tls, _}} = Quicx.connect("localhost", port, Keyword.put(ctx.client, :alpn, ["x"]))
    # The acceptors free the backlog a moment after the clients get their answers.
    assert_receive {%{completed: 1, failed: 1, pending: 0}, %{listener: :quicx_stats}}, 2_000
    assert {:ok, stats} = Quicx.Listener.stats(listener)

    assert Map.delete(stats, :connections) ==
             %{completed: 1, failed: 1, timed_out: 0, refused: 0, retried: 0, pending: 0}

    {:ok, client} = Quicx.open_client()
    assert {:error, :invalid_handle} = Quicx.stats(client)
    :ok = Quicx.close(client)
    :ok = Quicx.close(c)
    GenServer.stop(listener)
  end

  def report(_, measurements, meta, pid), do: send(pid, {measurements, meta})
end
