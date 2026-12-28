defmodule Quicx.PaddingTest do
  use ExUnit.Case

  # DNS over QUIC messages (RFC 9250): a length prefix and message ID 0. The
  # additional section is empty, so there is no EDNS and no place for EDNS padding.
  @question <<7, "example", 3, "com", 0, 16::16, 1::16>>
  @query <<0::16, 0x0100::16, 1::16, 0::16, 0::16, 0::16, @question::binary>>
  @nxdomain <<0::16, 0x8183::16, 1::16, 0::16, 0::16, 0::16, @question::binary>>

  setup_all do
    Quicx.Pair.setup()
  end

  defp txt_response(size) do
    text = for _ <- 1..div(size, 256), into: <<>>, do: <<255, String.duplicate("x", 255)::binary>>

    <<0::16, 0x8180::16, 1::16, 1::16, 0::16, 0::16, @question::binary, 0xC00C::16, 16::16, 1::16,
      300::32, byte_size(text)::16, text::binary>>
  end

  test "padding hides the size of DNS responses that cannot carry EDNS padding", ctx do
    responses = [@nxdomain, txt_response(256), txt_response(768)]

    plain = for response <- responses, do: {response, sizes(ctx, [], response)}

    for {response, sizes} <- plain do
      # The frame, the packet and the length prefix add a few bytes.
      assert (Enum.max(sizes.server) - byte_size(response)) in 20..80
      assert Enum.max(sizes.client) < 200
    end

    for size <- [1200, 1350], response <- responses do
      padded = sizes(ctx, [padding: size], response)
      assert Enum.uniq(padded.server) == [size]
      assert Enum.uniq(padded.client) == [size]
    end
  end

  test "each side only pads what it sends", ctx do
    {conn, server} = connect(ctx, [padding: 1200], [])
    sizes = exchange(conn, server, @nxdomain)
    assert Enum.uniq(sizes.server) == [1200]
    assert Enum.max(sizes.client) < 200
  end

  test "data larger than one packet leaves no short last packet", ctx do
    {conn, server} = connect(ctx, [padding: 1200], [])
    sizes = exchange(conn, server, txt_response(40_000))
    assert length(sizes.server) > 30
    assert Enum.uniq(sizes.server) == [1200]
  end

  test "retransmitted data and connection closes are padded", ctx do
    {conn, server} = connect(ctx, [padding: 1350], [])
    # Losing every packet for a while forces retransmission.
    lose(ctx, :server)
    spawn(fn -> Process.sleep(300) && deliver(ctx) end)
    sizes = exchange(conn, server, @nxdomain)
    assert length(sizes.server) > 2
    assert Enum.uniq(sizes.server) == [1350]

    :ok = Quicx.close(server)
    {:ok, _} = Quicx.wait_closed(conn)
    assert Enum.uniq(settle().server) == [1350]
  end

  # Padded ACKs count as in flight, but nobody acknowledges them on their own.
  for cc <- [:cubic, :bbr, :new_reno] do
    test "unacknowledged padded ACKs do not stop a connection from sending (#{cc})", ctx do
      opts = [padding: 1200, congestion_control: unquote(cc)]
      {conn, server} = connect(ctx, [], opts)
      {:ok, s} = Quicx.open_stream(server, :uni)
      lose(ctx, :client)

      # More than the initial congestion window of ten packets.
      for _ <- 1..25 do
        :ok = Quicx.send(s, "x")
        Process.sleep(30)
      end

      deliver(ctx)
      acks = settle().client
      assert length(acks) > 20
      assert Enum.uniq(acks) == [1200]
      exchange(conn, server, txt_response(768))
    end
  end

  test "padding works with resumed 0-RTT connections and qlog", ctx do
    {:ok, store} = Quicx.new_session_store()
    qlog = Path.join(ctx.dir, "padding-qlog")
    opts = [padding: 1200, early_data: true]
    {:ok, e} = Quicx.listen(0, ctx.server ++ opts)
    {:ok, {_, port}} = Quicx.sockname(e)
    client = ctx.client ++ [session_store: store, padding: 1200, qlog: qlog]

    accepted =
      for _ <- 1..2 do
        {:ok, conn, _} = Quicx.connect_0rtt("localhost", port, client)
        {:ok, s} = Quicx.open_stream(conn, :bidi)
        :ok = Quicx.send(s, "early", fin: true)
        {:ok, server} = Quicx.accept(e)
        {:ok, peer} = Quicx.accept_stream(server)
        assert read(peer) == "early"
        :ok = Quicx.send(peer, "reply", fin: true)
        assert read(s) == "reply"
        {:ok, accepted} = Quicx.wait_handshake(conn)
        # Leaves time for the session ticket.
        Process.sleep(100)
        :ok = Quicx.close(conn)
        accepted
      end

    assert accepted == [false, true]
    assert length(File.ls!(qlog)) == 2
    :ok = Quicx.close(e)
  end

  test "rejects sizes outside the supported range", ctx do
    assert %{padding: true} = Quicx.capabilities()

    for bad <- [0, 128, 1199, 1453, true, :mtu, "1200", 1200.0, [1200]] do
      assert {:error, :invalid_options} = Quicx.listen(0, ctx.server ++ [padding: bad])

      assert {:error, :invalid_options} =
               Quicx.connect("localhost", 1, ctx.client ++ [padding: bad])
    end
  end

  defp lose(ctx, from) do
    :persistent_term.put(ctx.test, from)
    on_exit(fn -> :persistent_term.erase(ctx.test) end)
  end

  defp deliver(ctx), do: :persistent_term.put(ctx.test, nil)

  # Returns the sizes of all datagrams that one query and response took.
  defp sizes(ctx, opts, response) do
    {conn, server} = connect(ctx, opts, opts)
    exchange(conn, server, response)
  end

  defp connect(ctx, server_opts, client_opts) do
    {:ok, e} = Quicx.listen(0, Keyword.merge(ctx.server, [alpn: ["doq"]] ++ server_opts))
    {:ok, {_, port}} = Quicx.sockname(e)
    test = self()
    # Earlier connections may still send, for example when they are garbage collected.
    current = make_ref()
    Process.put(:current, current)
    key = ctx.test

    relay =
      Quicx.Relay.start(port, 1, fn from, <<long::1, _::bits>> = data ->
        # Only packets with a short header are sent after the handshake.
        if long == 0, do: send(test, {:sent, current, from, byte_size(data)})
        not (long == 0 and from == :persistent_term.get(key, nil))
      end)

    accepting =
      Task.async(fn ->
        {:ok, server} = Quicx.accept(e)
        :ok = Quicx.controlling_process(server, test)
        server
      end)

    opts = [alpn: ["doq"], server_name: "localhost"] ++ client_opts
    {:ok, conn} = Quicx.connect("127.0.0.1", relay, Keyword.merge(ctx.client, opts))
    server = Task.await(accepting)
    on_exit(fn -> Quicx.close(e) end)
    # Ends with connection setup and any MTU discovery.
    settle()
    {conn, server}
  end

  defp exchange(conn, server, response) do
    {:ok, s} = Quicx.open_stream(conn, :bidi)
    :ok = Quicx.send(s, <<byte_size(@query)::16, @query::binary>>, fin: true)
    {:ok, peer} = Quicx.accept_stream(server)
    assert read(peer) == <<byte_size(@query)::16, @query::binary>>

    message = <<byte_size(response)::16, response::binary>>
    :ok = Quicx.send(peer, message, fin: true)
    # `read/1` only returns after the FIN.
    assert read(s) == message
    settle()
  end

  defp read(stream, acc \\ "") do
    case Quicx.recv(stream, 0) do
      {:ok, data} -> read(stream, acc <> data)
      :eof -> acc
    end
  end

  # Collects datagrams until none has been sent for a while.
  defp settle(acc \\ %{server: [], client: []}) do
    current = Process.get(:current)

    receive do
      {:sent, ^current, from, size} -> settle(Map.update!(acc, from, &[size | &1]))
    after
      200 -> acc
    end
  end
end
