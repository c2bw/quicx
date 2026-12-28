defmodule Quicx.StreamTest do
  use ExUnit.Case
  import Quicx.Pair

  setup_all do
    setup()
  end

  test "echo across windows", ctx do
    assert :ok = Quicx.Echo.run(ctx.server, ctx.client, :crypto.strong_rand_bytes(1_048_576))
  end

  test "uni credit, identity, fragmentation and FIN", ctx do
    {_e, c, s} = pair(ctx, max_streams: 1, chunk_size: 3)
    {:ok, a} = Quicx.open_stream(c, :uni)
    assert {:error, :wrong_direction} = Quicx.recv(a, 0)
    assert {:error, :timeout} = Quicx.open_stream(c, :uni, 20)
    assert :ok = Quicx.set_priority(a, 10)
    :ok = Quicx.send(a, "abcdefgh")
    :ok = Quicx.finish(a)
    assert {:ok, %{direction: :uni, initiator: :client, id: 2} = b} = Quicx.accept_stream(s)
    assert inspect(b) == "#Quicx.Stream<id: 2, direction: :uni, initiator: :client>"
    assert {:error, :wrong_direction} = Quicx.send(b, "x")
    assert {:ok, "ab"} = Quicx.recv(b, 2)
    assert {:ok, "cdefgh"} = Quicx.Echo.read_until_eof(b)
    assert {:ok, _} = Quicx.open_stream(c, :uni)
  end

  test "each direction can have its own limit", ctx do
    open = fn c, type, n -> for _ <- 1..n, do: {:ok, _} = Quicx.open_stream(c, type, 1_000) end

    for {opts, uni, bidi} <- [
          {[max_uni_streams: 0, max_bidi_streams: 2], 0, 2},
          {[max_streams: 3, max_uni_streams: 1], 1, 3},
          {[max_streams: 1, max_bidi_streams: 2], 1, 2}
        ] do
      # Each side sets what the other may open.
      {e, c, s} = pair(ctx, opts, max_bidi_streams: 0, max_uni_streams: 1)
      kept = [if(uni > 0, do: open.(c, :uni, uni)), open.(c, :bidi, bidi), open.(s, :uni, 1)]
      assert {:error, :timeout} = Quicx.open_stream(c, :uni, 30)
      assert {:error, :timeout} = Quicx.open_stream(c, :bidi, 30)
      assert {:error, :timeout} = Quicx.open_stream(s, :uni, 30)
      assert {:error, :timeout} = Quicx.open_stream(s, :bidi, 30)
      assert length(kept) == 3
      for h <- [c, s, e], do: :ok = Quicx.close(h)
    end

    for bad <- [-1, 65_536, :infinity, 1.0], key <- [:max_uni_streams, :max_bidi_streams] do
      assert {:error, :invalid_options} = Quicx.listen(0, ctx.server ++ [{key, bad}])

      assert {:error, :invalid_options} =
               Quicx.connect("localhost", 1, ctx.client ++ [{key, bad}])
    end
  end

  test "iodata sends, combined fin option and validation", ctx do
    {_e, c, s} = pair(ctx)

    # Nested iodata + fin: true on synchronous send
    {:ok, a} = Quicx.open_stream(c, :bidi)
    iodata = [<<0, 1>>, ["hello", ?\s, ["QUIC", ?!]]]
    expected = IO.iodata_to_binary(iodata)
    assert :ok = Quicx.send(a, iodata, timeout: 2_000, fin: true)
    {:ok, b} = Quicx.accept_stream(s)
    assert {:ok, ^expected} = Quicx.Echo.read_until_eof(b)

    # Empty iodata + fin: true via send_async
    assert {:ok, ref} = Quicx.send_async(b, [], fin: true)
    assert_receive {:quicx_reply, ^ref, :ok}, 1_000
    assert :eof = Quicx.recv(a, 0)

    # Async iodata + fin: true with custom timeout
    {:ok, a2} = Quicx.open_stream(c, :uni)
    big_io = List.duplicate("abcd", 20_000)
    big_bin = IO.iodata_to_binary(big_io)
    assert {:ok, ref2} = Quicx.send_async(a2, big_io, timeout: 5_000, fin: true)
    {:ok, b2} = Quicx.accept_stream(s)
    assert {:ok, ^big_bin} = Quicx.Echo.read_until_eof(b2)
    assert_receive {:quicx_reply, ^ref2, :ok}, 1_000

    # Invalid iodata and send options
    {:ok, a3} = Quicx.open_stream(c, :uni)
    assert {:error, :invalid_options} = Quicx.send(a3, [:not_a_byte])
    assert {:error, :invalid_options} = Quicx.send(a3, "x", fin: :yes)
    assert {:error, :invalid_options} = Quicx.send(a3, "x", unknown: true)
    assert {:error, :invalid_options} = Quicx.send_async(a3, [:not_a_byte])
    assert {:error, :invalid_options} = Quicx.send_async(a3, "x", fin: 1)
  end

  test "partial write with fin: true does not finish the stream", ctx do
    {_e, c, s} =
      pair(ctx, [stream_window: 1024, connection_window: 2048], connection_window: 4096)

    {:ok, a} = Quicx.open_stream(c, :bidi)
    data = :crypto.strong_rand_bytes(1_048_576)
    assert {:error, {:partial, n, :timeout}} = Quicx.send(a, data, timeout: 100, fin: true)
    assert n > 0 and n < byte_size(data)
    {:ok, b} = Quicx.accept_stream(s)
    # Stream send half is still open so we can resume and finish explicitly.
    tail = "TAIL"
    {:ok, ref} = Quicx.send_async(a, tail, fin: true)
    assert {:ok, received} = Quicx.Echo.read_until_eof(b)
    assert_receive {:quicx_reply, ^ref, :ok}, 5_000
    assert received == binary_part(data, 0, n) <> tail
  end

  test "blocked write reports exact prefix, FIN and reset preserve halves", ctx do
    {_e, c, s} =
      pair(ctx, [stream_window: 1024, connection_window: 2048], connection_window: 4096)

    {:ok, a} = Quicx.open_stream(c, :bidi)
    data = :crypto.strong_rand_bytes(1_048_576)
    assert {:error, {:partial, n, :timeout}} = Quicx.send(a, data, 100)
    assert n > 0 and n < byte_size(data)
    {:ok, b} = Quicx.accept_stream(s)
    :ok = Quicx.finish(a)
    assert {:ok, prefix} = Quicx.Echo.read_until_eof(b)
    assert prefix == binary_part(data, 0, n)
    :ok = Quicx.reset(b, 123)
    assert {:error, {:reset, 123}} = Quicx.recv(a, 0)
  end

  test "dropping an unfinished stream handle resets it instead of faking EOF", ctx do
    {e, c, s} = Quicx.Pair.pair(ctx)
    drop_stream(c, "partial", :unfinished)
    {:ok, b} = Quicx.accept_stream(s)
    assert {:error, {:reset, 0}} = drain(b, 0)
    :ok = Quicx.close(c)
    :ok = Quicx.close(e)
  end

  test "dropping a finished stream handle still delivers everything", ctx do
    {e, c, s} = Quicx.Pair.pair(ctx)

    for close <- [:fin, :finish] do
      drop_stream(c, :binary.copy("a", 200_000), close)
      {:ok, b} = Quicx.accept_stream(s)
      assert {:eof, 200_000} = drain(b, 0)
    end

    :ok = Quicx.close(c)
    :ok = Quicx.close(e)
  end

  # Returns only once the handle is unreachable, while its owner stays alive.
  defp drop_stream(conn, data, close) do
    write_stream(conn, data, close)
    :erlang.garbage_collect()
  end

  defp write_stream(conn, data, close) do
    {:ok, stream} = Quicx.open_stream(conn, :uni)
    :ok = Quicx.send(stream, data, fin: close == :fin)
    if close == :finish, do: Quicx.finish(stream)
    :ok
  end

  defp drain(stream, n) do
    case Quicx.recv(stream, 0, 2_000) do
      {:ok, bytes} -> drain(stream, n + byte_size(bytes))
      :eof -> {:eof, n}
      error -> error
    end
  end
end
