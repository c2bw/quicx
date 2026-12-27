defmodule Quicx.CapacityTest do
  use ExUnit.Case
  import Quicx.Pair, only: [pair: 1, pair: 2, pair: 3]

  setup_all do
    Quicx.Pair.setup()
  end

  test "idle readers never take capacity from anyone else", ctx do
    {e, c, s} = pair(ctx, max_streams: 5_000)

    readers =
      for _ <- 1..4_200 do
        {:ok, stream} = Quicx.open_stream(c, :bidi)
        :ok = Quicx.setopts(stream, active: 1)
        stream
      end

    waiters = for _ <- 1..200, do: spawn_link(fn -> Quicx.accept_stream(s, :infinity) end)
    Process.sleep(100)
    {:ok, a} = Quicx.open_stream(c, :uni)
    assert :ok = Quicx.set_priority(a, 1)
    {e2, c2, s2} = pair(ctx)
    {:ok, b} = Quicx.open_stream(c2, :uni)
    assert :ok = Quicx.send(b, "x", fin: true)
    assert :ok = Quicx.drain(c2)
    assert {:ok, %{pending_operations: pending}} = Quicx.stats(c2)
    assert pending >= 200
    for w <- waiters, do: Process.unlink(w) && Process.exit(w, :kill)
    assert length(readers) == 4_200
    for h <- [s, c, e, s2, e2], do: :ok = Quicx.close(h)
  end

  test "a peer that ignores its replies does not block sends to others", ctx do
    {e, c, s} = pair(ctx, [], stream_window: 1024)
    reply = :binary.copy("a", 1_000_000)

    blocked =
      for _ <- 1..100 do
        {:ok, stream} = Quicx.open_stream(s, :uni)
        assert {:ok, _} = Quicx.send_async(stream, reply, timeout: :infinity)
        stream
      end

    {e2, c2, s2} = pair(ctx)
    {:ok, a} = Quicx.open_stream(s2, :uni)
    assert :ok = Quicx.send(a, reply, fin: true)
    {:ok, b} = Quicx.accept_stream(c2)
    assert drain(b, []) == reply
    assert length(blocked) == 100
    for h <- [c, s, e, c2, s2, e2], do: :ok = Quicx.close(h)
  end

  test "large iodata and sub-binaries arrive intact through a small window", ctx do
    {_e, c, s} = pair(ctx, stream_window: 5_000)
    whole = :crypto.strong_rand_bytes(400_000)
    part = binary_part(whole, 12_345, 300_000)
    # Not aligned to a byte in memory, so it can't be read in place.
    <<_::3, odd::binary>> = <<0::3, whole::binary>>

    for data <- [whole, part, [part, ?x, [whole]], odd] do
      {:ok, a} = Quicx.open_stream(c, :uni)
      {:ok, ref} = Quicx.send_async(a, data, fin: true)
      {:ok, b} = Quicx.accept_stream(s)
      assert drain(b, []) == IO.iodata_to_binary(data)
      assert_receive {:quicx_reply, ^ref, :ok}, 1_000
    end

    :ok = Quicx.close(c)
  end

  test "closing always works, however many handles close at once", ctx do
    {_e, c, s} = pair(ctx, max_streams: 5_000)
    streams = for _ <- 1..3_000, do: elem(Quicx.open_stream(c, :uni), 1)
    tasks = for stream <- streams, do: Task.async(fn -> Quicx.close(stream) end)
    assert tasks |> Task.await_many() |> Enum.uniq() == [:ok]
    for h <- [c, s], do: :ok = Quicx.close(h)
  end

  test "a burst of connects waits its turn", ctx do
    opts = ctx.client ++ [server_name: "localhost", timeout: 3_000]
    {:ok, silent} = :gen_udp.open(0, ip: {127, 0, 0, 1})
    {:ok, port} = :inet.port(silent)
    # One shared socket, because many systems allow only 1,024 open files.
    {:ok, client} = Quicx.open_client()
    connect = fn -> Quicx.connect(client, "127.0.0.1", port, opts) end
    tasks = for _ <- 1..1_500, do: Task.async(connect)
    assert tasks |> Task.await_many(20_000) |> Enum.uniq() == [{:error, :timeout}]
    :ok = Quicx.close(client)
    :gen_udp.close(silent)
  end

  test "calls skip messages that were already in the mailbox" do
    {:beam_file, Quicx, _, _, _, functions} = :beam_disasm.file(:code.which(Quicx))

    receiving =
      for {:function, _, _, _, code} <- functions,
          Enum.any?(code, &(is_tuple(&1) and elem(&1, 0) == :loop_rec)),
          do: Enum.any?(code, &(is_tuple(&1) and elem(&1, 0) == :recv_marker_use))

    assert receiving != [] and Enum.all?(receiving)
  end

  test "an IPv6 wildcard client reaches IPv4 hosts", ctx do
    opts = ctx.client ++ [server_name: "localhost"]
    {:ok, e} = Quicx.listen(0, ctx.server ++ [ip: "127.0.0.1"])
    {:ok, {_, port}} = Quicx.sockname(e)
    {:ok, client} = Quicx.open_client(ip: "::")
    assert {:ok, _} = Quicx.connect(client, "127.0.0.1", port, opts)
    assert {:ok, _, false} = Quicx.connect_0rtt(client, "localhost", port, opts)

    # Sockets bound to one family still can't reach the other, and say so.
    {:ok, v4} = Quicx.open_client()
    assert {:error, :address_family} = Quicx.connect(v4, "::1", port, opts)
    {:ok, v6} = Quicx.open_client(ip: "::1")
    assert {:error, :address_family} = Quicx.connect(v6, "127.0.0.1", port, opts)
    for h <- [client, v4, v6, e], do: :ok = Quicx.close(h)
  end

  test "a wrong handle always gives the same error", ctx do
    {e, c, s} = pair(ctx)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    # Hides the types, which the compiler would otherwise reject.
    q = Process.get(:unset, Quicx)

    connection = [
      {:open_stream, [:uni]},
      {:accept_stream, []},
      {:wait_handshake, []},
      {:send_datagram, ["x"]},
      {:recv_datagram, []},
      {:max_datagram_size, []},
      {:peername, []},
      {:negotiated_protocol, []},
      {:peercert, []},
      {:peercerts, []},
      {:close_reason, []},
      {:wait_closed, []},
      {:drain, []}
    ]

    stream = [
      {:send, ["x"]},
      {:send_async, ["x"]},
      {:recv, [0]},
      {:finish, []},
      {:reset, [0]},
      {:stop_sending, [0]},
      {:set_priority, [1]},
      {:wait_delivered, []}
    ]

    listener = [
      {:accept, []},
      {:accept_0rtt, []},
      {:reload_certs, [ctx.server]},
      {:stop_accepting, []}
    ]

    any = [{:close, []}, {:sockname, []}, {:controlling_process, [self()]}]
    junk = [nil, :x, %{}, "s", make_ref()]

    for {functions, wrong} <- [
          {connection, [e, a | junk]},
          {stream, [e, c | junk]},
          {listener, [c, a | junk]},
          {any, junk},
          {[{:stats, []}, {:close, [0, ""]}], [a | junk]},
          {[{:setopts, [[active: 1]]}], [e | junk]},
          {[{:migrate, []}], [a | junk]}
        ],
        {name, args} <- functions,
        handle <- wrong do
      assert {name, handle, {:error, :invalid_handle}} ==
               {name, handle, apply(q, name, [handle | args])}
    end

    for h <- [s, c, e], do: :ok = Quicx.close(h)
  end

  defp drain(stream, acc) do
    case Quicx.recv(stream, 0, 5_000) do
      {:ok, bytes} -> drain(stream, [acc, bytes])
      :eof -> IO.iodata_to_binary(acc)
      error -> error
    end
  end
end
