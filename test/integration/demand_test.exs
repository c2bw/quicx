defmodule Quicx.DemandTest do
  use ExUnit.Case
  import Quicx.Pair

  setup_all do
    setup()
  end

  test "demand, cancellation and ownership", ctx do
    {_e, c, s} = pair(ctx, chunk_size: 1)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    {:ok, ref} = Quicx.send_async(a, "abc")
    assert_receive {:quicx_reply, ^ref, :ok}, 1000
    {:ok, b} = Quicx.accept_stream(s)
    assert :ok = Quicx.setopts(b, active: 2)
    assert_receive {:quicx, ^b, {:data, "a"}}, 1000
    assert_receive {:quicx, ^b, {:data, "b"}}, 1000
    assert_receive {:quicx, ^b, :passive}, 1000
    refute_receive {:quicx, ^b, _}, 20
    assert :ok = Quicx.setopts(b, active: :once)
    assert_receive {:quicx, ^b, {:data, "c"}}, 1000
    assert_receive {:quicx, ^b, :passive}, 1000
    assert :ok = Quicx.setopts(b, active: :once)
    assert {:error, :busy} = Quicx.recv(b, 1)
    assert {:error, :busy} = Quicx.controlling_process(b, self())
    assert :ok = Quicx.setopts(b, active: false)

    for i <- 1..50 do
      assert {:error, :timeout} = Quicx.recv(b, 1, 0)
      :ok = Quicx.send(a, <<i>>)
      assert {:ok, <<^i>>} = Quicx.recv(b, 1)
    end

    :ok = Quicx.setopts(b, active: :once)
    :ok = Quicx.finish(a)
    assert_receive {:quicx, ^b, :finished}, 1000
    refute_receive {:quicx_reply, _, _}, 20
  end

  test "a dead stream owner cancels its own half and siblings survive", ctx do
    {_e, c, s} = pair(ctx)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    :ok = Quicx.send(a, "abc")
    {:ok, b} = Quicx.accept_stream(s)
    parent = self()

    pid =
      spawn(fn ->
        send(parent, Quicx.controlling_process(b, self()))

        receive do
          :go -> :ok = Quicx.setopts(b, active: 10)
        end
      end)

    assert_receive {:error, :not_owner}
    :ok = Quicx.controlling_process(b, pid)
    assert {:error, :not_owner} = Quicx.recv(b, 1)
    send(pid, :go)
    assert {:error, {:reset, 0}} = Quicx.recv(a, 0)
    assert {:error, :closed} = Quicx.recv(b, 0)
    {:ok, x} = Quicx.open_stream(c, :uni)
    :ok = Quicx.send(x, "next", fin: true)
    {:ok, y} = Quicx.accept_stream(s)
    assert {:ok, "next"} = Quicx.recv(y, 0)
  end

  test "async write reservations and close", ctx do
    {_e, c, server} = pair(ctx, stream_window: 1024)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    big = :binary.copy("x", 1_048_576)
    {:ok, r} = Quicx.send_async(a, big)
    {:ok, peer} = Quicx.accept_stream(server)
    assert {:error, :busy} = Quicx.send_async(a, "x")
    assert {:error, :busy} = Quicx.finish(a)
    :ok = Quicx.close(a)
    assert_receive {:quicx_reply, ^r, {:error, _}}, 1000
    refute_receive {:quicx_reply, ^r, _}, 20
    :ok = Quicx.close(peer)
  end

  test "parallel transfers preserve binary boundaries across streams", ctx do
    {_e, c, s} = pair(ctx)
    payloads = for i <- 1..16, do: :binary.copy(<<i, 0, 255>>, 13000)

    for payload <- payloads do
      {:ok, a} = Quicx.open_stream(c, :uni)
      :ok = Quicx.send(a, payload)
      :ok = Quicx.finish(a)
    end

    results =
      Task.async_stream(
        payloads,
        fn _ ->
          {:ok, b} = Quicx.accept_stream(s)
          {:ok, data} = Quicx.Echo.read_until_eof(b)
          data
        end,
        max_concurrency: 16
      )
      |> Enum.map(fn {:ok, b} -> b end)

    assert Enum.sort(results) == payloads
    :ok = Quicx.close(c)
  end

  test "seeded cancellation sequences preserve exactly the data sent", ctx do
    {_e, c, s} = pair(ctx, chunk_size: 1)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    :ok = Quicx.send(a, "!")
    {:ok, b} = Quicx.accept_stream(s)
    {:ok, "!"} = Quicx.recv(b, 1)
    :rand.seed(:exsss, {2026, 12, 27})

    for i <- 1..100 do
      payload = <<i>>

      case :rand.uniform(3) do
        1 ->
          :ok = Quicx.setopts(b, active: :once)
          {:ok, r} = Quicx.send_async(a, payload)
          :ok = Quicx.setopts(b, active: false)
          assert_receive {:quicx_reply, ^r, :ok}, 1000

          receive do
            {:quicx, ^b, {:data, ^payload}} -> assert_receive {:quicx, ^b, :passive}, 1000
          after
            0 -> assert {:ok, ^payload} = Quicx.recv(b, 1)
          end

        2 ->
          {:ok, r} = Quicx.send_async(a, payload)
          first = Quicx.recv(b, 1, 0)
          assert_receive {:quicx_reply, ^r, :ok}, 1000
          result = if first == {:error, :timeout}, do: Quicx.recv(b, 1), else: first
          assert result == {:ok, payload}

        3 ->
          :ok = Quicx.controlling_process(b, self())
          :ok = Quicx.send(a, payload)
          assert {:ok, ^payload} = Quicx.recv(b, 1)
      end
    end

    :ok = Quicx.finish(a)
    assert :eof = Quicx.recv(b, 0)
    refute_receive {:quicx_reply, _, _}, 10
    refute_receive {:quicx, ^b, _}, 10
  end

  test "active_streams, active datagrams and notify_close coexist in one owner", ctx do
    {e, c, s} = pair(ctx)

    # Arm both active datagrams and active_streams plus close notification simultaneously.
    assert :ok = Quicx.setopts(s, active: :once)
    assert :ok = Quicx.setopts(s, active_streams: 2)
    assert :ok = Quicx.setopts(s, notify_close: true)
    assert :ok = Quicx.setopts(s, notify_close: true)

    # Competing passive accept_stream and ownership transfer return :busy.
    assert {:error, :busy} = Quicx.accept_stream(s)
    assert {:error, :busy} = Quicx.controlling_process(s, self())

    # Send a datagram and two streams from client.
    :ok = Quicx.send_datagram(c, "dgram")
    {:ok, a1} = Quicx.open_stream(c, :uni)
    :ok = Quicx.send(a1, "one", fin: true)
    {:ok, a2} = Quicx.open_stream(c, :bidi)
    :ok = Quicx.send(a2, "two", fin: true)

    assert_receive {:quicx, ^s, {:datagram, "dgram"}}, 1_000
    assert_receive {:quicx, ^s, :passive}, 1_000
    assert_receive {:quicx, ^s, {:stream, b1}}, 1_000
    assert_receive {:quicx, ^s, {:stream, b2}}, 1_000
    assert_receive {:quicx, ^s, :streams_passive}, 1_000

    # Delivered streams are owned by the connection owner and readable immediately.
    got =
      Enum.sort([
        elem(Quicx.Echo.read_until_eof(b1), 1),
        elem(Quicx.Echo.read_until_eof(b2), 1)
      ])

    assert got == ["one", "two"]

    # Disarming notify_close suppresses delivery; re-arming delivers peer close info.
    assert :ok = Quicx.setopts(s, notify_close: false)
    assert :ok = Quicx.controlling_process(s, self())
    assert :ok = Quicx.setopts(s, notify_close: true)
    assert :ok = Quicx.close(c, 99, "bye-event")
    assert_receive {:quicx, ^s, {:closed, {:peer_closed, 99, "bye-event"}}}, 1_000
    refute_receive {:quicx, ^s, {:closed, _}}, 50
    :ok = Quicx.close(e)
  end
end
