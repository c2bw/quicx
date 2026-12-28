defmodule Quicx.DeliveryTest do
  use ExUnit.Case
  import Quicx.Pair, only: [pair: 1, pair: 2]
  @behaviour Quicx.Listener
  @size 200_000

  setup_all do
    Quicx.Pair.setup()
  end

  @impl true
  def handle_connection(conn, _) do
    {:ok, stream} = Quicx.accept_stream(conn)
    {:ok, _} = Quicx.recv(stream, 0)
    :ok = Quicx.send(stream, payload(), fin: true)
  end

  test "a finished stream outlives the process that wrote it", ctx do
    {_e, c, s} = pair(ctx)

    for _ <- 1..5 do
      Task.await(Task.async(fn -> :ok = Quicx.send(open(c), payload(), fin: true) end))
      {:ok, b} = Quicx.accept_stream(s)
      assert {:eof, @size} = drain(b)
    end

    :ok = Quicx.close(c)
  end

  test "closing a finished stream still delivers it", ctx do
    {_e, c, s} = pair(ctx)
    a = open(c)
    :ok = Quicx.send(a, payload(), fin: true)
    :ok = Quicx.close(a)
    {:ok, b} = Quicx.accept_stream(s)
    assert {:eof, @size} = drain(b)
    :ok = Quicx.close(c)
  end

  test "wait_delivered reports receipt, refusal and deadlines", ctx do
    {_e, c, s} = pair(ctx, stream_window: 1024)
    a = open(c)
    :ok = Quicx.send(a, "hi", fin: true)
    assert :ok = Quicx.wait_delivered(a, 2_000)

    blocked = open(c)
    {:ok, ref} = Quicx.send_async(blocked, payload(), fin: true)
    assert {:error, :timeout} = Quicx.wait_delivered(blocked, 50)
    {:ok, _} = Quicx.accept_stream(s)
    {:ok, b} = Quicx.accept_stream(s)
    :ok = Quicx.stop_sending(b, 9)
    assert {:error, {:stopped, 9}} = Quicx.wait_delivered(blocked, 2_000)
    assert_receive {:quicx_reply, ^ref, {:error, {:partial, _, {:stopped, 9}}}}, 1_000
    for h <- [c, s], do: :ok = Quicx.close(h)
  end

  test "drain waits for every finished stream", ctx do
    {_e, c, s} = pair(ctx)
    assert :ok = Quicx.drain(c, 1_000)
    for _ <- 1..5, do: Quicx.send(open(c), payload(), fin: true)
    parent = self()

    reader =
      Task.async(fn ->
        for _ <- 1..5 do
          {:ok, b} = Quicx.accept_stream(s)
          drain(b)
        end
        |> tap(fn _ -> send(parent, :read) end)
      end)

    assert :ok = Quicx.drain(c, 5_000)
    :ok = Quicx.close(c)
    assert Enum.uniq(Task.await(reader)) == [{:eof, @size}]
    assert {:error, _} = Quicx.drain(c, 1_000)
  end

  test "a connection whose handle is unused still delivers and stays open", ctx do
    {:ok, e} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(e)
    relay = Quicx.Relay.start(port, 20)
    opts = ctx.client ++ [server_name: "localhost"]
    parent = self()

    owner =
      spawn(fn ->
        send_and_forget(relay, opts)
        :erlang.garbage_collect()
        send(parent, :collected)
        Process.sleep(:infinity)
      end)

    assert_receive :collected, 5_000
    {:ok, s} = Quicx.accept(e)
    {:ok, b} = Quicx.accept_stream(s)
    assert {:eof, @size} = drain(b)
    assert {:error, :timeout} = Quicx.wait_closed(s, 200)
    Process.exit(owner, :kill)
    assert {:ok, {:peer_closed, 0, ""}} = Quicx.wait_closed(s, 1_000)
    :ok = Quicx.close(e)
  end

  test "streams that arrived before the peer closed can still be accepted", ctx do
    for _ <- 1..10 do
      {e, c, s} = pair(ctx)
      for _ <- 1..3, do: Quicx.send(open(c), "x", fin: true)
      :ok = Quicx.drain(c)
      :ok = Quicx.close(c)
      {:ok, _} = Quicx.wait_closed(s)
      assert [{:ok, _}, {:ok, _}, {:ok, _}] = for(_ <- 1..3, do: Quicx.accept_stream(s))
      assert {:error, {:peer_closed, 0}} = Quicx.accept_stream(s)
      :ok = Quicx.close(e)
    end
  end

  test "a handler can reply and return", ctx do
    {:ok, listener} =
      Quicx.Listener.start_link(port: 0, handler: __MODULE__, transport: ctx.server)

    {:ok, {_, port}} = Quicx.Listener.sockname(listener)

    for _ <- 1..5 do
      {:ok, c} = Quicx.connect("localhost", port, ctx.client)
      {:ok, a} = Quicx.open_stream(c, :bidi)
      :ok = Quicx.send(a, "request", fin: true)
      assert {:eof, @size} = drain(a)
      assert {:ok, {:peer_closed, 0, ""}} = Quicx.wait_closed(c, 1_000)
    end

    GenServer.stop(listener)
  end

  describe "closing with a full congestion window tells the peer at once" do
    for side <- [:connection, :listener, :shared_client] do
      test "#{side}", ctx do
        {:ok, e} = Quicx.listen(0, ctx.server)
        {:ok, {_, port}} = Quicx.sockname(e)
        relay = Quicx.Relay.start(port, 50)
        {:ok, client} = Quicx.open_client(ip: "127.0.0.1")
        opts = ctx.client ++ [server_name: "localhost"]
        {:ok, c} = Quicx.connect(client, "127.0.0.1", relay, opts)
        {:ok, s} = Quicx.accept(e)
        {from, to} = if unquote(side) == :shared_client, do: {c, s}, else: {s, c}
        # Far more than the initial window, and too early for any acknowledgement.
        a = open(from)
        :ok = Quicx.send(a, payload())
        Process.sleep(20)

        case unquote(side) do
          :connection -> :ok = Quicx.close(s, 7, "bye")
          :listener -> :ok = Quicx.close(e)
          :shared_client -> :ok = Quicx.close(client)
        end

        assert {:ok, {:peer_closed, _, _}} = Quicx.wait_closed(to, 400)
      end
    end
  end

  test "one reader and one writer never make each other busy", ctx do
    {_e, c, s} = pair(ctx)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    :ok = Quicx.send(a, "x")
    {:ok, b} = Quicx.accept_stream(s)
    :ok = Quicx.setopts(b, active: false)
    writer = Task.async(fn -> for _ <- 1..5_000, do: Quicx.send(a, "z") end)
    reads = read_while(a, writer.ref, [])
    assert Enum.uniq(reads) == [{:error, :timeout}]
    assert_received {:writes, [:ok]}
    # Also keeps this handle from being collected, which would reset the stream.
    :ok = Quicx.close(b)
    :ok = Quicx.close(c)
  end

  # Returns once the handles are unreachable, while their owner stays alive.
  defp send_and_forget(port, opts) do
    {:ok, c} = Quicx.connect("127.0.0.1", port, opts)
    :ok = Quicx.send(open(c), payload(), fin: true)
  end

  defp read_while(stream, ref, acc) do
    receive do
      {^ref, results} ->
        Process.demonitor(ref, [:flush])
        send(self(), {:writes, Enum.uniq(results)})
        acc
    after
      0 -> read_while(stream, ref, [Quicx.recv(stream, 0, 0) | acc])
    end
  end

  defp payload, do: :binary.copy("a", @size)

  defp open(conn) do
    {:ok, stream} = Quicx.open_stream(conn, :uni)
    stream
  end

  defp drain(stream, n \\ 0) do
    case Quicx.recv(stream, 0, 5_000) do
      {:ok, bytes} -> drain(stream, n + byte_size(bytes))
      :eof -> {:eof, n}
      error -> error
    end
  end
end
