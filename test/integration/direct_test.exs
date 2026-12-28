defmodule Quicx.DirectTest do
  use ExUnit.Case
  import Quicx.Pair

  setup do
    setup()
  end

  # The replies this process gets from the native side while `fun` runs.
  defp replies(fun) do
    :erlang.trace(self(), true, [:receive, {:tracer, spawn_tracer()}])
    result = fun.()
    :erlang.trace(self(), false, [:receive])
    {result, traced()}
  end

  defp spawn_tracer do
    pid = spawn_link(fn -> collect(0) end)
    Process.put(:tracer, pid)
    pid
  end

  defp collect(n) do
    receive do
      {:trace, _, :receive, {:quicx_reply, _, _}} -> collect(n + 1)
      {:count, from} -> send(from, {:count, n})
      _ -> collect(n)
    end
  end

  defp traced do
    ref = :erlang.trace_delivered(self())
    assert_receive {:trace_delivered, _, ^ref}
    send(Process.get(:tracer), {:count, self()})
    assert_receive {:count, n}
    n
  end

  test "small writes finish without going through a worker", ctx do
    {e, c, s} = pair(ctx)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    assert {:ok, 0} = replies(fn -> Quicx.send(a, "hi") end)
    assert {:ok, 0} = replies(fn -> Quicx.send(a, :binary.copy("x", 16_384)) end)
    assert {:ok, 1} = replies(fn -> Quicx.send(a, :binary.copy("x", 16_385)) end)
    assert {:ok, 0} = replies(fn -> Quicx.finish(a) end)
    assert {:error, :closed} = Quicx.send(a, "late")
    assert {:ok, 0} = replies(fn -> Quicx.send_datagram(c, "small") end)

    {:ok, b} = Quicx.accept_stream(s)
    assert {:eof, 32_771} = drain(b, 0)
    for h <- [c, s, e], do: Quicx.close(h)
  end

  test "asynchronous writes still answer with a message", ctx do
    {e, c, s} = pair(ctx)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    {:ok, ref} = Quicx.send_async(a, "hi", fin: true)
    assert_receive {:quicx_reply, ^ref, :ok}
    {:ok, late} = Quicx.send_async(a, "late")
    assert_receive {:quicx_reply, ^late, {:error, :closed}}
    for h <- [c, s, e], do: Quicx.close(h)
  end

  test "small writes wait and time out once the peer's window is full", ctx do
    {e, c, s} = pair(ctx)
    {:ok, a} = Quicx.open_stream(c, :bidi)
    chunk = :binary.copy("x", 10_000)
    {sent, reason} = fill(a, chunk, 0)
    assert reason == :timeout
    {:ok, b} = Quicx.accept_stream(s)
    # Every byte that was reported as accepted arrives, and none twice.
    :ok = Quicx.finish(a)
    assert {:eof, ^sent} = drain(b, 0)
    for h <- [c, s, e], do: Quicx.close(h)
  end

  defp fill(stream, chunk, sent) do
    case Quicx.send(stream, chunk, 100) do
      :ok -> fill(stream, chunk, sent + byte_size(chunk))
      {:error, {:partial, n, reason}} -> {sent + n, reason}
      {:error, reason} -> {sent, reason}
    end
  end

  defp drain(stream, n) do
    case Quicx.recv(stream, 0) do
      {:ok, data} -> drain(stream, n + byte_size(data))
      other -> {other, n}
    end
  end
end
