defmodule Quicx.StopTest do
  use ExUnit.Case, async: true
  import Quicx.Pair

  setup_all do
    setup()
  end

  defp streams(c, s) do
    {:ok, a} = Quicx.open_stream(c, :bidi)
    :ok = Quicx.send(a, "query")
    {:ok, b} = Quicx.accept_stream(s)
    {a, b}
  end

  defp close(handles), do: Enum.each(handles, &(:ok = Quicx.close(&1)))

  test "reports a stop that arrives after everything was delivered", ctx do
    for opts <- [[], [padding: 1200], [qlog: Path.join(ctx.dir, "qlog")]] do
      {e, c, s} = pair(ctx, opts, opts)
      {a, b} = streams(c, s)
      :ok = Quicx.setopts(a, notify_stop: true)
      :ok = Quicx.finish(a)
      :ok = Quicx.wait_delivered(a, 2_000)
      refute_receive {:quicx, ^a, _}, 20

      :ok = Quicx.stop_sending(b, 3)
      assert_receive {:quicx, ^a, {:stopped, 3}}, 2_000

      # The other direction carries on, and works as usual.
      :ok = Quicx.setopts(b, notify_stop: true)
      :ok = Quicx.send(b, "response", fin: true)
      assert {:ok, "response"} = Quicx.Echo.read_until_eof(a)
      refute_receive {:quicx, _, _}, 20
      close([c, s, e])
    end
  end

  test "reports a stop before and during a write", ctx do
    {e, c, s} = pair(ctx, stream_window: 1024)
    {a, b} = streams(c, s)
    :ok = Quicx.setopts(a, notify_stop: true)
    {:ok, ref} = Quicx.send_async(a, :binary.copy("x", 100_000))
    {idle, idle_b} = streams(c, s)
    :ok = Quicx.setopts(idle, notify_stop: true)
    :ok = Quicx.stop_sending(b, 7)
    :ok = Quicx.stop_sending(idle_b, 8)
    assert_receive {:quicx, ^a, {:stopped, 7}}, 2_000
    assert_receive {:quicx, ^idle, {:stopped, 8}}, 2_000
    assert_receive {:quicx_reply, ^ref, {:error, reason}}, 2_000
    # The stop can win the race against the first bytes.
    assert reason == {:stopped, 7} or match?({:partial, _, {:stopped, 7}}, reason)

    # Arming after the stop still reports it, once per request.
    :ok = Quicx.setopts(idle, notify_stop: true)
    assert_receive {:quicx, ^idle, {:stopped, 8}}, 2_000
    refute_receive {:quicx, _, _}, 20
    close([c, s, e])
  end

  test "reports each stream's own code among other traffic", ctx do
    {e, c, s} = pair(ctx)

    pairs =
      for code <- 0..63 do
        {a, b} = streams(c, s)
        :ok = Quicx.setopts(a, notify_stop: true)
        :ok = Quicx.finish(a)
        {a, b, code * 1_000_003}
      end

    for {a, _, _} <- pairs, do: :ok = Quicx.wait_delivered(a, 2_000)

    for {_, b, code} <- pairs do
      :ok = Quicx.send_datagram(s, "noise")
      :ok = Quicx.send(b, "more")
      :ok = Quicx.stop_sending(b, code)
    end

    for {a, _, code} <- pairs, do: assert_receive({:quicx, ^a, {:stopped, ^code}}, 2_000)
    close([c, s, e])
  end

  test "can be turned off, and follows the rules of other notifications", ctx do
    {e, c, s} = pair(ctx)
    {a, b} = streams(c, s)
    :ok = Quicx.setopts(a, notify_stop: true)
    :ok = Quicx.setopts(a, notify_stop: true)
    assert {:error, :busy} = Quicx.controlling_process(a, self())

    assert {:error, :not_owner} =
             Task.await(Task.async(Quicx, :setopts, [a, [notify_stop: true]]))

    :ok = Quicx.setopts(a, notify_stop: false)
    :ok = Quicx.controlling_process(a, self())
    :ok = Quicx.finish(a)
    :ok = Quicx.wait_delivered(a, 2_000)
    :ok = Quicx.stop_sending(b, 1)
    refute_receive {:quicx, _, _}, 50

    {:ok, uni} = Quicx.open_stream(c, :uni)
    :ok = Quicx.send(uni, "x")
    {:ok, receiver} = Quicx.accept_stream(s)
    assert {:error, :wrong_direction} = Quicx.setopts(receiver, notify_stop: true)
    assert {:error, :invalid_options} = Quicx.setopts(c, notify_stop: true)
    assert {:error, :invalid_options} = Quicx.setopts(uni, notify_stop: 1)

    # Closing either side ends it without a message.
    :ok = Quicx.setopts(uni, notify_stop: true)
    :ok = Quicx.close(s)
    {:ok, _} = Quicx.wait_closed(c, 2_000)
    refute_receive {:quicx, _, _}, 50
    close([c, e])
  end

  test "works on early data", ctx do
    {:ok, store} = Quicx.new_session_store()
    {:ok, e} = Quicx.listen(0, ctx.server ++ [early_data: true])
    {:ok, {_, port}} = Quicx.sockname(e)
    client = ctx.client ++ [session_store: store]

    for early <- [false, true] do
      accept = Task.async(fn -> accept_early(e) end)
      {:ok, c, ^early} = Quicx.connect_0rtt("localhost", port, client)
      {:ok, a} = Quicx.open_stream(c, :bidi)
      :ok = Quicx.setopts(a, notify_stop: true)
      :ok = Quicx.send(a, "query", fin: true)
      :ok = Quicx.wait_delivered(a, 2_000)
      send(accept.pid, :stop)
      assert_receive {:quicx, ^a, {:stopped, 5}}, 2_000
      {:ok, "ticket"} = Quicx.Echo.read_until_eof(a)
      :ok = Quicx.close(c)
      Task.await(accept)
    end

    close([e])
  end

  defp accept_early(e) do
    {:ok, s} = Quicx.accept_0rtt(e, 5_000)
    {:ok, b} = Quicx.accept_stream(s)
    receive do: (:stop -> :ok)
    :ok = Quicx.stop_sending(b, 5)
    :ok = Quicx.send(b, "ticket", fin: true)
    {:ok, _} = Quicx.wait_closed(s, 5_000)
  end
end
