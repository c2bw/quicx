defmodule Quicx.OwnershipTest do
  use ExUnit.Case
  import Quicx.Pair

  setup do
    setup()
  end

  # Runs `fun` in a process that forgets its result but stays alive.
  defp forget(fun) do
    parent = self()

    pid =
      spawn(fn ->
        _ = fun.()
        :erlang.garbage_collect()
        send(parent, :forgotten)
        Process.sleep(:infinity)
      end)

    assert_receive :forgotten, 5_000
    pid
  end

  defp port_of(handle) do
    {:ok, {_, port}} = Quicx.sockname(handle)
    port
  end

  test "a shared client endpoint stays open until its owner exits", _ctx do
    parent = self()

    owner =
      forget(fn ->
        {:ok, client} = Quicx.open_client(ip: "127.0.0.1")
        send(parent, {:port, port_of(client)})
      end)

    assert_receive {:port, port}
    open = fn -> :gen_udp.open(port, ip: {127, 0, 0, 1}) end
    assert {:error, :eaddrinuse} = open.()
    Process.exit(owner, :kill)
    assert {:ok, socket} = retry(open, 100)
    :gen_udp.close(socket)
  end

  test "connections that ended leave nothing behind, even without a close", ctx do
    {:ok, e} = Quicx.listen(0, ctx.server)
    port = port_of(e)
    parent = self()

    forget(fn ->
      for _ <- 1..10 do
        {:ok, c} = Quicx.connect("localhost", port, ctx.client)
        send(parent, {:port, port_of(c)})
      end
    end)

    ports =
      for _ <- 1..10 do
        assert_receive {:port, port}
        port
      end

    assert Enum.all?(ports, &(:gen_udp.open(&1) == {:error, :eaddrinuse}))
    :ok = Quicx.close(e)

    for port <- ports do
      assert {:ok, socket} = retry(fn -> :gen_udp.open(port) end, 200)
      :gen_udp.close(socket)
    end
  end

  test "both ends export the same keying material", ctx do
    {e, c, s} = pair(ctx)
    assert {:ok, key} = Quicx.export_keying_material(c, "EXPORTER-test", "context", 32)
    assert byte_size(key) == 32
    assert {:ok, ^key} = Quicx.export_keying_material(s, "EXPORTER-test", "context", 32)

    for {label, context, size} <- [
          {"EXPORTER-other", "context", 32},
          {"EXPORTER-test", "", 32},
          {"EXPORTER-test", "context", 33}
        ] do
      assert {:ok, other} = Quicx.export_keying_material(c, label, context, size)
      assert {:ok, ^other} = Quicx.export_keying_material(s, label, context, size)
      assert byte_size(other) == size
      assert binary_part(other, 0, 32) != key
    end

    # The most that SHA-256 can provide.
    assert {:ok, long} = Quicx.export_keying_material(c, "x", "", 8_160)
    assert byte_size(long) == 8_160

    for {label, context, size} <- [
          {"", "", 32},
          {String.duplicate("x", 250), "", 32},
          {"x", :context, 32},
          {"x", String.duplicate("x", 65_536), 32},
          {"x", "", 0},
          {"x", "", 8_161},
          {:x, "", 32}
        ] do
      assert {:error, :invalid_options} = Quicx.export_keying_material(c, label, context, size)
    end

    assert {:error, :invalid_handle} = Quicx.export_keying_material(e, "x", "", 32)
    :ok = Quicx.close(c)
    assert {:error, :closed} = Quicx.export_keying_material(c, "x", "", 32)
    assert {:ok, _} = Quicx.wait_closed(s)
    assert {:error, {:peer_closed, 0}} = Quicx.export_keying_material(s, "x", "", 32)
    :ok = Quicx.close(e)
  end

  test "exporting keys on a 0-RTT connection waits for the handshake", ctx do
    {:ok, e} = Quicx.listen(0, ctx.server ++ [early_data: true])
    {:ok, store} = Quicx.new_session_store()
    opts = ctx.client ++ [session_store: store]
    {:ok, warm} = Quicx.connect("localhost", port_of(e), opts)
    {:ok, first} = Quicx.accept(e)
    {:ok, stream} = Quicx.open_stream(first, :uni)
    :ok = Quicx.send(stream, "ticket", fin: true)
    :ok = Quicx.wait_delivered(stream)
    :ok = Quicx.close(warm)

    {:ok, c, true} = Quicx.connect_0rtt("localhost", port_of(e), opts)
    assert {:ok, key} = Quicx.export_keying_material(c, "x", "", 32)
    {:ok, s} = Quicx.accept_0rtt(e)
    assert {:ok, ^key} = Quicx.export_keying_material(s, "x", "", 32)
    for h <- [c, e], do: :ok = Quicx.close(h)
  end

  defp retry(fun, tries) do
    case fun.() do
      :ok ->
        :ok

      {:ok, _} = result ->
        result

      _ when tries > 0 ->
        Process.sleep(20)
        retry(fun, tries - 1)

      other ->
        other
    end
  end
end
