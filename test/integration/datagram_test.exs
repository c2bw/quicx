defmodule Quicx.DatagramTest do
  use ExUnit.Case
  import Quicx.Pair

  setup_all do
    setup()
  end

  test "mixed datagrams, control and media", ctx do
    {_e, c, s} = pair(ctx)
    {:ok, n} = Quicx.max_datagram_size(c)
    assert n > 1000
    assert {:error, :too_large} = Quicx.send_datagram(c, :binary.copy("x", 65535))
    :ok = Quicx.setopts(s, active: :once)
    assert {:error, :busy} = Quicx.recv_datagram(s)

    for dir <- [:bidi, :uni, :uni] do
      {:ok, a} = Quicx.open_stream(c, dir)
      :ok = Quicx.send(a, "hello")
      {:ok, b} = Quicx.accept_stream(s)
      assert {:ok, "hello"} = Quicx.recv(b, 0)

      if dir == :bidi do
        :ok = Quicx.send(b, "ok")
        assert {:ok, "ok"} = Quicx.recv(a, 0)
        # An unreferenced stream is reset, so use it once more.
        :ok = Quicx.finish(b)
      end
    end

    :ok = Quicx.send_datagram(c, <<0, 255>>)
    assert_receive {:quicx, ^s, {:datagram, <<0, 255>>}}, 1000
    assert_receive {:quicx, ^s, :passive}, 1000
    :ok = Quicx.send_datagram(s, ["a", ?b, ["c"]])
    assert {:ok, "abc"} = Quicx.recv_datagram(c)
    assert {:error, :too_large} = Quicx.send_datagram(c, [:binary.copy("x", 65_536)])
    assert {:error, :invalid_options} = Quicx.send_datagram(c, [:bad])

    assert {:ok,
            %{
              datagrams_received: 1,
              datagrams_sent: 1,
              udp_tx_bytes: tx,
              rtt_us: rtt,
              cwnd_bytes: cwnd
            }} = Quicx.stats(c)

    assert tx > 3 and rtt > 0 and cwnd > 0
  end

  test "disabled peer and local saturation", ctx do
    {_e, c, s} = pair(ctx, datagrams: false)
    assert {:error, :unsupported} = Quicx.send_datagram(c, "hello")
    assert {:error, :disabled} = Quicx.recv_datagram(s)
    assert {:error, :disabled} = Quicx.max_datagram_size(s)
    {_e, c, peer} = pair(ctx, [], datagram_buffer: 64)
    assert {:error, :queue_full} = Quicx.send_datagram(c, :binary.copy("x", 100))
    assert {:ok, %{datagram_queue_full: 1}} = Quicx.stats(c)
    :ok = Quicx.close(peer)
  end
end
