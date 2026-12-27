defmodule Quicx.InteropTest do
  use ExUnit.Case
  @moduletag :interop
  defp peer(role, dir, port) do
    python =
      System.get_env("QUICX_PYTHON", Path.expand("tmp/venv/bin/python"))
      |> System.find_executable()

    Port.open({:spawn_executable, python}, [
      :binary,
      :exit_status,
      {:line, 1024},
      args: [Path.join(__DIR__, "peer.py"), role, dir, to_string(port)]
    ])
  end

  test "Elixir client to aioquic" do
    ctx = Quicx.Pair.setup()
    p = peer("server", ctx.dir, 0)
    assert_receive {^p, {:data, {:eol, line}}}, 5000
    {:ok, c} = Quicx.connect("localhost", String.to_integer(line), ctx.client)
    {:ok, s} = Quicx.open_stream(c, :bidi)
    :ok = Quicx.send(s, "hello")
    :ok = Quicx.finish(s)
    assert {:ok, "hello"} = Quicx.Echo.read_until_eof(s)
    :ok = Quicx.send_datagram(c, "hi")
    assert {:ok, "hi"} = Quicx.recv_datagram(c)
    :ok = Quicx.close(c)
    Port.command(p, "done\n")
    assert_receive {^p, {:exit_status, 0}}, 3000
  end

  test "aioquic client to Elixir" do
    ctx = Quicx.Pair.setup()
    {:ok, e} = Quicx.listen(0, ctx.server)
    {:ok, {_, port}} = Quicx.sockname(e)
    p = peer("client", ctx.dir, port)
    {:ok, c} = Quicx.accept(e)
    assert {:ok, "echo/1"} = Quicx.negotiated_protocol(c)
    {:ok, s} = Quicx.accept_stream(c)
    :ok = Quicx.Echo.echo_until_eof(s)
    assert {:ok, "dgram"} = Quicx.recv_datagram(c)
    :ok = Quicx.send_datagram(c, "dgram")
    assert_receive {^p, {:data, {:eol, "passed"}}}, 3000
    assert_receive {^p, {:exit_status, 0}}, 3000
    Quicx.close(e)
  end
end
