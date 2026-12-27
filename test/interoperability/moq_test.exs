defmodule Quicx.MoQTest do
  use ExUnit.Case
  @moduletag :interop

  # Raw MoQ Lite draft-02. Keep this fixed-profile consumer out of the library.
  @version <<3::2, 0xFF0DAD02::62>>
  test "subscribes to a real moq-lite broadcast and drains two media frames" do
    ctx = Quicx.Pair.setup()
    executable = Path.join(__DIR__, "moq/target/debug/quicx-moq-peer")

    port =
      Port.open({:spawn_executable, executable}, [
        :binary,
        :exit_status,
        {:line, 128},
        args: [ctx.dir]
      ])

    assert_receive {^port, {:data, {:eol, line}}}, 5000
    opts = Keyword.merge(ctx.client, alpn: ["moql"], chunk_size: 127)
    {:ok, c} = Quicx.connect("localhost", String.to_integer(line), opts)

    try do
      {:ok, session} = Quicx.open_stream(c, :bidi)
      # SESSION, body length, one version and no parameters.
      :ok = Quicx.send(session, <<0, 10, 1, @version::binary, 0>>)
      assert <<9, @version::binary, 0>> == read(session, 10)
      {:ok, sub} = Quicx.open_stream(c, :bidi)
      body = <<7, 4, "room", 5, "video", 1>>
      :ok = Quicx.send(sub, <<2, byte_size(body), body::binary>>)
      assert <<0>> == read(sub, 1)
      {:ok, %{direction: :uni, initiator: :server} = stream} = Quicx.accept_stream(c)
      # GROUP, header length, subscription id and sequence number.
      assert <<0, 2, 7, 0>> == read(stream, 4)
      assert <<3, 0, 255, 1>> == read(stream, 4)
      assert <<1::2, 4096::14>> == read(stream, 2)
      assert :binary.copy(<<42>>, 4096) == read(stream, 4096)
      assert :eof = Quicx.recv(stream, 0)
      assert {:ok, _} = Quicx.sockname(session)
      assert {:ok, _} = Quicx.sockname(sub)
    after
      Quicx.close(c)
    end

    assert_receive {^port, {:exit_status, 0}}, 3000
  end

  defp read(_, 0), do: ""

  defp read(s, n) do
    {:ok, b} = Quicx.recv(s, n, 2000)
    b <> read(s, n - byte_size(b))
  end
end
