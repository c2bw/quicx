defmodule Quicx.QlogTest do
  use ExUnit.Case

  setup_all do
    Quicx.Pair.setup()
  end

  setup ctx do
    base = Path.join(ctx.dir, "qlog-#{System.unique_integer([:positive])}")
    {:ok, server: Path.join(base, "server"), client: Path.join(base, "client"), tls: ctx}
  end

  for early_data <- [false, true] do
    test "each connection gets its own log on both sides (early_data: #{early_data})", ctx do
      server = ctx.tls.server ++ [qlog: ctx.server, early_data: unquote(early_data)]
      {:ok, e} = Quicx.listen(0, server)
      {:ok, {_, port}} = Quicx.sockname(e)

      for _ <- 1..2, do: exchange(e, port, ctx.tls.client ++ [qlog: ctx.client], "hello")

      for {dir, role} <- [{ctx.server, "server"}, {ctx.client, "client"}] do
        logs = await_logs(dir, 2, &has_events?(&1, ~w(packet_sent packet_received)))
        assert Enum.all?(logs, fn {path, _} -> Path.basename(path) =~ role end)

        for {_, [header | events]} <- logs do
          assert header["qlog_version"] == "0.3"
          assert header["title"] =~ role
          # Every connection sends exactly one first packet.
          assert Enum.count(events, &first_packet?/1) == 1
        end
      end

      :ok = Quicx.close(e)
    end
  end

  test "a log stops at its size limit and stays readable", ctx do
    {:ok, e} = Quicx.listen(0, ctx.tls.server)
    {:ok, {_, port}} = Quicx.sockname(e)
    opts = ctx.tls.client ++ [qlog: ctx.client, qlog_max_bytes: 4_096]
    exchange(e, port, opts, :binary.copy("a", 500_000))

    # Full means the next record would not have fitted.
    full? = fn path, _ -> File.stat!(path).size > 3_500 end
    [{path, records}] = await_logs(ctx.client, 1, full?)
    Process.sleep(100)
    assert File.stat!(path).size <= 4_096
    assert length(records) > 2
    :ok = Quicx.close(e)
  end

  test "no new logs start once the directory is full", ctx do
    opts = ctx.tls.server ++ [qlog: ctx.server, qlog_max_files: 2]
    {:ok, e} = Quicx.listen(0, opts)
    {:ok, {_, port}} = Quicx.sockname(e)
    # Connections must keep working after logging stops.
    for _ <- 1..5, do: exchange(e, port, ctx.tls.client, "hello")
    await_logs(ctx.server, 2, fn _, _ -> true end)
    Process.sleep(200)
    assert length(File.ls!(ctx.server)) == 2
    :ok = Quicx.close(e)
  end

  test "an unusable directory and bad limits are rejected up front", ctx do
    file = Path.join(ctx.tls.dir, "not-a-directory")
    File.write!(file, "")
    assert {:error, :qlog} = Quicx.listen(0, ctx.tls.server ++ [qlog: file])
    assert {:error, :qlog} = Quicx.connect("localhost", 9, ctx.tls.client ++ [qlog: file])

    # Exists, but nobody can create files in it, not even root.
    assert {:error, :qlog} = Quicx.listen(0, ctx.tls.server ++ [qlog: "/proc"])

    for bad <- [
          [qlog: true],
          [qlog: ""],
          [qlog: ctx.server, qlog_max_bytes: 1_023],
          [qlog: ctx.server, qlog_max_files: 0]
        ] do
      assert {:error, :invalid_options} = Quicx.listen(0, ctx.tls.server ++ bad)
    end
  end

  defp exchange(endpoint, port, client_opts, data) do
    parent = self()

    server =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(endpoint)
        {:ok, stream} = Quicx.accept_stream(s)
        {:ok, received} = Quicx.Echo.read_until_eof(stream)
        send(parent, :received)
        Quicx.wait_closed(s, 5_000)
        received
      end)

    {:ok, c} = Quicx.connect("localhost", port, client_opts)
    {:ok, stream} = Quicx.open_stream(c, :uni)
    :ok = Quicx.send(stream, data, fin: true)
    assert_receive :received, 5_000
    :ok = Quicx.close(c)
    assert Task.await(server) == data
  end

  defp first_packet?(%{"name" => "transport:packet_sent", "data" => %{"header" => header}}),
    do: header["packet_type"] == "initial" and header["packet_number"] == 0

  defp first_packet?(_), do: false

  defp has_events?({_path, records}, names),
    do: Enum.all?(names, fn name -> Enum.any?(records, &(&1["name"] == "transport:#{name}")) end)

  # Logs are written in the background.
  defp await_logs(dir, count, ready?, tries \\ 200) do
    ready? = if is_function(ready?, 2), do: fn {p, r} -> ready?.(p, r) end, else: ready?
    logs = for path <- Path.wildcard(dir <> "/*.sqlog"), do: {path, records(path)}

    cond do
      length(logs) == count and Enum.all?(logs, ready?) -> logs
      tries == 0 -> flunk("incomplete logs: #{inspect(logs, limit: 20)}")
      true -> Process.sleep(10) && await_logs(dir, count, ready?, tries - 1)
    end
  end

  # Every record of a JSON text sequence must parse, including the last one.
  defp records(path) do
    for record <- path |> File.read!() |> String.split(<<0x1E>>, trim: true) do
      assert String.ends_with?(record, "\n")
      :json.decode(record)
    end
  end
end
