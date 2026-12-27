# Build Quicx with MIX_ENV=prod QUICX_BUILD=true mix compile first.
Mix.install([{:quicer, "0.4.12"}])
for dir <- Path.wildcard("_build/prod/lib/*/ebin"), do: Code.prepend_path(Path.expand(dir))
{:ok, _} = Application.ensure_all_started(:quicx)
Code.require_file("../test/support/certs.ex", __DIR__)
Code.require_file("../examples/echo.exs", __DIR__)

defmodule EchoHandler do
  @behaviour Quicx.Listener
  @impl true
  def handle_connection(conn, _) do
    {:ok, s} = Quicx.accept_stream(conn)
    Quicx.Echo.echo_until_eof(s)
  end
end

defmodule Compare do
  def run(name, port, opts) do
    {connection, roundtrip, close} =
      case name do
        :quicx ->
          {:ok, c} = Quicx.connect("localhost", port, opts)
          {:ok, s} = Quicx.open_stream(c, :bidi)

          {c,
           fn b ->
             :ok = Quicx.send(s, b)
             {:ok, ^b} = Quicx.recv(s, 64)
           end, &Quicx.close/1}

        :quicer ->
          {:ok, c} =
            :quicer.connect(
              ~c"localhost",
              port,
              [
                alpn: [~c"echo/1"],
                verify: :verify_peer,
                cacertfile: String.to_charlist(opts[:cacertfile])
              ],
              5000
            )

          {:ok, s} = :quicer.start_stream(c, active: false)

          {c,
           fn b ->
             {:ok, 64} = :quicer.send(s, b)
             {:ok, ^b} = :quicer.recv(s, 64)
           end, &:quicer.close_connection/1}
      end

    try do
      payload = :binary.copy("q", 64)
      for _ <- 1..100, do: roundtrip.(payload)
      times = for _ <- 1..1000, do: elem(:timer.tc(roundtrip, [payload]), 0)
      sorted = Enum.sort(times)
      IO.inspect(%{client: name, p50_us: Enum.at(sorted, 499), p99_us: Enum.at(sorted, 989)})
    after
      close.(connection)
    end
  end
end

ctx = Quicx.Certs.create()

try do
  {:ok, listener} =
    Quicx.Listener.start_link(port: 0, handler: EchoHandler, transport: ctx.server)

  {:ok, {_, port}} = Quicx.Listener.sockname(listener)
  for client <- [:quicx, :quicer, :quicer, :quicx], do: Compare.run(client, port, ctx.client)
  GenServer.stop(listener)
after
  File.rm_rf!(ctx.dir)
end
