Code.require_file("echo.exs", __DIR__)

defmodule Quicx.ExampleHandler do
  @behaviour Quicx.Listener
  @impl true
  def handle_connection(conn, _) do
    with {:ok, stream} <- Quicx.accept_stream(conn),
         :ok <- Quicx.Echo.echo_until_eof(stream) do
      # Keep the connection alive until the peer closes or the idle limit passes.
      Quicx.accept_stream(conn, 10_000)
    end
  end
end

[cert, key] = System.argv()

{:ok, _} =
  Supervisor.start_link(
    [
      {Quicx.Listener,
       port: 4433,
       handler: Quicx.ExampleHandler,
       transport: [certfile: cert, keyfile: key, alpn: ["echo/1"]]}
    ],
    strategy: :one_for_one
  )

Process.sleep(:infinity)
