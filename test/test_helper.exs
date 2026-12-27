ExUnit.start(exclude: [:interop])
Code.require_file("support/certs.ex", __DIR__)
Code.require_file("support/relay.ex", __DIR__)

Code.require_file(
  Path.join(
    File.cwd!(),
    if(File.dir?("quicx/examples"), do: "quicx/examples/echo.exs", else: "examples/echo.exs")
  )
)

defmodule Quicx.Pair do
  def setup do
    ctx = Quicx.Certs.create()
    ExUnit.Callbacks.on_exit(fn -> File.rm_rf!(ctx.dir) end)
    ctx
  end

  def pair(ctx, opts \\ [], client_opts \\ []) do
    {:ok, e} = Quicx.listen(0, Keyword.merge(ctx.server, opts))
    {:ok, {_, port}} = Quicx.sockname(e)
    parent = self()

    task =
      Task.async(fn ->
        {:ok, s} = Quicx.accept(e)
        :ok = Quicx.controlling_process(s, parent)
        s
      end)

    {:ok, c} = Quicx.connect("localhost", port, Keyword.merge(ctx.client, client_opts))
    {e, c, Task.await(task)}
  end
end
