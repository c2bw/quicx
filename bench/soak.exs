Code.require_file("../test/support/certs.ex", __DIR__)
Code.require_file("../examples/echo.exs", __DIR__)

defmodule Quicx.Soak do
  def run(seconds) when seconds > 0 do
    ctx = Quicx.Certs.create()

    try do
      loop(ctx, System.monotonic_time(:second) + seconds, 0)
    after
      File.rm_rf!(ctx.dir)
    end
  end

  defp loop(ctx, deadline, count) do
    if rem(count, 100) == 0 do
      IO.inspect(%{
        connections: count,
        beam_bytes: :erlang.memory(:total),
        run_queue: :erlang.statistics(:run_queue)
      })
    end

    if System.monotonic_time(:second) < deadline do
      size = if rem(count, 100) == 0, do: 1_048_576, else: 64
      :ok = Quicx.Echo.run(ctx.server, ctx.client, :crypto.strong_rand_bytes(size))
      Process.sleep(100)
      loop(ctx, deadline, count + 1)
    else
      IO.puts("Completed #{count} verified echoes")
    end
  end
end

[seconds] = System.argv()
Quicx.Soak.run(String.to_integer(seconds))
