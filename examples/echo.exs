defmodule Quicx.Echo do
  def echo_until_eof(s) do
    case Quicx.recv(s, 0) do
      {:ok, bytes} -> with :ok <- Quicx.send(s, bytes), do: echo_until_eof(s)
      :eof -> Quicx.finish(s)
      error -> error
    end
  end

  def read_until_eof(s, cap \\ 4_194_304, timeout \\ 5000),
    do: read(s, cap, System.monotonic_time(:millisecond) + timeout, [])

  defp read(s, left, deadline, acc) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {:error, :timeout}
    else
      case Quicx.recv(s, 0, remaining) do
        {:ok, chunk} when byte_size(chunk) <= left ->
          read(s, left - byte_size(chunk), deadline, [chunk | acc])

        {:ok, _} ->
          {:error, :too_large}

        :eof ->
          {:ok, IO.iodata_to_binary(Enum.reverse(acc))}

        error ->
          error
      end
    end
  end

  defp read_exact(_, 0, acc), do: {:ok, IO.iodata_to_binary(Enum.reverse(acc))}

  defp read_exact(s, left, acc) do
    with {:ok, b} <- Quicx.recv(s, left), do: read_exact(s, left - byte_size(b), [b | acc])
  end

  def run(server, client, payload \\ "Hello QUIC!") do
    {:ok, e} = Quicx.listen(0, server)

    try do
      {:ok, {_, port}} = Quicx.sockname(e)

      server_task =
        Task.async(fn ->
          {:ok, c} = Quicx.accept(e)

          try do
            {:ok, s} = Quicx.accept_stream(c)
            :ok = echo_until_eof(s)

            receive do
              :received -> :ok
            after
              6000 -> :timeout
            end
          after
            Quicx.close(c)
          end
        end)

      try do
        {:ok, c} = Quicx.connect("localhost", port, client)

        try do
          {:ok, s} = Quicx.open_stream(c, :bidi)
          {:ok, ref} = Quicx.send_async(s, payload)
          {:ok, ^payload} = read_exact(s, byte_size(payload), [])

          receive do
            {:quicx_reply, ^ref, :ok} -> :ok
            {:quicx_reply, ^ref, error} -> raise inspect(error)
          after
            6000 -> raise "write timeout"
          end

          :ok = Quicx.finish(s)
          {:ok, ""} = read_until_eof(s)
          send(server_task.pid, :received)
          :ok = Task.await(server_task)
        after
          Quicx.close(c)
        end
      after
        if Process.alive?(server_task.pid), do: Task.shutdown(server_task, :brutal_kill)
      end
    after
      Quicx.close(e)
    end
  end
end
