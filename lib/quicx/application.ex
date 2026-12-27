defmodule Quicx.Application do
  @moduledoc false
  use Application

  @impl true
  def start(_, _) do
    workers = Application.get_env(:quicx, :workers, 4)
    blocking = Application.get_env(:quicx, :max_blocking_threads, 8)
    lookups = Application.get_env(:quicx, :max_dns_lookups, 32)

    with true <- workers in 1..256 and blocking in 1..512 and lookups in 1..512,
         :ok <- Quicx.Native.start(workers, blocking, lookups) do
      Supervisor.start_link([], strategy: :one_for_one, name: Quicx.Supervisor)
    else
      false -> {:error, :invalid_options}
      reason -> {:error, reason}
    end
  end

  @impl true
  def stop(_), do: Quicx.Native.shutdown()
end
