defmodule Quicx.Telemetry do
  @moduledoc """
  Telemetry events emitted by Quicx:

  * `[:quicx, :operation, :stop]` — emitted in the calling process for every
    synchronous `Quicx` call. Measurements contain `:duration` in native time
    units and `:bytes` for successful payload transfers. Metadata contains only
    `:operation` and `:result` atoms.
  * `[:quicx, :listener, :rejected]` — emitted by `Quicx.Listener` when an
    accepted connection is closed because `:max_connections` was reached.
    Measurements contain `%{count: 1}` and metadata contains
    `%{reason: :max_connections}`.
  * `[:quicx, :listener, :stats]` — emitted by `Quicx.Listener` every
    `:stats_interval`. Measurements are the totals from `Quicx.stats/1`:
    `:completed`, `:failed`, `:timed_out`, `:refused` and `:retried` handshakes
    since the listener started, plus `:pending`, and `:connections`, the number of
    handlers running now. Rising `:refused` or `:retried` counts mean the backlog
    is filling up. Metadata contains `:listener`, the
    registered name or else the pid.
  """
  @doc false
  def measure(op, sent_bytes, fun) do
    start = System.monotonic_time()
    result = fun.()
    duration = System.monotonic_time() - start

    {status, n} =
      case result do
        :ok -> {:ok, if(op in [:write, :send_datagram], do: sent_bytes, else: 0)}
        :eof -> {:eof, 0}
        {:ok, b} when is_binary(b) and op in [:recv, :recv_datagram] -> {:ok, byte_size(b)}
        {:ok, _} -> {:ok, 0}
        {:ok, _, _} -> {:ok, 0}
        {:error, {:partial, n, _}} -> {:partial, n}
        {:error, {reason, _}} -> {reason, 0}
        {:error, reason} -> {reason, 0}
      end

    :telemetry.execute([:quicx, :operation, :stop], %{duration: duration, bytes: n}, %{
      operation: op,
      result: status
    })

    result
  end
end
