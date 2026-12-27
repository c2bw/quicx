defmodule Quicx.Endpoint do
  @moduledoc "Monitored QUIC Endpoint handle. Treat the native resource as opaque."
  @enforce_keys [:resource]
  defstruct @enforce_keys
  @opaque t :: %__MODULE__{}

  defimpl Inspect do
    def inspect(%Quicx.Endpoint{}, _opts), do: "#Quicx.Endpoint<>"
  end
end
