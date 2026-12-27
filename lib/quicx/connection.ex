defmodule Quicx.Connection do
  @moduledoc "Monitored QUIC Connection handle. Treat the native resource as opaque."
  @enforce_keys [:resource]
  defstruct @enforce_keys
  @opaque t :: %__MODULE__{}

  defimpl Inspect do
    def inspect(%Quicx.Connection{}, _opts), do: "#Quicx.Connection<>"
  end
end
