defmodule Quicx.SessionStore do
  @moduledoc """
  Bounded in-memory TLS 1.3 session ticket cache for session resumption and 0-RTT.

  Share a store only across connections that use equivalent certificate
  verification settings. Treat the native resource as opaque.
  """
  @enforce_keys [:resource]
  defstruct @enforce_keys
  @opaque t :: %__MODULE__{}

  defimpl Inspect do
    def inspect(%Quicx.SessionStore{}, _opts), do: "#Quicx.SessionStore<>"
  end
end
