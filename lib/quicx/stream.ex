defmodule Quicx.Stream do
  @moduledoc """
  A stream's `id` is the wire stream ID within this connection. The `direction`
  is `:uni` or `:bidi` and `initiator` is `:client` or `:server`. Only the
  initiator can write to a unidirectional stream. Treat the resource as opaque.
  """
  @enforce_keys [:resource, :id, :direction, :initiator]
  defstruct @enforce_keys

  @type t :: %__MODULE__{
          resource: reference(),
          id: non_neg_integer(),
          direction: :uni | :bidi,
          initiator: :client | :server
        }

  defimpl Inspect do
    def inspect(%Quicx.Stream{id: id, direction: dir, initiator: init}, _opts) do
      "#Quicx.Stream<id: #{id}, direction: #{inspect(dir)}, initiator: #{inspect(init)}>"
    end
  end
end
