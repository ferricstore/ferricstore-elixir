defmodule FerricStore.Flow.QueryExplainCapabilities do
  @moduledoc """
  What a query needs of the server beyond plain reading, and whether the server has it. Part
  of a `FerricStore.Flow.QueryExplainResult`.
  """

  @enforce_keys [:requested, :available, :missing, :raw]
  defstruct [:requested, :available, :missing, :raw]

  @typedoc """
  Three lists of names.

    * `:requested` - what the query needs.
    * `:available` - which of them this server has.
    * `:missing` - which it does not have. Not empty means that the query is refused.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          requested: [binary()],
          available: [binary()],
          missing: [binary()],
          raw: map()
        }
end
