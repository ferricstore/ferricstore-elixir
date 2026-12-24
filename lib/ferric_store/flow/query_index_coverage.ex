defmodule FerricStore.Flow.QueryIndexCoverage do
  @moduledoc """
  How much of the data an index holds. Part of a `FerricStore.Flow.QueryIndex`.
  """

  @enforce_keys [:complete_shards, :total_shards, :validation, :raw]
  defstruct @enforce_keys

  @typedoc """
  The coverage of an index.

    * `:complete_shards`, `:total_shards` - how many shards are in it completely, and how
      many there are. It is complete when both are the same.
    * `:validation` - whether that was checked, as a name of the server.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          complete_shards: non_neg_integer(),
          total_shards: pos_integer(),
          validation: binary(),
          raw: map()
        }
end
