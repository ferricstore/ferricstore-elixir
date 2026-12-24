defmodule FerricStore.Flow.QueryIndexFormat do
  @moduledoc """
  How an index is stored, as names of formats. Part of a `FerricStore.Flow.QueryIndex`.

  It is of use only to compare two servers, or in a report about a fault.
  """

  @enforce_keys [:query_row, :key, :entry, :reverse, :counter, :raw]
  defstruct [:query_row, :key, :entry, :reverse, :counter, :raw]

  @typedoc """
  The formats of an index.

    * `:query_row` - of the copy of the Flow that queries read.
    * `:key` - of the keys of the index.
    * `:entry` - of its entries.
    * `:reverse` - of the way back from a Flow to its entries.
    * `:counter` - of its exact counts, or `nil` when it has none.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          query_row: binary(),
          key: binary(),
          entry: binary(),
          reverse: binary(),
          counter: binary() | nil,
          raw: map()
        }
end
