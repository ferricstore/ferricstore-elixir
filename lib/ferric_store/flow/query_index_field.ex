defmodule FerricStore.Flow.QueryIndexField do
  @moduledoc """
  One field that an index finds Flows by. Part of a `FerricStore.Flow.QueryIndex`.
  """

  @enforce_keys [:name, :direction, :encoding, :raw]
  defstruct @enforce_keys

  @typedoc """
  A field of an index.

    * `:name` - the field, such as `"partition_key"` or `"updated_at_ms"`.
    * `:direction` - `"asc"` or `"desc"`: which way it is sorted.
    * `:encoding` - `"hashed"` fields find equal values only, `"ordered"` ones also ranges
      and orders.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          name: binary(),
          direction: binary(),
          encoding: binary(),
          raw: map()
        }
end
