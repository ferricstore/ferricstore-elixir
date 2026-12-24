defmodule FerricStore.Flow.QueryIndexRetirement do
  @moduledoc """
  How far a server got with removing an old index. Part of a `FerricStore.Flow.QueryIndex`.
  """

  @enforce_keys [
    :status,
    :phase_counts,
    :current_phases,
    :completed_shards,
    :total_shards,
    :deleted_entries,
    :deleted_bytes,
    :rewritten_reverse_rows,
    :raw
  ]
  defstruct @enforce_keys

  @typedoc """
  The progress of a removal. All but `:status` are `nil` for an index that is in use.

    * `:status` - `"not_applicable"` for an index that is in use, else how the removal goes.
    * `:completed_shards`, `:total_shards` - how many shards are done, and how many there
      are.
    * `:current_phases` - what the shards are doing now.
    * `:phase_counts` - how many shards are in each phase.
    * `:deleted_entries`, `:deleted_bytes` - how much was removed.
    * `:rewritten_reverse_rows` - how many Flows had their way back to the index updated.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          status: binary(),
          phase_counts: %{binary() => non_neg_integer()} | nil,
          current_phases: [binary()] | nil,
          completed_shards: non_neg_integer() | nil,
          total_shards: pos_integer() | nil,
          deleted_entries: non_neg_integer() | nil,
          deleted_bytes: non_neg_integer() | nil,
          rewritten_reverse_rows: non_neg_integer() | nil,
          raw: map()
        }
end
