defmodule FerricStore.Flow.QueryIndexBuild do
  @moduledoc """
  How far a server got with building an index. Part of a `FerricStore.Flow.QueryIndex`.
  """

  @enforce_keys [
    :scope,
    :phase_counts,
    :current_phases,
    :completed_shards,
    :total_shards,
    :scanned_records,
    :written_entries,
    :written_bytes,
    :raw
  ]
  defstruct @enforce_keys

  @typedoc """
  The progress of a build.

    * `:completed_shards`, `:total_shards` - how many shards are done, and how many there
      are.
    * `:current_phases` - what the shards are doing now; `["done"]` when all are ready.
    * `:phase_counts` - how many shards are in each phase.
    * `:scanned_records` - how many Flows were read for it.
    * `:written_entries`, `:written_bytes` - how much was written.
    * `:scope` - what the numbers are about, as a name of the server.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          scope: binary(),
          phase_counts: %{binary() => non_neg_integer()},
          current_phases: [binary()],
          completed_shards: non_neg_integer(),
          total_shards: pos_integer(),
          scanned_records: non_neg_integer(),
          written_entries: non_neg_integer(),
          written_bytes: non_neg_integer(),
          raw: map()
        }
end
