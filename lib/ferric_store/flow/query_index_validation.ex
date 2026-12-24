defmodule FerricStore.Flow.QueryIndexValidation do
  @moduledoc """
  How far a server got with checking an index against the Flows. Part of a
  `FerricStore.Flow.QueryIndex`.
  """

  @enforce_keys [
    :scope,
    :status,
    :phase_counts,
    :current_phases,
    :completed_shards,
    :total_shards,
    :checked_records,
    :checked_entries,
    :mismatches,
    :failure_reason,
    :validated_at_ms,
    :raw
  ]
  defstruct @enforce_keys

  @typedoc """
  The progress and result of a check.

    * `:status` - how the check goes, or how it ended.
    * `:mismatches` - how many entries did not fit their Flow. It should be `0`.
    * `:failure_reason` - why the check failed, or `nil`.
    * `:validated_at_ms` - when it was finished, in milliseconds since 1970, or `nil`.
    * `:checked_records`, `:checked_entries` - how much was looked at.
    * `:completed_shards`, `:total_shards` - how many shards are done, and how many there
      are.
    * `:current_phases` - what the shards are doing now.
    * `:phase_counts` - how many shards are in each phase.
    * `:scope` - what the numbers are about, as a name of the server.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          scope: binary(),
          status: binary(),
          phase_counts: %{binary() => non_neg_integer()},
          current_phases: [binary()],
          completed_shards: non_neg_integer(),
          total_shards: pos_integer(),
          checked_records: non_neg_integer(),
          checked_entries: non_neg_integer(),
          mismatches: non_neg_integer(),
          failure_reason: binary() | nil,
          validated_at_ms: non_neg_integer() | nil,
          raw: map()
        }
end
