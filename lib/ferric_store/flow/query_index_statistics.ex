defmodule FerricStore.Flow.QueryIndexStatistics do
  @moduledoc """
  How fresh the numbers are that query plans rest on. Part of a `FerricStore.Flow.QueryIndex`.

  Old numbers give slower plans, never wrong answers.
  """

  @enforce_keys [
    :status,
    :samples,
    :fresh_samples,
    :stale_samples,
    :future_samples,
    :oldest_collected_at_ms,
    :newest_collected_at_ms,
    :oldest_age_ms,
    :newest_age_ms,
    :raw
  ]
  defstruct @enforce_keys

  @typedoc """
  The samples of an index.

    * `:status` - `"fresh"` when the numbers are recent enough.
    * `:samples` - how many samples there are.
    * `:fresh_samples`, `:stale_samples` - how many of them are recent, and how many are
      older than `statistics_max_age_ms`.
    * `:future_samples` - how many carry a time that has not come yet: the clocks of the
      machines differ.
    * `:oldest_collected_at_ms`, `:newest_collected_at_ms` - when the oldest and the newest
      were taken, in milliseconds since 1970, or `nil`.
    * `:oldest_age_ms`, `:newest_age_ms` - how old they are, in milliseconds, or `nil`.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          status: binary(),
          samples: non_neg_integer(),
          fresh_samples: non_neg_integer(),
          stale_samples: non_neg_integer(),
          future_samples: non_neg_integer(),
          oldest_collected_at_ms: non_neg_integer() | nil,
          newest_collected_at_ms: non_neg_integer() | nil,
          oldest_age_ms: non_neg_integer() | nil,
          newest_age_ms: non_neg_integer() | nil,
          raw: map()
        }
end
