defmodule FerricStore.Flow.QueryIndexStatus do
  @moduledoc """
  The indexes that a server answers queries from. `FerricStore.Flow.query_indexes/3` returns
  it.

  After an upgrade it shows whether new indexes are complete: every index should have
  `queryable: true`.

      status = FerricStore.Flow.query_indexes(client)
      Enum.all?(status.indexes, & &1.queryable)
  """

  alias FerricStore.Flow.{QueryIndex, QueryIndexServices}

  @enforce_keys [
    :contract_version,
    :observed_at_ms,
    :statistics_max_age_ms,
    :registry,
    :services,
    :indexes,
    :raw
  ]
  defstruct [
    :contract_version,
    :observed_at_ms,
    :statistics_max_age_ms,
    :registry,
    :services,
    :indexes,
    :raw
  ]

  @typedoc """
  The indexes, and the services that keep them.

    * `:indexes` - a `FerricStore.Flow.QueryIndex` for each.
    * `:services` - a `FerricStore.Flow.QueryIndexServices`: whether all parts run.
    * `:registry` - the version of the list of indexes, as
      `%{catalog_version: number, epoch: number}`. It goes up when the list changes.
    * `:observed_at_ms` - when the server looked, in milliseconds since 1970.
    * `:statistics_max_age_ms` - after how many milliseconds statistics count as old.
    * `:contract_version` - the version of this format.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          contract_version: binary(),
          observed_at_ms: non_neg_integer(),
          statistics_max_age_ms: non_neg_integer(),
          registry: map(),
          services: QueryIndexServices.t(),
          indexes: [QueryIndex.t()],
          raw: map()
        }
end
