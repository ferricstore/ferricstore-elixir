defmodule FerricStore.Flow.QueryIndex do
  @moduledoc """
  One index that queries can use. Part of a `FerricStore.Flow.QueryIndexStatus`.

  For most purposes `:id`, `:fields` and `:queryable` are enough. The rest is for operators
  who watch an index being built or removed.
  """

  alias FerricStore.Flow.{
    QueryIndexBuild,
    QueryIndexCoverage,
    QueryIndexField,
    QueryIndexFormat,
    QueryIndexRetirement,
    QueryIndexStatistics,
    QueryIndexValidation
  }

  @enforce_keys [
    :id,
    :version,
    :build_id,
    :source,
    :state,
    :queryable,
    :fields,
    :workloads,
    :count_prefixes,
    :covering_fields,
    :format,
    :coverage,
    :build,
    :validation,
    :retirement,
    :statistics,
    :raw
  ]
  defstruct @enforce_keys

  @typedoc """
  An index.

    * `:id` - its name.
    * `:queryable` - whether queries use it now.
    * `:state` - where it is in its life; `"active"` when it is in use.
    * `:fields` - what it finds Flows by, in order, as `FerricStore.Flow.QueryIndexField`s. A
      query uses it when it names the first ones.
    * `:source` - what it lists: `"runs"` are Flows.
    * `:version`, `:build_id` - which generation of the index this is.
    * `:covering_fields` - fields that it can return without reading the Flow.
    * `:count_prefixes` - for how many leading fields it has exact counts.
    * `:workloads` - names of the kinds of query it is there for.
    * `:coverage` - a `FerricStore.Flow.QueryIndexCoverage`: how much of the data is in it.
    * `:build` - a `FerricStore.Flow.QueryIndexBuild`: how far building it got.
    * `:validation` - a `FerricStore.Flow.QueryIndexValidation`: how far checking it got.
    * `:retirement` - a `FerricStore.Flow.QueryIndexRetirement`: how far removing it got.
    * `:statistics` - a `FerricStore.Flow.QueryIndexStatistics`: how fresh its numbers are.
    * `:format` - a `FerricStore.Flow.QueryIndexFormat`: how it is stored.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          id: binary(),
          version: pos_integer(),
          build_id: binary(),
          source: binary(),
          state: binary(),
          queryable: boolean(),
          fields: [QueryIndexField.t()],
          workloads: [binary()],
          count_prefixes: [pos_integer()],
          covering_fields: [binary()],
          format: QueryIndexFormat.t(),
          coverage: QueryIndexCoverage.t(),
          build: QueryIndexBuild.t(),
          validation: QueryIndexValidation.t(),
          retirement: QueryIndexRetirement.t(),
          statistics: QueryIndexStatistics.t(),
          raw: map()
        }
end
