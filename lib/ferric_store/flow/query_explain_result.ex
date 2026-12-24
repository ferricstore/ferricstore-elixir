defmodule FerricStore.Flow.QueryExplainResult do
  @moduledoc """
  How the server answers a query. `FerricStore.Flow.explain/4` and
  `FerricStore.Flow.explain_analyze/4` return it.

  Look at `:plan` first. `"residual_predicates"` in it are the conditions that the server
  checks on every Flow it reads; put a `type` or a `state` beside them to read fewer. The
  values of your query are left out, so it can go into a log.
  """

  @enforce_keys [
    :version,
    :query_fingerprint,
    :status,
    :plan,
    :estimate,
    :capabilities,
    :stats,
    :quality,
    :bounds,
    :pressure,
    :decision,
    :alternatives,
    :raw
  ]
  defstruct [
    :version,
    :query_fingerprint,
    :status,
    :plan,
    :estimate,
    :capabilities,
    :stats,
    :quality,
    :bounds,
    :pressure,
    :decision,
    :alternatives,
    :actual,
    :diagnostic,
    :raw
  ]

  @typedoc """
  A plan, and with `explain_analyze/4` also what it cost.

    * `:plan` - what is read and how, as a map with text keys:
      `"constrained_dimensions"` choose what is read, `"residual_predicates"` are checked on
      each Flow, and `"order"` is `"native"` when it can stop as soon as the page is full.
    * `:actual` - what it cost, as in `FerricStore.Flow.QueryResult`; `nil` from
      `explain/4`, which runs nothing.
    * `:status` - `"planned"` or `"executed"`.
    * `:estimate` - what the server expects it to cost, before running it.
    * `:decision` - which way it chose and why, and `:alternatives` - the others that it
      looked at.
    * `:bounds` - the limits that stop the query if it reads too much.
    * `:stats` - what the estimate rests on, and how old that is.
    * `:quality` - how far you can trust the answer, as in `FerricStore.Flow.QueryResult`.
    * `:pressure` - whether the server is short of something just now.
    * `:capabilities` - a `FerricStore.Flow.QueryExplainCapabilities` for queries that need
      something special of the server, else `nil`.
    * `:diagnostic` - why the query would be refused, as a `FerricStore.Flow.QueryError`, else
      `nil`.
    * `:query_fingerprint` - the same text for the same query, to group logs by.
    * `:version` - the version of this format.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          version: binary(),
          query_fingerprint: binary(),
          status: binary(),
          plan: map(),
          estimate: map(),
          capabilities: FerricStore.Flow.QueryExplainCapabilities.t() | nil,
          stats: map() | nil,
          quality: map() | nil,
          bounds: map(),
          pressure: map() | nil,
          decision: map() | nil,
          alternatives: [map()],
          actual: map() | nil,
          diagnostic: FerricStore.Flow.QueryError.t() | nil,
          raw: map()
        }
end
