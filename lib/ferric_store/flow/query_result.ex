defmodule FerricStore.Flow.QueryResult do
  @moduledoc """
  What a query found. `FerricStore.Flow.query/4` returns it.

  A query with `RETURN COUNT` fills `:count`, every other one `:records`; the other of the
  two is `nil`.

      result =
        FerricStore.Flow.query(
          client,
          "FROM runs WHERE partition_key = 'shop-7' AND state = 'paid' " <>
            "ORDER BY updated_at_ms DESC LIMIT 100 RETURN RECORDS (run_id)"
        )

      if result.page.has_more, do: {:next, result.page.cursor}, else: :last_page
  """

  @enforce_keys [:version, :quality, :usage, :raw]
  defstruct [:version, :records, :page, :count, :quality, :usage, :raw]

  @typedoc """
  The answer to a query.

    * `:records` - a list of maps with text keys, or `nil` for a count. The id of a Flow is
      `"id"`, also when the query says `run_id`. Payloads, results and errors are never in
      it; read those with `FerricStore.Flow.get/3`.
    * `:count` - the number for `RETURN COUNT`, or `nil`.
    * `:page` - `%{has_more: boolean, cursor: cursor}`, or `nil` for a count. To get the next
      page send the same query with `CURSOR @cursor` before `RETURN`, and the cursor as a
      parameter. It lasts 5 minutes.
    * `:quality` - how far you can trust it, as a map of texts. `freshness` is `"current"`
      when every write is in it, and `"projection_watermark"` when the latest may be missing.
    * `:usage` - what it cost, as a map of numbers. `scanned_entries` against
      `result_records` shows how much was read for nothing.
    * `:version` - the version of this format.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          version: binary(),
          records: [map()] | nil,
          page: %{has_more: boolean(), cursor: binary() | nil} | nil,
          count: non_neg_integer() | nil,
          quality: map(),
          usage: map(),
          raw: map()
        }
end
