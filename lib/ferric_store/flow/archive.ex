defmodule FerricStore.Flow.Archive do
  @moduledoc """
  Reads, lists, restores, inspects, and erases finished Flows archived in S3
  (`FLOW.ARCHIVE.STATUS`, `FLOW.ARCHIVE.GET`, `FLOW.ARCHIVE.LIST`,
  `FLOW.ARCHIVE.RESTORE`, and `FLOW.ARCHIVE.ERASE`; requires `ferricstore2` `v0.2.18`
  or newer).

  Configure a Flow type for archival with `FerricStore.Flow.policy_set/3` using
  `archive: "audit"` (cleared with `archive: nil` or `archive: :none`). Once a finished
  Flow passes its retention window, the leader packs it into S3 and expires the hot copy.
  `FerricStore.Flow.get/3` never falls back to the archive; call `get/3` here when
  reading archived history.

      alias FerricStore.Flow.Archive

      {:ok, status} = Archive.status(client)
      {:ok, flow} = Archive.get(client, "invoice-7", partition_key: "acme", history: 5)
      entries = client |> Archive.stream("invoice", partition_key: "acme") |> Enum.to_list()
      {:ok, _restored} = Archive.restore(client, "invoice-7", partition_key: "acme")
      {:ok, _erased} = Archive.erase(client, "invoice-7", partition_key: "acme")
      _summary = {status.configured, flow["state"], length(entries)}
  """

  alias FerricStore.{Error, Protocol, Result}
  alias FerricStore.Flow.Archive.{Options, Response}
  alias FerricStore.Flow.RequestRuntime

  @typedoc """
  Status summary returned by `status/2`.
  """
  @type status_result :: %{
          configured: boolean(),
          last_error: binary() | nil,
          last_error_at_ms: non_neg_integer() | nil,
          classes: [map()],
          objects: [binary()] | nil
        }

  @typedoc """
  One archived Flow summary returned by `list/3` and yielded by `stream/3`.
  """
  @type list_entry :: %{
          id: binary(),
          partition_key: binary(),
          type: binary(),
          state: binary(),
          created_at_ms: non_neg_integer(),
          finished_at_ms: non_neg_integer(),
          version: non_neg_integer(),
          class: binary(),
          pack: binary()
        }

  @typedoc """
  One page returned by `list/3`.
  """
  @type list_result :: %{
          flows: [list_entry()],
          cursor: binary() | nil,
          unreadable: [map()]
        }

  @typedoc """
  Result returned by `erase/3`.
  """
  @type erase_result :: %{
          flows: non_neg_integer(),
          packs: non_neg_integer(),
          node: :finished | :running | nil
        }

  @typedoc """
  Classification of a `restore/3` error returned by `classify_restore_error/1`.
  """
  @type restore_error_kind ::
          :already_exists
          | :not_found
          | :later_run_unreadable
          | :later_run_deleted
          | :busy
          | :value_reference_conflict
          | :too_large
          | :unsupported
          | :other

  @doc """
  Reads archive totals, waiting backlog, and last error via `FLOW.ARCHIVE.STATUS`
  (leader-routed).

  ## Options

    * `:objects` - `true` includes the S3 object keys of every stored pack in `:objects`
      (`false` unless given).
    * `:timeout`, `:call_timeout`, `:lane_id`, `:endpoint` - standard request options.

  Returns `{:ok, status}` or `{:error, %FerricStore.Error{}}`.

  ## Examples

      {:ok, %{configured: configured, classes: classes}} =
        FerricStore.Flow.Archive.status(client, objects: true)

      _summary = {configured, length(classes)}
  """
  @spec status(pid(), keyword()) :: {:ok, status_result()} | {:error, Error.t()}
  def status(client, opts \\ []) do
    case Options.prepare_status(opts) do
      {:ok, payload, context} ->
        client
        |> RequestRuntime.request_result(
          Protocol.opcode(:flow_archive_status),
          payload,
          opts,
          context
        )
        |> Response.decode_status()

      {:error, reason} ->
        Result.error(reason)
    end
  end

  @doc """
  Reads one archived Flow via `FLOW.ARCHIVE.GET` (served by any cluster member).

  Returns `{:ok, flow}` when found, `{:ok, nil}` **only** when the server answers `nil`
  (no pack holds the Flow), and `{:error, %FerricStore.Error{}}` for every error
  (store unreachable, frozen/damaged pack, timeout, permission refusal). Errors are
  never converted into `nil`.

  ## Options

    * `:partition_key` - partition key the Flow was created with.
    * `:from_ms`, `:to_ms` - inclusive finish-time bounds in milliseconds since 1970.
    * `:history` - number of most recent history events to include, `0..10_000`.
    * `:max_bytes` - omit payload/result/error/value fields larger than this byte limit.
    * `:codec` - codec module for decoding payload/result/error/values (default
      `FerricStore.Codec.Raw`).
    * `:timeout`, `:call_timeout`, `:lane_id`, `:endpoint` - standard request options
      (default `:timeout` is `25_000` ms).

  ## Examples

      {:ok, flow} =
        FerricStore.Flow.Archive.get(client, "invoice-7",
          partition_key: "acme",
          history: 5,
          max_bytes: 65_536
        )

      flow["state"]
  """
  @spec get(pid(), binary(), keyword()) :: {:ok, map() | nil} | {:error, Error.t()}
  def get(client, id, opts \\ []) do
    case Options.prepare_get(id, opts) do
      {:ok, payload, prepared_opts, context} ->
        client
        |> RequestRuntime.request_result(
          Protocol.opcode(:flow_archive_get),
          payload,
          prepared_opts,
          context
        )
        |> Response.decode_get(prepared_opts, context)

      {:error, reason} ->
        Result.error(reason)
    end
  end

  @doc """
  Lists one page of archived Flows of `type` via `FLOW.ARCHIVE.LIST` (served by any
  cluster member, reading pack indexes only).

  Keep paging while `result.cursor != nil`, even if `result.flows` is empty, or use
  `stream/3` to page and deduplicate automatically.

  ## Options

    * `:partition_key` - filter by partition key.
    * `:state` - filter by terminal state (e.g. `"completed"`, `"failed"`, `"cancelled"`).
    * `:from_ms`, `:to_ms` - inclusive finish-time bounds in milliseconds since 1970.
    * `:limit` - maximum entries to return in one page, `1..1_000` (server default `100`).
    * `:cursor` - cursor string from the previous page.
    * `:timeout`, `:call_timeout`, `:lane_id`, `:endpoint` - standard request options
      (default `:timeout` is `25_000` ms).

  Returns `{:ok, %{flows: flows, cursor: cursor, unreadable: unreadable}}` or
  `{:error, %FerricStore.Error{}}`.

  ## Examples

      {:ok, %{flows: flows, cursor: cursor}} =
        FerricStore.Flow.Archive.list(client, "invoice", partition_key: "acme", limit: 100)

      _summary = {length(flows), cursor}
  """
  @spec list(pid(), binary(), keyword()) :: {:ok, list_result()} | {:error, Error.t()}
  def list(client, type, opts \\ []) do
    case Options.prepare_list(type, opts) do
      {:ok, payload, context} ->
        client
        |> RequestRuntime.request_result(
          Protocol.opcode(:flow_archive_list),
          payload,
          opts,
          context
        )
        |> Response.decode_list()

      {:error, reason} ->
        Result.error(reason)
    end
  end

  @doc """
  Lazily streams archived Flows of `type`, paging until `cursor == nil` (including
  across empty pages with a non-nil cursor) and deduplicating entries by
  `{partition_key, id, version}`.

  Takes the same options as `list/3`, plus an optional `:on_unreadable` 1-arity
  callback invoked with any non-empty `unreadable` list from a page. Raises
  `FerricStore.Error` if a page request fails.

  ## Examples

      entries =
        client
        |> FerricStore.Flow.Archive.stream("invoice", partition_key: "acme", limit: 100)
        |> Enum.take(10)

      _count = length(entries)
  """
  @spec stream(pid(), binary(), keyword()) :: Enumerable.t()
  def stream(client, type, opts \\ []) when is_list(opts) do
    {on_unreadable, list_opts} = Keyword.pop(opts, :on_unreadable)
    initial_cursor = Keyword.get(list_opts, :cursor)

    Stream.resource(
      fn -> {:next, initial_cursor, MapSet.new()} end,
      fn
        :done ->
          {:halt, :done}

        {:next, cursor, seen} ->
          next_stream_page(client, type, list_opts, cursor, seen, on_unreadable)
      end,
      fn _state -> :ok end
    )
  end

  @doc """
  Restores one archived Flow back onto the live node via `FLOW.ARCHIVE.RESTORE`
  (leader-routed).

  Error responses are classified in `:raw` and inspectable with
  `classify_restore_error/1` (`:already_exists`, `:not_found`, `:later_run_unreadable`,
  `:later_run_deleted`, retryable `:busy`, `:value_reference_conflict`, `:too_large`).

  ## Options

    * `:partition_key` - partition key the Flow was created with.
    * `:from_ms`, `:to_ms` - inclusive finish-time bounds in milliseconds since 1970.
    * `:retention_ttl_ms` - retention lifetime from now in milliseconds.
    * `:codec` - codec module for decoding the restored Flow record.
    * `:timeout`, `:call_timeout`, `:lane_id`, `:endpoint` - standard request options
      (default `:timeout` is `25_000` ms).

  Returns `{:ok, flow}` or `{:error, %FerricStore.Error{}}`.

  ## Examples

      {:ok, restored} =
        FerricStore.Flow.Archive.restore(client, "invoice-7",
          partition_key: "acme",
          retention_ttl_ms: 86_400_000
        )

      restored["state"]
  """
  @spec restore(pid(), binary(), keyword()) :: {:ok, map()} | {:error, Error.t()}
  def restore(client, id, opts \\ []) do
    case Options.prepare_restore(id, opts) do
      {:ok, payload, prepared_opts, context} ->
        client
        |> RequestRuntime.request_result(
          Protocol.opcode(:flow_archive_restore),
          payload,
          prepared_opts,
          context
        )
        |> Response.decode_restore(prepared_opts, context)

      {:error, reason} ->
        Result.error(reason)
    end
  end

  @doc """
  Permanently erases a Flow from every archive pack that holds it via
  `FLOW.ARCHIVE.ERASE` (leader-routed).

  Defaults `:timeout` to `60_000` ms because packs are rewritten in S3. Errors and
  timeouts are **never** silently treated as done: retry with the same arguments until
  `erase/3` returns `{:ok, result}`.

  ## Options

    * `:partition_key` - partition key the Flow was created with.
    * `:from_ms`, `:to_ms` - inclusive finish-time bounds in milliseconds since 1970.
    * `:timeout` - request timeout in milliseconds (`60_000` unless given).
    * `:call_timeout`, `:lane_id`, `:endpoint` - standard request options.

  Returns `{:ok, %{flows: count, packs: count, node: :finished | :running | nil}}` or
  `{:error, %FerricStore.Error{}}`.

  ## Examples

      {:ok, %{flows: erased_flows, packs: rewritten_packs, node: on_node}} =
        FerricStore.Flow.Archive.erase(client, "invoice-7", partition_key: "acme")

      {erased_flows, rewritten_packs, on_node}
  """
  @spec erase(pid(), binary(), keyword()) :: {:ok, erase_result()} | {:error, Error.t()}
  def erase(client, id, opts \\ []) do
    case Options.prepare_erase(id, opts) do
      {:ok, payload, context} ->
        client
        |> RequestRuntime.request_result(
          Protocol.opcode(:flow_archive_erase),
          payload,
          opts,
          context
        )
        |> Response.decode_erase()

      {:error, reason} ->
        Result.error(reason)
    end
  end

  @doc """
  Classifies an error returned by `restore/3` (or `FerricStore.SDK.Flow.archive_restore/3`).

  Returns `:already_exists`, `:not_found`, `:later_run_unreadable`, `:later_run_deleted`,
  `:busy` (retryable), `:value_reference_conflict`, `:too_large`, `:unsupported`, or
  `:other`.

  ## Examples

      iex> err = %FerricStore.Error{message: "ERR flow already exists", raw: "ERR flow already exists"}
      iex> FerricStore.Flow.Archive.classify_restore_error(err)
      :already_exists
  """
  @spec classify_restore_error(term()) :: restore_error_kind()
  def classify_restore_error(error), do: Response.classify_restore_error(error)

  @doc false
  @spec status_value(pid(), keyword()) :: status_result() | {:error, Error.t()}
  def status_value(client, opts \\ []), do: client |> status(opts) |> Result.unwrap()

  @doc false
  @spec get_value(pid(), binary(), keyword()) :: map() | nil | {:error, Error.t()}
  def get_value(client, id, opts \\ []), do: client |> get(id, opts) |> Result.unwrap()

  @doc false
  @spec list_value(pid(), binary(), keyword()) :: list_result() | {:error, Error.t()}
  def list_value(client, type, opts \\ []), do: client |> list(type, opts) |> Result.unwrap()

  @doc false
  @spec restore_value(pid(), binary(), keyword()) :: map() | {:error, Error.t()}
  def restore_value(client, id, opts \\ []), do: client |> restore(id, opts) |> Result.unwrap()

  @doc false
  @spec erase_value(pid(), binary(), keyword()) :: erase_result() | {:error, Error.t()}
  def erase_value(client, id, opts \\ []), do: client |> erase(id, opts) |> Result.unwrap()

  defp next_stream_page(client, type, list_opts, cursor, seen, on_unreadable) do
    page_opts =
      if is_binary(cursor),
        do: Keyword.put(list_opts, :cursor, cursor),
        else: Keyword.delete(list_opts, :cursor)

    case list(client, type, page_opts) do
      {:ok, %{flows: flows, cursor: next_cursor, unreadable: unreadable}} ->
        maybe_notify_unreadable(on_unreadable, unreadable)
        {unique, next_seen} = dedupe_flows(flows, seen)
        next_state = if is_nil(next_cursor), do: :done, else: {:next, next_cursor, next_seen}
        {unique, next_state}

      {:error, %Error{} = error} ->
        raise error
    end
  end

  defp dedupe_flows(flows, seen) do
    {reversed, next_seen} =
      Enum.reduce(flows, {[], seen}, fn flow, {acc, seen} ->
        key = {flow.partition_key, flow.id, flow.version}

        if MapSet.member?(seen, key),
          do: {acc, seen},
          else: {[flow | acc], MapSet.put(seen, key)}
      end)

    {Enum.reverse(reversed), next_seen}
  end

  defp maybe_notify_unreadable(fun, [_ | _] = unreadable) when is_function(fun, 1) do
    _ = fun.(unreadable)
    :ok
  end

  defp maybe_notify_unreadable(_fun, _unreadable), do: :ok
end
