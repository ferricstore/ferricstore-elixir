defmodule FerricStore.Flow.Archive.Response do
  @moduledoc false

  alias FerricStore.Codec.Raw
  alias FerricStore.{Error, RequestContext, Result, Types}
  alias FerricStore.Flow.Archive.Errors
  alias FerricStore.Flow.{Response, ResponseRecords}

  @type restore_error_kind :: Errors.restore_error_kind()

  @spec decode_status(term()) :: {:ok, map()} | {:error, Error.t()}
  def decode_status({:ok, map}) when is_map(map) do
    configured = Types.get(map, "configured")
    classes = Types.get(map, "classes")

    if is_boolean(configured) and is_list(classes) do
      {:ok,
       %{
         configured: configured,
         last_error: Types.get(map, "last_error"),
         last_error_at_ms: Types.get(map, "last_error_at_ms"),
         classes: Enum.map(classes, &decode_class/1),
         objects: Types.get(map, "objects")
       }}
    else
      Result.error({:invalid_flow_response, %{operation: :archive_status, value: map}})
    end
  end

  def decode_status({:ok, other}),
    do: Result.error({:invalid_flow_response, %{operation: :archive_status, value: other}})

  def decode_status({:error, reason}), do: Result.error(reason)

  @spec decode_get(term(), keyword(), RequestContext.t()) ::
          {:ok, map() | nil} | {:error, Error.t()}
  def decode_get({:ok, nil}, _opts, _context), do: {:ok, nil}

  def decode_get({:ok, flow}, opts, context) when is_map(flow) do
    case Response.decode_record(flow, opts, context, :archive_get) do
      {:error, _reason} = error -> error
      decoded -> {:ok, decode_embedded_history(decoded, Keyword.get(opts, :codec, Raw))}
    end
  end

  def decode_get({:ok, other}, _opts, _context),
    do: Result.error({:invalid_flow_response, %{operation: :archive_get, value: other}})

  def decode_get({:error, reason}, _opts, _context), do: Result.error(reason)

  @spec decode_list(term()) :: {:ok, map()} | {:error, Error.t()}
  def decode_list({:ok, map}) when is_map(map) do
    flows = Types.get(map, "flows")
    unreadable = Types.get(map, "unreadable", [])

    if is_list(flows) and is_list(unreadable) do
      {:ok,
       %{
         flows: Enum.map(flows, &decode_list_entry/1),
         cursor: Types.get(map, "cursor"),
         unreadable: Enum.map(unreadable, &decode_unreadable/1)
       }}
    else
      Result.error({:invalid_flow_response, %{operation: :archive_list, value: map}})
    end
  end

  def decode_list({:ok, other}),
    do: Result.error({:invalid_flow_response, %{operation: :archive_list, value: other}})

  def decode_list({:error, reason}), do: Result.error(reason)

  @spec decode_restore(term(), keyword(), RequestContext.t()) ::
          {:ok, map()} | {:error, Error.t()}
  def decode_restore({:ok, flow}, opts, context) when is_map(flow) do
    case Response.decode_record(flow, opts, context, :archive_restore) do
      {:error, _reason} = error -> error
      decoded -> {:ok, decoded}
    end
  end

  def decode_restore({:ok, other}, _opts, _context),
    do: Result.error({:invalid_flow_response, %{operation: :archive_restore, value: other}})

  def decode_restore({:error, reason}, _opts, _context), do: {:error, Errors.wrap_restore(reason)}

  @spec decode_erase(term()) :: {:ok, map()} | {:error, Error.t()}
  def decode_erase({:ok, map}) when is_map(map) do
    flows = Types.get(map, "flows")
    packs = Types.get(map, "packs")

    with true <- is_integer(flows) and is_integer(packs),
         {:ok, node_state} <- decode_node_state(Types.get(map, "node")) do
      {:ok, %{flows: flows, packs: packs, node: node_state}}
    else
      _invalid -> Result.error({:invalid_flow_response, %{operation: :archive_erase, value: map}})
    end
  end

  def decode_erase({:ok, other}),
    do: Result.error({:invalid_flow_response, %{operation: :archive_erase, value: other}})

  def decode_erase({:error, reason}), do: Result.error(reason)

  @spec classify_restore_error(term()) :: restore_error_kind()
  def classify_restore_error(error), do: Errors.classify_restore(error)

  defp decode_embedded_history(flow, Raw), do: flow

  defp decode_embedded_history(%{"history" => history} = flow, codec) when is_list(history) do
    decoded =
      Enum.map(history, fn
        [event_id, record] when is_map(record) ->
          [event_id, ResponseRecords.decode_record(record, codec)]

        entry ->
          entry
      end)

    Map.put(flow, "history", decoded)
  end

  defp decode_embedded_history(flow, _codec), do: flow

  defp decode_class(item) when is_map(item) do
    %{
      class: Types.get(item, "class"),
      packs: Types.get(item, "packs"),
      flows: Types.get(item, "flows"),
      bytes: Types.get(item, "bytes"),
      raw_bytes: Types.get(item, "raw_bytes"),
      finished_from_ms: Types.get(item, "finished_from_ms"),
      finished_to_ms: Types.get(item, "finished_to_ms"),
      begun: Types.get(item, "begun"),
      waiting: Types.get(item, "waiting"),
      waiting_bytes: Types.get(item, "waiting_bytes"),
      waiting_since_ms: Types.get(item, "waiting_since_ms"),
      unreadable: Types.get(item, "unreadable")
    }
  end

  defp decode_list_entry(item) when is_map(item) do
    %{
      id: Types.get(item, "id"),
      partition_key: Types.get(item, "partition_key"),
      type: Types.get(item, "type"),
      state: Types.get(item, "state"),
      created_at_ms: Types.get(item, "created_at_ms"),
      finished_at_ms: Types.get(item, "finished_at_ms"),
      version: Types.get(item, "version"),
      class: Types.get(item, "class"),
      pack: Types.get(item, "pack")
    }
  end

  defp decode_unreadable(item) when is_map(item),
    do: %{pack: Types.get(item, "pack"), why: Types.get(item, "why")}

  defp decode_unreadable(other), do: other

  defp decode_node_state(nil), do: {:ok, nil}
  defp decode_node_state("finished"), do: {:ok, :finished}
  defp decode_node_state("running"), do: {:ok, :running}
  defp decode_node_state(:finished), do: {:ok, :finished}
  defp decode_node_state(:running), do: {:ok, :running}
  defp decode_node_state(_other), do: :error
end
