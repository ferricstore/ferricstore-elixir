defmodule FerricStore.Flow.Archive.Options do
  @moduledoc false

  alias FerricStore.Codec.Raw
  alias FerricStore.Flow.ArgumentValidator
  alias FerricStore.RequestContext
  alias FerricStore.SDK.Native.PreparedRequests

  @max_exact 9_007_199_254_740_991
  @max_history 10_000
  @max_list_limit 1_000

  @default_read_timeout 25_000
  @default_erase_timeout 60_000

  @transport [:timeout, :call_timeout, :lane_id, :endpoint]
  @status_opts [:objects | @transport]
  @get_opts [:partition_key, :from_ms, :to_ms, :history, :max_bytes, :codec | @transport]
  @list_opts [:partition_key, :state, :from_ms, :to_ms, :limit, :cursor | @transport]
  @restore_opts [:partition_key, :from_ms, :to_ms, :retention_ttl_ms, :codec | @transport]
  @erase_opts [:partition_key, :from_ms, :to_ms | @transport]

  @spec prepare_status(keyword()) :: {:ok, map(), RequestContext.t()} | {:error, term()}
  def prepare_status(opts) do
    with :ok <- validate_keyword(:archive_status, opts, @status_opts),
         {:ok, objects} <- validate_optional_boolean(:archive_status, opts, :objects),
         {:ok, context} <- PreparedRequests.prepare(opts, [:objects]) do
      payload = maybe_put(%{}, "objects", objects)
      {:ok, payload, context}
    end
  end

  @spec prepare_get(binary(), keyword()) ::
          {:ok, map(), keyword(), RequestContext.t()} | {:error, term()}
  def prepare_get(id, opts) do
    with :ok <- ArgumentValidator.validate(:archive_get, :id, id),
         :ok <- validate_keyword(:archive_get, opts, @get_opts),
         {:ok, partition_key} <- validate_optional_nonempty(:archive_get, opts, :partition_key),
         {:ok, from_ms, to_ms} <- validate_span(:archive_get, opts),
         {:ok, history} <- validate_range(:archive_get, opts, :history, 0..@max_history),
         {:ok, max_bytes} <- validate_nonneg(:archive_get, opts, :max_bytes),
         {:ok, _codec} <- validate_codec(:archive_get, opts),
         opts_with_timeout = Keyword.put_new(opts, :timeout, @default_read_timeout),
         {:ok, context} <- PreparedRequests.prepare(opts_with_timeout, @get_opts -- @transport) do
      payload =
        %{"id" => id}
        |> maybe_put("partition_key", partition_key)
        |> maybe_put("from_ms", from_ms)
        |> maybe_put("to_ms", to_ms)
        |> maybe_put("history", history)
        |> maybe_put("max_bytes", max_bytes)

      {:ok, payload, opts_with_timeout, context}
    end
  end

  @spec prepare_list(binary(), keyword()) :: {:ok, map(), RequestContext.t()} | {:error, term()}
  def prepare_list(type, opts) do
    with :ok <- ArgumentValidator.validate(:archive_list, :type, type),
         :ok <- validate_keyword(:archive_list, opts, @list_opts),
         {:ok, partition_key} <- validate_optional_nonempty(:archive_list, opts, :partition_key),
         {:ok, state} <- validate_optional_nonempty(:archive_list, opts, :state),
         {:ok, from_ms, to_ms} <- validate_span(:archive_list, opts),
         {:ok, limit} <- validate_range(:archive_list, opts, :limit, 1..@max_list_limit),
         {:ok, cursor} <- validate_optional_nonempty(:archive_list, opts, :cursor),
         opts_with_timeout = Keyword.put_new(opts, :timeout, @default_read_timeout),
         {:ok, context} <- PreparedRequests.prepare(opts_with_timeout, @list_opts -- @transport) do
      payload =
        %{"type" => type}
        |> maybe_put("partition_key", partition_key)
        |> maybe_put("state", state)
        |> maybe_put("from_ms", from_ms)
        |> maybe_put("to_ms", to_ms)
        |> maybe_put("limit", limit)
        |> maybe_put("cursor", cursor)

      {:ok, payload, context}
    end
  end

  @spec prepare_restore(binary(), keyword()) ::
          {:ok, map(), keyword(), RequestContext.t()} | {:error, term()}
  def prepare_restore(id, opts) do
    with :ok <- ArgumentValidator.validate(:archive_restore, :id, id),
         :ok <- validate_keyword(:archive_restore, opts, @restore_opts),
         {:ok, partition_key} <-
           validate_optional_nonempty(:archive_restore, opts, :partition_key),
         {:ok, from_ms, to_ms} <- validate_span(:archive_restore, opts),
         {:ok, retention_ttl_ms} <- validate_positive(:archive_restore, opts, :retention_ttl_ms),
         {:ok, _codec} <- validate_codec(:archive_restore, opts),
         opts_with_timeout = Keyword.put_new(opts, :timeout, @default_read_timeout),
         {:ok, context} <-
           PreparedRequests.prepare(opts_with_timeout, @restore_opts -- @transport) do
      payload =
        %{"id" => id}
        |> maybe_put("partition_key", partition_key)
        |> maybe_put("from_ms", from_ms)
        |> maybe_put("to_ms", to_ms)
        |> maybe_put("retention_ttl_ms", retention_ttl_ms)

      {:ok, payload, opts_with_timeout, context}
    end
  end

  @spec prepare_erase(binary(), keyword()) :: {:ok, map(), RequestContext.t()} | {:error, term()}
  def prepare_erase(id, opts) do
    with :ok <- ArgumentValidator.validate(:archive_erase, :id, id),
         :ok <- validate_keyword(:archive_erase, opts, @erase_opts),
         {:ok, partition_key} <- validate_optional_nonempty(:archive_erase, opts, :partition_key),
         {:ok, from_ms, to_ms} <- validate_span(:archive_erase, opts),
         opts_with_timeout = Keyword.put_new(opts, :timeout, @default_erase_timeout),
         {:ok, context} <- PreparedRequests.prepare(opts_with_timeout, @erase_opts -- @transport) do
      payload =
        %{"id" => id}
        |> maybe_put("partition_key", partition_key)
        |> maybe_put("from_ms", from_ms)
        |> maybe_put("to_ms", to_ms)

      {:ok, payload, context}
    end
  end

  defp validate_keyword(operation, opts, allowed) when is_list(opts) do
    if Keyword.keyword?(opts) do
      unsupported =
        opts |> Keyword.keys() |> Enum.reject(&(&1 in allowed)) |> Enum.uniq() |> Enum.sort()

      if unsupported == [],
        do: :ok,
        else: {:error, {:unsupported_flow_options, operation, unsupported}}
    else
      {:error, {:invalid_flow_options, operation, :expected_keyword}}
    end
  end

  defp validate_keyword(operation, _opts, _allowed),
    do: {:error, {:invalid_flow_options, operation, :expected_keyword}}

  defp validate_optional_boolean(_op, opts, key) do
    case Keyword.fetch(opts, key) do
      :error -> {:ok, nil}
      {:ok, nil} -> {:ok, nil}
      {:ok, value} when is_boolean(value) -> {:ok, value}
      {:ok, _other} -> {:error, {:invalid_flow_option, :archive_status, key, :expected_boolean}}
    end
  end

  defp validate_optional_nonempty(op, opts, key) do
    case Keyword.fetch(opts, key) do
      :error -> {:ok, nil}
      {:ok, nil} -> {:ok, nil}
      {:ok, value} when is_binary(value) and value != "" -> {:ok, value}
      {:ok, _other} -> {:error, {:invalid_flow_option, op, key, :expected_nonempty_binary_or_nil}}
    end
  end

  defp validate_span(op, opts) do
    with {:ok, from_ms} <- validate_nonneg(op, opts, :from_ms),
         {:ok, to_ms} <- validate_nonneg(op, opts, :to_ms) do
      if is_integer(from_ms) and is_integer(to_ms) and from_ms > to_ms do
        {:error, {:invalid_flow_option, op, :from_ms, {:must_not_exceed, :to_ms}}}
      else
        {:ok, from_ms, to_ms}
      end
    end
  end

  defp validate_nonneg(op, opts, key) do
    case Keyword.fetch(opts, key) do
      :error ->
        {:ok, nil}

      {:ok, nil} ->
        {:ok, nil}

      {:ok, value} when is_integer(value) and value >= 0 and value <= @max_exact ->
        {:ok, value}

      {:ok, _other} ->
        {:error, {:invalid_flow_option, op, key, :expected_nonnegative_exact_integer}}
    end
  end

  defp validate_positive(op, opts, key) do
    case Keyword.fetch(opts, key) do
      :error -> {:ok, nil}
      {:ok, nil} -> {:ok, nil}
      {:ok, value} when is_integer(value) and value > 0 and value <= @max_exact -> {:ok, value}
      {:ok, _other} -> {:error, {:invalid_flow_option, op, key, :expected_positive_exact_integer}}
    end
  end

  defp validate_range(op, opts, key, min..max//1 = range) do
    case Keyword.fetch(opts, key) do
      :error -> {:ok, nil}
      {:ok, nil} -> {:ok, nil}
      {:ok, value} when is_integer(value) and value >= min and value <= max -> {:ok, value}
      {:ok, _other} -> {:error, {:invalid_flow_option, op, key, {:expected_range, range}}}
    end
  end

  defp validate_codec(op, opts) do
    codec = Keyword.get(opts, :codec, Raw)

    if is_atom(codec) and Code.ensure_loaded?(codec) and function_exported?(codec, :decode, 1),
      do: {:ok, codec},
      else: {:error, {:invalid_flow_option, op, :codec, :expected_codec}}
  end

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)
end
