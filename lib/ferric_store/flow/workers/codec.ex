defmodule FerricStore.Flow.Workers.Codec do
  @moduledoc false

  alias FerricStore.{BoundedListValidator, Error, Result, Types}
  alias FerricStore.SDK.Native.PreparedRequests

  @max_name_bytes 256
  @max_partitions 1_024
  @min_ttl_ms 1_000
  @max_ttl_ms 600_000
  @max_limit 1_000

  @heartbeat_opts [:ttl_ms, :timeout, :call_timeout, :lane_id, :endpoint]
  @leave_opts [:timeout, :call_timeout, :lane_id, :endpoint]
  @list_opts [:limit, :timeout, :call_timeout, :lane_id, :endpoint]

  @spec prepare_heartbeat(binary(), binary(), [binary()], keyword()) ::
          {:ok, map(), FerricStore.RequestContext.t()} | {:error, term()}
  def prepare_heartbeat(pool, worker, partition_keys, opts) do
    with :ok <- validate_name(:worker_heartbeat, :pool, pool),
         :ok <- validate_name(:worker_heartbeat, :worker, worker),
         :ok <- validate_partitions(partition_keys),
         :ok <- validate_opts(:worker_heartbeat, opts, @heartbeat_opts),
         {:ok, ttl_ms} <- validate_ttl(Keyword.fetch(opts, :ttl_ms)),
         {:ok, context} <- PreparedRequests.prepare(opts, [:ttl_ms]) do
      payload =
        %{"pool" => pool, "worker" => worker, "partition_keys" => partition_keys}
        |> maybe_put("ttl_ms", ttl_ms)

      {:ok, payload, context}
    end
  end

  @spec prepare_leave(binary(), binary(), keyword()) ::
          {:ok, map(), FerricStore.RequestContext.t()} | {:error, term()}
  def prepare_leave(pool, worker, opts) do
    with :ok <- validate_name(:worker_leave, :pool, pool),
         :ok <- validate_name(:worker_leave, :worker, worker),
         :ok <- validate_opts(:worker_leave, opts, @leave_opts),
         {:ok, context} <- PreparedRequests.prepare(opts) do
      {:ok, %{"pool" => pool, "worker" => worker}, context}
    end
  end

  @spec prepare_list(binary(), keyword()) ::
          {:ok, map(), FerricStore.RequestContext.t()} | {:error, term()}
  def prepare_list(pool, opts) do
    with :ok <- validate_name(:list_workers, :pool, pool),
         :ok <- validate_opts(:list_workers, opts, @list_opts),
         {:ok, limit} <- validate_limit(Keyword.fetch(opts, :limit)),
         {:ok, context} <- PreparedRequests.prepare(opts, [:limit]) do
      {:ok, maybe_put(%{"pool" => pool}, "limit", limit), context}
    end
  end

  @spec decode_heartbeat(term()) :: {:ok, map()} | {:error, Error.t()}
  def decode_heartbeat({:ok, map}) when is_map(map) do
    assigned = Types.get(map, "assigned_partitions")
    epoch = Types.get(map, "epoch")
    settling = Types.get(map, "settling")
    workers = Types.get(map, "workers")

    if is_list(assigned) and is_integer(epoch) and is_boolean(settling) and is_integer(workers) do
      {:ok, %{assigned_partitions: assigned, epoch: epoch, settling: settling, workers: workers}}
    else
      Result.error({:invalid_flow_response, %{operation: :worker_heartbeat, value: map}})
    end
  end

  def decode_heartbeat({:ok, other}),
    do: Result.error({:invalid_flow_response, %{operation: :worker_heartbeat, value: other}})

  def decode_heartbeat({:error, reason}), do: Result.error(reason)

  @spec decode_list(term()) :: {:ok, map()} | {:error, Error.t()}
  def decode_list({:ok, map}) when is_map(map) do
    count = Types.get(map, "count")
    epoch = Types.get(map, "epoch")
    settling = Types.get(map, "settling")
    workers = Types.get(map, "workers")

    if is_integer(count) and is_integer(epoch) and is_boolean(settling) and is_list(workers) do
      {:ok,
       %{
         count: count,
         epoch: epoch,
         settling: settling,
         workers: Enum.map(workers, &decode_worker/1)
       }}
    else
      Result.error({:invalid_flow_response, %{operation: :list_workers, value: map}})
    end
  end

  def decode_list({:ok, other}),
    do: Result.error({:invalid_flow_response, %{operation: :list_workers, value: other}})

  def decode_list({:error, reason}), do: Result.error(reason)

  defp decode_worker(item) when is_map(item) do
    %{
      worker: Types.get(item, "worker"),
      expires_in_ms: Types.get(item, "expires_in_ms"),
      assigned: Types.get(item, "assigned")
    }
  end

  defp validate_name(_op, _field, value)
       when is_binary(value) and byte_size(value) in 1..@max_name_bytes,
       do: :ok

  defp validate_name(op, field, value),
    do:
      {:error, {:invalid_flow_argument, op, field, {:expected_bytes, 1..@max_name_bytes}, value}}

  defp validate_partitions([]),
    do:
      {:error,
       {:invalid_flow_argument, :worker_heartbeat, :partition_keys, :expected_nonempty_list, []}}

  defp validate_partitions(partitions) when is_list(partitions) do
    case BoundedListValidator.validate(partitions, @max_partitions, &valid_partition?/1, nil) do
      {:ok, _count} ->
        :ok

      {:error, :too_large} ->
        {:error,
         {:invalid_flow_argument, :worker_heartbeat, :partition_keys,
          {:maximum_items, @max_partitions}, partitions}}

      {:error, _reason} ->
        {:error,
         {:invalid_flow_argument, :worker_heartbeat, :partition_keys,
          {:expected_partition_list, 1..@max_name_bytes}, partitions}}
    end
  end

  defp validate_partitions(other),
    do:
      {:error,
       {:invalid_flow_argument, :worker_heartbeat, :partition_keys, :expected_nonempty_list,
        other}}

  defp valid_partition?(value), do: is_binary(value) and byte_size(value) in 1..@max_name_bytes

  defp validate_opts(_op, opts, allowed) when is_list(opts) do
    if Keyword.keyword?(opts) do
      unsupported =
        opts |> Keyword.keys() |> Enum.reject(&(&1 in allowed)) |> Enum.uniq() |> Enum.sort()

      if unsupported == [],
        do: :ok,
        else: {:error, {:unsupported_flow_options, :workers, unsupported}}
    else
      {:error, {:invalid_flow_options, :workers, :expected_keyword}}
    end
  end

  defp validate_opts(op, _opts, _allowed),
    do: {:error, {:invalid_flow_options, op, :expected_keyword}}

  defp validate_ttl(:error), do: {:ok, nil}
  defp validate_ttl({:ok, nil}), do: {:ok, nil}

  defp validate_ttl({:ok, ttl}) when is_integer(ttl) and ttl in @min_ttl_ms..@max_ttl_ms,
    do: {:ok, ttl}

  defp validate_ttl({:ok, _other}),
    do:
      {:error,
       {:invalid_flow_option, :worker_heartbeat, :ttl_ms,
        {:expected_range, @min_ttl_ms..@max_ttl_ms}}}

  defp validate_limit(:error), do: {:ok, nil}
  defp validate_limit({:ok, nil}), do: {:ok, nil}

  defp validate_limit({:ok, limit}) when is_integer(limit) and limit in 1..@max_limit,
    do: {:ok, limit}

  defp validate_limit({:ok, _other}),
    do: {:error, {:invalid_flow_option, :list_workers, :limit, {:expected_range, 1..@max_limit}}}

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)
end
