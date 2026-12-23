defmodule FerricStore.Flow.CompleteAndClaimFallback do
  @moduledoc false

  alias FerricStore.Flow
  alias FerricStore.Flow.ClaimPreference
  alias FerricStore.HTTP.Error, as: HTTPError
  alias FerricStore.Protocol.FlowCompleteClaimPipeline

  @complete_opts [:now_ms, :independent, :return_ok_on_success, :timeout, :call_timeout, :lane_id]
  @claim_opts [
    :worker,
    :lease_ms,
    :limit,
    :state,
    :partition_key,
    :partition_keys,
    :priority,
    :block_ms,
    :reclaim_expired,
    :reclaim_ratio,
    :include_state,
    :include_attributes,
    :codec,
    :timeout,
    :call_timeout,
    :lane_id
    | ClaimPreference.options()
  ]

  @spec maybe_fallback(term(), pid(), list(), binary(), keyword()) ::
          {:fallback, map()} | :no_fallback
  def maybe_fallback(reason, client, jobs, type, opts) do
    if Keyword.get(opts, :fallback, true) and unsupported?(reason) do
      {:fallback, run(client, jobs, type, opts)}
    else
      :no_fallback
    end
  end

  # Whether the fused request was refused before anything was sent: by a
  # connection whose server cannot run it, or by the HTTP transport, which has
  # no form for its compact frame.
  @spec unsupported?(term()) :: boolean()
  def unsupported?(%HTTPError{
        reason: {:http_native_only, :custom_payload},
        delivery: :not_sent
      }),
      do: true

  def unsupported?(reason), do: FlowCompleteClaimPipeline.unsupported_error?(reason)

  defp run(client, jobs, type, opts) do
    completed =
      case jobs do
        [] ->
          []

        _non_empty ->
          complete_opts =
            opts
            |> Keyword.take(@complete_opts)
            |> Keyword.put_new(:return_ok_on_success, true)
            |> maybe_put_partition(Keyword.get(opts, :complete_partition_key))

          Flow.complete_many(client, Enum.map(jobs, &to_complete_tuple/1), complete_opts)
      end

    claim_opts =
      opts
      |> Keyword.take(@claim_opts)
      |> Keyword.put_new(:include_attributes, false)

    claimed = Flow.claim_due(client, type, claim_opts)
    %{completed: completed, claimed: claimed}
  end

  defp to_complete_tuple({_, _, _} = tuple), do: tuple
  defp to_complete_tuple({_, _, _, _} = tuple), do: tuple

  defp to_complete_tuple(%{} = job) do
    id = FerricStore.Types.get(job, "id")
    pk = FerricStore.Types.get(job, "partition_key")
    lease = FerricStore.Types.get(job, "lease_token")
    fencing = FerricStore.Types.get(job, "fencing_token")
    if is_binary(pk) and pk != "", do: {id, pk, lease, fencing}, else: {id, lease, fencing}
  end

  @spec normalize_complete_items(list(), list()) :: {:ok, [list()]} | {:error, term()}
  def normalize_complete_items([], acc), do: {:ok, Enum.reverse(acc)}

  def normalize_complete_items([item | rest], acc) do
    case normalize_item(item) do
      {:ok, normalized} -> normalize_complete_items(rest, [normalized | acc])
      {:error, _reason} = error -> error
    end
  end

  def normalize_complete_items(_improper, _acc),
    do: {:error, {:invalid_batch_items, :improper_list}}

  defp normalize_item({id, lease_token, fencing_token} = item) do
    if valid_item_fields?(id, lease_token, fencing_token),
      do: {:ok, [id, lease_token, fencing_token]},
      else: {:error, {:invalid_flow_complete_many_item, item}}
  end

  defp normalize_item({id, partition_key, lease_token, fencing_token} = item) do
    if valid_item_fields?(id, lease_token, fencing_token) and non_empty_binary?(partition_key),
      do: {:ok, [id, partition_key, lease_token, fencing_token]},
      else: {:error, {:invalid_flow_complete_many_item, item}}
  end

  defp normalize_item(%{} = job) do
    id = FerricStore.Types.get(job, "id")
    lease_token = FerricStore.Types.get(job, "lease_token")
    fencing_token = FerricStore.Types.get(job, "fencing_token")
    partition_key = FerricStore.Types.get(job, "partition_key")

    if valid_item_fields?(id, lease_token, fencing_token),
      do: normalize_partitioned_item(id, partition_key, lease_token, fencing_token, job),
      else: {:error, {:invalid_flow_complete_many_item, job}}
  end

  defp normalize_item(item), do: {:error, {:invalid_flow_complete_many_item, item}}

  defp normalize_partitioned_item(id, nil, lease_token, fencing_token, _job),
    do: {:ok, [id, lease_token, fencing_token]}

  defp normalize_partitioned_item(id, pk, lease_token, fencing_token, _job)
       when is_binary(pk) and pk != "",
       do: {:ok, [id, pk, lease_token, fencing_token]}

  defp normalize_partitioned_item(_id, _pk, _lease, _fencing, job),
    do: {:error, {:invalid_flow_complete_many_item, job}}

  defp valid_item_fields?(id, lease_token, fencing_token) do
    non_empty_binary?(id) and non_empty_binary?(lease_token) and
      is_integer(fencing_token) and fencing_token >= 0
  end

  defp non_empty_binary?(value), do: is_binary(value) and value != ""

  defp maybe_put_partition(opts, nil), do: opts
  defp maybe_put_partition(opts, pk), do: Keyword.put(opts, :partition_key, pk)
end
