defmodule FerricStore.Flow.CompleteAndClaim do
  @moduledoc false

  alias FerricStore.Codec.Raw
  alias FerricStore.Flow.{ArgumentValidator, ClaimResponseDecoder, Payload, Response}
  alias FerricStore.Protocol
  alias FerricStore.Protocol.FlowPushCodec
  alias FerricStore.{RequestContext, Result, Types}
  alias FerricStore.SDK.Native.PreparedRequests

  @default_timeout 5_000
  @status_atoms %{
    1 => :error,
    2 => :auth,
    3 => :noperm,
    4 => :busy,
    5 => :reroute,
    6 => :bad_request
  }

  @spec run(pid(), list(), binary(), keyword()) :: map() | {:error, FerricStore.Error.t()}
  def run(client, jobs, type, opts) when is_list(jobs) and is_list(opts) do
    with :ok <- ArgumentValidator.validate(:complete_and_claim, :type, type),
         {:ok, complete_payload} <- build_complete_payload(jobs, opts),
         {:ok, claim_payload} <- build_claim_payload(type, opts),
         {:ok, body} <- encode_payload(complete_payload, claim_payload),
         {:ok, context} <- prepare_context(opts) do
      client
      |> PreparedRequests.request(
        FlowPushCodec.complete_and_claim_opcode(),
        Protocol.custom_payload(body),
        context
      )
      |> decode_result(opts, context)
    else
      {:error, reason} -> Result.error(reason)
    end
  end

  def run(_client, jobs, _type, _opts) when not is_list(jobs),
    do: Result.error({:invalid_batch_items, :expected_list})

  def run(_client, _jobs, _type, opts),
    do: Result.error({:invalid_flow_options, opts})

  defp build_complete_payload(jobs, opts) do
    with {:ok, items} <- normalize_complete_items(jobs, []) do
      return_mode =
        if Keyword.get(opts, :return_ok_on_success, true), do: "OK_ON_SUCCESS", else: nil

      payload =
        %{
          "items" => items,
          "now_ms" => Keyword.get(opts, :now_ms, System.system_time(:millisecond))
        }
        |> put_if_present("partition_key", Keyword.get(opts, :complete_partition_key))
        |> put_if_present("independent", Keyword.get(opts, :independent))
        |> put_if_present("return", return_mode)

      {:ok, payload}
    end
  end

  defp build_claim_payload(type, opts) do
    worker = Keyword.get(opts, :worker)

    if is_binary(worker) and worker != "" do
      claim_opts =
        opts
        |> Keyword.take([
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
          :include_attributes
        ])
        |> Keyword.put_new(:include_attributes, false)

      {:ok, Payload.claim_due_payload(type, claim_opts)}
    else
      {:error, {:invalid_flow_option, :worker, worker}}
    end
  end

  defp encode_payload(complete_payload, claim_payload) do
    case FlowPushCodec.complete_and_claim_payload(complete_payload, claim_payload) do
      {:ok, body} -> {:ok, body}
      :error -> {:error, :invalid_complete_and_claim_payload}
    end
  end

  defp prepare_context(opts) do
    request_opts = Keyword.take(opts, [:timeout, :call_timeout, :lane_id, :endpoint])
    {:ok, RequestContext.new(request_opts, @default_timeout)}
  end

  defp decode_result({:ok, {complete_section, claim_section}}, opts, context) do
    completed = decode_complete_section(complete_section)
    claimed = decode_claim_section(claim_section, opts, context)
    %{completed: completed, claimed: claimed}
  end

  defp decode_result({:error, reason}, _opts, _context), do: Result.error(reason)

  defp decode_result(other, _opts, _context),
    do: Result.error({:invalid_flow_response, %{operation: :complete_and_claim, value: other}})

  defp decode_complete_section({:ok, value}), do: value

  defp decode_complete_section({:error, {status, message}}),
    do: Result.error({Map.get(@status_atoms, status, :error), message})

  defp decode_claim_section({:ok, rows}, opts, context) when is_list(rows) do
    codec = Keyword.get(opts, :codec, Raw)

    if codec == Raw do
      ClaimResponseDecoder.decode_raw(rows, RequestContext.budget(context))
    else
      Response.decode_claims(rows, opts, context)
    end
  end

  defp decode_claim_section({:error, {status, message}}, _opts, _context),
    do: Result.error({Map.get(@status_atoms, status, :error), message})

  defp normalize_complete_items([], acc), do: {:ok, Enum.reverse(acc)}

  defp normalize_complete_items([item | rest], acc) do
    case normalize_item(item) do
      {:ok, normalized} -> normalize_complete_items(rest, [normalized | acc])
      {:error, _reason} = error -> error
    end
  end

  defp normalize_complete_items(_improper, _acc),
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
    id = Types.get(job, "id")
    lease_token = Types.get(job, "lease_token")
    fencing_token = Types.get(job, "fencing_token")
    partition_key = Types.get(job, "partition_key")

    if valid_item_fields?(id, lease_token, fencing_token) do
      normalize_partitioned_item(id, partition_key, lease_token, fencing_token, job)
    else
      {:error, {:invalid_flow_complete_many_item, job}}
    end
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

  defp put_if_present(map, _key, nil), do: map
  defp put_if_present(map, key, value), do: Map.put(map, key, value)
end
