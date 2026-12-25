defmodule FerricStore.Flow.CompleteAndClaim do
  @moduledoc false

  alias FerricStore.Codec.Raw

  alias FerricStore.Flow.{
    ArgumentValidator,
    ClaimPreference,
    ClaimResponseDecoder,
    CompleteAndClaimFallback,
    Payload,
    Response
  }

  alias FerricStore.Protocol.{FlowClaimPartitionsCodec, FlowPushCodec}
  alias FerricStore.{BlockingBudget, RequestContext, Result}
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
         {:ok, payload} <- encode_payload(complete_payload, claim_payload),
         {:ok, context} <- prepare_context(opts, claim_payload) do
      client
      |> PreparedRequests.request(
        FlowPushCodec.complete_and_claim_opcode(),
        payload,
        context
      )
      |> decode_result(client, jobs, type, opts, context)
    else
      {:error, reason} -> Result.error(reason)
    end
  end

  def run(_client, jobs, _type, _opts) when not is_list(jobs),
    do: Result.error({:invalid_batch_items, :expected_list})

  def run(_client, _jobs, _type, opts),
    do: Result.error({:invalid_flow_options, opts})

  defp build_complete_payload(jobs, opts) do
    with {:ok, items} <- CompleteAndClaimFallback.normalize_complete_items(jobs, []) do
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
    with :ok <- validate_worker(Keyword.get(opts, :worker)),
         :ok <- ClaimPreference.validate(opts) do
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
          | ClaimPreference.options()
        ])
        |> Keyword.put_new(:include_attributes, false)

      {:ok, Payload.claim_due_payload(type, claim_opts)}
    end
  end

  defp validate_worker(worker) when is_binary(worker) and worker != "", do: :ok
  defp validate_worker(worker), do: {:error, {:invalid_flow_option, :worker, worker}}

  defp encode_payload(complete_payload, claim_payload) do
    case FlowPushCodec.complete_and_claim_payload(complete_payload, claim_payload) do
      {:ok, body} -> {:ok, FlowClaimPartitionsCodec.custom_payload(body, claim_payload)}
      :error -> {:error, :invalid_complete_and_claim_payload}
    end
  end

  defp prepare_context(opts, claim_payload) do
    context =
      opts
      |> Keyword.take([:timeout, :call_timeout, :lane_id, :endpoint])
      |> RequestContext.new(@default_timeout)
      |> RequestContext.wait_at_server(BlockingBudget.for_claim(claim_payload))

    {:ok, context}
  end

  defp decode_result(
         {:ok, {complete_section, claim_section}},
         _client,
         _jobs,
         _type,
         opts,
         context
       ) do
    completed = decode_complete_section(complete_section)
    claimed = decode_claim_section(claim_section, opts, context)
    %{completed: completed, claimed: claimed}
  end

  defp decode_result({:error, reason}, client, jobs, type, opts, _context) do
    case CompleteAndClaimFallback.maybe_fallback(reason, client, jobs, type, opts) do
      {:fallback, result} -> result
      :no_fallback -> Result.error(reason)
    end
  end

  defp decode_result(other, _client, _jobs, _type, _opts, _context),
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

  defp put_if_present(map, _key, nil), do: map
  defp put_if_present(map, key, value), do: Map.put(map, key, value)
end
