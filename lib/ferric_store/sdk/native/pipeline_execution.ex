defmodule FerricStore.SDK.Native.PipelineExecution do
  @moduledoc false

  alias FerricStore.{Protocol, RequestContext}
  alias FerricStore.Protocol.{FlowCompleteClaimPipeline, FlowPushCodec, Opcodes}
  alias FerricStore.SDK.Native.CoordinatorCall

  @default_timeout 5_000

  @spec submit(pid(), list(), keyword(), term(), RequestContext.t()) ::
          {:ok, term()} | {:error, term()}
  def submit(client, commands, pipeline_options, payload, context) do
    call_timeout = RequestContext.call_timeout(context, @default_timeout)

    case FlowCompleteClaimPipeline.build(commands, pipeline_options) do
      {:ok, fused_body} ->
        submit_fused_or_fallback(
          client,
          fused_body,
          pipeline_options,
          payload,
          context,
          call_timeout
        )

      :fallback ->
        CoordinatorCall.submit(
          client,
          {:request, Opcodes.pipeline(), payload, context},
          call_timeout
        )
    end
  end

  defp submit_fused_or_fallback(
         client,
         fused_body,
         pipeline_options,
         payload,
         context,
         call_timeout
       ) do
    request =
      {:request, FlowPushCodec.complete_and_claim_opcode(), Protocol.custom_payload(fused_body),
       context}

    case CoordinatorCall.submit(client, request, call_timeout) do
      {:ok, {complete_section, claim_section}} ->
        {:ok,
         FlowCompleteClaimPipeline.unpack_result(
           {complete_section, claim_section},
           pipeline_options
         )}

      {:error, reason} ->
        if FlowCompleteClaimPipeline.unsupported_error?(reason) do
          CoordinatorCall.submit(
            client,
            {:request, Opcodes.pipeline(), payload, context},
            call_timeout
          )
        else
          {:error, reason}
        end

      other ->
        other
    end
  end
end
