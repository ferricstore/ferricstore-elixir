defmodule FerricStore.SDK.Native.PipelineExecution do
  @moduledoc false

  alias FerricStore.ClientIdentity
  alias FerricStore.Protocol.{FlowCompleteClaimPipeline, FlowPushCodec, Opcodes}
  alias FerricStore.RequestContext
  alias FerricStore.SDK.Native.CoordinatorCall

  @default_timeout 5_000

  @spec submit(term(), list(), keyword(), term(), RequestContext.t()) ::
          {:ok, term()} | {:error, term()}
  def submit(client, commands, pipeline_options, payload, context) do
    call_timeout = RequestContext.call_timeout(context, @default_timeout)

    if is_pid(client) and ClientIdentity.type(client) != :http do
      case FlowCompleteClaimPipeline.build(commands, pipeline_options) do
        {:ok, fused} ->
          submit_fused_or_fallback(
            client,
            fused,
            pipeline_options,
            payload,
            context,
            call_timeout
          )

        :fallback ->
          submit_pipeline(client, payload, context, call_timeout)
      end
    else
      submit_pipeline(client, payload, context, call_timeout)
    end
  end

  defp submit_pipeline(client, payload, context, call_timeout) do
    CoordinatorCall.submit(
      client,
      {:request, Opcodes.pipeline(), payload, context},
      call_timeout
    )
  end

  defp submit_fused_or_fallback(
         client,
         fused,
         pipeline_options,
         payload,
         context,
         call_timeout
       ) do
    request = {:request, FlowPushCodec.complete_and_claim_opcode(), fused, context}

    case CoordinatorCall.submit(client, request, call_timeout) do
      {:ok, {complete_section, claim_section}} ->
        {:ok,
         FlowCompleteClaimPipeline.unpack_result(
           {complete_section, claim_section},
           pipeline_options
         )}

      {:error, reason} ->
        if FlowCompleteClaimPipeline.unsupported_error?(reason) do
          submit_pipeline(client, payload, context, call_timeout)
        else
          {:error, reason}
        end

      other ->
        other
    end
  end
end
