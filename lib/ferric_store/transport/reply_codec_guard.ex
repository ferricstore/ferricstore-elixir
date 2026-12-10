defmodule FerricStore.Transport.ReplyCodecGuard do
  @moduledoc false

  # FLOW.COMPLETE_AND_CLAIM replies only in its compact codec. A server that
  # does not advertise the codec cannot run it, so the request is refused
  # before it is sent: callers may then run the two commands without any risk
  # that the fused request already ran.

  alias FerricStore.Protocol.FlowPushCodec

  @complete_and_claim_opcode FlowPushCodec.complete_and_claim_opcode()

  @spec check(%{opcode: non_neg_integer(), compact_response_codec: binary() | nil}) ::
          :ok | {:error, :flow_complete_and_claim_unsupported}
  def check(%{opcode: @complete_and_claim_opcode, compact_response_codec: nil}),
    do: {:error, :flow_complete_and_claim_unsupported}

  def check(_job), do: :ok
end
