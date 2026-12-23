defmodule FerricStore.Transport.ReplyCodecGuard do
  @moduledoc false

  # Refuses, before it is sent, a compact request the server cannot run.
  #
  # FLOW.COMPLETE_AND_CLAIM replies only in its compact codec, so a server that
  # does not advertise the codec cannot run it. A compact claim that prefers
  # partitions needs the claim_preference capability. Since nothing was sent,
  # callers may run the two commands without any risk that the fused request
  # already ran.

  alias FerricStore.Protocol.FlowPushCodec

  @complete_and_claim_opcode FlowPushCodec.complete_and_claim_opcode()

  @type job :: %{
          required(:opcode) => non_neg_integer(),
          required(:payload) => term(),
          required(:compact_response_codec) => binary() | nil,
          required(:claim_preference) => boolean(),
          optional(atom()) => term()
        }

  @doc "The payload to send."
  @spec check(job()) ::
          {:ok, term()}
          | {:error, :flow_complete_and_claim_unsupported | :claim_preference_unsupported}
  def check(%{opcode: @complete_and_claim_opcode, compact_response_codec: nil}),
    do: {:error, :flow_complete_and_claim_unsupported}

  def check(%{payload: {:custom_payload, body, :claim_preference}, claim_preference: true}),
    do: {:ok, {:custom_payload, body}}

  def check(%{opcode: opcode, payload: {:custom_payload, _body, :claim_preference}}) do
    if opcode == @complete_and_claim_opcode,
      do: {:error, :flow_complete_and_claim_unsupported},
      else: {:error, :claim_preference_unsupported}
  end

  def check(%{payload: payload}), do: {:ok, payload}
end
