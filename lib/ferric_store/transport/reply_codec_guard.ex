defmodule FerricStore.Transport.ReplyCodecGuard do
  @moduledoc false

  # Refuses, before it is sent, a request whose capability or compact codec the
  # server did not advertise in HELLO. Since nothing was sent, callers never
  # risk partial execution on an older server.

  alias FerricStore.Protocol.{CommandName, CommandSpec, FlowPushCodec}
  alias FerricStore.Transport.CapabilityErrors

  @complete_and_claim_opcode FlowPushCodec.complete_and_claim_opcode()
  @claim_due_opcode CommandSpec.fetch!(:flow_claim_due).opcode
  @policy_set_opcode CommandSpec.fetch!(:flow_policy_set).opcode
  @command_exec_opcode CommandSpec.fetch!(:command_exec).opcode
  @worker_opcodes [
    CommandSpec.fetch!(:flow_worker_heartbeat).opcode,
    CommandSpec.fetch!(:flow_worker_leave).opcode,
    CommandSpec.fetch!(:flow_workers).opcode
  ]
  @archive_opcodes [
    CommandSpec.fetch!(:flow_archive_status).opcode,
    CommandSpec.fetch!(:flow_archive_get).opcode,
    CommandSpec.fetch!(:flow_archive_list).opcode,
    CommandSpec.fetch!(:flow_archive_restore).opcode,
    CommandSpec.fetch!(:flow_archive_erase).opcode
  ]

  @type job :: %{
          required(:opcode) => non_neg_integer(),
          required(:payload) => term(),
          required(:compact_response_codec) => binary() | nil,
          required(:claim_preference) => boolean(),
          optional(:capabilities) => map(),
          optional(atom()) => term()
        }

  @doc "The payload to send."
  @spec check(job()) ::
          {:ok, term()}
          | {:error,
             :flow_complete_and_claim_unsupported
             | :claim_preference_unsupported
             | {atom(), binary()}}
  def check(%{payload: {:custom_payload, body, :claim_state_preference}} = job) do
    if capable?(job, :claim_state_preference),
      do: check_compact_codec(job, {:custom_payload, body}),
      else: CapabilityErrors.unsupported(:claim_state_preference)
  end

  def check(%{payload: {:custom_payload, body, :claim_both_preferences}} = job) do
    cond do
      not capable?(job, :claim_state_preference) ->
        CapabilityErrors.unsupported(:claim_state_preference)

      not job.claim_preference ->
        claim_preference_error(job.opcode)

      true ->
        check_compact_codec(job, {:custom_payload, body})
    end
  end

  def check(%{opcode: @complete_and_claim_opcode, compact_response_codec: nil}),
    do: {:error, :flow_complete_and_claim_unsupported}

  def check(%{payload: {:custom_payload, body, :claim_preference}, claim_preference: true}),
    do: {:ok, {:custom_payload, body}}

  def check(%{opcode: opcode, payload: {:custom_payload, _body, :claim_preference}}),
    do: claim_preference_error(opcode)

  def check(%{opcode: @claim_due_opcode, payload: payload} = job) when is_map(payload) do
    if non_empty_prefer_states?(payload) and not capable?(job, :claim_state_preference),
      do: CapabilityErrors.unsupported(:claim_state_preference),
      else: {:ok, payload}
  end

  def check(%{opcode: opcode, payload: payload} = job) when opcode in @worker_opcodes do
    if capable?(job, :worker_heartbeat),
      do: {:ok, payload},
      else: CapabilityErrors.unsupported(:worker_heartbeat)
  end

  def check(%{opcode: opcode, payload: payload} = job) when opcode in @archive_opcodes do
    if capable?(job, :flow_archive),
      do: {:ok, payload},
      else: CapabilityErrors.unsupported(:flow_archive)
  end

  def check(%{opcode: @policy_set_opcode, payload: payload} = job) when is_map(payload) do
    if has_archive_key?(payload) and not capable?(job, :flow_archive),
      do: CapabilityErrors.unsupported(:policy_archive),
      else: {:ok, payload}
  end

  def check(%{opcode: @command_exec_opcode, payload: payload} = job) when is_map(payload) do
    check_command_exec(payload, job)
  end

  def check(%{payload: payload}), do: {:ok, payload}

  defp check_compact_codec(%{opcode: @complete_and_claim_opcode, compact_response_codec: nil}, _),
    do: {:error, :flow_complete_and_claim_unsupported}

  defp check_compact_codec(_job, payload), do: {:ok, payload}

  defp claim_preference_error(@complete_and_claim_opcode),
    do: {:error, :flow_complete_and_claim_unsupported}

  defp claim_preference_error(_opcode), do: {:error, :claim_preference_unsupported}

  defp check_command_exec(%{"command" => cmd, "args" => args} = payload, job)
       when is_binary(cmd) and is_list(args) do
    case CommandName.normalize(cmd) do
      {:ok, normalized} -> check_text_command(normalized, args, payload, job)
      {:error, _reason} -> {:ok, payload}
    end
  end

  defp check_command_exec(payload, _job), do: {:ok, payload}

  defp check_text_command("FLOW.CLAIM_DUE", args, payload, job) do
    if CapabilityErrors.claim_text_has_prefer_states?(args) and
         not capable?(job, :claim_state_preference),
       do: CapabilityErrors.unsupported(:claim_state_preference),
       else: {:ok, payload}
  end

  defp check_text_command("FLOW.POLICY.SET", args, payload, job) do
    if CapabilityErrors.policy_set_text_has_archive?(args) and not capable?(job, :flow_archive),
      do: CapabilityErrors.unsupported(:policy_archive),
      else: {:ok, payload}
  end

  defp check_text_command(name, _args, payload, job) do
    cond do
      CapabilityErrors.worker_command?(name) and not capable?(job, :worker_heartbeat) ->
        CapabilityErrors.unsupported(:worker_heartbeat)

      CapabilityErrors.archive_command?(name) and not capable?(job, :flow_archive) ->
        CapabilityErrors.unsupported(:flow_archive)

      true ->
        {:ok, payload}
    end
  end

  defp capable?(job, key), do: job |> Map.get(:capabilities, %{}) |> Map.get(key) == true

  defp non_empty_prefer_states?(payload) do
    case Map.get(payload, "prefer_states", Map.get(payload, :prefer_states)) do
      [_ | _] -> true
      _empty -> false
    end
  end

  defp has_archive_key?(payload),
    do: Map.has_key?(payload, "archive") or Map.has_key?(payload, :archive)
end
