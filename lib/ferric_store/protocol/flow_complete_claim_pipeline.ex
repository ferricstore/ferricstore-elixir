defmodule FerricStore.Protocol.FlowCompleteClaimPipeline do
  @moduledoc false

  alias FerricStore.Protocol.{CommandName, CommandSpec, FlowPushCodec}
  alias FerricStore.Types

  @complete_many_opcode CommandSpec.fetch!(:flow_complete_many).opcode
  @claim_due_opcode CommandSpec.fetch!(:flow_claim_due).opcode

  @spec build(list(), keyword()) :: {:ok, binary()} | :fallback
  def build([first, second], pipeline_options) when is_list(pipeline_options) do
    if Keyword.has_key?(pipeline_options, :request_context) do
      :fallback
    else
      with {:ok, complete_payload} <-
             extract_payload(first, @complete_many_opcode, "FLOW.COMPLETE_MANY"),
           {:ok, claim_payload} <- extract_payload(second, @claim_due_opcode, "FLOW.CLAIM_DUE"),
           {:ok, body} <-
             FlowPushCodec.complete_and_claim_payload(complete_payload, claim_payload) do
        {:ok, body}
      else
        _other -> :fallback
      end
    end
  end

  def build(_commands, _pipeline_options), do: :fallback

  @spec unpack_result({term(), term()}, keyword()) :: list()
  def unpack_result({complete_section, claim_section}, pipeline_options) do
    compact? = Keyword.get(pipeline_options, :return) in [:compact, "compact"]

    if compact? do
      [compact_item(complete_section), compact_item(claim_section)]
    else
      [pair_item(complete_section), pair_item(claim_section)]
    end
  end

  @spec unsupported_error?(term()) :: boolean()
  def unsupported_error?(:unadvertised_compact_response), do: true
  def unsupported_error?({:error, reason}), do: unsupported_error?(reason)

  def unsupported_error?({status, msg}) when is_atom(status) and is_binary(msg),
    do: unsupported_msg?(msg)

  def unsupported_error?(msg) when is_binary(msg), do: unsupported_msg?(msg)
  def unsupported_error?(_other), do: false

  defp unsupported_msg?(msg) do
    down = String.downcase(msg)

    String.contains?(down, "unknown opcode") or
      String.contains?(down, "unsupported") or
      String.contains?(down, "not supported") or
      String.contains?(down, "custom payload")
  end

  defp pair_item({:ok, value}), do: ["ok", value]
  defp pair_item({:error, {4, message}}), do: ["busy", message]
  defp pair_item({:error, {_status, message}}), do: ["error", message]

  defp compact_item({:ok, value}), do: value
  defp compact_item({:error, {_status, message}}), do: %{"error" => message}

  defp extract_payload({opcode, payload}, expected_opcode, expected_name) when is_map(payload) do
    if matches_command?(opcode, expected_opcode, expected_name),
      do: normalize_map(payload),
      else: :fallback
  end

  defp extract_payload(%{} = command, expected_opcode, expected_name) do
    opcode = Types.get(command, :opcode)
    body = Types.get(command, :body)
    lane_id = Types.get(command, :lane_id)
    request_id = Types.get(command, :request_id)

    if is_map(body) and lane_id in [nil, 1] and is_nil(request_id) and
         matches_command?(opcode, expected_opcode, expected_name),
       do: normalize_map(body),
       else: :fallback
  end

  defp extract_payload(_command, _expected_opcode, _expected_name), do: :fallback

  defp matches_command?(opcode, expected_opcode, _expected_name) when opcode == expected_opcode,
    do: true

  defp matches_command?(:flow_complete_many, @complete_many_opcode, _name), do: true
  defp matches_command?(:flow_claim_due, @claim_due_opcode, _name), do: true

  defp matches_command?(name, _expected_opcode, expected_name) when is_binary(name),
    do: match?({:ok, ^expected_name}, CommandName.normalize(name))

  defp matches_command?(_other, _expected_opcode, _expected_name), do: false

  defp normalize_map(map) do
    case Types.normalize_map_keys_result(map) do
      {:ok, normalized} -> {:ok, normalized}
      {:error, _reason} -> :fallback
    end
  end
end
