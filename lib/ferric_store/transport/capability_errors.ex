defmodule FerricStore.Transport.CapabilityErrors do
  @moduledoc false

  alias FerricStore.Error
  alias FerricStore.HTTP.Error, as: HTTPError
  alias FerricStore.Protocol.CommandName

  @worker_commands MapSet.new(["FLOW.WORKER_HEARTBEAT", "FLOW.WORKER_LEAVE", "FLOW.WORKERS"])
  @archive_commands MapSet.new([
                      "FLOW.ARCHIVE.STATUS",
                      "FLOW.ARCHIVE.GET",
                      "FLOW.ARCHIVE.LIST",
                      "FLOW.ARCHIVE.RESTORE",
                      "FLOW.ARCHIVE.ERASE"
                    ])

  @spec unsupported(:claim_state_preference | :worker_heartbeat | :flow_archive | :policy_archive) ::
          {:error, {atom(), binary()}}
  def unsupported(:claim_state_preference),
    do:
      {:error,
       {:claim_state_preference_unsupported,
        "prefer_states requires ferricstore2 0.2.18 or newer"}}

  def unsupported(:worker_heartbeat),
    do:
      {:error,
       {:worker_heartbeat_unsupported, "worker heartbeat requires ferricstore2 0.2.18 or newer"}}

  def unsupported(:flow_archive),
    do:
      {:error, {:flow_archive_unsupported, "flow archive requires ferricstore2 0.2.18 or newer"}}

  def unsupported(:policy_archive),
    do:
      {:error,
       {:flow_archive_unsupported, "policy archive requires ferricstore2 0.2.18 or newer"}}

  @spec policy_set_text_has_archive?(term()) :: boolean()
  def policy_set_text_has_archive?([_type | args]) when is_list(args) do
    args
    |> Enum.take_every(2)
    |> Enum.any?(&(is_binary(&1) and String.upcase(&1) == "ARCHIVE"))
  end

  def policy_set_text_has_archive?(_args), do: false

  @spec claim_text_has_prefer_states?(term()) :: boolean()
  def claim_text_has_prefer_states?(args) when is_list(args) do
    Enum.any?(args, &(is_binary(&1) and String.upcase(&1) == "PREFER_STATES"))
  end

  def claim_text_has_prefer_states?(_args), do: false

  @spec worker_command?(binary()) :: boolean()
  def worker_command?(name), do: MapSet.member?(@worker_commands, name)

  @spec archive_command?(binary()) :: boolean()
  def archive_command?(name), do: MapSet.member?(@archive_commands, name)

  @spec translate_http(term(), term()) :: term()
  def translate_http(command, {:error, reason} = error) do
    case extract_message(reason) do
      message when is_binary(message) -> translate_command_error(command, message, error)
      nil -> error
    end
  end

  def translate_http(_command, result), do: result

  defp translate_command_error(%{"command" => name, "payload" => payload}, message, original)
       when is_binary(name) and is_map(payload) do
    case CommandName.normalize(name) do
      {:ok, normalized} -> translate_typed(normalized, payload, message, original)
      {:error, _reason} -> original
    end
  end

  defp translate_command_error([name | args], message, original)
       when is_binary(name) and is_list(args) do
    case CommandName.normalize(name) do
      {:ok, normalized} -> translate_text(normalized, args, message, original)
      {:error, _reason} -> original
    end
  end

  defp translate_command_error(_command, _message, original), do: original

  defp translate_typed("FLOW.CLAIM_DUE", payload, message, original) do
    if has_prefer_states?(payload) and unknown_option_message?(message, "prefer_states"),
      do: with_detail(:claim_state_preference, message),
      else: original
  end

  defp translate_typed("FLOW.POLICY.SET", payload, message, original) do
    if has_archive_key?(payload) and unknown_policy_archive?(message),
      do: with_detail(:policy_archive, message),
      else: original
  end

  defp translate_typed(name, _payload, message, original),
    do: translate_command_name(name, message, original)

  defp translate_text("FLOW.CLAIM_DUE", args, message, original) do
    if claim_text_has_prefer_states?(args) and unknown_option_message?(message, "prefer_states"),
      do: with_detail(:claim_state_preference, message),
      else: original
  end

  defp translate_text("FLOW.POLICY.SET", args, message, original) do
    if policy_set_text_has_archive?(args) and unknown_policy_archive?(message),
      do: with_detail(:policy_archive, message),
      else: original
  end

  defp translate_text(name, _args, message, original),
    do: translate_command_name(name, message, original)

  defp translate_command_name(name, message, original) do
    cond do
      worker_command?(name) and unknown_command_message?(message) ->
        with_detail(:worker_heartbeat, message)

      archive_command?(name) and unknown_command_message?(message) ->
        with_detail(:flow_archive, message)

      true ->
        original
    end
  end

  defp with_detail(kind, server_message) do
    {:error, {tag, base}} = unsupported(kind)
    {:error, {tag, "#{base} (server returned: #{server_message})"}}
  end

  defp has_prefer_states?(payload) do
    case Map.get(payload, "prefer_states", Map.get(payload, :prefer_states)) do
      [_ | _] -> true
      _empty -> false
    end
  end

  defp has_archive_key?(payload),
    do: Map.has_key?(payload, "archive") or Map.has_key?(payload, :archive)

  defp unknown_option_message?(message, option) do
    lower = String.downcase(message)

    String.contains?(lower, option) and
      (String.contains?(lower, "unknown") or String.contains?(lower, "unsupported") or
         String.contains?(lower, "unrecognized"))
  end

  defp unknown_policy_archive?(message) do
    lower = String.downcase(message)

    String.contains?(lower, "archive") and
      (String.contains?(lower, "has no option") or String.contains?(lower, "unknown") or
         String.contains?(lower, "unsupported"))
  end

  defp unknown_command_message?(message) do
    lower = String.downcase(message)

    String.contains?(lower, "unknown command") or String.contains?(lower, "unsupported command") or
      String.contains?(lower, "unsupported opcode") or String.contains?(lower, "unknown opcode")
  end

  defp extract_message(%Error{raw: raw, message: msg}), do: extract_message(raw) || msg

  defp extract_message(%HTTPError{details: details, message: msg}),
    do: extract_message(details) || msg

  defp extract_message({:retry_failed, _first, last}), do: extract_message(last)
  defp extract_message({status, payload}) when is_atom(status), do: extract_message(payload)
  defp extract_message(%{"message" => msg}) when is_binary(msg), do: msg
  defp extract_message(%{message: msg}) when is_binary(msg), do: msg
  defp extract_message(msg) when is_binary(msg), do: msg
  defp extract_message(_other), do: nil
end
