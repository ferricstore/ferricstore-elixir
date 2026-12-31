defmodule FerricStore.Protocol.FlowClaimPartitionsCodec do
  @moduledoc false

  # The end of a compact claim: the partitions it takes Flows from and, with
  # @prefers (0x80) and/or @prefers_states (0x40) set in their mode byte,
  # the shared window, preferred partitions, and preferred states.

  @prefers 0x80
  @prefers_states 0x40
  @default_window -1
  @max_window_ms 0xFFFF_FFFF
  @max_states 16
  @max_pairs 64

  @type custom_payload ::
          {:custom_payload, binary()}
          | {:custom_payload, binary(),
             :claim_preference | :claim_state_preference | :claim_both_preferences}

  @spec iodata(map()) :: {:ok, iodata()} | :error
  def iodata(claim) do
    with {:ok, mode, partitions} <- partitions(claim),
         do: with_preference(claim, mode, partitions)
  end

  @doc """
  The payload of a request that ends with `claim`. Tags the required server
  capability so `FerricStore.Transport.ReplyCodecGuard` refuses requests before
  they go to a server that lacks `claim_preference` or `claim_state_preference`.
  """
  @spec custom_payload(binary(), map()) :: custom_payload()
  def custom_payload(body, claim) do
    case {non_empty_list?(Map.get(claim, "prefer_partitions")),
          non_empty_list?(Map.get(claim, "prefer_states"))} do
      {false, false} -> {:custom_payload, body}
      {true, false} -> {:custom_payload, body, :claim_preference}
      {false, true} -> {:custom_payload, body, :claim_state_preference}
      {true, true} -> {:custom_payload, body, :claim_both_preferences}
    end
  end

  defp partitions(%{"partition_key" => nil}), do: {:ok, 0, []}
  defp partitions(%{"partition_key" => key}) when is_binary(key), do: {:ok, 1, bin(key)}

  defp partitions(%{"partition_key" => key}) when key in [:any, :auto, :global],
    do: {:ok, 1, bin(Atom.to_string(key))}

  defp partitions(%{"partition_key" => _other}), do: :error
  defp partitions(%{"partition_keys" => nil}), do: {:ok, 0, []}

  defp partitions(%{"partition_keys" => [_ | _] = keys}),
    do: with({:ok, encoded} <- names(keys), do: {:ok, 2, encoded})

  defp partitions(%{"partition_keys" => _other}), do: :error
  defp partitions(_claim), do: {:ok, 0, []}

  defp with_preference(claim, mode, partitions) do
    with {:ok, pref_partitions} <-
           normalize_preferred_partitions(Map.get(claim, "prefer_partitions")),
         {:ok, pref_states} <- normalize_preferred_states(Map.get(claim, "prefer_states")),
         :ok <- validate_pair_limit(pref_partitions, pref_states) do
      encode_preference(claim, mode, partitions, pref_partitions, pref_states)
    end
  end

  defp encode_preference(claim, mode, partitions, [], []) do
    if is_nil(Map.get(claim, "prefer_window_ms")),
      do: {:ok, [mode, partitions]},
      else: :error
  end

  defp encode_preference(claim, mode, partitions, pref_partitions, pref_states) do
    with {:ok, window} <- window(Map.get(claim, "prefer_window_ms")),
         {:ok, p_bit, p_iodata} <- optional_names(pref_partitions, @prefers),
         {:ok, s_bit, s_iodata} <- optional_names(pref_states, @prefers_states) do
      {:ok, [mode + p_bit + s_bit, partitions, <<window::signed-64>>, p_iodata, s_iodata]}
    end
  end

  defp normalize_preferred_partitions(nil), do: {:ok, []}
  defp normalize_preferred_partitions([]), do: {:ok, []}

  defp normalize_preferred_partitions(list) when is_list(list) do
    if Enum.all?(list, &non_empty_binary?/1), do: {:ok, list}, else: :error
  end

  defp normalize_preferred_partitions(_other), do: :error

  defp normalize_preferred_states(nil), do: {:ok, []}
  defp normalize_preferred_states([]), do: {:ok, []}

  defp normalize_preferred_states(list) when is_list(list) and length(list) <= @max_states do
    if Enum.all?(list, &valid_state_name?/1) and MapSet.size(MapSet.new(list)) == length(list),
      do: {:ok, list},
      else: :error
  end

  defp normalize_preferred_states(_other), do: :error

  defp validate_pair_limit(pref_partitions, pref_states) do
    p_count = pref_partitions |> MapSet.new() |> MapSet.size() |> max(1)
    s_count = pref_states |> length() |> max(1)
    if p_count * s_count <= @max_pairs, do: :ok, else: :error
  end

  defp optional_names([], _bit), do: {:ok, 0, []}

  defp optional_names(list, bit) do
    with {:ok, encoded} <- names(list), do: {:ok, bit, encoded}
  end

  defp window(nil), do: {:ok, @default_window}
  defp window(ms) when is_integer(ms) and ms > 0 and ms <= @max_window_ms, do: {:ok, ms}
  defp window(_other), do: :error

  defp names(names) do
    if Enum.all?(names, &is_binary/1),
      do: {:ok, [<<length(names)::32>>, Enum.map(names, &bin/1)]},
      else: :error
  end

  defp valid_state_name?(value),
    do: non_empty_binary?(value) and value != "running" and not any_state?(value)

  defp any_state?(<<a, n, y>>) when a in [?a, ?A] and n in [?n, ?N] and y in [?y, ?Y], do: true
  defp any_state?(_value), do: false

  defp non_empty_binary?(value), do: is_binary(value) and value != ""
  defp non_empty_list?([_ | _]), do: true
  defp non_empty_list?(_other), do: false

  defp bin(value), do: [<<byte_size(value)::32>>, value]
end
