defmodule FerricStore.Protocol.FlowClaimPartitionsCodec do
  @moduledoc false

  # The end of a compact claim: the partitions it takes Flows from and, with
  # @prefers set in their mode byte, the window and partitions it prefers.

  @prefers 0x80
  @default_window -1
  @max_window_ms 0xFFFF_FFFF

  @spec iodata(map()) :: {:ok, iodata()} | :error
  def iodata(claim) do
    with {:ok, mode, partitions} <- partitions(claim),
         do: with_preference(claim, mode, partitions)
  end

  @doc """
  The payload of a request that ends with `claim`. Only a server with the
  claim_preference capability reads a claim that prefers;
  `FerricStore.Transport.ReplyCodecGuard` refuses it before it goes to another.
  """
  @spec custom_payload(binary(), map()) ::
          {:custom_payload, binary()} | {:custom_payload, binary(), :claim_preference}
  def custom_payload(body, claim) do
    if Map.get(claim, "prefer_partitions") in [nil, []],
      do: {:custom_payload, body},
      else: {:custom_payload, body, :claim_preference}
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

  defp with_preference(%{"prefer_partitions" => [_ | _] = preferred} = claim, mode, partitions) do
    with {:ok, window} <- window(Map.get(claim, "prefer_window_ms")),
         {:ok, encoded} <- names(preferred),
         do: {:ok, [mode + @prefers, partitions, <<window::signed-64>>, encoded]}
  end

  defp with_preference(claim, mode, partitions) do
    if Map.get(claim, "prefer_partitions") in [nil, []] and
         is_nil(Map.get(claim, "prefer_window_ms")),
       do: {:ok, [mode, partitions]},
       else: :error
  end

  defp window(nil), do: {:ok, @default_window}
  defp window(ms) when is_integer(ms) and ms > 0 and ms <= @max_window_ms, do: {:ok, ms}
  defp window(_other), do: :error

  defp names(names) do
    if Enum.all?(names, &is_binary/1),
      do: {:ok, [<<length(names)::32>>, Enum.map(names, &bin/1)]},
      else: :error
  end

  defp bin(value), do: [<<byte_size(value)::32>>, value]
end
