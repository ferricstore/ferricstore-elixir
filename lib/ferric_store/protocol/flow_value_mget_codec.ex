defmodule FerricStore.Protocol.FlowValueMgetCodec do
  @moduledoc false

  alias FerricStore.RequestLimits

  @tag 0x9D
  @max_items RequestLimits.max_batch_items()
  @omitted_max_bytes -9_223_372_036_854_775_808
  @max_signed_64 9_223_372_036_854_775_807

  @spec payload(map()) :: {:ok, binary()} | :error
  def payload(payload) do
    case iodata_payload(payload) do
      {:ok, iodata} -> {:ok, IO.iodata_to_binary(iodata)}
      :error -> :error
    end
  end

  @spec iodata_payload(map()) :: {:ok, iodata()} | :error
  def iodata_payload(%{"refs" => refs} = payload) when is_list(refs) do
    with :ok <- allowed_keys(payload),
         {:ok, limit} <- encode_max_bytes(Map.get(payload, "max_bytes")),
         {:ok, encoded_refs, count} <- encode_refs(refs, [], 0) do
      {:ok, [<<@tag, limit::signed-64, count::unsigned-32>>, encoded_refs]}
    else
      _error -> :error
    end
  end

  def iodata_payload(_payload), do: :error

  defp allowed_keys(payload) when map_size(payload) == 1, do: :ok

  defp allowed_keys(payload) when map_size(payload) == 2 do
    if Map.has_key?(payload, "max_bytes"), do: :ok, else: :error
  end

  defp allowed_keys(_payload), do: :error

  defp encode_max_bytes(nil), do: {:ok, @omitted_max_bytes}

  defp encode_max_bytes(limit)
       when is_integer(limit) and limit >= 0 and limit <= @max_signed_64,
       do: {:ok, limit}

  defp encode_max_bytes(_limit), do: :error

  defp encode_refs([], acc, count) when count > 0, do: {:ok, Enum.reverse(acc), count}
  defp encode_refs([], _acc, 0), do: :error

  defp encode_refs([ref | rest], acc, count)
       when is_binary(ref) and byte_size(ref) <= 0xFFFF_FFFF and count < @max_items do
    encode_refs(rest, [[<<byte_size(ref)::unsigned-32>>, ref] | acc], count + 1)
  end

  defp encode_refs(_refs, _acc, _count), do: :error
end
