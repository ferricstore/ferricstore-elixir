defmodule FerricStore.Protocol.CompactFlowPushDecoder do
  @moduledoc false

  alias FerricStore.Protocol.{CompactClaimDecoder, CompactValueDecoder, FlowPushCodec}

  @max_collection_items FerricStore.RequestLimits.max_batch_items()
  @complete_and_claim_opcode FlowPushCodec.complete_and_claim_opcode()
  @push_batch_opcode FlowPushCodec.batch_opcode()

  @spec decode(non_neg_integer(), binary(), CompactClaimDecoder.mode() | nil) ::
          {:ok, term()} | {:error, term()}
  def decode(opcode, payload, mode \\ nil)

  def decode(@complete_and_claim_opcode, <<0x8A, rest::binary>>, mode),
    do: decode_complete_and_claim(rest, mode)

  def decode(@push_batch_opcode, <<0x8B, rest::binary>>, mode),
    do: decode_push_batch(rest, mode)

  def decode(_opcode, _payload, _mode), do: {:error, :invalid_compact_flow_push_response}

  @spec decode_complete_and_claim(binary()) ::
          {:ok, {term(), term()}} | {:error, term()}
  def decode_complete_and_claim(bytes), do: decode_complete_and_claim(bytes, nil)

  @spec decode_complete_and_claim(binary(), CompactClaimDecoder.mode() | nil) ::
          {:ok, {term(), term()}} | {:error, term()}
  def decode_complete_and_claim(bytes, mode) when is_binary(bytes) do
    with {:ok, complete_result, rest} <- decode_complete_section(bytes),
         {:ok, claim_result} <- decode_claim_section(rest, mode) do
      {:ok, {complete_result, claim_result}}
    end
  end

  def decode_complete_and_claim(_bytes, _mode),
    do: {:error, :invalid_compact_complete_and_claim}

  @spec decode_push_batch(binary()) ::
          {:ok,
           {:jobs, non_neg_integer(), [list()]}
           | {:terminated, non_neg_integer(), non_neg_integer(), binary()}}
          | {:error, term()}
  def decode_push_batch(bytes), do: decode_push_batch(bytes, nil)

  @spec decode_push_batch(binary(), CompactClaimDecoder.mode() | nil) ::
          {:ok,
           {:jobs, non_neg_integer(), [list()]}
           | {:terminated, non_neg_integer(), non_neg_integer(), binary()}}
          | {:error, term()}
  def decode_push_batch(<<subscription_id::64, 0, rest::binary>>, mode) do
    with {:ok, jobs} <- decode_jobs(rest, mode) do
      {:ok, {:jobs, subscription_id, jobs}}
    end
  end

  def decode_push_batch(<<subscription_id::64, 1, status::16, rest::binary>>, _mode) do
    case CompactValueDecoder.read_binary(rest) do
      {:ok, message, <<>>} -> {:ok, {:terminated, subscription_id, status, message}}
      _invalid -> {:error, :invalid_compact_push_batch}
    end
  end

  def decode_push_batch(_bytes, _mode), do: {:error, :invalid_compact_push_batch}

  defp decode_complete_section(<<0, count::32, rest::binary>>)
       when count <= @max_collection_items do
    value = if count == 0, do: [], else: "OK"
    {:ok, {:ok, value}, rest}
  end

  defp decode_complete_section(<<0, _count::32, _rest::binary>>),
    do: {:error, :collection_too_large}

  defp decode_complete_section(<<1, count::32, rest::binary>>)
       when count <= @max_collection_items do
    with {:ok, outcomes, tail} <- decode_complete_items(count, rest, []) do
      {:ok, {:ok, outcomes}, tail}
    end
  end

  defp decode_complete_section(<<1, _count::32, _rest::binary>>),
    do: {:error, :collection_too_large}

  defp decode_complete_section(<<2, status::16, rest::binary>>) do
    case CompactValueDecoder.read_binary(rest) do
      {:ok, message, tail} -> {:ok, {:error, {status, message}}, tail}
      _invalid -> {:error, :invalid_compact_complete_and_claim}
    end
  end

  defp decode_complete_section(_bytes), do: {:error, :invalid_compact_complete_and_claim}

  defp decode_complete_items(0, rest, acc), do: {:ok, Enum.reverse(acc), rest}

  defp decode_complete_items(count, <<0, rest::binary>>, acc),
    do: decode_complete_items(count - 1, rest, ["ok" | acc])

  defp decode_complete_items(count, <<1, rest::binary>>, acc) do
    case CompactValueDecoder.read_binary(rest) do
      {:ok, message, tail} ->
        decode_complete_items(count - 1, tail, [["error", message] | acc])

      _invalid ->
        {:error, :invalid_compact_complete_and_claim}
    end
  end

  defp decode_complete_items(_count, _bytes, _acc),
    do: {:error, :invalid_compact_complete_and_claim}

  defp decode_claim_section(<<0, rest::binary>>, mode) do
    with {:ok, jobs} <- decode_jobs(rest, mode) do
      {:ok, {:ok, jobs}}
    end
  end

  defp decode_claim_section(<<1, status::16, rest::binary>>, _mode) do
    case CompactValueDecoder.read_binary(rest) do
      {:ok, message, <<>>} -> {:ok, {:error, {status, message}}}
      _invalid -> {:error, :invalid_compact_complete_and_claim}
    end
  end

  defp decode_claim_section(_bytes, _mode), do: {:error, :invalid_compact_complete_and_claim}

  defp decode_jobs(bytes, nil), do: CompactClaimDecoder.decode(bytes)
  defp decode_jobs(bytes, mode), do: CompactClaimDecoder.decode(bytes, mode)
end
