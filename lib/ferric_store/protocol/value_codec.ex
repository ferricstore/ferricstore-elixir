defmodule FerricStore.Protocol.ValueCodec do
  @moduledoc false

  alias FerricStore.BinaryDetacher
  alias FerricStore.Protocol.{BoundedValueEncoder, ValueEncoder, ValueSizer}
  alias FerricStore.RequestLimits

  @max_collection_items RequestLimits.max_batch_items()
  @max_value_depth 64

  @spec encode(term()) :: binary()
  defdelegate encode(value), to: ValueEncoder

  @doc false
  @spec encode_iodata(term()) :: iodata()
  defdelegate encode_iodata(value), to: ValueEncoder

  @doc false
  @spec encode_iodata(term(), non_neg_integer()) ::
          {:ok, iodata(), non_neg_integer()} | {:error, :too_large}
  defdelegate encode_iodata(value, max_bytes), to: BoundedValueEncoder

  @doc false
  @spec encode_iodata_at_depth(term(), non_neg_integer(), non_neg_integer()) ::
          {:ok, iodata(), non_neg_integer()} | {:error, :too_large}
  defdelegate encode_iodata_at_depth(value, depth, max_bytes), to: BoundedValueEncoder

  @doc false
  @spec encoded_size(term(), non_neg_integer()) ::
          {:ok, non_neg_integer()} | {:error, :too_large}
  defdelegate encoded_size(value, max_bytes), to: ValueSizer

  @spec decode(binary(), keyword()) :: {:ok, term(), binary()} | {:error, term()}
  def decode(bytes, opts \\ []) when is_binary(bytes) and is_list(opts) do
    duplicate_keys = Keyword.get(opts, :duplicate_keys, :strict)

    case decode_with_budget(bytes, @max_collection_items, duplicate_keys) do
      {:ok, value, rest, _remaining_items} -> {:ok, value, rest}
      {:error, _reason} = error -> error
    end
  end

  @doc false
  @spec decode_with_budget(binary(), non_neg_integer(), :strict | :first_wins) ::
          {:ok, term(), binary(), non_neg_integer()} | {:error, term()}
  def decode_with_budget(bytes, remaining_items, duplicate_keys \\ :strict)
      when is_binary(bytes) and is_integer(remaining_items) and remaining_items >= 0 and
             duplicate_keys in [:strict, :first_wins],
      do: do_decode(bytes, 0, remaining_items, duplicate_keys)

  defp do_decode(<<0, rest::binary>>, _depth, remaining, _dup), do: {:ok, nil, rest, remaining}
  defp do_decode(<<1, rest::binary>>, _depth, remaining, _dup), do: {:ok, true, rest, remaining}
  defp do_decode(<<2, rest::binary>>, _depth, remaining, _dup), do: {:ok, false, rest, remaining}

  defp do_decode(<<3, value::signed-64, rest::binary>>, _depth, remaining, _dup),
    do: {:ok, value, rest, remaining}

  defp do_decode(
         <<4, length::32, bytes::binary-size(length), rest::binary>>,
         _depth,
         remaining,
         _dup
       ),
       do: {:ok, BinaryDetacher.detach(bytes), rest, remaining}

  defp do_decode(<<7, value::float-64, rest::binary>>, _depth, remaining, _dup),
    do: {:ok, value, rest, remaining}

  defp do_decode(<<8, value::unsigned-64, rest::binary>>, _depth, remaining, _dup),
    do: {:ok, value, rest, remaining}

  defp do_decode(<<type, count::32, _rest::binary>>, _depth, remaining, _dup)
       when type in [5, 6] and
              (count > @max_collection_items or count > remaining),
       do: {:error, :collection_too_large}

  defp do_decode(<<5, count::32, rest::binary>>, depth, remaining, dup)
       when depth < @max_value_depth,
       do: decode_list(count, rest, [], depth + 1, remaining - count, dup)

  defp do_decode(<<6, count::32, rest::binary>>, depth, remaining, dup)
       when depth < @max_value_depth,
       do: decode_map(count, rest, %{}, depth + 1, remaining - count, dup)

  defp do_decode(<<type, _count::32, _rest::binary>>, _depth, _remaining, _dup)
       when type in [5, 6],
       do: {:error, :value_nesting_too_deep}

  defp do_decode(_bytes, _depth, _remaining, _dup), do: {:error, :invalid_value}

  defp decode_list(0, rest, acc, _depth, remaining, _dup),
    do: {:ok, Enum.reverse(acc), rest, remaining}

  defp decode_list(count, bytes, acc, depth, remaining, dup) do
    with {:ok, value, rest, remaining} <- do_decode(bytes, depth, remaining, dup) do
      decode_list(count - 1, rest, [value | acc], depth, remaining, dup)
    end
  end

  defp decode_map(0, rest, acc, _depth, remaining, _dup), do: {:ok, acc, rest, remaining}

  defp decode_map(
         count,
         <<key_length::32, key::binary-size(key_length), rest::binary>>,
         acc,
         depth,
         remaining,
         :strict
       ) do
    key = BinaryDetacher.detach(key)

    if Map.has_key?(acc, key) do
      {:error, {:duplicate_map_key, %{bytes: byte_size(key)}}}
    else
      with {:ok, value, rest, remaining} <- do_decode(rest, depth, remaining, :strict) do
        decode_map(count - 1, rest, Map.put(acc, key, value), depth, remaining, :strict)
      end
    end
  end

  # Of several values for one key in an error frame the first counts: FerricStore 0.12.26
  # and older send the code of a governance refusal, and then a general one (fixed in 0.12.27).
  defp decode_map(
         count,
         <<key_length::32, key::binary-size(key_length), rest::binary>>,
         acc,
         depth,
         remaining,
         :first_wins
       ) do
    key = BinaryDetacher.detach(key)

    with {:ok, value, rest, remaining} <- do_decode(rest, depth, remaining, :first_wins) do
      decode_map(count - 1, rest, Map.put_new(acc, key, value), depth, remaining, :first_wins)
    end
  end

  defp decode_map(_count, _bytes, _acc, _depth, _remaining, _dup), do: {:error, :invalid_map}
end
