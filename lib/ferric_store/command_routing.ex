defmodule FerricStore.CommandRouting do
  @moduledoc """
  Extracts shard routing keys and blocking/pipeline classifications for native
  `COMMAND_EXEC` commands, matching FerricStore 0.12.16+ command coverage
  (sorted-set algebra/lex/blocking pops, stream consumer groups, Redis survey
  commands, and sharded Pub/Sub).
  """

  alias FerricStore.CommandRouting.Catalog
  alias FerricStore.Protocol.CommandName
  alias FerricStore.RoutingSlot

  @spec route_keys(binary(), list()) :: [binary()]
  def route_keys(command, args) when is_binary(command) and is_list(args) do
    case CommandName.normalize(command) do
      {:ok, normalized} -> extract_keys(normalized, args)
      {:error, _reason} -> []
    end
  end

  def route_keys(_command, _args), do: []

  @spec single_route_key(binary(), list()) :: {:ok, binary()} | :none
  def single_route_key(command, args) do
    case route_keys(command, args) do
      [first | rest] when is_binary(first) and first != "" ->
        if same_slot?(first, rest), do: {:ok, first}, else: :none

      _empty ->
        :none
    end
  end

  @spec session_only?(binary()) :: boolean()
  def session_only?(command) when is_binary(command) do
    case CommandName.normalize(command) do
      {:ok, normalized} -> Catalog.session_only?(normalized)
      {:error, _reason} -> false
    end
  end

  def session_only?(_command), do: false

  @spec pipeline_forbidden?(binary()) :: boolean()
  def pipeline_forbidden?(command) when is_binary(command) do
    case CommandName.normalize(command) do
      {:ok, normalized} -> Catalog.pipeline_forbidden?(normalized)
      {:error, _reason} -> false
    end
  end

  def pipeline_forbidden?(_command), do: false

  @spec blocks_forever?(binary(), list()) :: boolean()
  def blocks_forever?(command, args) when is_binary(command) and is_list(args) do
    case CommandName.normalize(command) do
      {:ok, cmd} when cmd in ["BLPOP", "BRPOP", "BLMOVE", "BRPOPLPUSH", "BZPOPMIN", "BZPOPMAX"] ->
        args != [] and zero_timeout?(List.last(args))

      {:ok, cmd} when cmd in ["BLMPOP", "BZMPOP"] ->
        case args do
          [timeout | _rest] -> zero_timeout?(timeout)
          [] -> false
        end

      {:ok, cmd} when cmd in ["XREAD", "XREADGROUP"] ->
        stream_blocks_forever?(cmd, args)

      _other ->
        false
    end
  end

  def blocks_forever?(_command, _args), do: false

  defp extract_keys("BITOP", [_op | keys]), do: binary_keys(keys)
  defp extract_keys("SORT", args), do: args |> Catalog.sort_keys() |> binary_keys()

  defp extract_keys(cmd, [_, key | _]) when cmd in ["OBJECT", "XGROUP", "XINFO"],
    do: binary_keys([key])

  defp extract_keys("MEMORY", [sub, key | _]) do
    if normalize_token(sub) == "USAGE", do: binary_keys([key]), else: []
  end

  defp extract_keys(cmd, args) when cmd in ["XREAD", "XREADGROUP"],
    do: args |> Catalog.stream_keys() |> binary_keys()

  defp extract_keys(cmd, args) do
    if Catalog.control?(cmd), do: [], else: extract_multi_or_single(cmd, args)
  end

  defp extract_multi_or_single(cmd, args) do
    cond do
      Catalog.pair_keys?(cmd) -> args |> Enum.take_every(2) |> binary_keys()
      Catalog.all_keys?(cmd) -> binary_keys(args)
      Catalog.two_keys?(cmd) -> args |> Enum.take(2) |> binary_keys()
      Catalog.blocking_tail_keys?(cmd) -> args |> Enum.drop(-1) |> binary_keys()
      true -> extract_counted_or_first(cmd, args)
    end
  end

  defp extract_counted_or_first(cmd, args) do
    cond do
      Catalog.counted_keys?(cmd) -> counted_keys(cmd, args)
      Catalog.dest_counted_keys?(cmd) -> dest_counted_keys(args)
      Catalog.first_key?(cmd) -> args |> Enum.take(1) |> binary_keys()
      true -> []
    end
  end

  defp counted_keys(cmd, [_timeout, count | rest]) when cmd in ["BLMPOP", "BZMPOP"],
    do: take_counted(count, rest)

  defp counted_keys(_cmd, [count | rest]), do: take_counted(count, rest)
  defp counted_keys(_cmd, _args), do: []

  defp dest_counted_keys([dest, count | rest]) do
    case parse_non_neg_int(count) do
      {:ok, n} -> binary_keys([dest | Enum.take(rest, n)])
      :error -> []
    end
  end

  defp dest_counted_keys(_args), do: []

  defp take_counted(count, rest) do
    case parse_non_neg_int(count) do
      {:ok, n} -> rest |> Enum.take(n) |> binary_keys()
      :error -> []
    end
  end

  defp stream_blocks_forever?("XREADGROUP", [group, _name, _consumer | rest]) do
    if normalize_token(group) == "GROUP", do: stream_block_zero?(rest), else: false
  end

  defp stream_blocks_forever?("XREAD", args), do: stream_block_zero?(args)
  defp stream_blocks_forever?(_cmd, _args), do: false

  defp stream_block_zero?([]), do: false

  defp stream_block_zero?([token | rest]) do
    case normalize_token(token) do
      "STREAMS" -> false
      "BLOCK" -> match?([t | _] when t != nil, rest) and zero_timeout?(hd(rest))
      "COUNT" -> stream_block_zero?(Enum.drop(rest, 1))
      "NOACK" -> stream_block_zero?(rest)
      _other -> false
    end
  end

  defp zero_timeout?(0), do: true
  defp zero_timeout?(value) when is_float(value), do: value == 0.0

  defp zero_timeout?(value) when is_binary(value),
    do: match?({num, ""} when num == 0.0, Float.parse(value))

  defp zero_timeout?(_value), do: false

  defp same_slot?(first, rest) do
    slot = RoutingSlot.for_key(first)
    Enum.all?(rest, &(is_binary(&1) and &1 != "" and RoutingSlot.for_key(&1) == slot))
  end

  defp parse_non_neg_int(n) when is_integer(n) and n >= 0, do: {:ok, n}

  defp parse_non_neg_int(bin) when is_binary(bin) do
    case Integer.parse(bin) do
      {n, ""} when n >= 0 -> {:ok, n}
      _other -> :error
    end
  end

  defp parse_non_neg_int(_other), do: :error
  defp normalize_token(val) when is_binary(val), do: String.upcase(val)
  defp normalize_token(_val), do: nil
  defp binary_keys(list), do: Enum.filter(list, &(is_binary(&1) and &1 != ""))
end
