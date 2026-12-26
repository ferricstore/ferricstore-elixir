defmodule FerricStore.Check.SQL.Amount do
  @moduledoc false

  # Whether what comes after SET changes a value by an amount, as in `amount = amount - 1`.

  alias FerricStore.Check.SQL.Tokens

  # What ends the list of changes after SET.
  @after_set ["from", "limit", "order", "output", "returning", "where"]
  @signs ["*", "+", "-", "/", "||"]
  @or_zero ["coalesce", "ifnull", "isnull", "nvl"]

  @doc "The first such change, as it is written."
  @spec change(binary(), [Tokens.token()]) :: binary() | nil
  def change(sql, tokens) do
    {changes, condition} = Enum.split(tokens, Tokens.find(tokens, @after_set) || length(tokens))

    {by_amount, fixed} =
      changes
      |> Tokens.split(",")
      |> Enum.flat_map(&column/1)
      |> Enum.split_with(fn {column, value, _part} -> uses_itself?(column, value) end)

    fixed = for {column, _value, _part} <- fixed, do: column

    # `SET state = 'paid', ... WHERE state = 'open'` finds nothing the second time.
    if not Enum.any?(condition, &(Tokens.name?(&1) and &1.text in fixed)),
      do: List.first(for {_column, _value, part} <- by_amount, do: written(sql, part))
  end

  defp column(part) do
    case Enum.split_while(part, &(&1.text != "=")) do
      {[_one | _more] = before, [_equals | value]} ->
        name = List.last(before)
        if Tokens.name?(name), do: [{name.text, value, part}], else: []

      _no_change ->
        []
    end
  end

  defp written(sql, part) do
    start = hd(part).start
    text = binary_part(sql, start, List.last(part).stop - start)
    text |> String.split() |> Enum.join(" ")
  end

  # Whether a value is the column with something added to it, or taken from it.
  defp uses_itself?(column, value) do
    tokens = value |> Enum.with_index() |> Map.new(fn {token, place} -> {place, token} end)

    Enum.any?(tokens, fn {place, token} ->
      Tokens.name?(token) and token.text == column and by_a_sign?(tokens, place, place)
    end)
  end

  defp by_a_sign?(tokens, first, last) do
    cond do
      text(tokens, first - 1) == "." and first >= 2 ->
        by_a_sign?(tokens, first - 2, last)

      text(tokens, first - 1) == "(" ->
        around(tokens, first - 1, last)

      true ->
        text(tokens, first - 1) in @signs or text(tokens, last + 1) in @signs
    end
  end

  # `(amount) - 1` and `coalesce(amount, 0) - 1`, and not `round(amount) - 1`.
  defp around(tokens, opening, last) do
    close = closing(tokens, opening)
    before = tokens[opening - 1]
    call? = before != nil and Tokens.name?(before)

    cond do
      call? and Tokens.word?(before, @or_zero) -> by_a_sign?(tokens, opening - 1, close)
      not call? and close == last + 1 -> by_a_sign?(tokens, opening, close)
      true -> text(tokens, last + 1) in @signs
    end
  end

  defp closing(tokens, opening) do
    depth = tokens[opening].depth

    Enum.find(opening..map_size(tokens)//1, map_size(tokens), fn place ->
      text(tokens, place) == ")" and tokens[place].depth == depth
    end)
  end

  defp text(tokens, place) do
    case tokens do
      %{^place => token} -> token.text
      _outside -> nil
    end
  end
end
