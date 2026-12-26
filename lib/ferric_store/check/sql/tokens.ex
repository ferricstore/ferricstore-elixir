defmodule FerricStore.Check.SQL.Tokens do
  @moduledoc false

  # The words and signs of an SQL text.

  @token ~r"""
  (?<space>\s+|--[^\n]*|/\*.*?\*/)
  |(?<text>'(?:[^']|'')*')
  |(?<quoted>"(?:[^"]|"")*"|`[^`]*`|\[[A-Za-z_]\w*\])
  |(?<name>[^\W\d]\w*)
  |(?<number>\d+(?:\.\d+)?)
  |(?<sign>::|\|\||<>|!=|<=|>=)
  |(?<given>[:$@]\w+|\?)
  |(?<other>.)
  """xsu
  @kinds [:space, :text, :quoted, :name, :number, :sign, :given, :other]

  @type token :: %{
          kind: atom(),
          text: binary(),
          start: non_neg_integer(),
          stop: non_neg_integer(),
          depth: non_neg_integer()
        }

  @doc "Splits a text into its tokens. Names are written in small letters."
  @spec read(binary()) :: [token()]
  def read(sql) do
    {tokens, _depth} =
      @token
      |> Regex.scan(sql, capture: @kinds, return: :index)
      |> Enum.flat_map_reduce(0, &token(&1, sql, &2))

    tokens
  end

  defp token(found, sql, depth) do
    {kind, {start, size}} =
      @kinds |> Enum.zip(found) |> Enum.find(fn {_kind, {_start, size}} -> size > 0 end)

    text = binary_part(sql, start, size)
    clean = if kind == :quoted, do: String.slice(text, 1..-2//1), else: text
    outer = if text == ")", do: max(depth - 1, 0), else: depth
    after_it = if text == "(", do: depth + 1, else: outer

    token = %{
      kind: kind,
      text: String.downcase(clean),
      start: start,
      stop: start + size,
      depth: outer
    }

    {if(kind == :space, do: [], else: [token]), after_it}
  end

  @doc "The parts between these signs, without those in brackets."
  @spec split([token()], binary()) :: [[token()]]
  def split(tokens, sign) do
    tokens
    |> Enum.chunk_by(&(&1.text == sign and &1.kind == :other and &1.depth == 0))
    |> Enum.reject(fn [first | _more] ->
      first.text == sign and first.kind == :other and first.depth == 0
    end)
  end

  @spec word?(token(), [binary()]) :: boolean()
  def word?(token, words), do: token.kind == :name and token.text in words

  @spec name?(token()) :: boolean()
  def name?(token), do: token.kind in [:name, :quoted]

  @doc "The last part of `shop.payments`, and what comes after it."
  @spec name([token()]) :: {binary(), [token()]}
  def name([first, %{text: "."} | rest]) when first.kind in [:name, :quoted], do: name(rest)
  def name([first | rest]) when first.kind in [:name, :quoted], do: {first.text, rest}
  def name(rest), do: {"", rest}

  @doc "Where the first of these words is, outside of brackets."
  @spec find([token()], [binary()]) :: non_neg_integer() | nil
  def find(tokens, words), do: Enum.find_index(tokens, &(&1.depth == 0 and word?(&1, words)))

  @doc "Whether these words come one after the other."
  @spec has?([token()], [binary()], non_neg_integer() | nil) :: boolean()
  def has?(tokens, words, depth \\ nil) do
    tokens
    |> Enum.chunk_every(length(words), 1, :discard)
    |> Enum.any?(fn [first | _more] = part ->
      (depth == nil or first.depth == depth) and Enum.all?(part, &(&1.kind == :name)) and
        Enum.map(part, & &1.text) == words
    end)
  end
end
