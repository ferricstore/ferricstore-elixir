defmodule FerricStore.Check.Source do
  @moduledoc false

  # One file: its code as a tree, and the comments that are for the checker.
  #
  # The tree is Elixir's own, with two changes. Every tuple is a `:{}` node, so that
  # `{:retry, opts}` has a line too. A literal is `{:__block__, meta, [literal]}` until
  # `FerricStore.Check.Expander` takes that off where nobody needs the line.

  @enforce_keys [:label, :tree, :comments]
  # `comments` are those for the checker, by line. `alone` are the lines with nothing but a
  # comment: it is about the code below, where the formatter puts it.
  defstruct [:label, :tree, :comments, alone: MapSet.new()]

  @type t :: %__MODULE__{
          label: binary(),
          tree: Macro.t(),
          comments: %{pos_integer() => binary()},
          alone: MapSet.t(pos_integer())
        }

  @options [columns: true, token_metadata: true, emit_warnings: false]

  @doc "Reads the text of a file. An error says where the text is no Elixir."
  @spec parse(binary(), binary()) :: {:ok, t()} | {:error, binary()}
  def parse(label, text) do
    case Code.string_to_quoted_with_comments(text, [
           {:literal_encoder, &{:ok, literal(&1, &2)}} | @options
         ]) do
      {:ok, tree, comments} ->
        alone = for %{previous_eol_count: count, line: line} <- comments, count > 0, do: line
        source = %__MODULE__{label: label, tree: tree, comments: ours(comments)}
        {:ok, %{source | alone: MapSet.new(alone)}}

      {:error, {meta, message, token}} ->
        {:error, "#{label}:#{meta[:line] || 1}: #{message_text(message)}#{token_text(token)}"}
    end
  end

  @doc "The comments that are about a node: on its lines, and right above them."
  @spec comments_at(t(), {pos_integer(), pos_integer()}) :: [binary()]
  def comments_at(source, {first, last}) do
    above =
      (first - 1)
      |> Stream.iterate(&(&1 - 1))
      |> Enum.take_while(&(&1 in source.alone))

    for line <- above ++ Enum.to_list(first..last),
        text = source.comments[line],
        do: text
  end

  defp literal({first, second}, meta), do: {:{}, meta, [first, second]}

  defp literal(value, meta) do
    if meta[:format] == :keyword, do: value, else: {:__block__, meta, [value]}
  end

  defp ours(comments) do
    for %{line: line, text: text} <- comments,
        [_all, rest] <- [Regex.run(~r/^#+\s*flow:\s*(.*?)\s*$/, text)],
        into: %{},
        do: {line, rest}
  end

  defp message_text({before, rest}), do: before <> rest
  defp message_text(message), do: message

  defp token_text(token) when is_binary(token), do: token
  defp token_text(token), do: inspect(token)
end
