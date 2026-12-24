defmodule FerricStore.Test.DocExamples do
  @moduledoc false

  # Finds the Elixir examples of a Markdown text: fenced blocks marked `elixir`
  # and, in doc comments, blocks indented by four spaces.

  @doc "The examples of a guide as `{line, code}`. Only fences marked `elixir` count."
  def fenced(markdown) do
    markdown
    |> blocks()
    |> Enum.flat_map(fn
      {:fence, "elixir", line, code} -> [{line, code}]
      _other -> []
    end)
  end

  @doc "The examples of a doc comment as `{line, code}`, doctests included."
  def documented(markdown) do
    markdown
    |> blocks()
    |> Enum.flat_map(fn
      {:fence, "elixir", line, code} -> [{line, code}]
      {:indented, line, code} -> [{line, code}]
      _other -> []
    end)
  end

  @doc "The first lines of indented blocks that Markdown reads as part of the list above them."
  def inside_lists(markdown) do
    lines = markdown |> String.split("\n") |> Enum.with_index(1)

    {found, _in_list?, _previous} =
      Enum.reduce(lines, {[], false, ""}, fn {text, number}, {found, in_list?, previous} ->
        cond do
          text =~ ~r/^\s*([*-]|\d+\.) / ->
            {found, true, text}

          text == "" ->
            {found, in_list?, text}

          not String.starts_with?(text, "  ") ->
            {found, false, text}

          in_list? and previous == "" and String.starts_with?(text, "    ") ->
            {[number | found], true, text}

          true ->
            {found, in_list?, text}
        end
      end)

    Enum.reverse(found)
  end

  def doctest?(code), do: String.starts_with?(code, "iex")

  @doc "Says whether a text has an example that ExUnit runs as a doctest."
  def doctests?(markdown),
    do: Enum.any?(documented(markdown), fn {_line, code} -> doctest?(code) end)

  defp blocks(markdown) do
    markdown
    |> String.split("\n")
    |> Enum.with_index(1)
    |> walk(:text, [])
    |> Enum.reverse()
  end

  defp walk([], {:indented, line, code}, blocks), do: [indented(line, code) | blocks]
  defp walk([], _state, blocks), do: blocks

  defp walk([{"```" <> language, number} | rest], state, blocks) when not is_tuple(state),
    do: walk(rest, {:fence, String.trim(language), number, []}, blocks)

  defp walk([{"```" <> language, number} | rest], {:indented, line, code}, blocks),
    do: walk([{"```" <> language, number} | rest], :text, [indented(line, code) | blocks])

  defp walk([{"```" <> _end, _number} | rest], {:fence, language, line, code}, blocks),
    do: walk(rest, :text, [{:fence, language, line, join(code)} | blocks])

  defp walk([{text, _number} | rest], {:fence, language, line, code}, blocks),
    do: walk(rest, {:fence, language, line, [text | code]}, blocks)

  defp walk([{"    " <> text, _number} | rest], {:indented, line, code}, blocks),
    do: walk(rest, {:indented, line, [text | code]}, blocks)

  defp walk([{"", _number} | rest], {:indented, line, code}, blocks),
    do: walk(rest, {:indented, line, ["" | code]}, blocks)

  defp walk([{text, number} | rest], {:indented, line, code}, blocks),
    do: walk([{text, number} | rest], :text, [indented(line, code) | blocks])

  # An indented block needs a blank line above it; otherwise the line continues
  # the paragraph or the list item before it.
  defp walk([{"", _blank} | [{"    " <> text, number} | rest]], _state, blocks),
    do: walk(rest, {:indented, number, [text]}, blocks)

  defp walk([_text | rest], _state, blocks), do: walk(rest, :text, blocks)

  defp indented(line, code), do: {:indented, line, join(code)}
  defp join(reversed), do: reversed |> Enum.reverse() |> Enum.join("\n") |> String.trim_trailing()
end
