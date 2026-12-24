defmodule FerricStore.Test.SourceCode do
  @moduledoc false

  # Documentation is not code: `@command_docs` holds the documentation of the
  # functions that a module generates from its command table.
  @doc_attributes [:moduledoc, :doc, :typedoc, :command_docs]

  @doc "Counts the lines of an Elixir source that hold code: not blank, no comment, no documentation."
  def code_line_count(source) when is_binary(source) do
    {ast, _comments} =
      Code.string_to_quoted_with_comments!(source, token_metadata: true, columns: true)

    documentation = documentation_lines(ast)

    source
    |> String.split("\n")
    |> Enum.with_index(1)
    |> Enum.count(fn {line, number} ->
      not blank_or_comment?(line) and not MapSet.member?(documentation, number)
    end)
  end

  defp documentation_lines(ast) do
    {_ast, lines} =
      Macro.prewalk(ast, MapSet.new(), fn
        {:@, meta, [{name, _name_meta, [_value]}]} = node, lines when name in @doc_attributes ->
          {node, Enum.into(meta[:line]..last_line(node, meta), lines)}

        node, lines ->
          {node, lines}
      end)

    lines
  end

  # A heredoc ends at its closing quotes, which only the end of the whole
  # expression tells.
  defp last_line(node, meta) do
    case meta[:end_of_expression] do
      nil -> last_known_line(node, meta[:line])
      ending -> ending[:line]
    end
  end

  defp last_known_line(node, line) do
    {_node, last} =
      Macro.prewalk(node, line, fn
        {_name, meta, _args} = inner, last when is_list(meta) ->
          {inner, Enum.max([last, meta[:line] || 0, get_in(meta, [:closing, :line]) || 0])}

        inner, last ->
          {inner, last}
      end)

    last
  end

  defp blank_or_comment?(line) do
    trimmed = String.trim_leading(line)
    trimmed == "" or String.starts_with?(trimmed, "#")
  end
end
