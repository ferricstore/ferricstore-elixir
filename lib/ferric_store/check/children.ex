defmodule FerricStore.Check.Children do
  @moduledoc false

  # Reads the list of children that a handler waits for, however it is put together.

  alias FerricStore.Check.{Options, Program, Syntax, Values}

  @doc "The fields of each child, with the place where they are written, or `call`."
  @spec of(Program.t(), Macro.t(), Macro.t()) :: [{Options.t(), Macro.t()}]
  def of(program, node, call) do
    for {fields, place} <- read(program, node, 8), do: {fields, Syntax.with_place(place, call)}
  end

  defp read(_program, node, 0), do: [{Options.unknown(), node}]

  defp read(program, node, depth) do
    Enum.flat_map(Values.all(program, node), fn
      [{key, _value} | _more] = fields when is_atom(key) -> [{Options.of(program, fields), node}]
      list when is_list(list) -> Enum.flat_map(list, &read(program, &1, depth - 1))
      {:%{}, _meta, _pairs} = fields -> [{Options.of(program, fields), fields}]
      {:for, _meta, parts} -> body(program, List.last(parts)[:do], depth)
      {:++, _meta, parts} -> Enum.flat_map(parts, &read(program, &1, depth - 1))
      other -> made_by(program, other, depth)
    end)
  end

  defp body(program, [{:->, _meta, _clause} | _more] = clauses, depth) do
    for {:->, _meta, [_patterns, body]} <- clauses,
        child <- read(program, body, depth - 1),
        do: child
  end

  defp body(program, body, depth), do: read(program, body, depth - 1)

  # `Enum.map(files, fn file -> %{...} end)`, or `files |> Enum.map(&child/1)`.
  defp made_by(program, node, depth) do
    with {Enum, name} when name in [:map, :flat_map, :with_index, :map_every] <-
           Syntax.callee(node),
         function when is_tuple(function) <- List.last(Syntax.arguments(node)) do
      case Values.root(program, function) do
        {:fn, _meta, clauses} ->
          body(program, clauses, depth)

        {:&, meta, _name} ->
          captured(
            program,
            meta[:captures] && Program.find(program, meta[:captures]),
            node,
            depth
          )

        _unknown ->
          [{Options.unknown(), node}]
      end
    else
      _other -> [{Options.unknown(), node}]
    end
  end

  defp captured(_program, nil, node, _depth), do: [{Options.unknown(), node}]

  defp captured(program, function, _node, depth),
    do: Enum.flat_map(function.clauses, &read(program, &1.body, depth - 1))
end
