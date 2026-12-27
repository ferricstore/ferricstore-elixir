defmodule FerricStore.Check.Job do
  @moduledoc false

  # Whether an expression is the job of the handler that is being followed, its id, or
  # another field of it. Who calls a function says what its parameters are.

  alias FerricStore.Check.{Names, Program, Syntax, Values}

  @type part :: :job | :id | {:field, binary()} | :stored | nil

  @moves [FerricStore.Workflow, FerricStore.Flow]

  @doc "What part of the job this is, if any."
  @spec part(Program.t(), Macro.t(), Names.given()) :: part()
  def part(program, node, given), do: read(program, node, given, 25)

  defp read(_program, _node, _given, 0), do: nil

  defp read(program, {name, _meta, context} = node, given, depth)
       when is_atom(name) and is_atom(context) do
    case Program.binding(program, node) do
      {:parameter, function, place, path} -> down(given[{function, place}], path)
      {:expression, value, path} -> program |> read(value, given, depth - 1) |> down(path)
      :unknown -> nil
    end
  end

  defp read(program, {:=, _meta, [_pattern, value]}, given, depth),
    do: read(program, value, given, depth - 1)

  defp read(program, node, given, depth) do
    case {Syntax.callee(node), Syntax.arguments(node)} do
      {{module, :step}, [_flow, _job, _options]} when module in @moves ->
        :step

      {{module, :advance}, [_flow, _job, _options]} when module in @moves ->
        :job

      {{Access, :get}, [owner, key]} ->
        field(program, owner, key, given, depth)

      {{Map, name}, [owner, key]} when name in [:get, :fetch!] ->
        field(program, owner, key, given, depth)

      _other ->
        nil
    end
  end

  defp field(program, owner, key, given, depth) do
    with :job <- read(program, owner, given, depth - 1),
         name when is_binary(name) <- Values.named(key),
         do: down(:job, [{:key, name}]),
         else: (_other -> nil)
  end

  defp down(:step, [{:element, 0} | path]), do: down(:job, path)
  defp down(:step, [{:element, 1} | _path]), do: :stored
  defp down(:job, [{:key, "id"}]), do: :id
  defp down(:job, [{:key, name} | _path]), do: {:field, name}
  defp down(part, []) when part in [:job, :id, :step], do: part
  defp down({:field, _name} = part, _path), do: part
  defp down(_other, _path), do: nil

  @doc "What a function calls the job, or its id: `{:job, \"order\"}`. `nil` without either."
  @spec name([Macro.t()], Program.name(), Names.given()) :: {:job | :id, binary()} | nil
  def name(parameters, function, given) do
    names =
      for {pattern, place} <- Enum.with_index(parameters),
          part = given[{function, place}],
          part in [:job, :id],
          {name, _meta, context} = variable <- Syntax.all(pattern),
          is_atom(name) and is_atom(context),
          found = variable_part(variable, pattern, part),
          do: {found, Atom.to_string(name)}

    {unused, used} =
      Enum.split_with(names, fn {_part, name} -> String.starts_with?(name, "_") end)

    Enum.find(used, &match?({:job, _name}, &1)) || List.first(used) || without_line(unused)
  end

  # The advice uses it, so it can no longer be called `_job`.
  defp without_line([]), do: nil

  defp without_line([{part, name} | _more]) do
    case String.trim_leading(name, "_") do
      "" -> {:job, "job"}
      name -> {part, name}
    end
  end

  defp variable_part(variable, pattern, part) do
    cond do
      variable in whole(pattern) -> part
      part == :job and variable in ids(pattern) -> :id
      true -> nil
    end
  end

  defp whole({:=, _meta, [left, right]}), do: whole(left) ++ whole(right)
  defp whole(pattern), do: [pattern]

  defp ids(pattern) do
    for {:%{}, _meta, pairs} <- whole(pattern), {"id", variable} <- pairs, do: variable
  end
end
