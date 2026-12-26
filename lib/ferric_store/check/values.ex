defmodule FerricStore.Check.Values do
  @moduledoc false

  # What a variable, an attribute or a call of your own function stands for.

  alias FerricStore.Check.{Program, Syntax}

  @max_depth 25

  @doc "Follows variables and attributes to the expression behind them, as far as there is one."
  @spec root(Program.t(), Macro.t(), non_neg_integer()) :: Macro.t()
  def root(program, node, depth \\ @max_depth)
  def root(_program, node, 0), do: node

  def root(program, {:@, meta, _name} = node, depth) do
    case program.attributes[meta[:attribute]] do
      [value] -> root(program, value, depth - 1)
      _none_or_more -> node
    end
  end

  def root(program, {:=, _meta, [_pattern, value]}, depth), do: root(program, value, depth - 1)

  def root(program, {:__block__, _meta, [_one | _more] = lines}, depth),
    do: root(program, List.last(lines), depth - 1)

  def root(program, {name, _meta, context} = node, depth)
      when is_atom(name) and is_atom(context) do
    case Program.binding(program, node) do
      {:expression, value, path} ->
        dig(program, root(program, value, depth - 1), path, node, depth - 1)

      _given ->
        node
    end
  end

  def root(_program, node, _depth), do: node

  defp dig(_program, value, [], _node, _depth), do: value

  defp dig(program, {:{}, _meta, parts}, [{:element, place} | path], node, depth)
       when length(parts) > place,
       do: dig(program, root(program, Enum.at(parts, place), depth), path, node, depth)

  defp dig(program, {:%{}, _meta, pairs}, [{:key, name} | path], node, depth) do
    found = for {key, value} <- pairs, named(key) == name, do: value

    case found do
      [value] -> dig(program, root(program, value, depth), path, node, depth)
      _none_or_more -> node
    end
  end

  defp dig(_program, _value, _path, node, _depth), do: node

  @doc "The atom that a node stands for. `:none` when it is something else, or unknown."
  @spec atom(Program.t(), Macro.t()) :: {:ok, atom()} | :none
  def atom(program, node) do
    case Syntax.bare(root(program, node)) do
      atom when is_atom(atom) -> {:ok, atom}
      _other -> :none
    end
  end

  @doc "The text of a key that is written out, as `\"id\"` or `id:`."
  @spec named(Macro.t()) :: binary() | nil
  def named(key) do
    case Syntax.bare(key) do
      text when is_binary(text) -> text
      atom when is_atom(atom) and atom != nil -> Atom.to_string(atom)
      _computed -> nil
    end
  end

  @doc "Every expression that a node may be the value of, through functions of your own too."
  @spec all(Program.t(), Macro.t()) :: [Macro.t()]
  def all(program, node) do
    case all(program, [node], MapSet.new(), []) do
      # A function that only calls itself.
      [] -> [node]
      found -> Enum.reverse(found)
    end
  end

  defp all(_program, [], _seen, found), do: found

  defp all(program, [node | others], seen, found) do
    root = root(program, node)

    case behind(program, root) do
      nil ->
        all(program, others, seen, [root | found])

      {what, nodes} ->
        # What was looked into before adds nothing new.
        nodes = if what in seen, do: others, else: nodes ++ others
        all(program, nodes, MapSet.put(seen, what), found)
    end
  end

  # What a call of a function of your own gives back, or the branches of an `if`.
  defp behind(program, root) do
    case {Syntax.tails(root), Program.function(program, root)} do
      {[^root], %{clauses: [_one | _more] = clauses} = function} ->
        {function.reference, Enum.map(clauses, & &1.body)}

      {[^root], _not_ours} ->
        nil

      {tails, _function} ->
        {root, tails}
    end
  end

  @doc """
  Every part of an expression, and of what its variables stand for, each of them once. A part
  comes before the ones that it is made of.
  """
  @spec parts(Program.t(), Macro.t()) :: [Macro.t()]
  def parts(program, node), do: parts(program, Syntax.all(node), MapSet.new(), [])

  defp parts(_program, [], _seen, found), do: Enum.reverse(found)

  defp parts(program, [{name, meta, context} = variable | others], seen, found)
       when is_atom(name) and is_atom(context) do
    value = if meta[:binds] not in seen, do: expression(program, variable)
    inner = if value, do: Syntax.all(value), else: []
    parts(program, inner ++ others, MapSet.put(seen, meta[:binds]), [variable | found])
  end

  defp parts(program, [node | others], seen, found),
    do: parts(program, others, seen, [node | found])

  defp expression(program, variable) do
    case Program.binding(program, variable) do
      {:expression, value, _path} -> value
      _given -> nil
    end
  end

  @doc "What each caller of a function gives for a parameter. `[]` when nobody can tell."
  @spec given(Program.t(), Macro.t()) :: [Macro.t()]
  def given(program, {name, _meta, context} = node) when is_atom(name) and is_atom(context) do
    with {:parameter, reference, place, []} <- Program.binding(program, node),
         %{} = function <- program.functions[reference] do
      for call <- Map.get(program.callers, reference, []),
          value = Map.get(Program.given(function, call), place),
          do: value
    else
      _unknown -> []
    end
  end

  def given(_program, _node), do: []
end
