defmodule FerricStore.Check.Names do
  @moduledoc false

  # The texts that an expression may be, such as the names of states.

  alias FerricStore.Check.{Options, Program, Syntax, Values}

  # `sure?` is false when the text may also be another one, as in a table that may change.
  @enforce_keys [:values]
  defstruct [:values, sure?: true]

  @type t :: %__MODULE__{values: [binary()], sure?: boolean()}

  # What the call that is being followed gives for the parameters of a function.
  @type given :: %{{Program.name(), non_neg_integer()} => term()}

  @max_depth 20
  @max_values 50
  @reads [:get, :fetch!]

  defmodule Place do
    @moduledoc false
    # What the parameters are here, and the functions that led here.
    @type t :: %__MODULE__{}
    defstruct given: %{}, depth: 0, within: []
  end

  @doc "Reads the texts of an expression, or `nil` when that cannot be done."
  @spec of(Program.t(), Macro.t(), given()) :: t() | nil
  def of(program, node, given \\ %{}), do: read(program, node, %Place{given: given})

  defp read(_program, text, _place) when is_binary(text), do: %__MODULE__{values: [text]}
  defp read(_program, _node, %Place{depth: @max_depth}), do: nil

  defp read(program, {name, _meta, context} = node, place)
       when is_atom(name) and is_atom(context) do
    case Program.binding(program, node) do
      {:parameter, function, index, []} ->
        with %{} = names <- place.given[{function, index}],
             true <- is_struct(names, __MODULE__),
             do: names,
             else: (_other -> nil)

      _expression ->
        behind(program, node, place)
    end
  end

  defp read(program, {:@, _meta, _name} = node, place), do: behind(program, node, place)

  defp read(program, {_form, _meta, arguments} = node, place) when is_list(arguments) do
    case Syntax.tails(node) do
      [^node] -> of_call(program, node, place)
      tails -> any(program, tails, deeper(place))
    end
  end

  defp read(_program, _literal, _place), do: nil

  defp deeper(place), do: %{place | depth: place.depth + 1}

  # One that cannot be read is enough to know nothing.
  defp any(program, nodes, place) do
    nodes
    |> Enum.reduce_while([], fn node, before ->
      case read(program, node, place) do
        nil -> {:halt, [nil]}
        names -> {:cont, [names | before]}
      end
    end)
    |> Enum.reverse()
    |> either()
  end

  defp behind(program, node, place) do
    case Values.root(program, node) do
      ^node -> nil
      root -> read(program, root, deeper(place))
    end
  end

  defp of_call(program, node, place) do
    case {Syntax.callee(node), Syntax.arguments(node)} do
      {{Access, :get}, [table, key]} ->
        of_table(program, table, key, [], place)

      {{module, name}, [table, key | default]} when module in [Map, Keyword] and name in @reads ->
        of_table(program, table, key, default, place)

      {{module, :to_string}, [atom]} when module in [Kernel, Atom] ->
        with nil <- of_atom(program, atom), do: read(program, atom, deeper(place))

      _other ->
        put_together(program, node, place)
    end
  end

  # `"shi" <> "pp"` and `"shi#{@end}"`
  defp put_together(program, {:<>, _meta, parts}, place), do: joined(program, parts, place)

  defp put_together(program, {:<<>>, _meta, parts}, place) do
    parts =
      Enum.map(parts, fn
        {:"::", _meta, [part, {:binary, _binary, _context}]} -> part
        part -> part
      end)

    joined(program, parts, place)
  end

  defp put_together(program, node, place), do: returned(program, node, place)

  defp joined(program, parts, place) do
    Enum.reduce_while(parts, %__MODULE__{values: [""]}, fn part, before ->
      case with_end(before, read(program, part, deeper(place))) do
        nil -> {:halt, nil}
        names -> {:cont, names}
      end
    end)
  end

  defp with_end(_before, nil), do: nil

  defp with_end(before, names) do
    if length(before.values) * length(names.values) <= @max_values,
      do: %__MODULE__{
        values: for(first <- before.values, last <- names.values, do: first <> last),
        sure?: before.sure? and names.sure?
      }
  end

  defp of_atom(program, node) do
    case Syntax.bare(Values.root(program, node)) do
      atom when is_atom(atom) and atom != nil -> %__MODULE__{values: [Atom.to_string(atom)]}
      _other -> nil
    end
  end

  # `@next["paid"]`, or any value of the table when the key is not written out.
  defp of_table(program, table, key, default, place) do
    options = Options.of(program, table)
    name = Values.named(key)

    values =
      for {entry, value} <- options.entries, name in [nil, entry], do: value

    place = deeper(%{place | given: %{}})
    names = if options.whole?, do: any(program, values ++ default, place)
    # Without the key it may be any of them, or none.
    names && %{names | sure?: names.sure? and name != nil and values != []}
  end

  # What a function gives that calls itself is not looked for.
  defp returned(program, node, place) do
    with %{clauses: [_one | _more] = clauses, reference: reference} = function <-
           Program.function(program, node),
         true <- reference not in place.within do
      inner = arguments(program, function, node, place)
      place = %{place | given: inner, within: [reference | place.within]}
      any(program, Enum.map(clauses, & &1.body), deeper(place))
    else
      _not_known -> nil
    end
  end

  # The texts that a call gives for the parameters of a function.
  defp arguments(program, function, call, place) do
    for {index, value} <- Program.given(function, call),
        names = read(program, value, %{place | depth: 0}),
        into: %{},
        do: {{function.reference, index}, names}
  end

  @doc "All of these texts together. `nil` when one of them cannot be read."
  @spec either([t() | nil]) :: t() | nil
  def either([]), do: nil

  def either(parts) do
    if Enum.all?(parts) do
      %__MODULE__{
        values: parts |> Enum.flat_map(& &1.values) |> Enum.uniq(),
        sure?: Enum.all?(parts, & &1.sure?)
      }
    end
  end

  @doc "The texts of a list, or the one text that is given in place of a list."
  @spec list(Program.t(), Macro.t(), given()) :: t() | nil
  def list(program, node, given \\ %{}) do
    case Values.root(program, node) do
      list when is_list(list) -> list |> Enum.map(&of(program, &1, given)) |> either()
      {:++, _meta, parts} -> parts |> Enum.map(&list(program, &1, given)) |> either()
      _one -> of(program, node, given)
    end
  end
end
