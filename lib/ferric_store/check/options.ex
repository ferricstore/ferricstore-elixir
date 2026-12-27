defmodule FerricStore.Check.Options do
  @moduledoc false

  # The entries of a keyword list, a map or a list of pairs, however it is put together.

  alias FerricStore.Check.{Names, Program, Syntax, Values}

  # `whole?` is false when there may be entries that cannot be read.
  defstruct entries: [], whole?: true

  @type t :: %__MODULE__{entries: [{binary(), Macro.t()}], whole?: boolean()}

  @joins [merge: 2, put: 3, put_new: 3, new: 1, new: 0]

  @doc "Reads the entries of an expression."
  @spec of(Program.t(), Macro.t()) :: t()
  def of(program, node), do: together(program, [node], MapSet.new(), [])

  # `next` are the nodes to read, and `parts` what was read, the last one first. A node that
  # was `seen`, as in a function that calls itself, adds nothing new.
  defp together(_program, [], _seen, parts), do: parts |> Enum.reverse() |> together()
  defp together(program, [nil | next], seen, parts), do: together(program, next, seen, parts)

  defp together(program, [%__MODULE__{} = part | next], seen, parts),
    do: together(program, next, seen, [part | parts])

  defp together(program, [node | next], seen, parts) do
    root = Values.root(program, node)

    if root in seen do
      together(program, next, seen, parts)
    else
      inner =
        case Values.all(program, root) do
          [^root] -> read(program, root)
          values -> values
        end

      together(program, inner ++ next, MapSet.put(seen, root), parts)
    end
  end

  @doc "The value of an entry: `{:ok, value}`, `:none`, or `:unknown` when it may be there."
  @spec fetch(t(), binary() | atom()) :: {:ok, Macro.t()} | :none | :unknown
  def fetch(options, name) when is_atom(name), do: fetch(options, Atom.to_string(name))

  def fetch(options, name) do
    case Enum.filter(options.entries, &(elem(&1, 0) == name)) do
      [_one | _more] = found -> {:ok, found |> List.last() |> elem(1)}
      [] -> if options.whole?, do: :none, else: :unknown
    end
  end

  @doc "The value of an entry, or `nil`."
  @spec get(t(), atom()) :: Macro.t() | nil
  def get(options, name) do
    case fetch(options, name) do
      {:ok, value} -> value
      _none -> nil
    end
  end

  @spec unknown() :: t()
  def unknown, do: %__MODULE__{whole?: false}

  @spec together([t()]) :: t()
  def together(parts) do
    %__MODULE__{
      entries: Enum.flat_map(parts, & &1.entries),
      whole?: Enum.all?(parts, & &1.whole?)
    }
  end

  # The parts of an expression: what is known of them, and nodes that are still to read.
  defp read(_program, nil), do: []
  defp read(program, list) when is_list(list), do: Enum.flat_map(list, &pair(program, &1))

  defp read(program, {:%{}, _meta, [{:|, _bar, [base, pairs]}]}),
    do: [base | read(program, pairs)]

  defp read(program, {:%{}, _meta, pairs}), do: read(program, pairs)
  defp read(program, {:%, _meta, [_name, map]}), do: read(program, map)
  defp read(_program, {:++, _meta, [left, right]}), do: [left, right]

  defp read(program, {name, _meta, context} = node) when is_atom(name) and is_atom(context) do
    case Values.given(program, node) do
      [] -> [unknown()]
      given -> given
    end
  end

  defp read(program, node) do
    arguments = Syntax.arguments(node)

    case Syntax.callee(node) do
      {module, name} when module in [Keyword, Map] ->
        if {name, length(arguments)} in @joins, do: joined(program, arguments), else: [unknown()]

      _other ->
        [unknown()]
    end
  end

  defp joined(program, [first, key, value]), do: [first, entry(program, key, value)]
  defp joined(_program, arguments), do: arguments

  defp pair(program, {:|, _meta, [first, rest]}), do: pair(program, first) ++ [rest]
  defp pair(program, {:{}, _meta, [key, value]}), do: [entry(program, key, value)]
  defp pair(program, {key, value}), do: [entry(program, key, value)]
  defp pair(_program, _other), do: [unknown()]

  defp entry(program, key, value) do
    case Values.named(key) || Names.of(program, key) do
      nil -> unknown()
      %Names{values: names} -> %__MODULE__{entries: Enum.map(names, &{&1, value})}
      name -> %__MODULE__{entries: [{name, value}]}
    end
  end
end
