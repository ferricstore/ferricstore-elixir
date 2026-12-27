defmodule FerricStore.Check.Queries do
  @moduledoc false

  # What a call of an `Ecto.Repo` does with a table.

  alias FerricStore.Check.Databases.Change
  alias FerricStore.Check.{Options, Program, Services, Syntax, Values}

  @looks [:get, :get!, :get_by, :get_by!, :one, :one!, :all, :exists?, :aggregate, :reload]
  @inserts [:insert, :insert!, :insert_or_update, :insert_or_update!]
  @updates [:update, :update!, :insert_or_update, :insert_or_update!]

  @doc "What `Repo.name(...)` does."
  @spec changes(Program.t(), atom(), [Macro.t()]) :: [Change.t()]
  def changes(program, name, arguments) when name in @looks do
    case arguments do
      [source | _rest] -> [%Change{does: :looks, table: table(program, source)}]
      [] -> []
    end
  end

  def changes(program, name, [query | rest]) when name in [:update_all] do
    updates = [Options.of(program, List.first(rest)) | in_query(program, query)]
    entries = Enum.flat_map(updates, & &1.entries)

    fixed =
      for {"set", values} <- entries, {name, _} <- Options.of(program, values).entries, do: name

    # The second run finds no such row when the update sets what the query asks for.
    if Enum.any?(asked(program, query), &(&1 in fixed)),
      do: [],
      else: for(change <- by_amount(program, query, entries), do: %{change | fixed: fixed})
  end

  def changes(program, :insert_all, [source | rest]) do
    options = Options.of(program, Enum.at(rest, 1))
    inserted(program, source, options, :inserts)
  end

  def changes(program, name, [row | rest]) when name in @inserts or name in @updates do
    options = Options.of(program, List.first(rest))
    added = if name in @inserts, do: inserted(program, row, options, :inserts), else: []
    if name in @updates, do: added ++ from_itself(program, row), else: added
  end

  def changes(_program, _name, _arguments), do: []

  @doc "What a step of `Ecto.Multi` does: it takes the same after a name for the step."
  @spec step(Program.t(), atom(), [Macro.t()]) :: [Change.t()]
  def step(program, name, [_multi, _step | rest]), do: changes(program, name, rest)
  def step(_program, _name, _arguments), do: []

  defp inserted(program, source, options, does) do
    table = table(program, source)
    conflict = Options.get(options, :on_conflict)

    case conflict && Values.atom(program, conflict) do
      {:ok, :nothing} -> [%Change{does: :saves, table: table}]
      nil -> [%Change{does: does, table: table}]
      _other -> by_amount(program, source, Options.of(program, conflict).entries)
    end
  end

  # `inc: [amount: -1]`
  defp by_amount(program, source, entries) do
    for {name, value} <- entries, name in ["inc", "push"] do
      %Change{
        does: :changes,
        table: table(program, source),
        what: "#{name}: #{Syntax.text(value)}"
      }
    end
    |> Enum.take(1)
  end

  # The fields that a query names, but for those that it sets.
  defp asked(program, query) do
    query =
      Macro.prewalk(query, fn
        {:update, _values} -> nil
        node -> node
      end)

    Enum.flat_map(Values.parts(program, query), fn
      {{:., _dot, [_row, field]}, _meta, []} when is_atom(field) -> [Atom.to_string(field)]
      node -> for {name, _value} <- pairs(node), do: name
    end)
  end

  # The `update:` of `from(...)`, and `Ecto.Query.update(query, ...)`.
  defp in_query(program, query) do
    root = Values.root(program, query)

    case {Syntax.callee(root), Syntax.arguments(root)} do
      {{_module, :from}, [_source, parts]} ->
        for {"update", value} <- Options.of(program, parts).entries,
            do: Options.of(program, value)

      {{_module, :update}, [query | rest]} ->
        [Options.of(program, List.last(rest)) | in_query(program, query)]

      _other ->
        []
    end
  end

  # `change(account, balance: account.balance - 100)`
  defp from_itself(program, row) do
    entries = program |> Values.parts(row) |> Enum.flat_map(&pairs/1)

    {by_amount, fixed} =
      Enum.split_with(entries, fn {name, value} -> uses?(program, value, name) end)

    for {name, value} <- Enum.take(by_amount, 1) do
      %Change{
        does: :changes,
        table: table(program, row),
        what: "#{name}: #{Syntax.text(value)}",
        fixed: Enum.map(fixed, &elem(&1, 0))
      }
    end
  end

  defp pairs({:%{}, _meta, pairs}), do: named(pairs)
  defp pairs(list) when is_list(list), do: named(list)

  defp pairs(node) do
    case {Syntax.callee(node), Syntax.arguments(node)} do
      {{Ecto.Changeset, name}, [_row, key, value]} when name in [:put_change, :force_change] ->
        named([{key, value}])

      _other ->
        []
    end
  end

  defp named(pairs) do
    for {key, value} <- pairs, name = Values.named(key), do: {name, value}
  end

  defp uses?(program, value, name) do
    case Values.root(program, value) do
      {sign, _meta, [left, right]} when sign in [:+, :-, :*, :/, :<>, :++] ->
        field?(left, name) or field?(right, name)

      _other ->
        false
    end
  end

  defp field?({{:., _dot, [_owner, field]}, _meta, []}, name) when is_atom(field),
    do: Atom.to_string(field) == name

  defp field?(node, name) do
    case Syntax.access(node) do
      {_owner, key} -> Values.named(key) == name
      nil -> false
    end
  end

  # The schema, or the name of the table, that a call is about.
  defp table(program, node),
    do: program |> Values.parts(node) |> Enum.find_value(&source(program, &1))

  defp source(_program, text) when is_binary(text), do: text

  defp source(program, {:__aliases__, meta, _parts}) do
    module = meta[:module]
    lower? = module != nil and Services.repo?(program, module)
    if module != nil and not lower? and not library?(module), do: inspect(module)
  end

  defp source(_program, _node), do: nil

  defp library?(module), do: module in [Ecto, Ecto.Changeset, Ecto.Query, Ecto.Multi, Map, Access]
end
