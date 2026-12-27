defmodule FerricStore.Check.Guards do
  @moduledoc false

  # What keeps a line of code from doing its work twice, or lets it run many times.
  #
  # A handler that runs again is safe when it saved a key together with its change and looks
  # at that key first. Such code is found here, so that it is not told to do what it does.

  alias FerricStore.Check.{Databases, Program, Syntax, Values}

  @typedoc """
  How a handler comes to a line: only when a key that was saved is new (`once?`), many times
  (`in_loop?`), after `effect_reserve/3` (`by_effect?`), or in the function that `step/3`
  runs (`in_step?`).
  """
  @type way :: %{
          once?: boolean(),
          in_loop?: boolean(),
          by_effect?: boolean(),
          in_step?: boolean()
        }

  @reserve {FerricStore.SDK.Flow, :effect_reserve}
  @adds [:saves, :inserts, :adds]

  @doc "The way to a call, in a function that was reached like `before`."
  @spec way(Program.t(), Macro.t(), way()) :: way()
  def way(program, node, before) do
    %{
      before
      | once?: before.once? or once?(program, node),
        in_loop?: before.in_loop? or :loop in frames(node),
        by_effect?: before.by_effect? or reserves?(program, node)
    }
  end

  @doc "Whether this runs only when a key is new, or a row is not there yet."
  @spec once?(Program.t(), Macro.t(), [binary()]) :: boolean()
  def once?(program, node, inserts \\ []) do
    seen =
      for condition <- conditions(program, node),
          part <- Values.parts(program, condition),
          change <- changes(program, part, owner(node)),
          do: change

    looks = for %{does: :looks, table: table} when table != nil <- seen, do: table

    Enum.any?(seen, &(&1.does in @adds)) or
      (looks != [] and Enum.any?(inserts ++ added(program, owner(node)), &(&1 in looks)))
  end

  # The tables that a function adds rows to, also through functions of your own.
  defp added(program, owner) do
    for reference <- Program.reach(program, owner),
        %{does: does, table: table} when does in @adds <- program.changes[reference] || [],
        do: table
  end

  # What a call does with tables. One of the function that it is in says nothing about it.
  defp changes(program, call, owner) do
    case Program.function(program, call) do
      nil ->
        Databases.changes(program, call)

      function ->
        for reference <- Program.reach(program, function.reference),
            reference != owner,
            change <- program.changes[reference] || [],
            do: change
    end
  end

  @doc """
  Whether an insert that fails for a key that is there comes before this line: `Repo.insert!`
  in the same function, or a step of the same `Ecto.Multi`.
  """
  @spec after_an_insert?(Program.t(), Macro.t()) :: boolean()
  def after_an_insert?(program, node) do
    at = Syntax.at(node)

    program.inside
    |> Map.get(owner(node), [])
    |> Enum.take_while(&(Syntax.at(&1) != at))
    |> Enum.any?(
      &(must_insert?(&1) and
          Enum.any?(Databases.changes(program, &1), fn change ->
            # One with ON CONFLICT DO NOTHING does not fail.
            change.does in [:inserts, :adds]
          end))
    )
  end

  defp must_insert?(call) do
    case Syntax.callee(call) do
      {Ecto.Multi, name} -> name in [:insert, :insert_all]
      {_module, name} -> name in [:insert!, :query!]
      nil -> false
    end
  end

  defp reserves?(program, node) do
    calls = Map.get(program.inside, owner(node), [])
    Enum.any?(calls, &(Syntax.callee(&1) == @reserve)) and Syntax.callee(node) != @reserve
  end

  defp owner({_form, meta, _arguments}), do: meta[:owner]
  defp frames({_form, meta, _arguments}), do: meta[:inside] || []

  # What decides whether a line runs.
  defp conditions(program, node),
    do: for({:decided, at} <- frames(node), do: program.conditions[at])

  @doc "Whether a condition around a line names one of these fields of a row."
  @spec decided_by?(Program.t(), Macro.t(), [binary()]) :: boolean()
  def decided_by?(program, node, fields) do
    for(condition <- conditions(program, node), part <- Syntax.all(condition), do: part)
    |> Enum.any?(fn
      {{:., _dot, [_owner, field]}, _meta, []} when is_atom(field) -> "#{field}" in fields
      part -> field_of(program, part) in fields
    end)
  end

  defp field_of(program, node) do
    case Syntax.access(node) do
      {_owner, key} -> Values.named(Values.root(program, key))
      nil -> nil
    end
  end
end
