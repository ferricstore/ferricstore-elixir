defmodule FerricStore.Check.Reader.Choices do
  @moduledoc false

  # Follows code that takes one of several ways. Each of them counts, but for a clause that
  # never takes the value.

  alias FerricStore.Check.{Match, Outcome, Reader, Syntax}
  alias FerricStore.Check.Reader.Point

  @doc "Follows `if`, `case`, `cond`, `with`, `try` and `receive`."
  @spec ways(Macro.t(), Point.t(), Reader.run()) :: {[Reader.way()], Reader.run()}
  def ways({form, meta, [condition, sections]}, point, run) when form in [:if, :unless] do
    {points, run} = Reader.points([condition], [point], run)
    missing = {:__block__, [{:missing, form} | meta], [nil]}

    Reader.both(
      Reader.each(points, run, &Reader.ways(sections[:do], &1, &2)),
      fn run -> Reader.each(points, run, &Reader.ways(sections[:else] || missing, &1, &2)) end
    )
  end

  def ways({:case, _meta, [subject, sections]} = node, point, run) do
    {ways, run} = subject |> Syntax.with_place(node) |> Reader.ways(point, run)
    taking(sections[:do], ways, run)
  end

  def ways({:cond, _meta, [sections]}, point, run) do
    {ways, {_points, run}} =
      Enum.flat_map_reduce(Syntax.clauses(sections[:do]), {[point], run}, fn clause,
                                                                             {points, run} ->
        {:->, _meta, [[condition], body]} = clause
        {points, run} = Reader.points([condition], points, run)
        {ways, run} = Reader.each(points, run, &Reader.ways(body, &1, &2))
        {ways, {points, run}}
      end)

    {ways, run}
  end

  def ways({:with, _meta, arguments} = node, point, run) do
    {steps, [sections]} = Enum.split(arguments, -1)

    {points, {others, run}} =
      Enum.reduce(steps, {[point], {[], run}}, &step(&1, {sections[:else], Syntax.at(node)}, &2))

    {ways, run} = Reader.each(points, run, &Reader.ways(sections[:do], &1, &2))
    {Enum.uniq(ways ++ others), run}
  end

  def ways({:try, _meta, [sections]}, point, run) do
    catches = for name <- [:rescue, :catch], clause <- Syntax.clauses(sections[name]), do: clause
    trying = %{run | caught?: run.caught? or catches != []}
    {ways, tried} = Reader.ways(sections[:do], point, trying)
    run = %{tried | caught?: run.caught?}
    {ways, run} = try_else(sections[:else], ways, run)
    # An exception can come before a step, and after it.
    points = Enum.uniq([point | Enum.map(ways, &elem(&1, 0))])
    Reader.both({ways, run}, fn run -> Reader.each(points, run, &any(catches, &1, &2)) end)
  end

  def ways({:receive, _meta, [sections]}, point, run),
    do: any(Syntax.clauses(sections[:do]) ++ Syntax.clauses(sections[:after]), point, run)

  # Follows the clauses that take one of these values. Values that no clause tells apart are
  # followed once.
  defp taking(clauses, ways, run) do
    ways
    |> Enum.flat_map(fn {point, outcome} ->
      taken(Syntax.clauses(clauses), point, outcome, run)
    end)
    |> Enum.uniq()
    |> Reader.each(run, fn {body, point}, run -> Reader.ways(body, point, run) end)
  end

  # The first clause that takes a value for sure is the last one to look at.
  defp taken(clauses, point, outcome, run) do
    {taken, _found} =
      Enum.flat_map_reduce(clauses, false, fn
        _clause, true ->
          {:halt, true}

        {:->, _meta, [patterns, body]}, false ->
          answer = Match.clause(run.program, patterns, outcome)
          there = {body, bound(point, List.first(patterns), outcome)}
          {if(answer == :no, do: [], else: [there]), answer == :yes}
      end)

    taken
  end

  defp any(clauses, point, run),
    do:
      Reader.each(clauses, run, fn {:->, _meta, [_patterns, body]}, run ->
        Reader.ways(body, point, run)
      end)

  defp try_else(nil, ways, run), do: {ways, run}

  defp try_else(clauses, ways, run), do: taking(clauses, ways, run)

  # One line of a `with`: where the next one starts, and what the `with` gives when this one
  # does not match.
  defp step({:<-, _meta, [pattern, value]} = line, otherwise, {points, {given, run}}) do
    value = Syntax.with_place(value, line)
    {ways, run} = Reader.each(points, run, &Reader.ways(value, &1, &2))

    ways =
      for {_at, outcome} = way <- ways, do: {way, Match.clause(run.program, [pattern], outcome)}

    going = for {{at, outcome}, answer} <- ways, answer != :no, do: bound(at, pattern, outcome)
    others = for {way, answer} <- ways, answer != :yes, do: way

    {Reader.few(going), Reader.both({given, run}, &otherwise(otherwise, others, pattern, &1))}
  end

  defp step(line, _otherwise, {points, {given, run}}) do
    {points, run} = Reader.points([line], points, run)
    {points, {given, run}}
  end

  # Without `else`, `with` gives back what did not match.
  defp otherwise({nil, at}, ways, pattern, run) do
    ways =
      for {point, outcome} <- ways do
        if outcome.kind == :value,
          do: {point, %{outcome | to: {:unmatched, pattern, at}}},
          else: {point, outcome}
      end

    {ways, run}
  end

  defp otherwise({clauses, _at}, ways, _pattern, run), do: taking(clauses, ways, run)

  @doc "Keeps an outcome under the name that a pattern gives it."
  @spec bound(Point.t(), Macro.t(), Outcome.t()) :: Point.t()
  def bound(point, _pattern, %Outcome{kind: :value}), do: point

  def bound(point, {:when, _meta, [pattern | _guard]}, outcome),
    do: bound(point, pattern, outcome)

  def bound(point, {:=, _meta, [left, right]}, outcome),
    do: point |> bound(left, outcome) |> bound(right, outcome)

  def bound(point, {name, meta, context}, outcome) when is_atom(name) and is_atom(context),
    do: %{point | values: Map.put(point.values, meta[:binds], outcome)}

  def bound(point, _pattern, _outcome), do: point
end
