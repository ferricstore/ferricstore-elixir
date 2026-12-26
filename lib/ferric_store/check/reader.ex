defmodule FerricStore.Check.Reader do
  @moduledoc false

  # Follows a handler with the state that its Flow is in at each line, because `step/3` and
  # `advance/3` move the Flow while the handler goes on. Functions of your own that it calls
  # are followed too. Both sides of an `if` count, whatever the condition says.
  #
  # A way is `{point, outcome}`: where the Flow is, and the value of the line that was read.

  alias FerricStore.Check.{Answers, Match, Names, Outcome, Program, Reading, Syntax, Values}
  alias FerricStore.Check.Reader.{Calls, Choices}

  defmodule Point do
    @moduledoc false
    # The states a Flow may be in. None after the handler gave it away.
    # `moved` is `:step` or `:advance` after a call that gave the Flow new tokens, which
    # the worker does not know.
    @type t :: %__MODULE__{}
    defstruct states: [], moved: nil, values: %{}
  end

  defmodule Run do
    @moduledoc false
    @type t :: %__MODULE__{}
    @enforce_keys [:program]
    defstruct [
      :program,
      reading: %Reading{},
      given: %{},
      way: %{once?: false, in_loop?: false, by_effect?: false, in_step?: false},
      # what the function that is followed calls the job
      job: nil,
      active: [],
      known: %{},
      caught?: false,
      # whether results are stored by the codec that takes no maps
      raw?: false
    ]
  end

  @type way :: {Point.t(), Outcome.t()}
  @type run :: Run.t()

  @max_points 24
  @choices [:if, :unless, :case, :cond, :with, :try, :receive]

  @doc "What all handlers of a workflow do."
  @spec workflow(Program.t(), struct()) :: Reading.t()
  def workflow(program, flow) do
    Enum.reduce(flow.handlers, %Reading{}, fn {state, handler}, reading ->
      handler(%Run{program: program, reading: reading, raw?: flow.raw?}, state, handler.function)
    end)
  end

  defp handler(%Run{program: program, reading: reading} = run, state, function) do
    case Calls.function(program, function) do
      nil ->
        Reading.add(reading, :unread, [state], {function})

      found ->
        run = %{run | given: Map.put(defaults(program, found), {found.reference, 0}, :job)}
        taken = Calls.taken(program, found, [nil])
        {ways, run} = Calls.clauses(found, taken, %Point{states: [state]}, run)

        ways
        |> Enum.map(fn {point, outcome} -> {point, placed(outcome, function)} end)
        |> Enum.reduce(run.reading, &answer(&1, run, &2))
        |> or_unread(state, function)
    end
  end

  defp placed(outcome, outer), do: %{outcome | node: Syntax.with_place(outcome.node, outer)}

  # `&charge/1` for `def charge(job, to \\\\ "packed")`
  defp defaults(program, found) do
    for {place, value} <- found.defaults,
        names = Names.of(program, value),
        into: %{},
        do: {{found.reference, place}, names}
  end

  # One that never returns, or only calls itself.
  defp or_unread(reading, state, function) do
    said = [reading.computed, reading.unread, reading.atoms, reading.refused, reading.wrong]

    if is_map_key(reading.ends, state) or state in reading.by_hand or
         Enum.any?(reading.edges, &(&1.source == state)) or
         Enum.any?(List.flatten(said), &(elem(&1, 0) == state)),
       do: reading,
       else: Reading.add(reading, :unread, [state], {function})
  end

  # What a handler returns after `step/3` is refused.
  defp answer({%Point{states: states, moved: moved}, outcome}, _run, reading) when moved != nil do
    if Outcome.made?(outcome),
      do: Reading.add(reading, :refused, states, {outcome, moved}),
      else: reading
  end

  defp answer({%Point{states: states}, outcome}, run, reading) do
    case Answers.kind(run.program, outcome, run.given, run.raw?) do
      :outcome -> Reading.outcome(reading, run.program, states, outcome)
      :unread -> Reading.add(reading, :unread, states, {outcome.node})
      kind -> wrong(reading, Enum.reject(states, &(&1 in reading.by_hand)), outcome, kind)
    end
  end

  defp wrong(reading, states, outcome, kind),
    do: reading |> Reading.add(:wrong, states, {outcome, kind}) |> Reading.ended(states, :fail)

  @doc "Follows an expression."
  @spec ways(Macro.t(), Point.t(), run()) :: {[way()], run()}
  def ways({:__block__, _meta, [literal]} = node, point, run) when not is_tuple(literal),
    do: {[{point, Outcome.of(run.program, node, run.given)}], run}

  def ways({:__block__, _meta, lines}, point, run) do
    {before, [last]} = Enum.split(lines, -1)
    {points, run} = Enum.reduce(before, {[point], run}, &line/2)
    each(points, run, &ways(last, &1, &2))
  end

  def ways({:=, _meta, [pattern, value]}, point, run) do
    {ways, run} = ways(value, point, run)

    {for({point, outcome} <- ways, set?(run, pattern, outcome)) do
       {Choices.bound(point, pattern, outcome), outcome}
     end, run}
  end

  def ways({form, _meta, parts} = node, point, run) when form in @choices and is_list(parts),
    do: Choices.ways(node, point, run)

  def ways({:for, _meta, arguments} = node, point, run) when is_list(arguments) do
    {steps, [sections]} = Enum.split(arguments, -1)
    {points, run} = points(Enum.map(steps, &generated/1), [point], run)
    {inside, run} = points(bodies(sections[:do]), points, run)
    {valued(Enum.uniq(points ++ inside), node), run}
  end

  def ways({form, _meta, [left, right]} = node, point, run) when form in [:||, :or, :&&, :and] do
    {ways, run} = ways(left, point, run)
    {done, going} = Enum.split_with(ways, &(Outcome.made?(elem(&1, 1)) and form in [:||, :or]))
    points = going |> Enum.map(&elem(&1, 0)) |> Enum.uniq()
    stays = if form in [:&&, :and], do: valued(points, node), else: []
    right = Syntax.with_place(right, node)
    both({done ++ stays, run}, fn run -> each(points, run, &ways(right, &1, &2)) end)
  end

  def ways({name, meta, context} = node, point, run) when is_atom(name) and is_atom(context),
    do: {[{point, point.values[meta[:binds]] || named(node, run)}], run}

  def ways({:@, _meta, _name} = node, point, run), do: {[{point, named(node, run)}], run}

  def ways({form, _meta, _parts} = node, point, run) when form in [:fn, :&, :__aliases__],
    do: {[{point, Outcome.value(node)}], run}

  def ways({_form, _meta, arguments} = node, point, run) when is_list(arguments) do
    if Syntax.callee(node) != nil or is_tuple(elem(node, 0)) do
      Calls.ways(node, point, run)
    else
      {points, run} = points(parts(arguments), [point], run)
      outcome = Outcome.of(run.program, node, run.given)
      {Enum.map(points, &{&1, outcome}), run}
    end
  end

  def ways(node, point, run) do
    {points, run} = points(parts(node), [point], run)
    {valued(points, node), run}
  end

  # What a list, a map or a tuple is made of.
  defp parts(list) when is_list(list), do: Enum.flat_map(list, &parts/1)
  defp parts({key, value}), do: parts(key) ++ parts(value)
  defp parts(node) when is_tuple(node), do: [node]
  defp parts(_literal), do: []

  # A name for something that was not made on the way here.
  defp named(node, run) do
    case Values.root(run.program, node) do
      ^node -> Outcome.value(node)
      {:{}, _meta, _parts} = tuple -> Outcome.of(run.program, tuple, run.given)
      literal when not is_tuple(literal) -> of_literal(node, literal, run)
      _other -> Outcome.value(node)
    end
  end

  defp of_literal({_name, meta, _context}, literal, run),
    do: Outcome.of(run.program, {:__block__, meta, [literal]}, run.given)

  # Lines

  # Every line but the last. What it gives is lost.
  defp line(node, {points, run}) do
    {ways, run} = each(points, run, &ways(node, &1, &2))
    run = Enum.reduce(ways, run, &dropped(&1, node, &2))
    {few(Enum.map(ways, &elem(&1, 0))), run}
  end

  defp dropped(_way, {:=, _meta, _parts}, run), do: run

  defp dropped({point, outcome}, node, run) do
    outcome = placed(outcome, node)

    if Outcome.made?(outcome) and not run.way.in_step? do
      sure = Enum.any?(Syntax.all(node), &(Syntax.at(&1) == Syntax.at(outcome.node)))
      %{run | reading: Reading.add(run.reading, :dropped, point.states, {outcome, node, sure})}
    else
      run
    end
  end

  @doc "Follows these nodes for what they do, whatever they give."
  @spec points([Macro.t()], [Point.t()], run()) :: {[Point.t()], run()}
  def points(nodes, points, run) do
    Enum.reduce(nodes, {points, run}, fn node, {points, run} ->
      {ways, run} = each(points, run, &ways(node, &1, &2))
      {few(Enum.map(ways, &elem(&1, 0))), run}
    end)
  end

  @doc "Very many ways are not told apart any more."
  @spec few([Point.t()]) :: [Point.t()]
  def few(points) do
    points = Enum.uniq(points)

    if length(points) > @max_points do
      states = points |> Enum.flat_map(& &1.states) |> Enum.uniq()
      [%Point{states: states, moved: Enum.find_value(points, & &1.moved)}]
    else
      points
    end
  end

  @spec each([item], run(), (item, run() -> {[way()], run()})) :: {[way()], run()}
        when item: term()
  def each(items, run, follow) do
    {ways, run} = Enum.flat_map_reduce(items, run, follow)
    {Enum.uniq(ways), run}
  end

  @spec both({[way()], run()}, (run() -> {[way()], run()})) :: {[way()], run()}
  def both({ways, run}, follow) do
    {more, run} = follow.(run)
    {Enum.uniq(ways ++ more), run}
  end

  @spec valued([Point.t()], Macro.t()) :: [way()]
  def valued(points, node), do: Enum.map(points, &{&1, Outcome.value(node)})

  defp generated({:<-, _meta, [_pattern, value]}), do: value
  defp generated(filter), do: filter

  # What a `for` runs, which has clauses with `reduce:`.
  defp bodies([{:->, _meta, _clause} | _more] = clauses),
    do: for({:->, _meta, [_patterns, body]} <- clauses, do: body)

  defp bodies(body), do: [body]

  # After `job = advance(...)` the code goes on as if it worked.
  defp set?(_run, {name, _meta, context}, %Outcome{kind: :refused, to: :advance})
       when is_atom(name) and is_atom(context),
       do: false

  defp set?(run, pattern, outcome), do: Match.clause(run.program, [pattern], outcome) != :no
end
