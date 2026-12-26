defmodule FerricStore.Check.Reader.Calls do
  @moduledoc false

  # Follows a call: into a function of your own, or to what is known of the others.

  alias FerricStore.Check.{Answers, Guards, Job, Match, Names, Outcome, Program, Reader, Reading}
  alias FerricStore.Check.Reader.{Point, Steps}
  alias FerricStore.Check.{Syntax, Values}

  # A call of a handler, for the rules about work that runs twice.
  defmodule Call do
    @moduledoc false
    defstruct [:node, :way, :given, :job, states: []]
  end

  @raises [:raise, :reraise, :exit, :throw]
  @gives_it_back [{IO, :inspect}, {Kernel, :dbg}, {Kernel, :tap}]
  @max_depth 25

  @spec ways(Macro.t(), Point.t(), Reader.run()) :: {[Reader.way()], Reader.run()}
  def ways(node, point, run) do
    {given, points, run} = arguments(node, point, run)
    run = Enum.reduce(points, run, &note(node, &1, &2))
    Reader.each(points, run, &called(node, given, &1, &2))
  end

  # What each argument may be, and where the Flow is after them.
  defp arguments(node, point, run) do
    before = List.wrap(owner(node)) ++ Syntax.arguments(node)

    {given, {points, run}} =
      Enum.map_reduce(before, {[point], run}, fn argument, {points, run} ->
        {ways, run} = argument(argument, node, points, run)
        outcomes = ways |> Enum.map(&elem(&1, 1)) |> Enum.filter(&(&1.kind != :value))
        {{argument, Enum.uniq(outcomes)}, {ways |> Enum.map(&elem(&1, 0)) |> Enum.uniq(), run}}
      end)

    given = if owner(node), do: tl(given), else: given
    {given, points, run}
  end

  # A function that is given to another one may run, or not.
  defp argument({form, _meta, _parts} = argument, node, points, run) when form in [:fn, :&] do
    function = if not Steps.moves?(node), do: function(run.program, argument)
    in_loop? = run.way.in_loop? or Syntax.loop?(Syntax.callee(node))
    there = %{run | way: %{run.way | in_loop?: in_loop?}}
    {ways, there} = Reader.each(points, there, &inside(function, node, [], &1, &2))
    {Enum.uniq(Reader.valued(points, argument) ++ ways), %{there | way: run.way}}
  end

  defp argument(argument, _node, points, run),
    do: Reader.each(points, run, &Reader.ways(argument, &1, &2))

  defp owner({{:., _dot, [owner | _name]}, meta, _arguments}),
    do: if(meta[:calls] == nil, do: owner)

  defp owner(_local), do: nil

  defp note(node, point, run) do
    way = Guards.way(run.program, node, run.way)
    key = {Syntax.at(node), way}
    call = %Call{node: node, way: way, given: run.given, job: run.job, states: point.states}

    calls =
      Map.update(run.reading.calls, key, call, fn known ->
        %{known | states: Enum.uniq(known.states ++ point.states)}
      end)

    %{run | reading: %{run.reading | calls: calls}}
  end

  defp called(node, given, point, run) do
    callee = Syntax.callee(node)

    cond do
      match?({Kernel, name} when name in @raises, callee) -> raised(point, run)
      callee in @gives_it_back -> first(node, given, point, run)
      function = own(node, run) -> inside(function, node, given, point, run)
      ways = Steps.ways(node, point, run) -> ways
      gives_an_outcome?(given, node, run) -> {[{point, Outcome.unread(node)}], run}
      true -> {[{point, Outcome.value(node)}], run}
    end
  end

  # It may give back an outcome that it was given.
  defp gives_an_outcome?(given, node, run) do
    made = for {_argument, outcomes} <- given, outcome <- outcomes, do: Outcome.made?(outcome)
    Enum.any?(made) and not Answers.no_outcome?(run.program, node)
  end

  defp raised(point, run) do
    states = if run.caught?, do: [], else: point.states
    {[], %{run | reading: Reading.ended(run.reading, states, :fail)}}
  end

  defp first(node, [{argument, outcomes} | _more], point, run) do
    outcomes =
      if outcomes == [], do: [Outcome.value(Syntax.with_place(argument, node))], else: outcomes

    {Enum.map(outcomes, &{point, &1}), run}
  end

  defp first(node, [], point, run), do: {[{point, Outcome.value(node)}], run}

  # Functions of your own

  defp own({{:., _dot, [function]}, _meta, _arguments}, run), do: function(run.program, function)

  defp own(node, run) do
    if Syntax.callee(node) == {Kernel, :then},
      do: function(run.program, List.last(Syntax.arguments(node))),
      else: Program.function(run.program, node)
  end

  @doc "The function that an expression stands for: `fn ... end`, `&name/1` or a name for one."
  @spec function(Program.t(), Macro.t()) :: Program.function_() | nil
  def function(program, node) do
    case Values.all(program, node) do
      [{:fn, meta, clauses}] ->
        clauses =
          for {:->, _meta, [parameters, body]} <- clauses,
              do: clause(parameters, body)

        %{reference: {:fn, meta[:at], nil}, clauses: clauses, defaults: %{}, at: meta[:at]}

      [{:&, meta, _name}] ->
        meta[:captures] && Program.find(program, meta[:captures])

      _other ->
        nil
    end
  end

  defp clause([{:when, _meta, parts}], body),
    do: %{parameters: Enum.drop(parts, -1), body: body, guarded?: true}

  defp clause(parameters, body), do: %{parameters: parameters, body: body, guarded?: false}

  defp inside(nil, node, _given, point, run), do: {[{point, Outcome.value(node)}], run}

  defp inside(function, node, given, point, run) do
    arguments = written(function, node)
    taken = taken(run.program, function, arguments)
    told = told(function, arguments, run)
    way = Guards.way(run.program, node, run.way)
    values = held(function, given)
    key = {function.reference, places(taken), point.states, point.moved}
    question = {key, way, told, values, run.caught?}

    cond do
      ways = run.known[question] ->
        {restored(ways, point), run}

      key in run.active ->
        # It calls itself: that adds nothing new.
        {[], run}

      length(run.active) > @max_depth ->
        {[{point, Outcome.unread(node)}], run}

      true ->
        start = %{point | values: Map.merge(point.values, values)}
        inner = %{run | given: Map.merge(run.given, told), way: way, active: [key | run.active]}
        {ways, inner} = clauses(function, taken, start, inner)
        known = Map.put(inner.known, question, ways)
        {restored(ways, point), %{run | reading: inner.reading, known: known}}
    end
  end

  defp places(clauses), do: for(%{body: body} <- clauses, do: Syntax.lines(body))

  defp restored(ways, point),
    do:
      ways
      |> Enum.map(fn {at, outcome} -> {%{at | values: point.values}, outcome} end)
      |> Enum.uniq()

  @doc "The clauses of a function that may take these arguments."
  @spec taken(Program.t(), Program.function_(), [Macro.t() | nil]) :: [map()]
  def taken(program, function, arguments) do
    {taken, _found} =
      Enum.flat_map_reduce(function.clauses, false, fn
        _clause, true ->
          {:halt, true}

        clause, false ->
          answer = Match.parameters(program, clause.parameters, arguments)
          {if(answer == :no, do: [], else: [clause]), answer == :yes and not clause.guarded?}
      end)

    taken
  end

  @doc "Follows some clauses of a function."
  @spec clauses(Program.function_(), [map()], Point.t(), Reader.run()) ::
          {[Reader.way()], Reader.run()}
  def clauses(function, taken, point, run) do
    Reader.each(taken, run, fn clause, run ->
      job = Job.name(clause.parameters, function.reference, run.given)
      Reader.ways(clause.body, point, %{run | job: job})
    end)
  end

  defp written(%{reference: {:fn, _at, _arity}} = function, node) do
    {arguments, _names} = Enum.split(arguments_of(function, node), parameters(function))
    arguments ++ List.duplicate(nil, parameters(function) - length(arguments))
  end

  defp written(%{reference: {_module, _name, arity}} = function, node) do
    given = Program.given(function, node)
    for place <- 0..(arity - 1)//1, do: given[place]
  end

  defp parameters(%{clauses: [%{parameters: parameters} | _more]}), do: length(parameters)

  # `then(value, function)` and `function.(value)` give the value. Others give nobody knows what.
  defp arguments_of(function, {{:., _dot, [_function]}, _meta, arguments}) when function != nil,
    do: arguments

  defp arguments_of(_function, node) do
    if Syntax.callee(node) == {Kernel, :then},
      do: Enum.take(Syntax.arguments(node), 1),
      else: []
  end

  # The job, its id and the texts that this call gives for the parameters.
  defp told(function, arguments, run) do
    for {value, place} <- Enum.with_index(arguments),
        value != nil,
        told = of(value, run),
        into: %{},
        do: {{function.reference, place}, told}
  end

  defp of(value, run),
    do: Job.part(run.program, value, run.given) || Names.of(run.program, value, run.given)

  # An outcome that is given for a parameter.
  defp held(function, given) do
    for %{parameters: parameters} <- function.clauses,
        {{name, meta, context}, {_argument, [outcome]}} <- Enum.zip(parameters, given),
        is_atom(name) and is_atom(context),
        into: %{},
        do: {meta[:binds], outcome}
  end
end
