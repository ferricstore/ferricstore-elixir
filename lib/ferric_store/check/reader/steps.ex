defmodule FerricStore.Check.Reader.Steps do
  @moduledoc false

  # Calls of the SDK with which a handler moves or ends its Flow itself.

  alias FerricStore.Check.{Guards, Job, Names, Options, Outcome, Reader, Reading}
  alias FerricStore.Check.Reader.{Calls, Point}
  alias FerricStore.Check.{Syntax, Values}

  @modules [
    FerricStore.Workflow,
    FerricStore.Flow,
    FerricStore.Flow.Children,
    FerricStore.SDK.Flow
  ]
  @ends [:complete, :fail, :retry, :release]
  @commands [:step, :advance, :transition, :wait_for_children, :cancel | @ends]

  @doc "Whether a call is one of these."
  @spec moves?(Macro.t()) :: boolean()
  def moves?(node) do
    case Syntax.callee(node) do
      {module, name} -> module in @modules and name in @commands
      nil -> false
    end
  end

  @doc "Follows such a call. `nil` when it is none."
  @spec ways(Macro.t(), Point.t(), Reader.run()) :: {[Reader.way()], Reader.run()} | nil
  def ways(node, point, run) do
    if moves?(node) do
      {_module, name} = Syntax.callee(node)
      arguments = Syntax.arguments(node)

      case whose(arguments, run) do
        :ours -> move(name, arguments, node, point, run)
        :unknown -> by_hand(node, point, run)
        :another -> {[{point, Outcome.value(node)}], run}
      end
    end
  end

  # The second argument is the job, or its id.
  defp whose([_flow, job | _rest], run) do
    cond do
      Job.part(run.program, job, run.given) in [:job, :id] -> :ours
      mentions_the_job?(job, run) -> :unknown
      true -> :another
    end
  end

  defp whose(_arguments, _run), do: :unknown

  defp mentions_the_job?(node, run) do
    root = Values.root(run.program, node)
    Enum.any?(Syntax.all(root), &(Job.part(run.program, &1, run.given) in [:job, :id]))
  end

  defp by_hand(node, point, run) do
    reading = Reading.by_hand(run.reading, point.states)
    {[{point, Outcome.value(node)}], %{run | reading: reading}}
  end

  defp move(name, [_flow, _job, options], node, point, run) when name in [:step, :advance] do
    options = Options.of(run.program, options)
    run = if name == :step, do: runs(Options.get(options, :run), node, point, run), else: run
    to = Options.get(options, :to_state)
    outcome = to(node, to, options, run)
    reading = Reading.move(run.reading, run.program, point.states, outcome, name)
    states = if outcome.targets, do: outcome.targets.values, else: []
    moved = %{point | states: states, moved: name}
    answers = [{moved, answer(:moved, name, node)}, {point, answer(:refused, name, node)}]
    {answers, %{run | reading: reading}}
  end

  defp move(:transition, [_flow, _id, _from, to, options], node, point, run),
    do: given_away(node, to(node, to, Options.of(run.program, options), run), point, run)

  defp move(:transition, [_flow, _id, options], node, point, run) do
    options = Options.of(run.program, options)
    given_away(node, to(node, Options.get(options, :to_state), options, run), point, run)
  end

  defp move(:wait_for_children, [_flow, _job, _children, options], node, point, run) do
    outcome = %Outcome{kind: :children, node: node, options: Options.of(run.program, options)}
    reading = Reading.children(run.reading, run.program, point.states, outcome, run.given)
    {[{nowhere(point), Outcome.value(node)}], %{run | reading: reading}}
  end

  defp move(name, _arguments, node, point, run) when name in @ends or name == :cancel do
    kind = if name == :cancel, do: :fail, else: name
    given_away(node, %Outcome{kind: kind, node: node}, point, run)
  end

  defp move(_name, _arguments, node, point, run), do: by_hand(node, point, run)

  defp given_away(node, outcome, point, run) do
    reading = Reading.outcome(run.reading, run.program, point.states, outcome)
    {[{nowhere(point), Outcome.value(node)}], %{run | reading: reading}}
  end

  # What the handler returns after this counts no more.
  defp nowhere(point), do: %{point | states: [], moved: nil}

  defp to(node, to, options, run) do
    targets = to && Names.of(run.program, to, run.given)
    %Outcome{kind: :transition, node: node, to: to, targets: targets, options: options}
  end

  defp answer(kind, name, node), do: %Outcome{kind: kind, node: node, to: name}

  # What `step/3` runs is followed for its calls only: what it returns is stored.
  defp runs(nil, _node, _point, run), do: run

  defp runs(function, node, point, run) do
    case Calls.function(run.program, function) do
      nil ->
        run

      found ->
        way = %{Guards.way(run.program, node, run.way) | in_step?: true}
        whole = run.reading
        inner = %{run | way: way, reading: %Reading{calls: whole.calls}}
        {_ways, done} = Calls.clauses(found, found.clauses, point, inner)
        %{run | reading: %{whole | calls: done.reading.calls}, known: done.known}
    end
  end
end
