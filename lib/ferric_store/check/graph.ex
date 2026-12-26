defmodule FerricStore.Check.Graph do
  @moduledoc false

  # The states of one workflow, and the ways between them.

  alias FerricStore.Check.{Flows, Names, Reading, Results, Syntax}
  alias FerricStore.Check.Reading.Edge

  @enforce_keys [:flows, :flow, :own]
  defstruct [
    :flows,
    :flow,
    # what its own handlers do
    :own,
    # Another program, or another worker, may handle other states of the same type.
    mates: [],
    readings: [],
    handled: MapSet.new(),
    edges: [],
    external: MapSet.new()
  ]

  @type t :: %__MODULE__{}
  @type state :: Reading.state()

  # The states that only the server puts a Flow in, and what to write in place of them.
  @ends %{
    "completed" => "return {:complete, result}",
    "failed" => "return {:fail, reason}",
    "cancelled" => "return {:fail, reason}, or cancel the Flow from outside its handler"
  }
  @reserved Map.put(
              @ends,
              "running",
              "write a state of your own: the server calls a Flow running while a worker holds it"
            )

  @spec ends() :: %{state() => binary()}
  def ends, do: @ends

  @spec reserved() :: %{state() => binary()}
  def reserved, do: @reserved

  @doc "Puts together what is known of a workflow. `external` are states from the command line."
  @spec new(Flows.t(), struct(), %{term() => Reading.t()}, [state()], Results.t()) :: t()
  def new(flows, flow, readings, external, results) do
    mates = for mate <- flows.workflows, mate.key != flow.key, same_type?(mate, flow), do: mate
    all = [flow | mates]

    graph = %__MODULE__{
      flows: flows,
      flow: flow,
      own: readings[flow.key],
      mates: mates,
      readings: Enum.map(all, &readings[&1.key]),
      handled: for(one <- all, {state, _handler} <- one.handlers, into: MapSet.new(), do: state)
    }

    graph = %{graph | edges: edges(graph)}
    marked = for edge <- graph.edges, Results.external?(results, edge.node), do: edge.target
    %{graph | external: MapSet.new(external ++ marked ++ first_marked(flow, results))}
  end

  defp same_type?(one, other), do: one.type != nil and one.type == other.type

  defp first_marked(%{first: %Names{values: values}} = flow, results),
    do: if(Results.external?(results, flow.node), do: values, else: [])

  defp first_marked(_flow, _results), do: []

  # Edges

  defp edges(graph) do
    signals =
      for %{leaves: %Names{}, enters: %Names{}} = signal <- graph.flows.signals,
          source <- signal.leaves.values,
          target <- signal.enters.values,
          do: %Edge{
            source: source,
            target: target,
            by: :signal,
            node: signal.node,
            sure?: signal.enters.sure?
          }

    Enum.flat_map(graph.readings, & &1.edges) ++ retries(graph) ++ signals
  end

  # Where a Flow goes when its last try failed: a rule for the state wins.
  defp retries(graph) do
    policies = for policy <- graph.flows.policies, same_type?(policy, graph.flow), do: policy

    for state <- graph.handled,
        policy =
          Enum.find(policies, &(&1.state == state)) || Enum.find(policies, &(&1.state == nil)),
        policy.target != nil and not is_map_key(@reserved, policy.target),
        do: %Edge{source: state, target: policy.target, by: :retries, node: policy.node}
  end

  @doc "Every state that a Flow can come to from these."
  @spec reach(t(), Enumerable.t(state()), [Edge.t()]) :: MapSet.t(state())
  def reach(graph, start, more \\ []) do
    next = Enum.group_by(graph.edges ++ more, & &1.source, & &1.target)
    spread(MapSet.new(start), Enum.to_list(start), next)
  end

  defp spread(reached, [], _next), do: reached

  defp spread(reached, [state | waiting], next) do
    new = for target <- Map.get(next, state, []), target not in reached, uniq: true, do: target
    spread(MapSet.union(reached, MapSet.new(new)), new ++ waiting, next)
  end

  @doc "Whether a Flow can leave a state and come back to it."
  @spec comes_again?(t(), state()) :: boolean()
  def comes_again?(graph, state) do
    # A step that is stored moves the Flow on. It does not run once more from there.
    ways =
      for %{source: ^state} = edge <- graph.edges,
          not (edge.by == :step and edge.target == state),
          do: edge.target

    state in reach(graph, ways)
  end

  @doc """
  What is known about one state: `next`, the edges from it; `ends`; `may_end?`; and
  `whole?`, which is false when the Flow may leave it by ways that cannot be read.
  """
  @spec known(t(), state()) :: %{
          next: [Edge.t()],
          ends: [atom()],
          may_end?: boolean(),
          whole?: boolean()
        }
  def known(graph, state) do
    next = Enum.filter(graph.edges, &(&1.source == state))
    ends = for reading <- graph.readings, kind <- Map.get(reading.ends, state, []), do: kind
    unread? = Enum.any?(graph.readings, &unread?(&1, state))
    final? = is_map_key(@reserved, state)
    # A state without a handler is left by what can be read, or by something else.
    waiting? = state not in graph.handled and not final?

    %{
      next: next,
      ends: Enum.filter([:complete, :fail, :retry, :release], &(&1 in ends)),
      may_end?: ends != [] or unread? or waiting? or final? or refused?(graph, state),
      whole?: not unread? and (not waiting? or next != [])
    }
  end

  defp refused?(graph, state), do: Enum.any?(graph.readings, &listed?(&1.refused, state))

  defp unread?(reading, state) do
    state in reading.by_hand or
      Enum.any?([reading.computed, reading.unread, reading.atoms], &listed?(&1, state))
  end

  defp listed?(entries, state), do: Enum.any?(entries, &(elem(&1, 0) == state))

  @doc "States in the order of their handlers, and those without one after them."
  @spec by_line(t(), Enumerable.t(state())) :: [state()]
  def by_line(graph, states), do: Enum.sort_by(states, &order(graph, &1))

  defp order(graph, state) do
    case graph.flow.handlers do
      %{^state => handler} -> {0, Syntax.at(handler.function), state}
      _others -> {1, nil, state}
    end
  end
end
