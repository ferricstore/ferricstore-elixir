defmodule FerricStore.Check.Rules.Ways do
  @moduledoc false

  # FLOW003, a Flow that goes round for ever, and FLOW004, a state that no Flow comes to.

  alias FerricStore.Check.{Doubts, Graph, Results, Rules}
  alias FerricStore.Check.Reading.Edge
  alias FerricStore.Check.Rules.Starts

  @spec apply(Results.t(), Graph.t()) :: Results.t()
  def apply(results, graph),
    do: results |> endless(graph) |> of_the_server(graph) |> never_reached(graph)

  # FLOW003

  defp endless(results, graph) do
    states = Enum.uniq(Enum.to_list(graph.handled) ++ Enum.map(graph.edges, & &1.target))

    ending =
      for state <- states, Graph.known(graph, state).may_end?, into: MapSet.new(), do: state

    stuck =
      for state <- Graph.by_line(graph, Map.keys(graph.flow.handlers)),
          loop = Graph.reach(graph, [state]),
          MapSet.disjoint?(loop, ending),
          # Only the loop itself is told, not the states that lead to it.
          Enum.all?(loop, &(state in Graph.reach(graph, [&1]))),
          do: {state, loop}

    stuck
    |> Enum.uniq_by(&elem(&1, 1))
    |> Enum.reduce(results, fn {state, loop}, results -> endless(results, graph, state, loop) end)
  end

  defp endless(results, graph, state, loop) do
    waits? = Enum.any?(graph.edges, &(&1.waits? and &1.source in loop))
    sure? = not waits? and Enum.all?(graph.flows.signals, &(&1.leaves != nil))

    others =
      graph |> Graph.by_line(MapSet.delete(loop, state)) |> Enum.map_join(", ", &~s("#{&1}"))

    back = if others == "", do: "back to itself", else: "to #{others} and back"
    end_it = "return :complete or {:fail, reason} when the work is done"

    {why, fix} =
      if waits?,
        do:
          {", so it ends only when something outside ends it",
           ". If it is meant to go on until it is cancelled, add # flow: ignore FLOW003"},
        else: {"", ""}

    Rules.add(results, graph, "FLOW003", Rules.severity(sure?), node(graph, state), state, {
      ~s("#{state}" goes on for ever: it only leads #{back}),
      "nothing in these states completes or fails the Flow" <> why,
      end_it <> fix
    })
  end

  defp node(graph, state), do: graph.flow.handlers[state].function

  # FLOW004

  defp of_the_server(results, graph) do
    reserved = for {state, _handler} <- graph.flow.handlers, reserved?(state), do: state

    graph
    |> Graph.by_line(reserved)
    |> Enum.reduce(results, fn state, results ->
      Rules.add(results, graph, "FLOW004", :warning, node(graph, state), state, {
        ~s(the handler of "#{state}" never runs),
        "only the server puts a Flow in this state, and no worker takes it from there",
        "give the state another name, and end the Flow there with :complete or {:fail, reason}"
      })
    end)
  end

  defp reserved?(state), do: is_map_key(Graph.reserved(), state)

  defp never_reached(results, graph) do
    # An outcome that is not returned is told by itself, not once more for each state after it.
    meant =
      for {state, outcome, _line, _sure} <- graph.own.dropped,
          target <- targets(outcome),
          do: edge(state, target)

    refused =
      for {state, outcome, _after} <- graph.own.refused,
          target <- targets(outcome),
          do: edge(state, target)

    waiting =
      for state <- unreached(graph, meant ++ refused) || [], not reserved?(state), do: state

    tell(results, graph, waiting)
  end

  defp targets(%{targets: nil}), do: []
  defp targets(%{targets: names}), do: names.values
  defp edge(source, target), do: %Edge{source: source, target: target, by: :transition, node: nil}

  defp tell(results, _graph, []), do: results

  defp tell(results, graph, waiting) do
    # The first of a chain, and not those that only it leads to.
    led_to =
      for edge <- graph.edges, edge.source in waiting, edge.source != edge.target, do: edge.target

    state = graph |> Graph.by_line(waiting) |> Enum.min_by(&(&1 in led_to))
    from = if graph.flow.first, do: ~s( from "#{hd(graph.flow.first.values)}"), else: ""

    results =
      Rules.add(results, graph, "FLOW004", :warning, node(graph, state), state, {
        ~s(no Flow comes to "#{state}"),
        "nothing leads there" <> from,
        "go to it from another state, or remove it when no Flow is in it any more"
      })

    after_it = Graph.reach(graph, [state])
    tell(results, graph, Enum.reject(waiting, &(&1 in after_it)))
  end

  @doc "The states with a handler that no Flow comes to, or `nil` when nobody can say."
  @spec unreached(Graph.t(), [Edge.t()]) :: [Graph.state()] | nil
  def unreached(graph, more \\ []) do
    with entries when entries != nil <- entries(graph),
         reached = Graph.reach(graph, entries, more),
         true <- Enum.all?(reached, &Graph.known(graph, &1).whole?) do
      Map.keys(graph.flow.handlers) -- MapSet.to_list(reached)
    else
      _unknown -> nil
    end
  end

  # The states a Flow can start in, or be put in. `nil` when not all of them can be read.
  defp entries(graph) do
    firsts = for flow <- [graph.flow | graph.mates ++ Doubts.starters(graph)], do: flow.first
    entered = for mention <- Doubts.about_type(graph, graph.flows.entered), do: mention.states
    signals = for signal <- graph.flows.signals, side <- [signal.leaves, signal.enters], do: side

    unread? =
      graph.flow.unread != [] or Enum.any?(graph.mates, &(&1.unread != [])) or
        nil in (firsts ++ entered ++ signals)

    if not unread? and not Starts.told?(graph), do: entries(graph, firsts, entered)
  end

  defp entries(graph, firsts, entered) do
    named = for names <- firsts ++ entered, state <- names.values, do: state
    known = Enum.to_list(graph.handled) ++ Enum.map(graph.edges, & &1.target) ++ named

    # A signal moves a Flow from a state that nothing here leads to.
    signals =
      for signal <- graph.flows.signals,
          not Enum.any?(signal.leaves.values, &(&1 in known)),
          state <- signal.enters.values,
          do: state

    Enum.uniq(named ++ signals)
  end
end
