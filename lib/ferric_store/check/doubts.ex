defmodule FerricStore.Check.Doubts do
  @moduledoc false

  # Whether nothing handles a state, and whether that can be said for sure.

  alias FerricStore.Check.{Finder, Flows, Graph, Names, Syntax}

  @doc "What other code says about Flows of this type."
  # A call with a type and a state that both cannot be read counts only in the same file.
  # Elsewhere it would make every workflow of the project doubtful, and it is nearly always
  # about something else.
  @spec about_type(Graph.t(), [Flows.Mention.t()]) :: [Flows.Mention.t()]
  def about_type(graph, mentions) do
    type = graph.flow.type

    Enum.filter(mentions, fn mention ->
      any? = nil in [mention.type, type]

      if any? and mention.states == nil,
        do: file(mention.node) == file(graph.flow.node),
        else: any? or mention.type == type
    end)
  end

  @doc "Whether nothing in the files handles a state, or moves Flows out of it."
  @spec needs_handler?(Graph.t(), Graph.state()) :: boolean()
  def needs_handler?(graph, state) do
    not (state in graph.handled or state in graph.external or
           Enum.any?(graph.flows.signals, &names?(&1.leaves, state)) or
           Enum.any?(about_type(graph, graph.flows.claimed), &names?(&1.states, state)) or
           Enum.any?(
             graph.flows.workflows,
             &(not &1.made_here? and is_map_key(&1.handlers, state))
           ))
  end

  defp names?(%Names{values: values}, state), do: state in values
  defp names?(nil, _state), do: false

  @doc """
  Whether a handler or a signal that is not found is really not there. `nodes` are the places
  that lead to the state.
  """
  @spec all_read?(Graph.t(), Graph.state(), [Macro.t()]) :: boolean()
  def all_read?(graph, state, nodes \\ []) do
    if Enum.all?([graph.flow | graph.mates], &(&1.unread == [])) do
      doubts = doubts(graph)
      # Code elsewhere that takes any state is about this one only when something names it.
      named? = doubts != [] and named_elsewhere?(graph, state, nodes)

      not Enum.any?(doubts, fn {node, about_this?} ->
        named? or about_this? or file(node) == file(graph.flow.node)
      end)
    else
      false
    end
  end

  # Code that may handle any state: `{place, whether it is surely about this type}`.
  defp doubts(graph) do
    signals = for %{leaves: nil} = signal <- graph.flows.signals, do: {signal.node, false}

    claims =
      for %{states: nil} = mention <- about_type(graph, graph.flows.claimed),
          do: {mention.node, mention.type != nil}

    workers =
      for flow <- graph.flows.workflows,
          not flow.made_here? and flow.handlers == %{},
          do: {flow.node, false}

    signals ++ claims ++ workers
  end

  defp named_elsewhere?(graph, state, nodes) do
    here =
      [graph.flow.node | nodes]
      |> Enum.flat_map(&Syntax.all/1)
      |> Enum.count(&(Syntax.bare(&1) == state))

    Map.get(graph.flows.program.texts, state, 0) > here
  end

  @doc "Whether no Flow uses the first state: each start names one."
  @spec every_start_names_its_state?(Graph.t()) :: boolean()
  def every_start_names_its_state?(graph) do
    starts = starts(graph)
    starts != [] and Enum.all?(starts, & &1.names_a_state?)
  end

  @doc "The calls that start Flows of this workflow."
  @spec starts(Graph.t()) :: [Flows.Start.t()]
  def starts(graph) do
    Enum.filter(graph.flows.starts, fn start ->
      start.by == graph.flow.key or (start.type != nil and start.type == graph.flow.type)
    end)
  end

  @doc """
  The other `FerricStore.Workflow.new/3` of this type that Flows are started with: a program
  makes one wherever it starts a Flow.
  """
  @spec starters(Graph.t()) :: [Flows.Workflow.t()]
  def starters(graph) do
    used = for %{names_a_state?: false} = start <- graph.flows.starts, do: start.by

    for other <- graph.flows.others,
        other.type != nil and other.type == graph.flow.type and other.key in used,
        Finder.new?(other.node),
        do: other
  end

  defp file(node), do: node |> Syntax.at() |> elem(0)
end
