defmodule FerricStore.Check.Rules.Starts do
  @moduledoc false

  # FLOW002: new Flows start in a state that nothing handles.

  alias FerricStore.Check.{Doubts, Graph, Results, Rules, Syntax}

  @spec apply(Results.t(), Graph.t()) :: Results.t()
  def apply(results, graph) do
    if graph.flow.handlers == %{} or not graph.flow.made_here? do
      results
    else
      results = Enum.reduce(without_handler(graph), results, &first(&1, graph, &2))

      graph
      |> Doubts.about_type(graph.flows.entered)
      |> Enum.filter(&(&1.by != nil and &1.type != nil and &1.states != nil))
      |> Enum.reduce(results, &made(&1, graph, &2))
    end
  end

  @doc "The places that say where Flows start, when no worker takes them there."
  @spec without_handler(Graph.t()) :: [{struct(), Graph.state()}]
  def without_handler(graph) do
    own = if Doubts.every_start_names_its_state?(graph), do: [], else: [graph.flow]

    for flow <- own ++ Doubts.starters(graph),
        flow.first != nil,
        state = Enum.find(flow.first.values, &Doubts.needs_handler?(graph, &1)),
        do: {flow, state}
  end

  defp first({flow, state}, graph, results) do
    sure? = flow.first.sure? and Doubts.all_read?(graph, state, [flow.node])

    {message, fix} =
      if flow.first_given? do
        {~s(Flows start in "#{state}", which has no handler), Rules.advice(graph, state)}
      else
        {~s(no initial_state: is given, so Flows start in "#{state}", with no handler),
         ~s(give the first state, such as initial_state: "#{first_handler(graph)}")}
      end

    Rules.add(results, graph, "FLOW002", Rules.severity(sure?), flow.node, state, {
      message,
      "no worker takes a new Flow, so nothing happens",
      fix
    })
  end

  # Calls that make Flows of this type by themselves, and children.
  defp made(mention, graph, results) do
    case Enum.find(mention.states.values, &Doubts.needs_handler?(graph, &1)) do
      nil ->
        results

      state ->
        sure? = mention.states.sure? and Doubts.all_read?(graph, state, [mention.node])

        said =
          if mention.by == :child,
            do: child(mention, state, graph),
            else: new(mention, state, graph)

        Rules.add(results, graph, "FLOW002", Rules.severity(sure?), mention.node, state, said)
    end
  end

  defp child(mention, state, graph) do
    {~s(this child of type "#{mention.type}" starts in "#{state}", which has no handler),
     "no worker takes the child, and its parent waits for ever",
     if(mention.named?,
       do: Rules.advice(graph, state),
       else:
         "a child does not know the initial_state: of its workflow, so name the state: " <>
           ~s(state: "#{first_state(graph)}")
     )}
  end

  defp new(mention, state, graph) do
    {~s(this starts a Flow of type "#{mention.type}" in "#{state}", which has no handler),
     "no worker takes it, so nothing happens",
     if(mention.named?,
       do: Rules.advice(graph, state),
       else:
         ~s(name the state, state: "#{first_state(graph)}", or use ) <>
           "FerricStore.Workflow.start/3, which knows the first one"
     )}
  end

  defp first_state(graph) do
    first = if graph.flow.first, do: graph.flow.first.values, else: []
    Enum.find(first, &(&1 in graph.handled)) || first_handler(graph)
  end

  defp first_handler(graph), do: graph |> Graph.by_line(Map.keys(graph.flow.handlers)) |> hd()

  @doc "Whether a start was told, so that nobody has to hear what follows from it."
  @spec told?(Graph.t()) :: boolean()
  def told?(graph),
    do: Enum.any?(without_handler(graph), fn {flow, _state} -> Syntax.at(flow.node) != nil end)
end
