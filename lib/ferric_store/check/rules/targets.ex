defmodule FerricStore.Check.Rules.Targets do
  @moduledoc false

  # FLOW001: a Flow goes to a state that nothing handles.

  alias FerricStore.Check.{Doubts, Graph, Results, Rules, Syntax}

  @spec apply(Results.t(), Graph.t()) :: Results.t()
  def apply(results, graph) do
    results = Enum.reduce(graph.own.atoms, results, &atom(&1, graph, &2))

    graph
    |> own_edges()
    |> Enum.reject(&expected?/1)
    |> Enum.group_by(& &1.target)
    |> Enum.sort()
    |> Enum.reduce(results, fn {target, edges}, results ->
      edges = Enum.sort_by(edges, &Syntax.at(&1.node))

      cond do
        is_map_key(Graph.reserved(), target) -> refused(results, graph, target, edges)
        Doubts.needs_handler?(graph, target) -> missing(results, graph, target, edges)
        true -> results
      end
    end)
  end

  # A parent waits in a state without a handler. It may end in one of the server's.
  defp expected?(edge) do
    edge.by in [:wait, :retries] or
      (edge.by == :children and is_map_key(Graph.ends(), edge.target))
  end

  # The ways that this workflow opens itself, and those of signals that may be for it: a
  # signal can be for another workflow with a state of the same name.
  defp own_edges(graph) do
    left = Map.keys(graph.flow.handlers) ++ Enum.map(graph.own.edges, & &1.target)

    signals =
      for %{by: :signal} = edge <- graph.edges,
          edge.source in left,
          reserved?(edge) or not handled_somewhere?(graph, edge.target),
          do: %{edge | sure?: edge.sure? and reserved?(edge)}

    graph.own.edges ++ signals
  end

  defp reserved?(edge), do: is_map_key(Graph.reserved(), edge.target)

  defp handled_somewhere?(graph, state),
    do: Enum.any?(graph.flows.workflows, &is_map_key(&1.handlers, state))

  defp atom({state, node, atom}, graph, results) do
    Rules.add(results, graph, "FLOW001", :error, node, state, {
      ~s("#{state}" goes to #{inspect(atom)}, which is an atom),
      "the name of a state is text, so the Flow is not moved: it waits for its lease to end, " <>
        "and then the handler runs again",
      ~s(write "#{atom}")
    })
  end

  defp refused(results, graph, target, edges) do
    edge = Enum.find(edges, & &1.sure?) || hd(edges)
    goes = if edge.sure?, do: "goes", else: "may go"

    Rules.add(results, graph, "FLOW001", Rules.severity(edge.sure?), edge.node, edge.source, {
      ~s("#{edge.source}" #{goes} to "#{target}", which the server refuses),
      "only the server puts a Flow in this state, so the Flow is not moved",
      Graph.reserved()[target]
    })
  end

  defp missing(results, graph, target, [edge | _more] = edges) do
    sure? =
      Doubts.all_read?(graph, target, Enum.map(edges, & &1.node)) and Enum.any?(edges, & &1.sure?)

    {why, fix} = reason(graph, target, edge, edges)
    doubt = if sure?, do: "", else: "; not all of the code can be read, so this may be right"

    Rules.add(results, graph, "FLOW001", Rules.severity(sure?), edge.node, edge.source, {
      ~s("#{edge.source}" goes to "#{target}", which has no handler#{also(edge, edges)}),
      why <> doubt,
      fix
    })
  end

  defp reason(graph, target, edge, edges) do
    cond do
      edge.by in [:step, :advance] ->
        {"if the worker dies after this line, no other worker goes on with the Flow",
         "add a handler for it that does what comes after this line"}

      Enum.all?(edges, & &1.waits?) ->
        {"no worker takes a Flow in this state, also not when the time has come",
         "#{Rules.meant(graph, target)}add a handler for it. It runs when the time has come, " <>
           "unless a signal moves the Flow before"}

      true ->
        {"no worker takes a Flow in this state, so it stays there", Rules.advice(graph, target)}
    end
  end

  # The other lines of the same file that go there.
  defp also(edge, edges) do
    {file, line, _column} = Syntax.at(edge.node)

    lines =
      for other <- edges,
          {^file, other_line, _place} <- [Syntax.at(other.node)],
          other_line != line,
          uniq: true,
          do: other_line

    if lines == [], do: "", else: " (also on line #{Enum.join(lines, ", ")})"
  end
end
