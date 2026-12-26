defmodule FerricStore.Check.Overview do
  @moduledoc false

  # Describes a workflow: every state, and what can follow it.

  alias FerricStore.Check.{Graph, Syntax}
  alias FerricStore.Check.Rules.Ways

  defmodule State do
    @moduledoc false
    # `next` are `{state, by}`. `reached?` is `nil` when that cannot be said.
    @enforce_keys [:state, :line, :next, :ends, :reads?, :reached?, :note]
    defstruct [:state, :line, :next, :ends, :reads?, :reached?, :note]
  end

  @enforce_keys [:workflow, :file, :line, :initial_state, :complete?, :states]
  defstruct [:workflow, :file, :line, :initial_state, :complete?, :states]

  @type t :: %__MODULE__{}

  @ends %{complete: "completed", fail: "failed", retry: "retry", release: "release"}

  @spec of(Graph.t()) :: t()
  def of(graph) do
    flow = graph.flow
    first = if flow.first, do: hd(flow.first.values)
    unreached = Ways.unreached(graph)
    {file, line, _column} = Syntax.at(flow.node)
    start = for state <- [first], is_map_key(flow.handlers, state), do: state

    %__MODULE__{
      workflow: flow.name,
      file: file,
      line: line,
      initial_state: first,
      complete?: flow.unread == [],
      states:
        (start ++ Graph.by_line(graph, Map.keys(flow.handlers)))
        |> in_order(graph, [])
        |> Enum.map(&state(&1, graph, unreached))
    }
  end

  # A state is followed by those that it leads to.
  defp in_order([], _graph, order), do: Enum.reverse(order)

  defp in_order([state | waiting], graph, order) do
    if state in order or is_map_key(Graph.reserved(), state) do
      in_order(waiting, graph, order)
    else
      next = for edge <- Graph.known(graph, state).next, do: edge.target
      in_order(next ++ waiting, graph, [state | order])
    end
  end

  defp state(state, graph, unreached) do
    known = Graph.known(graph, state)
    handler = graph.flow.handlers[state]
    own = graph.own.computed ++ graph.own.unread
    atoms = for {^state, _node, atom} <- graph.own.atoms, do: {inspect(atom), :transition}

    %State{
      state: state,
      line: if(handler, do: handler.function |> Syntax.at() |> elem(1)),
      next: Enum.uniq(Enum.map(known.next, &{&1.target, &1.by}) ++ atoms),
      ends: Enum.map(known.ends, &@ends[&1]),
      reads?: not Enum.any?(own, &(elem(&1, 0) == state)),
      reached?: if(unreached, do: state not in unreached),
      note: if(state in graph.handled, do: "", else: why_no_handler(state, graph, known))
    }
  end

  defp why_no_handler(state, graph, known) do
    by = Enum.map(known.next, & &1.by)

    cond do
      :children in by -> "waits for its children"
      :signal in by -> "a signal moves it on"
      state in graph.external -> "external"
      true -> "nothing here moves it on"
    end
  end
end
