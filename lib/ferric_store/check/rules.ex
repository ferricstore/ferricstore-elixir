defmodule FerricStore.Check.Rules do
  @moduledoc false

  # The rules: what in a workflow does not fit together, and how to correct it.

  alias FerricStore.Check.{Advice, Graph, Results}
  alias FerricStore.Check.Rules.{Answers, Starts, Targets, Ways}

  @doc "Applies every rule to a workflow."
  @spec apply(Results.t(), Graph.t()) :: Results.t()
  def apply(results, graph) do
    results
    |> Targets.apply(graph)
    |> Starts.apply(graph)
    |> Ways.apply(graph)
    |> Answers.apply(graph)
    |> Advice.apply(graph)
  end

  @spec add(
          Results.t(),
          Graph.t(),
          binary(),
          Results.severity(),
          Macro.t(),
          binary(),
          Results.said()
        ) :: Results.t()
  def add(results, graph, code, severity, node, state, said),
    do: Results.add(results, code, severity, node, {graph.flow.name, state}, said)

  @doc "An error can be shown from the code. A warning may be right."
  @spec severity(boolean()) :: :error | :warning
  def severity(true), do: :error
  def severity(false), do: :warning

  @doc "A guess at the state that was meant, for a name that is nearly the same."
  @spec meant(Graph.t(), Graph.state()) :: binary()
  def meant(graph, state) do
    close =
      graph.handled
      |> Enum.map(&{String.jaro_distance(&1, state), &1})
      |> Enum.max(fn -> {0.0, nil} end)

    case close do
      {likeness, name} when likeness >= 0.88 -> ~s(write "#{name}" if that is what you mean, or )
      _other -> ""
    end
  end

  @doc "What to do about a state without a handler."
  @spec advice(Graph.t(), Graph.state()) :: binary()
  def advice(graph, state) do
    meant(graph, state) <>
      "add a handler for it. If the Flow waits there on purpose, for a signal or another " <>
      "program, add no handler, which would end the wait: write # flow: external above the line"
  end
end
