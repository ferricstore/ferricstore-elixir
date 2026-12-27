defmodule FerricStore.Check.Rules.Answers do
  @moduledoc false

  # FLOW005, FLOW006 and FLOW007: what a handler returns can be read, is an outcome, and counts.

  alias FerricStore.Check.{Graph, Results, Rules, Syntax, Values}

  @spec apply(Results.t(), Graph.t()) :: Results.t()
  def apply(results, graph) do
    results = Enum.reduce(graph.own.computed, results, &computed(&1, graph, &2))
    results = Enum.reduce(graph.own.dropped, results, &dropped(&1, graph, &2))
    results = Enum.reduce(graph.own.refused, results, &refused(&1, graph, &2))
    wrong = graph.own.wrong |> Enum.sort_by(&line/1) |> Enum.uniq_by(&fixed_by/1)
    Enum.reduce(wrong, results, &wrong(&1, graph, &2))
  end

  defp line({_state, outcome, _kind}), do: Syntax.at(outcome.node)

  # One else is what all the steps of a `with` need.
  defp fixed_by({state, %{to: {:unmatched, _pattern, at}}, :unmatched}), do: {state, at}
  defp fixed_by(wrong), do: wrong

  defp computed({state, node}, graph, results) do
    Rules.add(results, graph, "FLOW005", :warning, node, state, {
      ~s(where "#{state}" goes cannot be read here),
      "the name of the next state is computed, so nothing checks that it has a handler",
      "write the names out, for example with a case that has one line for each state"
    })
  end

  # It is made in the handler itself, or by a function that a line calls.
  defp dropped({state, outcome, line, sure?}, graph, results) do
    {node, does} = if sure?, do: {outcome.node, "builds"}, else: {line, "runs"}
    doubt = if sure?, do: "", else: "; it returns something else later, so this may be right"

    Rules.add(results, graph, "FLOW006", Rules.severity(sure?), node, state, {
      ~s("#{state}" #{does} #{Syntax.text(node)} but does not return it),
      "only the last value of a handler counts, and the lines after this one run as well" <> doubt,
      "make it the last value: put what comes after it into an else, or into a case"
    })
  end

  defp refused({state, outcome, name}, graph, results) do
    call = "FerricStore.Workflow.#{name}/3"

    Rules.add(results, graph, "FLOW006", :error, outcome.node, state, {
      ~s("#{state}" returns #{Syntax.text(outcome.node)} after #{call}, which does not count),
      "#{call} gave the Flow new tokens that the worker does not know, so what it sends is " <>
        "refused, and the Flow waits for its lease to end",
      "finish the Flow in the handler, with the job that #{call} gave back: " <> finish(outcome)
    })
  end

  defp finish(%{kind: kind}) when kind in [:complete, :fail, :retry, :release],
    do: "FerricStore.Workflow.#{kind}/3"

  defp finish(%{kind: :children}), do: "FerricStore.Workflow.wait_for_children/4"
  defp finish(_transition), do: "FerricStore.Workflow.transition/5"

  # FLOW007

  defp wrong({state, outcome, kind}, graph, results) do
    {message, why, fix} = said(kind, outcome, Values.root(graph.flows.program, outcome.node))
    severity = Rules.severity(kind != :unmatched)

    Rules.add(
      results,
      graph,
      "FLOW007",
      severity,
      outcome.node,
      state,
      {~s("#{state}" #{message}), why, fix}
    )
  end

  @no_outcome "that says nothing about what comes next, so the worker fails the Flow for good"
  @done "return :complete when the work is done, or {:retry, error: reason} to try again"

  defp said(:missing, %{node: {_form, meta, _nil}}, _value) do
    name = meta[:missing]
    when_it = if name == :if, do: "false", else: "true"

    {"returns nil when the condition of this #{name} is #{when_it}", @no_outcome,
     "add an else that returns an outcome"}
  end

  defp said(:unmatched, %{node: node, to: {:unmatched, pattern, _at}}, _value) do
    {"returns what #{Syntax.text(node)} gives when that is not #{Syntax.text(pattern)}",
     "without an else, with gives it back as it is, such as {:error, reason}. That is no " <>
       "outcome, so the worker fails the Flow for good",
     "add an else that returns an outcome, such as {:retry, error: reason}"}
  end

  defp said(:ok, _outcome, {:{}, _meta, [_ok, value]} = node) do
    {"returns #{Syntax.text(node)}", @no_outcome,
     "return {:complete, #{Syntax.text(value)}} when the work is done"}
  end

  defp said(:error, _outcome, {:{}, _meta, [_error, reason]} = node) do
    {"returns #{Syntax.text(node)}", @no_outcome,
     "return {:retry, error: reason} to try again, or {:fail, #{Syntax.text(reason)}} to give up"}
  end

  defp said(:options, _outcome, node) do
    {"returns #{Syntax.text(node)}, which is no outcome",
     "the last part has to be a list of options, so the worker fails the Flow for good",
     "write the options with their names, as in {:retry, error: reason}"}
  end

  defp said(:transaction, _outcome, node) do
    {"returns what #{Syntax.text(node)} gives",
     "that is {:ok, value} or {:error, reason}, also when the value is an outcome, so the " <>
       "worker fails the Flow for good", "match on it, and return the outcome after it"}
  end

  defp said(:codec, _outcome, {:{}, _meta, [_complete, result | _options]}) do
    {"completes with #{Syntax.text(result)}, which its codec cannot store",
     "the work is done, but the Flow fails: FerricStore.Codec.Raw, which a workflow has " <>
       "unless it names another, takes text, numbers and atoms",
     "give FerricStore.Workflow.new/3 codec: FerricStore.Codec.JSON, wherever this workflow is made"}
  end

  defp said(:call, _outcome, node),
    do: {"returns what #{Syntax.text(node)} gives, which is no outcome", @no_outcome, @done}

  defp said(_value, outcome, _root),
    do: {"returns #{Syntax.text(outcome.node)}", @no_outcome, @done}
end
