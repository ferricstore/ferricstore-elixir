defmodule FerricStore.Check.Advice do
  @moduledoc false

  # Writes the advice about what may happen twice. A key that does not fit the place would do
  # harm of its own.

  alias FerricStore.Check.{Databases, Doubts, Graph, Repeats, Results, Rules, Syntax}
  alias FerricStore.Check.Services.Service

  @dies "if the worker dies after this and before the Flow moves on, the handler runs again"

  @spec apply(Results.t(), Graph.t()) :: Results.t()
  def apply(results, graph) do
    found = Repeats.find(graph.flows.program, Map.values(graph.own.calls))
    partitions? = graph.flow.partitions? or Enum.any?(Doubts.starts(graph), & &1.partition?)

    Enum.reduce(found, results, fn each, results ->
      [state | others] = Graph.by_line(graph, each.states)
      {message, why, fix} = about(each.about, each, state, key(each.job, state, partitions?))

      also =
        if others == [], do: "", else: " (also in #{Enum.map_join(others, ", ", &~s("#{&1}"))})"

      fix = Enum.join([fix | notes(graph, found, each, state)], ". ")
      said = {message <> also, why, fix}
      Rules.add(results, graph, each.code, :recommendation, each.node, state, said)
    end)
  end

  defp key({:id, name}, state, false), do: ~s(#{name} <> ":#{state}")
  defp key({:id, name}, state, true), do: ~s(partition_key <> ":" <> #{name} <> ":#{state}")
  defp key(nil, state, partitions?), do: key({:job, "job"}, state, partitions?)
  defp key({:job, name}, state, false), do: ~s(#{name}["id"] <> ":#{state}")

  defp key({:job, name}, state, true),
    do: ~s(#{name}["partition_key"] <> ":" <> #{name}["id"] <> ":#{state}")

  # A call of a service

  defp about(%Service{takes: nil} = service, each, state, key) do
    {~s("#{state}" calls #{name(each.node)}, which takes no idempotency key),
     "#{@dies} and #{service.again}",
     reserve(key) <>
       ". When nobody knows whether the first one went out, you decide what is worse: " <>
       "twice or not at all"}
  end

  defp about(%Service{} = service, each, state, key) do
    send = "send it: " <> String.replace(service.takes, "KEY", key)

    {~s("#{state}" calls #{name(each.node)} without an idempotency key),
     "#{@dies} and #{service.again}",
     if(service.perhaps?,
       do: "when the service knows such a key, #{send}. When it does not, #{reserve(key)}",
       else: "a key makes the second call harmless, so #{send}"
     )}
  end

  # A change of a database

  defp about(%Databases.Change{does: :changes} = change, _each, state, key) do
    {~s("#{state}" changes #{change.table || "a row"} by an amount: #{change.what}),
     "#{@dies} and changes it once more",
     "in the same transaction, first #{insert(change)} the key #{key} into a table where it " <>
       "is unique, with #{conflict(change)}, and make the change only when that added a row"}
  end

  defp about(%Databases.Change{} = change, _each, state, key) do
    {~s(can "#{state}" add a second row to #{change.table}? This INSERT has no conflict clause),
     "#{@dies}: it adds the row again, or fails on every run when a unique constraint forbids that",
     "save the key #{key} with the row, in a column with a unique constraint, and add " <>
       "ON CONFLICT DO NOTHING"}
  end

  # What makes a key another one each time

  defp about(changes, _each, state, key) do
    {~s("#{state}" makes an idempotency key with #{changes}, which is another one on each run),
     "#{@dies} and sends another key, so the call counts as a new one",
     "make the key of what stays the same: #{key}"}
  end

  defp insert(change), do: if(change.sql?, do: "INSERT", else: "insert")
  defp conflict(%{sql?: true}), do: "ON CONFLICT DO NOTHING"
  defp conflict(_ecto), do: "Repo.insert_all(..., on_conflict: :nothing)"

  defp reserve(key) do
    "reserve it first with FerricStore.SDK.Flow.effect_reserve/3 and the idempotency_key: " <>
      ~s(#{key}, call only when its "decision" is "reserved", and confirm it with effect_confirm/3)
  end

  # `Req.post!(...)`
  defp name({form, _meta, _arguments}) do
    case form do
      {:., _dot, [owner, name]} -> "#{Syntax.text(owner)}.#{name}(...)"
      name -> "#{name}(...)"
    end
  end

  # What else the key has to say at this place.
  defp notes(graph, found, each, state) do
    same = Enum.count(found, &(&1.code == "FLOW101" and state in &1.states))

    for {true, note} <- [
          {Graph.comes_again?(graph, state),
           ~s(A Flow can come to "#{state}" again: add the number of the round to the key, ) <>
             "counted in a value of the Flow, or the next round is taken for a repeat"},
          {each.in_loop?,
           "This runs in a loop: add what differs in each turn to the key, such as the id of " <>
             "the item, unless the loop only tries again"},
          {each.code == "FLOW101" and same > 1,
           "This state makes more than one such call: give each a key of its own"},
          {length(each.states) > 1,
           "More than one state comes here, and each state needs a key of its own"},
          {each.job == nil, "Make the key in the handler and hand it to this function"}
        ],
        do: note
  end
end
