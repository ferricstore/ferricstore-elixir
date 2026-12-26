defmodule FerricStore.Check.Movers do
  @moduledoc false

  # Who moves Flows besides the handlers: signals, starts, children, schedules, retry
  # policies, and loops that claim Flows themselves.

  alias FerricStore.Check.{Children, Finder, Flows, Names, Options, Syntax}
  alias FerricStore.Check.Flows.{Mention, Policy, Signal, Start}

  @flow [FerricStore.Flow, FerricStore.SDK.Flow]
  @queued %Names{values: ["queued"]}

  @doc "Adds what every call of the program says."
  @spec collect(Flows.t()) :: Flows.t()
  def collect(flows) do
    flows = Enum.reduce(flows.program.calls, flows, &call/2)
    Enum.reduce(flows.program.waits, flows, &children(Enum.at(Syntax.arguments(&1), 1), &1, &2))
  end

  defp call(node, flows) do
    case {Syntax.callee(node), Syntax.arguments(node)} do
      {{FerricStore.Workflow, name}, [workflow | rest]} ->
        workflow(name, workflow, rest, node, flows)

      {{module, name}, [_client | rest]} when module in @flow ->
        flow(name, rest, node, flows)

      {{FerricStore.Queue, :new}, [_client, type | rest]} ->
        queue(type, rest, node, flows)

      _other ->
        flows
    end
  end

  # Calls through `FerricStore.Workflow`

  defp workflow(:start, workflow, [_id | rest], node, flows) do
    options = Options.of(flows.program, List.first(rest))
    by = one(Finder.keys(flows.program, workflow))
    start(flows, type(flows, workflow), options, node, by)
  end

  defp workflow(:claim, workflow, [state | _rest], node, flows),
    do: claimed(flows, type(flows, workflow), state, node)

  defp workflow(name, workflow, [_given, state | _rest], node, flows)
       when name in [:complete_and_claim, :open_push_subscription],
       do: claimed(flows, type(flows, workflow), state, node)

  defp workflow(:transition, workflow, [_id, _from, to | _rest], node, flows),
    do: entered(flows, type(flows, workflow), {:ok, to}, node)

  defp workflow(name, workflow, [_job, options], node, flows) when name in [:step, :advance] do
    to = Options.fetch(Options.of(flows.program, options), :to_state)
    entered(flows, type(flows, workflow), to, node)
  end

  defp workflow(:install_policy, workflow, rest, node, flows),
    do: policy(flows, type(flows, workflow), List.first(rest), node)

  defp workflow(:wait_for_children, _workflow, [_job, children, _options], node, flows),
    do: children(children, node, flows)

  defp workflow(_name, _workflow, _rest, _node, flows), do: flows

  # Calls of `FerricStore.Flow`, and of `FerricStore.SDK.Flow`, which take one map

  defp flow(name, [_id_or_items, options], node, flows) when name in [:create, :create_many],
    do: create(flows, options, node)

  defp flow(name, [fields | _rest], node, flows)
       when name in [:create, :create_many, :start_and_claim],
       do: create(flows, fields, node)

  defp flow(:enqueue, [_id, options], node, flows), do: create(flows, options, node)

  defp flow(:signal, rest, node, flows) do
    options = Options.of(flows.program, List.last(Enum.take(rest, 2)))
    enters = Options.fetch(options, :transition_to)

    if enters == :none do
      # It only leaves a note.
      flows
    else
      signal = %Signal{
        node: node,
        leaves: names(flows, Options.fetch(options, :if_state), &Names.list/2),
        enters: names(flows, enters, &Names.of/2)
      }

      %{flows | signals: flows.signals ++ [signal]}
    end
  end

  defp flow(:claim_due, [type, options], node, flows),
    do: claim_due(flows, Finder.text(flows.program, type), options, node)

  defp flow(:claim_due, [fields], node, flows),
    do: claim_due(flows, type_in(flows, fields), fields, node)

  defp flow(:complete_and_claim, [_jobs, type, options], node, flows),
    do: claim_due(flows, Finder.text(flows.program, type), options, node)

  defp flow(:policy_set, [type | rest], node, flows) do
    case Finder.text(flows.program, type) do
      nil -> policy(flows, type_in(flows, type), type, node)
      name -> policy(flows, name, List.first(rest), node)
    end
  end

  defp flow(:wait_for_children, [_job, children, _options], node, flows),
    do: children(children, node, flows)

  defp flow(name, [_id, options], node, flows) when name in [:transition, :step, :advance],
    do: entered(flows, nil, Options.fetch(Options.of(flows.program, options), :to_state), node)

  defp flow(:transition, [fields], node, flows),
    do: entered(flows, nil, Options.fetch(Options.of(flows.program, fields), :to_state), node)

  defp flow(:schedule_create, [fields | _rest], node, flows) do
    fields = Options.of(flows.program, fields)
    create(flows, Options.get(fields, :target), node)
  end

  defp flow(_name, _rest, _node, flows), do: flows

  defp queue(type, rest, node, flows) do
    options = Options.of(flows.program, List.first(rest))
    states = or_queued(flows, Options.fetch(options, :state))
    mention = %Mention{type: Finder.text(flows.program, type), states: states, node: node}
    %{flows | claimed: [mention | flows.claimed]}
  end

  # What they say

  defp create(flows, options, node) do
    options = Options.of(flows.program, options)
    start(flows, one_text(flows, Options.get(options, :type)), options, node, nil)
  end

  defp start(flows, type, options, node, by) do
    state = Options.fetch(options, :state)

    start = %Start{
      type: type,
      node: node,
      by: by,
      # Without a workflow it starts in "queued", whatever a workflow says.
      names_a_state?: state != :none or by == nil,
      partition?: Finder.given?(flows.program, Options.get(options, :partition_key))
    }

    flows = %{flows | starts: [start | flows.starts]}

    if state == :none and by != nil do
      # It starts where its workflow says.
      flows
    else
      states = or_queued(flows, state)
      mention = %Mention{type: type, states: states, node: node, by: :create}
      entered(flows, %{mention | named?: state != :none})
    end
  end

  defp claim_due(flows, type, options, node) do
    options = Options.of(flows.program, options)
    given = for name <- [:state, :states], do: Options.fetch(options, name)

    case Enum.reject(given, &(&1 == :none)) do
      [{:ok, states}] -> claimed(flows, type, states, node)
      # Without a state it takes all of them.
      _any -> %{flows | claimed: [%Mention{type: type, states: nil, node: node} | flows.claimed]}
    end
  end

  defp claimed(flows, type, states, node) do
    states = Names.list(flows.program, states)
    %{flows | claimed: [%Mention{type: type, states: states, node: node} | flows.claimed]}
  end

  defp entered(flows, _type, :none, _node), do: flows

  defp entered(flows, type, state, node),
    do: entered(flows, %Mention{type: type, states: names(flows, state, &Names.of/2), node: node})

  defp entered(flows, mention), do: %{flows | entered: [mention | flows.entered]}

  # A retry policy: one for the type, and others for single states.
  defp policy(flows, type, options, node) do
    of_type = Options.of(flows.program, options)
    of_states = Options.of(flows.program, Options.get(of_type, :states)).entries

    for {state, options} <- [{nil, options} | of_states], reduce: flows do
      flows ->
        retry = Options.get(Options.of(flows.program, options), :retry)
        exhausted(flows, type, state, Options.of(flows.program, retry), node)
    end
  end

  defp exhausted(flows, type, state, retry, node) do
    case Options.get(retry, :exhausted_to) do
      nil ->
        flows

      target ->
        target = Finder.text(flows.program, target)
        policy = %Policy{type: type, state: state, target: target, node: node}
        flows = %{flows | policies: [policy | flows.policies]}
        states = target && %Names{values: [target]}

        # Without a type it may be about any workflow.
        if type == nil or target == nil,
          do: entered(flows, %Mention{type: type, states: states, node: node}),
          else: flows
    end
  end

  # Children

  defp children(children, node, flows),
    do: flows.program |> Children.of(children, node) |> Enum.reduce(flows, &child/2)

  defp child({fields, node}, flows) do
    type = one_text(flows, Options.get(fields, :type))
    state = Options.fetch(fields, :state)
    states = or_queued(flows, state)
    mention = %Mention{type: type, states: states, node: node, by: :child}
    entered(flows, %{mention | named?: state != :none})
  end

  # Names

  defp type(flows, workflow) do
    known = Map.new(flows.workflows ++ flows.others, &{&1.key, &1.type})

    flows.program
    |> Finder.keys(workflow)
    |> Enum.map(&known[&1])
    |> Enum.uniq()
    |> one()
  end

  defp type_in(flows, fields),
    do: one_text(flows, Options.get(Options.of(flows.program, fields), :type))

  defp one([one]), do: one
  defp one(_none_or_more), do: nil

  defp one_text(flows, node), do: Finder.text(flows.program, node)

  defp or_queued(_flows, :none), do: @queued
  defp or_queued(flows, state), do: names(flows, state, &Names.of/2)

  defp names(flows, {:ok, node}, read), do: read.(flows.program, node)
  defp names(_flows, _unknown, _read), do: nil
end
