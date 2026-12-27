defmodule FerricStore.Check.Finder do
  @moduledoc false

  # Finds the workflows, and the workers that give them their handlers.

  alias FerricStore.Check.Flows.{Handler, Workflow}
  alias FerricStore.Check.{Names, Options, Program, Syntax, Values}

  @worker FerricStore.Workflow.Worker

  @doc "Every workflow by its place, in the order of the code."
  @spec workflows(Program.t()) :: [{Syntax.at(), Workflow.t()}]
  def workflows(program) do
    made =
      for call <- program.calls, new?(call), do: {Syntax.at(call), workflow(program, call)}

    program |> workers() |> Enum.reduce(made, &worker(program, &1, &2))
  end

  @doc "Whether this is `FerricStore.Workflow.new(...)`."
  @spec new?(Macro.t()) :: boolean()
  def new?(node), do: Syntax.callee(node) == {FerricStore.Workflow, :new}

  defp workflow(program, call) do
    {type, options} = made_of(call)
    options = Options.of(program, options)
    name = text(program, type)
    {first, given?} = first(program, options)

    %Workflow{
      key: Syntax.at(call),
      name: name || variable(program, call) || "workflow",
      node: call,
      type: name,
      first: first,
      first_given?: given?,
      raw?: raw?(program, options)
    }
  end

  defp made_of(call) do
    case Syntax.arguments(call) do
      [_client, type | options] -> {type, List.first(options)}
      _too_few -> {nil, nil}
    end
  end

  defp first(program, options) do
    case Options.fetch(options, :initial_state) do
      {:ok, state} -> {Names.of(program, state), true}
      :none -> {%Names{values: ["queued"]}, false}
      :unknown -> {nil, false}
    end
  end

  defp raw?(program, options) do
    case Options.fetch(options, :codec) do
      {:ok, codec} -> Syntax.module(Values.root(program, codec)) == FerricStore.Codec.Raw
      :none -> true
      :unknown -> false
    end
  end

  @doc "The one text that a node stands for."
  @spec text(Program.t(), Macro.t()) :: binary() | nil
  def text(program, node) do
    case node && Names.of(program, node) do
      %Names{values: [text]} -> text
      _none_or_more -> nil
    end
  end

  # The name that the code gives to what a call returns.
  defp variable(program, call) do
    at = Syntax.at(call)

    Enum.find_value(program.bindings, fn
      {{name, _at}, {:expression, node, []}} -> if Syntax.at(node) == at, do: "#{name}"
      _other -> nil
    end)
  end

  @doc "The places of the workflows that an expression may be, through parameters too."
  @spec keys(Program.t(), Macro.t()) :: [Syntax.at()]
  def keys(program, node), do: program |> keys(Values.all(program, node), []) |> Enum.uniq()

  defp keys(_program, [], _seen), do: []

  defp keys(program, [root | others], seen) do
    cond do
      new?(root) ->
        [Syntax.at(root) | keys(program, others, seen)]

      root in seen ->
        keys(program, others, seen)

      true ->
        given = program |> Values.given(root) |> Enum.flat_map(&Values.all(program, &1))
        keys(program, given ++ others, [root | seen])
    end
  end

  # Workers

  # `{FerricStore.Workflow.Worker, options}` in a supervisor, or a call that starts one.
  defp workers(program) do
    specs =
      for {:{}, _meta, [module, options]} = node <- Enum.reverse(program.specs),
          Syntax.module(module) == @worker,
          do: {node, options}

    calls =
      for call <- program.calls,
          Syntax.callee(call) in [{@worker, :start_link}, {@worker, :child_spec}],
          [options | _more] <- [Syntax.arguments(call)],
          do: {call, options}

    specs ++ calls
  end

  defp worker(program, {node, options}, found) do
    options = Options.of(program, options)
    workflow = Options.get(options, :workflow)
    keys = if workflow, do: keys(program, workflow), else: []
    {keys, found} = if keys == [], do: elsewhere(node, workflow, found), else: {keys, found}
    {handlers, unread} = handlers(program, node, options)

    for {key, flow} <- found do
      if key in keys,
        do: {key, with_handlers(flow, handlers, unread, partition?(program, options))},
        else: {key, flow}
    end
  end

  # The workflow comes from code that is not in these files.
  defp elsewhere(node, workflow, found) do
    key = Syntax.at(node)

    flow = %Workflow{
      key: key,
      name: if(workflow, do: Syntax.text(workflow), else: "workflow"),
      node: node,
      made_here?: false,
      unread: [{workflow || node, "which workflow this is"}]
    }

    {[key], found ++ [{key, flow}]}
  end

  defp handlers(program, node, options) do
    case Options.fetch(options, :handlers) do
      {:ok, map} ->
        handlers = Options.of(program, map)

        {Map.new(handlers.entries, fn {state, function} ->
           {state, %Handler{state: state, function: function}}
         end), if(handlers.whole?, do: [], else: [{map, "the names of the states"}])}

      :unknown ->
        {%{}, [{node, "the handlers"}]}

      :none ->
        {%{}, []}
    end
  end

  defp with_handlers(flow, handlers, unread, partitions?) do
    %{
      flow
      | handlers: Map.merge(handlers, flow.handlers),
        unread: Enum.uniq(flow.unread ++ unread),
        partitions?: flow.partitions? or partitions?
    }
  end

  # `claim_opts: [partition_key: ...]`
  defp partition?(program, options) do
    claims = Options.of(program, Options.get(options, :claim_opts))
    given?(program, Options.get(claims, :partition_key))
  end

  @doc "Whether an option is there, and is not `nil`."
  @spec given?(Program.t(), Macro.t() | nil) :: boolean()
  def given?(program, node), do: node != nil and Values.atom(program, node) != {:ok, nil}
end
