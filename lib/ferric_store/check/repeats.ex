defmodule FerricStore.Check.Repeats do
  @moduledoc false

  # What a second run of a handler would do twice: FLOW101, FLOW102 and FLOW103.
  #
  # A worker can die after it charged a card and before the Flow moved on, and the handler
  # then runs again. All of this is advice, because the code does not show what the other
  # system does with a second call.

  alias FerricStore.Check.{Databases, Guards, Keys, Options, Program, Services, Syntax}
  alias FerricStore.Check.Services.Service

  defmodule Found do
    @moduledoc false
    # A call that is not safe to repeat, with every state in which the handlers make it.
    # `about` is the service, the change of the database, or what makes the key.
    @type t :: %__MODULE__{}
    @enforce_keys [:code, :node, :job, :about]
    defstruct [:code, :node, :job, :about, in_loop?: false, states: []]
  end

  @doc "One entry for each such call, however many states come there."
  @spec find(Program.t(), [struct()]) :: [Found.t()]
  def find(program, calls) do
    calls
    |> Enum.sort_by(&Syntax.at(&1.node))
    |> Enum.flat_map(&problems(program, &1))
    |> Enum.group_by(&{Syntax.at(&1.node), &1.code})
    |> Enum.sort()
    |> Enum.map(fn {_place, same} -> Enum.reduce(same, &together/2) end)
    |> Enum.reject(&(&1.states == []))
  end

  defp together(found, all) do
    %{
      all
      | states: Enum.uniq(all.states ++ found.states),
        in_loop?: all.in_loop? or found.in_loop?,
        job: all.job || found.job
    }
  end

  defp problems(_program, %{way: %{once?: true}}), do: []

  defp problems(program, call) do
    changes = Keys.what_changes(program, call.node, call.given)
    changing = if changes, do: [found(call, "FLOW102", changes)], else: []

    if call.way.by_effect?,
      do: changing,
      else: changing ++ service(program, call) ++ database(program, call)
  end

  defp found(call, code, about) do
    %Found{
      code: code,
      node: call.node,
      job: call.job,
      about: about,
      states: call.states,
      in_loop?: call.way.in_loop?
    }
  end

  defp service(program, call) do
    service = Services.find(program, call.node) || own(program, call.node)

    if service != nil and not Keys.given?(program, service),
      do: [found(call, "FLOW101", service)],
      else: []
  end

  defp database(program, call) do
    program
    |> Databases.changes(call.node)
    |> Enum.filter(&(&1.does in [:changes, :adds]))
    |> Enum.reject(&guarded?(program, call.node, &1))
    |> Enum.take(1)
    |> Enum.map(&found(call, "FLOW103", &1))
  end

  defp guarded?(program, node, change) do
    inserts = if change.does == :adds, do: [change.table], else: []

    Guards.once?(program, node, inserts) or
      (change.does == :changes and
         (Guards.after_an_insert?(program, node) or
            (change.fixed != [] and Guards.decided_by?(program, node, change.fixed))))
  end

  # Functions of your own

  # One that could be given a key for the call that it makes, and is not.
  defp own(program, node) do
    with %{} = function <- Program.function(program, node),
         false <- asks_to_read?(node),
         {takes, table} <- without_key(program, function, node),
         true <- makes_a_known_call?(program, function.reference) do
      %Service{again: "does the work a second time", takes: takes, tables: [table]}
    else
      _other -> nil
    end
  end

  # `ask(:get, ...)`, for a function that also makes other requests.
  defp asks_to_read?(node) do
    node
    |> Syntax.arguments()
    |> Enum.any?(
      &(Syntax.bare(&1) in [:get, :head, :put, :delete, "GET", "HEAD", "PUT", "DELETE"])
    )
  end

  # A parameter such as `key \\\\ nil` that is left out, or options without it.
  defp without_key(program, function, node) do
    given = Program.given(function, node)

    by_name =
      for {name, place} <- Keys.parameters(function),
          Keys.key?(name),
          Map.has_key?(function.defaults, place),
          given[place] == function.defaults[place],
          Syntax.bare(given[place]) == nil,
          do: {name, []}

    List.first(by_name) || in_options(program, function, given)
  end

  defp in_options(program, function, given) do
    Enum.find_value(given, fn {place, value} ->
      name = Enum.find_value(function.clauses, &asked_for(program, &1.body, function, place))
      options = if name, do: Options.of(program, value)
      if options != nil and options.whole?, do: {"#{name}: KEY", value}
    end)
  end

  # The name in `opts[:idempotency_key]` or `Keyword.get(opts, :idempotency_key)`.
  defp asked_for(program, body, function, place) do
    Enum.find_value(Syntax.all(body), fn part ->
      with {module, name} when module in [Access, Keyword, Map] <- Syntax.callee(part),
           true <- name in [:get, :fetch, :fetch!],
           [options, key | _default] <- Syntax.arguments(part),
           {:parameter, reference, ^place, []} <- binding(program, options),
           true <- reference == function.reference,
           key when is_atom(key) and key != nil <- Syntax.bare(key),
           true <- Keys.key?(Atom.to_string(key)),
           do: Atom.to_string(key),
           else: (_other -> nil)
    end)
  end

  defp binding(program, {name, _meta, context} = variable)
       when is_atom(name) and is_atom(context),
       do: Program.binding(program, variable)

  defp binding(_program, _node), do: :unknown

  defp makes_a_known_call?(program, reference) do
    program
    |> Program.reach(reference)
    |> Enum.flat_map(&Map.get(program.inside, &1, []))
    |> Enum.any?(&(Services.find(program, &1) != nil))
  end
end
