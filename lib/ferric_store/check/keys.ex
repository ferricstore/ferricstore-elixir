defmodule FerricStore.Check.Keys do
  @moduledoc false

  # Idempotency keys: whether a call gets one, and whether it is the same in the next run.

  alias FerricStore.Check.{Job, Names, Options, Program, Services, Syntax, Values}

  @key ~r/idempoten|paypal-request-id/i
  # Names that one service takes for a key, and that another only writes to its log.
  @perhaps ~r/request.?id|dedup|nonce|client.?token/i
  # Fields of the Flow that are different when the same handler runs again.
  @changing_fields ["attempts", "fencing_token", "lease_token", "version"]
  @clock [:system_time, :os_time, :monotonic_time, :unique_integer, :timestamp, :now, :make_ref]
  # What is another one each time that it is asked for, by module.
  @changes %{
    Ecto.UUID => [:generate, :bingenerate, :autogenerate],
    Ecto.ULID => [:generate, :bingenerate],
    ULID => [:generate],
    Nanoid => [:generate],
    UUIDv7 => [:generate],
    UUID => [:uuid1, :uuid4, :uuid6],
    Uniq.UUID => [:uuid1, :uuid4, :uuid6, :uuid7],
    Enum => [:random, :shuffle, :take_random],
    :crypto => [:strong_rand_bytes],
    System => @clock,
    :os => @clock,
    :erlang => @clock,
    Kernel => [:make_ref],
    DateTime => [:utc_now, :now, :now!],
    NaiveDateTime => [:utc_now, :local_now],
    Date => [:utc_today],
    Time => [:utc_now]
  }

  @spec key?(binary()) :: boolean()
  def key?(name), do: name =~ @key

  @doc "Whether a call of a service gets a key, or something that nobody can look into."
  @spec given?(Program.t(), Services.Service.t()) :: boolean()
  def given?(program, service) do
    service.open? or
      Enum.any?(service.tables, fn table ->
        options = table(program, table)
        not options.whole? or Enum.any?(options.entries, fn {name, _value} -> perhaps?(name) end)
      end)
  end

  defp perhaps?(name), do: key?(name) or name =~ @perhaps

  defp table(program, {name, value}) do
    case Names.of(program, name) do
      nil -> Options.unknown()
      names -> %Options{entries: Enum.map(names.values, &{&1, value})}
    end
  end

  defp table(program, node), do: Options.of(program, node)

  @doc "What makes the key of a call another one in the next run, such as `Ecto.UUID.generate()`."
  @spec what_changes(Program.t(), Macro.t(), Names.given()) :: binary() | nil
  def what_changes(program, node, given) do
    changing(program, keys(program, node), given, MapSet.new())
  end

  # The keys in the arguments of a call.
  defp keys(program, node) do
    arguments = Syntax.arguments(node)
    named = for argument <- arguments, not given_from_outside?(program, argument), do: argument
    entries = Enum.flat_map(named, &entries(program, &1))
    for({name, value} <- entries ++ pairs(program, node, arguments), key?(name), do: value)
  end

  # What a caller made is told at the call that it is made for.
  defp given_from_outside?(program, node),
    do:
      match?(
        {name, _, context} when is_atom(name) and is_atom(context),
        Values.root(program, node)
      )

  defp entries(program, argument) do
    entries = Options.of(program, argument).entries
    headers = for {"headers", value} <- entries, do: Options.of(program, value).entries
    List.flatten([entries | headers])
  end

  # `put_header(request, "idempotency-key", key)`, and a parameter of your own function
  # that is called `idempotency_key`.
  defp pairs(program, node, arguments) do
    case {Syntax.callee(node), Program.function(program, node)} do
      {_callee, %{} = function} ->
        given = Program.given(function, node)
        for {name, place} <- parameters(function), value = given[place], do: {name, value}

      {{_module, name}, nil} when name in [:put_header, :put_new_header] ->
        case arguments do
          [_request, name, value] when is_binary(name) -> [{name, value}]
          _others -> []
        end

      _other ->
        []
    end
  end

  @doc "The names of the parameters of a function, each with its place."
  @spec parameters(Program.function_()) :: [{binary(), non_neg_integer()}]
  def parameters(function) do
    for %{parameters: parameters} <- function.clauses,
        {parameter, place} <- Enum.with_index(parameters),
        {name, _meta, context} <- [without_default(parameter)],
        is_atom(name) and is_atom(context),
        uniq: true,
        do: {Atom.to_string(name), place}
  end

  defp without_default({:\\, _meta, [parameter, _default]}), do: parameter
  defp without_default(parameter), do: parameter

  # The first of these that changes, or that is made of something that does.
  defp changing(_program, [], _given, _seen), do: nil

  defp changing(program, [node | others], given, seen) do
    root = Values.root(program, node)
    part = Job.part(program, node, given)

    cond do
      match?({:field, name} when name in @changing_fields, part) or changes?(root) ->
        Syntax.text(root)

      # The job stays the same, and so does what `step/3` stored.
      part != nil or root in seen ->
        changing(program, others, given, seen)

      true ->
        nodes = parts(root) ++ answers(program, root) ++ others
        changing(program, nodes, given, MapSet.put(seen, root))
    end
  end

  defp changes?(node) do
    case Syntax.callee(node) do
      {:rand, _name} -> true
      {module, name} -> name in Map.get(@changes, module, [])
      nil -> false
    end
  end

  defp answers(program, node) do
    case Program.function(program, node) do
      nil -> []
      function -> Enum.map(function.clauses, & &1.body)
    end
  end

  defp parts({:fn, _meta, _clauses}), do: []
  defp parts({:&, _meta, _name}), do: []
  defp parts({form, _meta, arguments}) when is_list(arguments), do: parts(form) ++ arguments
  defp parts({first, second}), do: [first, second]
  defp parts(list) when is_list(list), do: list
  defp parts(_literal), do: []
end
