defmodule FerricStore.Check.Program do
  @moduledoc false

  # Everything the files define, to look things up in. `FerricStore.Check.Expander` fills it.

  alias FerricStore.Check.{Source, Syntax}

  defstruct sources: [],
            # {module, name, arity} => function
            functions: %{},
            # {module, name} => the values that a module attribute is set to
            attributes: %{},
            # name => what a variable stands for
            bindings: %{},
            # module => what it uses, as in `use Swoosh.Mailer`
            uses: %{},
            # every call, the last one first
            calls: [],
            # tuples such as `{FerricStore.Workflow.Worker, options}`
            specs: [],
            # every `{:wait_for_children, children, options}`
            waits: [],
            # place => a condition that decides whether other code runs
            conditions: %{},
            # text => how often it is in the code
            texts: %{},
            # {module, name, arity} => the calls of a function
            callers: %{},
            # {module, name, arity} => the calls that are in a function, in their order
            inside: %{},
            # {module, name, arity} => the functions of the project that a function calls
            leads: %{},
            # a name with fewer arguments, because of defaults => the function
            shorter: %{},
            # {module, name, arity} => what a function itself does with tables
            changes: %{}

  @type name :: {module() | :fn, term(), arity() | nil}

  @typedoc """
  What a variable stands for: an expression, or a part of one, or what a function is given.
  """
  @type binding ::
          {:expression, Macro.t(), [term()]}
          | {:parameter, name(), non_neg_integer(), [term()]}
          | :unknown

  @type function_ :: %{
          reference: name(),
          clauses: [%{parameters: [Macro.t()], body: Macro.t(), guarded?: boolean()}],
          defaults: %{non_neg_integer() => Macro.t()},
          at: Syntax.at()
        }

  @type t :: %__MODULE__{sources: [Source.t()]}

  @doc "Looks up who calls each function. For after the last file was read."
  @spec finish(t()) :: t()
  def finish(program) do
    program = %{program | calls: Enum.reverse(program.calls), shorter: shorter(program)}

    known =
      for call <- program.calls,
          function = function(program, call),
          do: {function.reference, call}

    %{
      program
      | callers: Enum.group_by(known, &elem(&1, 0), &elem(&1, 1)),
        inside: Enum.group_by(program.calls, &owner/1),
        leads: known |> Enum.uniq_by(&led/1) |> Enum.group_by(&owner(elem(&1, 1)), &elem(&1, 0))
    }
  end

  defp led({reference, call}), do: {owner(call), reference}
  defp owner({_form, meta, _arguments}), do: meta[:owner]

  defp shorter(program) do
    for {{module, name, most}, function} <- program.functions,
        arity <- (most - map_size(function.defaults))..(most - 1)//1,
        into: %{},
        do: {{module, name, arity}, function}
  end

  @doc "A function, and all those of the project that it calls, or that they call."
  @spec reach(t(), name()) :: [name()]
  def reach(program, reference), do: reach(program, [reference], MapSet.new())

  defp reach(_program, [], seen), do: MapSet.to_list(seen)

  defp reach(program, [reference | others], seen) do
    if reference in seen,
      do: reach(program, others, seen),
      else: reach(program, leads(program, reference) ++ others, MapSet.put(seen, reference))
  end

  defp leads(program, reference), do: Map.get(program.leads, reference, [])

  @doc "The function of the project that a call is for."
  @spec function(t(), Macro.t()) :: function_() | nil
  def function(program, call) do
    case Syntax.callee(call) do
      {module, name} when module != nil ->
        find(program, {module, name, length(Syntax.arguments(call))})

      _other ->
        nil
    end
  end

  @doc "A function by its module, name and arity. One with defaults has several arities."
  @spec find(t(), name()) :: function_() | nil
  def find(program, name), do: program.functions[name] || program.shorter[name]

  @doc "What a call gives for each parameter: `%{index => expression}`."
  @spec given(function_(), Macro.t()) :: %{non_neg_integer() => Macro.t()}
  def given(%{reference: {_module, _name, arity}, defaults: defaults}, call) do
    arguments = Syntax.arguments(call)
    left_out = arity - length(arguments)
    dropped = defaults |> Map.keys() |> Enum.sort() |> Enum.take(-left_out)
    dropped = if left_out > 0, do: dropped, else: []
    places = Enum.to_list(0..(arity - 1)//1) -- dropped

    defaults
    |> Map.take(dropped)
    |> Map.merge(places |> Enum.zip(arguments) |> Map.new())
  end

  @spec binding(t(), Macro.t()) :: binding()
  def binding(program, {_name, meta, _context}),
    do: Map.get(program.bindings, meta[:binds], :unknown)

  @doc "Whether a module has `use other`, for one of these others."
  @spec uses?(t(), module() | nil, [module()]) :: boolean()
  def uses?(program, module, others),
    do: Enum.any?(Map.get(program.uses, module, []), &(&1 in others))
end
