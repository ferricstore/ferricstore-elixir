defmodule FerricStore.Check.Definitions do
  @moduledoc false

  # Reads modules, their functions, attributes, aliases and imports.

  alias FerricStore.Check.{Expander, Patterns, Scope, Syntax}

  @spec expand(Macro.t(), Expander.state()) :: {Macro.t() | nil, Expander.state()}
  def expand({:defmodule, _meta, [name, sections]}, {scope, _program} = state) do
    module = Scope.inner_module(scope.module, name)
    inner = %{scope | module: module, imports: scope.imports, variables: %{}, inside: []}
    {_body, inner} = Expander.body(Scope.section(sections), put_scope(state, inner))
    {nil, {named_inside(scope, module), program(inner)}}
  end

  # `defmacro` and the like never get here. A function that a macro writes has no name to read.
  def expand({form, meta, [head | body]}, state) when form in [:def, :defp] do
    {name, parameters} = Scope.head(head)
    {scope, _program} = state
    reference = {scope.module, name, length(parameters)}
    inner = put_scope(state, %{scope | variables: %{}, owner: reference, inside: []})
    {parameters, inner} = Patterns.bind_parameters(guarded(head, parameters), reference, inner)
    {body, inner} = function_body(body, inner)
    guarded = match?([{:when, _when, _parts}], parameters)
    clause = %{parameters: unguarded(parameters), body: body, guarded?: guarded}
    at = Expander.placed(meta, state)[:at]
    {nil, put_function(Expander.outside(inner, state), reference, clause, at)}
  end

  def expand({:@, meta, [{name, _named, context}]}, {scope, _program} = state)
      when is_atom(context) or context == [] do
    meta = [{:attribute, {scope.module, name}} | Expander.placed(meta, state)]
    {{:@, meta, [{name, [], nil}]}, state}
  end

  def expand({:@, _meta, [{name, _named, _value}]}, state)
      when name in [:doc, :moduledoc, :typedoc, :spec, :type, :typep, :opaque, :callback, :impl],
      do: {nil, state}

  def expand({:@, _meta, [{name, _named, [value]}]}, state) do
    {value, {scope, program}} = Expander.expand(value, state)
    key = {scope.module, name}
    attributes = Map.update(program.attributes, key, [value], &[value | &1])
    {nil, {scope, %{program | attributes: attributes}}}
  end

  def expand({:use, _meta, [name | _options]}, {scope, program} = state) do
    {name, _state} = Expander.expand(name, state)
    used = Syntax.module(name)

    {nil,
     {scope, %{program | uses: Map.update(program.uses, scope.module, [used], &[used | &1])}}}
  end

  def expand({form, _meta, [target | options]}, {scope, program}),
    do: {nil, {Scope.with_alias(scope, form, target, List.first(options, [])), program}}

  def expand(_other, state), do: {nil, state}

  # `defmodule Orders` in `MyApp` can be called `Orders` by the lines after it.
  defp named_inside(%{module: nil} = scope, _module), do: scope
  defp named_inside(scope, nil), do: scope
  defp named_inside(scope, module), do: Scope.put_alias(scope, Scope.last_part(module), module)

  defp put_scope({_scope, program}, scope), do: {scope, program}
  defp program({_scope, program}), do: program

  defp guarded({:when, meta, [_head, guard]}, parameters),
    do: [{:when, meta, parameters ++ [guard]}]

  defp guarded(_head, parameters), do: parameters

  defp unguarded([{:when, _meta, parts}]), do: Enum.drop(parts, -1)
  defp unguarded(parameters), do: parameters

  # `def` may have a `rescue` of its own.
  defp function_body([sections], state) do
    case Syntax.bare(sections) do
      [{_do, body}] -> Expander.body(body, state)
      sections -> Expander.expand({:try, [], [sections]}, state)
    end
  end

  defp function_body([], state), do: {nil, state}

  defp put_function({scope, program}, reference, %{body: body} = clause, at) do
    defaults =
      for {{:\\, _meta, [_pattern, default]}, place} <- Enum.with_index(clause.parameters),
          into: %{},
          do: {place, default}

    # A head without a body only holds the defaults.
    clauses = if body == nil, do: [], else: [clause]
    function = %{reference: reference, clauses: clauses, defaults: defaults, at: at}

    functions =
      Map.update(program.functions, reference, function, fn known ->
        %{
          known
          | clauses: known.clauses ++ clauses,
            defaults: Map.merge(known.defaults, defaults)
        }
      end)

    {scope, %{program | functions: functions}}
  end
end
