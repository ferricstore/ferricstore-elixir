defmodule FerricStore.Check.Expander do
  @moduledoc false

  # Reads files into a `FerricStore.Check.Program`: every name gets the note what it means.
  #
  # A variable of Elixir has one meaning at each place where it is used, so each is bound
  # here once and for all. Pipes become calls, and `&(...)` becomes a function.

  alias FerricStore.Check.{Branches, Definitions, Patterns, Program, Scope, Source, Syntax}

  @type state :: {Scope.t(), Program.t()}

  @branches [:if, :unless, :case, :cond, :with, :for, :try, :receive]

  @doc "Reads all files."
  @spec program([Source.t()]) :: Program.t()
  def program(sources) do
    defined =
      sources
      |> Enum.flat_map(&Scope.definitions(&1.tree))
      |> Enum.group_by(&elem(&1, 0), &elem(&1, 1))
      |> Map.new(fn {module, functions} -> {module, List.flatten(functions)} end)

    sources
    |> Enum.reduce(%Program{sources: sources}, fn source, program ->
      scope = %Scope{label: source.label, defined: defined}
      {_tree, {_scope, program}} = body(source.tree, {scope, program})
      program
    end)
    |> Program.finish()
  end

  @doc "Expands what runs line by line. A literal keeps the note of its line."
  @spec body(Macro.t(), state()) :: {Macro.t(), state()}
  def body({:__block__, meta, [literal]}, state) when not is_tuple(literal) do
    {literal, state} = expand(literal, state)
    {{:__block__, placed(meta, state), [literal]}, state}
  end

  # `def wait(job) do end`
  def body({:__block__, meta, []}, state), do: {{:__block__, placed(meta, state), [nil]}, state}

  def body({:__block__, meta, lines}, state) do
    {lines, state} = Enum.map_reduce(lines, state, &body/2)
    {{:__block__, meta, lines}, state}
  end

  def body(node, state), do: expand(node, state)

  @doc "Expands an expression. Variables that it sets are in the scope that comes back."
  @spec expand(Macro.t(), state()) :: {Macro.t(), state()}
  def expand({:__block__, _meta, [literal]}, state) when not is_tuple(literal),
    do: expand(literal, state)

  def expand({:__block__, _meta, _lines} = block, state), do: body(block, state)
  def expand(list, state) when is_list(list), do: Enum.map_reduce(list, state, &expand/2)

  def expand({key, value}, state) do
    head = line_of(key)
    {key, state} = expand(key, state)
    {value, state} = expand(value, state)
    {{key, with_head(value, head)}, state}
  end

  def expand(text, {scope, program}) when is_binary(text),
    do: {text, {scope, %{program | texts: Map.update(program.texts, text, 1, &(&1 + 1))}}}

  def expand({form, _meta, _arguments} = node, state) when form in [:defmodule, :def, :defp, :@],
    do: Definitions.expand(node, state)

  def expand({form, _meta, [_target | _options]} = node, state)
      when form in [:alias, :require, :import, :use],
      do: Definitions.expand(node, state)

  def expand({form, _meta, _arguments}, state)
      when form in [:quote, :defmacro, :defmacrop, :defimpl, :defprotocol, :defdelegate],
      do: {nil, state}

  def expand({:=, meta, [pattern, value]}, state) do
    {value, state} = expand(value, state)
    value = with_head(value, meta[:line])
    {pattern, state} = Patterns.bind(pattern, {:expression, value, []}, state)
    {{:=, placed(meta, state), [pattern, value]}, state}
  end

  def expand({:|>, _meta, [left, {name, meta, context}]}, state) when is_atom(context),
    do: expand({name, meta, [left]}, state)

  def expand({:|>, _meta, [left, right]}, state), do: expand(Macro.pipe(left, right, 0), state)

  def expand({:&, meta, [{:/, _slash, [{name, _named, arguments}, arity]}]} = node, state)
      when arguments == [] or is_atom(arguments) do
    arity = Syntax.bare(arity)
    {name, state} = captured(name, arity, state)
    {put_meta(node, [{:captures, name} | placed(meta, state)]), state}
  end

  def expand({:&, meta, [place]}, state) when is_integer(place),
    do: variable({:"&#{place}", meta, nil}, state)

  def expand({:&, meta, [_body]} = node, {scope, program} = state) do
    owner = {:fn, placed(meta, state)[:at], nil}
    {node, inner} = function(node, {%{scope | owner: owner, inside: []}, program})
    {node, outside(inner, state)}
  end

  def expand({:fn, meta, _clauses} = node, {scope, program} = state) do
    owner = {:fn, placed(meta, state)[:at], nil}
    {node, inner} = function(node, {%{scope | owner: owner, inside: []}, program})
    {node, outside(inner, state)}
  end

  def expand({form, _meta, arguments} = node, state)
      when form in @branches and is_list(arguments),
      do: Branches.expand(node, state)

  def expand({sigil, _meta, [{:<<>>, _text, [text]}, kind]}, state)
      when sigil in [:sigil_w, :sigil_W] and is_binary(text) do
    words = String.split(text)
    expand(if(kind == ~c"a", do: Enum.map(words, &String.to_atom/1), else: words), state)
  end

  def expand({sigil, _meta, [{:<<>>, _text, [text]}, []]}, state)
      when sigil in [:sigil_s, :sigil_S] and is_binary(text),
      do: expand(text, state)

  def expand({:__aliases__, meta, parts}, {scope, _program} = state),
    do:
      {{:__aliases__, [{:module, Scope.module(scope, parts)} | placed(meta, state)], parts},
       state}

  def expand({:__MODULE__, meta, context}, {scope, _program} = state),
    do: {{:__MODULE__, [{:module, scope.module} | placed(meta, state)], context}, state}

  def expand({:{}, meta, [first, _second] = parts}, state) do
    head = line_of(first)
    {[first, second], {scope, program}} = Enum.map_reduce(parts, state, &expand/2)
    node = {:{}, placed(meta, state), [first, with_head(second, head)]}
    is_spec = match?({:__aliases__, _meta, _parts}, first)
    {node, {scope, if(is_spec, do: %{program | specs: [node | program.specs]}, else: program)}}
  end

  def expand({:{}, meta, parts}, state) when length(parts) == 3 do
    {parts, {scope, program}} = Enum.map_reduce(parts, state, &expand/2)
    node = {:{}, placed(meta, state), parts}
    waits = if hd(parts) == :wait_for_children, do: [node | program.waits], else: program.waits
    {node, {scope, %{program | waits: waits}}}
  end

  def expand({name, _meta, context} = node, state) when is_atom(name) and is_atom(context),
    do: variable(node, state)

  def expand({form, meta, arguments}, state) when is_list(arguments) do
    {form, callee, state} = called(form, length(arguments), state)
    {arguments, state} = Enum.map_reduce(arguments, state, &argument(&1, callee, &2))
    {scope, program} = state
    about = [calls: callee, inside: scope.inside, owner: scope.owner]
    node = {form, about ++ placed(meta, state), arguments}
    is_call = callee != nil or is_tuple(form)
    {node, {scope, if(is_call, do: %{program | calls: [node | program.calls]}, else: program)}}
  end

  def expand(other, state), do: {other, state}

  # Functions and calls

  defp function({:&, meta, [body]}, state) do
    places = for {:&, _meta, [place]} <- Syntax.all(body), do: Syntax.bare(place)
    last = places |> Enum.filter(&is_integer/1) |> Enum.max(fn -> 0 end)
    parameters = for place <- 1..last//1, do: {:"&#{place}", meta, nil}
    function({:fn, meta, [{:->, meta, [parameters, body]}]}, state)
  end

  defp function({:fn, meta, clauses}, state) do
    meta = placed(meta, state)

    {clauses, state} =
      Branches.clauses(clauses, state, fn parameters, state ->
        Patterns.bind_parameters(parameters, {:fn, meta[:at], nil}, state)
      end)

    {{:fn, meta, clauses}, state}
  end

  defp called({:., meta, [owner, name]}, _arity, state) when is_atom(name) do
    {owner, state} = expand(owner, state)
    module = Syntax.module(owner)
    {{:., meta, [owner, name]}, module && {module, name}, state}
  end

  defp called({:., meta, [function]}, _arity, state) do
    {function, state} = expand(function, state)
    {{:., meta, [function]}, nil, state}
  end

  defp called(name, arity, {scope, _program} = state) when is_atom(name),
    do: {name, Scope.callee(scope, name, arity), state}

  defp called(form, _arity, state), do: {form, nil, state}

  # A function that is given to another one is a part of the code around it. The one that
  # `Enum.each` gets runs many times.
  defp argument({form, _meta, _parts} = node, {_module, _name} = callee, state)
       when form in [:fn, :&] do
    within = inside(state, if(Syntax.loop?(callee), do: :loop, else: {:given_to, callee}))
    is_name = match?({:&, _meta, [{:/, _slash, _parts}]}, node)
    {node, inner} = if is_name, do: expand(node, within), else: function(node, within)
    {node, outside(inner, state)}
  end

  defp argument(node, _callee, state), do: expand(node, state)

  defp captured({:., _meta, [_owner, _name]} = form, arity, state) do
    {_form, callee, state} = called(form, arity, state)
    {callee && Tuple.insert_at(callee, 2, arity), state}
  end

  defp captured(name, arity, {scope, _program} = state) do
    case Scope.callee(scope, name, arity) do
      nil -> {nil, state}
      {module, name} -> {{module, name, arity}, state}
    end
  end

  defp variable({name, meta, context}, {scope, _program} = state),
    do: {{name, [{:binds, scope.variables[name]} | placed(meta, state)], context}, state}

  # State

  @spec inside(state(), term()) :: state()
  def inside({scope, program}, what), do: {%{scope | inside: [what | scope.inside]}, program}

  @doc "Notes that a condition decides whether the code after it runs."
  # The code keeps only its place: with the condition itself, which has a note of the ones
  # before it, each step would make the code twice as large.
  @spec decided(state(), Macro.t()) :: state()
  def decided({scope, program} = state, condition) do
    case Syntax.at(condition) do
      nil ->
        state

      at ->
        program = %{program | conditions: Map.put(program.conditions, at, condition)}
        inside({scope, program}, {:decided, at})
    end
  end

  @doc "The scope of `outer`, with what was found since."
  @spec outside(state(), state()) :: state()
  def outside({_inner, program}, {scope, _before}), do: {scope, program}

  @doc "Notes where a node is, which tells it from every other one."
  @spec placed(keyword(), state()) :: keyword()
  def placed(meta, {scope, _program}),
    do: [{:at, {scope.label, meta[:line] || 1, meta[:column] || 0}} | meta]

  defp put_meta({form, _meta, arguments}, meta), do: {form, meta, arguments}

  defp line_of({_form, meta, _arguments}) when is_list(meta), do: meta[:line]
  defp line_of(_literal), do: nil

  defp with_head({form, meta, arguments}, line) when is_list(meta) and is_integer(line),
    do: {form, Keyword.put(meta, :head, line), arguments}

  defp with_head(node, _line), do: node
end
