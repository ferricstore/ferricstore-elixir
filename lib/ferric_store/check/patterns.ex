defmodule FerricStore.Check.Patterns do
  @moduledoc false

  # What the variables of a pattern stand for: which part of which expression.
  #
  # A part is a path: `{:key, "id"}` for `%{"id" => id}`, `{:element, 0}` for `{job, _}`,
  # `:each` for one of a list, and `:rest` for what comes after a text.

  alias FerricStore.Check.{Expander, Program, Syntax}

  @type source :: Program.binding()

  @doc "Binds patterns that are all about the same thing, as in a clause of `case`."
  @spec bind_all([Macro.t()], source(), Expander.state()) :: {[Macro.t()], Expander.state()}
  def bind_all(patterns, source, state), do: guarded(patterns, state, fn _place -> source end)

  @doc "Binds the parameters of a function."
  @spec bind_parameters([Macro.t()], Program.name(), Expander.state()) ::
          {[Macro.t()], Expander.state()}
  def bind_parameters(parameters, reference, state),
    do: guarded(parameters, state, &{:parameter, reference, &1, []})

  defp guarded([{:when, meta, parts}], state, source_of) do
    {patterns, [guard]} = Enum.split(parts, -1)
    {patterns, state} = guarded(patterns, state, source_of)
    {guard, state} = Expander.expand(guard, state)
    {[{:when, meta, patterns ++ [guard]}], state}
  end

  defp guarded(patterns, state, source_of) do
    {patterns, {_next, state}} =
      Enum.map_reduce(patterns, {0, state}, fn pattern, {place, state} ->
        {pattern, state} = bind(pattern, source_of.(place), state)
        {pattern, {place + 1, state}}
      end)

    {patterns, state}
  end

  @doc "Binds one pattern."
  @spec bind(Macro.t(), source(), Expander.state()) :: {Macro.t(), Expander.state()}
  def bind({:__block__, _meta, [literal]}, source, state) when not is_tuple(literal),
    do: bind(literal, source, state)

  def bind({name, meta, context}, source, {scope, program} = state)
      when is_atom(name) and is_atom(context) and name != :__MODULE__ do
    meta = Expander.placed(meta, state)
    reference = {name, meta[:at]}
    scope = %{scope | variables: Map.put(scope.variables, name, reference)}
    program = %{program | bindings: Map.put(program.bindings, reference, source)}
    {{name, [{:binds, reference} | meta], context}, {scope, program}}
  end

  def bind({:=, meta, [left, right]}, source, state) do
    {left, state} = bind(left, source, state)
    {right, state} = bind(right, source, state)
    {{:=, meta, [left, right]}, state}
  end

  def bind({:\\, meta, [pattern, default]}, source, state) do
    {default, state} = Expander.expand(default, state)
    {pattern, state} = bind(pattern, source, state)
    {{:\\, meta, [pattern, default]}, state}
  end

  def bind({:{}, meta, parts}, source, state) do
    {parts, state} = numbered(parts, source, state)
    {{:{}, Expander.placed(meta, state), parts}, state}
  end

  def bind({:%{}, meta, pairs}, source, state) do
    {pairs, state} = Enum.map_reduce(pairs, state, &pair(&1, source, &2))
    {{:%{}, meta, pairs}, state}
  end

  def bind({:%, meta, [name, map]}, source, state) do
    {name, state} = if pinned?(name), do: Expander.expand(name, state), else: {name, state}
    {map, state} = bind(map, source, state)
    {{:%, meta, [name, map]}, state}
  end

  def bind({:|, meta, [first, rest]}, source, state) do
    {first, state} = bind(first, part(source, :each), state)
    {rest, state} = bind(rest, source, state)
    {{:|, meta, [first, rest]}, state}
  end

  def bind({:<>, meta, [start, rest]}, source, state) do
    {start, state} = Expander.expand(start, state)
    {rest, state} = bind(rest, part(source, :rest), state)
    {{:<>, meta, [start, rest]}, state}
  end

  def bind({form, meta, [variable, kind]}, _source, state) when form in [:in, :"::"] do
    {variable, state} = bind(variable, :unknown, state)
    {{form, meta, [variable, kind]}, state}
  end

  def bind({:<<>>, meta, parts}, _source, state) do
    {parts, state} = Enum.map_reduce(parts, state, &bind(&1, :unknown, &2))
    {{:<<>>, meta, parts}, state}
  end

  def bind([{key, _value} | _more] = pairs, source, state) when is_atom(key),
    do: Enum.map_reduce(pairs, state, &pair(&1, source, &2))

  def bind(list, source, state) when is_list(list) do
    Enum.map_reduce(list, state, fn
      {:|, _meta, _parts} = pattern, state -> bind(pattern, source, state)
      pattern, state -> bind(pattern, part(source, :each), state)
    end)
  end

  def bind(other, _source, state), do: Expander.expand(other, state)

  defp pinned?({form, _meta, _arguments}), do: form in [:__aliases__, :__MODULE__]
  defp pinned?(_variable), do: false

  defp numbered(parts, source, state) do
    {parts, {_next, state}} =
      Enum.map_reduce(parts, {0, state}, fn pattern, {place, state} ->
        {pattern, state} = bind(pattern, part(source, {:element, place}), state)
        {pattern, {place + 1, state}}
      end)

    {parts, state}
  end

  defp pair({key, pattern}, source, state) do
    {key, state} = Expander.expand(key, state)
    {pattern, state} = bind(pattern, part(source, step(key)), state)
    {{key, pattern}, state}
  end

  # `%Order{unquote_splicing(fields)}`
  defp pair(other, _source, state), do: bind(other, :unknown, state)

  @doc "The step of a path to what a map holds under a key."
  @spec step(Macro.t()) :: {:key, binary()} | :each
  def step(key) do
    case Syntax.bare(key) do
      text when is_binary(text) -> {:key, text}
      atom when is_atom(atom) -> {:key, Atom.to_string(atom)}
      _computed -> :each
    end
  end

  defp part({:expression, value, path}, step), do: {:expression, value, path ++ [step]}

  defp part({:parameter, reference, place, path}, step),
    do: {:parameter, reference, place, path ++ [step]}

  defp part(:unknown, _step), do: :unknown
end
