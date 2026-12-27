defmodule FerricStore.Check.Branches do
  @moduledoc false

  # The part of `FerricStore.Check.Expander` for code that takes one of several ways, or runs
  # many times. Every call in there notes what decides whether it is reached.

  alias FerricStore.Check.{Expander, Patterns, Syntax}

  @sections [:do, :else, :rescue, :catch, :after]

  @doc "Expands `if`, `case`, `cond`, `with`, `for`, `try` and `receive`."
  @spec expand(Macro.t(), Expander.state()) :: {Macro.t(), Expander.state()}
  def expand({form, meta, [condition, sections]}, state) when form in [:if, :unless] do
    {condition, state} = Expander.expand(condition, state)

    within = Expander.decided(state, condition)
    {sections, state} = sections(sections, within, Expander.outside(within, state), nil)
    {{form, Expander.placed(meta, state), [condition, sections]}, state}
  end

  def expand({:case, meta, [subject, sections]}, state) do
    {subject, state} = Expander.expand(subject, state)
    within = Expander.decided(state, subject)
    state = Expander.outside(within, state)
    {sections, state} = sections(sections, within, state, {:expression, subject, []})
    {{:case, Expander.placed(meta, state), [subject, sections]}, state}
  end

  def expand({:cond, meta, [sections]}, state) do
    {sections, state} = sections(sections, state, state, :conditions)
    {{:cond, Expander.placed(meta, state), [sections]}, state}
  end

  def expand({form, meta, arguments}, state) when form in [:with, :for] and is_list(arguments) do
    {steps, sections} = Enum.split_with(arguments, &(not is_list(Syntax.bare(&1))))
    {steps, within} = Enum.map_reduce(steps, state, &step(&1, form, &2))
    state = Expander.outside(within, state)
    within = if form == :for, do: Expander.inside(within, :loop), else: within
    {sections, state} = sections(List.flatten(bare_all(sections)), within, state, :unknown)
    {{form, Expander.placed(meta, state), steps ++ [sections]}, state}
  end

  def expand({form, meta, [sections]}, state) when form in [:try, :receive] do
    {sections, state} = sections(sections, state, state, :unknown)
    {{form, Expander.placed(meta, state), [sections]}, state}
  end

  # Sections: `do`, `else` and the like

  defp sections(sections, within, state, about) do
    sections
    |> Syntax.bare()
    |> Enum.map_reduce(state, fn {name, part}, state ->
      name = Syntax.bare(name)
      start = Expander.outside(state, within)
      {part, after_it} = section(name, part, start, about)
      {{name, part}, Expander.outside(after_it, state)}
    end)
  end

  # `else: (_other -> :complete)`
  defp section(name, {:__block__, _meta, [[{:->, _, _} | _more] = clauses]}, state, about),
    do: section(name, clauses, state, about)

  defp section(name, part, state, _about) when name not in @sections,
    do: Expander.expand(part, state)

  defp section(_name, [{:->, _meta, _clause} | _more] = clauses, state, :conditions) do
    {clauses, {_within, state}} =
      Enum.map_reduce(clauses, {state, state}, fn {:->, meta, [[condition], body]},
                                                  {seen, last} ->
        {condition, seen} = Expander.expand(condition, Expander.outside(last, seen))
        seen = Expander.decided(seen, condition)
        {body, last} = Expander.body(body, seen)
        {{:->, meta, [[condition], body]}, {seen, last}}
      end)

    {clauses, state}
  end

  defp section(name, [{:->, _meta, _clause} | _more] = clauses, state, about) do
    about = if name == :do, do: about || :unknown, else: :unknown
    clauses(clauses, state, &Patterns.bind_all(&1, about, &2))
  end

  defp section(_name, part, state, _about), do: Expander.body(part, state)

  @doc "Expands clauses with `->`. What one of them sets is not known in the next."
  @spec clauses([Macro.t()], Expander.state(), function()) :: {[Macro.t()], Expander.state()}
  def clauses(clauses, state, bind) do
    Enum.map_reduce(clauses, state, fn {:->, meta, [patterns, body]}, state ->
      {patterns, inner} = bind.(patterns, state)
      {body, inner} = Expander.body(body, inner)
      {{:->, Expander.placed(meta, state), [patterns, body]}, Expander.outside(inner, state)}
    end)
  end

  # One line in the head of `with` or `for`

  defp step({:<-, meta, [pattern, value]}, form, state) do
    {value, state} = Expander.expand(value, state)
    path = if form == :for, do: [:each], else: []
    {[pattern], state} = Patterns.bind_all([pattern], {:expression, value, path}, state)
    state = if form == :with, do: Expander.decided(state, value), else: state
    {{:<-, Expander.placed(meta, state), [pattern, value]}, state}
  end

  defp step(other, _form, state), do: Expander.expand(other, state)

  defp bare_all(nodes), do: Enum.map(nodes, &Syntax.bare/1)
end
