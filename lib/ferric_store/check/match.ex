defmodule FerricStore.Check.Match do
  @moduledoc false

  # Whether a pattern takes a value, as far as both are written out in the code.

  alias FerricStore.Check.{Outcome, Program, Syntax, Values}

  @type answer :: :yes | :no | :maybe

  # Stands for a part that nobody knows.
  @some {:"?", [], []}
  @job {:%{}, [], []}

  @doc "Whether a clause with this pattern takes an outcome."
  @spec clause(Program.t(), [Macro.t()], Outcome.t()) :: answer()
  def clause(program, [{:when, _meta, parts}], outcome) do
    # What a guard says is not looked at.
    case clause(program, Enum.drop(parts, -1), outcome) do
      :no -> :no
      _taken -> :maybe
    end
  end

  # `{job, result}` would take `{:error, error}` too, but nobody means that.
  def clause(_program, [{:{}, _meta, [{name, _named, context}, _second]}], %Outcome{
        kind: :refused
      })
      when is_atom(name) and is_atom(context),
      do: :no

  def clause(program, [pattern], outcome), do: pattern(program, pattern, shape(program, outcome))
  def clause(_program, _patterns, _outcome), do: :maybe

  @doc "Whether a clause of a function takes what a call gives."
  @spec parameters(Program.t(), [Macro.t()], [Macro.t() | nil]) :: answer()
  def parameters(program, patterns, arguments) do
    patterns
    |> Enum.zip(arguments)
    |> Enum.map(fn {pattern, value} ->
      pattern(program, pattern, if(value == nil, do: @some, else: Values.root(program, value)))
    end)
    |> all()
  end

  defp shape(_program, %Outcome{kind: :refused}), do: {:{}, [], [:error, @some]}

  defp shape(_program, %Outcome{kind: :moved, to: :step}), do: {:{}, [], [@job, @some]}
  defp shape(_program, %Outcome{kind: :moved}), do: @job
  defp shape(program, %Outcome{node: node}), do: Values.root(program, node)

  defp pattern(program, {:=, _meta, [left, right]}, value),
    do: all([pattern(program, left, value), pattern(program, right, value)])

  defp pattern(program, {:\\, _meta, [pattern, _default]}, value),
    do: pattern(program, pattern, value)

  defp pattern(_program, {name, _meta, context}, _value) when is_atom(name) and is_atom(context),
    do: :yes

  defp pattern(program, {:{}, _meta, patterns}, {:{}, _other, values}) do
    if length(patterns) == length(values),
      do: parameters(program, patterns, values),
      else: :no
  end

  defp pattern(_program, {:%{}, _meta, []}, {:%{}, _other, _pairs}), do: :yes

  defp pattern(_program, pattern, value) do
    case {plain(pattern), plain(value)} do
      {{:ok, same}, {:ok, same}} -> :yes
      {{:ok, _one}, {:ok, _other}} -> :no
      {first, second} when first != second and :unknown not in [first, second] -> :no
      _unknown -> :maybe
    end
  end

  # A literal, or the kind of thing that something is.
  defp plain(node) do
    case Syntax.bare(node) do
      list when is_list(list) -> :list
      literal when not is_tuple(literal) -> {:ok, literal}
      {:{}, _meta, _parts} -> :tuple
      {form, _meta, _parts} when form in [:%{}, :%] -> :map
      _other -> :unknown
    end
  end

  defp all(answers) do
    cond do
      :no in answers -> :no
      :maybe in answers -> :maybe
      true -> :yes
    end
  end
end
