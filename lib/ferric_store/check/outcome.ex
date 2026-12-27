defmodule FerricStore.Check.Outcome do
  @moduledoc false

  # What a handler returns, as `FerricStore.Workflow.Outcome` reads it.

  alias FerricStore.Check.{Names, Options, Program, Syntax, Values}

  @enforce_keys [:kind, :node]
  defstruct [:kind, :node, :to, targets: nil, options: nil]

  @typedoc """
  `:value` is anything that is no outcome, `:unread` what cannot be looked into. A call of
  `step/3` gives `:moved` or, when it did not work, `:refused`.
  """
  @type kind ::
          :complete
          | :transition
          | :advance
          | :retry
          | :fail
          | :release
          | :children
          | :value
          | :unread
          | :moved
          | :refused

  @type t :: %__MODULE__{kind: kind(), node: Macro.t()}

  @made [:complete, :transition, :advance, :retry, :fail, :release, :children]

  @doc "Whether the code builds this outcome, and it is not just some value."
  @spec made?(t()) :: boolean()
  def made?(outcome), do: outcome.kind in @made

  @doc "Reads a node that is no call, no variable and no branch."
  @spec of(Program.t(), Macro.t(), Names.given()) :: t()
  def of(program, node, given) do
    case shape(node) do
      {kind, to, options} ->
        if options?(program, options),
          do: outcome(program, node, {kind, to, options}, given),
          else: value(node)

      nil ->
        value(node)
    end
  end

  @spec value(Macro.t()) :: t()
  def value(node), do: %__MODULE__{kind: :value, node: node}

  @spec unread(Macro.t()) :: t()
  def unread(node), do: %__MODULE__{kind: :unread, node: node}

  defp outcome(program, node, {kind, to, options}, given) do
    is_move = kind in [:transition, :advance]

    %__MODULE__{
      kind: kind,
      node: node,
      to: to,
      targets: if(is_move, do: Names.of(program, to, given)),
      options: Options.of(program, options)
    }
  end

  defp shape({:__block__, _meta, [:complete]}), do: {:complete, nil, []}
  defp shape({:{}, _meta, [:complete, _result | rest]}), do: with_options(:complete, nil, rest)
  defp shape({:{}, _meta, [:transition, to | rest]}), do: with_options(:transition, to, rest)
  defp shape({:{}, _meta, [:advance, to | rest]}), do: with_options(:advance, to, rest)
  defp shape({:{}, _meta, [:fail, _reason | rest]}), do: with_options(:fail, nil, rest)
  defp shape({:{}, _meta, [:retry, options]}), do: {:retry, nil, options}
  defp shape({:{}, _meta, [:release, options]}), do: {:release, nil, options}

  defp shape({:{}, _meta, [:wait_for_children, children, options]}),
    do: {:children, children, options}

  defp shape(_other), do: nil

  defp with_options(kind, to, []), do: {kind, to, []}
  defp with_options(kind, to, [options]), do: {kind, to, options}
  defp with_options(_kind, _to, _too_many), do: nil

  # `{:retry, "no answer"}` is no outcome: the options have to be a keyword list.
  defp options?(program, options) do
    case Syntax.bare(Values.root(program, options)) do
      list when is_list(list) -> Enum.all?(list, &match?({key, _value} when is_atom(key), &1))
      literal when not is_tuple(literal) -> false
      {form, _meta, _parts} -> form not in [:{}, :%{}, :%, :<<>>, :<>, :fn]
    end
  end
end
