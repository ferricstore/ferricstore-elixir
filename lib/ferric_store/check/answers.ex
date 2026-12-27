defmodule FerricStore.Check.Answers do
  @moduledoc false

  # What a handler returns when that is no outcome. The worker then fails the Flow for good.

  alias FerricStore.Check.{Job, Names, Outcome, Program, Services, Syntax, Values}

  @typedoc """
  `:outcome`, `:unread`, or why it is none: `:missing` for an `if` without `else`,
  `:unmatched` for a `with` without one, `:options` for an outcome with wrong options,
  `:ok` and `:error` for `{:ok, value}` and `{:error, reason}`, `:transaction` for an outcome
  inside of `{:ok, outcome}`, `:call` for a call that gives none, `:job`, `:codec` for a
  result that cannot be stored, and `:value`.
  """
  @type kind :: atom()

  @outcomes [:complete, :transition, :advance, :retry, :fail, :release, :wait_for_children]
  # Calls that never give an outcome, by module. All of the module when it names none.
  @calls %{
    Logger => :all,
    IO => [:puts, :write, :warn],
    Enum => [:each],
    GenServer => [:cast],
    Kernel => [:send],
    Process => [:sleep, :send_after],
    File => [:write, :write!, :rm, :rm!, :mkdir_p, :mkdir_p!],
    Phoenix.PubSub => [:broadcast, :broadcast!, :broadcast_from, :local_broadcast],
    :telemetry => [:execute]
  }
  @repo [:all, :aggregate, :delete, :delete!, :delete_all, :exists?, :get, :get!, :get_by] ++
          [:get_by!, :insert, :insert!, :insert_all, :insert_or_update, :insert_or_update!] ++
          [:one, :one!, :preload, :query, :query!, :reload, :reload!, :transact, :transaction] ++
          [:update, :update!, :update_all]

  @spec kind(Program.t(), Outcome.t(), Names.given(), boolean()) :: kind()
  def kind(program, %Outcome{kind: :value} = outcome, given, _raw?) do
    case {of_value(program, outcome.node, given), outcome.to} do
      {:unread, {:unmatched, _pattern, _at}} -> :unmatched
      {kind, _to} -> kind
    end
  end

  def kind(program, %Outcome{kind: :complete, node: node}, _given, true) do
    with {:{}, _meta, [:complete, result | _options]} <- Values.root(program, node),
         {form, _place, _parts} when form in [:%{}, :{}] <- Values.root(program, result),
         do: :codec,
         else: (_storable -> :outcome)
  end

  def kind(_program, outcome, _given, _raw?),
    do: if(Outcome.made?(outcome), do: :outcome, else: :unread)

  defp of_value(program, node, given) do
    root = Values.root(program, node)

    cond do
      Job.part(program, node, given) == :job -> :job
      shape = shape(node) || shape(root) -> shape
      no_outcome?(program, root) -> of_call(program, root)
      true -> :unread
    end
  end

  defp shape({:__block__, meta, [literal]}) when not is_tuple(literal),
    do: if(meta[:missing], do: :missing, else: :value)

  defp shape({:{}, _meta, [:ok, _value]}), do: :ok
  defp shape({:{}, _meta, [:error, _reason]}), do: :error
  defp shape({:{}, _meta, [name | _rest]}) when name in @outcomes, do: :options

  defp shape({form, _meta, _parts})
       when form in [:{}, :%{}, :%, :<<>>, :<>, :fn, :__aliases__, :__MODULE__],
       do: :value

  defp shape(literal) when not is_tuple(literal), do: :value
  defp shape(_node), do: nil

  defp of_call(program, node) do
    {module, name} = Syntax.callee(node)

    if name in [:transaction, :transact] and Services.repo?(program, module),
      do: :transaction,
      else: :call
  end

  @doc "Whether a call is known to give something that is no outcome."
  @spec no_outcome?(Program.t(), Macro.t()) :: boolean()
  def no_outcome?(program, node) do
    case Syntax.callee(node) do
      {module, name} when module != nil ->
        listed?(@calls[module], name) or of_sdk?(module) or
          (name in @repo and Services.repo?(program, module)) or
          Services.known?(program, node)

      _unknown ->
        false
    end
  end

  defp listed?(nil, _name), do: false
  defp listed?(:all, _name), do: true
  defp listed?(names, name), do: name in names

  defp of_sdk?(module), do: String.starts_with?(inspect(module), "FerricStore.")
end
