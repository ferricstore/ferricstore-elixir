defmodule FerricStore.HTTP.CommandDeadline do
  @moduledoc false

  alias FerricStore.{BlockingBudget, DeadlineBudget, RequestContext, Timeout}
  alias FerricStore.HTTP.{Error, Options}

  @max_finite_timeout Timeout.max_finite()

  @spec new(Options.t(), term(), timeout()) :: DeadlineBudget.t()
  def new(%Options{} = config, message, fallback) do
    config
    |> timeout(message, fallback)
    |> DeadlineBudget.new()
  end

  @spec timeout(Options.t(), term(), timeout()) :: timeout()
  def timeout(%Options{} = config, message, fallback) do
    context = message_context(message)

    cond do
      explicit_deadline?(context) ->
        message_timeout(context, fallback)

      # Its deadline has the wait in it already.
      waits?(context) ->
        minimum(
          message_timeout(context, fallback),
          apply_blocking_budget(config.timeout, context.wait)
        )

      true ->
        base = minimum(message_timeout(context, fallback), config.timeout)
        apply_blocking_budget(base, message_budget(message))
    end
  end

  @spec ensure_active(DeadlineBudget.t(), :not_sent | :unknown) :: :ok | {:error, Error.t()}
  def ensure_active(%DeadlineBudget{} = budget, delivery \\ :not_sent) do
    case DeadlineBudget.ensure_active(budget) do
      :ok -> :ok
      {:error, :timeout} -> Error.timeout(delivery)
    end
  end

  defp message_timeout(%RequestContext{} = context, fallback),
    do: minimum(RequestContext.remaining(context), fallback)

  defp message_timeout(_missing, fallback), do: fallback

  defp message_context({:request, _opcode, _payload, context}), do: context
  defp message_context({:command, _opcode, _key, _payload, context}), do: context

  defp message_context({:command_items, _opcode, _items, _count, _key_fun, _builder, context}),
    do: context

  defp message_context({:async_request, _owner, _ref, _opcode, _payload, context}), do: context

  defp message_context({:async_command, _owner, _ref, _opcode, _key, _payload, context}),
    do: context

  defp message_context(_message), do: nil

  defp message_budget({:request, opcode, payload, _context}),
    do: BlockingBudget.for_request(opcode, payload)

  defp message_budget({:command, opcode, _key, payload, _context}),
    do: BlockingBudget.for_request(opcode, payload)

  defp message_budget({:async_request, _owner, _ref, opcode, payload, _context}),
    do: BlockingBudget.for_request(opcode, payload)

  defp message_budget({:async_command, _owner, _ref, opcode, _key, payload, _context}),
    do: BlockingBudget.for_request(opcode, payload)

  defp message_budget(_message), do: {:extend, 0}

  defp waits?(%RequestContext{wait: wait}), do: wait != nil
  defp waits?(_missing), do: false

  defp explicit_deadline?(%RequestContext{} = context) do
    options = RequestContext.options(context)
    Keyword.has_key?(options, :timeout) or Keyword.has_key?(options, :call_timeout)
  end

  defp explicit_deadline?(_missing), do: false

  defp apply_blocking_budget(0, _budget), do: 0
  defp apply_blocking_budget(_base, :disable_default), do: :infinity
  defp apply_blocking_budget(:infinity, _budget), do: :infinity

  defp apply_blocking_budget(base, {:extend, extension}) do
    if extension > @max_finite_timeout - base,
      do: :infinity,
      else: base + extension
  end

  defp minimum(:infinity, second), do: second
  defp minimum(first, :infinity), do: first
  defp minimum(first, second), do: min(first, second)
end
