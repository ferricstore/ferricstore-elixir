defmodule FerricStore.Flow.WorkerLog do
  @moduledoc false

  # What a worker says about refusals, which nobody else would hear of: its
  # callers are handlers, and those have returned.

  require Logger

  alias FerricStore.{Error, FailureFormatter}
  alias FerricStore.Flow.LeaseKeeper

  @doc """
  Logs that the server refused what ends a job, and returns `answer`. A handler that
  moved its Flow on holds the new tokens and ends it itself: what it returns is
  refused, and that is no news.
  """
  @spec settled(answer, term()) :: answer when answer: term()
  def settled(answer, id) do
    case refusal(answer) do
      nil -> :ok
      message -> if not LeaseKeeper.moved?(), do: warn("#{inspect(id)} was not settled", message)
    end

    answer
  end

  @doc "The same for the answer to many `leases`, tuples that begin with an id."
  @spec all_settled(answer, [tuple()]) :: answer when answer: term()
  def all_settled(answers, leases) when is_list(answers) do
    Enum.zip_with(answers, leases, &settled(&1, elem(&2, 0)))
    answers
  end

  def all_settled(answer, leases) do
    if message = refusal(answer), do: warn("#{length(leases)} jobs were not completed", message)
    answer
  end

  @doc """
  Logs why claims of the calling worker fail, once for each reason: the worker goes on
  asking. `source` is what it claims from.
  """
  @spec claim_failed(term(), binary()) :: :ok
  def claim_failed(error, source) do
    message = refusal({:error, error})

    if Process.put({__MODULE__, source}, message) != message,
      do: warn("the claims from #{inspect(source)} fail", message)

    :ok
  end

  @spec claim_answered(binary()) :: :ok
  def claim_answered(source) do
    Process.delete({__MODULE__, source})
    :ok
  end

  defp warn(what, message), do: Logger.warning("ferricstore: #{what}: #{message}")

  defp refusal({:error, %Error{raw: %{"message" => message}}}) when is_binary(message),
    do: message

  defp refusal({:error, %Error{raw: message}}) when is_binary(message), do: message
  defp refusal({:error, %Error{} = error}), do: Exception.message(error)
  defp refusal({:error, reason}), do: FailureFormatter.inspect_term(reason)
  defp refusal(["error", message]) when is_binary(message), do: message
  defp refusal(_done), do: nil
end
