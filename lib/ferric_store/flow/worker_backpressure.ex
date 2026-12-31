defmodule FerricStore.Flow.WorkerBackpressure do
  @moduledoc false

  # Retries a worker settlement or release that never left the client because a
  # concurrent background call (such as login or lease renewal) temporarily held
  # the admission slot of a concurrency-1 client (for example HTTP/1.1).

  alias FerricStore.Error

  @max_retries 20
  @wait_ms 10

  @spec retry((-> answer), keyword()) :: answer when answer: term()
  def retry(fun, opts \\ []) when is_function(fun, 0) and is_list(opts) do
    max_retries = Keyword.get(opts, :max_retries, @max_retries)
    wait_ms = Keyword.get(opts, :wait_ms, @wait_ms)
    do_retry(fun, 0, max_retries, wait_ms)
  end

  @spec backpressure?(term()) :: boolean()
  def backpressure?({:error, :client_backpressure}), do: true
  def backpressure?({:error, %Error{raw: :client_backpressure}}), do: true
  def backpressure?(_other), do: false

  defp do_retry(fun, attempt, max_retries, wait_ms) do
    result = fun.()

    if backpressure?(result) and attempt < max_retries do
      receive do
      after
        wait_ms -> do_retry(fun, attempt + 1, max_retries, wait_ms)
      end
    else
      result
    end
  end
end
