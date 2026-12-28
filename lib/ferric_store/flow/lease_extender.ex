defmodule FerricStore.Flow.LeaseExtender do
  @moduledoc false

  # Dispatches one batch of lease extensions without exceeding the client's
  # concurrency limit (important for HTTP/1.1 clients whose default limit is 1).

  alias FerricStore.{ClientIdentity, Result}
  alias FerricStore.SDK.Flow, as: NativeFlow

  @at_once 16
  @backpressure_retries 2
  @backpressure_wait_ms 10
  # What one turn waits at most for calls that go first. A handler that is killed while
  # it waits never says that it is done.
  @give_way_ms 100

  @spec extend_all(
          pid(),
          pos_integer(),
          :atomics.atomics_ref(),
          [{non_neg_integer(), map()}],
          (binary() -> boolean())
        ) :: [{non_neg_integer(), map(), term()}]
  def extend_all(_client, _lease_ms, _flags, [], _gone?), do: []

  def extend_all(client, lease_ms, flags, held, gone?) do
    case concurrency(client) do
      1 ->
        until = now_ms() + @give_way_ms

        Enum.map(held, fn {index, job} ->
          give_way(flags, until)
          {index, job, extend(client, lease_ms, flags, index, job, gone?)}
        end)

      limit ->
        held
        |> Task.async_stream(
          fn {index, job} ->
            {index, job, extend(client, lease_ms, flags, index, job, gone?)}
          end,
          max_concurrency: limit,
          ordered: false,
          timeout: :infinity
        )
        |> Enum.map(fn {:ok, answer} -> answer end)
    end
  end

  @doc "Where `flags` count the calls that wait for room in the client."
  @spec waiting_index(:atomics.atomics_ref()) :: pos_integer()
  def waiting_index(flags), do: :atomics.info(flags).size - 1

  defp give_way(flags, until) do
    if :atomics.get(flags, waiting_index(flags)) > 0 and now_ms() < until do
      receive do
      after
        1 -> give_way(flags, until)
      end
    end
  end

  defp extend(client, lease_ms, flags, index, job, gone?, attempt \\ 0) do
    if released?(flags) or :atomics.get(flags, index + 1) != 0 do
      :settled
    else
      send_extend(client, lease_ms, flags, index, job, gone?, attempt)
    end
  end

  defp released?(flags), do: :atomics.get(flags, :atomics.info(flags).size) != 0

  defp send_extend(client, lease_ms, flags, index, job, gone?, attempt) do
    payload = Map.merge(job, %{"lease_ms" => lease_ms, "return" => "OK_ON_SUCCESS"})

    case NativeFlow.extend_lease(client, payload) do
      {:ok, _extended} ->
        :ok

      {:error, :client_backpressure} when attempt < @backpressure_retries ->
        retry_extend(client, lease_ms, flags, index, job, gone?, attempt)

      {:error, reason} ->
        {:error, %{message: message}} = Result.error(reason)
        if gone?.(message), do: {:refused, message}, else: :failed
    end
  end

  defp retry_extend(client, lease_ms, flags, index, job, gone?, attempt) do
    receive do
    after
      @backpressure_wait_ms -> extend(client, lease_ms, flags, index, job, gone?, attempt + 1)
    end
  end

  defp concurrency(client) do
    case client_limit(client) do
      limit when is_integer(limit) and limit > 0 -> min(@at_once, max(div(limit, 2), 1))
      _unknown -> @at_once
    end
  end

  defp client_limit(client) when is_pid(client) do
    with {:ok, endpoint} <- ClientIdentity.endpoint(client),
         [{:submission_admission, %{limit: limit}}] <-
           :ets.lookup(endpoint, :submission_admission) do
      limit
    else
      _unavailable -> nil
    end
  rescue
    ArgumentError -> nil
  end

  defp client_limit(_client), do: nil

  defp now_ms, do: System.monotonic_time(:millisecond)
end
