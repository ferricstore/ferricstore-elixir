defmodule FerricStore.Flow.Payload.Release do
  @moduledoc false

  import FerricStore.Flow.Payload.Normalize, only: [now_ms: 0, put_if_present: 3]

  alias FerricStore.{BoundedList, DeadlineBudget, RequestLimits}
  alias FerricStore.Flow.Payload.ClaimedItem

  @max_items RequestLimits.max_batch_items()

  @spec release_payload(binary(), keyword()) :: map()
  def release_payload(id, opts) do
    %{
      "id" => id,
      "lease_token" => Keyword.fetch!(opts, :lease_token),
      "fencing_token" => Keyword.fetch!(opts, :fencing_token)
    }
    |> put_shared(opts)
  end

  @spec release_many_payload(term(), keyword(), DeadlineBudget.t()) ::
          {:ok, map()} | {:error, term()}
  def release_many_payload(jobs, opts, %DeadlineBudget{} = budget) when is_list(jobs) do
    case BoundedList.map_result_with_count(jobs, @max_items, &item/1, budget) do
      {:ok, _count, items} ->
        {:ok,
         %{"items" => items}
         |> put_shared(opts)
         |> put_if_present("independent", Keyword.get(opts, :independent))}

      {:error, {:limit_exceeded, observed}} ->
        {:error, {:batch_too_large, %{items: observed, limit: @max_items}}}

      {:error, :improper_list} ->
        {:error, {:invalid_batch_items, :improper_list}}

      {:error, _reason} = error ->
        error
    end
  end

  def release_many_payload(_jobs, _opts, _budget),
    do: {:error, {:invalid_batch_items, :expected_list}}

  # The reason is text for the Flow's history, so no codec touches it.
  defp put_shared(payload, opts) do
    payload
    |> Map.put("now_ms", Keyword.get(opts, :now_ms, now_ms()))
    |> put_if_present("partition_key", Keyword.get(opts, :partition_key))
    |> put_if_present("run_at_ms", Keyword.get(opts, :run_at_ms))
    |> put_if_present("reason", Keyword.get(opts, :reason))
  end

  defp item(job) do
    with :error <- ClaimedItem.encode(job),
         do: {:error, {:invalid_flow_release_many_item, job}}
  end
end
