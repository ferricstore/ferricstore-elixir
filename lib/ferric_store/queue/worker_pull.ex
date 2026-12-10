defmodule FerricStore.Queue.WorkerPull do
  @moduledoc false

  # One pull cycle of FerricStore.Queue.Worker: complete the jobs the handler
  # finished last cycle, then claim the next batch.
  #
  # Every claim returns the same job shape. Claims that need payloads or
  # records use COMPLETE_MANY then CLAIM_DUE; compact claims (payload: false,
  # include_record: false) use one FLOW.COMPLETE_AND_CLAIM round trip, whose
  # claim carries no payload. When the completion fails as a whole, the jobs
  # stay pending and the cycle retries them after the poll interval.

  alias FerricStore.Queue

  @spec compact_claims?(keyword()) :: boolean()
  def compact_claims?(claim_opts) do
    Keyword.get(claim_opts, :payload) == false and
      Keyword.get(claim_opts, :include_record) == false
  end

  @spec run(map()) :: {:claimed, [map()]} | :idle | {:retry, list()}
  def run(state) do
    claim_opts = Keyword.put_new(state.claim_opts, :limit, state.batch_size)

    case complete_and_claim(state, state.pending_complete, claim_opts) do
      {:ok, [_ | _] = jobs} -> {:claimed, jobs}
      {:ok, _none} -> :idle
      {:error, pending} -> {:retry, pending}
    end
  end

  defp complete_and_claim(state, [], claim_opts), do: claim(state.queue, claim_opts)

  defp complete_and_claim(state, done, claim_opts) do
    if compact_claims?(claim_opts),
      do: fused(state.queue, done, claim_opts),
      else: complete_then_claim(state, done, claim_opts)
  end

  defp fused(queue, done, claim_opts) do
    case Queue.complete_and_claim(queue, done, claim_opts) do
      {:error, _reason} -> {:error, done}
      %{claimed: jobs} when is_list(jobs) -> {:ok, jobs}
      _claim_failed -> {:ok, []}
    end
  end

  defp complete_then_claim(state, done, claim_opts) do
    case Queue.complete_many(state.queue, done, state.complete_opts) do
      {:error, _reason} -> {:error, done}
      _completed -> claim(state.queue, claim_opts)
    end
  end

  defp claim(queue, claim_opts) do
    case Queue.claim(queue, claim_opts) do
      jobs when is_list(jobs) -> {:ok, jobs}
      _error -> {:ok, []}
    end
  end
end
