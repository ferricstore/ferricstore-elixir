defmodule FerricStore.Queue.WorkerPull do
  @moduledoc false

  # One pull cycle of FerricStore.Queue.Worker: complete the jobs the handler
  # finished last cycle, then claim the next batch.
  #
  # Every claim returns the same job shape. Claims that need payloads or
  # records use COMPLETE_MANY then CLAIM_DUE; compact claims (payload: false,
  # include_record: false) use one FLOW.COMPLETE_AND_CLAIM round trip, whose
  # claim carries no payload, or the same two commands where the server or the
  # HTTP transport cannot run it. When the completion fails as a whole, the
  # jobs stay pending and the cycle retries them after the poll interval.

  alias FerricStore.{Error, Queue}
  alias FerricStore.Flow.CompleteAndClaimFallback

  @spec compact_claims?(keyword()) :: boolean()
  def compact_claims?(claim_opts) do
    Keyword.get(claim_opts, :payload) == false and
      Keyword.get(claim_opts, :include_record) == false
  end

  # Whether a subscription was refused because the target serves no push: the
  # server does not support it, or the URL is HTTP, which has no native session.
  @spec push_unavailable?(term()) :: boolean()
  def push_unavailable?(:flow_push_unsupported), do: true
  def push_unavailable?({:invalid_url_scheme, scheme}), do: scheme in ["http", "https"]
  def push_unavailable?(_reason), do: false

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
      do: fused(state, done, claim_opts),
      else: complete_then_claim(state, done, claim_opts)
  end

  defp fused(state, done, claim_opts) do
    case Queue.complete_and_claim(state.queue, done, [fallback: false] ++ claim_opts) do
      {:error, reason} -> refused(reason, state, done, claim_opts)
      %{claimed: jobs} when is_list(jobs) -> {:ok, jobs}
      _claim_failed -> {:ok, []}
    end
  end

  # Nothing was sent, so the two commands are safe to run in its place.
  defp refused(%Error{raw: raw}, state, done, claim_opts) do
    if CompleteAndClaimFallback.unsupported?(raw),
      do: complete_then_claim(state, done, claim_opts),
      else: {:error, done}
  end

  defp refused(_reason, _state, done, _claim_opts), do: {:error, done}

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
