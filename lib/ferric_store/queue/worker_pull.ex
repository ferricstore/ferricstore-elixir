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
  # jobs stay pending and the cycle retries them after the poll interval. A claim
  # refused for what it prefers would be refused again each time, so it is
  # reported with the completions that did not go through.

  alias FerricStore.{Error, Queue}

  alias FerricStore.Flow.{
    ClaimPreference,
    CompleteAndClaimFallback,
    LoginKeeper,
    LoginSchedule,
    PoolKeeper,
    WorkerClaim,
    WorkerLog
  }

  alias FerricStore.Queue.WorkerJobs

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

  @spec run(map()) ::
          {:claimed, [map()], list()} | :idle | {:retry, list()} | {:refused, Error.t(), list()}
  def run(state) do
    claim_opts =
      state.claim_opts
      |> Keyword.put_new(:limit, state.batch_size)
      |> ClaimPreference.ask()
      |> PoolKeeper.apply_claim_opts(Map.get(state, :pool_keeper))

    case complete_and_claim(state, state.pending_complete, claim_opts) do
      {:ok, [_ | _] = jobs, pending} -> {:claimed, jobs, pending}
      {:ok, _none, []} -> :idle
      {:error, pending} -> {:retry, pending}
      {:refused, error, pending} -> {:refused, error, pending}
    end
  end

  defp complete_and_claim(state, [], claim_opts), do: claim(state, claim_opts)

  defp complete_and_claim(state, done, claim_opts) do
    if compact_claims?(claim_opts),
      do: fused(state, done, claim_opts),
      else: complete_then_claim(state, done, claim_opts)
  end

  defp fused(state, done, claim_opts) do
    case Queue.complete_and_claim(state.queue, done, [fallback: false] ++ claim_opts) do
      {:error, reason} ->
        refused(reason, state, done, claim_opts)

      %{completed: {:error, _reason}, claimed: claimed} ->
        failed_complete(claimed, done, claim_opts)

      %{completed: completed, claimed: claimed} ->
        WorkerLog.all_settled(completed, done)
        fused_claim(state, claimed, claim_opts)
    end
  end

  defp fused_claim(state, {:error, error}, claim_opts) do
    # Asks for as many as may run.
    if WorkerClaim.limited?(error) do
      claim(state, claim_opts)
    else
      if LoginSchedule.auth_error?(error), do: LoginKeeper.notify_auth_error(state.login_keeper)
      WorkerLog.claim_failed(error, state.queue.type)
      claimed({:error, error}, claim_opts)
    end
  end

  defp fused_claim(state, jobs, claim_opts) do
    WorkerLog.claim_answered(state.queue.type)
    claimed(jobs, claim_opts)
  end

  defp failed_complete({:error, error}, done, claim_opts) do
    if ClaimPreference.refused?(error, claim_opts),
      do: {:refused, error, done},
      else: {:error, done}
  end

  defp failed_complete([_ | _] = jobs, done, _claim_opts), do: {:ok, jobs, done}
  defp failed_complete(_none, done, _claim_opts), do: {:error, done}

  defp refused(%Error{raw: raw} = error, state, done, claim_opts) do
    cond do
      # Nothing was sent, so the two commands are safe to run in its place.
      CompleteAndClaimFallback.unsupported?(raw) -> complete_then_claim(state, done, claim_opts)
      ClaimPreference.refused?(error, claim_opts) -> {:refused, error, done}
      true -> {:error, done}
    end
  end

  defp refused(_reason, _state, done, _claim_opts), do: {:error, done}

  defp complete_then_claim(state, done, claim_opts) do
    case WorkerJobs.complete(state, done) do
      {:error, _reason} -> {:error, done}
      _completed -> claim(state, claim_opts)
    end
  end

  defp claim(state, claim_opts) do
    case WorkerClaim.run(claim_opts, state.queue.type, &Queue.claim(state.queue, &1)) do
      {:error, error} = err ->
        if LoginSchedule.auth_error?(error), do: LoginKeeper.notify_auth_error(state.login_keeper)
        claimed(err, claim_opts)

      result ->
        claimed(result, claim_opts)
    end
  end

  defp claimed(jobs, _claim_opts) when is_list(jobs), do: {:ok, jobs, []}

  defp claimed({:error, error}, claim_opts) do
    if ClaimPreference.refused?(error, claim_opts), do: {:refused, error, []}, else: {:ok, [], []}
  end

  defp claimed(_unreadable, _claim_opts), do: {:ok, [], []}
end
