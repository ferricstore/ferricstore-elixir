defmodule FerricStore.Queue.WorkerPush do
  @moduledoc false

  # The push side of FerricStore.Queue.Worker. One process at a time waits for
  # the subscription's next batch and sends the worker `{:push_batch, jobs}`
  # or, when the subscription ended, `{:push_closed, reason}`.

  require Logger

  alias FerricStore.FailureFormatter
  alias FerricStore.Flow.{ClaimPreference, PoolKeeper, PushResubscribe, PushSubscription}
  alias FerricStore.Queue
  alias FerricStore.Queue.WorkerPull

  @receive_ms 5_000

  @doc "Starts the worker in push mode where it asks for it and can have it, in pull mode otherwise."
  @spec start(map(), non_neg_integer()) :: {:ok, map()} | {:error, term()}
  def start(%{mode: :pull} = state, _credits), do: pull(state)
  def start(%{target: nil, mode: :auto} = state, _credits), do: pull(state)
  def start(%{target: nil, mode: :push}, _credits), do: {:error, {:missing_option, :target}}

  def start(state, initial_credits) do
    case obstacle(state.claim_opts, Map.get(state, :pool_keeper)) do
      nil -> push(state, initial_credits)
      _obstacle when state.mode == :auto -> pull(state)
      obstacle -> {:error, {:invalid_option, :claim_opts, obstacle}}
    end
  end

  @doc """
  Re-subscribes an active push worker when effective preferred partitions or
  states change (for example after a worker-pool assignment update). Opens the
  replacement subscription with `0` initial credits and lets any previous
  subscription drain its remaining credits before unsubscribing.
  """
  @spec maybe_resubscribe(map()) :: map()
  def maybe_resubscribe(%{mode: :push, subscription: sub, drained: false} = state)
      when is_pid(sub) do
    flush_pool_assignments()
    effective = effective_claim_opts(state)
    signature = preference_signature(effective)

    case Map.get(state, :push_preference) do
      ^signature -> %{state | push_resubscribe_warned: false}
      {:pending, ^signature} -> state
      _other -> resubscribe(state, effective, signature)
    end
  end

  def maybe_resubscribe(state) do
    flush_pool_assignments()
    state
  end

  @doc false
  @spec handle_deferred_result(map(), {:ok, term()} | {:error, term(), term()}) :: map()
  def handle_deferred_result(%{push_preference: {:pending, signature}} = state, {:ok, signature}),
    do: %{state | push_preference: signature, push_resubscribe_warned: false}

  def handle_deferred_result(
        %{push_preference: {:pending, signature}} = state,
        {:error, signature, reason}
      ) do
    %{state | push_preference: nil}
    |> warn_resubscribe_failure(reason)
  end

  def handle_deferred_result(state, _stale), do: state

  # What in the claim options a subscription cannot do.
  defp obstacle(claim_opts, pool_keeper) do
    cond do
      not WorkerPull.compact_claims?(claim_opts) -> :push_needs_compact_claims
      is_nil(pool_keeper) and ClaimPreference.changes?(claim_opts) -> :push_needs_fixed_preference
      true -> nil
    end
  end

  @spec receive_next(pid()) :: pid()
  def receive_next(subscription) do
    worker = self()

    {:ok, receiver} =
      Task.start(fn ->
        message =
          case PushSubscription.recv(subscription, :infinity) do
            {:ok, jobs} -> {:push_batch, jobs}
            {:error, reason} -> {:push_closed, reason}
          end

        send(worker, message)
      end)

    receiver
  end

  # Ends the subscription and returns the jobs the worker was sent but did not
  # start: those the subscription still holds, and the batch of a receiver
  # whose message the worker has not read.
  @spec take_back(map()) :: [map()]
  def take_back(%{subscription: nil}), do: []

  def take_back(%{subscription: subscription, receiver_task: receiver}) do
    held = PushSubscription.drain(subscription)
    if receiver, do: received() ++ held, else: held
  end

  defp pull(state) do
    send(self(), :poll)
    {:ok, %{state | mode: :pull}}
  end

  defp push(state, initial_credits) do
    effective = effective_claim_opts(state)

    opts =
      effective
      |> Keyword.put_new(:initial_credits, initial_credits)
      |> Keyword.put_new(:max_batch, state.batch_size)

    case Queue.open_push_subscription(state.queue, state.target, opts) do
      {:ok, sub} ->
        {:ok,
         %{
           state
           | mode: :push,
             subscription: sub,
             receiver_task: receive_next(sub),
             push_preference: preference_signature(effective)
         }}

      {:error, reason} ->
        if state.mode == :auto and WorkerPull.push_unavailable?(reason),
          do: pull(state),
          else: {:error, reason}
    end
  end

  defp resubscribe(state, effective, signature) do
    merged =
      [
        state: state.queue.state,
        worker: state.queue.worker,
        lease_ms: state.queue.lease_ms,
        codec: state.queue.codec
      ]
      |> Keyword.merge(effective)

    case PushResubscribe.resubscribe_worker(state.subscription, merged, signature) do
      :ok ->
        %{state | push_preference: signature, push_resubscribe_warned: false}

      :deferred ->
        %{state | push_preference: {:pending, signature}}

      {:error, reason} ->
        warn_resubscribe_failure(state, reason)
    end
  end

  defp warn_resubscribe_failure(state, reason) do
    unless Map.get(state, :push_resubscribe_warned, false) do
      Logger.warning(
        "ferricstore: push resubscribe failed for #{inspect(state.queue.type)}: " <>
          FailureFormatter.inspect_term(reason)
      )
    end

    %{state | push_resubscribe_warned: true}
  end

  defp flush_pool_assignments do
    receive do
      {:ferricstore_pool_assignment, _assigned} -> flush_pool_assignments()
    after
      0 -> :ok
    end
  end

  defp effective_claim_opts(state) do
    state.claim_opts
    |> ClaimPreference.ask()
    |> PoolKeeper.apply_claim_opts(Map.get(state, :pool_keeper))
  end

  defp preference_signature(opts),
    do: {Keyword.get(opts, :prefer_partitions), Keyword.get(opts, :prefer_states)}

  defp received do
    receive do
      {:push_batch, jobs} -> jobs
      {:push_closed, _reason} -> []
    after
      @receive_ms -> []
    end
  end
end
