defmodule FerricStore.Queue.WorkerPush do
  @moduledoc false

  # The push side of FerricStore.Queue.Worker. One process at a time waits for
  # the subscription's next batch and sends the worker `{:push_batch, jobs}`
  # or, when the subscription ended, `{:push_closed, reason}`.

  alias FerricStore.Flow.PushSubscription
  alias FerricStore.Queue
  alias FerricStore.Queue.WorkerPull

  @receive_ms 5_000

  @doc "Starts the worker in push mode where it asks for it and can have it, in pull mode otherwise."
  @spec start(map(), non_neg_integer()) :: {:ok, map()} | {:error, term()}
  def start(%{mode: :pull} = state, _credits), do: pull(state)
  def start(%{target: nil, mode: :auto} = state, _credits), do: pull(state)
  def start(%{target: nil, mode: :push}, _credits), do: {:error, {:missing_option, :target}}

  def start(state, initial_credits) do
    cond do
      WorkerPull.compact_claims?(state.claim_opts) -> push(state, initial_credits)
      state.mode == :auto -> pull(state)
      true -> {:error, {:invalid_option, :claim_opts, :push_needs_compact_claims}}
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
    opts =
      state.claim_opts
      |> Keyword.put_new(:initial_credits, initial_credits)
      |> Keyword.put_new(:max_batch, state.batch_size)

    case Queue.open_push_subscription(state.queue, state.target, opts) do
      {:ok, sub} ->
        {:ok, %{state | mode: :push, subscription: sub, receiver_task: receive_next(sub)}}

      {:error, reason} ->
        if state.mode == :auto and WorkerPull.push_unavailable?(reason),
          do: pull(state),
          else: {:error, reason}
    end
  end

  defp received do
    receive do
      {:push_batch, jobs} -> jobs
      {:push_closed, _reason} -> []
    after
      @receive_ms -> []
    end
  end
end
