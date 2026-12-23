defmodule FerricStore.Queue.Worker do
  @moduledoc """
  Supervised OTP queue worker with pull and credit-based push delivery.

  Pull mode claims with `FerricStore.Queue.claim/2` and completes the jobs the
  handler finished before its next claim. With compact claims
  (`claim_opts: [payload: false, include_record: false]`) it completes and
  claims in one `FLOW.COMPLETE_AND_CLAIM` round trip where the native protocol
  and the server allow it. Completions that fail as a whole are retried on the
  next poll.

  Push mode (`FerricStore.Flow.PushSubscription`) delivers compact jobs only,
  so it needs compact claims. `mode: :auto` uses push when `:target` is set,
  claims are compact and the server supports push, and pull otherwise, as over
  HTTP. When the server ends the subscription the worker stops with
  `{:push_closed, reason}`, so its supervisor can restart it.

  `:prefer_partitions` in `:claim_opts` is a list, or a function that is asked
  before each claim, for a worker whose best partitions change. A subscription
  keeps the preference it was opened with, so a worker with a function pulls. A
  claim refused for what it prefers, as by a server before ferricstore2 0.2.12,
  stops the worker with `{:claim_refused, error}`; after other failed claims it
  polls on.

  A handler that returns `{:error, reason}` or raises fails its job.
  `{:release, opts}`, with the options of `FerricStore.Queue.release/3`, hands
  the job back with no attempt spent. Any other answer completes it.
  """

  use GenServer

  alias FerricStore.Flow.PushSubscription
  alias FerricStore.Queue
  alias FerricStore.Queue.{WorkerBatch, WorkerDrain, WorkerJobs, WorkerPull, WorkerPush}

  @default_batch_size 16
  @default_poll_interval 50
  @default_initial_credits 64

  defstruct [
    :queue,
    :handler,
    :target,
    :mode,
    :subscription,
    :receiver_task,
    :task_supervisor,
    :concurrency,
    :batch_size,
    :poll_interval,
    :claim_opts,
    :complete_opts,
    drained: false,
    pending_complete: []
  ]

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) when is_list(opts), do: GenServer.start_link(__MODULE__, opts)

  @spec stop(pid(), timeout()) :: :ok
  def stop(worker, timeout \\ 5_000) when is_pid(worker) do
    GenServer.stop(worker, :normal, timeout)
  catch
    :exit, _reason -> :ok
  end

  @doc """
  Stops the worker's claims and hands back the jobs it does not finish, so
  another worker has them at once. Call it before the node goes down.

  Jobs whose handler has not started are released at once, with no attempt
  spent. Running handlers go on for `:timeout` milliseconds (default 25,000, or
  `:infinity`) from the call; then they are stopped and their jobs released. A
  handler that traps exits gets a `:shutdown` first and up to five seconds. The
  jobs' history says `:reason` (1 to 64 bytes, default `"drain"`).

  Returns how many jobs were released and whether handlers were stopped. A job
  whose lease ran out is not counted. An `{:error, reason}` comes after all the
  rest is done; the jobs it is about wait for their lease to end, as every job
  does on a server before ferricstore2 0.2.11, which has no release.

  In push mode a batch that the server is still claiming when the drain ends
  the subscription is not sent, so its jobs wait for their lease too.

  The worker stays alive and idle, since its supervisor would restart it to
  claim again. Drain from `c:Application.prep_stop/1`, or before you terminate
  the child.
  """
  @spec drain(pid(), keyword()) ::
          {:ok, %{released: non_neg_integer(), timed_out: boolean()}} | {:error, term()}
  def drain(worker, opts \\ []) when is_pid(worker) and is_list(opts),
    do: WorkerDrain.request(worker, opts)

  @impl true
  def init(opts) do
    with {:ok, %Queue{} = queue} <- require_queue(Keyword.get(opts, :queue)),
         {:ok, handler} <- require_handler(Keyword.get(opts, :handler)),
         {:ok, concurrency} <- WorkerBatch.concurrency(opts),
         state = %__MODULE__{
           queue: queue,
           handler: handler,
           target: Keyword.get(opts, :target),
           mode: Keyword.get(opts, :mode, :auto),
           concurrency: concurrency,
           batch_size: Keyword.get(opts, :batch_size, @default_batch_size),
           poll_interval: Keyword.get(opts, :poll_interval, @default_poll_interval),
           claim_opts: Keyword.get(opts, :claim_opts, []),
           complete_opts: Keyword.get(opts, :complete_opts, return_ok_on_success: true)
         },
         {:ok, started} <-
           WorkerPush.start(state, Keyword.get(opts, :initial_credits, @default_initial_credits)),
         {:ok, supervisor} <- Task.Supervisor.start_link() do
      {:ok, %{started | task_supervisor: supervisor}}
    end
  end

  @impl true
  def handle_info({:ferricstore_worker_drain, request}, state),
    do: {:noreply, drain_idle(state, WorkerDrain.accept(request))}

  def handle_info(_message, %{drained: true} = state), do: {:noreply, state}

  def handle_info(:poll, state) do
    # A drain that waits behind this message must not see one more claim.
    case WorkerDrain.pending() do
      nil -> poll(state)
      drain -> {:noreply, drain_idle(state, drain)}
    end
  end

  def handle_info({:push_batch, jobs}, %{subscription: sub} = state) when is_pid(sub) do
    case WorkerJobs.run(%{state | receiver_task: nil}, jobs) do
      {completed, nil} ->
        if completed != [],
          do: _ = Queue.complete_many(state.queue, completed, state.complete_opts)

        _ = PushSubscription.grant_credits(sub, length(jobs), no_reply: true)
        {:noreply, %{state | receiver_task: WorkerPush.receive_next(sub)}}

      {completed, drain} ->
        {:noreply, finish_drain(state, drain, completed)}
    end
  end

  def handle_info({:push_closed, reason}, state),
    do: {:stop, {:push_closed, reason}, %{state | subscription: nil, receiver_task: nil}}

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    if is_pid(state.subscription), do: PushSubscription.close(state.subscription)

    if state.pending_complete != [],
      do: _ = Queue.complete_many(state.queue, state.pending_complete, state.complete_opts)

    :ok
  end

  defp poll(state) do
    case WorkerPull.run(state) do
      {:claimed, jobs, pending} ->
        {completed, drain} = WorkerJobs.run(state, jobs)
        polled(state, {pending ++ completed, drain}, 0)

      :idle ->
        polled(state, {[], nil}, state.poll_interval)

      {:retry, pending} ->
        polled(state, {pending, nil}, state.poll_interval)

      {:refused, error, pending} ->
        {:stop, {:claim_refused, error}, %{state | pending_complete: pending}}
    end
  end

  defp polled(state, {pending, nil}, delay) do
    Process.send_after(self(), :poll, delay)
    {:noreply, %{state | pending_complete: pending}}
  end

  defp polled(state, {completed, drain}, _delay),
    do: {:noreply, finish_drain(state, drain, completed)}

  defp drain_idle(state, drain),
    do: finish_drain(state, WorkerJobs.drain_idle(state, drain), state.pending_complete)

  defp finish_drain(state, drain, completed) do
    {drain, pending} = WorkerJobs.complete_drained(state, drain, completed)
    WorkerDrain.reply(drain)
    %{state | subscription: nil, receiver_task: nil, drained: true, pending_complete: pending}
  end

  defp require_queue(%Queue{} = queue), do: {:ok, queue}
  defp require_queue(other), do: {:error, {:invalid_option, :queue, other}}
  defp require_handler(fun) when is_function(fun, 1), do: {:ok, fun}
  defp require_handler(other), do: {:error, {:invalid_option, :handler, other}}
end
