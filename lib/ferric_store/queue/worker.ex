defmodule FerricStore.Queue.Worker do
  @moduledoc """
  Works on a queue without end, as a process under your supervisor.

  It claims jobs, runs your handler on each, completes them, and starts over. Use it for
  the background work of an application: e-mails, thumbnails, exports.

      children = [
        {FerricStore.Queue.Worker,
         queue: queue,
         handler: fn job -> MyApp.Mailer.deliver(job["payload"]) end,
         concurrency: 8}
      ]

      Supervisor.start_link(children, strategy: :one_for_one)

  Start as many workers as you like, on as many machines as you like: each job goes to
  one of them at a time. Two of them under one supervisor need different ids:
  `Supervisor.child_spec({FerricStore.Queue.Worker, opts}, id: :mailer_2)`.

  ## What the handler returns

  The handler gets the job, a map with text keys such as `"id"`, `"payload"` and
  `"attempts"`. It runs in a process of its own.

    * `{:error, reason}`, an exception or a crash - the job **fails for good**. Its error
      is the reason as `inspect/1` shows it, or `handler exception: …`. For another try
      later use `FerricStore.Workflow.Worker`, whose handlers can ask for it.
    * `{:release, opts}` - the job goes back with no attempt spent; the options are those
      of `FerricStore.Queue.release/3`.
    * anything else - the job is completed. **The value is thrown away.** To keep a result,
      store it in your handler, or use `FerricStore.Workflow.Worker` or
      `FerricStore.Queue.run_once/3`.

  ## Size the lease for the whole batch

  A worker claims `:batch_size` jobs at once and runs `:concurrency` of them at a time. The
  leases of all of them start with the claim, and nothing extends them. With the default
  values, 16 jobs one after the other under a lease of 30 seconds, each may take less than
  two seconds. If they take longer, the last ones run out, another worker does them again,
  and the first worker's completion is refused.

  So for slow jobs set a small `:batch_size`, or a long `:lease_ms` in
  `FerricStore.Queue.new/3`: more than `batch_size / concurrency` times the longest job.

  ## Pull and push

  A worker normally *pulls*: it asks for jobs, and when there are none it asks again after
  `:poll_interval`. Give `claim_opts: [block_ms: 5_000]` to let the server hold the question
  until a job comes; then work starts at once, with few requests. Such a worker needs a
  client of its own: other calls of the same client can be held up behind the waiting one.

  With *push* the server sends jobs over a connection of its own as they come. It needs
  `:target`, and `claim_opts: [payload: false, include_record: false]`, since pushed jobs
  come without payloads; read them with `FerricStore.Flow.get/3`. `mode: :auto` uses push
  when both are given and the server can do it, and pulls otherwise. When the server ends
  the subscription, the worker stops with `{:push_closed, reason}` and its supervisor
  starts it anew.


  ## Stopping

  > #### Drain a worker before you stop it {: .warning}
  >
  > A supervisor that stops a worker does not wait for its handlers: they are killed. The
  > jobs of the batch, also those that were already done, run again when their lease ends.
  > In push mode the connection stays open as well, and the server goes on sending it jobs
  > that nobody works on. Call `drain/2` first, for example from `c:Application.prep_stop/1`.

  ## Errors

  A failed claim is tried again after `:poll_interval`, also while the server is away. A
  completion that fails is sent again at the next turn. The worker stops with
  `{:claim_refused, error}` when the server does not know `:prefer_partitions`, which needs
  ferricstore2 0.2.12 or newer.

  ## Fields

  The struct is the state of the process, and is only of use in a debugger. `:queue`,
  `:handler`, `:target`, `:mode`, `:concurrency`, `:batch_size`, `:poll_interval`,
  `:claim_opts` and `:complete_opts` are the options of `start_link/1`. `:subscription` and
  `:receiver_task` are the processes of push mode, `:task_supervisor` runs the handlers,
  `:drained` is `true` after `drain/2`, and `:pending_complete` are finished jobs that the
  server does not know about yet.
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

  @doc """
  Starts a worker, linked to the calling process. Usually your supervisor calls it.

  ## Options

    * `:queue` - a `FerricStore.Queue`. Required.
    * `:handler` - a function that takes a job; see
      [What the handler returns](#module-what-the-handler-returns). Required.
    * `:concurrency` - how many handlers run at the same time, `1` unless given.
    * `:batch_size` - how many jobs to claim at once, `16` unless given. See
      [Size the lease for the whole batch](#module-size-the-lease-for-the-whole-batch).
    * `:poll_interval` - milliseconds between two claims when there was nothing to do,
      `50` unless given.
    * `:claim_opts` - more options for each claim, as in `FerricStore.Queue.claim/2`: for
      example `:block_ms`, or `partition_key: :any` for jobs that have a partition.
      `:prefer_partitions` may also be a function without arguments, which is asked before
      each claim; such a worker pulls.
    * `:complete_opts` - options for `FerricStore.Queue.complete_many/3`,
      `[return_ok_on_success: true]` unless given.
    * `:mode` - `:auto`, `:pull` or `:push`, `:auto` unless given. See
      [Pull and push](#module-pull-and-push).
    * `:target` - for push: the URL or the options of `FerricStore.start_link/1`.
    * `:initial_credits` - for push: how many jobs the server may send before the first
      ones are done, `64` unless given.

  Returns `{:ok, pid}`, or `{:error, reason}`, such as
  `{:invalid_option, :handler, value}`.

  ## Examples

      {:ok, _worker} =
        FerricStore.Queue.Worker.start_link(
          queue: queue,
          handler: &MyApp.Mailer.deliver/1,
          concurrency: 8,
          claim_opts: [block_ms: 5_000]
        )
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) when is_list(opts), do: GenServer.start_link(__MODULE__, opts)

  @doc """
  Stops a worker after the batch it is working on.

  It waits up to `timeout` milliseconds, `5_000` unless given. If the batch takes longer
  it returns all the same, and the worker stops when it is done. Always returns `:ok`,
  also for a worker that is gone.

  To hand back what is not done yet, use `drain/2` first.

  ## Examples

      :ok = FerricStore.Queue.Worker.stop(worker, 30_000)
  """
  @spec stop(pid(), timeout()) :: :ok
  def stop(worker, timeout \\ 5_000) when is_pid(worker) do
    GenServer.stop(worker, :normal, timeout)
  catch
    :exit, _reason -> :ok
  end

  @doc ~S"""
  Stops claiming, lets running handlers finish, and hands the other jobs back.

  Call it before the node goes down, so that another worker has the jobs at once and does
  not have to wait for their leases. Jobs whose handler has not started are released right
  away, with no attempt spent.

  The worker stays alive and idle, since its supervisor would restart it to claim again.
  Call it from `c:Application.prep_stop/1`, or before you terminate the child.

  ## Options

    * `:timeout` - how long running handlers may go on, in milliseconds or `:infinity`,
      `25_000` unless given. After that they get a `:shutdown`, and up to five seconds if
      they trap exits; then their jobs are released.
    * `:reason` - 1 to 64 bytes for the history of the jobs, `"drain"` unless given.

  Returns `{:ok, %{released: count, timed_out: boolean}}`. `:timed_out` is `true` when
  handlers were stopped. A job whose lease ran out is not counted. `{:error, reason}` comes
  after all the rest is done; the jobs it is about wait for their lease to end. That is so
  for every job on a server that cannot release, which is any before ferricstore2 0.2.11
  and FerricStore.

  In push mode a batch that the server claims at the moment of the drain is not sent any
  more, so its jobs wait for their lease too.

  ## Examples

      # In the module of your application.
      {:ok, %{released: released, timed_out: _}} =
        FerricStore.Queue.Worker.drain(worker, timeout: 20_000, reason: "deploy")

      IO.puts("handed back: #{released}")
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
