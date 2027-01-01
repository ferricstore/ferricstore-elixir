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
      is the reason, as `inspect/1` shows it if it is not a text, or `handler exception: …`.
      For another try later use `FerricStore.Workflow.Worker`, whose handlers can ask for it.
    * `{:release, opts}` - the job goes back with no attempt spent; the options are those
      of `FerricStore.Queue.release/3`.
    * anything else - the job is completed. **The value is thrown away.** To keep a result,
      store it in your handler, or use `FerricStore.Workflow.Worker` or
      `FerricStore.Queue.run_once/3`.

  ## The lease of a job

  A worker claims `:batch_size` jobs at once and runs `:concurrency` of them at a time. It
  extends the leases of all of them (partitioned and unpartitioned alike), also of those
  that wait for their turn, each third of the lease, until they are done. So a job may take
  as long as it takes, and the lease only says how soon others notice that a worker died:
  `:lease_ms` in `FerricStore.Queue.new/3`, or in `:claim_opts`. Renewals stay within the
  client's admission concurrency limit, retry brief `:client_backpressure`, and stop as
  soon as each job settles or the batch ends.

  A worker that could not reach the server for the time of a lease may lose its jobs. It
  logs that. Those that it had not started it leaves to the worker that has them now; one
  that is running goes on, and its completion is refused.

  With `lease_renewal: false` the leases end `:lease_ms` after the claim. Then that must be
  more than `batch_size / concurrency` times the longest job.

  ## Pull and push

  A worker normally *pulls*: it asks for jobs, and when there are none it asks again after
  `:poll_interval`. Give `claim_opts: [block_ms: 5_000]` to let the server hold the question
  until a job comes; then work starts at once, with few requests.

  With *push* the server sends jobs over a connection of its own as they come. It needs
  `:target`, and `claim_opts: [payload: false, include_record: false]`, since pushed jobs
  come without payloads; read them with `FerricStore.Flow.get/3`. `mode: :auto` uses push
  when both are given and the server can do it, and pulls otherwise. When the server ends
  the subscription, the worker stops with `{:push_closed, reason}` and its supervisor
  starts it anew.

  ## Stopping

  A worker that its supervisor stops claims no more, hands the jobs that it has not started
  back, and lets running handlers finish for up to `:drain_timeout`. After that they get a
  `:shutdown`, and their jobs go back too. The child specification gives it the time for
  that.

  `drain/2` does the same at a moment that you choose, and says how many jobs went back. A
  worker also stops when the process that started it ends.

  ## Errors

  A failed claim is tried again after `:poll_interval`, also while the server is away, and
  logged when the reason is a new one. A completion that fails is sent again at the next
  turn; one that the server refuses, since the job is not the worker's any more, is logged.
  The worker stops with `{:claim_refused, error}` when the server refuses
  `:prefer_partitions` or `:prefer_states`.

  When a policy limits how many jobs may run, a claim for more than there are places is
  refused as a whole. The worker then asks for as many as may run, and for one.

  ## Fields

  The struct is the state of the process, and is only of use in a debugger. `:queue`,
  `:handler`, `:target`, `:mode`, `:concurrency`, `:batch_size`, `:poll_interval`,
  `:claim_opts` and `:complete_opts` are the options of `start_link/1`. `:lease_ms` is the
  lease that it extends, `nil` for none, and `:shutdown` what it does when it is stopped.
  `:subscription` and `:receiver_task` are the processes of push mode, `:push_preference`
  tracks the active push subscription's preferred partitions and states,
  `:push_resubscribe_warned` records whether a consecutive push resubscribe failure streak has
  already been logged, `:task_supervisor` runs the handlers, `:login_keeper` is the automatic
  temporary-login renewal process (`nil` when none applies), `:pool_keeper` is the optional
  worker-pool heartbeat keeper handle (`nil` when `:worker_pool` is not configured),
  `:on_login_expiring` is the optional callback invoked before draining at login expiry,
  `:drained` is `true` after `drain/2`, and `:pending_complete` are finished jobs that the
  server does not know about yet.
  """

  use GenServer

  alias FerricStore.Flow.{LeaseKeeper, LoginKeeper, PoolKeeper, PushSubscription}
  alias FerricStore.{LoginExpiringEvent, Queue}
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
    :push_preference,
    :task_supervisor,
    :login_keeper,
    :pool_keeper,
    :on_login_expiring,
    :concurrency,
    :batch_size,
    :poll_interval,
    :claim_opts,
    :complete_opts,
    :lease_ms,
    :shutdown,
    push_resubscribe_warned: false,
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
    * `:batch_size` - how many jobs to claim at once, `16` unless given.
    * `:poll_interval` - milliseconds between two claims when there was nothing to do,
      `50` unless given.
    * `:claim_opts` - more options for each claim, as in `FerricStore.Queue.claim/2`: for
      example `:block_ms`, or `partition_key: :any` for jobs that have a partition.
      `:prefer_partitions` and `:prefer_states` may also be functions without arguments,
      which are asked before each claim; without `:worker_pool`, such a worker pulls.
    * `:worker_pool` - optional worker-pool heartbeat settings (requires `ferricstore2`
      `v0.2.18` or newer; off by default): `[pool: name, partition_keys: keys, ttl_ms: ms, worker: name]`.
      Omit `:worker` to generate a unique per-process pool member name (appending
      cryptographically random hex bytes) so separate BEAM VMs never collide; set `:worker`
      explicitly only when you want a fixed pool member name. Cannot be combined with
      explicit `:prefer_partitions` in `:claim_opts`. The worker sends an initial heartbeat
      on start (failing fast on older servers), renews every `div(ttl_ms, 3)`, adopts
      assigned partitions sliced to `min(16, div(64, max(1, length(prefer_states))))`,
      resubscribes push mode with `0` initial credits on the replacement while draining the
      previous subscription's remaining credits (up to that many Flows may still arrive under
      the previous preference, without overfilling or leaking leased Flows; refused switches
      retry on subsequent heartbeats), and sends `FLOW.WORKER_LEAVE` after finishing or
      releasing held jobs on stop/drain.
    * `:complete_opts` - options for `FerricStore.Queue.complete_many/3`,
      `[return_ok_on_success: true]` unless given.
    * `:lease_renewal` - `false` lets the leases end `:lease_ms` after the claim, `true`
      unless given. See [The lease of a job](#module-the-lease-of-a-job).
    * `:drain_timeout` - how long running handlers may go on when the worker is stopped by
      its supervisor, in milliseconds or `:infinity`, `25_000` unless given.
    * `:mode` - `:auto`, `:pull` or `:push`, `:auto` unless given. See
      [Pull and push](#module-pull-and-push).
    * `:target` - for push: the URL or the options of `FerricStore.start_link/1`.
    * `:initial_credits` - for push: how many jobs the server may send before the first
      ones are done, `64` unless given.
    * `:on_login_expiring` - optional one-arity function receiving a
      `FerricStore.LoginExpiringEvent` when the worker's temporary login reaches its
      maximum lifetime or is revoked and the worker begins draining.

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

  @doc false
  def child_spec(opts),
    do: opts |> super() |> Map.put(:shutdown, WorkerDrain.child_shutdown(opts))

  @doc """
  Stops a worker after the batch it is working on.

  It waits up to `timeout` milliseconds, `5_000` unless given. If the batch takes longer
  it returns all the same, and the worker stops when it is done. Always returns `:ok`,
  also for a worker that is gone.

  To hand back what is not done yet, use `drain/2` first, or stop its supervisor.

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

  The worker stays alive and idle, since its supervisor would restart it to claim again. A
  worker that its supervisor stops does the same by itself, so call this one to stop work
  earlier, or to learn how much is left.

  ## Options

    * `:timeout` - how long running handlers may go on, in milliseconds or `:infinity`,
      `25_000` unless given. After that they get a `:shutdown`, and up to five seconds if
      they trap exits; then their jobs are released.
    * `:reason` - 1 to 64 bytes for the history of the jobs, `"drain"` unless given.

  Returns `{:ok, %{released: count, timed_out: boolean}}`. `:timed_out` is `true` when
  handlers were stopped. A job whose lease ran out is not counted. `{:error, reason}` comes
  after all the rest is done; any jobs that could not be released wait for their lease to end.

  A worker that waits at the server with `:block_ms` hears of the drain when that wait ends,
  so this may take that much longer.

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
         {:ok, on_login_expiring} <-
           validate_on_login_expiring(Keyword.get(opts, :on_login_expiring)),
         {:ok, concurrency} <- WorkerBatch.concurrency(opts),
         {:ok, drain_timeout} <- WorkerDrain.shutdown_timeout(opts),
         claim_opts = Keyword.get(opts, :claim_opts, []),
         {:ok, pool_keeper} <-
           PoolKeeper.maybe_start_link(queue.client, self(), queue.worker, claim_opts, opts) do
      state = %__MODULE__{
        queue: queue,
        handler: handler,
        on_login_expiring: on_login_expiring,
        target: Keyword.get(opts, :target),
        mode: Keyword.get(opts, :mode, :auto),
        concurrency: concurrency,
        batch_size: Keyword.get(opts, :batch_size, @default_batch_size),
        poll_interval: Keyword.get(opts, :poll_interval, @default_poll_interval),
        claim_opts: claim_opts,
        complete_opts: Keyword.get(opts, :complete_opts, return_ok_on_success: true),
        lease_ms: LeaseKeeper.lease_ms(opts, claim_opts, queue.lease_ms),
        pool_keeper: pool_keeper,
        shutdown: WorkerDrain.shutdown_plan(drain_timeout)
      }

      start_runtime(state, opts)
    end
  end

  defp start_runtime(state, opts) do
    with {:ok, started} <-
           WorkerPush.start(state, Keyword.get(opts, :initial_credits, @default_initial_credits)),
         {:ok, supervisor} <- Task.Supervisor.start_link(),
         {:ok, login_keeper} <- LoginKeeper.maybe_start_link(state.queue.client, self()) do
      {:ok, %{started | task_supervisor: supervisor, login_keeper: login_keeper}}
    else
      {:error, _reason} = error ->
        PoolKeeper.leave_and_stop(state.pool_keeper)
        error
    end
  end

  @impl true
  def handle_info({:ferricstore_worker_drain, request}, state),
    do: {:noreply, drain_idle(state, WorkerDrain.accept(request))}

  def handle_info(
        {:ferricstore_login_expiring, %LoginExpiringEvent{} = event},
        %{drained: true} = state
      ) do
    LoginKeeper.invoke_callback(state.on_login_expiring, event)
    {:stop, :normal, state}
  end

  def handle_info({:ferricstore_login_expiring, %LoginExpiringEvent{} = event}, state) do
    state = drain_idle(state, WorkerDrain.login_expiring(state.shutdown, event))
    {:stop, :normal, state}
  end

  # That of the parent goes to `terminate/2`, not here.
  def handle_info({:EXIT, _linked, reason}, state) when reason != :normal,
    do: {:stop, reason, state}

  def handle_info(_message, %{drained: true} = state), do: {:noreply, state}

  def handle_info(:poll, state) do
    # A drain that waits behind this message must not see one more claim.
    case WorkerDrain.pending(state.shutdown) do
      nil ->
        poll(state)

      drain ->
        finish_or_stop_drain(state, WorkerJobs.drain_idle(state, drain), state.pending_complete)
    end
  end

  def handle_info({:push_batch, jobs}, %{subscription: sub} = state) when is_pid(sub) do
    LoginKeeper.observe_claim(state.login_keeper, jobs, claim_lease_ms(state))

    case WorkerJobs.run(%{state | receiver_task: nil}, jobs) do
      {completed, nil} ->
        if completed != [], do: WorkerJobs.complete(state, completed)

        _ = PushSubscription.grant_credits(sub, length(jobs), no_reply: true)
        {:noreply, %{state | receiver_task: WorkerPush.receive_next(sub)}}

      {completed, drain} ->
        finish_or_stop_drain(state, drain, completed)
    end
  end

  def handle_info({:ferricstore_pool_assignment, _assigned}, state),
    do: {:noreply, WorkerPush.maybe_resubscribe(state)}

  def handle_info({:ferricstore_push_resubscribe, sub, outcome}, %{subscription: sub} = state),
    do: {:noreply, WorkerPush.handle_deferred_result(state, outcome)}

  def handle_info({:push_closed, reason}, state),
    do: {:stop, {:push_closed, reason}, %{state | subscription: nil, receiver_task: nil}}

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    LoginKeeper.stop(state.login_keeper)

    # The server goes on to send jobs until the subscription ends.
    if is_pid(state.subscription),
      do: WorkerJobs.drain_idle(state, WorkerDrain.shutdown(state.shutdown, nil))

    if state.pending_complete != [], do: WorkerJobs.complete(state, state.pending_complete)
    PoolKeeper.leave_and_stop(state.pool_keeper)

    :ok
  end

  defp poll(state) do
    case WorkerPull.run(state) do
      {:claimed, jobs, pending} ->
        LoginKeeper.observe_claim(state.login_keeper, jobs, claim_lease_ms(state))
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
    do: finish_or_stop_drain(state, drain, completed)

  defp drain_idle(state, drain),
    do: finish_drain(state, WorkerJobs.drain_idle(state, drain), state.pending_complete)

  defp finish_or_stop_drain(state, drain, completed) do
    next_state = finish_drain(state, drain, completed)

    if WorkerDrain.stop_on_login_expiring?(drain),
      do: {:stop, :normal, next_state},
      else: {:noreply, next_state}
  end

  defp finish_drain(state, drain, completed) do
    drain = WorkerDrain.notify_login_expiring(drain, state.on_login_expiring)
    {drain, pending} = WorkerJobs.complete_drained(state, drain, completed)
    PoolKeeper.leave_and_stop(state.pool_keeper)
    WorkerDrain.reply(drain)

    %{
      state
      | subscription: nil,
        receiver_task: nil,
        pool_keeper: nil,
        drained: true,
        pending_complete: pending
    }
  end

  defp claim_lease_ms(state), do: Keyword.get(state.claim_opts, :lease_ms) || state.queue.lease_ms

  defp require_queue(%Queue{} = queue), do: {:ok, queue}
  defp require_queue(other), do: {:error, {:invalid_option, :queue, other}}
  defp require_handler(fun) when is_function(fun, 1), do: {:ok, fun}
  defp require_handler(other), do: {:error, {:invalid_option, :handler, other}}
  defp validate_on_login_expiring(nil), do: {:ok, nil}
  defp validate_on_login_expiring(fun) when is_function(fun, 1), do: {:ok, fun}

  defp validate_on_login_expiring(other),
    do: {:error, {:invalid_option, :on_login_expiring, other}}
end
