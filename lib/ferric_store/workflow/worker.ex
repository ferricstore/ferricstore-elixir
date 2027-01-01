defmodule FerricStore.Workflow.Worker do
  @moduledoc """
  Works on a workflow without end, as a process under your supervisor.

  You give it a function for each state. It claims the Flows that wait there, runs the
  function, and does what its answer says: complete, move on, try again later.

      handlers = %{
        "paid" => fn job -> {:transition, "packed", values: %{"items" => job["payload"]}} end,
        "packed" => fn job ->
          case MyApp.Shipping.start(job["id"]) do
            :ok -> :complete
            {:error, reason} -> {:retry, error: inspect(reason)}
          end
        end
      }

      children = [{FerricStore.Workflow.Worker, workflow: workflow, handlers: handlers}]
      Supervisor.start_link(children, strategy: :one_for_one)

  States without a function are left alone. That is how a Flow waits for a signal, for its
  children, or for a worker somewhere else.

  When a worker dies, any worker of the workflow may be given its Flow once the lease ends,
  whatever state it is in. This worker runs the function of **that** state. Without one it
  puts the Flow back, for a worker that has it.

  ## What a handler returns

  The handler gets the job, a map with text keys such as `"id"`, `"payload"`, `"run_state"`
  and `"attempts"`. It runs in a process of its own. It returns one of these; the lease of
  the job is filled in, and `opts` are the other options of the function named.

    * `:complete`, `{:complete, result}` or `{:complete, result, opts}` - the Flow is done;
      `FerricStore.Workflow.complete/3`.
    * `{:transition, state}` or `{:transition, state, opts}` - on to the next state, for any
      worker; `FerricStore.Workflow.transition/5`.
    * `{:retry, opts}` - try again later, with `error: reason`;
      `FerricStore.Workflow.retry/3`.
    * `{:fail, reason}` or `{:fail, reason, opts}` - failed for good;
      `FerricStore.Workflow.fail/3`.
    * `{:release, opts}` - back to its state with no attempt spent;
      `FerricStore.Workflow.release/3`.
    * `{:wait_for_children, children, opts}` - start others and wait for them;
      `FerricStore.Workflow.wait_for_children/4`.
    * `{:advance, state}` or `{:advance, state, opts}` - moves the Flow and keeps it leased,
      `FerricStore.Workflow.advance/3`. The worker does **not** go on with it: it waits for
      the lease to end. You nearly always want `:transition`.

  An exception, a crash or any other answer, `:ok` too, **fails the Flow for good**.
  Return `{:retry, opts}` for trouble that passes, and catch exceptions that mean the same.

  A handler that calls `FerricStore.Workflow.step/3` or `advance/3` itself holds new tokens
  that only it knows. It must also finish the Flow itself, with the job that it got back;
  what it returns is refused then and does no harm. The worker extends the new lease too,
  tracking a shorter per-job `:lease_ms` if the step set one (and retrying at that shorter
  interval after a transient failure until an extension succeeds).

  > #### The codec must be able to store the result {: .warning}
  >
  > `FerricStore.Codec.Raw`, the default, takes text, numbers and atoms. With
  > `{:complete, %{…}}` the Flow **fails**, with `what the handler returned cannot be stored`
  > as its error. Give the workflow `codec: FerricStore.Codec.JSON`, or another one that
  > fits. A reason for `:retry` that the codec does not take is stored as `inspect/1` prints
  > it; if another encoded option (such as `:payload`) still cannot be stored, the Flow
  > fails with the same error.

  ## The lease of a Flow

  For each state the worker claims `:batch_size` Flows at once and runs `:concurrency` of
  them at a time. It extends the leases of all of them (partitioned and unpartitioned
  alike), each third of the lease, until they are done. So a step may take as long as it
  takes, and the lease only says how soon others notice that a worker died: `:lease_ms` in
  `FerricStore.Workflow.new/3`, or in `:claim_opts`. Renewals stay within the client's
  admission concurrency limit, retry brief `:client_backpressure`, and stop as soon as each
  Flow settles or the batch ends.

  A worker that could not reach the server for the time of a lease may lose its Flows. It
  logs that. Those that it had not started it leaves to the worker that has them now; what a
  running handler returns is refused.

  With `lease_renewal: false` the leases end `:lease_ms` after the claim. Then that must be
  more than `batch_size / concurrency` times the longest step.

  ## Stopping

  A worker that its supervisor stops claims no more, hands the Flows that it has not started
  back, and lets running handlers finish for up to `:drain_timeout`. After that they get a
  `:shutdown`, and their Flows go back too. The child specification gives it the time for
  that.

  `drain/2` does the same at a moment that you choose, and says how many Flows went back. A
  worker also stops when the process that started it ends.

  ## Errors

  A failed claim is tried again after `:poll_interval`, also while the server is away, and
  logged when the reason is a new one. So is every Flow whose outcome the server refuses,
  since it is not the worker's any more. The worker stops with `{:claim_refused, error}` when
  the server refuses `:prefer_partitions` or `:prefer_states`.

  When a policy limits how many Flows may run, a claim for more than there are places is
  refused as a whole. The worker then asks for as many as may run, and for one.

  ## Fields

  The struct is the state of the process, and is only of use in a debugger. `:workflow`,
  `:handlers`, `:concurrency`, `:batch_size`, `:poll_interval` and `:claim_opts` are the
  options of `start_link/1`. `:states` are the keys of the handlers, `:lease_ms` is the lease
  that it extends, `nil` for none, `:shutdown` what it does when it is stopped,
  `:task_supervisor` runs the handlers, `:login_keeper` is the automatic temporary-login
  renewal process (`nil` when none applies), `:pool_keeper` is the optional worker-pool
  heartbeat keeper handle (`nil` when `:worker_pool` is not configured),
  `:on_login_expiring` is the optional callback invoked before draining at login expiry,
  and `:drained` is `true` after `drain/2`.
  """

  use GenServer

  alias FerricStore.{FailureFormatter, LoginExpiringEvent, Types, Workflow}
  alias FerricStore.Flow.{LeaseKeeper, LoginKeeper, PoolKeeper}
  alias FerricStore.Queue.{WorkerBatch, WorkerDrain}
  alias FerricStore.Workflow.{Outcome, WorkerPoll}

  @default_batch_size 16
  @default_poll_interval 50

  defstruct [
    :workflow,
    :handlers,
    :states,
    :task_supervisor,
    :login_keeper,
    :pool_keeper,
    :on_login_expiring,
    :concurrency,
    :batch_size,
    :poll_interval,
    :claim_opts,
    :lease_ms,
    :shutdown,
    drained: false
  ]

  @doc """
  Starts a worker, linked to the calling process. Usually your supervisor calls it.

  ## Options

    * `:workflow` - a `FerricStore.Workflow`. Required.
    * `:handlers` - a map of state to a function that takes a job; see
      [What a handler returns](#module-what-a-handler-returns). At least one. Required.
    * `:concurrency` - how many handlers run at the same time, `1` unless given.
    * `:batch_size` - how many Flows to claim at once for each state, `16` unless given.
    * `:poll_interval` - milliseconds until the next look when no state had work, `50`
      unless given.
    * `:claim_opts` - more options for each claim, as in `FerricStore.Workflow.claim/3`, such
      as `partition_key: :any` for Flows that have a partition. `:prefer_partitions` and
      `:prefer_states` may also be functions without arguments, which are asked before each
      claim. With `block_ms: 5_000` the server holds the question for up to five seconds when
      no state has work, and answers as soon as one has, so that work starts at once and an
      idle worker asks seldom. One claim waits for all states, up to 64 pairs of a state and a
      partition; a worker of more looks each `:poll_interval`.
    * `:worker_pool` - optional worker-pool heartbeat settings (requires `ferricstore2`
      `v0.2.18` or newer; off by default): `[pool: name, partition_keys: keys, ttl_ms: ms, worker: name]`.
      Omit `:worker` to generate a unique per-process pool member name (appending
      cryptographically random hex bytes) so separate BEAM VMs never collide; set `:worker`
      explicitly only when you want a fixed pool member name. Cannot be combined with
      explicit `:prefer_partitions` in `:claim_opts`. The worker sends an initial heartbeat
      on start (failing fast on older servers), renews every `div(ttl_ms, 3)`, adopts
      assigned partitions once settling completes (sliced to
      `min(16, div(64, max(1, length(prefer_states))))`), and sends `FLOW.WORKER_LEAVE`
      after finishing or releasing held Flows on stop/drain.
    * `:lease_renewal` - `false` lets the leases end `:lease_ms` after the claim, `true`
      unless given. See [The lease of a Flow](#module-the-lease-of-a-flow).
    * `:drain_timeout` - how long running handlers may go on when the worker is stopped by
      its supervisor, in milliseconds or `:infinity`, `25_000` unless given.
    * `:on_login_expiring` - optional one-arity function receiving a
      `FerricStore.LoginExpiringEvent` when the worker's temporary login reaches its
      maximum lifetime or is revoked and the worker begins draining.

  Returns `{:ok, pid}`, or `{:error, reason}`, such as
  `{:invalid_option, :handlers, value}`.

  ## Examples

      {:ok, _worker} =
        FerricStore.Workflow.Worker.start_link(
          workflow: workflow,
          handlers: %{"paid" => fn _job -> {:transition, "packed"} end},
          concurrency: 4,
          claim_opts: [partition_key: :any]
        )
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) when is_list(opts), do: GenServer.start_link(__MODULE__, opts)

  @doc false
  def child_spec(opts),
    do: opts |> super() |> Map.put(:shutdown, WorkerDrain.child_shutdown(opts))

  @doc """
  Stops a worker after the batch it is working on.

  It waits up to `timeout` milliseconds, `5_000` unless given. If the batch takes longer it
  returns all the same, and the worker stops when it is done. Always returns `:ok`, also for
  a worker that is gone. To hand back what is not done yet, use `drain/2` first.

  ## Examples

      :ok = FerricStore.Workflow.Worker.stop(worker, 30_000)
  """
  @spec stop(pid(), timeout()) :: :ok
  def stop(worker, timeout \\ 5_000) when is_pid(worker) do
    GenServer.stop(worker, :normal, timeout)
  catch
    :exit, _reason -> :ok
  end

  @doc ~S"""
  Stops claiming, lets running handlers finish, and hands the other Flows back.

  Another worker then has them at once. The options and what it returns are those of
  `FerricStore.Queue.Worker.drain/2`. A worker that its supervisor stops does the same by
  itself.

  A handler that moved its Flow on itself, with `FerricStore.Workflow.advance/3` or
  `step/3`, holds a lease that the worker does not know. If the drain stops it, its Flow
  waits for that lease to end.

  ## Examples

      {:ok, %{released: released, timed_out: _}} =
        FerricStore.Workflow.Worker.drain(worker, timeout: 20_000, reason: "deploy")

      IO.puts("handed back: #{released}")
  """
  @spec drain(pid(), keyword()) ::
          {:ok, %{released: non_neg_integer(), timed_out: boolean()}} | {:error, term()}
  def drain(worker, opts \\ []) when is_pid(worker) and is_list(opts),
    do: WorkerDrain.request(worker, opts)

  @impl true
  def init(opts) do
    with {:ok, %Workflow{} = workflow} <- require_workflow(Keyword.get(opts, :workflow)),
         {:ok, handlers} <- require_handlers(Keyword.get(opts, :handlers)),
         {:ok, on_login_expiring} <-
           validate_on_login_expiring(Keyword.get(opts, :on_login_expiring)),
         {:ok, concurrency} <- WorkerBatch.concurrency(opts),
         {:ok, drain_timeout} <- WorkerDrain.shutdown_timeout(opts),
         claim_opts = Keyword.get(opts, :claim_opts, []),
         {:ok, supervisor} <- Task.Supervisor.start_link(),
         {:ok, login_keeper} <- LoginKeeper.maybe_start_link(workflow.client, self()),
         {:ok, pool_keeper} <-
           PoolKeeper.maybe_start_link(workflow.client, self(), workflow.worker, claim_opts, opts) do
      state = %__MODULE__{
        workflow: workflow,
        handlers: handlers,
        states: Map.keys(handlers),
        task_supervisor: supervisor,
        login_keeper: login_keeper,
        pool_keeper: pool_keeper,
        on_login_expiring: on_login_expiring,
        concurrency: concurrency,
        batch_size: Keyword.get(opts, :batch_size, @default_batch_size),
        poll_interval: Keyword.get(opts, :poll_interval, @default_poll_interval),
        claim_opts: claim_opts,
        lease_ms: LeaseKeeper.lease_ms(opts, claim_opts, workflow.lease_ms),
        shutdown: WorkerDrain.shutdown_plan(drain_timeout)
      }

      send(self(), :poll)
      {:ok, state}
    end
  end

  @impl true
  def handle_info({:ferricstore_worker_drain, request}, state),
    do: {:noreply, finish_drain(state, WorkerDrain.accept(request))}

  def handle_info(
        {:ferricstore_login_expiring, %LoginExpiringEvent{} = event},
        %{drained: true} = state
      ) do
    LoginKeeper.invoke_callback(state.on_login_expiring, event)
    {:stop, :normal, state}
  end

  def handle_info({:ferricstore_login_expiring, %LoginExpiringEvent{} = event}, state) do
    state = finish_drain(state, WorkerDrain.login_expiring(state.shutdown, event))
    {:stop, :normal, state}
  end

  def handle_info(:poll, %{drained: false} = state) do
    case poll_states(state) do
      {:drained, drain} ->
        finish_or_stop_drain(state, drain)

      {:refused, error} ->
        {:stop, {:claim_refused, error}, state}

      worked? ->
        Process.send_after(self(), :poll, if(worked?, do: 0, else: state.poll_interval))
        {:noreply, state}
    end
  end

  # That of the parent goes to `terminate/2`, not here.
  def handle_info({:EXIT, _linked, reason}, state) when reason != :normal,
    do: {:stop, reason, state}

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    LoginKeeper.stop(state.login_keeper)
    PoolKeeper.leave_and_stop(state.pool_keeper)
    :ok
  end

  defp finish_or_stop_drain(state, drain) do
    next_state = finish_drain(state, drain)

    if WorkerDrain.stop_on_login_expiring?(drain),
      do: {:stop, :normal, next_state},
      else: {:noreply, next_state}
  end

  defp finish_drain(state, drain) do
    drain = WorkerDrain.notify_login_expiring(drain, state.on_login_expiring)
    PoolKeeper.leave_and_stop(state.pool_keeper)
    WorkerDrain.reply(drain)
    %{state | pool_keeper: nil, drained: true}
  end

  # A drain ends the round where it is.
  defp poll_states(state) do
    state
    |> WorkerPoll.claims()
    |> Enum.reduce_while(false, fn
      # Only a round without work waits for some.
      {:all, _claim}, true ->
        {:halt, true}

      {asked, claim}, worked? ->
        with nil <- WorkerDrain.pending(state.shutdown),
             {claimed?, nil} <- work_on(claim.(), asked, state) do
          {:cont, worked? or claimed?}
        else
          {:refused, error} -> {:halt, {:refused, error}}
          {_claimed?, drain} -> {:halt, {:drained, drain}}
          drain -> {:halt, {:drained, drain}}
        end
    end)
  end

  defp work_on([], _asked, _state), do: {false, nil}
  defp work_on({:refused, _error} = refused, _asked, _state), do: refused

  defp work_on(jobs, asked, state) do
    LoginKeeper.observe_claim(state.login_keeper, jobs, claim_lease_ms(state))
    {_results, drain} = WorkerBatch.run(jobs, plan(state, asked))
    {true, drain}
  end

  defp claim_lease_ms(state),
    do: Keyword.get(state.claim_opts, :lease_ms) || state.workflow.lease_ms

  defp plan(%{workflow: workflow} = state, asked) do
    %{
      client: workflow.client,
      concurrency: state.concurrency,
      supervisor: state.task_supervisor,
      lease_ms: state.lease_ms,
      shutdown: state.shutdown,
      on_login_expiring: state.on_login_expiring,
      handle: &handle(state.handlers, asked, &1),
      settle: &Outcome.apply(workflow, &1, &2),
      exit: &Outcome.fail(workflow, &1, "handler exit: #{inspect(&2)}"),
      take_back: fn -> [] end
    }
  end

  # A claim for one state also brings Flows whose lease ran out in any other, so the
  # state that the Flow is in decides. Without a handler here it goes back there via
  # transition to preserve the workflow state cleanly.
  defp handle(handlers, asked, job) do
    case own_state(Types.get(job, :run_state), asked) do
      nil -> {:release, []}
      state when is_map_key(handlers, state) -> invoke_handler(Map.fetch!(handlers, state), job)
      state -> {:transition, state}
    end
  end

  defp own_state(state, asked) when state in [nil, ""] or asked == "running" do
    if is_binary(asked), do: asked
  end

  defp own_state(state, _asked) when is_binary(state), do: state
  defp own_state(_state, asked) when is_binary(asked), do: asked
  defp own_state(_state, _asked), do: nil

  defp invoke_handler(handler, job) do
    handler.(job)
  rescue
    exception ->
      {:fail, "handler exception: " <> FailureFormatter.exception_message(exception, "error")}
  catch
    kind, reason ->
      {:fail, "handler #{kind}: " <> FailureFormatter.inspect_term(reason)}
  end

  defp require_workflow(%Workflow{} = wf), do: {:ok, wf}
  defp require_workflow(other), do: {:error, {:invalid_option, :workflow, other}}

  defp require_handlers(handlers) when is_map(handlers) and map_size(handlers) > 0 do
    valid? =
      Enum.all?(handlers, fn {state, fun} ->
        is_binary(state) and state != "" and is_function(fun, 1)
      end)

    if valid?, do: {:ok, handlers}, else: {:error, {:invalid_option, :handlers, handlers}}
  end

  defp require_handlers(other), do: {:error, {:invalid_option, :handlers, other}}

  defp validate_on_login_expiring(nil), do: {:ok, nil}
  defp validate_on_login_expiring(fun) when is_function(fun, 1), do: {:ok, fun}

  defp validate_on_login_expiring(other),
    do: {:error, {:invalid_option, :on_login_expiring, other}}
end
