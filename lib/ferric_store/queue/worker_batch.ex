defmodule FerricStore.Queue.WorkerBatch do
  @moduledoc false

  # Runs one claimed batch for a worker, at most `concurrency` handlers at a
  # time, each in a process of its own, and answers a drain that comes
  # meanwhile.
  #
  # The worker's process decides who settles a job. A handler that returned
  # asks before it settles its job, so at a drain's deadline a job is either
  # settled by its handler or released, never both.

  alias FerricStore.Flow.LeaseKeeper
  alias FerricStore.LoginExpiringEvent
  alias FerricStore.Queue.WorkerDrain

  # What a handler that traps exits has to clean up in, as under a supervisor.
  @shutdown_ms 5_000

  @typedoc """
  - `handle` runs the handler in the job's process.
  - `settle`, if any, settles the job there with what `handle` returned.
  - `exit` gives the result of a job whose process died.
  - `take_back` ends the worker's subscription, if it has one, and returns the
    jobs it was sent but did not start.
  - `lease_ms` is the lease to keep up while the batch runs, if any.
  - `shutdown` is what a supervisor that ends the worker starts: a drain.
  """
  @type plan :: %{
          required(:client) => pid(),
          required(:concurrency) => pos_integer(),
          required(:handle) => (map() -> term()),
          required(:settle) => (map(), term() -> term()) | nil,
          required(:exit) => (map(), term() -> term()),
          required(:take_back) => (-> [map()]),
          optional(:supervisor) => pid() | nil,
          optional(:lease_ms) => pos_integer() | nil,
          optional(:shutdown) => WorkerDrain.shutdown() | nil,
          optional(:on_login_expiring) => (LoginExpiringEvent.t() -> any()) | nil
        }

  @spec concurrency(keyword()) :: {:ok, pos_integer()} | {:error, term()}
  def concurrency(opts) do
    case Keyword.get(opts, :concurrency, 1) do
      value when is_integer(value) and value > 0 -> {:ok, value}
      value -> {:error, {:invalid_option, :concurrency, value}}
    end
  end

  @doc """
  Runs `jobs` and returns the results in their order, and the drain that came, if
  any. A job whose lease was lost before it started has no result.
  """
  @spec run([map()], plan()) :: {[term()], WorkerDrain.t() | nil}
  def run(jobs, %{supervisor: supervisor} = plan) when is_pid(supervisor),
    do: do_run(jobs, plan, supervisor)

  def run(jobs, plan) do
    {:ok, supervisor} = Task.Supervisor.start_link()

    try do
      do_run(jobs, plan, supervisor)
    after
      Supervisor.stop(supervisor)
    end
  end

  defp do_run(jobs, plan, supervisor) do
    plan = Map.merge(%{lease_ms: nil, shutdown: nil}, plan)
    leases = LeaseKeeper.hold(jobs, plan.client, plan.lease_ms)

    state =
      loop(%{
        plan: plan,
        leases: leases,
        supervisor: supervisor,
        waiting: Enum.with_index(jobs),
        running: %{},
        pids: %{},
        results: [],
        drain: nil,
        expired: false
      })

    LeaseKeeper.release(leases)
    {state.results |> Enum.sort_by(&elem(&1, 0)) |> Enum.map(&elem(&1, 1)), state.drain}
  end

  @doc "Drains a worker that runs no batch."
  @spec drain_idle(WorkerDrain.t(), plan()) :: WorkerDrain.t()
  def drain_idle(drain, plan), do: WorkerDrain.hand_back(drain, plan.client, plan.take_back.())

  defp loop(state) do
    case state |> accept_drain() |> start_waiting() do
      %{waiting: [], running: running} = state when map_size(running) == 0 -> state
      state -> state |> await() |> loop()
    end
  end

  defp accept_drain(%{drain: nil} = state) do
    case WorkerDrain.pending(state.plan.shutdown) do
      nil -> state
      drain -> begin_drain(state, drain)
    end
  end

  defp accept_drain(state), do: state

  # The subscription ends first: its credits would bring released jobs back.
  defp begin_drain(%{plan: plan} = state, drain) do
    taken = plan.take_back.()

    waiting =
      for {job, index} <- state.waiting do
        LeaseKeeper.settled(state.leases, index)
        job
      end

    drain =
      drain
      |> WorkerDrain.hand_back(plan.client, waiting ++ taken)
      |> WorkerDrain.notify_login_expiring(Map.get(plan, :on_login_expiring))

    %{state | waiting: [], drain: drain}
  end

  defp start_waiting(%{waiting: [{job, index} | waiting], running: running, plan: plan} = state)
       when map_size(running) < plan.concurrency do
    if LeaseKeeper.lost?(state.leases, index),
      do: start_waiting(%{state | waiting: waiting}),
      else: %{state | waiting: waiting} |> start(job, index) |> start_waiting()
  end

  defp start_waiting(state), do: state

  defp start(%{plan: plan, leases: leases} = state, job, index) do
    worker = self()

    task =
      Task.Supervisor.async_nolink(state.supervisor, fn ->
        LeaseKeeper.carry(leases, index, job)
        work(plan, worker, job)
      end)

    started = %{pid: task.pid, job: job, index: index, settling: false}
    running = Map.put(state.running, task.ref, started)
    %{state | running: running, pids: Map.put(state.pids, task.pid, task.ref)}
  end

  defp work(%{settle: nil} = plan, _worker, job), do: plan.handle.(job)

  defp work(plan, worker, job) do
    outcome = plan.handle.(job)
    send(worker, {:ferricstore_job_handled, self()})

    receive do
      {:ferricstore_settle_job, ^worker} -> plan.settle.(job, outcome)
      {:EXIT, ^worker, reason} -> exit(reason)
    end
  end

  defp await(%{running: running, plan: plan} = state) do
    parent = WorkerDrain.parent(plan.shutdown)

    receive do
      {:EXIT, ^parent, _reason} = ended when is_nil(state.drain) ->
        begin_drain(state, WorkerDrain.shutdown(plan.shutdown, ended))

      {:ferricstore_worker_drain, request} when is_nil(state.drain) ->
        begin_drain(state, WorkerDrain.accept(request))

      {:ferricstore_login_expiring, %LoginExpiringEvent{} = event} when is_nil(state.drain) ->
        begin_drain(state, WorkerDrain.login_expiring(plan.shutdown, event))

      {:ferricstore_job_handled, pid} ->
        let_settle(state, pid)

      {ref, result} when is_map_key(running, ref) ->
        Process.demonitor(ref, [:flush])
        finish(state, ref, fn _job -> result end)

      {:DOWN, ref, :process, _pid, reason} when is_map_key(running, ref) ->
        finish(state, ref, &state.plan.exit.(&1, reason))
    after
      wait_ms(state) -> expire(state)
    end
  end

  defp wait_ms(%{drain: nil}), do: :infinity
  defp wait_ms(%{expired: true}), do: :infinity
  defp wait_ms(%{drain: drain}), do: WorkerDrain.remaining_ms(drain)

  defp let_settle(state, pid) do
    case Map.fetch(state.pids, pid) do
      {:ok, ref} ->
        send(pid, {:ferricstore_settle_job, self()})
        put_in(state.running[ref].settling, true)

      :error ->
        state
    end
  end

  defp finish(state, ref, result) do
    {%{pid: pid, job: job, index: index}, running} = Map.pop!(state.running, ref)
    pids = Map.delete(state.pids, pid)
    result = result.(job)
    # Without a `settle` the worker settles the jobs together, after the batch.
    if state.plan.settle, do: LeaseKeeper.settled(state.leases, index)
    %{state | running: running, pids: pids, results: [{index, result} | state.results]}
  end

  # The deadline: handlers that still run are stopped, then their jobs are
  # released. Jobs being settled are let finish.
  defp expire(state) do
    {settling, stuck} = Map.split_with(state.running, fn {_ref, job} -> job.settling end)
    stop_handlers(stuck)
    Enum.each(stuck, fn {_ref, job} -> LeaseKeeper.settled(state.leases, job.index) end)
    jobs = stuck |> Map.values() |> Enum.sort_by(& &1.index) |> Enum.map(& &1.job)
    pids = Map.drop(state.pids, Enum.map(stuck, &elem(&1, 1).pid))
    drain = %{WorkerDrain.hand_back(state.drain, state.plan.client, jobs) | timed_out: jobs != []}
    %{state | running: settling, pids: pids, drain: drain, expired: true}
  end

  defp stop_handlers(stuck) do
    Enum.each(stuck, fn {_ref, %{pid: pid}} -> Process.exit(pid, :shutdown) end)
    deadline = System.monotonic_time(:millisecond) + @shutdown_ms

    Enum.each(stuck, fn {ref, %{pid: pid}} ->
      receive do
        {:DOWN, ^ref, :process, _pid, _reason} -> :ok
        {:ferricstore_job_handled, ^pid} -> kill(ref, pid)
      after
        max(deadline - System.monotonic_time(:millisecond), 0) -> kill(ref, pid)
      end
    end)
  end

  defp kill(ref, pid) do
    Process.exit(pid, :kill)

    receive do
      {:DOWN, ^ref, :process, _pid, _reason} -> :ok
    end
  end
end
