defmodule FerricStore.Workflow.Worker do
  @moduledoc """
  Supervised OTP workflow worker dispatching claimed jobs by `run_state` to
  registered handlers.

  Handlers return one of:
  - `:complete` | `{:complete, result}` | `{:complete, result, opts}`
  - `{:transition, to_state}` | `{:transition, to_state, opts}`
  - `{:advance, to_state}` | `{:advance, to_state, opts}`
  - `{:retry, opts}`
  - `{:release, opts}`, which hands the job back with no attempt spent
  - `{:fail, reason}` | `{:fail, reason, opts}`
  - `{:wait_for_children, children, opts}`

  `:prefer_partitions` in `:claim_opts` works as in `FerricStore.Queue.Worker`:
  a list, or a function that is asked before each claim. A claim refused for
  what it prefers stops the worker with `{:claim_refused, error}`.
  """

  use GenServer

  alias FerricStore.{FailureFormatter, Workflow}
  alias FerricStore.Flow.ClaimPreference
  alias FerricStore.Queue.{WorkerBatch, WorkerDrain}
  alias FerricStore.Workflow.Outcome

  @default_batch_size 16
  @default_poll_interval 50

  defstruct [
    :workflow,
    :handlers,
    :states,
    :task_supervisor,
    :concurrency,
    :batch_size,
    :poll_interval,
    :claim_opts,
    drained: false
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
  Stops the worker's claims and hands back the jobs it does not finish. Options
  and results are those of `FerricStore.Queue.Worker.drain/2`.

  A handler that moved its job on itself, with `FerricStore.Workflow.advance/3`
  or `step/3`, holds a lease the worker does not know. If the drain stops it,
  its job waits for that lease to end.
  """
  @spec drain(pid(), keyword()) ::
          {:ok, %{released: non_neg_integer(), timed_out: boolean()}} | {:error, term()}
  def drain(worker, opts \\ []) when is_pid(worker) and is_list(opts),
    do: WorkerDrain.request(worker, opts)

  @impl true
  def init(opts) do
    with {:ok, %Workflow{} = workflow} <- require_workflow(Keyword.get(opts, :workflow)),
         {:ok, handlers} <- require_handlers(Keyword.get(opts, :handlers)),
         {:ok, concurrency} <- WorkerBatch.concurrency(opts),
         {:ok, supervisor} <- Task.Supervisor.start_link() do
      state = %__MODULE__{
        workflow: workflow,
        handlers: handlers,
        states: Map.keys(handlers),
        task_supervisor: supervisor,
        concurrency: concurrency,
        batch_size: Keyword.get(opts, :batch_size, @default_batch_size),
        poll_interval: Keyword.get(opts, :poll_interval, @default_poll_interval),
        claim_opts: Keyword.get(opts, :claim_opts, [])
      }

      send(self(), :poll)
      {:ok, state}
    end
  end

  @impl true
  def handle_info({:ferricstore_worker_drain, request}, state),
    do: {:noreply, finish_drain(state, WorkerDrain.accept(request))}

  def handle_info(:poll, %{drained: false} = state) do
    case poll_states(state) do
      {:drained, drain} ->
        {:noreply, finish_drain(state, drain)}

      {:refused, error} ->
        {:stop, {:claim_refused, error}, state}

      worked? ->
        Process.send_after(self(), :poll, if(worked?, do: 0, else: state.poll_interval))
        {:noreply, state}
    end
  end

  def handle_info(_message, state), do: {:noreply, state}

  defp finish_drain(state, drain) do
    WorkerDrain.reply(drain)
    %{state | drained: true}
  end

  # Every state is claimed each cycle, so a busy state cannot starve the rest.
  # A drain ends the cycle where it is.
  defp poll_states(state) do
    Enum.reduce_while(state.states, false, fn flow_state, worked? ->
      with nil <- WorkerDrain.pending(),
           {claimed?, nil} <- poll_state(state, flow_state) do
        {:cont, worked? or claimed?}
      else
        {:refused, error} -> {:halt, {:refused, error}}
        {_claimed?, drain} -> {:halt, {:drained, drain}}
        drain -> {:halt, {:drained, drain}}
      end
    end)
  end

  defp poll_state(state, flow_state) do
    claim_opts =
      state.claim_opts |> Keyword.put_new(:limit, state.batch_size) |> ClaimPreference.ask()

    case Workflow.claim(state.workflow, flow_state, claim_opts) do
      jobs when is_list(jobs) and jobs != [] ->
        {_results, drain} = WorkerBatch.run(jobs, plan(state, flow_state))
        {true, drain}

      {:error, error} ->
        # It would be refused again on every poll.
        if ClaimPreference.refused?(error, claim_opts), do: {:refused, error}, else: {false, nil}

      _empty ->
        {false, nil}
    end
  end

  defp plan(%{workflow: workflow} = state, flow_state) do
    handler = Map.fetch!(state.handlers, flow_state)

    %{
      client: workflow.client,
      concurrency: state.concurrency,
      supervisor: state.task_supervisor,
      handle: &invoke_handler(handler, &1),
      settle: &Outcome.apply(workflow, &1, &2),
      exit: &Outcome.fail(workflow, &1, "handler exit: #{inspect(&2)}"),
      take_back: fn -> [] end
    }
  end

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
end
