defmodule FerricStore.Workflow.Worker do
  @moduledoc """
  Supervised OTP workflow worker dispatching claimed jobs by `run_state` to
  registered handlers.

  Handlers return one of:
  - `:complete` | `{:complete, result}` | `{:complete, result, opts}`
  - `{:transition, to_state}` | `{:transition, to_state, opts}`
  - `{:advance, to_state}` | `{:advance, to_state, opts}`
  - `{:retry, opts}`
  - `{:fail, reason}` | `{:fail, reason, opts}`
  - `{:wait_for_children, children, opts}`
  """

  use GenServer

  alias FerricStore.{FailureFormatter, Types, Workflow}
  alias FerricStore.Queue.BatchRunner

  @default_batch_size 16
  @default_poll_interval 50

  defstruct [
    :workflow,
    :handlers,
    :states,
    :concurrency,
    :batch_size,
    :poll_interval,
    :claim_opts
  ]

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) when is_list(opts), do: GenServer.start_link(__MODULE__, opts)

  @spec stop(pid(), timeout()) :: :ok
  def stop(worker, timeout \\ 5_000) when is_pid(worker) do
    GenServer.stop(worker, :normal, timeout)
  catch
    :exit, _reason -> :ok
  end

  @impl true
  def init(opts) do
    with {:ok, %Workflow{} = workflow} <- require_workflow(Keyword.get(opts, :workflow)),
         {:ok, handlers} <- require_handlers(Keyword.get(opts, :handlers)) do
      state = %__MODULE__{
        workflow: workflow,
        handlers: handlers,
        states: Map.keys(handlers),
        concurrency: Keyword.get(opts, :concurrency, 1),
        batch_size: Keyword.get(opts, :batch_size, @default_batch_size),
        poll_interval: Keyword.get(opts, :poll_interval, @default_poll_interval),
        claim_opts: Keyword.get(opts, :claim_opts, [])
      }

      send(self(), :poll)
      {:ok, state}
    end
  end

  @impl true
  def handle_info(:poll, state) do
    # Every state is claimed each cycle, so a busy state cannot starve the rest.
    worked? = state.states |> Enum.map(&poll_state(state, &1)) |> Enum.any?()
    delay = if worked?, do: 0, else: state.poll_interval
    Process.send_after(self(), :poll, delay)
    {:noreply, state}
  end

  def handle_info(_message, state), do: {:noreply, state}

  defp poll_state(state, flow_state) do
    claim_opts = Keyword.put_new(state.claim_opts, :limit, state.batch_size)

    case Workflow.claim(state.workflow, flow_state, claim_opts) do
      jobs when is_list(jobs) and jobs != [] ->
        handler = Map.fetch!(state.handlers, flow_state)

        BatchRunner.map(
          jobs,
          &handle_job(state.workflow, flow_state, &1, handler),
          &fail_job(state.workflow, &1, "handler exit: #{inspect(&2)}"),
          state.concurrency
        )

        true

      _empty ->
        false
    end
  end

  defp handle_job(workflow, flow_state, job, handler) do
    outcome = invoke_handler(handler, job)
    apply_outcome(workflow, flow_state, job, outcome)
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

  defp apply_outcome(workflow, _state, job, :complete),
    do: Workflow.complete(workflow, Types.get(job, :id), lease_opts(job))

  defp apply_outcome(workflow, _state, job, {:complete, result}),
    do:
      Workflow.complete(
        workflow,
        Types.get(job, :id),
        Keyword.put(lease_opts(job), :result, result)
      )

  defp apply_outcome(workflow, _state, job, {:complete, result, opts}) do
    merged = opts |> Keyword.merge(lease_opts(job)) |> Keyword.put(:result, result)
    Workflow.complete(workflow, Types.get(job, :id), merged)
  end

  defp apply_outcome(workflow, _state, job, {:transition, to_state}),
    do: apply_outcome(workflow, nil, job, {:transition, to_state, []})

  defp apply_outcome(workflow, _state, job, {:transition, to_state, opts}) do
    from_state = Types.get(job, :state) || "running"

    Workflow.transition(
      workflow,
      Types.get(job, :id),
      from_state,
      to_state,
      Keyword.merge(opts, lease_opts(job))
    )
  end

  defp apply_outcome(workflow, _state, job, {:advance, to_state}),
    do: Workflow.advance(workflow, job, to_state: to_state)

  defp apply_outcome(workflow, _state, job, {:advance, to_state, opts}),
    do: Workflow.advance(workflow, job, Keyword.put(opts, :to_state, to_state))

  defp apply_outcome(workflow, _state, job, {:retry, opts}),
    do: Workflow.retry(workflow, Types.get(job, :id), Keyword.merge(opts, lease_opts(job)))

  defp apply_outcome(workflow, _state, job, {:fail, reason}), do: fail_job(workflow, job, reason)

  defp apply_outcome(workflow, _state, job, {:fail, reason, opts}) do
    merged =
      opts |> Keyword.merge(lease_opts(job)) |> Keyword.put(:error, to_error_string(reason))

    Workflow.fail(workflow, Types.get(job, :id), merged)
  end

  defp apply_outcome(workflow, _state, job, {:wait_for_children, children, opts}),
    do: Workflow.wait_for_children(workflow, job, children, opts)

  defp apply_outcome(workflow, _state, job, other),
    do: fail_job(workflow, job, "invalid workflow handler outcome: #{inspect(other)}")

  defp fail_job(workflow, job, reason) do
    opts = Keyword.put(lease_opts(job), :error, to_error_string(reason))
    Workflow.fail(workflow, Types.get(job, :id), opts)
  end

  defp lease_opts(job) do
    [
      partition_key: Types.get(job, :partition_key),
      lease_token: Types.get(job, :lease_token),
      fencing_token: Types.get(job, :fencing_token)
    ]
    |> Enum.reject(fn {_k, v} -> is_nil(v) end)
  end

  defp to_error_string(reason) when is_binary(reason), do: reason
  defp to_error_string(reason), do: FailureFormatter.inspect_term(reason)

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
