defmodule FerricStore.Queue.WorkerJobs do
  @moduledoc false

  # What FerricStore.Queue.Worker does with a claimed batch: run its handlers,
  # fail or release the jobs whose handler says so, and return the others for
  # the worker to complete together.

  alias FerricStore.{FailureFormatter, Queue, Types}
  alias FerricStore.Flow.{WorkerBackpressure, WorkerLog}
  alias FerricStore.Queue.{WorkerBatch, WorkerDrain, WorkerPush}

  @spec run(map(), [map()]) :: {[tuple()], WorkerDrain.t() | nil}
  def run(state, jobs) do
    {results, drain} = WorkerBatch.run(jobs, plan(state))
    {Enum.flat_map(results, &settle(state.queue, &1)), drain}
  end

  @spec drain_idle(map(), WorkerDrain.t()) :: WorkerDrain.t()
  def drain_idle(state, drain), do: WorkerBatch.drain_idle(drain, plan(state))

  @doc "Completes the jobs a drained worker still owes, and returns those it could not."
  @spec complete_drained(map(), WorkerDrain.t(), [tuple()]) :: {WorkerDrain.t(), [tuple()]}
  def complete_drained(_state, drain, []), do: {drain, []}

  def complete_drained(state, drain, completed) do
    case complete(state, completed) do
      {:error, reason} -> {WorkerDrain.keep_error(drain, reason), completed}
      _completed -> {drain, []}
    end
  end

  @doc "Completes the jobs whose handlers are done, and logs those that the server refused."
  @spec complete(map(), [tuple()]) :: term()
  def complete(state, completed) do
    WorkerBackpressure.retry(fn ->
      Queue.complete_many(state.queue, completed, state.complete_opts)
    end)
    |> WorkerLog.all_settled(completed)
  end

  # Whether a handler's answer hands its job back: `{:release, opts}`.
  @spec release_opts(term()) :: {:ok, keyword()} | :error
  def release_opts({:release, opts}),
    do: if(Keyword.keyword?(opts), do: {:ok, opts}, else: :error)

  def release_opts(_answer), do: :error

  defp plan(state) do
    %{
      client: state.queue.client,
      concurrency: state.concurrency,
      supervisor: state.task_supervisor,
      lease_ms: state.lease_ms,
      shutdown: state.shutdown,
      on_login_expiring: state.on_login_expiring,
      handle: &handle(state.handler, &1),
      settle: nil,
      exit: &{:fail, &1, "handler exit: #{inspect(&2)}"},
      take_back: fn -> WorkerPush.take_back(state) end
    }
  end

  defp handle(handler, job) do
    case handler.(job) do
      {:error, reason} ->
        {:fail, job, FailureFormatter.reason(reason)}

      answer ->
        case release_opts(answer) do
          {:ok, opts} -> {:release, job, opts}
          :error -> {:ok, job}
        end
    end
  rescue
    e -> {:fail, job, "handler exception: " <> FailureFormatter.exception_message(e, "error")}
  catch
    k, r -> {:fail, job, "handler #{k}: " <> FailureFormatter.inspect_term(r)}
  end

  defp settle(_queue, {:ok, job}), do: [WorkerDrain.lease(job)]

  defp settle(queue, {:fail, job, reason}) do
    WorkerBackpressure.retry(fn -> Queue.fail(queue, job, error: reason) end)
    |> WorkerLog.settled(Types.get(job, :id))

    []
  end

  defp settle(queue, {:release, job, opts}) do
    WorkerBackpressure.retry(fn -> Queue.release(queue, job, opts) end)
    |> WorkerLog.settled(Types.get(job, :id))

    []
  end
end
