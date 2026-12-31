defmodule FerricStore.Workflow.Outcome do
  @moduledoc false

  # Settles a claimed job with what its FerricStore.Workflow.Worker handler
  # returned.

  import Kernel, except: [apply: 3]

  alias FerricStore.{FailureFormatter, Types, Workflow}
  alias FerricStore.Flow.{CodecError, WorkerBackpressure, WorkerLog}

  @tokens [:lease_token, :fencing_token, :partition_key]

  @spec apply(Workflow.t(), map(), term()) :: term()
  def apply(workflow, job, outcome) do
    WorkerBackpressure.retry(fn -> settle(workflow, job, outcome) end)
    |> recover_unstorable(workflow, job, outcome)
    |> WorkerLog.settled(Types.get(job, :id))
  end

  @spec fail(Workflow.t(), map(), term()) :: term()
  def fail(workflow, job, reason), do: apply(workflow, job, {:fail, reason})

  defp recover_unstorable(answer, workflow, job, outcome) do
    case CodecError.unstorable(answer) do
      nil -> answer
      unstorable -> settle_storable(workflow, job, storable(outcome, unstorable), unstorable)
    end
  end

  defp settle_storable(workflow, job, {:retry, opts} = retry, unstorable) do
    next = WorkerBackpressure.retry(fn -> settle(workflow, job, retry) end)

    if CodecError.unstorable(next),
      do: WorkerBackpressure.retry(fn -> settle(workflow, job, failure(unstorable, opts)) end),
      else: next
  end

  defp settle_storable(workflow, job, fallback, _unstorable),
    do: WorkerBackpressure.retry(fn -> settle(workflow, job, fallback) end)

  # A handler that asks for another try gets it, whatever its reason looks like.
  defp storable({:retry, opts}, unstorable) do
    if Keyword.keyword?(opts) do
      retry_or_fail(opts, unstorable)
    else
      {:fail, unstorable}
    end
  end

  defp storable({:release, opts}, unstorable), do: failure(unstorable, opts)
  defp storable({_kind, _value, opts}, unstorable), do: failure(unstorable, opts)
  defp storable(_no_options, unstorable), do: {:fail, unstorable}

  defp retry_or_fail(opts, unstorable) do
    case Keyword.fetch(opts, :error) do
      {:ok, reason} when not is_binary(reason) ->
        {:retry, Keyword.put(opts, :error, FailureFormatter.inspect_term(reason))}

      _text_or_none ->
        failure(unstorable, opts)
    end
  end

  defp failure(unstorable, opts) do
    if Keyword.keyword?(opts),
      do: {:fail, unstorable, Keyword.take(opts, @tokens)},
      else: {:fail, unstorable}
  end

  defp settle(workflow, job, :complete),
    do: Workflow.complete(workflow, Types.get(job, :id), lease_opts(job))

  defp settle(workflow, job, {:complete, result}),
    do:
      Workflow.complete(
        workflow,
        Types.get(job, :id),
        Keyword.put(lease_opts(job), :result, result)
      )

  defp settle(workflow, job, {:complete, result, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      merged = lease_opts(job) |> Keyword.merge(opts) |> Keyword.put(:result, result)
      Workflow.complete(workflow, Types.get(job, :id), merged)
    end)
  end

  defp settle(workflow, job, {:transition, to_state}),
    do: settle(workflow, job, {:transition, to_state, []})

  defp settle(workflow, job, {:transition, to_state, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      from_state = Types.get(job, :state) || "running"

      Workflow.transition(
        workflow,
        Types.get(job, :id),
        from_state,
        to_state,
        Keyword.merge(lease_opts(job), opts)
      )
    end)
  end

  defp settle(workflow, job, {:advance, to_state}),
    do: Workflow.advance(workflow, job, to_state: to_state)

  defp settle(workflow, job, {:advance, to_state, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      Workflow.advance(workflow, job, Keyword.put(opts, :to_state, to_state))
    end)
  end

  defp settle(workflow, job, {:retry, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      Workflow.retry(workflow, Types.get(job, :id), Keyword.merge(lease_opts(job), opts))
    end)
  end

  defp settle(workflow, job, {:release, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      Workflow.release(workflow, Types.get(job, :id), Keyword.merge(lease_opts(job), opts))
    end)
  end

  defp settle(workflow, job, {:fail, reason}), do: settle(workflow, job, {:fail, reason, []})

  defp settle(workflow, job, {:fail, reason, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      merged =
        lease_opts(job)
        |> Keyword.merge(opts)
        |> Keyword.put(:error, FailureFormatter.reason(reason))

      Workflow.fail(workflow, Types.get(job, :id), merged)
    end)
  end

  defp settle(workflow, job, {:wait_for_children, children, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      Workflow.wait_for_children(workflow, job, children, opts)
    end)
  end

  defp settle(workflow, job, other), do: invalid_outcome(workflow, job, other)

  defp with_keyword_opts(workflow, job, outcome, opts, fun) do
    if Keyword.keyword?(opts),
      do: fun.(opts),
      else: invalid_outcome(workflow, job, outcome)
  end

  defp invalid_outcome(workflow, job, other),
    do: settle(workflow, job, {:fail, "invalid workflow handler outcome: #{inspect(other)}"})

  defp lease_opts(job) do
    [
      partition_key: Types.get(job, :partition_key),
      lease_token: Types.get(job, :lease_token),
      fencing_token: Types.get(job, :fencing_token)
    ]
    |> Enum.reject(fn {_k, v} -> is_nil(v) end)
  end
end
