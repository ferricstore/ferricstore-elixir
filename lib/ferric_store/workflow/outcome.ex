defmodule FerricStore.Workflow.Outcome do
  @moduledoc false

  # Settles a claimed job with what its FerricStore.Workflow.Worker handler
  # returned.

  import Kernel, except: [apply: 3]

  alias FerricStore.{FailureFormatter, Types, Workflow}

  @spec apply(Workflow.t(), map(), term()) :: term()
  def apply(workflow, job, :complete),
    do: Workflow.complete(workflow, Types.get(job, :id), lease_opts(job))

  def apply(workflow, job, {:complete, result}),
    do:
      Workflow.complete(
        workflow,
        Types.get(job, :id),
        Keyword.put(lease_opts(job), :result, result)
      )

  def apply(workflow, job, {:complete, result, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      merged = lease_opts(job) |> Keyword.merge(opts) |> Keyword.put(:result, result)
      Workflow.complete(workflow, Types.get(job, :id), merged)
    end)
  end

  def apply(workflow, job, {:transition, to_state}),
    do: apply(workflow, job, {:transition, to_state, []})

  def apply(workflow, job, {:transition, to_state, opts} = outcome) do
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

  def apply(workflow, job, {:advance, to_state}),
    do: Workflow.advance(workflow, job, to_state: to_state)

  def apply(workflow, job, {:advance, to_state, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      Workflow.advance(workflow, job, Keyword.put(opts, :to_state, to_state))
    end)
  end

  def apply(workflow, job, {:retry, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      Workflow.retry(workflow, Types.get(job, :id), Keyword.merge(lease_opts(job), opts))
    end)
  end

  def apply(workflow, job, {:release, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      Workflow.release(workflow, Types.get(job, :id), Keyword.merge(lease_opts(job), opts))
    end)
  end

  def apply(workflow, job, {:fail, reason}), do: fail(workflow, job, reason)

  def apply(workflow, job, {:fail, reason, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      merged =
        lease_opts(job) |> Keyword.merge(opts) |> Keyword.put(:error, to_error_string(reason))

      Workflow.fail(workflow, Types.get(job, :id), merged)
    end)
  end

  def apply(workflow, job, {:wait_for_children, children, opts} = outcome) do
    with_keyword_opts(workflow, job, outcome, opts, fn opts ->
      Workflow.wait_for_children(workflow, job, children, opts)
    end)
  end

  def apply(workflow, job, other), do: invalid_outcome(workflow, job, other)

  @spec fail(Workflow.t(), map(), term()) :: term()
  def fail(workflow, job, reason) do
    opts = Keyword.put(lease_opts(job), :error, to_error_string(reason))
    Workflow.fail(workflow, Types.get(job, :id), opts)
  end

  defp with_keyword_opts(workflow, job, outcome, opts, fun) do
    if Keyword.keyword?(opts),
      do: fun.(opts),
      else: invalid_outcome(workflow, job, outcome)
  end

  defp invalid_outcome(workflow, job, other),
    do: fail(workflow, job, "invalid workflow handler outcome: #{inspect(other)}")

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
end
