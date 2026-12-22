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

  def apply(workflow, job, {:complete, result, opts}) do
    merged = opts |> Keyword.merge(lease_opts(job)) |> Keyword.put(:result, result)
    Workflow.complete(workflow, Types.get(job, :id), merged)
  end

  def apply(workflow, job, {:transition, to_state}),
    do: apply(workflow, job, {:transition, to_state, []})

  def apply(workflow, job, {:transition, to_state, opts}) do
    from_state = Types.get(job, :state) || "running"

    Workflow.transition(
      workflow,
      Types.get(job, :id),
      from_state,
      to_state,
      Keyword.merge(opts, lease_opts(job))
    )
  end

  def apply(workflow, job, {:advance, to_state}),
    do: Workflow.advance(workflow, job, to_state: to_state)

  def apply(workflow, job, {:advance, to_state, opts}),
    do: Workflow.advance(workflow, job, Keyword.put(opts, :to_state, to_state))

  def apply(workflow, job, {:retry, opts}),
    do: Workflow.retry(workflow, Types.get(job, :id), Keyword.merge(opts, lease_opts(job)))

  def apply(workflow, job, {:release, opts}) when is_list(opts),
    do: Workflow.release(workflow, Types.get(job, :id), Keyword.merge(opts, lease_opts(job)))

  def apply(workflow, job, {:fail, reason}), do: fail(workflow, job, reason)

  def apply(workflow, job, {:fail, reason, opts}) do
    merged =
      opts |> Keyword.merge(lease_opts(job)) |> Keyword.put(:error, to_error_string(reason))

    Workflow.fail(workflow, Types.get(job, :id), merged)
  end

  def apply(workflow, job, {:wait_for_children, children, opts}),
    do: Workflow.wait_for_children(workflow, job, children, opts)

  def apply(workflow, job, other),
    do: fail(workflow, job, "invalid workflow handler outcome: #{inspect(other)}")

  @spec fail(Workflow.t(), map(), term()) :: term()
  def fail(workflow, job, reason) do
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
end
