defmodule FerricStore.Queue do
  @moduledoc """
  Queue-style API built on FerricFlow states.
  """

  alias FerricStore.FailureFormatter
  alias FerricStore.Flow
  alias FerricStore.Flow.ConsumerConfig
  alias FerricStore.Flow.Options
  alias FerricStore.Queue.{BatchRunner, WorkerJobs}
  alias FerricStore.Result
  alias FerricStore.Types

  defstruct [
    :client,
    :type,
    state: "queued",
    worker: "elixir-worker",
    lease_ms: 30_000,
    codec: FerricStore.Codec.Raw
  ]

  @config_defaults [
    state: "queued",
    worker: "elixir-worker",
    lease_ms: 30_000,
    codec: FerricStore.Codec.Raw
  ]

  def new(client, type, opts \\ []) do
    config = ConsumerConfig.validate!(client, type, opts, @config_defaults)
    struct!(__MODULE__, [client: client, type: type] ++ config)
  end

  def enqueue(%__MODULE__{} = queue, id, opts \\ []) do
    with_flow_options(
      :create,
      [type: queue.type, state: queue.state, codec: queue.codec],
      opts,
      &Flow.enqueue(queue.client, id, &1)
    )
  end

  @doc "Enqueues a batch of items in one `FLOW.CREATE_MANY` request (AUTO-partitioned when no `:partition_key` is set)."
  def enqueue_many(%__MODULE__{} = queue, items, opts \\ []) do
    with_flow_options(
      :create_many,
      [type: queue.type, state: queue.state, codec: queue.codec],
      opts,
      &Flow.create_many(queue.client, items, &1)
    )
  end

  def claim(%__MODULE__{} = queue, opts \\ []) do
    with_flow_options(
      :claim_due,
      [
        state: queue.state,
        worker: queue.worker,
        lease_ms: queue.lease_ms,
        include_record: true,
        payload: true,
        codec: queue.codec
      ],
      opts,
      &Flow.claim_due(queue.client, queue.type, &1)
    )
  end

  def complete(%__MODULE__{} = queue, job, opts \\ []),
    do: settle(queue, :complete, job, opts, &Flow.complete/3)

  @doc "Completes a batch of claimed jobs in one `FLOW.COMPLETE_MANY` request."
  def complete_many(%__MODULE__{} = queue, jobs, opts \\ []) do
    with_flow_options(
      :complete_many,
      [codec: queue.codec],
      opts,
      &Flow.complete_many(queue.client, jobs, &1)
    )
  end

  @doc "Completes `jobs` and claims the next due batch in one `FLOW.COMPLETE_AND_CLAIM` round-trip."
  def complete_and_claim(%__MODULE__{} = queue, jobs, opts \\ []) do
    merged =
      [state: queue.state, worker: queue.worker, lease_ms: queue.lease_ms, codec: queue.codec]
      |> Keyword.merge(opts)

    Flow.complete_and_claim(queue.client, jobs, queue.type, merged)
  end

  @doc "Opens a credit-based push subscription for this queue over a dedicated native connection."
  def open_push_subscription(%__MODULE__{} = queue, target, opts \\ []) do
    merged =
      [state: queue.state, worker: queue.worker, lease_ms: queue.lease_ms, codec: queue.codec]
      |> Keyword.merge(opts)

    Flow.open_push_subscription(target, queue.type, merged)
  end

  def fail(%__MODULE__{} = queue, job, opts \\ []),
    do: settle(queue, :fail, job, opts, &Flow.fail/3)

  @doc "Hands a claimed job back with no attempt spent; see `FerricStore.Flow.release/3`."
  def release(%__MODULE__{} = queue, job, opts \\ []),
    do: settle(queue, :release, job, opts, &Flow.release/3)

  @doc "Releases a batch of claimed jobs in one request; see `FerricStore.Flow.release_many/3`."
  def release_many(%__MODULE__{} = queue, jobs, opts \\ []) do
    with_flow_options(
      :release_many,
      [codec: queue.codec],
      opts,
      &Flow.release_many(queue.client, jobs, &1)
    )
  end

  def run_once(%__MODULE__{} = queue, handler, opts \\ []) when is_function(handler, 1) do
    max_concurrency = BatchRunner.max_concurrency!(opts)
    claim_opts = opts |> Keyword.delete(:max_concurrency) |> Keyword.put_new(:limit, 1)

    case claim(queue, claim_opts) do
      {:error, _reason} = error ->
        error

      jobs when is_list(jobs) ->
        terminal_opts = Keyword.take(opts, [:timeout, :call_timeout, :lane_id])

        BatchRunner.map(
          jobs,
          &settle_job(queue, &1, handler, terminal_opts),
          &settle_task_exit(queue, &1, &2, terminal_opts),
          max_concurrency
        )

      other ->
        {:error, {:invalid_claim_response, other}}
    end
  end

  defp settle_job(queue, job, handler, terminal_opts) do
    case invoke_handler(handler, job) do
      {:handler_error, reason} ->
        fail(queue, job, Keyword.put(terminal_opts, :error, reason))

      {:ok, {:error, reason}} ->
        fail(queue, job, Keyword.put(terminal_opts, :error, reason))

      {:ok, result} ->
        case WorkerJobs.release_opts(result) do
          {:ok, opts} -> release(queue, job, Keyword.merge(terminal_opts, opts))
          :error -> complete(queue, job, Keyword.put(terminal_opts, :result, result))
        end
    end
  end

  defp invoke_handler(handler, job) do
    {:ok, handler.(job)}
  rescue
    exception ->
      message = FailureFormatter.exception_message(exception, "unrenderable exception")
      {:handler_error, "handler exception: " <> message}
  catch
    kind, reason ->
      rendered = FailureFormatter.inspect_term(reason)
      {:handler_error, "handler #{kind}: " <> rendered}
  end

  defp settle_task_exit(queue, job, reason, terminal_opts) do
    message = "handler task exit: " <> task_exit_reason(reason)
    fail(queue, job, Keyword.put(terminal_opts, :error, message))
  end

  defp task_exit_reason(reason) when is_atom(reason), do: Atom.to_string(reason)
  defp task_exit_reason(reason), do: FailureFormatter.inspect_term(reason)

  defp settle(queue, operation, job, opts, function) do
    with_flow_options(
      operation,
      [
        partition_key: Types.get(job, :partition_key),
        lease_token: Types.get(job, :lease_token),
        fencing_token: Types.get(job, :fencing_token),
        codec: queue.codec
      ],
      opts,
      &function.(queue.client, Types.get(job, :id), &1)
    )
  end

  defp with_flow_options(operation, defaults, opts, function) do
    case Options.merge(operation, defaults, opts) do
      {:ok, merged} -> function.(merged)
      {:error, reason} -> Result.error(reason)
    end
  end
end
