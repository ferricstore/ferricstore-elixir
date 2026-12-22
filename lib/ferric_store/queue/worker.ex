defmodule FerricStore.Queue.Worker do
  @moduledoc """
  Supervised OTP queue worker with pull and credit-based push delivery.

  Pull mode claims with `FerricStore.Queue.claim/2` and completes the jobs the
  handler finished before its next claim. With compact claims
  (`claim_opts: [payload: false, include_record: false]`) it completes and
  claims in one `FLOW.COMPLETE_AND_CLAIM` round trip where the native protocol
  and the server allow it. Completions that fail as a whole are retried on the
  next poll.

  Push mode (`FerricStore.Flow.PushSubscription`) delivers compact jobs only,
  so it needs compact claims. `mode: :auto` uses push when `:target` is set,
  claims are compact and the server supports push, and pull otherwise, as over
  HTTP. When the server ends the subscription the worker stops with
  `{:push_closed, reason}`, so its supervisor can restart it.
  """

  use GenServer

  alias FerricStore.{FailureFormatter, Queue}
  alias FerricStore.Flow.PushSubscription
  alias FerricStore.Queue.{BatchRunner, WorkerPull}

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
    :concurrency,
    :batch_size,
    :poll_interval,
    :claim_opts,
    :complete_opts,
    pending_complete: []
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
    with {:ok, %Queue{} = queue} <- require_queue(Keyword.get(opts, :queue)),
         {:ok, handler} <- require_handler(Keyword.get(opts, :handler)) do
      state = %__MODULE__{
        queue: queue,
        handler: handler,
        target: Keyword.get(opts, :target),
        mode: Keyword.get(opts, :mode, :auto),
        concurrency: Keyword.get(opts, :concurrency, 1),
        batch_size: Keyword.get(opts, :batch_size, @default_batch_size),
        poll_interval: Keyword.get(opts, :poll_interval, @default_poll_interval),
        claim_opts: Keyword.get(opts, :claim_opts, []),
        complete_opts: Keyword.get(opts, :complete_opts, return_ok_on_success: true)
      }

      start_loop(state, Keyword.get(opts, :initial_credits, @default_initial_credits))
    end
  end

  @impl true
  def handle_info(:poll, %{mode: :pull} = state) do
    {pending, delay} =
      case WorkerPull.run(state) do
        {:claimed, jobs} -> {execute_and_collect_ok(state, jobs), 0}
        :idle -> {[], state.poll_interval}
        {:retry, pending} -> {pending, state.poll_interval}
      end

    Process.send_after(self(), :poll, delay)
    {:noreply, %{state | pending_complete: pending}}
  end

  def handle_info({:push_batch, jobs}, %{subscription: sub} = state) when is_pid(sub) do
    completed = execute_and_collect_ok(state, jobs)
    if completed != [], do: _ = Queue.complete_many(state.queue, completed, state.complete_opts)
    _ = PushSubscription.grant_credits(sub, length(jobs), no_reply: true)
    {:noreply, spawn_push_receiver(state)}
  end

  def handle_info({:push_closed, reason}, state),
    do: {:stop, {:push_closed, reason}, %{state | subscription: nil, receiver_task: nil}}

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    if is_pid(state.subscription), do: PushSubscription.close(state.subscription)

    if state.pending_complete != [],
      do: _ = Queue.complete_many(state.queue, state.pending_complete, state.complete_opts)

    :ok
  end

  defp start_loop(%{mode: :pull} = state, _credits), do: start_pull(state)

  defp start_loop(%{target: nil, mode: :auto} = state, _credits),
    do: start_pull(%{state | mode: :pull})

  defp start_loop(%{target: nil, mode: :push}, _credits), do: {:error, {:missing_option, :target}}

  defp start_loop(state, initial_credits) do
    cond do
      WorkerPull.compact_claims?(state.claim_opts) -> start_push(state, initial_credits)
      state.mode == :auto -> start_pull(%{state | mode: :pull})
      true -> {:error, {:invalid_option, :claim_opts, :push_needs_compact_claims}}
    end
  end

  defp start_push(state, initial_credits) do
    sub_opts =
      state.claim_opts
      |> Keyword.put_new(:initial_credits, initial_credits)
      |> Keyword.put_new(:max_batch, state.batch_size)

    case Queue.open_push_subscription(state.queue, state.target, sub_opts) do
      {:ok, sub} ->
        {:ok, spawn_push_receiver(%{state | mode: :push, subscription: sub})}

      {:error, reason} ->
        if state.mode == :auto and WorkerPull.push_unavailable?(reason),
          do: start_pull(%{state | mode: :pull}),
          else: {:error, reason}
    end
  end

  defp start_pull(state) do
    send(self(), :poll)
    {:ok, state}
  end

  defp spawn_push_receiver(%{subscription: sub} = state) do
    worker = self()

    {:ok, task} =
      Task.start(fn ->
        msg =
          case PushSubscription.recv(sub, :infinity) do
            {:ok, jobs} -> {:push_batch, jobs}
            {:error, reason} -> {:push_closed, reason}
          end

        send(worker, msg)
      end)

    %{state | receiver_task: task}
  end

  defp execute_and_collect_ok(state, jobs) do
    jobs
    |> BatchRunner.map(
      &run_handler(state, &1),
      &{:fail, &1, "handler exit: #{inspect(&2)}"},
      state.concurrency
    )
    |> Enum.flat_map(fn
      {:ok, job} -> [job_tuple(job)]
      {:fail, job, reason} -> tap([], fn _ -> Queue.fail(state.queue, job, error: reason) end)
    end)
  end

  defp run_handler(state, job) do
    case state.handler.(job) do
      {:error, reason} -> {:fail, job, FailureFormatter.inspect_term(reason)}
      _ok -> {:ok, job}
    end
  rescue
    e -> {:fail, job, "handler exception: " <> FailureFormatter.exception_message(e, "error")}
  catch
    k, r -> {:fail, job, "handler #{k}: " <> FailureFormatter.inspect_term(r)}
  end

  defp job_tuple(%{"id" => id, "lease_token" => lease, "fencing_token" => fencing} = job) do
    case Map.get(job, "partition_key") do
      pk when is_binary(pk) and pk != "" -> {id, pk, lease, fencing}
      _nil -> {id, lease, fencing}
    end
  end

  defp require_queue(%Queue{} = queue), do: {:ok, queue}
  defp require_queue(other), do: {:error, {:invalid_option, :queue, other}}
  defp require_handler(fun) when is_function(fun, 1), do: {:ok, fun}
  defp require_handler(other), do: {:error, {:invalid_option, :handler, other}}
end
