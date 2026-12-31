defmodule FerricStore.Flow.PoolKeeper do
  @moduledoc false

  # Keeps a worker registered in a worker pool via periodic FLOW.WORKER_HEARTBEAT
  # (ADR-067) and stores the currently assigned partitions in an ETS table for
  # wait-free reads before every claim.

  use GenServer

  require Logger

  alias FerricStore.{Error, FailureFormatter}
  alias FerricStore.Flow.{PoolKeeperConfig, WorkerBackpressure, Workers}

  @max_prefer_partitions 16
  @max_prefer_pairs 64

  @type handle :: {pid(), :ets.tid()} | nil

  @spec maybe_start_link(pid(), pid(), binary(), keyword(), keyword()) ::
          {:ok, handle()} | {:error, term()}
  def maybe_start_link(client, worker_pid, default_worker, claim_opts, opts) do
    case Keyword.get(opts, :worker_pool) do
      nil ->
        {:ok, nil}

      pool_opts ->
        with {:ok, config} <-
               PoolKeeperConfig.parse(client, worker_pid, default_worker, claim_opts, pool_opts),
             {:ok, pid} <- GenServer.start_link(__MODULE__, config) do
          {:ok, {pid, GenServer.call(pid, :table)}}
        end
    end
  end

  @spec assigned_partitions(handle()) :: [binary()] | nil
  def assigned_partitions(nil), do: nil

  def assigned_partitions({_pid, table}) do
    case :ets.lookup(table, :assigned) do
      [{:assigned, partitions}] -> partitions
      _missing -> []
    end
  rescue
    ArgumentError -> []
  end

  @spec slice_partitions([binary()], term()) :: [binary()]
  def slice_partitions(assigned, prefer_states) when is_list(assigned) do
    state_count = if is_list(prefer_states), do: max(1, length(prefer_states)), else: 1
    Enum.take(assigned, min(@max_prefer_partitions, div(@max_prefer_pairs, state_count)))
  end

  @spec apply_claim_opts(keyword(), handle()) :: keyword()
  def apply_claim_opts(claim_opts, nil), do: claim_opts

  def apply_claim_opts(claim_opts, handle) do
    sliced =
      handle
      |> assigned_partitions()
      |> slice_partitions(Keyword.get(claim_opts, :prefer_states))

    Keyword.put(claim_opts, :prefer_partitions, sliced)
  end

  @spec leave_and_stop(handle()) :: :ok
  def leave_and_stop(nil), do: :ok

  def leave_and_stop({pid, _table}) when is_pid(pid) do
    GenServer.call(pid, :leave_and_stop, 5_000)
  catch
    :exit, _reason -> :ok
  end

  @impl true
  def init(config) do
    table = :ets.new(__MODULE__, [:set, :protected, read_concurrency: true])
    true = :ets.insert(table, {:assigned, []})

    state = %{
      client: config.client,
      worker_pid: config.worker_pid,
      worker_ref: Process.monitor(config.worker_pid),
      pool: config.pool,
      worker: config.worker,
      partition_keys: config.partition_keys,
      ttl_ms: config.ttl_ms,
      interval_ms: div(config.ttl_ms, 3),
      timeout: config.timeout,
      leave_timeout: config.leave_timeout,
      table: table,
      assigned: [],
      dynamic_states?: config.dynamic_states?,
      last_error: nil,
      timer: nil
    }

    initial_heartbeat(state)
  end

  @impl true
  def handle_call(:table, _from, state), do: {:reply, state.table, state}

  def handle_call(:leave_and_stop, _from, state) do
    state = cancel_timer(state)
    send_leave(state)
    {:stop, :normal, :ok, state}
  end

  @impl true
  def handle_info(:heartbeat, state) do
    state = %{state | timer: nil}
    {:noreply, run_periodic_heartbeat(state)}
  end

  def handle_info({:DOWN, ref, :process, _pid, _reason}, %{worker_ref: ref} = state) do
    {:stop, :normal, cancel_timer(state)}
  end

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    _ = cancel_timer(state)
    :ok
  end

  defp initial_heartbeat(state) do
    case send_heartbeat(state) do
      {:ok, %{assigned_partitions: assigned}} when is_list(assigned) ->
        true = :ets.insert(state.table, {:assigned, assigned})
        {:ok, schedule(%{state | assigned: assigned})}

      {:error, error} ->
        if fail_fast_error?(error),
          do: {:error, error},
          else: {:ok, state |> log_failure(error) |> schedule()}

      unexpected ->
        {:ok, state |> log_failure(unexpected) |> schedule()}
    end
  end

  defp run_periodic_heartbeat(state) do
    case send_heartbeat(state) do
      {:ok, %{assigned_partitions: next, settling: settling}}
      when is_list(next) and is_boolean(settling) ->
        adopted = adopt(state.assigned, next, settling)
        true = :ets.insert(state.table, {:assigned, adopted})
        notify_worker(state, adopted)
        schedule(%{state | assigned: adopted, last_error: nil})

      {:error, error} ->
        state |> log_failure(error) |> schedule()

      unexpected ->
        state |> log_failure(unexpected) |> schedule()
    end
  end

  defp send_heartbeat(state) do
    WorkerBackpressure.retry(fn ->
      Workers.heartbeat(state.client, state.pool, state.worker, state.partition_keys,
        ttl_ms: state.ttl_ms,
        timeout: state.timeout
      )
    end)
  rescue
    error -> {:error, error}
  catch
    kind, reason -> {:error, {kind, reason}}
  end

  defp adopt([], next, true), do: next
  defp adopt(current, _next, true), do: current
  defp adopt(_current, next, false), do: next

  defp notify_worker(state, adopted) do
    if adopted != state.assigned or state.dynamic_states?,
      do: send(state.worker_pid, {:ferricstore_pool_assignment, adopted})

    :ok
  end

  defp send_leave(state) do
    _ =
      WorkerBackpressure.retry(fn ->
        Workers.leave(state.client, state.pool, state.worker, timeout: state.leave_timeout)
      end)

    :ok
  rescue
    _error -> :ok
  catch
    _kind, _reason -> :ok
  end

  defp fail_fast_error?(%Error{raw: {:worker_heartbeat_unsupported, _}}), do: true

  defp fail_fast_error?(%Error{status: status}) when status in [:noperm, :auth, :bad_request],
    do: true

  defp fail_fast_error?(%Error{raw: {:invalid_flow_argument, _, _, _, _}}), do: true
  defp fail_fast_error?(%Error{raw: {:invalid_flow_option, _, _, _}}), do: true
  defp fail_fast_error?(_other), do: false

  defp log_failure(state, error) do
    message = FailureFormatter.exception_message(error, FailureFormatter.inspect_term(error))

    if state.last_error != message do
      Logger.warning(
        "ferricstore: worker heartbeat failed for pool #{inspect(state.pool)} worker #{inspect(state.worker)}: #{message}"
      )
    end

    %{state | last_error: message}
  end

  defp schedule(state),
    do: %{state | timer: Process.send_after(self(), :heartbeat, state.interval_ms)}

  defp cancel_timer(%{timer: nil} = state), do: state

  defp cancel_timer(%{timer: ref} = state) do
    _ = Process.cancel_timer(ref)

    receive do
      :heartbeat -> :ok
    after
      0 -> :ok
    end

    %{state | timer: nil}
  end
end
