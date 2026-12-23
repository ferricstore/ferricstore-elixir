defmodule FerricStore.Flow.PushSubscription do
  @moduledoc """
  Credit-based Flow push subscription (ADR-037) over a dedicated native connection.

  Start with `FerricStore.Flow.open_push_subscription/3`, receive job batches with
  `recv/2`, replenish credits with `grant_credits/3` (defaulting to zero-RTT
  `FLAG_NO_REPLY`), and tear down cleanly with `close/2`. Opening one on a server that
  does not advertise `flow_push_batch_v1` returns `{:error, :flow_push_unsupported}`, and
  one with `:prefer_partitions` on a server before ferricstore2 0.2.12
  `{:error, :claim_preference_unsupported}`.
  """

  use GenServer

  alias FerricStore.Codec.Raw
  alias FerricStore.Flow.{ArgumentValidator, PushConnection, PushDelivery, PushOptions}
  alias FerricStore.Protocol.FlowPushCodec
  alias FerricStore.SDK.Native.Connection

  @default_timeout 5_000
  @push_batch_opcode FlowPushCodec.batch_opcode()

  defstruct [
    :conn,
    :conn_ref,
    :subscription_id,
    :codec,
    queue: :queue.new(),
    waiters: [],
    closed: false,
    terminal_error: nil
  ]

  @spec start_link(binary() | keyword() | map(), binary(), keyword()) :: GenServer.on_start()
  def start_link(target, type, opts \\ []) when is_list(opts),
    do: GenServer.start_link(__MODULE__, {target, type, opts})

  @spec recv(pid(), timeout()) :: {:ok, [map()]} | {:error, term()}
  def recv(subscription, timeout \\ @default_timeout) when is_pid(subscription) do
    GenServer.call(subscription, {:recv, timeout}, PushOptions.call_timeout(timeout))
  catch
    :exit, _reason -> {:error, :closed}
  end

  @spec grant_credits(pid(), non_neg_integer(), keyword()) :: :ok | {:error, term()}
  def grant_credits(subscription, credits, opts \\ [])
      when is_pid(subscription) and is_list(opts) do
    no_reply = Keyword.get(opts, :no_reply, true)
    timeout = Keyword.get(opts, :timeout, @default_timeout)
    call_timeout = PushOptions.call_timeout(timeout)
    GenServer.call(subscription, {:grant_credits, credits, no_reply, timeout}, call_timeout)
  catch
    :exit, _reason -> {:error, :closed}
  end

  @spec close(pid(), timeout()) :: :ok
  def close(subscription, timeout \\ @default_timeout) when is_pid(subscription) do
    GenServer.call(subscription, {:close, timeout}, PushOptions.call_timeout(timeout))
  catch
    :exit, _reason -> :ok
  end

  @doc "Closes the subscription and returns the jobs that were pushed but never received, for `FerricStore.Flow.release_many/3`."
  @spec drain(pid(), timeout()) :: [map()]
  def drain(subscription, timeout \\ @default_timeout) when is_pid(subscription) do
    GenServer.call(subscription, {:drain, timeout}, PushOptions.call_timeout(timeout))
  catch
    :exit, _reason -> []
  end

  @spec stream(pid(), keyword()) :: Enumerable.t()
  defdelegate stream(subscription, opts \\ []), to: PushOptions

  @impl true
  def init({target, type, opts}) do
    timeout = Keyword.get(opts, :timeout, @default_timeout)

    with :ok <- ArgumentValidator.validate(:open_push_subscription, :type, type),
         {:ok, claim} <- PushOptions.build_claim_payload(type, opts),
         {:ok, sub_id, credits, max_batch} <- PushOptions.subscription_params(opts),
         {:ok, conn, _endpoint} <- PushConnection.open(target, self(), opts) do
      case subscribe(conn, sub_id, credits, max_batch, claim, timeout) do
        :ok ->
          {:ok,
           %__MODULE__{
             conn: conn,
             conn_ref: Process.monitor(conn),
             subscription_id: sub_id,
             codec: Keyword.get(opts, :codec, Raw)
           }}

        # `{:error, _}`, unlike `{:stop, _}`, ends this process normally, so a
        # failed start returns the error instead of killing the linked caller.
        {:error, reason} ->
          Connection.close(conn)
          {:error, reason}
      end
    end
  end

  defp subscribe(conn, sub_id, credits, max_batch, claim, timeout) do
    if Map.get(Connection.compact_response_codecs(conn, timeout), @push_batch_opcode) ==
         "flow_push_batch_v1",
       do: PushConnection.subscribe(conn, sub_id, credits, max_batch, claim, timeout),
       else: {:error, :flow_push_unsupported}
  end

  @impl true
  def handle_call({:recv, timeout}, from, state) do
    case :queue.out(state.queue) do
      {{:value, batch}, queue} ->
        {:reply, {:ok, batch}, %{state | queue: queue}}

      {:empty, _queue} when state.closed ->
        {:reply, {:error, state.terminal_error || :closed}, state}

      {:empty, _queue} when timeout == 0 ->
        {:reply, {:error, :timeout}, state}

      {:empty, _queue} ->
        {:noreply, PushDelivery.wait(state, from, timeout)}
    end
  end

  def handle_call(
        {:grant_credits, _credits, _no_reply, _timeout},
        _from,
        %{closed: true} = state
      ),
      do: {:reply, {:error, state.terminal_error || :closed}, state}

  def handle_call({:grant_credits, credits, no_reply, timeout}, _from, state) do
    reply =
      PushConnection.grant_credits(state.conn, state.subscription_id, credits, no_reply, timeout)

    {:reply, reply, state}
  end

  def handle_call({:close, timeout}, _from, state),
    do: {:stop, :normal, :ok, shutdown_connection(state, timeout)}

  def handle_call({:drain, timeout}, _from, state) do
    ended = shutdown_connection(state, timeout)
    {:stop, :normal, PushDelivery.undelivered(ended, state.conn), ended}
  end

  @impl true
  def handle_info(
        {:ferricstore_server_frame, conn, @push_batch_opcode, {:jobs, sub_id, rows}},
        %{conn: conn, subscription_id: sub_id} = state
      ) do
    case PushOptions.decode_rows(rows, state.codec) do
      {:error, error} -> {:noreply, PushDelivery.fail(state, error)}
      jobs when is_list(jobs) -> {:noreply, PushDelivery.deliver(state, jobs)}
    end
  end

  def handle_info(
        {:ferricstore_server_frame, conn, @push_batch_opcode,
         {:terminated, sub_id, status, message}},
        %{conn: conn, subscription_id: sub_id} = state
      ) do
    {:noreply, PushDelivery.fail(state, PushOptions.termination_error(status, message))}
  end

  def handle_info({:recv_timeout, token}, state),
    do: {:noreply, PushDelivery.expire(state, token)}

  def handle_info({:DOWN, ref, :process, conn, reason}, %{conn: conn, conn_ref: ref} = state),
    do: {:noreply, PushDelivery.fail(state, state.terminal_error || {:connection_closed, reason})}

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state), do: PushConnection.teardown(state, 1_000)

  defp shutdown_connection(%{closed: true, conn: nil} = state, _timeout), do: state

  defp shutdown_connection(state, timeout) do
    PushConnection.teardown(state, timeout)
    PushDelivery.fail(%{state | conn: nil, conn_ref: nil}, :closed)
  end
end
