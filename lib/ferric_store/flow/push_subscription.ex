defmodule FerricStore.Flow.PushSubscription do
  @moduledoc """
  Credit-based Flow push subscription (ADR-037) over a dedicated native connection.

  Start with `FerricStore.Flow.open_push_subscription/3`, receive job batches with
  `recv/2`, replenish credits with `grant_credits/3` (defaulting to zero-RTT
  `FLAG_NO_REPLY`), and tear down cleanly with `close/2`. Opening one on a server that
  does not advertise `flow_push_batch_v1` returns `{:error, :flow_push_unsupported}`.
  """

  use GenServer

  alias FerricStore.Codec.Raw
  alias FerricStore.Flow.{ArgumentValidator, PushConnection, PushOptions}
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
        token = make_ref()
        timer = start_wait_timer(token, timeout)
        {:noreply, %{state | waiters: state.waiters ++ [{token, from, timer}]}}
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

  @impl true
  def handle_info(
        {:ferricstore_server_frame, conn, @push_batch_opcode, {:jobs, sub_id, rows}},
        %{conn: conn, subscription_id: sub_id} = state
      ) do
    case PushOptions.decode_rows(rows, state.codec) do
      {:error, error} -> {:noreply, fail_subscription(state, error)}
      jobs when is_list(jobs) -> {:noreply, deliver_batch(state, jobs)}
    end
  end

  def handle_info(
        {:ferricstore_server_frame, conn, @push_batch_opcode,
         {:terminated, sub_id, status, message}},
        %{conn: conn, subscription_id: sub_id} = state
      ) do
    {:noreply, fail_subscription(state, PushOptions.termination_error(status, message))}
  end

  def handle_info({:recv_timeout, token}, state) do
    case Enum.split_with(state.waiters, fn {item_token, _from, _timer} -> item_token == token end) do
      {[{^token, from, _timer}], waiters} ->
        GenServer.reply(from, {:error, :timeout})
        {:noreply, %{state | waiters: waiters}}

      _other ->
        {:noreply, state}
    end
  end

  def handle_info({:DOWN, ref, :process, conn, reason}, %{conn: conn, conn_ref: ref} = state),
    do: {:noreply, fail_subscription(state, state.terminal_error || {:connection_closed, reason})}

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    _ = shutdown_connection(state, 1_000)
    :ok
  end

  defp deliver_batch(%{waiters: [{_token, from, timer} | rest]} = state, jobs) do
    if timer, do: Process.cancel_timer(timer)
    GenServer.reply(from, {:ok, jobs})
    %{state | waiters: rest}
  end

  defp deliver_batch(state, jobs), do: %{state | queue: :queue.in(jobs, state.queue)}

  defp fail_subscription(state, error) do
    Enum.each(state.waiters, fn {_token, from, timer} ->
      if timer, do: Process.cancel_timer(timer)
      GenServer.reply(from, {:error, error})
    end)

    %{state | closed: true, terminal_error: state.terminal_error || error, waiters: []}
  end

  defp shutdown_connection(%{closed: true, conn: nil} = state, _timeout), do: state

  defp shutdown_connection(state, timeout) do
    PushConnection.teardown(state, timeout)
    fail_subscription(%{state | conn: nil, conn_ref: nil}, :closed)
  end

  defp start_wait_timer(_token, :infinity), do: nil

  defp start_wait_timer(token, timeout),
    do: Process.send_after(self(), {:recv_timeout, token}, timeout)
end
