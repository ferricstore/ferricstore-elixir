defmodule FerricStore.PubSub.Session do
  @moduledoc """
  Dedicated native Pub/Sub session supporting standard (`SUBSCRIBE` /
  `PSUBSCRIBE`) and sharded (`SSUBSCRIBE` / `SUNSUBSCRIBE`) subscriptions.

  Closing a session sends `SUNSUBSCRIBE` only if `ssubscribe/3` was used, so
  sessions on servers without sharded Pub/Sub still close cleanly.
  """

  use GenServer

  alias FerricStore.Codec.Raw
  alias FerricStore.Flow.{PushConnection, PushOptions}
  alias FerricStore.Protocol.Opcodes
  alias FerricStore.PubSub
  alias FerricStore.PubSub.Message
  alias FerricStore.SDK.Native.Connection

  @default_timeout 5_000
  @event_opcode Opcodes.event()
  @command_exec_opcode Opcodes.command_exec()

  defstruct [
    :conn,
    :conn_ref,
    :codec,
    used_subscribe?: false,
    used_psubscribe?: false,
    used_ssubscribe?: false,
    queue: :queue.new(),
    waiters: [],
    closed: false,
    terminal_error: nil
  ]

  @spec start_link(binary() | keyword() | map(), keyword()) :: GenServer.on_start()
  def start_link(target, opts \\ []) when is_list(opts),
    do: GenServer.start_link(__MODULE__, {target, opts})

  def subscribe(session, channels, opts \\ []),
    do: command(session, "SUBSCRIBE", List.wrap(channels), :subscribe, opts)

  def unsubscribe(session, channels \\ [], opts \\ []),
    do: command(session, "UNSUBSCRIBE", List.wrap(channels), nil, opts)

  def psubscribe(session, patterns, opts \\ []),
    do: command(session, "PSUBSCRIBE", List.wrap(patterns), :psubscribe, opts)

  def punsubscribe(session, patterns \\ [], opts \\ []),
    do: command(session, "PUNSUBSCRIBE", List.wrap(patterns), nil, opts)

  def ssubscribe(session, channels, opts \\ []),
    do: command(session, "SSUBSCRIBE", List.wrap(channels), :ssubscribe, opts)

  def sunsubscribe(session, channels \\ [], opts \\ []),
    do: command(session, "SUNSUBSCRIBE", List.wrap(channels), nil, opts)

  @spec recv(pid(), timeout()) :: {:ok, Message.t()} | {:error, term()}
  def recv(session, timeout \\ @default_timeout) when is_pid(session) do
    GenServer.call(session, {:recv, timeout}, PushOptions.call_timeout(timeout))
  catch
    :exit, _reason -> {:error, :closed}
  end

  defdelegate stream(session, opts \\ []), to: PubSub

  @spec close(pid(), timeout()) :: :ok
  def close(session, timeout \\ @default_timeout) when is_pid(session) do
    GenServer.call(session, {:close, timeout}, PushOptions.call_timeout(timeout))
  catch
    :exit, _reason -> :ok
  end

  @impl true
  def init({target, opts}) do
    case PushConnection.open(target, self(), opts) do
      {:ok, conn, _endpoint} ->
        {:ok,
         %__MODULE__{
           conn: conn,
           conn_ref: Process.monitor(conn),
           codec: Keyword.get(opts, :codec, Raw)
         }}

      {:error, reason} ->
        {:error, reason}
    end
  end

  @impl true
  def handle_call({:command, _name, _args, _flag, _timeout}, _from, %{closed: true} = state),
    do: {:reply, {:error, state.terminal_error || :closed}, state}

  def handle_call({:command, name, args, flag, timeout}, _from, state) do
    payload = %{"command" => name, "args" => args}

    case Connection.request(state.conn, @command_exec_opcode, payload, 1, timeout) do
      {:ok, value} -> {:reply, {:ok, value}, mark_used(state, flag)}
      {:error, reason} -> {:reply, {:error, reason}, state}
    end
  end

  def handle_call({:recv, timeout}, from, state) do
    case :queue.out(state.queue) do
      {{:value, msg}, queue} ->
        {:reply, {:ok, msg}, %{state | queue: queue}}

      {:empty, _queue} when state.closed ->
        {:reply, {:error, state.terminal_error || :closed}, state}

      {:empty, _queue} when timeout == 0 ->
        {:reply, {:error, :timeout}, state}

      {:empty, _queue} ->
        token = make_ref()

        timer =
          if timeout != :infinity, do: Process.send_after(self(), {:recv_timeout, token}, timeout)

        {:noreply, %{state | waiters: state.waiters ++ [{token, from, timer}]}}
    end
  end

  def handle_call({:close, timeout}, _from, state),
    do: {:stop, :normal, :ok, shutdown(state, timeout)}

  @impl true
  def handle_info({:ferricstore_server_frame, conn, @event_opcode, value}, %{conn: conn} = state) do
    case Message.decode(value, state.codec) do
      {:ok, msg} -> {:noreply, deliver(state, msg)}
      :ignore -> {:noreply, state}
    end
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
    do: {:noreply, fail_all(state, state.terminal_error || {:connection_closed, reason})}

  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, state) do
    _ = shutdown(state, 1_000)
    :ok
  end

  defp command(session, name, args, flag, opts) when is_pid(session) and is_list(opts) do
    timeout = Keyword.get(opts, :timeout, @default_timeout)

    GenServer.call(
      session,
      {:command, name, args, flag, timeout},
      PushOptions.call_timeout(timeout)
    )
  catch
    :exit, _reason -> {:error, :closed}
  end

  defp mark_used(state, :subscribe), do: %{state | used_subscribe?: true}
  defp mark_used(state, :psubscribe), do: %{state | used_psubscribe?: true}
  defp mark_used(state, :ssubscribe), do: %{state | used_ssubscribe?: true}
  defp mark_used(state, nil), do: state

  defp deliver(%{waiters: [{_token, from, timer} | rest]} = state, msg) do
    if timer, do: Process.cancel_timer(timer)
    GenServer.reply(from, {:ok, msg})
    %{state | waiters: rest}
  end

  defp deliver(state, msg), do: %{state | queue: :queue.in(msg, state.queue)}

  defp fail_all(state, error) do
    Enum.each(state.waiters, fn {_token, from, timer} ->
      if timer, do: Process.cancel_timer(timer)
      GenServer.reply(from, {:error, error})
    end)

    %{state | closed: true, terminal_error: state.terminal_error || error, waiters: []}
  end

  defp shutdown(%{closed: true, conn: nil} = state, _timeout), do: state

  defp shutdown(state, timeout) do
    PubSub.teardown_session(state, timeout)
    fail_all(%{state | conn: nil, conn_ref: nil}, :closed)
  end
end
