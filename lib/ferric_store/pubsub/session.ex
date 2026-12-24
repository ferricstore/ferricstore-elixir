defmodule FerricStore.PubSub.Session do
  @moduledoc """
  A connection that listens on channels.

  `FerricStore.PubSub.open_session/2` opens one. A process subscribes to channels and
  then takes the messages one by one with `recv/2`, or as a stream with `stream/2`.

      {:ok, session} = FerricStore.PubSub.Session.start_link(url)
      {:ok, _} = FerricStore.PubSub.Session.subscribe(session, ["prices", "stock"])

      case FerricStore.PubSub.Session.recv(session, 100) do
        {:ok, message} -> MyApp.Pages.expire(message.payload)
        {:error, :timeout} -> :nothing_new
        {:error, reason} -> {:connection_lost, reason}
      end

      :ok = FerricStore.PubSub.Session.close(session)

  Messages wait in the session until somebody takes them. The session does not connect
  again after its connection broke: `recv/2` then returns an error. Open a new one, and
  read afresh what you may have missed, because messages of the time between are lost.

  Close a session when you are done, also after an error. If the process that opened it
  crashes instead, the session ends but its connection stays open, and subscribed, until
  this BEAM ends.

  ## Fields

  The struct is the state of the session process, not something to read. `:conn` and
  `:conn_ref` are its connection, `:codec` decodes payloads, `:queue` holds messages that
  wait, `:waiters` the callers of `recv/2`, `:used_subscribe?`, `:used_psubscribe?` and
  `:used_ssubscribe?` say what must be undone when it closes, and `:closed` and
  `:terminal_error` say that it ended, and why.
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

  @doc """
  Opens a connection to listen on, linked to the caller. Returns `{:ok, session}`.

  The same as `FerricStore.PubSub.open_session/2`, which describes the arguments.

  ## Examples

      {:ok, session} = FerricStore.PubSub.Session.start_link(url)
      :ok = FerricStore.PubSub.Session.close(session)
  """
  @spec start_link(binary() | keyword() | map(), keyword()) :: GenServer.on_start()
  def start_link(target, opts \\ []) when is_list(opts),
    do: GenServer.start_link(__MODULE__, {target, opts})

  @doc """
  Starts to listen to a channel or a list of channels.

  Returns `{:ok, replies}` once the server has noted it: every message sent after that
  arrives. The option `:timeout` is how many milliseconds that may take, `5_000` unless
  given.

  ## Examples

      {:ok, _} = FerricStore.PubSub.Session.subscribe(session, ["prices", "stock"])
  """
  def subscribe(session, channels, opts \\ []),
    do: command(session, "SUBSCRIBE", List.wrap(channels), :subscribe, opts)

  @doc """
  Stops listening to a channel, to a list of them, or to all when none is given.

  Messages that arrived before stay in the session. The option is `:timeout`.

  ## Examples

      {:ok, _} = FerricStore.PubSub.Session.unsubscribe(session, "stock")
  """
  def unsubscribe(session, channels \\ [], opts \\ []),
    do: command(session, "UNSUBSCRIBE", List.wrap(channels), nil, opts)

  @doc """
  Starts to listen to every channel whose name matches a pattern, or a list of patterns.

  `*` stands for any text. The message tells the channel and the pattern. A message comes
  twice if a pattern and a plain subscription both match. The option is `:timeout`.

  ## Examples

      {:ok, _} = FerricStore.PubSub.Session.psubscribe(session, "room:*")
  """
  def psubscribe(session, patterns, opts \\ []),
    do: command(session, "PSUBSCRIBE", List.wrap(patterns), :psubscribe, opts)

  @doc """
  Stops listening by a pattern, by a list of them, or by all when none is given.

  ## Examples

      {:ok, _} = FerricStore.PubSub.Session.punsubscribe(session, "room:*")
  """
  def punsubscribe(session, patterns \\ [], opts \\ []),
    do: command(session, "PUNSUBSCRIBE", List.wrap(patterns), nil, opts)

  @doc """
  Starts to listen to a shard channel or a list of them.

  Gets what `FerricStore.PubSub.spublish/4` sends, and nothing of `publish/4`. In a
  cluster, open the session to the node that holds the channel. The option is `:timeout`.

  Needs FerricStore 0.12 or newer.

  ## Examples

      {:ok, _} = FerricStore.PubSub.Session.ssubscribe(session, "room:7")
  """
  def ssubscribe(session, channels, opts \\ []),
    do: command(session, "SSUBSCRIBE", List.wrap(channels), :ssubscribe, opts)

  @doc """
  Stops listening to a shard channel, to a list of them, or to all when none is given.

  Needs FerricStore 0.12 or newer.

  ## Examples

      {:ok, _} = FerricStore.PubSub.Session.sunsubscribe(session, "room:7")
  """
  def sunsubscribe(session, channels \\ [], opts \\ []),
    do: command(session, "SUNSUBSCRIBE", List.wrap(channels), nil, opts)

  @doc """
  Takes the next message, waiting for it if there is none.

  Returns `{:ok, message}`, `{:error, :timeout}` after `timeout` milliseconds (`5_000`
  unless given; `:infinity` waits for ever), `{:error, :closed}` for a closed session, or
  another `{:error, reason}` when the connection broke.

  ## Examples

      case FerricStore.PubSub.Session.recv(session, 100) do
        {:ok, message} -> message.payload
        {:error, :timeout} -> nil
      end
  """
  @spec recv(pid(), timeout()) :: {:ok, Message.t()} | {:error, term()}
  def recv(session, timeout \\ @default_timeout) when is_pid(session) do
    GenServer.call(session, {:recv, timeout}, PushOptions.call_timeout(timeout))
  catch
    :exit, _reason -> {:error, :closed}
  end

  @doc """
  Turns the session into a stream of messages.

  The same as `FerricStore.PubSub.stream/2`, which describes the options.

  ## Examples

      session
      |> FerricStore.PubSub.Session.stream(timeout: 100)
      |> Enum.take(10)
  """
  defdelegate stream(session, opts \\ []), to: PubSub

  @doc """
  Ends the subscriptions and closes the connection. Returns `:ok`, also if it was closed.

  A process that waits in `recv/2` gets `{:error, :closed}`. `timeout` is how many
  milliseconds this may take, `5_000` unless given.

  ## Examples

      :ok = FerricStore.PubSub.Session.close(session)
  """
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
