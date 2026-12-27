defmodule FerricStore.PubSub do
  @moduledoc """
  Sends short messages to every process that listens on a channel right now.

  Good for telling web servers that something changed: refresh a page, drop a cached
  value. **A message that nobody listens to is lost**, and so is one that is sent while
  a listener is reconnecting. For work that must be done use `FerricStore.Queue`.

  Retained for semver compatibility only: `ferricstore2` is a workflow-only server and
  does not support Pub/Sub commands.

      {:ok, session} = FerricStore.PubSub.open_session(url)
      {:ok, _} = FerricStore.PubSub.Session.subscribe(session, "prices")

      1 = FerricStore.PubSub.publish(client, "prices", "mug")

      {:ok, %{channel: "prices", payload: "mug"}} = FerricStore.PubSub.Session.recv(session)

  A listener needs a connection of its own, a `FerricStore.PubSub.Session`. Sending goes
  through the usual client.

  There are two kinds of channels. A message to a plain channel goes to every node of a
  cluster. A message to a *shard channel* stays on the node that holds the channel's
  name, which is cheaper in a large cluster. The two do not see each other's messages.
  """

  alias FerricStore.Client
  alias FerricStore.Codec.Raw
  alias FerricStore.Protocol.Opcodes
  alias FerricStore.PubSub.Session
  alias FerricStore.SDK.Native.Connection

  @doc """
  Sends a message to a channel. Returns how many subscriptions got it.

  `message` is a text or bytes; with the option `:codec`, such as
  `FerricStore.Codec.JSON`, it is any value the codec can encode, and the listener needs
  the same codec. Other options are those of `FerricStore.command/4`.

  ## Examples

      _listeners =
        FerricStore.PubSub.publish(client, "prices", %{"sku" => "mug", "eur" => 9.9},
          codec: FerricStore.Codec.JSON
        )
  """
  @spec publish(pid(), binary(), term(), keyword()) :: term()
  def publish(client, channel, message, opts \\ []) when is_binary(channel) and is_list(opts) do
    {codec, command_opts} = pop_codec(opts)
    Client.command(client, "PUBLISH", [channel, encode_message(message, codec)], command_opts)
  end

  @doc """
  Sends a message to a shard channel. Returns how many subscriptions got it.

  Listeners use `FerricStore.PubSub.Session.ssubscribe/3`. The options are those of
  `publish/4`.

  Needs FerricStore 0.12 or newer.

  ## Examples

      _listeners = FerricStore.PubSub.spublish(client, "room:7", "Ada joined")
  """
  @spec spublish(pid(), binary(), term(), keyword()) :: term()
  def spublish(client, channel, message, opts \\ []) when is_binary(channel) and is_list(opts) do
    {codec, command_opts} = pop_codec(opts)
    Client.command(client, "SPUBLISH", [channel, encode_message(message, codec)], command_opts)
  end

  @doc """
  Lists the channels that somebody listens to, on the node that answers.

  `pattern` narrows the list, with `*` for any text. Subscriptions by pattern are not in
  it.

  ## Examples

      _rooms = FerricStore.PubSub.channels(client, "room:*")
  """
  @spec channels(pid(), binary() | nil, keyword()) :: term()
  def channels(client, pattern \\ nil, opts \\ []) do
    args = if is_binary(pattern), do: ["CHANNELS", pattern], else: ["CHANNELS"]
    Client.command(client, "PUBSUB", args, opts)
  end

  @doc """
  Counts the listeners of channels, as `[channel, count, channel, count, ...]`.

  ## Examples

      [_room, _listeners] = FerricStore.PubSub.numsub(client, ["room:7"])
  """
  @spec numsub(pid(), [binary()], keyword()) :: term()
  def numsub(client, channels \\ [], opts \\ []) when is_list(channels),
    do: Client.command(client, "PUBSUB", ["NUMSUB" | channels], opts)

  @doc """
  Counts the subscriptions by pattern.

  ## Examples

      _count = FerricStore.PubSub.numpat(client)
  """
  @spec numpat(pid(), keyword()) :: term()
  def numpat(client, opts \\ []), do: Client.command(client, "PUBSUB", ["NUMPAT"], opts)

  @doc """
  Lists the shard channels that somebody listens to. Needs FerricStore 0.12 or newer.

  ## Examples

      _rooms = FerricStore.PubSub.shard_channels(client, "room:*")
  """
  @spec shard_channels(pid(), binary() | nil, keyword()) :: term()
  def shard_channels(client, pattern \\ nil, opts \\ []) do
    args = if is_binary(pattern), do: ["SHARDCHANNELS", pattern], else: ["SHARDCHANNELS"]
    Client.command(client, "PUBSUB", args, opts)
  end

  @doc """
  Counts the listeners of shard channels, as `[channel, count, channel, count, ...]`.

  Needs FerricStore 0.12 or newer.

  ## Examples

      [_room, _listeners] = FerricStore.PubSub.shard_numsub(client, ["room:7"])
  """
  @spec shard_numsub(pid(), [binary()], keyword()) :: term()
  def shard_numsub(client, channels \\ [], opts \\ []) when is_list(channels),
    do: Client.command(client, "PUBSUB", ["SHARDNUMSUB" | channels], opts)

  @doc """
  Opens a connection to listen on. Returns `{:ok, session}`.

  `target` is a URL or the options of `FerricStore.start_link/1`; a client will not do,
  because listening takes a whole connection. HTTP cannot listen. Options:

    * `:codec` - how to decode the messages, `FerricStore.Codec.Raw` unless given.

  `FerricStore.PubSub.Session` has the functions to subscribe and to receive.

  ## Examples

      {:ok, session} = FerricStore.PubSub.open_session(url, codec: FerricStore.Codec.JSON)
      {:ok, _} = FerricStore.PubSub.Session.subscribe(session, "prices")
  """
  @spec open_session(binary() | keyword() | map(), keyword()) :: GenServer.on_start()
  def open_session(target, opts \\ []), do: Session.start_link(target, opts)

  @doc """
  Turns a session into a stream of messages, for a process that does nothing else.

  Each element is a `FerricStore.PubSub.Message`. The stream waits for the next message,
  and ends when the session is closed. With the option `:timeout`, in milliseconds, it
  also ends when no message came for that long; without it, it waits for ever. It raises
  `FerricStore.Error` when the connection breaks.

  ## Examples

      {:ok, session} = FerricStore.PubSub.open_session(url)
      {:ok, _} = FerricStore.PubSub.Session.subscribe(session, "prices")

      session
      |> FerricStore.PubSub.stream(timeout: 100)
      |> Enum.each(fn message -> MyApp.Pages.expire(message.payload) end)
  """
  @spec stream(pid(), keyword()) :: Enumerable.t()
  def stream(session, opts \\ []) when is_pid(session) and is_list(opts) do
    timeout = Keyword.get(opts, :timeout, :infinity)

    Stream.resource(
      fn -> session end,
      fn pid ->
        case Session.recv(pid, timeout) do
          {:ok, msg} -> {[msg], pid}
          {:error, :closed} -> {:halt, pid}
          {:error, :timeout} -> {:halt, pid}
          {:error, %FerricStore.Error{} = err} -> raise err
          {:error, reason} -> raise FerricStore.Error, message: inspect(reason), raw: reason
        end
      end,
      fn _pid -> :ok end
    )
  end

  @doc false
  def teardown_session(state, timeout) do
    if is_pid(state.conn) and Process.alive?(state.conn) do
      if is_reference(state.conn_ref), do: Process.demonitor(state.conn_ref, [:flush])
      maybe_unsub(state.conn, state.used_subscribe?, "UNSUBSCRIBE", timeout)
      maybe_unsub(state.conn, state.used_psubscribe?, "PUNSUBSCRIBE", timeout)
      maybe_unsub(state.conn, state.used_ssubscribe?, "SUNSUBSCRIBE", timeout)
      Connection.close(state.conn)
    end

    :ok
  end

  defp maybe_unsub(_conn, false, _cmd, _timeout), do: :ok

  defp maybe_unsub(conn, true, cmd, timeout) do
    opcode = Opcodes.command_exec()
    _ = Connection.request(conn, opcode, %{"command" => cmd, "args" => []}, 1, timeout)
    :ok
  catch
    :exit, _reason -> :ok
  end

  defp pop_codec(opts) do
    case Keyword.pop(opts, :codec, Raw) do
      {codec, rest} -> {codec, rest}
    end
  end

  defp encode_message(message, Raw), do: message
  defp encode_message(message, codec), do: codec.encode(message)
end
