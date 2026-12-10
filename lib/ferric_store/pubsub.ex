defmodule FerricStore.PubSub do
  @moduledoc """
  Standard and sharded Pub/Sub helpers (`PUBLISH`, `SPUBLISH`, `PUBSUB`, and
  dedicated `SUBSCRIBE` / `PSUBSCRIBE` / `SSUBSCRIBE` sessions).
  """

  alias FerricStore.Client
  alias FerricStore.Codec.Raw
  alias FerricStore.Protocol.Opcodes
  alias FerricStore.PubSub.Session
  alias FerricStore.SDK.Native.Connection

  @spec publish(pid(), binary(), term(), keyword()) :: term()
  def publish(client, channel, message, opts \\ []) when is_binary(channel) and is_list(opts) do
    {codec, command_opts} = pop_codec(opts)
    Client.command(client, "PUBLISH", [channel, encode_message(message, codec)], command_opts)
  end

  @doc "Publishes to a shard channel (`SPUBLISH`), separate from `PUBLISH`."
  @spec spublish(pid(), binary(), term(), keyword()) :: term()
  def spublish(client, channel, message, opts \\ []) when is_binary(channel) and is_list(opts) do
    {codec, command_opts} = pop_codec(opts)
    Client.command(client, "SPUBLISH", [channel, encode_message(message, codec)], command_opts)
  end

  @spec channels(pid(), binary() | nil, keyword()) :: term()
  def channels(client, pattern \\ nil, opts \\ []) do
    args = if is_binary(pattern), do: ["CHANNELS", pattern], else: ["CHANNELS"]
    Client.command(client, "PUBSUB", args, opts)
  end

  @spec numsub(pid(), [binary()], keyword()) :: term()
  def numsub(client, channels \\ [], opts \\ []) when is_list(channels),
    do: Client.command(client, "PUBSUB", ["NUMSUB" | channels], opts)

  @spec numpat(pid(), keyword()) :: term()
  def numpat(client, opts \\ []), do: Client.command(client, "PUBSUB", ["NUMPAT"], opts)

  @doc "Lists active shard channels (`PUBSUB SHARDCHANNELS`)."
  @spec shard_channels(pid(), binary() | nil, keyword()) :: term()
  def shard_channels(client, pattern \\ nil, opts \\ []) do
    args = if is_binary(pattern), do: ["SHARDCHANNELS", pattern], else: ["SHARDCHANNELS"]
    Client.command(client, "PUBSUB", args, opts)
  end

  @doc "Returns subscriber counts for shard channels (`PUBSUB SHARDNUMSUB`)."
  @spec shard_numsub(pid(), [binary()], keyword()) :: term()
  def shard_numsub(client, channels \\ [], opts \\ []) when is_list(channels),
    do: Client.command(client, "PUBSUB", ["SHARDNUMSUB" | channels], opts)

  @spec open_session(binary() | keyword() | map(), keyword()) :: GenServer.on_start()
  def open_session(target, opts \\ []), do: Session.start_link(target, opts)

  @doc "Returns a lazy `Stream` of `FerricStore.PubSub.Message` values from `session`."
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
