defmodule FerricStore.Embedded do
  @moduledoc """
  Runs a ferricstore2 node as a child process of this application, with a client that
  is connected to it.

  Use it for development, for tests, and for an application on one machine that needs
  durable work but no server to look after. `FerricStore.embedded/1` is the short form.

      {:ok, client} = FerricStore.Embedded.start_link(data_dir: "./.ferricstore")

      emails = FerricStore.Queue.new(client, "email")
      FerricStore.Queue.enqueue(emails, "welcome:user-42", payload: "user-42")

      :ok = FerricStore.close(client)

  What a call wrote is in `:data_dir` when the call returns, and is there after a
  restart, a crash included. The node listens on `127.0.0.1`, on a port it picks.
  `FerricStore.close/1` stops it, and so does the end of this BEAM, `kill -9` included.

  Only one node can have a directory open. Two applications that share work need a
  server of their own; the functions are the same.

  ## The program

  The SDK does not contain the program `ferricstore2`. It looks for it in this order:
  the option `:binary_path`, the environment variable `FERRICSTORE_BINARY`, and
  `ferricstore2` on the `PATH`.

  ## What it can do

  Everything about Flows: queues, workflows, queries, history, schedules, limits. It has
  no key-value functions, no Pub/Sub and no cluster commands of FerricStore.
  """

  alias FerricStore.EmbeddedNode

  alias FerricStore.SDK.Native.{
    ClientOptions,
    ClientRequestAdmission,
    ClientRuntimeStarter,
    ClientSupervisor
  }

  @doc """
  Starts a node and returns `{:ok, client}` once it answers.

  It takes these options; any other goes to the client, see `FerricStore.start_link/1`.

    * `:data_dir` - the directory for the data. Required. Made if it is not there.
    * `:binary_path` - where the program is. Without it, see above.
    * `:start_timeout` - milliseconds the node may take to start, `30_000` unless given.
      Opening a large directory takes longer.
    * `:stop_timeout` - milliseconds the node may take to stop, `10_000` unless given.
      Then it is killed, which loses nothing that was answered.
    * `:max_in_flight_bytes` - how many bytes of requests the node holds at a time,
      64 MiB unless given. Requests above it wait until others are answered.
    * `:client_clock` - `true` lets a call set its own `:now_ms`, so that a test can move
      the time. `false` unless given. Never use it in production.
    * `:node_args` - more arguments for the program, as a list of texts.

  Returns `{:error, {:binary_not_found, message}}` without a program,
  `{:error, {:node_exited_before_ready, status, output}}` when the node could not start,
  and `{:error, {:start_timeout, milliseconds, program, output}}` when it was not ready in
  time. The latter also comes when another node has the directory: the new one waits for
  it.

  ## Examples

      case FerricStore.Embedded.start_link(data_dir: "./.ferricstore") do
        {:ok, client} -> client
        {:error, {:binary_not_found, message}} -> raise message
        {:error, reason} -> raise "the node did not start: " <> inspect(reason)
      end
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) when is_list(opts) do
    {node_opts, client_opts} = Keyword.split(opts, EmbeddedNode.option_keys())

    ClientSupervisor.start_link_with_starter(fn supervisor, owner, endpoint ->
      start_runtime(supervisor, owner, endpoint, node_opts, client_opts)
    end)
  end

  def start_link(opts), do: {:error, {:invalid_client_option, :options, opts}}

  @doc """
  Returns the address of the node behind an embedded client.

  For a second client, or for another program on this machine that shall use the same
  node. Raises `ArgumentError` for a client that has no node of its own.

  ## Examples

      {:ok, client} = FerricStore.embedded(data_dir: "./.ferricstore")
      "ferric://127.0.0.1:" <> _port = FerricStore.Embedded.url(client)
  """
  @spec url(pid()) :: binary()
  def url(client) when is_pid(client) do
    case Enum.find(
           Supervisor.which_children(client),
           &match?({:embedded_node, pid, _, _} when is_pid(pid), &1)
         ) do
      {:embedded_node, node_pid, _type, _modules} -> EmbeddedNode.url(node_pid)
      nil -> raise ArgumentError, "client #{inspect(client)} does not supervise an embedded node"
    end
  end

  defp start_runtime(supervisor, owner, endpoint, node_opts, client_opts) do
    with {:ok, node_pid} <- start_node_child(supervisor, node_opts),
         {:ok, merged} <- ClientOptions.merge_url(EmbeddedNode.url(node_pid), client_opts),
         :ok <- ClientRequestAdmission.validate_client_options(merged) do
      ClientRuntimeStarter.start(supervisor, owner, endpoint, merged)
    else
      {:error, reason} ->
        stop_supervisor(supervisor)
        {:error, reason}
    end
  end

  defp start_node_child(supervisor, node_opts) do
    stop_timeout = Keyword.get(node_opts, :stop_timeout, 10_000)

    spec = %{
      id: :embedded_node,
      start: {EmbeddedNode, :start_link, [node_opts]},
      restart: :temporary,
      significant: true,
      shutdown: stop_timeout + 5_000,
      type: :worker
    }

    case Supervisor.start_child(supervisor, spec) do
      {:ok, pid} -> {:ok, pid}
      {:error, {reason, _child}} -> {:error, reason}
      {:error, reason} -> {:error, reason}
    end
  end

  defp stop_supervisor(supervisor) do
    if Process.alive?(supervisor), do: Supervisor.stop(supervisor, :normal), else: :ok
  catch
    :exit, _reason -> :ok
  end
end
