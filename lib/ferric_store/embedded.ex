defmodule FerricStore.Embedded do
  @moduledoc """
  Starts an embedded `ferricstore2` node and returns a connected FerricStore
  client whose `FerricStore.close/2` also stops the embedded node cleanly.

  ## Options

  Node options (handled by `FerricStore.EmbeddedNode`):

    * `:data_dir` (required) — durable data directory created if missing.
    * `:binary_path` — explicit path to `ferricstore2`; falls back to
      `FERRICSTORE_BINARY` and then `PATH`.
    * `:client_clock` — boolean (default `false`); leave `false` in production
      and enable only for deterministic tests supplying `now_ms`.
    * `:max_in_flight_bytes` — integer `1..0xFFFF_FFFF` (default 64 MiB), passed
      as `--max-node-inbound-bytes`.
    * `:node_args` — extra CLI flags (list of strings) appended to `ferricstore2`.
    * `:start_timeout` — milliseconds to wait for `READY` (default `30_000`).
    * `:stop_timeout` — milliseconds to wait after `SIGTERM` (default `10_000`).

  All other keyword options are forwarded to the connected native client.

  ## Scope

  Embedded `ferricstore2` nodes serve the Flow API (queues, workflows,
  `FLOW.QUERY`, `FLOW.HISTORY`, named values, schedules, governance/policies,
  and forks). They do not serve Redis-compatible KV/data structures, Streams,
  Pub/Sub, transactions, or legacy `FERRICSTORE.TELEMETRY` commands.
  """

  alias FerricStore.EmbeddedNode

  alias FerricStore.SDK.Native.{
    ClientOptions,
    ClientRequestAdmission,
    ClientRuntimeStarter,
    ClientSupervisor
  }

  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) when is_list(opts) do
    {node_opts, client_opts} = Keyword.split(opts, EmbeddedNode.option_keys())

    ClientSupervisor.start_link_with_starter(fn supervisor, owner, endpoint ->
      start_runtime(supervisor, owner, endpoint, node_opts, client_opts)
    end)
  end

  def start_link(opts), do: {:error, {:invalid_client_option, :options, opts}}

  @doc "Returns the `ferric://` URL of an embedded client started with `FerricStore.embedded/1`."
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
