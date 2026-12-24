defmodule FerricStore.EmbeddedNode do
  @moduledoc """
  Runs a ferricstore2 node as a child process, without a client.

  `FerricStore.embedded/1` gives you the node and a client in one, and is what most
  applications want. Use this module to give one node to several clients, for example
  one for a whole test suite.

      {:ok, node} = FerricStore.EmbeddedNode.start_link(data_dir: "./.ferricstore")
      {:ok, client} = FerricStore.start_link(url: FerricStore.EmbeddedNode.url(node))

      :ok = FerricStore.close(client)
      :ok = FerricStore.EmbeddedNode.stop(node)

  The process that you get holds the program at the end of a pipe. When it ends, or
  when the whole BEAM is killed, the node stops and lets go of its directory.

  The struct is the state of that process and not for callers. Its fields are `:port`,
  the pipe; `:os_pid` and `:tcp_port`, the process id and the port of the node;
  `:url`, its address; `:data_dir`, its directory; `:stop_timeout`, how long it may
  take to stop; and `:stopped`, whether it has.
  """

  use GenServer

  alias FerricStore.EmbeddedNode.Process, as: NodeProcess

  @default_in_flight_bytes 64 * 1024 * 1024
  @max_in_flight_bytes 0xFFFF_FFFF
  @default_start_timeout 30_000
  @default_stop_timeout 10_000

  @option_keys [
    :data_dir,
    :binary_path,
    :node_args,
    :client_clock,
    :max_in_flight_bytes,
    :start_timeout,
    :stop_timeout
  ]

  defstruct [:port, :os_pid, :tcp_port, :url, :data_dir, :stop_timeout, stopped: false]

  @doc """
  The options of the node, as told apart from those of a client.

  `FerricStore.embedded/1` takes both in one list and splits them with this.

  ## Examples

      iex> :data_dir in FerricStore.EmbeddedNode.option_keys()
      true
  """
  @spec option_keys() :: [atom()]
  def option_keys, do: @option_keys

  @doc """
  Starts a node, linked to the caller, and returns `{:ok, node}` once it answers.

  Takes `:data_dir`, which is required, and the other options and errors that
  `FerricStore.Embedded.start_link/1` describes, without those of the client.

  ## Examples

      {:ok, node} =
        FerricStore.EmbeddedNode.start_link(data_dir: "./.ferricstore", start_timeout: 60_000)

      :ok = FerricStore.EmbeddedNode.stop(node)
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts) when is_list(opts), do: GenServer.start_link(__MODULE__, opts)

  @doc """
  Starts a node that is not linked to the caller.

  For a node that shall outlive the process that starts it, such as one for a whole
  test run. Stop it with `stop/2`. Options and errors are those of `start_link/1`.

  ## Examples

      {:ok, node} = FerricStore.EmbeddedNode.start(data_dir: "./.ferricstore")
      :ok = FerricStore.EmbeddedNode.stop(node)
  """
  @spec start(keyword()) :: GenServer.on_start()
  def start(opts) when is_list(opts), do: GenServer.start(__MODULE__, opts)

  @doc """
  Returns the address of the node, such as `"ferric://127.0.0.1:52114"`.

  ## Examples

      {:ok, client} = FerricStore.start_link(url: FerricStore.EmbeddedNode.url(node))
  """
  @spec url(pid()) :: binary()
  def url(node) when is_pid(node), do: GenServer.call(node, :url)

  @doc ~S"""
  Returns the TCP port of the node, which it picks when it starts.

  ## Examples

      port = FerricStore.EmbeddedNode.port(node)
      IO.puts("The node listens on 127.0.0.1:#{port}")
  """
  @spec port(pid()) :: pos_integer()
  def port(node) when is_pid(node), do: GenServer.call(node, :port)

  @doc """
  Returns the process id of the node in the operating system, or `nil` if it is not known.

  For looking at its memory and processor use.

  ## Examples

      pid = FerricStore.EmbeddedNode.os_pid(node)
      {_usage, 0} = System.cmd("ps", ["-o", "rss=", "-p", to_string(pid)])
  """
  @spec os_pid(pid()) :: pos_integer() | nil
  def os_pid(node) when is_pid(node), do: GenServer.call(node, :os_pid)

  @doc """
  Stops the node and waits until it has ended. Returns `:ok`, also if it had ended before.

  The node finishes what it is doing and closes its files. `timeout` is how many
  milliseconds the caller waits, `10_000` unless given.

  ## Examples

      :ok = FerricStore.EmbeddedNode.stop(node)
  """
  @spec stop(pid(), timeout()) :: :ok
  def stop(node, timeout \\ @default_stop_timeout) when is_pid(node) do
    GenServer.stop(node, :normal, timeout + 5_000)
  catch
    :exit, _reason -> :ok
  end

  @doc """
  Finds the program `ferricstore2`, as starting a node does.

  Returns `{:ok, path}` with the path you gave, else that of `FERRICSTORE_BINARY`, else
  that on the `PATH`. Returns `{:error, {:binary_not_found, message}}` if there is none.
  It does not check that the file is there or can run.

  ## Examples

      iex> FerricStore.EmbeddedNode.binary_path("/opt/ferricstore2/bin/ferricstore2")
      {:ok, "/opt/ferricstore2/bin/ferricstore2"}
  """
  @spec binary_path(binary() | nil) :: {:ok, binary()} | {:error, {:binary_not_found, binary()}}
  def binary_path(explicit \\ nil) do
    cond do
      is_binary(explicit) and explicit != "" ->
        {:ok, explicit}

      (env = System.get_env("FERRICSTORE_BINARY")) not in [nil, ""] ->
        {:ok, env}

      (found = System.find_executable("ferricstore2")) != nil ->
        {:ok, found}

      true ->
        {:error,
         {:binary_not_found,
          "no ferricstore2 binary found: pass :binary_path, set FERRICSTORE_BINARY, or put ferricstore2 on PATH"}}
    end
  end

  @impl true
  def init(opts) do
    Process.flag(:trap_exit, true)

    with {:ok, cfg} <- validate_options(opts),
         :ok <- File.mkdir_p(cfg.data_dir),
         {:ok, port, os_pid} <- NodeProcess.open(cfg.binary, build_args(cfg)),
         {:ok, tcp_port} <- NodeProcess.await_ready(port, os_pid, cfg.start_timeout, cfg.binary) do
      {:ok,
       %__MODULE__{
         port: port,
         os_pid: os_pid,
         tcp_port: tcp_port,
         url: "ferric://127.0.0.1:#{tcp_port}",
         data_dir: cfg.data_dir,
         stop_timeout: cfg.stop_timeout
       }}
    else
      {:error, reason} -> {:error, reason}
    end
  end

  @impl true
  def handle_call(:url, _from, state), do: {:reply, state.url, state}
  def handle_call(:port, _from, state), do: {:reply, state.tcp_port, state}
  def handle_call(:os_pid, _from, state), do: {:reply, state.os_pid, state}

  @impl true
  def handle_info({port, {:exit_status, _code}}, %{port: port} = state),
    do: {:noreply, %{state | port: nil, stopped: true}}

  def handle_info({port, {:data, _chunk}}, %{port: port} = state), do: {:noreply, state}
  def handle_info(_message, state), do: {:noreply, state}

  @impl true
  def terminate(_reason, %{stopped: true}), do: :ok

  def terminate(_reason, state) do
    NodeProcess.stop(state.port, state.os_pid, state.stop_timeout)
  end

  defp build_args(cfg) do
    [
      "--data-dir",
      cfg.data_dir,
      "--host",
      "127.0.0.1",
      "--port",
      "0",
      "--client-clock",
      if(cfg.client_clock, do: "true", else: "false"),
      "--max-node-inbound-bytes",
      Integer.to_string(cfg.max_in_flight_bytes)
    ] ++ cfg.node_args
  end

  defp validate_options(opts) do
    with {:ok, data_dir} <- require_data_dir(Keyword.get(opts, :data_dir)),
         {:ok, binary} <- binary_path(Keyword.get(opts, :binary_path)),
         {:ok, in_flight} <-
           validate_in_flight(Keyword.get(opts, :max_in_flight_bytes, @default_in_flight_bytes)),
         {:ok, node_args} <- validate_node_args(Keyword.get(opts, :node_args, [])),
         {:ok, client_clock} <-
           validate_boolean(:client_clock, Keyword.get(opts, :client_clock, false)),
         {:ok, start_timeout} <-
           validate_pos_int(
             :start_timeout,
             Keyword.get(opts, :start_timeout, @default_start_timeout)
           ),
         {:ok, stop_timeout} <-
           validate_pos_int(
             :stop_timeout,
             Keyword.get(opts, :stop_timeout, @default_stop_timeout)
           ) do
      {:ok,
       %{
         data_dir: Path.expand(data_dir),
         binary: binary,
         max_in_flight_bytes: in_flight,
         node_args: node_args,
         client_clock: client_clock,
         start_timeout: start_timeout,
         stop_timeout: stop_timeout
       }}
    end
  end

  defp require_data_dir(dir) when is_binary(dir) and dir != "", do: {:ok, dir}
  defp require_data_dir(dir), do: {:error, {:invalid_embedded_option, :data_dir, dir}}

  defp validate_in_flight(value)
       when is_integer(value) and value >= 1 and value <= @max_in_flight_bytes,
       do: {:ok, value}

  defp validate_in_flight(value),
    do: {:error, {:invalid_embedded_option, :max_in_flight_bytes, value}}

  defp validate_node_args(args) when is_list(args) do
    if Enum.all?(args, &is_binary/1),
      do: {:ok, args},
      else: {:error, {:invalid_embedded_option, :node_args, args}}
  end

  defp validate_node_args(args), do: {:error, {:invalid_embedded_option, :node_args, args}}

  defp validate_boolean(_key, value) when is_boolean(value), do: {:ok, value}
  defp validate_boolean(key, value), do: {:error, {:invalid_embedded_option, key, value}}

  defp validate_pos_int(_key, value) when is_integer(value) and value > 0, do: {:ok, value}
  defp validate_pos_int(key, value), do: {:error, {:invalid_embedded_option, key, value}}
end
