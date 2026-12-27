defmodule FerricStore.SDK.Native.Client do
  @moduledoc """
  The client itself, with requests that do not wait for their answer.

  `FerricStore.SDK` and `FerricStore` call this module; use those. Come here only to send
  a request and take its answer as a message, in a process that must not block, such as
  a `GenServer`.

      ref = FerricStore.SDK.Native.Client.async_request(client, :get, %{"key" => "price:mug"})

      receive do
        {FerricStore.AsyncRequest, ^ref, {:ok, price}} -> price
        {FerricStore.AsyncRequest, ^ref, {:error, reason}} -> {:error, reason}
      end

  The answer comes to the process that sent the request, always exactly one, unless you
  cancel it with `cancel_async/4`.
  """

  alias FerricStore.ClientIdentity
  alias FerricStore.HTTP.Client, as: HTTPClient
  alias FerricStore.SDK.ClientTransport
  alias FerricStore.SDK.Native.{ClientBatchRequests, ClientRequests, PipelineRequests, Topology}

  @default_timeout 5_000

  @doc """
  Lets a supervisor start the client. Takes the options of `start_link/1`.

  ## Examples

      children = [
        {FerricStore.SDK.Native.Client, seeds: [{"127.0.0.1", 6388}]}
      ]

      {:ok, _supervisor} = Supervisor.start_link(children, strategy: :one_for_one)
  """
  @spec child_spec(keyword()) :: Supervisor.child_spec()
  def child_spec(opts) when is_list(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      restart: :permanent,
      shutdown: :infinity,
      type: :supervisor
    }
  end

  @doc """
  Connects to a cluster by the addresses of its nodes. Returns `{:ok, client}`.

  Unlike `FerricStore.start_link/1` it takes no `:url`: give `:seeds`, a list of
  `{host, port}`. The other options are the same. For a URL use `from_url/2`.

  ## Examples

      {:ok, _client} = FerricStore.SDK.Native.Client.start_link(seeds: [{"127.0.0.1", 6388}])
  """
  @spec start_link(keyword()) :: GenServer.on_start()
  def start_link(opts), do: ClientRequests.start_link(opts)

  @doc """
  Closes the client and its connections. See `FerricStore.SDK.close/2`.

  ## Examples

      :ok = FerricStore.SDK.Native.Client.close(client)
  """
  @spec close(pid(), timeout()) ::
          :ok | {:error, {:invalid_client, atom()} | {:close_failed, term()}}
  def close(client, timeout \\ @default_timeout), do: ClientRequests.close(client, timeout)

  @doc """
  Gives up a request that `async_request/4` and its like sent.

  `owner` is the process that sent it, and `ref` what the function returned. No message
  comes after this returned `:ok`; one that came before stays in the mailbox. The server
  may have done the work. If the cancelled call was an endless blocking wait
  (`block_ms: 0` on a claim), the client gracefully retires and drains that connection
  when needed so abandoned waits do not pin lanes.

  ## Examples

      ref = FerricStore.SDK.Native.Client.async_request(client, :get, %{"key" => "report:huge"})
      :ok = FerricStore.SDK.Native.Client.cancel_async(client, self(), ref)
  """
  @spec cancel_async(term(), term(), term(), term()) ::
          :ok | {:error, {:cancel_failed, term()}}
  def cancel_async(client, owner, ref, timeout \\ @default_timeout)

  def cancel_async(client, owner, ref, timeout)
      when is_pid(client) and is_pid(owner) and is_reference(ref),
      do: cancel_for_transport(client, owner, ref, timeout)

  def cancel_async(client, _owner, _ref, _timeout) when not is_pid(client),
    do: invalid_cancellation(:invalid_client)

  def cancel_async(_client, owner, _ref, _timeout) when not is_pid(owner),
    do: invalid_cancellation(:invalid_owner)

  def cancel_async(_client, _owner, _ref, _timeout),
    do: invalid_cancellation(:invalid_reference)

  @doc """
  Connects to a server by its URL. See `FerricStore.SDK.from_url/2`.

  ## Examples

      {:ok, _client} = FerricStore.SDK.Native.Client.from_url("ferric://127.0.0.1:6388")
  """
  @spec from_url(binary(), keyword()) :: GenServer.on_start()
  def from_url(url, opts \\ []), do: ClientTransport.from_url(url, opts)

  @doc """
  Asks the server to tell this process about events. See `FerricStore.SDK.subscribe_events/3`.

  Retained for semver compatibility; unsupported on `ferricstore2`.

  ## Examples

      {:ok, _reply} = FerricStore.SDK.Native.Client.subscribe_events(client, ["FLOW_WAKE"])
  """
  @spec subscribe_events(pid(), [term()], keyword()) :: {:ok, term()} | {:error, term()}
  def subscribe_events(client, events \\ [], opts \\ []),
    do: ClientRequests.event_subscription(client, :subscribe, events, opts)

  @doc """
  Stops events that `subscribe_events/3` asked for.

  ## Examples

      {:ok, _reply} = FerricStore.SDK.Native.Client.unsubscribe_events(client, ["FLOW_WAKE"])
  """
  @spec unsubscribe_events(pid(), [term()], keyword()) :: {:ok, term()} | {:error, term()}
  def unsubscribe_events(client, events \\ [], opts \\ []),
    do: ClientRequests.event_subscription(client, :unsubscribe, events, opts)

  @doc """
  Waits for the next event of this client, or returns `nil`. See
  `FerricStore.SDK.await_event/2`.

  ## Examples

      _event_or_nil = FerricStore.SDK.Native.Client.await_event(client, 100)
  """
  @spec await_event(pid(), timeout()) ::
          {:ok, map()}
          | {:error, :client_closed | {:client_unavailable, :invalid_client}}
          | {:error, {:invalid_timeout, term()}}
          | nil
  def await_event(client, timeout \\ @default_timeout),
    do: ClientRequests.await_event(client, timeout)

  @doc """
  Asks the server for a sign of life. Returns `{:ok, message}`.

  ## Examples

      {:ok, "PONG"} = FerricStore.SDK.Native.Client.ping(client)
  """
  @spec ping(pid(), term(), keyword()) :: {:ok, term()} | {:error, term()}
  def ping(client, message \\ "PONG", opts \\ []),
    do: ClientRequests.ping(client, message, opts)

  @doc """
  Sends any server command by name. See `FerricStore.SDK.command/4`.

  ## Examples

      {:ok, _seconds} = FerricStore.SDK.Native.Client.command_exec(client, "TTL", ["session:8f2c"])
  """
  @spec command_exec(pid(), binary(), list(), keyword()) :: {:ok, term()} | {:error, term()}
  def command_exec(client, command, args \\ [], opts \\ []),
    do: ClientRequests.command_exec(client, command, args, opts)

  @doc """
  Sends several commands in one message and returns all answers.

  What `FerricStore.pipeline/3` calls, with its options in two lists: first those of the
  pipeline, `:return` and `:request_context`, then those of the request, `:timeout`,
  `:call_timeout` and `:lane_id`. Returns `{:ok, answers}`.

  ## Examples

      {:ok, [["ok", _price]]} =
        FerricStore.SDK.Native.Client.pipeline(
          client,
          [["GET", "price:mug"]],
          [return: :compact],
          timeout: 1_000
        )
  """
  @spec pipeline(pid(), list(), keyword(), keyword()) :: {:ok, term()} | {:error, term()}
  def pipeline(client, commands, pipeline_options, opts),
    do: PipelineRequests.request(client, commands, pipeline_options, opts)

  @doc """
  Sends several commands and returns a reference at once.

  The options are those of `pipeline/4`. The answer comes as the message
  `{FerricStore.AsyncRequest, reference, result}`.

  ## Examples

      ref = FerricStore.SDK.Native.Client.async_pipeline(client, [["GET", "price:mug"]], [], [])

      receive do
        {FerricStore.AsyncRequest, ^ref, {:ok, [%{"value" => price}]}} -> price
      end
  """
  @spec async_pipeline(pid(), list(), keyword(), keyword()) :: reference()
  def async_pipeline(client, commands, pipeline_options, opts),
    do: PipelineRequests.async_request(client, commands, pipeline_options, opts)

  @doc """
  Sends a request of the native protocol and waits for the answer. See
  `FerricStore.SDK.request/4`.

  ## Examples

      {:ok, _shards} = FerricStore.SDK.Native.Client.request(client, :shards)
  """
  @spec request(pid(), non_neg_integer() | atom() | binary(), term(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def request(client, opcode, payload \\ %{}, opts \\ []),
    do: ClientRequests.request(client, opcode, payload, opts)

  @doc false
  @spec request_trusted_batch(
          pid(),
          non_neg_integer() | atom() | binary(),
          term(),
          non_neg_integer(),
          keyword()
        ) ::
          {:ok, term()} | {:error, term()}
  def request_trusted_batch(client, opcode, payload, item_count, opts),
    do: ClientBatchRequests.request_trusted(client, opcode, payload, item_count, opts)

  @doc """
  Sends a request of the native protocol and returns a reference at once.

  The answer comes as the message `{FerricStore.AsyncRequest, reference, result}`, with
  `{:ok, value}` or `{:error, reason}` as the result. A mistake in the arguments comes the
  same way. The options are those of `request/4`.

  ## Examples

      ref = FerricStore.SDK.Native.Client.async_request(client, :get, %{"key" => "price:mug"})

      receive do
        {FerricStore.AsyncRequest, ^ref, {:ok, price}} -> price
      end
  """
  @spec async_request(pid(), non_neg_integer() | atom() | binary(), term(), keyword()) ::
          reference()
  def async_request(client, opcode, payload \\ %{}, opts \\ []),
    do: ClientRequests.async_request(client, opcode, payload, opts)

  @doc """
  Sends a request to the node that holds a key. See `FerricStore.SDK.request_by_key/5`.

  ## Examples

      {:ok, _price} =
        FerricStore.SDK.Native.Client.request_by_key(client, :get, "price:mug", %{
          "key" => "price:mug"
        })
  """
  @spec request_by_key(pid(), non_neg_integer() | atom() | binary(), binary(), map(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def request_by_key(client, opcode, key, payload, opts \\ []),
    do: ClientRequests.request_by_key(client, opcode, key, payload, opts)

  @doc """
  Sends a request to the node that holds a key, and returns a reference at once.

  The answer comes as with `async_request/4`.

  ## Examples

      ref =
        FerricStore.SDK.Native.Client.async_request_by_key(client, :get, "price:mug", %{
          "key" => "price:mug"
        })

      receive do
        {FerricStore.AsyncRequest, ^ref, {:ok, price}} -> price
      end
  """
  @spec async_request_by_key(
          pid(),
          non_neg_integer() | atom() | binary(),
          binary(),
          map(),
          keyword()
        ) :: reference()
  def async_request_by_key(client, opcode, key, payload, opts \\ []),
    do: ClientRequests.async_request_by_key(client, opcode, key, payload, opts)

  @doc """
  Splits keys by the node that holds them and sends one request for each group. See
  `FerricStore.SDK.request_by_keys/5`.

  ## Examples

      {:ok, [%{value: _prices, indexes: _places} | _]} =
        FerricStore.SDK.Native.Client.request_by_keys(
          client,
          :mget,
          ["price:mug", "price:cup"],
          fn keys -> %{"keys" => keys} end
        )
  """
  @spec request_by_keys(
          pid(),
          non_neg_integer() | atom() | binary(),
          [binary()],
          ([binary()] -> map()),
          keyword()
        ) :: {:ok, [map()]} | {:error, term()}
  def request_by_keys(client, opcode, keys, payload_builder, opts \\ []) do
    ClientRequests.request_by_items(
      client,
      opcode,
      keys,
      & &1,
      payload_builder,
      opts
    )
  end

  @doc """
  Splits items by the node that holds their key and sends one request for each group. See
  `FerricStore.SDK.request_by_items/6`.

  ## Examples

      {:ok, _groups} =
        FerricStore.SDK.Native.Client.request_by_items(
          client,
          :mget,
          [%{sku: "mug"}, %{sku: "cup"}],
          fn product -> "price:" <> product.sku end,
          fn products -> %{"keys" => Enum.map(products, &("price:" <> &1.sku))} end
        )
  """
  @spec request_by_items(
          pid(),
          non_neg_integer() | atom() | binary(),
          list(),
          (term() -> binary()),
          (list() -> map()),
          keyword()
        ) :: {:ok, [map()]} | {:error, term()}
  def request_by_items(client, opcode, items, key_fun, payload_builder, opts \\ []) do
    ClientRequests.request_by_items(
      client,
      opcode,
      items,
      key_fun,
      payload_builder,
      opts
    )
  end

  @doc """
  Returns what the client knows about the cluster. See `FerricStore.SDK.topology/1`.

  ## Examples

      %{shard_count: _shards} = FerricStore.SDK.Native.Client.topology(client)
  """
  @spec topology(pid()) :: Topology.t() | {:error, term()}
  def topology(client), do: ClientRequests.topology(client)

  @doc """
  Says where a key lives, without asking the server. See `FerricStore.SDK.route/2`.

  ## Examples

      {:ok, %{slot: _slot}} = FerricStore.SDK.Native.Client.route(client, "price:mug")
  """
  @spec route(pid(), term()) :: {:ok, map()} | {:error, term()}
  def route(client, key), do: ClientRequests.route(client, key)

  @doc """
  Asks the cluster again which node holds which keys. See
  `FerricStore.SDK.refresh_topology/2`.

  ## Examples

      :ok = FerricStore.SDK.Native.Client.refresh_topology(client)
  """
  @spec refresh_topology(pid(), timeout()) :: :ok | {:error, term()}
  def refresh_topology(client, timeout \\ @default_timeout),
    do: ClientRequests.refresh_topology(client, timeout)

  defp invalid_cancellation(reason),
    do: {:error, {:cancel_failed, {:invalid_async_request, reason}}}

  defp cancel_for_transport(client, owner, ref, timeout) do
    case ClientIdentity.type(client) do
      :http -> HTTPClient.cancel(client, owner, ref, timeout)
      _native -> ClientRequests.cancel_async(client, owner, ref, timeout)
    end
  end
end
