defmodule FerricStore.Client do
  @moduledoc """
  The client behind `FerricStore`, for code that takes the client module as a setting.

  `FerricStore` has the same functions and more, and is the one to use. This module is
  what it calls; it adds `native/4`, a request of the native protocol by its name.

      {:ok, client} = FerricStore.Client.start_link(url: "ferric://127.0.0.1:6388")
      _price = FerricStore.Client.native(client, :get, %{"key" => "price:mug"})
  """

  alias FerricStore.{AsyncDelivery, AsyncRequest}
  alias FerricStore.AsyncRequestRuntime
  alias FerricStore.Error
  alias FerricStore.FailureFormatter
  alias FerricStore.NativeRequestRuntime
  alias FerricStore.RequestOptions
  alias FerricStore.Result
  alias FerricStore.RouteKey
  alias FerricStore.SDK.Native.Client, as: NativeClient
  alias FerricStore.SDK.Native.ClientOptions
  alias FerricStore.SDK.Native.ClientSupervisor

  @default_url "ferric://127.0.0.1:6388"
  @default_timeout 5_000
  @pipeline_request_option_keys [:timeout, :call_timeout, :idempotent, :lane_id]
  @pipeline_option_keys [:return, :request_context]
  @pipeline_supported_option_keys Enum.uniq(
                                    @pipeline_option_keys ++ @pipeline_request_option_keys
                                  )

  @doc """
  Lets a supervisor start the client: `{FerricStore.Client, options}`.

  The same as `FerricStore.child_spec/1`, with another id, so that both can be in one
  supervisor.

  ## Examples

      children = [
        {FerricStore.Client, url: "ferric://127.0.0.1:6388"}
      ]

      {:ok, _supervisor} = Supervisor.start_link(children, strategy: :one_for_one)
  """
  @spec child_spec(keyword() | binary()) :: Supervisor.child_spec()
  def child_spec(opts) do
    %{
      id: __MODULE__,
      start: {__MODULE__, :start_link, [opts]},
      restart: :permanent,
      shutdown: :infinity,
      type: :supervisor
    }
  end

  @doc """
  Connects to a server and returns `{:ok, client}`.

  See `FerricStore.start_link/1` for the options.

  ## Examples

      {:ok, _client} = FerricStore.Client.start_link("ferric://127.0.0.1:6388")
  """
  @spec start_link(keyword() | binary()) :: GenServer.on_start()
  def start_link(opts \\ [])

  def start_link(url) when is_binary(url), do: NativeClient.from_url(url)

  def start_link(opts) do
    with {:ok, {url, opts}} <- ClientOptions.take_url(opts) do
      start_with_url(url, opts)
    end
  end

  @doc """
  Connects to a server and returns the client itself, or raises `FerricStore.Error`.

  See `FerricStore.connect!/1`.

  ## Examples

      _client = FerricStore.Client.connect!(url: "ferric://127.0.0.1:6388")
  """
  @spec connect!(keyword() | binary()) :: pid()
  def connect!(opts \\ []) do
    case start_link(opts) do
      {:ok, client} ->
        client

      {:error, reason} ->
        raise Error,
          message: "connect failed: #{FailureFormatter.inspect_term(reason)}",
          raw: reason
    end
  end

  @doc """
  Closes the client and its connections, waiting at most `timeout` milliseconds.

  See `FerricStore.close/1`.

  ## Examples

      :ok = FerricStore.Client.close(client)
  """
  @spec close(pid(), timeout()) :: :ok | {:error, term()}
  def close(client, timeout \\ @default_timeout), do: NativeClient.close(client, timeout)

  @doc """
  Sends any server command by name and returns its reply.

  See `FerricStore.command/4`.

  ## Examples

      _seconds = FerricStore.Client.command(client, "TTL", ["session:8f2c"])
  """
  def command(client, command, args \\ [], opts \\ []) do
    case RouteKey.from_options(opts, [:key, :route_key]) do
      {:ok, key} ->
        opts = opts |> request_opts() |> Keyword.put(:key, key)
        client |> NativeClient.command_exec(command, args, opts) |> Result.unwrap()

      :none ->
        client |> NativeClient.command_exec(command, args, request_opts(opts)) |> Result.unwrap()

      {:error, reason} ->
        Result.error(reason)
    end
  end

  @doc """
  Sends several commands in one message and returns all answers in order.

  See `FerricStore.pipeline/3` for the options and the shape of an answer.

  ## Examples

      [%{"status" => "ok", "value" => _price}] =
        FerricStore.Client.pipeline(client, [["GET", "price:mug"]])
  """
  def pipeline(client, commands, opts \\ []) do
    case pipeline_options(opts) do
      {:ok, pipeline_options, request_options} ->
        client
        |> NativeClient.pipeline(commands, pipeline_options, request_options)
        |> Result.unwrap()

      {:error, reason} ->
        Result.error(reason)
    end
  end

  @doc """
  Sends several commands and returns at once, with a handle for `await/2`.

  See `FerricStore.async_pipeline/3`.

  ## Examples

      request = FerricStore.Client.async_pipeline(client, [["GET", "price:mug"]])
      [%{"status" => "ok"}] = FerricStore.Client.await(request)
  """
  def async_pipeline(client, commands, opts \\ []) do
    source = async_source(client)

    case pipeline_options(opts) do
      {:ok, pipeline_options, request_options} ->
        client
        |> NativeClient.async_pipeline(commands, pipeline_options, request_options)
        |> then(&async_handle(client, source, &1))

      {:error, reason} ->
        async_error_handle(client, reason)
    end
  end

  @doc """
  Sends one request of the native protocol and waits for the answer.

  For tools and for operations the SDK has no function for. `opcode` is the name of the
  operation, such as `:get`, or its number; `payload` is its map of fields. The client
  finds the node by the `"key"` of the payload; `:key` or `:route_key` names another.

  Returns the value, or `{:error, %FerricStore.Error{}}`. Other options: `:timeout`,
  `:call_timeout`, `:lane_id`, `:endpoint`.

  ## Examples

      _price = FerricStore.Client.native(client, :get, %{"key" => "price:mug"})
  """
  def native(client, opcode, payload, opts \\ []) do
    client |> NativeRequestRuntime.request(opcode, payload, opts) |> Result.unwrap()
  end

  @doc false
  def native_batch(client, opcode, payload, item_count, opts) do
    client
    |> NativeClient.request_trusted_batch(opcode, payload, item_count, request_opts(opts))
    |> Result.unwrap()
  end

  @doc """
  Sends one request of the native protocol and returns at once.

  See `FerricStore.async_native/4`.

  ## Examples

      request = FerricStore.Client.async_native(client, :get, %{"key" => "price:mug"})
      _price = FerricStore.Client.await(request)
  """
  def async_native(client, opcode, payload, opts \\ []) do
    source = async_source(client)

    case NativeRequestRuntime.async_request(client, opcode, payload, opts) do
      {:ok, ref} -> async_handle(client, source, ref)
      {:error, reason} -> async_error_handle(client, reason)
    end
  end

  @doc """
  Waits for the answer to an asynchronous request, 5 seconds unless `timeout` says
  otherwise, and cancels it after that.

  See `FerricStore.await/2`.

  ## Examples

      request = FerricStore.Client.async_native(client, :get, %{"key" => "price:mug"})
      _price = FerricStore.Client.await(request, 1_000)
  """
  def await(request, timeout \\ @default_timeout)
  def await(request, timeout), do: AsyncRequestRuntime.await(request, timeout)

  @doc """
  Looks whether the answer to an asynchronous request is there, and leaves it running.

  Returns `{:ok, value}` or `nil`. See `FerricStore.yield/2`.

  ## Examples

      request = FerricStore.Client.async_native(client, :get, %{"key" => "price:mug"})
      _answer_or_nil = FerricStore.Client.yield(request, 100)
  """
  def yield(request, timeout \\ 0)
  def yield(request, timeout), do: AsyncRequestRuntime.yield(request, timeout)

  @doc """
  Gives up an asynchronous request whose answer is no longer wanted.

  `timeout` is how many milliseconds the client may take to do so, 5 seconds unless
  given. See `FerricStore.cancel_async/1`.

  ## Examples

      request = FerricStore.Client.async_native(client, :get, %{"key" => "report:huge"})
      :ok = FerricStore.Client.cancel_async(request)
  """
  def cancel_async(request, timeout \\ @default_timeout)
  def cancel_async(request, timeout), do: AsyncRequestRuntime.cancel(request, timeout)

  defp start_with_url(nil, opts) do
    if Keyword.has_key?(opts, :seeds),
      do: NativeClient.start_link(opts),
      else: NativeClient.from_url(@default_url, opts)
  end

  defp start_with_url(url, opts), do: NativeClient.from_url(url, opts)

  defp request_opts(opts), do: Keyword.drop(opts, [:key, :route_key])

  defp pipeline_options(opts) do
    case RequestOptions.validate(opts) do
      :ok -> split_pipeline_options(opts)
      {:error, {key, value}} -> {:error, {:invalid_request_option, key, value}}
    end
  end

  defp split_pipeline_options(opts) do
    case Enum.find(opts, fn {key, _value} -> key not in @pipeline_supported_option_keys end) do
      nil ->
        {:ok, Keyword.take(opts, @pipeline_option_keys),
         Keyword.take(opts, @pipeline_request_option_keys)}

      {key, value} ->
        {:error, {:invalid_pipeline_option, key, value}}
    end
  end

  defp async_handle(client, source, ref),
    do: %AsyncRequest{client: client, source: source, ref: ref, owner: self()}

  defp async_error_handle(client, reason) do
    ref = AsyncDelivery.new()
    AsyncDelivery.deliver(ref, AsyncRequest, {:error, reason})
    async_handle(client, self(), ref)
  end

  defp async_source(client) when is_pid(client) do
    case ClientSupervisor.coordinator(client) do
      {:ok, coordinator} -> coordinator
      _unavailable -> client
    end
  end

  defp async_source(_invalid), do: self()
end
