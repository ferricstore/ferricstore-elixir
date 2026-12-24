defmodule FerricStore.SDK.Invocation do
  @moduledoc """
  Calls functions that are defined on a FerricStore Enterprise server.

  An *invocation definition* says what to run and with which rules. An *invocation* is
  one run of it. **This needs the Enterprise edition**: other servers do not know these
  commands and answer with an error.

      {:ok, _reply} =
        FerricStore.SDK.Invocation.put_definition(client, %{"name" => "resize-image"})

      {:ok, _invocation} =
        FerricStore.SDK.Invocation.create(client, "resize-image", %{"image" => "cat.jpg"},
          idempotency_key: "upload-551"
        )

  Every function also takes the options `:timeout` and `:call_timeout`, in milliseconds,
  as in `FerricStore.SDK.KV`, and `:request_context`, a map that a trusted proxy adds
  about its caller. What a definition may hold is in the manual of the Enterprise server.
  """

  alias FerricStore.{DeadlineBudget, RequestContext}

  alias FerricStore.SDK.{
    InvocationInput,
    InvocationOptions,
    Native.Client,
    Native.PreparedRequests
  }

  @envelope_option_keys [:context, :idempotency_key, :scope]

  @typedoc """
  A client of `FerricStore.start_link/1` or `FerricStore.SDK.start_link/1`.
  """
  @type client :: pid()

  @typedoc """
  What every function returns: the reply of the server, or why there is none.
  """
  @type response :: {:ok, term()} | {:error, term()}

  @doc """
  Stores a definition, in place of one with the same name.

  `definition` is a map, which is sent as JSON, or a JSON text.

  ## Examples

      {:ok, _reply} =
        FerricStore.SDK.Invocation.put_definition(client, %{"name" => "resize-image"})
  """
  @spec put_definition(client(), map() | binary(), keyword()) :: response()
  def put_definition(client, definition, opts \\ []) do
    with :ok <- InvocationOptions.validate(opts),
         {:ok, context} <- request_context(opts),
         {:ok, definition} <-
           InvocationInput.definition(definition, RequestContext.budget(context)) do
      command_with_context(client, "INVOCATION.DEFINITION.PUT", [definition], context)
    end
  end

  @doc """
  Reads one definition by its name.

  ## Examples

      {:ok, _definition} = FerricStore.SDK.Invocation.get_definition(client, "resize-image")
  """
  @spec get_definition(client(), binary(), keyword()) :: response()
  def get_definition(client, name, opts \\ []) do
    with :ok <- InvocationOptions.validate(opts),
         {:ok, name} <- InvocationInput.nonempty_binary(name, :get_definition, :name) do
      read_command(client, "INVOCATION.DEFINITION.GET", [name], opts)
    end
  end

  @doc """
  Lists all definitions.

  ## Examples

      {:ok, _definitions} = FerricStore.SDK.Invocation.list_definitions(client)
  """
  @spec list_definitions(client(), keyword()) :: response()
  def list_definitions(client, opts \\ []) do
    with :ok <- InvocationOptions.validate(opts) do
      read_command(client, "INVOCATION.DEFINITION.LIST", [], opts)
    end
  end

  @doc """
  Starts one run of a definition.

  `attrs` is a map of input, stored with the run. Options besides the common ones:

    * `:idempotency_key` - a text of your own that names this call. Sent again with the
      same key, it does not start a second run.
    * `:context` - a map about the caller that is stored with the run, such as who asked
      for it.

  ## Examples

      {:ok, _invocation} =
        FerricStore.SDK.Invocation.create(client, "resize-image", %{"image" => "cat.jpg"},
          idempotency_key: "upload-551",
          context: %{"user" => "42"}
        )
  """
  @spec create(client(), binary(), map(), keyword()) :: response()
  def create(client, name, attrs, opts \\ []) do
    with :ok <- InvocationOptions.validate(opts, [:context, :idempotency_key]),
         {:ok, context} <- request_context(opts) do
      case build_create_args(name, attrs, opts, RequestContext.budget(context)) do
        args when is_list(args) ->
          command_with_context(client, "INVOCATION.CREATE", args, context)

        {:error, _reason} = error ->
          error
      end
    end
  end

  @doc """
  Reads one run by its id.

  ## Examples

      {:ok, _invocation} = FerricStore.SDK.Invocation.get(client, "inv-8f2c")
  """
  @spec get(client(), binary(), keyword()) :: response()
  def get(client, id, opts \\ []) do
    with :ok <- InvocationOptions.validate(opts),
         {:ok, id} <- InvocationInput.nonempty_binary(id, :get, :id) do
      read_command(client, "INVOCATION.GET", [id], opts)
    end
  end

  @doc """
  Lists the partitions that hold runs of a definition.

  The option `:scope`, a text, narrows the list to one scope, such as a tenant.

  ## Examples

      {:ok, _partitions} =
        FerricStore.SDK.Invocation.list_partitions(client, "resize-image", scope: "acme")
  """
  @spec list_partitions(client(), binary(), keyword()) :: response()
  def list_partitions(client, name, opts \\ []) do
    case partition_list_args(name, opts) do
      args when is_list(args) -> read_command(client, "INVOCATION.PARTITION.LIST", args, opts)
      {:error, _reason} = error -> error
    end
  end

  @doc false
  @spec definition_put_args(term()) :: [binary()] | {:error, term()}
  def definition_put_args(definition) do
    case InvocationInput.definition(definition, DeadlineBudget.new(:infinity)) do
      {:ok, definition} -> [definition]
      {:error, _reason} = error -> error
    end
  end

  @doc false
  @spec create_args(term(), term(), term()) :: [binary()] | {:error, term()}
  def create_args(name, attrs, opts \\ []) do
    with :ok <- InvocationOptions.validate(opts, [:context, :idempotency_key]) do
      build_create_args(name, attrs, opts, DeadlineBudget.new(:infinity))
    end
  end

  defp build_create_args(name, attrs, opts, budget) do
    with {:ok, name} <- InvocationInput.nonempty_binary(name, :create, :name),
         {:ok, attrs} <- InvocationInput.map(attrs, :create, :attrs),
         :ok <- InvocationOptions.optional_binary(opts, :idempotency_key, :create),
         envelope =
           %{"attrs" => attrs}
           |> put_if_present("context", Keyword.get(opts, :context))
           |> put_if_present("idempotency_key", Keyword.get(opts, :idempotency_key)),
         {:ok, json} <- InvocationInput.json(envelope, :create, :payload, budget) do
      [name, json]
    end
  end

  @doc false
  @spec partition_list_args(term(), term()) :: [binary()] | {:error, term()}
  def partition_list_args(name, opts \\ []) do
    with :ok <- InvocationOptions.validate(opts, [:scope]),
         {:ok, name} <- InvocationInput.nonempty_binary(name, :list_partitions, :name),
         {:ok, scope} <- InvocationOptions.scope(opts) do
      case scope do
        nil -> [name]
        scope -> [name, "SCOPE", scope]
      end
    end
  end

  defp command(client, command, args, opts) do
    Client.command_exec(client, command, args, Keyword.drop(opts, @envelope_option_keys))
  end

  defp command_with_context(client, command, args, %RequestContext{} = context),
    do: PreparedRequests.command_exec(client, command, args, context)

  defp read_command(client, command, args, opts),
    do: command(client, command, args, Keyword.put_new(opts, :idempotent, true))

  defp put_if_present(map, _key, nil), do: map
  defp put_if_present(map, key, value), do: Map.put(map, key, value)

  defp request_context(opts) do
    opts
    |> Keyword.drop(@envelope_option_keys)
    |> PreparedRequests.prepare_command_context()
  end
end
