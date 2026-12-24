defmodule FerricStore.SDK.Management do
  @moduledoc """
  Looks after users, namespaces and quotas of a server.

  For the program that sets up a server or its tenants. `FerricStore.SDK` has the same
  functions under slightly longer names, such as `FerricStore.SDK.acl_set_user/4` for
  `set_user/4`.

      {:ok, _reply} =
        FerricStore.SDK.Management.set_user(client, "reports", [
          "on",
          ">" <> MyApp.Secrets.password(),
          "+@read",
          "~report:*"
        ])

  Not every server has all of it. An open-source FerricStore has users; namespaces and
  quotas need the Enterprise edition, and answer with an error elsewhere. Ask
  `capabilities/2` first.

  Every function returns `{:ok, reply}` or `{:error, reason}` and takes these options:
  `:timeout` and `:call_timeout`, in milliseconds, as in `FerricStore.SDK.KV`, and
  `:request_context`, a map that a trusted proxy adds about its caller.
  """

  alias FerricStore.RequestContext
  alias FerricStore.SDK.{ManagementInput, ManagementLegacyTelemetry}
  alias FerricStore.SDK.Native.PreparedRequests

  @typedoc """
  A client of `FerricStore.start_link/1` or `FerricStore.SDK.start_link/1`.
  """
  @type client :: pid()

  @typedoc """
  What every function returns: the reply of the server, or why there is none.
  """
  @type response :: {:ok, term()} | {:error, term()}

  @doc """
  Asks which optional parts the server has, as a map of names to `true` or `false`.

  Among them are `"acl_management"`, `"namespace_management"` and `"quota_management"`.

  ## Examples

      {:ok, can} = FerricStore.SDK.Management.capabilities(client)

      if can["quota_management"] do
        FerricStore.SDK.Management.set_quota(client, "tenant:acme", %{flow_count: 10_000})
      end
  """
  @spec capabilities(client(), keyword()) :: response()
  def capabilities(client, opts \\ []) do
    with {:ok, context} <- request_context(opts, :read),
         do: command(client, "FERRICSTORE.CAPABILITIES", [], context)
  end

  @doc """
  Creates a user of the server, or changes the rights of one.

  `rules` is a list of texts that apply in order. The common ones:

    * `"on"` and `"off"` - the user can sign in, or not. A new user is off.
    * `">" <> password` - adds a password.
    * `"+@read"`, `"+@write"`, `"+@all"` - allows a group of commands; with `-` it forbids
      it. `"+get"` allows one command.
    * `"~report:*"` - the keys it may touch.

  Changes hold at once, and for connections that are open too. `save_acl/2` keeps them
  over a restart. Beware: once a server has a user of its own, it asks every new
  connection for a password. Give one to the user `default`, or to every application,
  beforehand.

  ## Examples

      {:ok, _reply} =
        FerricStore.SDK.Management.set_user(client, "reports", [
          "on",
          ">" <> MyApp.Secrets.password(),
          "+@read",
          "~report:*"
        ])
  """
  @spec set_user(client(), binary(), [term()] | term(), keyword()) :: response()
  def set_user(client, username, rules, opts \\ []) do
    with {:ok, context} <- request_context(opts, :write),
         {:ok, username} <- ManagementInput.nonempty_binary(username, :set_user, :username),
         {:ok, rules} <- ManagementInput.normalize_rules(rules, RequestContext.budget(context)) do
      command(client, "ACL", ["SETUSER", username | rules], context)
    end
  end

  @doc """
  Deletes a user, and closes its connections.

  Returns how many it deleted; an unknown user is an error.

  ## Examples

      {:ok, 1} = FerricStore.SDK.Management.del_user(client, "reports")
  """
  @spec del_user(client(), binary(), keyword()) :: response()
  def del_user(client, username, opts \\ []) do
    with {:ok, context} <- request_context(opts, :write),
         {:ok, username} <- ManagementInput.nonempty_binary(username, :del_user, :username),
         do: command(client, "ACL", ["DELUSER", username], context)
  end

  @doc """
  Reads the rights of one user, as a flat list of names and values.

  Passwords are not in it, only their hashes.

  ## Examples

      {:ok, _rights} = FerricStore.SDK.Management.get_user(client, "reports")
  """
  @spec get_user(client(), binary(), keyword()) :: response()
  def get_user(client, username, opts \\ []) do
    with {:ok, context} <- request_context(opts, :read),
         {:ok, username} <- ManagementInput.nonempty_binary(username, :get_user, :username),
         do: command(client, "ACL", ["GETUSER", username], context)
  end

  @doc """
  Lists all users, each as one text with its rules.

  ## Examples

      {:ok, users} = FerricStore.SDK.Management.list_users(client)
      Enum.each(users, &IO.puts/1)
  """
  @spec list_users(client(), keyword()) :: response()
  def list_users(client, opts \\ []) do
    with {:ok, context} <- request_context(opts, :read),
         do: command(client, "ACL", ["LIST"], context)
  end

  @doc """
  Writes the users to disk, so that they are there after a restart.

  ## Examples

      {:ok, _reply} = FerricStore.SDK.Management.save_acl(client)
  """
  @spec save_acl(client(), keyword()) :: response()
  def save_acl(client, opts \\ []) do
    with {:ok, context} <- request_context(opts, :write),
         do: command(client, "ACL", ["SAVE"], context)
  end

  @doc """
  Creates a namespace, a part of the server for one tenant, or changes its settings.

  `prefix` is what the names of its keys start with. `attrs` is a map or keyword list of
  settings; their names and values go to the server as text, and `nil` is left out. Needs
  a server with `"namespace_management"`.

  ## Examples

      {:ok, _namespace} =
        FerricStore.SDK.Management.ensure_namespace(client, "tenant:acme", %{owner: "billing"})
  """
  @spec ensure_namespace(client(), binary(), term(), keyword()) :: response()
  def ensure_namespace(client, prefix, attrs \\ %{}, opts \\ []) do
    with {:ok, context} <- request_context(opts, :write),
         {:ok, prefix} <- ManagementInput.nonempty_binary(prefix, :ensure_namespace, :prefix),
         {:ok, args} <-
           ManagementInput.pair_args(
             attrs,
             :ensure_namespace,
             :attrs,
             RequestContext.budget(context)
           ) do
      command(client, "FERRICSTORE.NAMESPACE", ["ENSURE", prefix | args], context)
    end
  end

  @doc """
  Reads the settings of a namespace. Needs a server with `"namespace_management"`.

  ## Examples

      {:ok, _namespace} = FerricStore.SDK.Management.get_namespace(client, "tenant:acme")
  """
  @spec get_namespace(client(), binary(), keyword()) :: response()
  def get_namespace(client, prefix, opts \\ []) do
    with {:ok, context} <- request_context(opts, :read),
         {:ok, prefix} <- ManagementInput.nonempty_binary(prefix, :get_namespace, :prefix),
         do: command(client, "FERRICSTORE.NAMESPACE", ["GET", prefix], context)
  end

  @doc """
  Lists all namespaces. Needs a server with `"namespace_management"`.

  ## Examples

      {:ok, _namespaces} = FerricStore.SDK.Management.list_namespaces(client)
  """
  @spec list_namespaces(client(), keyword()) :: response()
  def list_namespaces(client, opts \\ []) do
    with {:ok, context} <- request_context(opts, :read),
         do: command(client, "FERRICSTORE.NAMESPACE", ["LIST"], context)
  end

  @doc """
  Deletes a namespace and its settings. Needs a server with `"namespace_management"`.

  The protocol does not say what becomes of the keys in it. Ask that of the add-on of your
  server before you count on either.

  ## Examples

      {:ok, _reply} = FerricStore.SDK.Management.delete_namespace(client, "tenant:acme")
  """
  @spec delete_namespace(client(), binary(), keyword()) :: response()
  def delete_namespace(client, prefix, opts \\ []) do
    with {:ok, context} <- request_context(opts, :write),
         {:ok, prefix} <- ManagementInput.nonempty_binary(prefix, :delete_namespace, :prefix),
         do: command(client, "FERRICSTORE.NAMESPACE", ["DELETE", prefix], context)
  end

  @doc """
  Sets how much a namespace may use, so that one tenant cannot take the whole server.

  `quota_spec` is a map or keyword list of limits; their names and values go to the
  server as text, and `nil` is left out. Needs a server with `"quota_management"`.

  ## Examples

      {:ok, _quota} =
        FerricStore.SDK.Management.set_quota(client, "tenant:acme", %{flow_count: 10_000})
  """
  @spec set_quota(client(), binary(), term(), keyword()) :: response()
  def set_quota(client, namespace, quota_spec, opts \\ []) do
    with {:ok, context} <- request_context(opts, :write),
         {:ok, namespace} <- ManagementInput.nonempty_binary(namespace, :set_quota, :namespace),
         {:ok, args} <-
           ManagementInput.pair_args(
             quota_spec,
             :set_quota,
             :quota_spec,
             RequestContext.budget(context)
           ) do
      command(client, "FERRICSTORE.QUOTA", ["SET", namespace | args], context)
    end
  end

  @doc """
  Reads how much a namespace may use. Needs a server with `"quota_management"`.

  ## Examples

      {:ok, _quota} = FerricStore.SDK.Management.get_quota(client, "tenant:acme")
  """
  @spec get_quota(client(), binary(), keyword()) :: response()
  def get_quota(client, namespace, opts \\ []) do
    with {:ok, context} <- request_context(opts, :read),
         {:ok, namespace} <- ManagementInput.nonempty_binary(namespace, :get_quota, :namespace),
         do: command(client, "FERRICSTORE.QUOTA", ["GET", namespace], context)
  end

  @doc """
  Reads how much of its quota a namespace uses now.

  The reply is a map with `"scope"` and `"usage"`. A server that does not count returns
  `nil` for each number.

  ## Examples

      {:ok, reply} = FerricStore.SDK.Management.quota_usage(client, "tenant:acme")
      _flows = reply["usage"]["flow_count"]
  """
  @spec quota_usage(client(), binary(), keyword()) :: response()
  def quota_usage(client, namespace, opts \\ []) do
    with {:ok, context} <- request_context(opts, :read),
         {:ok, namespace} <- ManagementInput.nonempty_binary(namespace, :quota_usage, :namespace),
         do: command(client, "FERRICSTORE.QUOTA", ["USAGE", namespace], context)
  end

  @doc """
  Reads the state of the server for a status page, as a map.

  It holds `"health"`, with the number of shards, and `"capabilities"`, and nothing that
  is secret. Needs the FerricStore (Elixir) server.

  ## Examples

      {:ok, info} = FerricStore.SDK.Management.cluster_info(client)
      _shards = info["health"]["shard_count"]
  """
  @spec cluster_info(client(), keyword()) :: response()
  def cluster_info(client, opts \\ []) do
    with {:ok, context} <- request_context(opts, :read),
         do: command(client, "FERRICSTORE.TELEMETRY", ["CLUSTER_INFO"], context)
  end

  @doc """
  Reads how many keys, bytes and Flows a namespace has, as a map.

  A server that does not count returns `nil` for each number. Needs the FerricStore
  (Elixir) server.

  ## Examples

      {:ok, usage} = FerricStore.SDK.Management.namespace_usage(client, "tenant:acme")
      _keys = usage["keys"]
  """
  @spec namespace_usage(client(), binary(), keyword()) :: response()
  def namespace_usage(client, prefix, opts \\ []) do
    with {:ok, context} <- request_context(opts, :read),
         {:ok, prefix} <- ManagementInput.nonempty_binary(prefix, :namespace_usage, :prefix),
         do: command(client, "FERRICSTORE.TELEMETRY", ["NAMESPACE_USAGE", prefix], context)
  end

  @doc """
  Searches Flows with the old command `FERRICSTORE.TELEMETRY FLOW_QUERY`.

  Deprecated: use `FerricStore.Flow.query/3`, which both servers answer. An open-source
  FerricStore answers this one with `{:ok, []}`, whatever Flows it has, and ferricstore2
  does not have it.

  ## Examples

      # Instead of flow_query(client, %{type: "order", state: "failed"}):
      _result =
        FerricStore.Flow.query(
          client,
          "FROM runs WHERE type = 'order' AND state = 'failed' AND partition_key = @tenant " <>
            "ORDER BY updated_at_ms DESC LIMIT 20 RETURN RECORDS",
          %{"tenant" => "acme"}
        )
  """
  @deprecated "Sends legacy Elixir-only FERRICSTORE.TELEMETRY FLOW_QUERY " <>
                "(unsupported on ferricstore2). Use FerricStore.Flow.query/3 (FLOW.QUERY) instead."
  @spec flow_query(client(), term(), keyword()) :: response()
  def flow_query(client, attrs \\ %{}, opts \\ []),
    do: ManagementLegacyTelemetry.flow_query(client, attrs, opts)

  @doc """
  Reads the history of a Flow with the old command `FERRICSTORE.TELEMETRY FLOW_HISTORY`.

  Deprecated: use `FerricStore.Flow.history/3`, which both servers answer. An open-source
  FerricStore answers this one with `{:ok, []}`, whatever the Flow went through, and
  ferricstore2 does not have it.

  ## Examples

      # Instead of flow_history(client, "order-1001"):
      _events = FerricStore.Flow.history(client, "order-1001", count: 20)
  """
  @deprecated "Sends legacy Elixir-only FERRICSTORE.TELEMETRY FLOW_HISTORY " <>
                "(unsupported on ferricstore2). Use FerricStore.Flow.history/3 (FLOW.HISTORY) instead."
  @spec flow_history(client(), binary(), term(), keyword()) :: response()
  def flow_history(client, id, attrs \\ %{}, opts \\ []),
    do: ManagementLegacyTelemetry.flow_history(client, id, attrs, opts)

  defp command(client, command, args, %RequestContext{} = context),
    do: PreparedRequests.command_exec(client, command, args, context)

  defp request_context(opts, :read) do
    with {:ok, context} <- PreparedRequests.prepare_command_context(opts) do
      context =
        case RequestContext.option(context, :idempotent, :missing) do
          :missing -> RequestContext.put_option(context, :idempotent, true)
          _explicit -> context
        end

      {:ok, context}
    end
  end

  defp request_context(opts, :write), do: PreparedRequests.prepare_command_context(opts)
end
