defmodule FerricStore.SDK.Admin do
  @moduledoc """
  Commands for the people who run a FerricStore cluster: its health, its nodes, its
  settings.

  For operator tools and status pages. An application needs none of this. They need a
  user with the right to run admin commands. On `ferricstore2`, `cluster_role/3`,
  `cluster_promote/3`, and `cluster_demote/3` are supported; the remaining functions are
  retained for semver compatibility only.

      {:ok, text} = FerricStore.SDK.Admin.cluster_health(client)
      healthy? = not String.contains?(text, "status: down")

  ## Arguments and options

  Every function takes the client, a map with the arguments, and options:

    * the map is `%{args: [...]}`, with the arguments as texts in the order of the
      server's manual, or nothing for a command without any;
    * the options are `:timeout` and `:call_timeout`, in milliseconds, as in
      `FerricStore.SDK.KV`, and `:route_key`, a key whose node shall answer.

  Every function returns `{:ok, reply}` or `{:error, reason}`. The replies are those of
  the server as they are: a text with one fact in each line, or a flat list of names and
  values. They are for people, and a new server version may add to them.
  """

  alias FerricStore.Protocol.Opcodes
  alias FerricStore.RequestContext
  alias FerricStore.RouteKey
  alias FerricStore.SDK.Native.PreparedRequests
  alias FerricStore.Types

  @admin_commands [
    cluster_health: :cluster_health,
    cluster_stats: :cluster_stats,
    cluster_keyslot: :cluster_keyslot,
    cluster_slots: :cluster_slots,
    cluster_status: :cluster_status,
    cluster_join: :cluster_join,
    cluster_leave: :cluster_leave,
    cluster_failover: :cluster_failover,
    cluster_promote: :cluster_promote,
    cluster_demote: :cluster_demote,
    cluster_role: :cluster_role,
    cluster_features: :cluster_features,
    cluster_features_raise: :cluster_features_raise,
    ferricstore_key_info: :ferricstore_key_info,
    ferricstore_config: :ferricstore_config,
    ferricstore_hotness: :ferricstore_hotness,
    ferricstore_metrics: :ferricstore_metrics,
    ferricstore_blobgc: :ferricstore_blobgc
  ]
  @opcodes Map.new(@admin_commands, fn {function, opcode_name} ->
             {function, Opcodes.fetch!(opcode_name)}
           end)

  @command_docs %{
    cluster_health: """
    Tells for each shard whether it works, who leads it and how much it holds.

    A shard is a part of the keys. The reply is a text, with `role`, `status`, `keys`
    and `memory_bytes` for every shard.

    ## Examples

        {:ok, text} = FerricStore.SDK.Admin.cluster_health(client)
        IO.puts(text)
    """,
    cluster_stats: """
    Counts the keys and the memory of each shard and of the whole server.

    Use it to see whether one shard holds far more than the others.

    ## Examples

        {:ok, text} = FerricStore.SDK.Admin.cluster_stats(client)
        [_line, _keys] = Regex.run(~r/total_keys: ([0-9]+)/, text)
    """,
    cluster_keyslot: """
    Asks the server which slot a key is in, a number from 0 to 1,023.

    Needs the key twice: as `:key`, for the node to ask, and in `:args`.
    `FerricStore.SDK.Native.Topology.slot_for_key/1` answers the same without a server.

    ## Examples

        {:ok, _slot} =
          FerricStore.SDK.Admin.cluster_keyslot(client, %{key: "cart:42", args: ["cart:42"]})
    """,
    cluster_slots: """
    Lists which shard has which slots, as `[first_slot, last_slot, shard]`.

    ## Examples

        {:ok, ranges} = FerricStore.SDK.Admin.cluster_slots(client)
        [_first, _last, _shard] = hd(ranges)
    """,
    cluster_status: """
    Describes the node that answers and the cluster as it sees it.

    A text with its role, its name, the other nodes it is connected to, and the leader
    and the members of each shard. Look here first when a node does not join.

    ## Examples

        {:ok, text} = FerricStore.SDK.Admin.cluster_status(client)
        IO.puts(text)
    """,
    cluster_join: """
    Takes another node into the cluster of the node that answers.

    `:args` holds the name of the new node. The two must be able to reach each other.
    The cluster copies its data to it, which takes a while for much data. If the new node
    has data of its own the server refuses; with `"REPLACE"` as a second argument **the
    data of the new node is thrown away**.

    ## Examples

        FerricStore.SDK.Admin.cluster_join(client, %{args: ["ferricstore@10.0.0.7"]})
    """,
    cluster_leave: """
    Takes the node that answers out of its cluster, for good.

    Do this before you switch a machine off for ever, so that the others do not count on
    it. Connect the client to the node that shall leave.

    ## Examples

        FerricStore.SDK.Admin.cluster_leave(client)
    """,
    cluster_failover: """
    Hands the lead of a shard to another node.

    `:args` holds the number of the shard and the name of the node, both as texts. Use
    it to empty a node before you restart it, so that no request has to wait for a new
    leader.

    ## Examples

        FerricStore.SDK.Admin.cluster_failover(client, %{args: ["0", "ferricstore@10.0.0.8"]})
    """,
    cluster_promote: """
    Gives a node a vote, so that writes count on it and it can lead.

    `:args` holds the name of the node. A cluster accepts writes while more than half of
    its voters are there.

    ## Examples

        FerricStore.SDK.Admin.cluster_promote(client, %{args: ["ferricstore@10.0.0.9"]})
    """,
    cluster_demote: """
    Takes a node's vote away. It still copies all data.

    `:args` holds the name of the node. For a node that is far away or slow, so that no
    write has to wait for it.

    ## Examples

        FerricStore.SDK.Admin.cluster_demote(client, %{args: ["ferricstore@10.0.0.9"]})
    """,
    cluster_role: """
    Tells the role of the node that answers, such as `"voter"`.

    ## Examples

        {:ok, "voter"} = FerricStore.SDK.Admin.cluster_role(client)
    """,
    cluster_features: """
    Tells which feature level the cluster runs at and which one it could.

    Some corrections change how a node applies a write, so they stay off until every
    node has a version that knows them. `supported` is what this version knows, and
    `active` what is on. If `active` is lower after an upgrade of all nodes, raise it
    with `cluster_features_raise/3`. Retained for semver compatibility only; unsupported
    on `ferricstore2`.

    ## Examples

        {:ok, text} = FerricStore.SDK.Admin.cluster_features(client)
        IO.puts(text)
    """,
    cluster_features_raise: """
    Switches on what a newer server version brought, once all nodes run it.

    `:args` holds the new level as a text; `cluster_features/3` says which one the server
    supports. The server asks every node first and changes nothing if one of them does
    not know the level. Do it after the last node of an upgrade, and once for every new
    cluster, which starts at level 0. Retained for semver compatibility only; unsupported
    on `ferricstore2`.

    ## Examples

        {:ok, _levels} = FerricStore.SDK.Admin.cluster_features_raise(client, %{args: ["12"]})
    """,
    ferricstore_key_info: """
    Tells what the server knows about one key, without its value.

    A flat list of names and values: `type`, `value_size` in bytes, `ttl_ms` (`-1` for a
    key that does not expire), `hot_cache_status` (`hot` if the value is in memory) and
    `last_write_shard`.

    ## Examples

        {:ok, info} = FerricStore.SDK.Admin.ferricstore_key_info(client, %{key: "price:mug"})
        ["type", _type | _rest] = info
    """,
    ferricstore_config: """
    Reads or changes how long writes of a key prefix wait to be stored together.

    `:args` is one of `["GET", prefix]`, `["SET", prefix, "window_ms", milliseconds]` and
    `["RESET", prefix]`. A longer window stores more writes with one disk access, and
    makes each of them wait longer. One millisecond is what a prefix has at the start.

    ## Examples

        {:ok, _reply} =
          FerricStore.SDK.Admin.ferricstore_config(client, %{
            args: ["SET", "analytics", "window_ms", "5"]
          })
    """,
    ferricstore_hotness: """
    Tells how many reads came from memory and how many from disk.

    A flat list of names and values: `hot_reads`, `cold_reads`, `hot_read_pct` and
    `cold_reads_per_second`. Many cold reads mean that the server could use more memory.

    ## Examples

        {:ok, ["hot_reads", _hot, "cold_reads", _cold | _rest]} =
          FerricStore.SDK.Admin.ferricstore_hotness(client)
    """,
    ferricstore_metrics: """
    Returns the metrics of the server as text in the format of Prometheus.

    For a server that Prometheus cannot reach itself: hand the text on from a route of
    your application.

    ## Examples

        {:ok, "# HELP" <> _metrics} = FerricStore.SDK.Admin.ferricstore_metrics(client)
    """,
    ferricstore_blobgc: """
    Removes files of large values that no key refers to any more.

    The server does this by itself. Call it to have the disk space back now, for example
    after deleting many large values. Returns a flat list of what it removed and kept.

    ## Examples

        {:ok, ["deleted_files", _count | _rest]} =
          FerricStore.SDK.Admin.ferricstore_blobgc(client)
    """
  }

  for {function, opcode_name} <- @admin_commands do
    @doc Map.fetch!(@command_docs, function)
    def unquote(function)(client, payload \\ %{}, opts \\ []) do
      request(client, unquote(opcode_name), payload, opts)
    end
  end

  @doc """
  Sends an admin operation by its name or number.

  For an operation that a newer server has and this module does not. `payload` is its
  map of arguments. The other functions of this module are this one with a name.

  ## Examples

      {:ok, "voter"} = FerricStore.SDK.Admin.request(client, :cluster_role)
  """
  @spec request(pid(), non_neg_integer() | atom() | binary(), term(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def request(client, opcode, payload \\ %{}, opts \\ []) do
    with :ok <- validate_payload(payload),
         {:ok, context} <- PreparedRequests.prepare(opts, [:route_key]),
         {:ok, payload} <- normalize_payload(payload, context) do
      case RouteKey.resolve(payload, opts, [:route_key], ["key"]) do
        {:ok, key} -> PreparedRequests.request_by_key(client, opcode, key, payload, context)
        :none -> PreparedRequests.request(client, opcode, payload, context)
        {:error, reason} -> {:error, reason}
      end
    end
  end

  @doc """
  The operations of this module and their numbers in the native protocol.

  ## Examples

      iex> FerricStore.SDK.Admin.opcodes().cluster_health
      769
  """
  @spec opcodes() :: map()
  def opcodes, do: @opcodes

  defp validate_payload(payload) when is_map(payload), do: :ok

  defp validate_payload(payload),
    do: {:error, {:invalid_admin_payload, %{reason: :expected_map, value: payload}}}

  defp normalize_payload(payload, context),
    do: Types.normalize_map_result(payload, RequestContext.budget(context))
end
