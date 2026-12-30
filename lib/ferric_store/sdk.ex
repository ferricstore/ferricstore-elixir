defmodule FerricStore.SDK do
  @moduledoc """
  The SDK with explicit results: every call returns `{:ok, value}` or
  `{:error, reason}`.

  Use this module when you want to match on results in `with`, need the raw reason
  of an error, or call something `FerricStore` has no short form for: locks, rate
  limits, cached results, administration, events. `FerricStore` is the same client
  with shorter results; both can use the same connection.

      {:ok, sdk} = FerricStore.SDK.start_link(url: "ferric://127.0.0.1:6388")

      with {:ok, user_id} when is_binary(user_id) <- FerricStore.SDK.get(sdk, "session:8f2c"),
           {:ok, customer} <- FerricStore.SDK.hgetall(sdk, "customer:" <> user_id) do
        {:ok, customer}
      else
        {:ok, nil} -> {:error, :signed_out}
        {:error, reason} -> {:error, reason}
      end

  ## What is where

    * Flows - `FerricStore.Flow`, and `FerricStore.SDK.Flow` for schedules,
      budgets, limits, approvals and other commands without a helper of their own.
    * Users and capabilities - `FerricStore.SDK.Management`.
    * Cluster role and administration - `FerricStore.SDK.Admin`.
    * Legacy keys and values - `FerricStore.SDK.KV` (retained for semver compatibility;
      unsupported on the workflow-only `ferricstore2` server).
    * Calls of an Enterprise server - `FerricStore.SDK.Invocation`.

  The options of the connection are on the page of `FerricStore`.
  """

  alias FerricStore.ACL.TemporaryLogins
  alias FerricStore.SDK.{Invocation, KV, Management, ManagementLegacyTelemetry}
  alias FerricStore.SDK.Native.{Client, ClientOptions, Topology}

  @doc """
  The oldest `ferricstore2` server this version of the SDK works with.

  ## Examples

      iex> FerricStore.SDK.minimum_server_version()
      "0.2.17"
  """
  defdelegate minimum_server_version(), to: FerricStore.Compatibility

  @doc """
  The `ferricstore2` server versions this SDK is made for, as a `Version` requirement.

  Use it in a start-up check, to stop early with a clear message.

  ## Examples

      iex> requirement = FerricStore.SDK.server_version_requirement()
      iex> Version.match?("0.2.17", requirement)
      true
  """
  defdelegate server_version_requirement(), to: FerricStore.Compatibility

  @doc """
  Lets a supervisor start the client: `{FerricStore.SDK, options}`.

  The options are those of `start_link/1`. The client has no registered name, so a
  supervised client is found through its supervisor; [Web and serverless](web.md) shows a small module that hands it out.

  ## Examples

      children = [
        {FerricStore.SDK, url: "ferric://127.0.0.1:6388"}
      ]

      Supervisor.start_link(children, strategy: :one_for_one)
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
  Connects to a server and returns the client.

  Takes the options of `FerricStore.start_link/1`, but has no default address: give
  `:url`, or `:seeds` for several nodes of one cluster.

  Returns `{:ok, client}`. The client is linked to the caller. It returns
  `{:error, reason}` when an option is wrong or no node could be reached.

  ## Examples

      # Any of the nodes will do; the client learns the others from it.
      {:ok, _sdk} =
        FerricStore.SDK.start_link(
          seeds: [{"store-1.internal", 6388}, {"store-2.internal", 6388}]
        )
  """
  def start_link(opts) do
    with {:ok, {url, opts}} <- ClientOptions.take_url(opts) do
      case url do
        nil -> Client.start_link(opts)
        url -> Client.from_url(url, opts)
      end
    end
  end

  @doc """
  Connects to the server at a URL.

  The same as `start_link/1` with `:url`, for when the address comes first. The
  scheme chooses the transport: `ferric://` is TCP, `ferrics://` is TCP with TLS,
  and `http://` or `https://` is HTTP. See `FerricStore.start_link/1` for the options.

  ## Examples

      {:ok, _sdk} =
        FerricStore.SDK.from_url(System.fetch_env!("FERRICSTORE_URL"), connect_timeout: 2_000)
  """
  defdelegate from_url(url, opts \\ []), to: Client

  @doc """
  Asks the server for a sign of life.

  Use it in a health check, or to wait until a server has started. `message` comes
  back as it was sent. Returns `{:ok, "PONG"}`.

  Options: `:timeout`, `:call_timeout` and `:endpoint`.

  ## Examples

      healthy? = match?({:ok, "PONG"}, FerricStore.SDK.ping(client, "PONG", timeout: 1_000))
  """
  defdelegate ping(client, message \\ "PONG", opts \\ []), to: Client

  @doc """
  Sends any server command by name. The same as `command/4`.

  ## Examples

      {:ok, _length} = FerricStore.SDK.command_exec(client, "STRLEN", ["price:mug"], key: "price:mug")
  """
  defdelegate command_exec(client, command, args \\ [], opts \\ []), to: Client

  @doc """
  Closes the client and its connections.

  Requests that are still open fail. Closing a client that is closed already is
  fine. Returns `:ok`. A client made with `FerricStore.embedded/1` also stops its
  node.

  ## Examples

      :ok = FerricStore.SDK.close(client)
  """
  defdelegate close(client), to: Client

  @doc """
  Closes the client, waiting at most `timeout` milliseconds for it.

  The same as `close/1`, which waits 5 seconds. Returns `{:error, {:close_failed,
  reason}}` when the time was not enough.

  ## Examples

      :ok = FerricStore.SDK.close(client, 30_000)
  """
  defdelegate close(client, timeout), to: Client

  @doc """
  Sends a request of the native protocol to any node.

  For tools and for commands so new that the SDK has no name for them. In an
  application use `command/4` or the function of the command.

  `opcode` is the number of the operation or its name, such as `:ping`; `payload`
  is its map of fields. Options: `:timeout`, `:call_timeout`, `:lane_id` and
  `:endpoint`.

  ## Examples

      {:ok, _shards} = FerricStore.SDK.request(client, :shards)
  """
  defdelegate request(client, opcode, payload \\ %{}, opts \\ []), to: Client

  @doc """
  Sends a request of the native protocol to the node that holds a key.

  Like `request/4`, for operations that belong to one key. Options: `:timeout` and
  `:call_timeout`.

  ## Examples

      {:ok, _price} =
        FerricStore.SDK.request_by_key(client, :get, "price:mug", %{"key" => "price:mug"})
  """
  defdelegate request_by_key(client, opcode, key, payload, opts \\ []), to: Client

  @doc """
  Splits keys by the node that holds them and sends one request for each group.

  `payload_builder` gets the keys of a group and returns its payload. The groups
  go out at the same time. Returns `{:ok, groups}`, a list with a map for each group:
  `:value` is its reply, and `:indexes` the places of its keys in your list, counted
  from 0. This is what `mget/3` is made of; use it for an operation that has no such
  function.

  Options: `:timeout`, `:call_timeout`, `:lane_id` and `:max_group_concurrency` (how many
  groups at a time: 1 to 256, `32` unless given).

  ## Examples

      {:ok, _groups} =
        FerricStore.SDK.request_by_keys(client, :mget, ["price:mug", "price:cup"], fn keys ->
          %{"keys" => keys}
        end)
  """
  defdelegate request_by_keys(client, opcode, keys, payload_builder, opts \\ []), to: Client

  @doc ~S"""
  Splits items by the node that holds their key and sends one request for each group.

  Like `request_by_keys/5`, for items that are more than a key. `key_fun` returns the
  key of an item, and `payload_builder` turns the items of a group into its payload.

  ## Examples

      products = [%{sku: "mug"}, %{sku: "cup"}]

      {:ok, _groups} =
        FerricStore.SDK.request_by_items(
          client,
          :mget,
          products,
          fn product -> "price:#{product.sku}" end,
          fn products -> %{"keys" => Enum.map(products, &"price:#{&1.sku}")} end
        )
  """
  defdelegate request_by_items(client, opcode, items, key_fun, payload_builder, opts \\ []),
    to: Client

  @doc """
  Asks the cluster again which node holds which keys.

  The client does this by itself when a node sends it elsewhere. Call it after you
  moved shards and want the first request to go to the right node. `timeout` is in
  milliseconds. Returns `:ok` or `{:error, reason}`.

  ## Examples

      :ok = FerricStore.SDK.refresh_topology(client, 10_000)
  """
  defdelegate refresh_topology(client, timeout \\ 5_000), to: Client

  @doc """
  Says where a key lives, without asking the server.

  For debugging: two keys with the same `:slot` can be written together by `mset/3`.
  Returns `{:ok, route}`, a map with the slot, the shard and the endpoint.

  ## Examples

      {:ok, items} = FerricStore.SDK.route(client, "{cart:42}:items")
      {:ok, total} = FerricStore.SDK.route(client, "{cart:42}:total")
      true = items.slot == total.slot
  """
  defdelegate route(client, key), to: Client

  @doc ~S"""
  Returns what the client knows about the cluster: its shards and endpoints.

  A `FerricStore.SDK.Native.Topology`, read from memory. An HTTP client has none and
  returns an error.

  ## Examples

      %{shard_count: shards} = FerricStore.SDK.topology(client)
      IO.puts("The cluster has #{shards} shards")
  """
  @spec topology(pid()) :: Topology.t() | {:error, term()}
  defdelegate topology(client), to: Client

  @doc """
  Asks the server to tell this process about events.

  `events` are names such as `"FLOW_WAKE"`, sent when a Flow becomes due. The events
  arrive as messages `{:ferricstore_event, client, event}`; `await_event/2` waits for
  one. The subscription is kept when the client connects again, and ends when the
  process ends.

  Events are hints. One can be lost with a connection, so use them to look sooner
  and never as the only sign that there is work. To be handed Flows, use
  `FerricStore.Flow.open_push_subscription/3` or a `FerricStore.Queue.Worker`.

  Options: `:timeout`, `:call_timeout`, `:endpoint`, and `:subscriber`, the process
  that gets the events, the caller unless given.

  Retained for semver compatibility; `ferricstore2` does not emit server events and
  answers with an error. Use `FerricStore.Flow.open_push_subscription/3` or `:block_ms`
  instead.

  ## Examples

      {:ok, _reply} = FerricStore.SDK.subscribe_events(client, ["FLOW_WAKE"])
  """
  defdelegate subscribe_events(client, events \\ [], opts \\ []), to: Client

  @doc """
  Stops events that `subscribe_events/3` asked for.

  `events` are the names to stop. Messages that are in the mailbox already stay
  there.

  ## Examples

      {:ok, _reply} = FerricStore.SDK.unsubscribe_events(client, ["FLOW_WAKE"])
  """
  defdelegate unsubscribe_events(client, events \\ [], opts \\ []), to: Client

  @doc """
  Waits for the next event of this client.

  Returns `{:ok, event}`, a map with `:name` and `:value`, or `nil` when none came
  within `timeout` milliseconds (5 seconds unless given). Only the process that
  subscribed gets events. Those of other clients stay in the mailbox.

  ## Examples

      case FerricStore.SDK.await_event(client, 1_000) do
        {:ok, %{name: _name, value: _value}} -> :look_for_work
        nil -> :nothing_new
      end
  """
  defdelegate await_event(client, timeout \\ 5_000), to: Client

  @doc """
  Sends any server command by name, for those the SDK has no function for.

  `args` are the arguments in the order of the server's manual. Numbers may be
  given as numbers.

  Returns `{:ok, reply}` with the reply as the server gives it, or
  `{:error, reason}`.

  ## Options

    * `:key` or `:route_key` - the key the command is about. The client reads it from the arguments of
      known commands. Give it for a command that the client does not know, so that it
      asks the right node.
    * `:timeout`, `:call_timeout` - milliseconds, as in `FerricStore.SDK.KV`.
    * `:lane_id` - the lane of the connection, a number from 0. Answers of one lane
      come in order; leave it out unless you need that.
    * `:endpoint` - ask this node, a map as in the topology, and no other.

  Do not send commands that change the connection, such as `MULTI`, `WATCH`,
  `SUBSCRIBE` and `SELECT`. All callers of the client share its connections: after a
  `MULTI` the calls of everybody else fail until its `EXEC`. For subscriptions use
  `FerricStore.PubSub`. The HTTP transport refuses these commands.

  Blocking commands (`BLPOP`, `XREAD` with `BLOCK`, `FLOW.CLAIM_DUE` with `BLOCK`) extend
  the default wait automatically. If an indefinite wait (such as `BLPOP key 0` or
  `XREAD BLOCK 0 …`) times out or is cancelled on a native connection, the client
  gracefully retires that connection: new calls use a fresh connection, sibling in-flight
  requests finish cleanly, and the socket closes once they complete so the server cancels
  the abandoned wait.

  ## Examples

      # The time to live of a key, in milliseconds.
      {:ok, _ttl_ms} = FerricStore.SDK.command(client, "PTTL", ["session:8f2c"])
  """
  def command(client, command, args \\ [], opts \\ []) do
    command_exec(client, command, args, opts)
  end

  @doc """
  Reads the value of a key; `{:ok, nil}` when it is missing.

  See `FerricStore.SDK.KV.get/3`.

  ## Examples

      {:ok, _user_id} = FerricStore.SDK.get(client, "session:8f2c")
  """
  defdelegate get(client, key, opts \\ []), to: KV

  @doc """
  Stores a value under a key, with an expiry time if you like.

  See `FerricStore.SDK.KV.set/4` for `:ttl`, `:nx` and the other options.

  ## Examples

      {:ok, :ok} = FerricStore.SDK.set(client, "session:8f2c", "user-42", ttl: 30 * 60_000)
  """
  defdelegate set(client, key, value, opts \\ []), to: KV

  @doc """
  Deletes one key or a list of keys, and returns how many there were.

  See `FerricStore.SDK.KV.del/3`; the keys of a list must be on one shard.

  ## Examples

      {:ok, _count} = FerricStore.SDK.del(client, "session:8f2c")
  """
  defdelegate del(client, key_or_keys, opts \\ []), to: KV

  @doc """
  Reads many keys with one call, with `nil` for each that is missing.

  See `FerricStore.SDK.KV.mget/3`.

  ## Examples

      {:ok, [_price, _stock]} = FerricStore.SDK.mget(client, ["price:mug", "stock:mug"])
  """
  defdelegate mget(client, keys, opts \\ []), to: KV

  @doc """
  Stores many keys at once, all or none. They need the same `{tag}`.

  See `FerricStore.SDK.KV.mset/3`.

  ## Examples

      {:ok, :ok} =
        FerricStore.SDK.mset(client, %{"{order:1001}:status" => "paid", "{order:1001}:total" => "49.90"})
  """
  defdelegate mset(client, pairs, opts \\ []), to: KV

  @doc """
  Stores many keys at once if none of them is there yet.

  Returns `{:ok, true}` when it did. See `FerricStore.SDK.KV.msetnx/3`.

  ## Examples

      {:ok, _free?} = FerricStore.SDK.msetnx(client, %{"{signup}:name:ada" => "user-7"})
  """
  defdelegate msetnx(client, pairs, opts \\ []), to: KV

  @doc """
  Replaces a value only if it is still the one you read.

  Returns `{:ok, true}`, `{:ok, false}` when it changed, `{:ok, nil}` when the key is
  missing. See `FerricStore.SDK.KV.cas/5`.

  ## Examples

      {:ok, _changed?} = FerricStore.SDK.cas(client, "order:1001:status", "paid", "shipping")
  """
  defdelegate cas(client, key, expected, value, opts \\ []), to: KV

  @doc """
  Takes a lock for `ttl_ms` milliseconds, or returns an error if it is held.

  See `FerricStore.SDK.KV.lock/5` for a complete example.

  ## Examples

      {:ok, :ok} = FerricStore.SDK.lock(client, "lock:nightly-report", "server-1:run-881", 60_000)
  """
  defdelegate lock(client, key, owner, ttl_ms, opts \\ []), to: KV

  @doc """
  Gives back a lock that this `owner` holds.

  See `FerricStore.SDK.KV.unlock/4`.

  ## Examples

      {:ok, 1} = FerricStore.SDK.unlock(client, "lock:nightly-report", "server-1:run-881")
  """
  defdelegate unlock(client, key, owner, opts \\ []), to: KV

  @doc """
  Keeps a lock that this `owner` holds for `ttl_ms` milliseconds from now.

  See `FerricStore.SDK.KV.extend/5`.

  ## Examples

      {:ok, 1} = FerricStore.SDK.extend(client, "lock:nightly-report", "server-1:run-881", 60_000)
  """
  defdelegate extend(client, key, owner, ttl_ms, opts \\ []), to: KV

  @doc """
  Counts a request against a limit, and says whether it may go ahead.

  See `FerricStore.SDK.KV.ratelimit_add/6` for the four parts of the answer.

  ## Examples

      # At most 100 calls in a minute.
      {:ok, [status, _used, _remaining, _reset_ms]} =
        FerricStore.SDK.ratelimit_add(client, "limit:api:customer-42", 60_000, 100)

      allowed? = status == "allowed"
  """
  defdelegate ratelimit_add(client, key, window_ms, max, count \\ 1, opts \\ []), to: KV

  @doc """
  Reads a cached value, and picks one caller to make it when it is missing.

  See `FerricStore.SDK.KV.fetch_or_compute/4` for a complete example.

  ## Examples

      case FerricStore.SDK.fetch_or_compute(client, "page:home", 60_000) do
        {:ok, ["hit", html]} -> {:cached, html}
        {:ok, ["compute", _hint, token]} -> {:make_it, token}
      end
  """
  defdelegate fetch_or_compute(client, key, ttl_ms, opts \\ []), to: KV

  @doc """
  Hands in the value that `fetch_or_compute/4` asked this caller to make.

  See `FerricStore.SDK.KV.fetch_or_compute_result/6`.

  ## Examples

      {:ok, ["compute", _hint, token]} = FerricStore.SDK.fetch_or_compute(client, "page:shop", 60_000)
      html = MyApp.Pages.render("shop")
      {:ok, :ok} = FerricStore.SDK.fetch_or_compute_result(client, "page:shop", token, html, 60_000)
  """
  defdelegate fetch_or_compute_result(client, key, token, value, ttl_ms, opts \\ []), to: KV

  @doc """
  Tells those who wait for a cached value that it could not be made.

  See `FerricStore.SDK.KV.fetch_or_compute_error/5`.

  ## Examples

      {:ok, ["compute", _hint, token]} = FerricStore.SDK.fetch_or_compute(client, "page:news", 60_000)
      {:ok, :ok} = FerricStore.SDK.fetch_or_compute_error(client, "page:news", token, "template is broken")
  """
  defdelegate fetch_or_compute_error(client, key, token, message, opts \\ []), to: KV

  @doc """
  Sets fields of a hash and returns how many of them were new.

  See `FerricStore.SDK.KV.hset/4`.

  ## Examples

      {:ok, _new} = FerricStore.SDK.hset(client, "customer:42", %{"name" => "Ada", "plan" => "pro"})
  """
  defdelegate hset(client, key, fields, opts \\ []), to: KV

  @doc """
  Reads one field of a hash; `{:ok, nil}` when it is missing.

  See `FerricStore.SDK.KV.hget/4`.

  ## Examples

      {:ok, _plan} = FerricStore.SDK.hget(client, "customer:42", "plan")
  """
  defdelegate hget(client, key, field, opts \\ []), to: KV

  @doc """
  Reads several fields of a hash, in the order you name them.

  See `FerricStore.SDK.KV.hmget/4`.

  ## Examples

      {:ok, [_name, _plan]} = FerricStore.SDK.hmget(client, "customer:42", ["name", "plan"])
  """
  defdelegate hmget(client, key, fields, opts \\ []), to: KV

  @doc """
  Reads a whole hash as a map, empty when the key is missing.

  See `FerricStore.SDK.KV.hgetall/3`.

  ## Examples

      {:ok, customer} = FerricStore.SDK.hgetall(client, "customer:42")
      known? = customer != %{}
  """
  defdelegate hgetall(client, key, opts \\ []), to: KV

  @doc """
  Puts one value or several at the front of a list.

  Returns `{:ok, length}`. See `FerricStore.SDK.KV.lpush/4`.

  ## Examples

      {:ok, _length} = FerricStore.SDK.lpush(client, "recent:customer-42", "opened order 1001")
  """
  defdelegate lpush(client, key, values, opts \\ []), to: KV

  @doc """
  Puts one value or several at the end of a list.

  Returns `{:ok, length}`. See `FerricStore.SDK.KV.rpush/4`.

  ## Examples

      {:ok, _length} = FerricStore.SDK.rpush(client, "steps:order-1001", ["packed", "shipped"])
  """
  defdelegate rpush(client, key, values, opts \\ []), to: KV

  @doc """
  Takes a value off the front of a list, or up to `count` of them.

  `{:ok, nil}` when the list is empty. See `FerricStore.SDK.KV.lpop/4`.

  ## Examples

      {:ok, _page} = FerricStore.SDK.lpop(client, "pages:to-warm")
  """
  defdelegate lpop(client, key, count \\ 1, opts \\ []), to: KV

  @doc """
  Takes a value off the end of a list, or up to `count` of them.

  `{:ok, nil}` when the list is empty. See `FerricStore.SDK.KV.rpop/4`.

  ## Examples

      {:ok, _last_change} = FerricStore.SDK.rpop(client, "undo:document-7")
  """
  defdelegate rpop(client, key, count \\ 1, opts \\ []), to: KV

  @doc """
  Reads a part of a list; `0, -1` reads all of it.

  See `FerricStore.SDK.KV.lrange/5`.

  ## Examples

      {:ok, _ten_newest} = FerricStore.SDK.lrange(client, "recent:customer-42", 0, 9)
  """
  defdelegate lrange(client, key, start, stop, opts \\ []), to: KV

  @doc """
  Adds members to a set and returns how many were not in it before.

  See `FerricStore.SDK.KV.sadd/4`.

  ## Examples

      {:ok, _new} = FerricStore.SDK.sadd(client, "online:room-7", ["customer-42", "customer-51"])
  """
  defdelegate sadd(client, key, members, opts \\ []), to: KV

  @doc """
  Removes members from a set and returns how many were in it.

  See `FerricStore.SDK.KV.srem/4`.

  ## Examples

      {:ok, _removed} = FerricStore.SDK.srem(client, "online:room-7", "customer-42")
  """
  defdelegate srem(client, key, members, opts \\ []), to: KV

  @doc """
  Reads all members of a set, in no order.

  See `FerricStore.SDK.KV.smembers/3`.

  ## Examples

      {:ok, _people} = FerricStore.SDK.smembers(client, "online:room-7")
  """
  defdelegate smembers(client, key, opts \\ []), to: KV

  @doc """
  Says whether a member is in a set.

  See `FerricStore.SDK.KV.sismember/4`.

  ## Examples

      {:ok, _online?} = FerricStore.SDK.sismember(client, "online:room-7", "customer-42")
  """
  defdelegate sismember(client, key, member, opts \\ []), to: KV

  @doc """
  Adds members with a score to a sorted set, or changes their score.

  Returns how many were new. See `FerricStore.SDK.KV.zadd/4`.

  ## Examples

      {:ok, _new} = FerricStore.SDK.zadd(client, "leaderboard:march", [{1250, "ada"}, {980, "grace"}])
  """
  defdelegate zadd(client, key, items, opts \\ []), to: KV

  @doc """
  Removes members from a sorted set and returns how many were in it.

  See `FerricStore.SDK.KV.zrem/4`.

  ## Examples

      {:ok, _removed} = FerricStore.SDK.zrem(client, "leaderboard:march", "ada")
  """
  defdelegate zrem(client, key, members, opts \\ []), to: KV

  @doc """
  Reads members of a sorted set by position, the lowest score first.

  See `FerricStore.SDK.KV.zrange/5`.

  ## Examples

      # The best player and their score.
      {:ok, _best} = FerricStore.SDK.zrange(client, "leaderboard:march", -1, -1, withscores: true)
  """
  defdelegate zrange(client, key, start, stop, opts \\ []), to: KV

  @doc """
  Reads the score of a member of a sorted set; `{:ok, nil}` when it is missing.

  See `FerricStore.SDK.KV.zscore/4`.

  ## Examples

      {:ok, _points} = FerricStore.SDK.zscore(client, "leaderboard:march", "ada")
  """
  defdelegate zscore(client, key, member, opts \\ []), to: KV

  @doc """
  Asks the server which management commands it has.

  Ask before you show or use a feature of `FerricStore.SDK.Management`. See
  `FerricStore.SDK.Management.capabilities/2`.

  ## Examples

      {:ok, capabilities} = FerricStore.SDK.capabilities(client)
      can_edit_users? = capabilities["acl_management"] == true
  """
  defdelegate capabilities(client, opts \\ []), to: Management

  @doc """
  Creates a user of the server or changes its rights.

  See `FerricStore.SDK.Management.set_user/4` for the rules.

  ## Examples

      {:ok, _reply} =
        FerricStore.SDK.acl_set_user(client, "reports", ["on", ">" <> MyApp.Secrets.password(), "+@read", "~report:*"])
  """
  defdelegate acl_set_user(client, username, rules, opts \\ []), to: Management, as: :set_user

  @doc """
  Deletes a user of the server.

  See `FerricStore.SDK.Management.del_user/3`.

  ## Examples

      {:ok, _reply} = FerricStore.SDK.acl_del_user(client, "reports")
  """
  defdelegate acl_del_user(client, username, opts \\ []), to: Management, as: :del_user

  @doc """
  Reads the rights of a user of the server.

  See `FerricStore.SDK.Management.get_user/3`.

  ## Examples

      {:ok, _user} = FerricStore.SDK.acl_get_user(client, "reports")
  """
  defdelegate acl_get_user(client, username, opts \\ []), to: Management, as: :get_user

  @doc """
  Lists the users of the server and their rights.

  See `FerricStore.SDK.Management.list_users/2`.

  ## Examples

      {:ok, _users} = FerricStore.SDK.acl_list_users(client)
  """
  defdelegate acl_list_users(client, opts \\ []), to: Management, as: :list_users

  @doc """
  Writes the users to disk, so that they are there after a restart.

  See `FerricStore.SDK.Management.save_acl/2`.

  ## Examples

      {:ok, _reply} = FerricStore.SDK.acl_save(client)
  """
  defdelegate acl_save(client, opts \\ []), to: Management, as: :save_acl

  @doc """
  Issues a time-limited temporary login via `ACL ISSUE`.

  See `FerricStore.ACL.TemporaryLogins.issue/2`.

  ## Examples

      {:ok, login} =
        FerricStore.SDK.issue_temporary_login(client,
          ttl_seconds: 300,
          max_seconds: 3_600,
          rules: ["~acme:*", "+@worker"]
        )

      login.username
  """
  defdelegate issue_temporary_login(client, opts), to: TemporaryLogins, as: :issue

  @doc """
  Extends the expiration of a temporary login via `ACL RENEW`.

  See `FerricStore.ACL.TemporaryLogins.renew/4`.

  ## Examples

      {:ok, renewal} = FerricStore.SDK.renew_temporary_login(client, "mailer.abc", 600)
      renewal.expires_at_ms
  """
  defdelegate renew_temporary_login(client, username, ttl_seconds, opts \\ []),
    to: TemporaryLogins,
    as: :renew

  @doc """
  Revokes one or more temporary logins via `ACL REVOKE`.

  See `FerricStore.ACL.TemporaryLogins.revoke/3`.

  ## Examples

      {:ok, _count} = FerricStore.SDK.revoke_temporary_logins(client, "mailer.abc")
  """
  defdelegate revoke_temporary_logins(client, target_or_opts, opts \\ []),
    to: TemporaryLogins,
    as: :revoke

  @doc """
  Lists active temporary logins via `ACL ISSUED`.

  See `FerricStore.ACL.TemporaryLogins.list/2`.

  ## Examples

      {:ok, _logins} = FerricStore.SDK.list_temporary_logins(client)
  """
  defdelegate list_temporary_logins(client, opts \\ []), to: TemporaryLogins, as: :list

  @doc """
  Creates a namespace, or changes its settings if it exists.

  An open-source server answers namespace commands with an error; ask
  `capabilities/2` first. See `FerricStore.SDK.Management.ensure_namespace/4`.

  ## Examples

      {:ok, _namespace} = FerricStore.SDK.ensure_namespace(client, "tenant:acme", %{flow_count: 100})
  """
  defdelegate ensure_namespace(client, prefix, attrs \\ %{}, opts \\ []), to: Management

  @doc """
  Reads the settings of a namespace.

  See `FerricStore.SDK.Management.get_namespace/3`.

  ## Examples

      {:ok, _namespace} = FerricStore.SDK.get_namespace(client, "tenant:acme")
  """
  defdelegate get_namespace(client, prefix, opts \\ []), to: Management

  @doc """
  Lists all namespaces.

  See `FerricStore.SDK.Management.list_namespaces/2`.

  ## Examples

      {:ok, _namespaces} = FerricStore.SDK.list_namespaces(client)
  """
  defdelegate list_namespaces(client, opts \\ []), to: Management

  @doc """
  Deletes a namespace and its settings.

  See `FerricStore.SDK.Management.delete_namespace/3`.

  ## Examples

      {:ok, _reply} = FerricStore.SDK.delete_namespace(client, "tenant:acme")
  """
  defdelegate delete_namespace(client, prefix, opts \\ []), to: Management

  @doc """
  Sets how much a namespace may use.

  An open-source server answers quota commands with an error; ask
  `capabilities/2` first. See `FerricStore.SDK.Management.set_quota/4`.

  ## Examples

      {:ok, _quota} = FerricStore.SDK.set_quota(client, "tenant:acme", %{flow_count: 10_000})
  """
  defdelegate set_quota(client, namespace, quota_spec, opts \\ []), to: Management

  @doc """
  Reads how much a namespace may use.

  See `FerricStore.SDK.Management.get_quota/3`.

  ## Examples

      {:ok, _quota} = FerricStore.SDK.get_quota(client, "tenant:acme")
  """
  defdelegate get_quota(client, namespace, opts \\ []), to: Management

  @doc """
  Reads how much of its quota a namespace uses now.

  See `FerricStore.SDK.Management.quota_usage/3`.

  ## Examples

      {:ok, _usage} = FerricStore.SDK.quota_usage(client, "tenant:acme")
  """
  defdelegate quota_usage(client, namespace, opts \\ []), to: Management

  @doc """
  Reads the state of the cluster for a status page.

  See `FerricStore.SDK.Management.cluster_info/2`.

  ## Examples

      {:ok, _info} = FerricStore.SDK.cluster_info(client)
  """
  defdelegate cluster_info(client, opts \\ []), to: Management

  @doc """
  Reads how much of the server a namespace uses.

  See `FerricStore.SDK.Management.namespace_usage/3`.

  ## Examples

      {:ok, _usage} = FerricStore.SDK.namespace_usage(client, "tenant:acme")
  """
  defdelegate namespace_usage(client, prefix, opts \\ []), to: Management

  @doc """
  Searches Flows with the old command `FERRICSTORE.TELEMETRY FLOW_QUERY`.

  Deprecated: use `FerricStore.Flow.query/3` (`FLOW.QUERY`) instead. `ferricstore2` does
  not support `FERRICSTORE.TELEMETRY`.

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
  @spec flow_query(Management.client(), term(), keyword()) :: Management.response()
  def flow_query(client, attrs \\ %{}, opts \\ []),
    do: ManagementLegacyTelemetry.flow_query(client, attrs, opts)

  @doc """
  Reads the history of a Flow with the old command `FERRICSTORE.TELEMETRY FLOW_HISTORY`.

  Deprecated: use `FerricStore.Flow.history/3` (`FLOW.HISTORY`) instead. `ferricstore2`
  does not support `FERRICSTORE.TELEMETRY`.

  ## Examples

      # Instead of flow_history(client, "order-1001"):
      _events = FerricStore.Flow.history(client, "order-1001", count: 20)
  """
  @deprecated "Sends legacy Elixir-only FERRICSTORE.TELEMETRY FLOW_HISTORY " <>
                "(unsupported on ferricstore2). Use FerricStore.Flow.history/3 (FLOW.HISTORY) instead."
  @spec flow_history(Management.client(), binary(), term(), keyword()) :: Management.response()
  def flow_history(client, id, attrs \\ %{}, opts \\ []),
    do: ManagementLegacyTelemetry.flow_history(client, id, attrs, opts)

  @doc """
  Stores the definition of a call that others may start. Needs FerricStore Enterprise.

  See `FerricStore.SDK.Invocation.put_definition/3`.

  ## Examples

      {:ok, _definition} =
        FerricStore.SDK.invocation_definition_put(client, %{
          name: "send-email",
          acl: %{scope_required: true},
          partition: %{key: "tenant:{tenant}:invocation:send-email"}
        })
  """
  defdelegate invocation_definition_put(client, definition, opts \\ []),
    to: Invocation,
    as: :put_definition

  @doc """
  Reads the definition of a call. Needs FerricStore Enterprise.

  See `FerricStore.SDK.Invocation.get_definition/3`.

  ## Examples

      {:ok, _definition} = FerricStore.SDK.invocation_definition_get(client, "send-email")
  """
  defdelegate invocation_definition_get(client, name, opts \\ []),
    to: Invocation,
    as: :get_definition

  @doc """
  Lists the definitions of all calls. Needs FerricStore Enterprise.

  See `FerricStore.SDK.Invocation.list_definitions/2`.

  ## Examples

      {:ok, _definitions} = FerricStore.SDK.invocation_definition_list(client)
  """
  defdelegate invocation_definition_list(client, opts \\ []),
    to: Invocation,
    as: :list_definitions

  @doc """
  Starts a call that was defined before. Needs FerricStore Enterprise.

  See `FerricStore.SDK.Invocation.create/4`.

  ## Examples

      {:ok, _invocation} =
        FerricStore.SDK.invocation_create(client, "send-email", %{tenant: "acme"},
          context: %{subject: "user-1"}
        )
  """
  defdelegate invocation_create(client, name, attrs, opts \\ []), to: Invocation, as: :create

  @doc """
  Reads the state of a call. Needs FerricStore Enterprise.

  See `FerricStore.SDK.Invocation.get/3`.

  ## Examples

      {:ok, _invocation} = FerricStore.SDK.invocation_get(client, "inv-4711")
  """
  defdelegate invocation_get(client, id, opts \\ []), to: Invocation, as: :get

  @doc """
  Lists the partitions that have calls of a definition. Needs FerricStore Enterprise.

  See `FerricStore.SDK.Invocation.list_partitions/3`.

  ## Examples

      {:ok, _partitions} = FerricStore.SDK.invocation_partition_list(client, "send-email")
  """
  defdelegate invocation_partition_list(client, name, opts \\ []),
    to: Invocation,
    as: :list_partitions
end
