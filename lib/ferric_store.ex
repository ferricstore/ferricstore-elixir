defmodule FerricStore do
  @moduledoc """
  Connects to a Rust `ferricstore2` workflow server.

  `ferricstore2` keeps **Flows** on disk before a call returns: units of work such as a
  payment, an e-mail, or a video to encode. Workers claim them, and the server hands a
  Flow to another worker when one crashes. Start with `FerricStore.Queue` for jobs and
  `FerricStore.Workflow` for work with several steps, or run a local node inside your
  application with `embedded/1`.

      {:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

      queue = FerricStore.Queue.new(client, "email")
      "OK" = FerricStore.Queue.enqueue(queue, "welcome-42", payload: "ann@example.com")

  Legacy key-value helpers remain on this module for semver compatibility, but
  `ferricstore2` is a workflow-only server and returns an error for key-value commands.

  ## Results

  The functions here return the value itself, or `:ok` for a write without one. A
  failure is `{:error, %FerricStore.Error{}}`, and `error.raw` holds the reason. No
  function raises, but for `connect!/1`. `FerricStore.SDK` has the same functions with
  `{:ok, value}`, more of them, and more options.

  ## Starting the client

  One client serves the whole application and any number of processes. Put it in the
  supervision tree:

      children = [
        {FerricStore, url: "ferric://127.0.0.1:6388"}
      ]

      Supervisor.start_link(children, strategy: :one_for_one)

  Functions take the pid of the client. A registered name is not accepted; the guide
  [Web and serverless](web.md) shows a module that hands the pid out.
  """

  alias FerricStore.ACL.TemporaryLogins
  alias FerricStore.Client
  alias FerricStore.Compatibility
  alias FerricStore.Result
  alias FerricStore.SDK

  @doc """
  Lets a supervisor start the client: `{FerricStore, options}`.

  The options are those of `start_link/1`; a URL alone works too.

  ## Examples

      children = [
        {FerricStore, url: "ferric://127.0.0.1:6388"}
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
  Connects to a server and returns the client.

  Takes a URL or a list of options. Without `:url` and `:seeds` it connects to
  `ferric://127.0.0.1:6388`.

  Returns `{:ok, client}`. The client is linked to the caller. It returns
  `{:error, reason}` when an option is wrong, no node could be reached, or the server
  did not take the user name and password. Later it connects again by itself when a
  connection is lost.

  ## Address and sign-in

    * `:url` - where the server is. The scheme chooses the transport: `ferric://` is
      TCP (port 6388 unless given), `ferrics://` or `ferric+tls://` is TCP with TLS
      (port 6389), and `http://` or `https://` is HTTP. A native URL may hold the user
      name and the password.
    * `:seeds` - instead of `:url`, a list of `{host, port}` of one cluster. The
      client uses the first it can reach and learns the other nodes from it.
    * `:tls` - `true` for TLS together with `:seeds`.
    * `:username`, `:password` - sign in with these. A user name needs a password.
    * `:client_name` - a name for the server's list of connections, up to 1,024 bytes.

  ## Limits

    * `:connect_timeout` - milliseconds to open a connection, `5_000` unless given.
    * `:connections_per_endpoint` - connections to one node, `2` unless given. The
      second one opens when the first is busy.
    * `:max_in_flight` - requests that wait for an answer on one connection, `256`
      unless given. Above it a call returns an error at once.

  The guide [Transports and configuration](configuration.md) has all options, with
  those of TLS, HTTP and clusters.

  ## Examples

      {:ok, _client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388", client_name: "web-1")
  """
  defdelegate start_link(opts \\ []), to: Client

  @doc """
  Starts a ferricstore2 node as a child process of this application, and connects to it.

  For development, tests and applications on one machine: no server to install. The
  Flows are kept in `:data_dir` and are there again after a restart. Such a node has
  Flows only, no key-value functions.

  `FerricStore.Embedded` describes the options and how the node stops.

  ## Examples

      {:ok, client} = FerricStore.embedded(data_dir: "./.ferricstore")

      emails = FerricStore.Queue.new(client, "email")
      FerricStore.Queue.enqueue(emails, "welcome:user-42", payload: "user-42")

      :ok = FerricStore.close(client)
  """
  defdelegate embedded(opts), to: FerricStore.Embedded, as: :start_link

  @doc """
  Connects to a server and returns the client itself, or raises.

  For scripts and `iex`, where there is nothing to do without a connection. Takes the
  options of `start_link/1` and raises `FerricStore.Error` when it cannot connect.

  ## Examples

      client = FerricStore.connect!(url: "ferric://127.0.0.1:6388")
      "PONG" = FerricStore.ping(client)
  """
  defdelegate connect!(opts \\ []), to: Client

  @doc """
  Closes the client and its connections.

  Requests that are still open fail. A client of `embedded/1` also stops its node.
  Returns `:ok`, also for a client that is closed already.

  ## Examples

      :ok = FerricStore.close(client)
  """
  defdelegate close(client), to: Client

  @doc """
  Closes the client, waiting at most `timeout` milliseconds for it.

  The same as `close/1`, which waits 5 seconds.

  ## Examples

      :ok = FerricStore.close(client, 30_000)
  """
  defdelegate close(client, timeout), to: Client

  @doc """
  Sends several commands in one message and returns all answers.

  Use it when you know the commands beforehand: ten reads then cost one round trip
  instead of ten. The commands run in order. They are not a transaction: one that
  fails does not stop the others, and commands of other clients may run in between.

  Each command is a list, the name first. Returns a list with an answer for each
  command, in order. An answer is a map with `"status"` (`"ok"` or `"error"`) and
  `"value"`, which is the error message if it failed.

  ## Options

    * `:return` - `:compact` returns `[status, value]` lists instead of maps.
    * `:timeout`, `:call_timeout` - milliseconds, as in `FerricStore.SDK.KV`.
    * `:lane_id` - the lane of the connection, a number from 0; leave it out.
    * `:request_context` - a map that a trusted proxy adds about its caller, for
      servers that check it.

  ## Examples

      [["ok", _name], ["ok", _length]] =
        FerricStore.pipeline(
          client,
          [
            ["HGET", "customer:42", "name"],
            ["LLEN", "recent:customer-42"]
          ],
          return: :compact
        )
  """
  defdelegate pipeline(client, commands, opts \\ []), to: Client

  @doc """
  Sends several commands and returns at once, without waiting for the answers.

  Takes what `pipeline/3` takes. Returns a `FerricStore.AsyncRequest`; fetch the
  answers with `await/2`, from the same process.

  ## Examples

      request = FerricStore.async_pipeline(client, [["GET", "price:mug"]], return: :compact)
      # ... do something else in the meantime ...
      [["ok", _price]] = FerricStore.await(request)
  """
  defdelegate async_pipeline(client, commands, opts \\ []), to: Client

  @doc """
  Sends one request of the native protocol and returns at once.

  `opcode` is the name of the operation, such as `:get`, or its number, and `payload`
  is its map of fields. Most code reads better with a `Task` around the function it
  needs; use this when thousands of requests are under way and a process for each
  would be too much.

  Returns a `FerricStore.AsyncRequest` for `await/2`. An error in the arguments also
  comes back from `await/2`. Options: `:timeout`, `:call_timeout`, `:lane_id`,
  `:endpoint`, and `:key` or `:route_key` for the node that holds a key.

  ## Examples

      request = FerricStore.async_native(client, :get, %{"key" => "price:mug"})
      _price = FerricStore.await(request)
  """
  defdelegate async_native(client, opcode, payload, opts \\ []), to: Client

  @doc """
  Waits for the answer to an asynchronous request.

  Returns the value, as the function without `async` would. After `timeout`
  milliseconds (5 seconds unless given) it cancels the request and returns
  `{:error, %FerricStore.Error{raw: :timeout}}`; a write may still have happened. Only
  the process that sent the request can wait for it, and only once.

  ## Examples

      request = FerricStore.async_native(client, :get, %{"key" => "price:mug"})

      case FerricStore.await(request, 1_000) do
        {:error, %FerricStore.Error{raw: :timeout}} -> :too_slow
        price -> price
      end
  """
  defdelegate await(request, timeout \\ 5_000), to: Client

  @doc """
  Looks whether the answer to an asynchronous request is there.

  Returns `{:ok, value}`, or `nil` when there is none after `timeout` milliseconds
  (`0` unless given: do not wait). Unlike `await/2` it leaves the request running, so
  you can ask again.

  ## Examples

      request = FerricStore.async_native(client, :get, %{"key" => "price:mug"})

      case FerricStore.yield(request, 100) do
        {:ok, price} -> price
        nil -> FerricStore.await(request)
      end
  """
  defdelegate yield(request, timeout \\ 0), to: Client

  @doc """
  Gives up an asynchronous request whose answer is no longer wanted.

  Frees its place in the client. The server may have done the work already. If the
  request is an indefinite blocking wait on a native connection (such as `BLPOP key 0` or
  `XREAD BLOCK 0 …`), cancelling it gracefully retires and drains that connection once
  sibling in-flight requests finish so the server cancels the abandoned wait. Returns
  `:ok`.

  ## Examples

      request = FerricStore.async_native(client, :get, %{"key" => "report:huge"})
      :ok = FerricStore.cancel_async(request)
  """
  defdelegate cancel_async(request), to: Client

  @doc """
  The oldest `ferricstore2` server this version of the SDK works with.

  ## Examples

      iex> FerricStore.minimum_server_version()
      "0.2.17"
  """
  defdelegate minimum_server_version(), to: Compatibility

  @doc """
  The `ferricstore2` server versions this SDK is made for, as a `Version` requirement.

  ## Examples

      iex> Version.match?("0.2.17", FerricStore.server_version_requirement())
      true
  """
  defdelegate server_version_requirement(), to: Compatibility

  @doc """
  Issues a time-limited temporary login via `ACL ISSUE`.

  Returns a `FerricStore.TemporaryLogin` struct (whose `:password` is redacted by
  `Inspect` and `String.Chars`) or `{:error, %FerricStore.Error{}}`. See
  `FerricStore.ACL.TemporaryLogins.issue/2` for all options.

  ## Examples

      login =
        FerricStore.issue_temporary_login(client,
          ttl_seconds: 300,
          max_seconds: 3_600,
          name: "mailer",
          types: ["mail"],
          rules: ["~acme:*", "+@worker"]
        )

      login.username
  """
  @spec issue_temporary_login(pid(), keyword()) ::
          FerricStore.TemporaryLogin.t() | {:error, FerricStore.Error.t()}
  def issue_temporary_login(client, opts),
    do: client |> TemporaryLogins.issue(opts) |> Result.unwrap()

  @doc """
  Extends the expiration of a temporary login via `ACL RENEW`.

  Returns a `FerricStore.TemporaryLoginRenewal` struct or `{:error, %FerricStore.Error{}}`.
  See `FerricStore.ACL.TemporaryLogins.renew/4`.

  ## Examples

      renewal = FerricStore.renew_temporary_login(client, "mailer.abc", 600)
      renewal.expires_at_ms
  """
  @spec renew_temporary_login(pid(), binary(), pos_integer(), keyword()) ::
          FerricStore.TemporaryLoginRenewal.t() | {:error, FerricStore.Error.t()}
  def renew_temporary_login(client, username, ttl_seconds, opts \\ []),
    do: client |> TemporaryLogins.renew(username, ttl_seconds, opts) |> Result.unwrap()

  @doc """
  Revokes one or more temporary logins via `ACL REVOKE` and returns the revoked count.

  Accepts a single username, a list of usernames, `:all`, or options such as
  `[all: true, issued_by: "scaler"]`. See `FerricStore.ACL.TemporaryLogins.revoke/3`.

  ## Examples

      _count = FerricStore.revoke_temporary_logins(client, "mailer.abc")
      _all = FerricStore.revoke_temporary_logins(client, all: true, issued_by: "scaler")
  """
  @spec revoke_temporary_logins(pid(), binary() | [binary()] | :all | keyword(), keyword()) ::
          non_neg_integer() | {:error, FerricStore.Error.t()}
  def revoke_temporary_logins(client, target_or_opts, opts \\ []),
    do: client |> TemporaryLogins.revoke(target_or_opts, opts) |> Result.unwrap()

  @doc """
  Lists active temporary logins via `ACL ISSUED`.

  Returns a list of `FerricStore.IssuedTemporaryLogin` structs or
  `{:error, %FerricStore.Error{}}`. See `FerricStore.ACL.TemporaryLogins.list/2` for
  `:all` and `:issued_by` options.

  ## Examples

      logins = FerricStore.list_temporary_logins(client, issued_by: "scaler")
      Enum.map(logins, & &1.username)
  """
  @spec list_temporary_logins(pid(), keyword()) ::
          [FerricStore.IssuedTemporaryLogin.t()] | {:error, FerricStore.Error.t()}
  def list_temporary_logins(client, opts \\ []),
    do: client |> TemporaryLogins.list(opts) |> Result.unwrap()

  @doc """
  Sends any server command by name, for those the SDK has no function for.

  `args` are the arguments in the order of the server's manual. Returns the reply as
  the server gives it, or `{:error, %FerricStore.Error{}}`.

  ## Options

    * `:key` or `:route_key` - the key the command is about, for a command the client
      does not know.
    * `:timeout`, `:call_timeout` - milliseconds, as in `FerricStore.SDK.KV`.
    * `:lane_id`, `:endpoint` - as in `FerricStore.SDK.command/4`.

  Do not send commands that change the connection, such as `MULTI`, `WATCH`,
  `SUBSCRIBE` and `SELECT`: all callers of the client share it. Blocking commands such as
  `BLPOP` or `XREAD` with `BLOCK` extend the default wait automatically; if an indefinite
  `BLOCK 0` wait times out or is cancelled on a native connection, that connection is
  gracefully retired and drained once sibling in-flight requests finish so the server
  cancels the abandoned wait. See `FerricStore.SDK.command/4`.

  ## Examples

      # How many seconds the session still has.
      _seconds = FerricStore.command(client, "TTL", ["session:8f2c"])
  """
  def command(client, command, args \\ [], opts \\ []) do
    Client.command(client, command, args, opts)
  end

  @doc """
  Asks the server for a sign of life. Returns `"PONG"`.

  ## Examples

      healthy? = FerricStore.ping(client) == "PONG"
  """
  def ping(client), do: command(client, "PING")

  @doc """
  Reads the value of a key. Returns `nil` when it is missing or expired.

  Retained for semver compatibility only: `ferricstore2` is a workflow-only server and
  does not support key-value commands. This holds for all key-value functions from here
  on.

  ## Examples

      case FerricStore.get(client, "session:8f2c") do
        nil -> :signed_out
        {:error, error} -> {:unavailable, error.raw}
        user_id -> {:signed_in, user_id}
      end
  """
  def get(client, key), do: client |> SDK.get(key) |> Result.unwrap()

  @doc """
  Stores a value under a key. Returns `:ok`.

  `FerricStore.SDK.KV.set/4` describes the options: `:ttl` for an expiry time in
  milliseconds, `:nx` to store only if the key is not there, and more. With `:nx` or
  `:xx` it returns `true` or `false` for stored or not.

  ## Examples

      :ok = FerricStore.set(client, "session:8f2c", "user-42", ttl: 30 * 60_000)
  """
  def set(client, key, value, opts \\ []),
    do: client |> SDK.set(key, value, opts) |> Result.unwrap()

  @doc """
  Deletes one key or a list of keys. Returns how many there were.

  The keys of a list must be on one shard, so give them the same `{tag}`, or pass
  `atomicity: :per_shard`; see `FerricStore.SDK.KV.del/3`.

  ## Examples

      _count = FerricStore.delete(client, "session:8f2c")
  """
  def delete(client, key_or_keys, opts \\ [])

  def delete(client, keys, opts) when is_list(keys),
    do: client |> SDK.del(keys, opts) |> Result.unwrap()

  def delete(client, key, opts), do: delete(client, [key], opts)

  @doc """
  Reads many keys with one call. Returns their values in order, `nil` for a missing one.

  ## Examples

      [_price, _stock] = FerricStore.mget(client, ["price:mug", "stock:mug"])
  """
  def mget(client, keys), do: client |> SDK.mget(keys) |> Result.unwrap()

  @doc """
  Stores many keys at once, all or none. Returns `:ok`.

  `pairs` is a map or a list of `{key, value}`. All keys need the same `{tag}`; see
  `FerricStore.SDK.KV.mset/3`.

  ## Examples

      :ok =
        FerricStore.mset(client, %{"{order:1001}:status" => "paid", "{order:1001}:total" => "49.90"})
  """
  def mset(client, pairs, opts \\ []),
    do: client |> SDK.mset(pairs, opts) |> Result.unwrap()

  @doc """
  Stores many keys at once if none of them is there yet. Returns `true` if it did.

  All keys need the same `{tag}`; see `FerricStore.SDK.KV.msetnx/3`.

  ## Examples

      free? = FerricStore.msetnx(client, %{"{signup}:name:ada" => "user-7"})
  """
  def msetnx(client, pairs, opts \\ []),
    do: client |> SDK.msetnx(pairs, opts) |> Result.unwrap()

  @doc """
  Sets one field of a hash. Returns `1` for a new field and `0` for a changed one.

  To set several fields at once use `FerricStore.SDK.hset/4`, which takes a map.

  ## Examples

      _new = FerricStore.hset(client, "customer:42", "plan", "pro")
  """
  def hset(client, key, field, value),
    do: client |> SDK.hset(key, %{field => value}) |> Result.unwrap()

  @doc """
  Reads one field of a hash. Returns `nil` when it is missing.

  ## Examples

      _plan = FerricStore.hget(client, "customer:42", "plan")
  """
  def hget(client, key, field), do: client |> SDK.hget(key, field) |> Result.unwrap()

  @doc """
  Reads several fields of a hash. Returns their values in order, `nil` for a missing one.

  ## Examples

      [_name, _plan] = FerricStore.hmget(client, "customer:42", ["name", "plan"])
  """
  def hmget(client, key, fields), do: client |> SDK.hmget(key, fields) |> Result.unwrap()

  @doc """
  Reads a whole hash as a map, `%{}` when the key is missing.

  ## Examples

      customer = FerricStore.hgetall(client, "customer:42")
      greeting = "Hello " <> Map.get(customer, "name", "guest")
  """
  def hgetall(client, key), do: client |> SDK.hgetall(key) |> Result.unwrap()

  @doc """
  Puts one value or a list of values at the front of a list. Returns its new length.

  For jobs that must survive a crashed worker use `FerricStore.Queue` instead.

  ## Examples

      _length = FerricStore.lpush(client, "recent:customer-42", "opened order 1001")
  """
  def lpush(client, key, values), do: client |> SDK.lpush(key, values) |> Result.unwrap()

  @doc """
  Puts one value or a list of values at the end of a list. Returns its new length.

  ## Examples

      2 = FerricStore.rpush(client, "steps:order-1001", ["packed", "handed to courier"])
  """
  def rpush(client, key, values), do: client |> SDK.rpush(key, values) |> Result.unwrap()

  @doc """
  Takes the first value off a list. Returns `nil` when the list is empty.

  ## Examples

      _oldest = FerricStore.lpop(client, "pages:to-warm")
  """
  def lpop(client, key), do: client |> SDK.lpop(key) |> Result.unwrap()

  @doc """
  Takes the last value off a list. Returns `nil` when the list is empty.

  ## Examples

      _last_change = FerricStore.rpop(client, "undo:document-7")
  """
  def rpop(client, key), do: client |> SDK.rpop(key) |> Result.unwrap()

  @doc """
  Reads a part of a list, from position `start` to `stop`, both included.

  Positions count from 0, and negative ones from the end; `0, -1` is the whole list.
  Returns a list, empty for a missing key.

  ## Examples

      _ten_newest = FerricStore.lrange(client, "recent:customer-42", 0, 9)
  """
  def lrange(client, key, start, stop),
    do: client |> SDK.lrange(key, start, stop) |> Result.unwrap()

  @doc """
  Adds one member or a list of members to a set. Returns how many were not in it before.

  ## Examples

      first_visit? = FerricStore.sadd(client, "visitors:2026-03-01", "customer-42") == 1
  """
  def sadd(client, key, members), do: client |> SDK.sadd(key, members) |> Result.unwrap()

  @doc """
  Removes one member or a list of members from a set. Returns how many were in it.

  ## Examples

      _removed = FerricStore.srem(client, "online:room-7", "customer-42")
  """
  def srem(client, key, members), do: client |> SDK.srem(key, members) |> Result.unwrap()

  @doc """
  Reads all members of a set, in no order. Returns `[]` for a missing key.

  ## Examples

      _people = FerricStore.smembers(client, "online:room-7")
  """
  def smembers(client, key), do: client |> SDK.smembers(key) |> Result.unwrap()

  @doc """
  Says whether a member is in a set: `true` or `false`.

  ## Examples

      blocked? = FerricStore.sismember(client, "blocked:ips", "203.0.113.9") == true
  """
  def sismember(client, key, member), do: client |> SDK.sismember(key, member) |> Result.unwrap()

  @doc """
  Adds a member with a score to a sorted set, or changes its score.

  Returns `1` for a new member and `0` for one that was there. For several at once use
  `FerricStore.SDK.zadd/4`.

  ## Examples

      _new = FerricStore.zadd(client, "leaderboard:march", 1250, "ada")
  """
  def zadd(client, key, score, member),
    do: client |> SDK.zadd(key, [{score, member}]) |> Result.unwrap()

  @doc """
  Removes one member or a list of members from a sorted set. Returns how many were in it.

  ## Examples

      _removed = FerricStore.zrem(client, "leaderboard:march", "ada")
  """
  def zrem(client, key, members), do: client |> SDK.zrem(key, members) |> Result.unwrap()

  @doc """
  Reads members of a sorted set by position, the lowest score first.

  `start` and `stop` count from 0, both included, and negative ones count from the
  end. With `withscores: true` it returns `{member, score}` tuples.

  ## Examples

      # The three best, best first.
      client
      |> FerricStore.zrange("leaderboard:march", -3, -1, withscores: true)
      |> Enum.reverse()
  """
  def zrange(client, key, start, stop, opts \\ []),
    do: client |> SDK.zrange(key, start, stop, opts) |> Result.unwrap()

  @doc """
  Reads the score of a member of a sorted set as a float. Returns `nil` when it is missing.

  ## Examples

      _points = FerricStore.zscore(client, "leaderboard:march", "ada")
  """
  def zscore(client, key, member), do: client |> SDK.zscore(key, member) |> Result.unwrap()
end
