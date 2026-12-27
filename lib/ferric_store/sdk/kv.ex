defmodule FerricStore.SDK.KV do
  @moduledoc """
  Stores and reads keys: strings, hashes, lists, sets, sorted sets, locks, rate
  limits and cached results.

  **Retained for semver compatibility only: `ferricstore2` is a workflow-only server
  (Flows only).** Against `ferricstore2` or an embedded node these functions return an
  error.

  Use this module when you want `{:ok, value}` and `{:error, reason}` back and all
  options of a command. `FerricStore` has the most common ones in a shorter form
  that returns the value itself. The same functions are also in `FerricStore.SDK`.

      alias FerricStore.SDK.KV

      {:ok, :ok} = KV.set(client, "session:8f2c", "user-42", ttl: 30 * 60_000)
      {:ok, "user-42"} = KV.get(client, "session:8f2c")

  A write returns after it is on disk, and every command changes its key at once
  or not at all.

  ## Keys and values

  Keys and values are binaries. Encode anything else first, for example with
  `Jason.encode!/1`. A key has at most 65,535 bytes. Expired keys read as missing.

  The server spreads keys over shards. Commands that write several keys at once
  need them together. Keys with the same text in braces always are:
  `"{cart:42}:items"` and `"{cart:42}:total"`. In a hash, a list or a set all
  members live under one key, so there the question does not come up.

  ## Options that every function takes

    * `:timeout` - milliseconds to wait for the answer, `5_000` unless given, or
      `:infinity`. After it the function returns `{:error, :timeout}`; a write may
      still have happened.
    * `:call_timeout` - a limit in milliseconds for the whole call, with the time
      in the queue of the client. Without it `:timeout` is the limit.
    * `:idempotent` - accepted for older callers. It changes nothing: the client
      repeats a read after a lost connection, and never a write.

  ## Errors

    * `{:invalid_kv_input, details}` - an argument is wrong. Nothing was sent.
    * `{:batch_too_large, details}` - more than 100,000 keys, pairs or members.
    * `{:cross_slot_keys, operation}` - the keys of a write are not together; see
      [Keys and values](#module-keys-and-values).
    * A map with `"message"`, `"code"`, `"retryable"`, `"safe_to_retry"` and
      `"retry_after_ms"` - the server refused the command. A message that starts
      with `WRONGTYPE` means that the key holds another type, for example a list
      where the command needs a hash.
    * `{:retry_failed, first, last}` - the client has tried twice and nothing was
      done. The last reason is `{:busy, details}` when the server has too much to do;
      wait for `details["retry_after_ms"]` milliseconds. It is
      `{:connect_failed, reason}` when the server cannot be reached.
    * `{:noperm, details}` - the user of this client may not do that.
    * `:timeout` and `{:transport_failed, reason}` - no answer came. Repeat a read
      freely, and a write if doing it twice is harmless.
  """

  alias FerricStore.SDK.KV.{CollectionCommands, Runtime, ScalarCommands}

  @typedoc """
  The process that `FerricStore.start_link/1` or `FerricStore.SDK.start_link/1`
  returned. Registered names are not accepted.
  """
  @type client :: pid()

  @doc """
  Reads the value of a key.

  Returns `{:ok, value}`, and `{:ok, nil}` for a key that is missing or expired. A
  key that holds a hash, a list or a set also reads as `nil`. For several keys use
  `mget/3`, which needs one call.

  ## Examples

      case FerricStore.SDK.KV.get(client, "session:8f2c") do
        {:ok, nil} -> :signed_out
        {:ok, user_id} -> {:signed_in, user_id}
        {:error, reason} -> {:unavailable, reason}
      end
  """
  @spec get(client(), binary(), keyword()) :: {:ok, binary() | nil} | {:error, term()}
  def get(client, key, opts \\ []),
    do: Runtime.call(:get, opts, &ScalarCommands.get(client, key, &1))

  @doc """
  Stores a value under a key, over whatever was there.

  The key loses its old expiry time unless `:keepttl` is given.

  ## Options

  At most one of these four, for the expiry:

    * `:ttl` - milliseconds until the key expires. `0`, or none of the four,
      means never.
    * `:exat` - the time it expires, in seconds since 1970.
    * `:pxat` - the time it expires, in milliseconds since 1970.
    * `:keepttl` - `true` keeps the expiry time that the key has now.

  And:

    * `:nx` - `true` stores only if the key is not there. Not together with `:xx`.
    * `:xx` - `true` stores only if the key is there.
    * `:get` - `true` returns the old value instead of `:ok`.
    * `:timeout`, `:call_timeout` - see the [module page](#module-options-that-every-function-takes).

  Returns `{:ok, :ok}`. With `:nx` or `:xx` it is `{:ok, true}` when the value was
  stored and `{:ok, false}` when it was not. With `:get` it is `{:ok, old_value}`,
  or `{:ok, nil}` when there was none.

  ## Examples

      # A session that ends after 30 minutes.
      {:ok, :ok} = FerricStore.SDK.KV.set(client, "session:8f2c", "user-42", ttl: 30 * 60_000)

      # Handle a payment event once, even if the provider sends it again.
      case FerricStore.SDK.KV.set(client, "seen:evt_991", "1", nx: true, ttl: 86_400_000) do
        {:ok, true} -> MyApp.Payments.apply_event("evt_991")
        {:ok, false} -> :already_handled
      end
  """
  @spec set(client(), binary(), binary(), keyword()) :: {:ok, term()} | {:error, term()}
  def set(client, key, value, opts \\ []),
    do: Runtime.call(:set, opts, &ScalarCommands.set(client, key, value, &1))

  @doc """
  Deletes one key or a list of keys, and says how many there were.

  Returns `{:ok, count}`. Missing keys are not counted and are no error.

  A list of keys is deleted at once or not at all, so the keys must be on one
  shard; use keys with the same `{tag}`. For keys that have nothing to do with each
  other, give `atomicity: :per_shard`: each shard then deletes its keys on its own,
  and after an error some may be gone and others not.

  ## Options

    * `:atomicity` - `:per_shard`, or nothing.
    * `:max_group_concurrency` - how many shards are asked at the same time with
      `:per_shard`: 1 to 256, `32` unless given.
    * `:timeout`, `:call_timeout` - see the [module page](#module-options-that-every-function-takes).

  ## Examples

      # The customer checked out: drop the cart.
      {:ok, 2} = FerricStore.SDK.KV.del(client, ["{cart:42}:items", "{cart:42}:total"])

      # Old report files, spread over all shards.
      {:ok, _count} =
        FerricStore.SDK.KV.del(client, ["report:1", "report:2"], atomicity: :per_shard)
  """
  @spec del(client(), binary() | [binary()], keyword()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  def del(client, keys, opts \\ []),
    do: Runtime.call(:del, opts, &CollectionCommands.del(client, keys, &1))

  @doc """
  Reads many keys with one call.

  Returns `{:ok, values}` in the order of `keys`, with `nil` for a missing one. The
  client asks all shards that hold a key at the same time and puts the answers
  together, so the values are not a snapshot of one moment. An empty list returns
  `{:ok, []}` without asking the server.

  ## Options

    * `:max_group_concurrency` - how many shards are asked at the same time: 1 to
      256, `32` unless given.
    * `:timeout`, `:call_timeout` - see the [module page](#module-options-that-every-function-takes).

  ## Examples

      {:ok, [price, stock, nil]} =
        FerricStore.SDK.KV.mget(client, ["price:mug", "stock:mug", "price:no-such-thing"])
  """
  @spec mget(client(), [binary()], keyword()) :: {:ok, [binary() | nil]} | {:error, term()}
  def mget(client, keys, opts \\ []),
    do: Runtime.call(:mget, opts, &CollectionCommands.mget(client, keys, &1))

  @doc """
  Stores many keys at once: all of them or none.

  `pairs` is a map, or a list of `{key, value}`. All keys need the same `{tag}`;
  otherwise the function returns a `:cross_slot_keys` error and stores nothing. For
  keys that do not belong together call `set/4` for each, or use
  `FerricStore.pipeline/3`.

  Returns `{:ok, :ok}`.

  ## Options

    * `:max_group_concurrency` - accepted as in `mget/3`; one slot needs one
      request, so it changes nothing here.
    * `:timeout`, `:call_timeout` - see the [module page](#module-options-that-every-function-takes).

  ## Examples

      {:ok, :ok} =
        FerricStore.SDK.KV.mset(client, %{
          "{order:1001}:status" => "paid",
          "{order:1001}:total" => "49.90"
        })
  """
  @spec mset(client(), %{binary() => binary()} | [{binary(), binary()}], keyword()) ::
          {:ok, :ok} | {:error, term()}
  def mset(client, pairs, opts \\ []),
    do: Runtime.call(:mset, opts, &CollectionCommands.mset(client, pairs, &1))

  @doc """
  Stores many keys at once, but only if none of them is there yet.

  Use it to claim several names together, such as a user name and an e-mail
  address. All keys need the same `{tag}`, and the list must not be empty.

  Returns `{:ok, true}` when all were stored, and `{:ok, false}` when at least one
  key was there already and so nothing was stored.

  ## Examples

      taken? =
        case FerricStore.SDK.KV.msetnx(client, %{
               "{signup}:name:ada" => "user-7",
               "{signup}:email:ada@example.com" => "user-7"
             }) do
          {:ok, true} -> false
          {:ok, false} -> true
        end
  """
  @spec msetnx(client(), %{binary() => binary()} | [{binary(), binary()}], keyword()) ::
          {:ok, boolean()} | {:error, term()}
  def msetnx(client, pairs, opts \\ []),
    do: Runtime.call(:msetnx, opts, &CollectionCommands.msetnx(client, pairs, &1))

  @doc """
  Replaces a value only if it is still the one you read (compare and swap).

  Use it when two processes may change the same key and neither may overwrite the
  other's work without knowing.

  Returns `{:ok, true}` when the value was replaced, `{:ok, false}` when the key
  holds something else than `expected`, and `{:ok, nil}` when the key is missing.
  After `false`, read the key again and decide anew.

  ## Options

    * `:ttl` - milliseconds until the key expires after the change.
    * `:timeout`, `:call_timeout` - see the [module page](#module-options-that-every-function-takes).

  ## Examples

      # Ship the order, unless somebody cancelled it in the meantime.
      case FerricStore.SDK.KV.cas(client, "order:1001:status", "paid", "shipping") do
        {:ok, true} -> MyApp.Shipping.start("1001")
        {:ok, false} -> :status_changed
        {:ok, nil} -> :no_such_order
      end
  """
  @spec cas(client(), binary(), binary(), binary(), keyword()) ::
          {:ok, boolean() | nil} | {:error, term()}
  def cas(client, key, expected, value, opts \\ []),
    do: Runtime.call(:cas, opts, &ScalarCommands.cas(client, key, expected, value, &1))

  @doc """
  Takes a lock that only one owner can hold at a time.

  Use it for work that must not run twice at once, such as a nightly report on one
  of several servers. `owner` is any text that names this holder; make it unique
  for each attempt. The lock ends by itself after `ttl_ms` milliseconds, so a
  crashed holder does not block the others for ever.

  Returns `{:ok, :ok}`. When someone else holds the lock it returns an error at
  once and does not wait. The same `owner` may take its lock again, which starts
  the time anew.

  The lock can run out while the work still goes on. Call `extend/5` in time, and
  do not let the lock be the only guard of something that must never happen twice.

  ## Examples

      owner = "report-" <> Base.encode16(:crypto.strong_rand_bytes(8))

      case FerricStore.SDK.KV.lock(client, "lock:nightly-report", owner, 60_000) do
        {:ok, :ok} ->
          MyApp.Reports.build()
          FerricStore.SDK.KV.unlock(client, "lock:nightly-report", owner)

        {:error, _held_by_another} ->
          :skipped
      end
  """
  @spec lock(client(), binary(), binary(), pos_integer(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def lock(client, key, owner, ttl_ms, opts \\ []),
    do: Runtime.call(:lock, opts, &ScalarCommands.lock(client, key, owner, ttl_ms, &1))

  @doc """
  Gives a lock back before its time runs out.

  `owner` must be the text the lock was taken with. Returns `{:ok, 1}`. A lock that
  ran out, or that someone else holds, returns an error; it is not touched.

  ## Examples

      case FerricStore.SDK.KV.unlock(client, "lock:nightly-report", "server-1:run-881") do
        {:ok, 1} -> :released
        {:error, _lost} -> :the_lock_ran_out_before_the_work_was_done
      end
  """
  @spec unlock(client(), binary(), binary(), keyword()) :: {:ok, term()} | {:error, term()}
  def unlock(client, key, owner, opts \\ []),
    do: Runtime.call(:unlock, opts, &ScalarCommands.unlock(client, key, owner, &1))

  @doc """
  Keeps a lock for longer while its work is still going on.

  The lock then ends `ttl_ms` milliseconds from now, whatever was left of it.
  Returns `{:ok, 1}`. If the lock ran out or belongs to someone else it returns an
  error: stop the work then, since another holder may have begun.

  ## Examples

      case FerricStore.SDK.KV.extend(client, "lock:nightly-report", "server-1:run-881", 60_000) do
        {:ok, 1} -> :go_on
        {:error, _lost} -> :stop
      end
  """
  @spec extend(client(), binary(), binary(), pos_integer(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def extend(client, key, owner, ttl_ms, opts \\ []),
    do: Runtime.call(:extend, opts, &ScalarCommands.extend(client, key, owner, ttl_ms, &1))

  @doc """
  Counts a request against a limit, and says whether it may go ahead.

  Use it to allow, say, 100 calls a minute for each customer, over all your
  servers together. The window slides: what was used in the window before still
  counts in part, so there is no burst at the turn of the minute.

  `window_ms` is the length of the window in milliseconds, `max` how much fits into
  it, and `count` how much this call uses, `1` unless given.

  Returns `{:ok, [status, used, remaining, reset_ms]}`:

    * `status` - `"allowed"`, or `"denied"` when `count` does not fit any more. A
      denied call is not counted.
    * `used` and `remaining` - what the window holds now, and what still fits.
    * `reset_ms` - milliseconds until the window ends.

  ## Examples

      case FerricStore.SDK.KV.ratelimit_add(client, "limit:api:customer-42", 60_000, 100) do
        {:ok, ["allowed", _used, remaining, _reset_ms]} -> {:ok, remaining}
        {:ok, ["denied", _used, _remaining, reset_ms]} -> {:retry_after_ms, reset_ms}
      end
  """
  @spec ratelimit_add(client(), binary(), pos_integer(), pos_integer(), pos_integer(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def ratelimit_add(client, key, window_ms, max, count \\ 1, opts \\ []),
    do:
      Runtime.call(
        :ratelimit_add,
        opts,
        &ScalarCommands.ratelimit_add(client, key, window_ms, max, count, &1)
      )

  @doc """
  Reads a cached value, and picks one caller to make it when it is missing.

  Without this, a popular key that expires sends every request to the database at
  the same moment. Here the first caller is told to compute. All others wait until
  that caller hands in the value, and get it too.

  Returns:

    * `{:ok, ["hit", value]}` - the value is there.
    * `{:ok, ["compute", hint, token]}` - you are the one. Make the value and call
      `fetch_or_compute_result/6` with the `token`, or `fetch_or_compute_error/5`
      if it cannot be made. The server waits 30 seconds for you, and refuses a value
      that comes later.
    * `{:error, %{"message" => message}}` - you waited for nothing. The message is that
      of `fetch_or_compute_error/5`, `"compute owner terminated"` when the caller who
      computed has lost its connection, or `":timeout"` after the 30 seconds. Call
      again; you may be the one then.

  `ttl_ms` is how long the value should be kept, in milliseconds. Those who wait do
  so as long as the server lets them, but no longer than `ttl_ms`. With a `:timeout`
  they wait no longer than that, so give more than the work takes.

  ## Options

    * `:hint` - a text for the caller that computes; it comes back as `hint`. Empty
      unless given.
    * `:timeout`, `:call_timeout` - see the [module page](#module-options-that-every-function-takes).

  ## Examples

      alias FerricStore.SDK.KV

      case KV.fetch_or_compute(client, "page:home", 60_000, timeout: 30_000) do
        {:ok, ["hit", html]} ->
          html

        {:ok, ["compute", _hint, token]} ->
          html = MyApp.Pages.render("home")
          {:ok, :ok} = KV.fetch_or_compute_result(client, "page:home", token, html, 60_000)
          html
      end
  """
  @spec fetch_or_compute(client(), binary(), pos_integer(), keyword()) ::
          {:ok, [term()]} | {:error, term()}
  def fetch_or_compute(client, key, ttl_ms, opts \\ []),
    do:
      Runtime.call(
        :fetch_or_compute,
        opts,
        &ScalarCommands.fetch_or_compute(client, key, ttl_ms, &1)
      )

  @doc """
  Hands in the value that `fetch_or_compute/4` asked this caller to make.

  `token` is the one from that answer. The value is stored for `ttl_ms`
  milliseconds, and everyone who waits for it gets it. Returns `{:ok, :ok}`, or an
  error when the token is no longer valid because the 30 seconds were over.

  ## Examples

      {:ok, ["compute", _hint, token]} =
        FerricStore.SDK.KV.fetch_or_compute(client, "rates:eur", 60_000)

      rates = Jason.encode!(MyApp.Bank.exchange_rates("EUR"))

      {:ok, :ok} =
        FerricStore.SDK.KV.fetch_or_compute_result(client, "rates:eur", token, rates, 60_000)
  """
  @spec fetch_or_compute_result(
          client(),
          binary(),
          binary(),
          binary(),
          pos_integer(),
          keyword()
        ) :: {:ok, term()} | {:error, term()}
  def fetch_or_compute_result(client, key, token, value, ttl_ms, opts \\ []),
    do:
      Runtime.call(
        :fetch_or_compute_result,
        opts,
        &ScalarCommands.fetch_or_compute_result(client, key, token, value, ttl_ms, &1)
      )

  @doc """
  Tells those who wait for a cached value that it could not be made.

  Call it when the work after `fetch_or_compute/4` fails. The others then get an
  error with `message` right away, instead of waiting until the time runs out.
  Nothing is stored. Returns `{:ok, :ok}`.

  ## Examples

      alias FerricStore.SDK.KV

      {:ok, ["compute", _hint, token]} = KV.fetch_or_compute(client, "rates:usd", 60_000)

      case MyApp.Bank.fetch_rates("USD") do
        {:ok, rates} -> KV.fetch_or_compute_result(client, "rates:usd", token, rates, 60_000)
        {:error, _down} -> KV.fetch_or_compute_error(client, "rates:usd", token, "bank is down")
      end
  """
  @spec fetch_or_compute_error(client(), binary(), binary(), binary(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def fetch_or_compute_error(client, key, token, message, opts \\ []),
    do:
      Runtime.call(
        :fetch_or_compute_error,
        opts,
        &ScalarCommands.fetch_or_compute_error(client, key, token, message, &1)
      )

  @doc """
  Sets fields of a hash. Other fields stay as they are.

  A hash keeps several named values under one key, such as the parts of a customer
  record, and each can be read and changed alone. A missing key becomes a new hash.

  Returns `{:ok, count}`, the number of fields that were new. It is `0` when all of
  them were there before and only their values changed.

  ## Examples

      {:ok, 2} =
        FerricStore.SDK.KV.hset(client, "customer:42", %{"name" => "Ada", "plan" => "free"})

      {:ok, 0} = FerricStore.SDK.KV.hset(client, "customer:42", %{"plan" => "pro"})
  """
  @spec hset(client(), binary(), %{binary() => binary()}, keyword()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  def hset(client, key, fields, opts \\ []),
    do: Runtime.call(:hset, opts, &CollectionCommands.hset(client, key, fields, &1))

  @doc """
  Reads one field of a hash.

  Returns `{:ok, value}`, or `{:ok, nil}` when the field or the key is missing. Use
  `hmget/4` for several fields and `hgetall/3` for all of them.

  ## Examples

      {:ok, plan} = FerricStore.SDK.KV.hget(client, "customer:42", "plan")
  """
  @spec hget(client(), binary(), binary(), keyword()) ::
          {:ok, binary() | nil} | {:error, term()}
  def hget(client, key, field, opts \\ []),
    do: Runtime.call(:hget, opts, &ScalarCommands.hget(client, key, field, &1))

  @doc """
  Reads several fields of a hash with one call.

  Returns `{:ok, values}` in the order of `fields`, with `nil` for a missing one.

  ## Examples

      {:ok, [name, plan]} = FerricStore.SDK.KV.hmget(client, "customer:42", ["name", "plan"])
  """
  @spec hmget(client(), binary(), [binary()], keyword()) ::
          {:ok, [binary() | nil]} | {:error, term()}
  def hmget(client, key, fields, opts \\ []),
    do: Runtime.call(:hmget, opts, &CollectionCommands.hmget(client, key, fields, &1))

  @doc """
  Reads a whole hash as a map.

  Returns `{:ok, map}`, and `{:ok, %{}}` for a missing key. The answer grows with
  the hash; read the fields you need with `hmget/4` when it can have thousands.

  ## Examples

      {:ok, customer} = FerricStore.SDK.KV.hgetall(client, "customer:42")
      greeting = "Hello " <> Map.get(customer, "name", "guest")
  """
  @spec hgetall(client(), binary(), keyword()) :: {:ok, map()} | {:error, term()}
  def hgetall(client, key, opts \\ []),
    do: Runtime.call(:hgetall, opts, &ScalarCommands.hgetall(client, key, &1))

  @doc """
  Puts values at the front of a list.

  `values` is one value or a list. They go in one after the other, so the last one
  ends up first. A missing key becomes a new list. Returns `{:ok, length}` with the
  new length of the list.

  A list only keeps values in order. For jobs that must survive a crashed worker
  use `FerricStore.Queue`.

  ## Examples

      # The newest events of a customer first.
      {:ok, _length} = FerricStore.SDK.KV.lpush(client, "recent:customer-42", "opened order 1001")
  """
  @spec lpush(client(), binary(), binary() | [binary()], keyword()) ::
          {:ok, term()} | {:error, term()}
  def lpush(client, key, values, opts \\ []),
    do: Runtime.call(:lpush, opts, &CollectionCommands.lpush(client, key, values, &1))

  @doc """
  Puts values at the end of a list, in the order given.

  `values` is one value or a list. A missing key becomes a new list. Returns
  `{:ok, length}` with the new length of the list.

  ## Examples

      {:ok, 2} =
        FerricStore.SDK.KV.rpush(client, "steps:order-1001", ["packed", "handed to courier"])
  """
  @spec rpush(client(), binary(), binary() | [binary()], keyword()) ::
          {:ok, term()} | {:error, term()}
  def rpush(client, key, values, opts \\ []),
    do: Runtime.call(:rpush, opts, &CollectionCommands.rpush(client, key, values, &1))

  @doc """
  Takes values off the front of a list.

  `count` is how many, `1` unless given. Returns `{:ok, value}`, or `{:ok, nil}`
  when the list is empty. With a `count` above 1 it is `{:ok, values}`, a list with
  at most that many.

  A value is gone from the server as soon as it is taken. If the process stops
  before it is done with it, it is lost.

  ## Examples

      {:ok, oldest} = FerricStore.SDK.KV.lpop(client, "thumbnails:to-warm")
  """
  @spec lpop(client(), binary(), pos_integer(), keyword()) :: {:ok, term()} | {:error, term()}
  def lpop(client, key, count \\ 1, opts \\ []),
    do: Runtime.call(:lpop, opts, &ScalarCommands.lpop(client, key, count, &1))

  @doc """
  Takes values off the end of a list.

  Works like `lpop/4` from the other side: the last value comes first. `count` is
  how many, `1` unless given. Returns `{:ok, value}`, `{:ok, nil}` when the list is
  empty, and `{:ok, values}` with a `count` above 1.

  ## Examples

      # Undo: take back the last change.
      {:ok, last_change} = FerricStore.SDK.KV.rpop(client, "undo:document-7")
  """
  @spec rpop(client(), binary(), pos_integer(), keyword()) :: {:ok, term()} | {:error, term()}
  def rpop(client, key, count \\ 1, opts \\ []),
    do: Runtime.call(:rpop, opts, &ScalarCommands.rpop(client, key, count, &1))

  @doc """
  Reads a part of a list and leaves the list as it is.

  `start` and `stop` are positions from 0, both included. Negative ones count from
  the end: `-1` is the last value, so `0, -1` reads the whole list. Returns
  `{:ok, values}`, with `{:ok, []}` for a missing key or a range outside the list.

  ## Examples

      # The ten newest events.
      {:ok, events} = FerricStore.SDK.KV.lrange(client, "recent:customer-42", 0, 9)
  """
  @spec lrange(client(), binary(), integer(), integer(), keyword()) ::
          {:ok, [term()]} | {:error, term()}
  def lrange(client, key, start, stop, opts \\ []),
    do: Runtime.call(:lrange, opts, &ScalarCommands.lrange(client, key, start, stop, &1))

  @doc """
  Adds members to a set, which keeps each member once and in no order.

  `members` is one member or a list. Returns `{:ok, count}`, the number that were
  not in the set before, so it also tells whether you were the first.

  ## Examples

      case FerricStore.SDK.KV.sadd(client, "coupon:SUMMER:used-by", "customer-42") do
        {:ok, 1} -> :coupon_accepted
        {:ok, 0} -> :coupon_was_used_before
      end
  """
  @spec sadd(client(), binary(), binary() | [binary()], keyword()) ::
          {:ok, term()} | {:error, term()}
  def sadd(client, key, members, opts \\ []),
    do: Runtime.call(:sadd, opts, &CollectionCommands.sadd(client, key, members, &1))

  @doc """
  Removes members from a set.

  `members` is one member or a list. Returns `{:ok, count}`, the number that were
  in the set.

  ## Examples

      {:ok, _count} = FerricStore.SDK.KV.srem(client, "online:room-7", "customer-42")
  """
  @spec srem(client(), binary(), binary() | [binary()], keyword()) ::
          {:ok, term()} | {:error, term()}
  def srem(client, key, members, opts \\ []),
    do: Runtime.call(:srem, opts, &CollectionCommands.srem(client, key, members, &1))

  @doc """
  Reads all members of a set.

  Returns `{:ok, members}` in no particular order, and `{:ok, []}` for a missing
  key. The answer grows with the set; to ask about one member use `sismember/4`.

  ## Examples

      {:ok, people} = FerricStore.SDK.KV.smembers(client, "online:room-7")
  """
  @spec smembers(client(), binary(), keyword()) :: {:ok, [term()]} | {:error, term()}
  def smembers(client, key, opts \\ []),
    do: Runtime.call(:smembers, opts, &ScalarCommands.smembers(client, key, &1))

  @doc """
  Says whether a member is in a set.

  Returns `{:ok, true}` or `{:ok, false}`; a missing key is an empty set.

  ## Examples

      {:ok, blocked?} = FerricStore.SDK.KV.sismember(client, "blocked:ips", "203.0.113.9")
  """
  @spec sismember(client(), binary(), binary(), keyword()) ::
          {:ok, boolean()} | {:error, term()}
  def sismember(client, key, member, opts \\ []),
    do: Runtime.call(:sismember, opts, &ScalarCommands.sismember(client, key, member, &1))

  @doc """
  Adds members to a sorted set, each with a score that sets its place.

  `items` is a list. Each item is `{score, member}`, `[score, member]` or
  `%{score: score, member: member}`; the score is a number. A member that is there
  already gets the new score. Returns `{:ok, count}`, the number of members that
  were new.

  ## Examples

      {:ok, _added} =
        FerricStore.SDK.KV.zadd(client, "leaderboard:march", [{1250, "ada"}, {980, "grace"}])
  """
  @spec zadd(client(), binary(), list(), keyword()) :: {:ok, term()} | {:error, term()}
  def zadd(client, key, items, opts \\ []),
    do: Runtime.call(:zadd, opts, &CollectionCommands.zadd(client, key, items, &1))

  @doc """
  Removes members from a sorted set.

  `members` is one member or a list. Returns `{:ok, count}`, the number that were
  in the set.

  ## Examples

      {:ok, _count} = FerricStore.SDK.KV.zrem(client, "leaderboard:march", "ada")
  """
  @spec zrem(client(), binary(), binary() | [binary()], keyword()) ::
          {:ok, term()} | {:error, term()}
  def zrem(client, key, members, opts \\ []),
    do: Runtime.call(:zrem, opts, &CollectionCommands.zrem(client, key, members, &1))

  @doc """
  Reads members of a sorted set by position, from the lowest score to the highest.

  `start` and `stop` count from 0, both included, and negative ones count from the
  end. Returns `{:ok, members}`, with `{:ok, []}` for a missing key.

  ## Options

    * `:withscores` - `true` returns `{member, score}` tuples, the score a float.
    * `:timeout`, `:call_timeout` - see the [module page](#module-options-that-every-function-takes).

  ## Examples

      # The three best players, best first.
      {:ok, top} =
        FerricStore.SDK.KV.zrange(client, "leaderboard:march", -3, -1, withscores: true)

      Enum.reverse(top)
  """
  @spec zrange(client(), binary(), integer(), integer(), keyword()) ::
          {:ok, [binary() | {binary(), float()}]} | {:error, term()}
  def zrange(client, key, start, stop, opts \\ []),
    do: Runtime.call(:zrange, opts, &ScalarCommands.zrange(client, key, start, stop, &1))

  @doc """
  Reads the score of one member of a sorted set.

  Returns `{:ok, score}` as a float, or `{:ok, nil}` when the member or the key is
  missing.

  ## Examples

      {:ok, points} = FerricStore.SDK.KV.zscore(client, "leaderboard:march", "ada")
  """
  @spec zscore(client(), binary(), binary(), keyword()) ::
          {:ok, float() | nil} | {:error, term()}
  def zscore(client, key, member, opts \\ []),
    do: Runtime.call(:zscore, opts, &ScalarCommands.zscore(client, key, member, &1))
end
