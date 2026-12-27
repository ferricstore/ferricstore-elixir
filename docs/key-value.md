# Key-value stores (legacy compatibility)

**`ferricstore2` is a workflow-only server (Flows only).** These key-value and Pub/Sub client
modules (`FerricStore` KV functions, `FerricStore.SDK.KV`, `FerricStore.PubSub`) are retained in
this SDK for semver compatibility only. Against `ferricstore2` (standalone or embedded), these
commands return an error (`not supported by this server`).

For durable background work, state machines, locks/limits, and coordination on `ferricstore2`,
use [Queues](queues.md), [Workflows](workflow.md), and [Limits, budgets and approvals](governance.md).

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

:ok = FerricStore.set(client, "session:8f2c", "user-42", ttl: 30 * 60_000)

"user-42" = FerricStore.get(client, "session:8f2c")
nil = FerricStore.get(client, "session:none")
```

Two modules have these functions:

| Module | Returns | Use it for |
| --- | --- | --- |
| `FerricStore` | the value, or `{:error, error}` | the common commands, in short |
| `FerricStore.SDK.KV` | `{:ok, value}` or `{:error, reason}` | `with`, all options, and locks, limits and shared computation |

Work that must be done belongs into a [queue](queues.md), not into a list: a value taken from a
list is gone when the process that took it crashes.

## Keys and values

Keys and values are binaries. Encode everything else yourself:

```elixir
profile = Jason.encode!(%{"name" => "Ada", "plan" => "pro"})
:ok = FerricStore.set(client, "profile:42", profile)

%{"plan" => "pro"} = client |> FerricStore.get("profile:42") |> Jason.decode!()
```

A value may have up to 1 MiB, unless the server's `FERRICSTORE_MAX_VALUE_SIZE` says otherwise.

`:ttl` is in milliseconds. A key without it stays until you delete it. Setting a key again
removes its old expiry time, unless you pass `keepttl: true`.

A few options turn a write into a question:

```elixir
# Only if nobody was first. A payment provider may send the same event twice.
case FerricStore.set(client, "seen:evt_991", "1", nx: true, ttl: 86_400_000) do
  true -> MyApp.Payments.apply_event("evt_991")
  false -> :already_handled
end
```

## Several keys at once

`mget` reads any keys. **`mset`, `msetnx` and `delete` with a list want keys that live
together**, because they do all or nothing. The server spreads keys over shards; keys with
the same text in braces always land on the same one:

```elixir
:ok =
  FerricStore.mset(client, %{
    "{order:1001}:status" => "paid",
    "{order:1001}:total" => "49.90"
  })

["paid", "49.90"] = FerricStore.mget(client, ["{order:1001}:status", "{order:1001}:total"])

2 = FerricStore.delete(client, ["{order:1001}:status", "{order:1001}:total"])
```

Without the braces you get an error whose `raw` is `{:cross_slot_keys, operation}`, and nothing
is written. To delete keys that have nothing to do with each other, pass
`atomicity: :per_shard`.

Different commands go into a pipeline. It costs one round trip, and is not a transaction:

```elixir
answers =
  FerricStore.pipeline(client, [
    ["SET", "stock:mug", "12"],
    ["INCR", "views:mug"],
    ["GET", "stock:mug"]
  ])

for %{"status" => "ok", "value" => value} <- answers, do: value
```

`FerricStore.command/4` sends any command that has no function here:

```elixir
:ok = FerricStore.set(client, "session:77aa", "user-7", ttl: 60_000)
seconds = FerricStore.command(client, "TTL", ["session:77aa"])
true = seconds in 1..60
```

## Hashes, lists, sets and sorted sets

| Kind | Holds | For example |
| --- | --- | --- |
| hash | named fields | the parts of a customer record, each changed alone |
| list | values in order | the last ten things a customer did |
| set | each member once | who used a coupon, who is online |
| sorted set | members with a score | a ranking, the most viewed products |

```elixir
# A hash: change one field, read what you need.
FerricStore.hset(client, "customer:42", "name", "Ada")
FerricStore.hset(client, "customer:42", "plan", "pro")
["Ada", "pro"] = FerricStore.hmget(client, "customer:42", ["name", "plan"])

# A list: newest first, and only the last 100 kept.
FerricStore.lpush(client, "recent:42", "opened order 1001")
FerricStore.command(client, "LTRIM", ["recent:42", 0, 99])
["opened order 1001"] = FerricStore.lrange(client, "recent:42", 0, 9)

# A set: sadd says how many were new.
1 = FerricStore.sadd(client, "coupon:SUMMER", "customer-42")
0 = FerricStore.sadd(client, "coupon:SUMMER", "customer-42")

# A sorted set: the best two, best first.
FerricStore.zadd(client, "players", 980, "grace")
FerricStore.zadd(client, "players", 1250, "ada")

[{"ada", 1250.0}, {"grace", 980.0}] =
  client |> FerricStore.zrange("players", -2, -1, withscores: true) |> Enum.reverse()
```

A command for the wrong kind, such as `lpush` on a hash, returns an error that starts with
`WRONGTYPE`.

## Change a value only if it is still the same

Two processes read the same key and both write it: the second one wipes out what the first
did. `cas` writes only if the value is still the one you read:

```elixir
alias FerricStore.SDK.KV

{:ok, :ok} = KV.set(client, "order:1001:status", "paid")

{:ok, true} = KV.cas(client, "order:1001:status", "paid", "shipping")
# Somebody who also read "paid" is too late.
{:ok, false} = KV.cas(client, "order:1001:status", "paid", "cancelled")
```

## Locks

For work that must not run twice at the same time, such as a nightly report on one of
several servers:

```elixir
alias FerricStore.SDK.KV

owner = "report-" <> Base.encode16(:crypto.strong_rand_bytes(8))

case KV.lock(client, "lock:nightly-report", owner, 60_000) do
  {:ok, :ok} ->
    MyApp.Reports.build()
    KV.unlock(client, "lock:nightly-report", owner)

  {:error, _held_by_another} ->
    :skipped
end
```

The lock ends after 60 seconds even if the holder is still at work, for example because its
machine was paused. So keep it with `KV.extend/5` while you work, and do not rely on a lock
alone where doing a thing twice costs money. A [Flow](workflow.md) with a lease and a fencing
token is the safer tool there: the server refuses the late one.

## Rate limits

Counts over all your servers together:

```elixir
alias FerricStore.SDK.KV

# 100 calls a minute for each customer.
case KV.ratelimit_add(client, "limit:api:customer-42", 60_000, 100) do
  {:ok, ["allowed", _used, remaining, _reset_ms]} -> {:ok, remaining}
  {:ok, ["denied", _used, _remaining, reset_ms]} -> {:retry_after_ms, reset_ms}
end
```

To limit how many Flows run at once, or what they may spend, see
[Limits and budgets](governance.md).

## Cache a costly result

When a popular page expires from the cache, a hundred requests find it missing at the same
moment, and all go to the database. `fetch_or_compute` lets one of them do the work while the
others wait for its result:

```elixir
alias FerricStore.SDK.KV

html =
  case KV.fetch_or_compute(client, "page:home", 60_000, timeout: 30_000) do
    {:ok, ["hit", html]} ->
      html

    {:ok, ["compute", _hint, token]} ->
      html = MyApp.Pages.render("home")
      {:ok, :ok} = KV.fetch_or_compute_result(client, "page:home", token, html, 60_000)
      html
  end

{:ok, ["hit", ^html]} = KV.fetch_or_compute(client, "page:home", 60_000)
```

If the work fails, call `KV.fetch_or_compute_error/5`, so that the others do not wait for nothing.
The one that computes has 30 seconds. After that, or when it loses its connection, those who wait get an error; let them ask again.

## Publish and subscribe

Tells every process that listens *right now*. Nothing is kept: who is not connected misses the
message.

```elixir
{:ok, session} = FerricStore.PubSub.open_session(url)
{:ok, _} = FerricStore.PubSub.Session.subscribe(session, "prices")

1 = FerricStore.PubSub.publish(client, "prices", "mug")

{:ok, %{channel: "prices", payload: "mug"}} = FerricStore.PubSub.Session.recv(session)
:ok = FerricStore.PubSub.Session.close(session)
```

Good for dropping a value from a local cache or refreshing a page. Not good for work: put that into
a [queue](queues.md). `FerricStore.PubSub` has patterns, streams and channels of one shard.

## When a call fails

| Reason | What to do |
| --- | --- |
| `{:cross_slot_keys, _}` | Give the keys the same `{tag}`. |
| message starts with `WRONGTYPE` | The key holds another kind; look at its name. |
| `{:retry_failed, _, {:busy, details}}` | The server has too much to do. Wait `details["retry_after_ms"]`, then try again. |
| `{:retry_failed, _, {:connect_failed, _}}` | The server cannot be reached. Nothing was done; try again later. |
| `:timeout`, `{:transport_failed, _}` | The write may have happened. Repeat it if doing it twice is harmless. |
| `not supported by this server` / `unknown command` | `ferricstore2` is workflow-only and does not support KV or Pub/Sub commands. |

`FerricStore` puts the reason into `error.raw`; `FerricStore.SDK.KV` returns it as it is.
