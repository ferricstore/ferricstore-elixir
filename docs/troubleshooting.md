# Troubleshooting

Look for what you see, not for the cause. Each entry says what it usually is and what to do.

Start with the reason, not with the message. It says which part refused:

```elixir
case FerricStore.command(client, "FLOW.GET", ["order-1001"]) do
  {:error, %FerricStore.Error{raw: raw}} -> {:refused, raw}
  answer -> {:fine, answer}
end
```

## Connecting

### `start_link` returns `{:connect_failed, :econnrefused}`

Nobody listens there. The server does not run, or not yet, or the port is wrong: 6388 is `ferric://`, 6389 is `ferrics://`.
In a container the port must be published, with `-p 6388:6388`.

A server that has just started may take connections before it can answer. In a script or in CI, wait until a ping succeeds:

```elixir
defmodule MyApp.WaitForStore do
  def run(url, tries \\ 60)
  def run(_url, 0), do: {:error, :not_ready}

  def run(url, tries) do
    with {:ok, client} <- FerricStore.start_link(url: url),
         "PONG" <- FerricStore.ping(client) do
      FerricStore.close(client)
    else
      _not_yet ->
        Process.sleep(1_000)
        run(url, tries - 1)
    end
  end
end

:ok = MyApp.WaitForStore.run("ferric://127.0.0.1:6388")
```

### `{:retry_failed, {:connect_failed, …}, {:connect_failed, …}}`

The client was connected before, and the server is away now. The client has tried twice; nothing was done. It connects again with the
next call, so there is nothing to start anew.

### `start_link` returns `{:connect_failed, :closed}`, or waits and returns `:timeout`

Something listens but does not speak this protocol. Usually `ferrics://` is used for a port without TLS, or `ferric://` for one with it.

### `{:auth, details}` or `NOAUTH`

The user or the password is wrong, or missing. A server asks everybody for a password as soon as *one* of its users has one; see
[Sign in](configuration.md#sign-in). In a URL, special characters of the password must be written as `%40` and the like.

### The client connects, and then every request fails

With `{:connect_failed, :unsafe_endpoint}` in the reason: the server told the client an address that the client may not use. After it has connected, the
client asks which node holds what, and connects to the addresses in the answer. A server in a container names its own idea of its address.

  * Tell the server its address as clients see it: `FERRICSTORE_NATIVE_ADVERTISE_HOST` and `FERRICSTORE_NATIVE_ADVERTISE_PORT`.
  * For a cluster, name the other hosts in `:trusted_hosts`, or set `:endpoint_policy`; see [Clusters](configuration.md#clusters).

### A certificate is refused

Its authority is not known on this machine: pass `:cacertfile`. Or its name is not the host in the URL: pass `:server_name`. Do not switch the
check off.

### HTTP status 401 or 413

401: no user, or a wrong password. The HTTP port wants a user with each request. 413: the request is larger than the server takes, 1 MiB
unless its `FERRICSTORE_HTTP_MAX_BODY_BYTES` says otherwise.

### `is not supported by this server` for `get`, `set` or `publish`

The message is `ERR FSNP opcode 0x0102 is not supported by this server`, or `ERR command INCR is not supported by this server`. `ferricstore2` has Flows only,
and no key-value or Pub/Sub commands; see [Key-value stores](key-value.md) for what to use in their place.

### `:client_backpressure`

Over HTTP/1.1 a client runs as many calls at the same time as it has connections, and that is one unless you say otherwise. Raise
[`:max_connections`](configuration.md#http), or use native TCP. A worker asks again by itself when it has a job to complete.

## Work does not start

### A worker runs, and the jobs stay where they are

In the order in which to look:

1. **The partition.** Jobs made with a `:partition_key` are only found by a claim with the same one, or with `partition_key: :any`. In a worker it goes into
   `:claim_opts`.
2. **The type and the state.** `FerricStore.Queue.new(client, "email")` makes and takes jobs of the type `"email"` in the state `"queued"`, and nothing
   else. A letter more or less is another queue.
3. **The time.** `"next_run_at_ms"` of the Flow lies ahead: a retry waits, or it was made with `:run_at_ms`, or with `create_many/3` on a machine whose clock is
   ahead of the server's.
4. **Somebody has it.** The state is `"running"`. If that worker died, the lease must end first.
5. **Order.** In a `:fifo` state one Flow at a time runs in each partition. The first one may be waiting for a retry, and holds up those behind it.
6. **A limit** on how many may run at once; see [Limits](governance.md).
7. **Nobody handles the state.** In a workflow, a letter more or less in the name of a state is another state. [The checker](check.md) finds that.

This shows all of it for one Flow:

```elixir
"OK" = FerricStore.Flow.create(client, "mail-7", type: "email", state: "queued")

"mail-7"
|> then(&FerricStore.Flow.get(client, &1))
|> Map.take(["type", "state", "partition_key", "next_run_at_ms", "lease_deadline_ms", "attempts"])
```

### `get` returns `nil` for a Flow that exists

It was made with a `:partition_key`. Give the same one. Or it ended more than 7 days ago and its retention is over.

### Work starts late

An idle worker asks every 50 milliseconds. Slower than that is: a server far away, too few workers, or a `:batch_size` that is much larger than the
`:concurrency`, so that jobs wait inside the worker. Compare the times in the [history](history.md): `created` to `claimed` is the wait.

## Work is done twice, or not to the end

### `ERR stale flow lease`

The lease ended before you answered, and the Flow is somebody else's now, or it was cancelled. Stop, and do not repeat the work.

A worker of the SDK extends its leases, so there it means that it could not reach the server for the time of a lease, or that `lease_renewal: false` is set. The
log says `lost the lease`. In a loop of your own the lease is too short: the leases of a whole batch begin with the claim; see
[Size the lease](queues.md#size-the-lease).

If it happens at once, you used the tokens of an earlier claim. Every claim, and every `step`, gives new ones.

### `what the handler returned cannot be stored`

The handler did its work, but its result is not something that the codec can write, so the Flow failed: `FerricStore.Codec.Raw` takes no maps and tuples. Return
text, or choose the JSON codec; see [Codecs](data.md#codecs).

### A job failed, though a retry would have helped

In a `FerricStore.Queue` every error is final, and in a workflow a handler that raises fails its Flow. Return `{:retry, error: reason}` from a workflow handler; see
[Retries](retries.md). A handler that returns `:ok` or `{:error, reason}` fails its Flow as well: [the checker](check.md) finds such handlers.

### `ERR flow wrong state`

A claimed Flow is in the state `"running"`, whatever it was taken from. So a transition says `from_state: "running"`.

### `ERR flow already exists`

The id is taken. If it is the same work, all is well: pass `idempotent: true` and get `"OK"`. In a test, use new ids, since a server keeps its data between runs.

## Data

### The payload is `nil`

It was not asked for. `FerricStore.Flow.get/3` needs `payload: true`, and `FerricStore.Flow.claim_due/3` needs `include_record: true`. Queues and workflows bring it by
themselves.

If `"payload_omitted"` is `true`, it is larger than 64 KiB, or than your `:payload_max_bytes`; see [Large content](data.md#large-content).

### `flow_value_too_large` from `value_mget`

One of the values is larger than the `:max_bytes` that you gave. Without `:max_bytes` every value comes whole.

### The payload is not what was sent

The two sides use different codecs. Whoever reads must use the codec of whoever wrote.

### `{:cross_slot_keys, operation}`

A write to several keys that are not on one shard; see [Several keys at once](key-value.md#several-keys-at-once).

## Load

### `:connection_backpressure`

This client has too many requests open. Usually a loop starts a process for each item. Put the items into one call, or limit the processes, for example with
`Task.async_stream/3`.

### `:busy`

It stands in `{:retry_failed, first, last}`, since the client has already tried twice. The server has too much to do, or its memory or disk
is nearly full. Wait and try again; see [When the server is busy](production.md#when-the-server-is-busy).

### `:timeout` and `{:transport_failed, :closed}`

No answer in time, or the connection broke before it came. The write may have happened; see [what is safe to repeat](retries.md#errors-that-a-call-returns). A claim with
`:block_ms` gets that time on top of its `:timeout`.

## Queries

### `unsupported_query_shape`

The server refuses what it cannot answer from an index. Most often `partition_key = …` is missing; see [Queries](queries.md#when-a-query-is-refused).

### A search finds nothing

It looks into one partition only. And an attribute is compared with its kind: the text `"41"` does not find the number `41`.

## Still stuck

Read what the server says about the Flow, from the beginning:

```elixir
"OK" = FerricStore.Flow.create(client, "mail-8", type: "email")

for {_id, event} <- FerricStore.Flow.history(client, "mail-8") do
  Map.take(event, ["at", "event", "state", "lease_owner", "attempts"])
end
```

If you report a problem at [the repository](https://github.com/ferricstore/ferricstore-elixir/issues), add the versions of the SDK and of the server, the `raw` of the error, and
this list. Leave out payloads and passwords.
