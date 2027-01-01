# Queues and workers

For work that should not hold up a web request, or that must survive a restart: send this
e-mail, make a thumbnail, tell the warehouse.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

queue = FerricStore.Queue.new(client, "thumbnail", lease_ms: 60_000)

"OK" = FerricStore.Queue.enqueue(queue, "photo-7", payload: "uploads/7.jpg")

{:ok, _supervisor} =
  Supervisor.start_link(
    [
      {FerricStore.Queue.Worker,
       queue: queue,
       handler: fn job -> MyApp.Images.thumbnail(job["payload"]) end,
       concurrency: 4,
       claim_opts: [block_ms: 5_000]}
    ],
    strategy: :one_for_one
  )
```

Every job goes to one worker at a time. Start as many workers as you like, on as many
machines as you like; they need not know of each other.

Use a queue when a job is one step and either works or does not. For several steps, for
waiting, or for retries that the handler asks for, use a [workflow](workflow.md).

## Put jobs in

A producer needs a client and the name of the queue, nothing else.

```elixir
queue = FerricStore.Queue.new(client, "email")

# Now.
"OK" = FerricStore.Queue.enqueue(queue, "mail-1001", payload: "to order 1001")

# In three days, before others that are due by then.
in_three_days = System.system_time(:millisecond) + 3 * 86_400_000

"OK" =
  FerricStore.Queue.enqueue(queue, "review-1001",
    payload: "order 1001",
    run_at_ms: in_three_days,
    priority: 1
  )

# Many with one request.
"OK" =
  FerricStore.Queue.enqueue_many(queue, [
    {"mail-1002", "to order 1002"},
    {"mail-1003", "to order 1003"}
  ])
```

If the call times out, you do not know whether the job is there. Send it again with
`idempotent: true`: when the same job is there already, that returns `"OK"` too.

```elixir
queue = FerricStore.Queue.new(client, "email")
job = [payload: "to order 1004", idempotent: true]

"OK" = FerricStore.Queue.enqueue(queue, "mail-1004", job)
"OK" = FerricStore.Queue.enqueue(queue, "mail-1004", job)
```

## What the handler returns

| The handler | What happens to the job |
| --- | --- |
| returns | It is completed. |
| returns `{:error, reason}`, raises or crashes | It **fails for good**, with the reason kept. |
| returns `{:release, opts}` | It goes back with no attempt spent. |
| returns something that the codec cannot store, in `run_once/3` | It **fails for good**, and the error says so. |
| never gets to answer, since the machine died | Another worker gets it when the lease ends. |

A queue does not try again by itself. When a mail server is down for a minute you want
another try, so use a workflow with one state for such work:

```elixir
emails = FerricStore.Workflow.new(client, "newsletter")

handler = fn job ->
  case MyApp.Mailer.deliver(job["payload"]) do
    :ok -> :complete
    {:error, reason} -> {:retry, error: inspect(reason)}
  end
end

{:ok, _worker} =
  FerricStore.Workflow.Worker.start_link(workflow: emails, handlers: %{"queued" => handler})
```

[Retries and errors](retries.md) says how often and how long.

`FerricStore.Queue.Worker` throws away what the handler returns. To keep a result, use
`FerricStore.Workflow.Worker` with `{:complete, result}`, or `FerricStore.Queue.run_once/3`.

## Size the lease

A worker extends the leases of all jobs that it holds, each third of a lease, until they are
done. So a job may take as long as it takes. The lease only says **how soon others notice that a
worker died**: 30 seconds unless you say otherwise. Less finds that out sooner, and asks the server
more often; a lease should outlast a short break of the network.

```elixir
videos = FerricStore.Queue.new(client, "video", lease_ms: 60_000)

# An hour for one video is fine.
{:ok, _worker} =
  FerricStore.Queue.Worker.start_link(
    queue: videos,
    handler: fn job -> MyApp.Videos.encode(job["payload"]) end,
    concurrency: 2,
    batch_size: 2
  )
```

A worker claims `:batch_size` jobs at once, 16 unless you say otherwise, and runs `:concurrency` of
them at a time, 1 unless you say otherwise. The others wait in the worker, where no other worker can
take them. So for slow work claim one job for each handler, as above.

A loop of your own, with `FerricStore.Queue.claim/2`, holds its leases itself: finish in time, or call
`FerricStore.SDK.Flow.extend_lease/3`.

## Wait for work without asking again and again

A worker that finds nothing asks again after `:poll_interval`, 50 milliseconds unless you say
otherwise. With `claim_opts: [block_ms: 5_000]` the server holds the question until a job
comes, up to five seconds. Work then starts at once, and an idle worker sends a request every
five seconds in place of twenty a second.

Over native TCP (`ferric://`, `ferrics://`) and HTTP/2 (`http2: true`), the worker can share its
client with the rest of the application: a waiting claim holds up no other call. Over HTTP/1.1
(`http2: false`, which defaults to one concurrent request per connection), give the client
`max_connections` above 1, enable `http2: true`, or use a dedicated client for blocking workers.

```elixir
{:ok, _worker} =
  FerricStore.Queue.Worker.start_link(
    queue: FerricStore.Queue.new(client, "resize"),
    handler: fn job -> MyApp.Images.thumbnail(job["payload"]) end,
    claim_opts: [block_ms: 5_000]
  )
```

For the lowest delay the server can also send jobs by itself; see
[Push subscriptions](push.md).

## Jobs with a partition

A worker finds jobs that were made with a `:partition_key` only when it asks for that
partition, or for all of them:

```elixir
invoices = FerricStore.Queue.new(client, "invoice")

"OK" = FerricStore.Queue.enqueue(invoices, "inv-1", partition_key: "tenant-a")

[] = FerricStore.Queue.claim(invoices)
[%{"id" => "inv-1"}] = FerricStore.Queue.claim(invoices, partition_key: :any)
```

This is the most common reason for a worker that finds nothing. For a
`FerricStore.Queue.Worker` it goes into `:claim_opts`.

## One at a time, in order

Messages of one conversation must be answered one after the other. Give each conversation a
partition, and set the state to `:fifo`:

```elixir
%FerricStore.Flow.PolicySnapshot{} =
  FerricStore.Flow.policy_set(client, "message", states: %{"queued" => [mode: :fifo]})

messages = FerricStore.Queue.new(client, "message")

"OK" = FerricStore.Queue.enqueue(messages, "m-1", partition_key: "chat-9")
"OK" = FerricStore.Queue.enqueue(messages, "m-2", partition_key: "chat-9")
"OK" = FerricStore.Queue.enqueue(messages, "m-3", partition_key: "chat-10")

# The second message of chat-9 waits until the first is done.
jobs = FerricStore.Queue.claim(messages, limit: 10, partition_key: :any)
["m-1", "m-3"] = jobs |> Enum.map(& &1["id"]) |> Enum.sort()
```

A `:fifo` state takes no `:priority`, and needs a partition.

## Take some partitions first

A GPU worker that has a model loaded is quicker with jobs for that model. Make the model the
partition, and prefer it:

```elixir
renders = FerricStore.Queue.new(client, "render", lease_ms: 300_000)

{:ok, _worker} =
  FerricStore.Queue.Worker.start_link(
    queue: renders,
    handler: fn job -> MyApp.Models.run(job["payload"]) end,
    batch_size: 1,
    claim_opts: [
      partition_key: :any,
      # Asked before each claim: ["model:flux", ...]
      prefer_partitions: fn -> MyApp.Models.loaded() end,
      prefer_window_ms: 60_000
    ]
  )
```

Best first, up to 16 names. When none of them has work, the worker takes what is due longest
elsewhere. Nothing waits for ever: a job is not passed over for one that fell due
`:prefer_window_ms` or more after it, a minute unless you say otherwise. A higher priority
still goes first. A server that does not know
`:prefer_partitions` refuses the claim, and the worker stops with `{:claim_refused, error}`.

On `ferricstore2` `v0.2.18` or newer, claims (including `claim_due/3`, `complete_and_claim/4`,
push subscriptions, `FerricStore.Queue.Worker`, and `FerricStore.Workflow.Worker`) can also name
`:prefer_states` (up to 16 unique states; `"running"` and `"any"` are refused; partition rank
decides first when both are set, with
`max(1, length(prefer_partitions)) * max(1, length(prefer_states)) <= 64`, sharing
`:prefer_window_ms`). To let the leader coordinate partition assignments across a fleet
automatically, pass `:worker_pool`:

```elixir
renders = FerricStore.Queue.new(client, "render", lease_ms: 300_000)

{:ok, _worker} =
  FerricStore.Queue.Worker.start_link(
    queue: renders,
    handler: fn job -> MyApp.Models.run(job["payload"]) end,
    claim_opts: [partition_key: :any, prefer_window_ms: 60_000],
    worker_pool: [
      pool: "render",
      partition_keys: ["model:flux", "model:sdxl", "model:whisper"],
      ttl_ms: 30_000
    ]
  )
```

Omit `:worker` inside `:worker_pool` to generate a unique per-process pool member name so
separate BEAM VMs never collide; pass `:worker` explicitly only when you need a fixed name. The
worker renews every `div(ttl_ms, 3)`, adopts updates once the leader finishes settling, and sends
`FLOW.WORKER_LEAVE` after finishing or releasing held jobs on stop/drain. In push mode, preference
switches open the replacement subscription with `0` initial credits while draining any remaining
credits on the previous subscription—up to that many Flows may still arrive under the previous
preference without overfilling or leaking leased Flows; see
[Switching preferences](push.md#switching-preferences).

For manual pool management, use `FerricStore.Flow.Workers` (`heartbeat/5`, `leave/4`, `list/3`),
the short-style `FerricStore.Flow` helpers (`worker_heartbeat/5`, `worker_leave/4`,
`list_workers/3`), or `FerricStore.SDK.Flow` (`worker_heartbeat/3`, `worker_leave/3`,
`workers/3`).

## A loop of your own

`FerricStore.Queue.claim/2` and the functions next to it are what the worker is made of. Use
them when you need the timing in your own hands:

```elixir
queue = FerricStore.Queue.new(client, "sms", worker: "sms@" <> to_string(node()))
"OK" = FerricStore.Queue.enqueue(queue, "sms-1", payload: "your code is 4711")

for job <- FerricStore.Queue.claim(queue, limit: 10) do
  case MyApp.Mailer.deliver(job["payload"]) do
    :ok -> FerricStore.Queue.complete(queue, job)
    {:error, reason} -> FerricStore.Queue.fail(queue, job, error: inspect(reason))
  end
end
```

`FerricStore.Queue.complete_and_claim/3` finishes a batch and takes the next one in a single
round trip, which is what a very busy worker wants.

## Look at a queue

```elixir
{:ok, counts} = FerricStore.SDK.Flow.info(client, %{type: "email"})
{counts["queued"], counts["running"], counts["failed"]}
```

This counts the jobs made without a partition; add `partition_key:` for the others. To find
single jobs see [Queries](queries.md), and for alarms see
[Production](production.md#what-to-watch).

## Before a deploy

Stop a worker with `FerricStore.Queue.Worker.drain/2`, not by stopping its supervisor: that
kills the handlers in the middle of their work. [Production](production.md#stop-without-losing-time)
has the few lines it takes.

## Temporary logins and self-renewal

Workers signed in with a renewable temporary login (`FerricStore.issue_temporary_login/2`
with `:max_seconds`) renew their credentials automatically in both pull and push mode via
`FerricStore.Flow.LoginKeeper` with zero extra configuration. Pass `:on_login_expiring` to
observe when a login reaches its maximum lifetime or is revoked and the worker begins a
graceful drain:

```elixir
{:ok, _worker} =
  FerricStore.Queue.Worker.start_link(
    queue: FerricStore.Queue.new(client, "mail"),
    handler: fn job -> MyApp.Mailer.deliver(job["payload"]) end,
    on_login_expiring: fn %FerricStore.LoginExpiringEvent{reason: reason} ->
      _ = reason
      :ok
    end
  )
```

See [Temporary logins](configuration.md#temporary-logins) for clock-skew handling, retries,
and issuing/revoking credentials.
