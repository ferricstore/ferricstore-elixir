# The client and its modules

Which module to use for what, what the functions return, and how to do things that have no function of their own.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

queue = FerricStore.Queue.new(client, "email")
"OK" = FerricStore.Queue.enqueue(queue, "mail-1001", payload: "to order 1001")

%{"state" => "queued"} = FerricStore.Flow.get(client, "mail-1001")
```

There is one client, and all modules take it. Start one for the application, and share it between all processes;
[Web applications](web.md) shows a module that hands it out.

## Which module

| You want | Module | Guide |
| --- | --- | --- |
| jobs that are one step | `FerricStore.Queue`, `FerricStore.Queue.Worker` | [Queues](queues.md) |
| work with several steps, or that waits | `FerricStore.Workflow`, `FerricStore.Workflow.Worker` | [Workflows](workflow.md) |
| to look at Flows, change them, or claim them yourself | `FerricStore.Flow` | [Concepts](concepts.md) |
| schedules, limits, budgets, approvals, effects | `FerricStore.SDK.Flow` | [Schedules](schedules.md), [Limits](governance.md) |
| to try a step again with other code | `FerricStore.Flow.Fork` | [History](history.md) |
| coordinate worker pool partitions (`ferricstore2` `v0.2.18`+) | `FerricStore.Flow.Workers`, `FerricStore.Flow` | [Queues](queues.md#take-some-partitions-first) |
| inspect, stream, restore, or erase S3-archived Flows (`ferricstore2` `v0.2.18`+) | `FerricStore.Flow.Archive`, `FerricStore.Flow` | [History](history.md#archive-finished-flows-in-s3) |
| legacy keys, hashes, lists, sets (unsupported on `ferricstore2`) | `FerricStore` | [Key-value stores](key-value.md) |
| legacy locks, rate limits, cache helpers (unsupported on `ferricstore2`) | `FerricStore.SDK.KV` | [Key-value stores](key-value.md) |
| legacy Pub/Sub helpers (unsupported on `ferricstore2`) | `FerricStore.PubSub` | [Key-value stores](key-value.md#publish-and-subscribe) |
| users and server capabilities | `FerricStore.SDK.Management` | [below](#administration) |
| temporary logins (`issue`, `renew`, `revoke`, `list`) | `FerricStore`, `FerricStore.ACL.TemporaryLogins` | [Temporary logins](configuration.md#temporary-logins) |
| cluster role (`cluster_role/3`, `cluster_promote/3`, `cluster_demote/3`) | `FerricStore.SDK.Admin` | [below](#administration) |
| invocations of an Enterprise server | `FerricStore.SDK.Invocation` | [below](#invocations) |
| a node inside your application | `FerricStore.Embedded` | [An embedded node](embedded.md) |

Begin with the first two. `FerricStore.Flow` has every option, and asks for more in return: there you pass the tokens of
a claim yourself.

## Two styles of results

| | Returns | Modules |
| --- | --- | --- |
| short | the value, or `{:error, %FerricStore.Error{}}` | `FerricStore`, `FerricStore.Flow`, `FerricStore.Queue`, `FerricStore.Workflow`, `FerricStore.PubSub` |
| explicit | `{:ok, value}` or `{:error, reason}` | `FerricStore.SDK` and everything below it, `FerricStore.Flow.Fork`, `FerricStore.Flow.Workers`, `FerricStore.Flow.Archive` |

Neither raises when the server refuses something. In the short style a pattern match says what you expect, and stops
at the line where something else came:

```elixir
"OK" = FerricStore.Flow.create(client, "order-1001", type: "order")
{:error, %FerricStore.Error{raw: reason}} = FerricStore.Flow.create(client, "order-1001", type: "order")
%{"message" => "ERR flow already exists"} = reason
```

In both styles the reason is the same: `error.raw` in the short one, the reason itself in the explicit one.
[Retries and errors](retries.md#errors-that-a-call-returns) lists them.

## Without waiting for the answer

One process can have many requests under way:

```elixir
requests =
  for id <- ["mail-1", "mail-2", "mail-3"] do
    FerricStore.async_native(client, :flow_get, %{"id" => id})
  end

[nil, nil, nil] = Enum.map(requests, &FerricStore.await/1)
```

A `Task` around the usual function reads better and does the same. Use this when there are so many that a process for each
would cost too much. In a `GenServer`, which must not wait at all, take the answer as a message; see
`FerricStore.SDK.Native.Client`.

## Commands without a function

`FerricStore.command/4` sends any command of the server by its name:

```elixir
"PONG" = FerricStore.command(client, "PING")

flow = FerricStore.command(client, "FLOW.GET", ["mail-1001"])
"email" = flow["type"]
```

Do not send commands that change the connection, such as `MULTI`, `WATCH`, `SUBSCRIBE` and `SELECT`. All callers share the
connections of the client, and would be changed with it.

`FerricStore.SDK.request/4` goes one level lower, to the operations of the native protocol. You need it for an option that the
functions do not know yet.

## Events of the server

`FerricStore.SDK.subscribe_events/3` and `await_event/2` are retained for semver compatibility,
but `ferricstore2` does not emit server events (`subscribe_events/3` returns an error):

```elixir
{:ok, _reply} = FerricStore.SDK.subscribe_events(client, ["FLOW_WAKE"])

case FerricStore.SDK.await_event(client, 100) do
  {:ok, %{name: _name, value: _value}} -> :look_for_work
  nil -> :nothing_new
end
```

To have `ferricstore2` push Flows directly to a worker with low latency, see
[Push subscriptions](push.md), or use `claim_opts: [block_ms: 5_000]`.

## Administration

Ask what the server can do before you offer it to somebody:

```elixir
{:ok, can} = FerricStore.SDK.Management.capabilities(client)

if can["acl_management"] do
  rules = ["on", ">" <> System.fetch_env!("REPORTS_PASSWORD"), "+PING", "+@read", "~report:*"]
  FerricStore.SDK.Management.set_user(client, "reports", rules)
end
```

`FerricStore.SDK.Management` has users, namespaces, quotas and what each namespace uses. `FerricStore.SDK.Admin` has the commands for
the people who run the server: cluster, slow log, configuration, memory. Not every server has all of them; an unknown one is an error
and does no harm.

Give the user of your application none of these rights.

## Invocations

A FerricStore Enterprise server can hold definitions of calls, and run them for callers who only know a name:

```elixir
{:ok, _definition} =
  FerricStore.SDK.Invocation.put_definition(client, %{
    name: "send-email",
    acl: %{scope_required: true},
    partition: %{key: "tenant:{tenant}:invocation:send-email"}
  })

{:ok, created} =
  FerricStore.SDK.Invocation.create(client, "send-email", %{tenant: "acme"},
    context: %{subject: "user-1"}
  )

{:ok, _invocation} = FerricStore.SDK.Invocation.get(client, created["invocation_id"])
```

A proxy that you trust can pass who is calling as `request_context: %{…}`. It travels beside the payload, so a caller cannot forge
it by writing it into the payload.
