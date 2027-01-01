# Workflows and states

For work that goes through steps: an order that is paid, packed and shipped; a document that
is scanned, read and filed. Each step is a state. What was reached is on disk, so a crash or
a deploy goes on there and not at the beginning.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

orders = FerricStore.Workflow.new(client, "book_order", initial_state: "paid")

handlers = %{
  "paid" => fn job ->
    label = "label for " <> job["payload"]
    {:transition, "packed", values: %{"label" => label}}
  end,
  "packed" => fn job ->
    case MyApp.Shipping.start(job["id"]) do
      :ok -> {:complete, "shipped"}
      {:error, reason} -> {:retry, error: inspect(reason)}
    end
  end
}

{:ok, _supervisor} =
  Supervisor.start_link(
    [{FerricStore.Workflow.Worker, workflow: orders, handlers: handlers, concurrency: 8}],
    strategy: :one_for_one
  )

"OK" = FerricStore.Workflow.start(orders, "order-1001", payload: "3 books")
```

Any code may start an order, and any number of machines may run the worker. For work of one
step that needs no retries, a [queue](queues.md) is less to write.

## What a handler returns

| Return | The Flow |
| --- | --- |
| `:complete`, `{:complete, result}` | is done. |
| `{:transition, state}`, `{:transition, state, opts}` | goes to the next state, for any worker. |
| `{:retry, error: reason}` | is tried again later; see [Retries and errors](retries.md). |
| `{:fail, reason}` | has failed for good. |
| `{:release, opts}` | goes back with no attempt spent. |
| `{:wait_for_children, children, opts}` | waits for others; see [Children](children.md). |
| anything else, `:ok` too, or an exception | **has failed for good.** |

`opts` are those of the function of the same name in `FerricStore.Workflow`, such as
`values:` or `run_at_ms:`.

> #### Return text, or choose a codec {: .warning}
>
> A result is stored as bytes. Unless you choose a codec that takes text and numbers only:
> with `{:complete, %{total: 3}}` the work is done, but the Flow **fails**, and its error says
> that the result cannot be stored. `FerricStore.Workflow.new(client, "order", codec:
> FerricStore.Codec.JSON)` takes maps. See [Codecs](data.md#codecs).

A state without a handler is left alone. That is how a Flow waits for something, or for a
worker of another program. When it is a mistake, such as a letter too many in the name,
`mix ferricstore.check` finds it, and a handler that returns `:ok` too; see
[Check a workflow](check.md).

When a worker dies, its Flow comes to the next worker of the workflow that claims, whatever
state the Flow is in. That worker runs the handler of **that** state. Without one it puts the
Flow back, and a worker that has the handler takes over: an order that was left in `"paid"`
never goes to the handler of `"packed"`.

## Three ways to the next state

| | Holds on to the Flow | Stores a result | For |
| --- | --- | --- | --- |
| `transition` | no | no | steps of different workers, and waiting |
| `advance` | yes | no | steps in a row by one worker |
| `step` | yes | yes | steps that must not be done twice |

A handler that returns `{:transition, state}` uses the first. The other two are functions
that you call, with a job that you claimed.

### Transition

```elixir
workflow = FerricStore.Workflow.new(client, "parcel", initial_state: "paid")
"OK" = FerricStore.Workflow.start(workflow, "parcel-1", payload: "3 books")

[job] = FerricStore.Workflow.claim(workflow, "paid")

"OK" =
  FerricStore.Workflow.transition(workflow, job["id"], "running", "packed",
    partition_key: job["partition_key"],
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"]
  )
```

The third argument is the state that the Flow is in now. For a claimed Flow that is always
`"running"`, not the state it was claimed from.

### Advance

```elixir
workflow = FerricStore.Workflow.new(client, "scan", initial_state: "received")
"OK" = FerricStore.Workflow.start(workflow, "scan-1")

[job] = FerricStore.Workflow.claim(workflow, "received")
job = FerricStore.Workflow.advance(workflow, job, to_state: "read")
job = FerricStore.Workflow.advance(workflow, job, to_state: "filed")

"filed" = job["run_state"]
```

Each call returns the job with **new tokens** and a new lease. Go on with that one: the old
tokens are refused.

### Step

```elixir
workflow = FerricStore.Workflow.new(client, "payment", initial_state: "created")
"OK" = FerricStore.Workflow.start(workflow, "payment-1", payload: "120 EUR")

[job] = FerricStore.Workflow.claim(workflow, "created")

{job, charge_id} =
  FerricStore.Workflow.step(workflow, job,
    name: "charge",
    to_state: "charged",
    run: fn ->
      MyApp.Payments.charge(job["id"], idempotency_key: job["id"] <> ":charge")
    end
  )

{job["run_state"], charge_id}
```

`step/3` runs the function, stores what it returned together with the move to the next
state, and gives you both. If the worker dies later on, the next one claims the Flow, calls
the same step, and gets the stored result back without running the function. It claims the
Flow from the state that was reached, so a `FerricStore.Workflow.Worker` needs a handler for
`"charged"` too.

  * **The step name is a stable replay identity.** The stored result is found by it. Keep it
    the same in every release, and use it once in a Flow. When the step begins to do something
    else, give it another name.
  * **External providers still need a stable idempotency key.** A worker can die after the
    provider took the money and before the result is stored. The function then runs again, and
    the key is what tells the provider that it is the same charge.
  * **Outside a worker the lease must be longer than the function takes.** It starts anew before
    the function and after it. In a handler the worker extends it in between; elsewhere nothing does.

A handler of `FerricStore.Workflow.Worker` that calls `advance/3` or `step/3` holds tokens
that the worker does not know. It must then finish the Flow itself, with the job that it got
back. What it returns to the worker is refused, and does no harm. The worker extends the new
lease too (using the step's `:lease_ms` if shorter than the worker's lease).

`step_continue/3` remains available only as a deprecated low-level migration API of
`FerricStore.SDK.Flow`; use `advance/3` or `step/3`.

## Waiting without occupying a worker

A waiting workflow does not occupy a worker. Move it to a state that no worker claims, and it
costs a record on disk, for a minute or for a year. What moves it on is one of these:

| Wait for | How |
| --- | --- |
| something outside: a webhook, a person | `FerricStore.Flow.signal/3`; see [Signals](signals.md) |
| other Flows | `{:wait_for_children, …}`; see [Children](children.md) |
| a time | `run_at_ms:` with the transition |

```elixir
workflow = FerricStore.Workflow.new(client, "trial", initial_state: "signed_up")
"OK" = FerricStore.Workflow.start(workflow, "trial-1", payload: "ann@example.com")

[job] = FerricStore.Workflow.claim(workflow, "signed_up")

# Write again when the trial is about to end.
in_12_days = System.system_time(:millisecond) + 12 * 86_400_000

"OK" =
  FerricStore.Workflow.transition(workflow, job["id"], "running", "remind",
    partition_key: job["partition_key"],
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"],
    run_at_ms: in_12_days
  )
```

`advance/3` and `step/3` do not let go of the Flow, so they are not enough for waiting: use
`transition/5`, or let the handler return `{:transition, state, opts}`. Once the wait is over,
any available worker can acquire a fresh lease and go on from the stored state. If no worker
runs, the Flow stays where it is until one does.

## Undo when a later step fails

A state may also mean "take it back". Put the way back into states, and not into a `rescue`:
then it survives a crash as well, and the history shows it.

```elixir
trips = FerricStore.Workflow.new(client, "trip", initial_state: "book_hotel")

handlers = %{
  "book_hotel" => fn _job -> {:transition, "book_flight", values: %{"hotel" => "H-77"}} end,
  "book_flight" => fn _job ->
    # No seat is left: give the room back.
    {:transition, "cancel_hotel"}
  end,
  "cancel_hotel" => fn _job -> {:fail, "no seat"} end
}

{:ok, _worker} =
  FerricStore.Workflow.Worker.start_link(workflow: trips, handlers: handlers)

"OK" = FerricStore.Workflow.start(trips, "trip-1")
```

## Whose clock

Leases, and whether a Flow is due, go by authoritative server time. Omit `now_ms` in production:
it is there for tests.

`run_at_ms` is a time that *you* choose, by the client wall clock of your machine. Where you give none, the
server decides when a Flow is due. The batch calls are the exception: `create_many/3`, `complete_many/3` and
`complete_and_claim/4` send the time of your machine. If it is a minute ahead of the server's, work that they
make starts a minute late.

## Rules for the whole workflow

Set retries and limits once, when the application starts:

```elixir
workflow = FerricStore.Workflow.new(client, "payment", initial_state: "created")

%FerricStore.Flow.PolicySnapshot{} =
  FerricStore.Workflow.install_policy(workflow,
    retry: [max_retries: 5, exhausted_to: "needs_help"],
    max_active_ms: 7 * 86_400_000
  )
```

What you do not name goes back to its default, so the code is the whole truth. With several
releases running side by side, the last one to start wins.

## Change a workflow that is running

Flows live longer than a release. Before you deploy:

  * **Add a state** freely. Flows that are already past it do not see it.
  * **Do not remove a handler** while Flows still wait in its state. Count them with
    `FerricStore.SDK.Flow.stats/3`, and take the handler out when there are none.
  * **Keep the names of steps.** A renamed step runs again.
  * Old and new workers can run together, as long as both know the states that they claim.

## Prefer states and worker pools

On `ferricstore2` `v0.2.18` or newer, a multi-state `FerricStore.Workflow.Worker` can bias claims
toward specific states with `:prefer_states` (a list of up to 16 unique states, or a 0-arity
function evaluated before each claim, sharing `:prefer_window_ms` with `:prefer_partitions`). Pass
`:worker_pool` to let the leader coordinate partition preferences across a worker fleet
automatically:

```elixir
pipeline = FerricStore.Workflow.new(client, "pipeline", initial_state: "triage")

{:ok, _worker} =
  FerricStore.Workflow.Worker.start_link(
    workflow: pipeline,
    handlers: %{
      "triage" => fn _job -> {:transition, "deliver"} end,
      "deliver" => fn _job -> :complete end
    },
    claim_opts: [
      partition_key: :any,
      prefer_states: ["deliver", "triage"],
      prefer_window_ms: 60_000
    ],
    worker_pool: [
      pool: "pipeline",
      partition_keys: ["region:eu", "region:us"],
      ttl_ms: 30_000
    ]
  )
```

When both `:prefer_partitions` (or `:worker_pool`) and `:prefer_states` are set, partition rank
decides first and assigned partitions are sliced to
`min(16, div(64, max(1, length(prefer_states))))`. See
[Take some partitions first](queues.md#take-some-partitions-first) and `FerricStore.Flow.Workers`.

## Temporary logins and self-renewal

`FerricStore.Workflow.Worker` automatically starts `FerricStore.Flow.LoginKeeper` when the
client uses a non-default username. Renewable temporary logins extend themselves until
`:max_expires_at_ms` using server-calibrated monotonic timing (immune to client wall-clock
skew), then stop claiming, finish held Flows, invoke `:on_login_expiring` once with a
`FerricStore.LoginExpiringEvent`, and exit cleanly:

```elixir
{:ok, _worker} =
  FerricStore.Workflow.Worker.start_link(
    workflow: FerricStore.Workflow.new(client, "order", initial_state: "paid"),
    handlers: %{"paid" => fn _job -> :complete end},
    on_login_expiring: fn %FerricStore.LoginExpiringEvent{username: user, reason: reason} ->
      _ = {user, reason}
      :ok
    end
  )
```

See [Temporary logins](configuration.md#temporary-logins) for full details.
