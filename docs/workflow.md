# Workflow and Queue APIs

FerricFlow has two common usage styles in this SDK.

| Style | Use when |
| --- | --- |
| `FerricStore.Queue` | You want durable queued work: enqueue, claim, handle, complete/fail. |
| `FerricStore.Workflow` | You want one durable record moving through explicit business states. |

Both use FerricFlow underneath. Neither replays Elixir code. Each handler should
finish with one durable Flow mutation.

## Queue

```elixir
queue = FerricStore.Queue.new(client, "email", worker: "email-worker")

FerricStore.Queue.enqueue(queue, "email-1",
  payload: "small payload",
  attributes: %{tenant: "acme"},
  values: %{template: "welcome template"}
)

FerricStore.Queue.run_once(queue, fn job ->
  provider_send_email(job["id"])
  "sent"
end)
```

`run_once/3` claims jobs with `FLOW.CLAIM_DUE` and then completes or fails each
job.

For production workers, supervise `FerricStore.Queue.Worker`, which polls or
takes pushed jobs, runs `:concurrency` handlers and can be drained:

```elixir
children = [
  {FerricStore.Queue.Worker, queue: queue, concurrency: 8, handler: &MyApp.Email.send/1}
]
```

Or wrap `run_once/3` in a process of your own:

```elixir
defmodule EmailWorker do
  use GenServer

  def start_link(opts), do: GenServer.start_link(__MODULE__, opts)

  def init(opts) do
    queue = Keyword.fetch!(opts, :queue)
    Process.send_after(self(), :tick, 0)
    {:ok, queue}
  end

  def handle_info(:tick, queue) do
    FerricStore.Queue.run_once(queue, fn job ->
      send_email(job)
      "sent"
    end, limit: 100)

    Process.send_after(self(), :tick, 10)
    {:noreply, queue}
  end
end
```

## Workflow

```elixir
workflow = FerricStore.Workflow.new(client, "payment", initial_state: "created")

FerricStore.Workflow.start(workflow, "payment-1",
  payload: "payment request",
  attributes: %{tenant: "acme"}
)
```

Claim a state:

```elixir
[job | _] = FerricStore.Workflow.claim(workflow, "created",
  worker: "payment-worker",
  limit: 1
)
```

Transition a claimed job:

```elixir
FerricStore.Workflow.transition(workflow, job["id"], "running", "charged",
  partition_key: job["partition_key"],
  lease_token: job["lease_token"],
  fencing_token: job["fencing_token"],
  payload: "charge result"
)
```

Complete a claimed job:

```elixir
FerricStore.Workflow.complete(workflow, job["id"],
  partition_key: job["partition_key"],
  lease_token: job["lease_token"],
  fencing_token: job["fencing_token"],
  result: "ok"
)
```

## Important claim semantics

When `claim_due` succeeds, FerricStore leases the flow and moves current state to
`running`. The originally claimed state is tracked separately. Therefore:

- Claim from business state: `state: "created"`.
- Transition claimed work from `"running"` to next business state.
- Always pass `partition_key`, `lease_token`, and `fencing_token` from the job.

## Preferring partitions

A worker that is quicker with some work than with other, such as a GPU worker
with a model loaded, can take that work first (ferricstore2 0.2.12 or newer):

```elixir
{FerricStore.Queue.Worker,
 queue: queue,
 handler: &MyApp.Render.run/1,
 claim_opts: [
   partition_key: "ANY",
   # "model:llama", ...
   prefer_partitions: fn -> MyApp.Models.loaded() end,
   prefer_window_ms: 60_000
 ]}
```

`:prefer_partitions` is a list, best first. For the workers it may also be a
function that returns one and is called before each claim. A worker with a
function polls, since a push subscription keeps the list it was opened with. A
claim that is already waiting on the server keeps the list it was sent with.

- When the preferred partitions have no due Flow, the claim takes the oldest of
  the others.
- A preference orders Flows of one priority; a higher priority still goes first.
- No Flow is passed over for one that fell due `:prefer_window_ms` or more after
  it. The server's default is 60,000.
- A claim prefers at most 16 partitions, and only ones it takes from: use
  `partition_key: "ANY"` or list them in `:partition_keys`. The server refuses
  others. An empty list prefers nothing.

`Flow.claim_due/3`, `Queue.claim/2`, `Workflow.claim/3`, `complete_and_claim`
and `open_push_subscription` take both options too. Older servers refuse a claim
that prefers, and `open_push_subscription` returns
`{:error, :claim_preference_unsupported}`. A worker whose claim is refused for
what it prefers stops with `{:claim_refused, error}`.

## Durable steps and time

`FerricStore.Workflow.advance/3` and `FerricStore.Flow.advance/3` derive the
workflow identity, current run state, lease token, and fencing token from the
claimed job and return a refreshed claim:

```elixir
job = FerricStore.Workflow.advance(workflow, job, to_state: "validated")
```

Use `step/3` when the operation result must be journaled with the logical state
change:

```elixir
{job, charge} =
  FerricStore.Workflow.step(workflow, job,
    name: "charge-customer:v1",
    run: fn ->
      Stripe.charge(
        amount: 150,
        idempotency_key: "#{job["id"]}:charge-customer:v1"
      )
    end,
    to_state: "schedule_warning"
  )
```

The step name is a stable replay identity and must remain unchanged across
retries. `step/3` runs its zero-arity closure in the calling process, commits
the named result with the transition, and replays a previously committed result
without running the closure again. An uncommitted closure may run again after
lease takeover. External providers still need a stable idempotency key because
a worker can stop after the external operation succeeds but before FerricStore
commits the result. Production workers should call these functions from their
own supervised process.

`step_continue/3` remains available only as a deprecated low-level migration API.
Use `advance/3` for state-only transitions and `step/3` for durable operations.

### Waiting without occupying a worker

A waiting workflow does not occupy a worker. `advance/3` and `step/3` renew the
claim and change its logical `run_state`; they do not by themselves release the
claim. Before a handler returns, persist the timer, signal, approval, or
scheduled business state with `transition/5`, using the refreshed credentials:

```elixir
{job, :prepared} =
  FerricStore.Workflow.step(workflow, job,
    name: "prepare-approval:v1",
    run: fn -> :prepared end,
    to_state: "waiting_for_approval"
  )

FerricStore.Workflow.transition(
  workflow,
  job["id"],
  "running",
  "waiting_for_approval",
  partition_key: job["partition_key"],
  lease_token: job["lease_token"],
  fencing_token: job["fencing_token"]
)
```

The durable transition releases the active claim. When the wait condition moves
the record to a runnable state, any available worker can acquire a fresh lease
and continue from the stored state. If no worker is running, the workflow stays
durable until one becomes available. Completed steps return their stored results
and do not rerun; a stale worker's old lease and fencing token are rejected.

Lease validation, lease renewal, fencing, and transition ordering use
authoritative server time. Omit `now_ms` in production so the server clock owns
those decisions. `now_ms` is an explicit deterministic-test and administrative
override; it is not a request to use the worker's client wall clock as the lease
authority.

Absolute scheduling fields such as `run_at_ms` and `start_at_ms` are timestamps
chosen by the application. When deriving them from the client wall clock, keep
hosts synchronized and allow for clock skew. Once submitted, whether work is
due is still decided using server time.

## Fan-out and fan-in

`FerricStore.Workflow.wait_for_children/4` creates child Flows and parks the
claimed parent in `:wait_state` in one fenced command. The parent waits without
a lease or a worker. FerricStore moves it to `:success` once the group resolves,
or to `:failure` at the first failed child (unless `on_child_failed: :ignore`).
Claim the success state as usual and read every child's status and result with
`child_results/3`:

```elixir
report = FerricStore.Workflow.new(client, "report", initial_state: "split", codec: FerricStore.Codec.Term)

[job] = FerricStore.Workflow.claim(report, "split", limit: 1)

FerricStore.Workflow.wait_for_children(report, job,
  [
    %{id: job["id"] <> ":part-1", type: "report_part", payload: %{part: 1}},
    %{id: job["id"] <> ":part-2", type: "report_part", payload: %{part: 2}}
  ],
  group_id: "parts",
  wait_state: "waiting_for_parts",
  success: "join",
  failure: "failed"
)

# Later, once a worker claims the parent in "join":
[job] = FerricStore.Workflow.claim(report, "join", limit: 1)
%FerricStore.Flow.ChildGroupResults{children: parts} =
  FerricStore.Workflow.child_results(report, job, group_id: "parts")

Enum.map(parts, & &1.result)
```

Use `wait_for_children/4` rather than spawning the children and then
transitioning the parent: a fast child can finish before the transition
commits. `:wait` is `:all` (the default) or `:any`. Children are ordered by id,
and each `FerricStore.Flow.ChildResult` has a `status` of `"running"`,
`"completed"`, `"failed"`, or `"cancelled"`. Fan-in needs FerricStore 0.11.19
or newer. `FerricStore.Flow.Children` offers the same two functions on a client
for code outside a `FerricStore.Workflow`.

## Release

A worker that cannot run a job for a reason of its own, such as a shutdown or
the wrong model in memory, hands it back. The job is due again at once or at
`:run_at_ms`, and unlike a retry it spends no attempt. `:reason` (1 to 64 bytes)
goes to the Flow's history:

```elixir
FerricStore.Flow.release(client, job["id"],
  partition_key: job["partition_key"],
  lease_token: job["lease_token"],
  fencing_token: job["fencing_token"],
  reason: "wrong model"
)
```

`FerricStore.Queue.release/3` takes the claimed job itself, and `release_many/3`
takes a batch. A handler of `run_once/3` or of either worker returns
`{:release, reason: "wrong model"}`. `drain/2` releases a stopping worker's jobs
for you; see [Graceful shutdown](production.md#graceful-shutdown).

Release needs ferricstore2 0.2.11 or newer. Another server answers with an
unknown command error, and the job keeps its lease.

## Retry, fail, cancel

```elixir
FerricStore.Flow.retry(client, job["id"],
  partition_key: job["partition_key"],
  lease_token: job["lease_token"],
  fencing_token: job["fencing_token"],
  error: "temporary provider failure",
  run_at_ms: System.system_time(:millisecond) + 5_000
)

FerricStore.Flow.fail(client, job["id"],
  partition_key: job["partition_key"],
  lease_token: job["lease_token"],
  fencing_token: job["fencing_token"],
  error: "permanent failure"
)
```

`cancel/3` is an operator-style command. It requires the current fencing token
and optional reason, not a lease token:

```elixir
record = FerricStore.Flow.get(client, "flow-1")

FerricStore.Flow.cancel(client, "flow-1",
  partition_key: record["partition_key"],
  fencing_token: record["fencing_token"],
  reason: "operator cancelled"
)
```

## Durable interval schedules

Use the topology-aware `FerricStore.SDK.Flow` wrapper for native schedule
commands. Interval schedules use bounded `fire_once` catch-up by default, and
it is the only catch-up policy accepted for intervals. When due execution
resumes at least one full interval late, FerricStore creates one recovery target
instead of replaying every missed occurrence. Other schedule kinds reject a
catch-up policy.

```elixir
now_ms = System.system_time(:millisecond)

{:ok, schedule} =
  FerricStore.SDK.Flow.schedule_create(client, %{
    id: "hourly-billing",
    kind: "interval",
    every_ms: 60 * 60 * 1_000,
    start_at_ms: now_ms + 60_000,
    catchup_policy: "fire_once",
    overlap_policy: "queue_after_previous",
    target: %{id_prefix: "billing-run", type: "billing"}
  })
```

`catchup_policy` and `overlap_policy` solve different problems:

- `catchup_policy: "fire_once"` coalesces elapsed interval occurrences after
  scheduler downtime or delayed polling.
- `overlap_policy: "queue_after_previous"` holds at most one due occurrence
  while the previous target remains active.

The built-in server scheduler normally owns due execution. Call
`schedule_fire_due/3` only for tests, administrative recovery, or a deployment
that deliberately disables the built-in runner and supplies one custom runner.
Such a runner must use a stable worker identity:

```elixir
{:ok, result} =
  FerricStore.SDK.Flow.schedule_fire_due(client, %{
    worker: "scheduler-a",
    now_ms: System.system_time(:millisecond),
    limit: 100
  })

result["fired"]
result["coalesced"]
```

Each `errors` entry corresponds to a claimed schedule. If a later claim wave
fails after earlier outcomes completed, `claim_error` reports that batch-level
failure separately; it is absent when all claim waves succeed.

The schedule returned by `schedule_create/3`, `schedule_get/3`, and
`schedule_list/3` includes the complete recurrence configuration:
`created_at_ms`, `every_ms`, `cron`, `timezone`, `overlap_policy`, and
`overlap_retry_ms`. It also includes `catchup_policy`, cumulative
`coalesced_count`, `last_catchup_at_ms`, and `last_coalesced_count`.
Non-applicable recurrence fields are `nil`, not omitted. `fire_count` counts
targets actually created, not coalesced occurrences. Catch-up is constant-time
even after long downtime.

If persisted recurrence state cannot be planned, the schedule becomes
`"failed"` with `end_reason: "planning_failed"`; `last_planning_error` contains
the actionable parser or calendar error. No target is created for that failed
occurrence. `schedule_delete/3` returns `{:ok, "OK"}`.

Recurring targets reject a fixed `id`. Set `id_prefix` to choose their
generated prefix, or omit it to use the schedule ID. A returned schedule may
briefly have state `"running"` while the server owns a due-execution lease.
Bounded catch-up is interval-only; overdue cron schedules advance one matching
occurrence per successful automatic fire.
