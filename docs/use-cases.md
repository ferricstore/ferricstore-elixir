# Use cases

Five whole programs, each for a problem that people use Flows for. They run as they are; put your own calls where `MyApp` stands.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")
```

| Problem | What it shows |
| --- | --- |
| [An order](#an-order-that-can-be-undone) | steps, and undoing what was done when a later one fails |
| [A model call](#a-model-call-that-costs-money) | keeping a dear result, a budget, large texts |
| [An import](#an-import-of-many-rows) | thousands of jobs, and one job when all are done |
| [A command to many devices](#a-command-to-many-devices) | one Flow for each device, and an answer from outside |
| [A reminder](#a-reminder-that-can-be-called-off) | work for later that may become needless |

## An order that can be undone

Reserve the goods, charge the card, ship. If the card is declined, give the goods back. The way back is made of states too, so it
survives a crash like the way forth.

```elixir
orders = FerricStore.Workflow.new(client, "shop_order", initial_state: "reserve")

handlers = %{
  "reserve" => fn _job -> {:transition, "charge", values: %{"reservation" => "R-1"}} end,
  "charge" => fn job ->
    # The key is the same when this runs a second time, so the card is charged once.
    case MyApp.Payments.charge(job["id"], idempotency_key: job["id"] <> ":charge") do
      {:error, :declined} -> {:transition, "give_back"}
      charge_id -> {:transition, "ship", values: %{"charge" => charge_id}}
    end
  end,
  "ship" => fn job ->
    MyApp.Shipping.start(job["id"])
    {:complete, "shipped"}
  end,
  "give_back" => fn _job -> {:complete, "card declined, goods returned"} end
}

{:ok, _worker} = FerricStore.Workflow.Worker.start_link(workflow: orders, handlers: handlers)

"OK" = FerricStore.Workflow.start(orders, "order-1001", payload: "3 books")
```

What each step found out is a named value, so a later step, or a person, can look it up. More in [Workflows and
states](workflow.md).

## A model call that costs money

A call to a language model takes a minute and costs money. If the worker dies after it, the answer must not be paid for twice.
`step/3` stores the answer together with the new state:

```elixir
summaries = FerricStore.Workflow.new(client, "summary", initial_state: "read")

# The text is large, so it is a named value and not the payload.
"OK" =
  FerricStore.Workflow.start(summaries, "summary-7",
    payload: "contract 7",
    values: %{"text" => String.duplicate("The parties agree. ", 5_000)}
  )

[job] = FerricStore.Workflow.claim(summaries, "read", values: ["text"], lease_ms: 300_000)

{job, answer} =
  FerricStore.Workflow.step(summaries, job,
    name: "summarise:v1",
    to_state: "check",
    run: fn -> MyApp.Models.run(job["values"]["text"]) end
  )

"OK" =
  FerricStore.Workflow.complete(summaries, job["id"],
    partition_key: job["partition_key"],
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"],
    result: answer
  )
```

To keep all workers together from spending more than so much an hour, reserve from a budget before the call; see
[Limits, budgets and approvals](governance.md). When a machine has a model in its memory, let it
[take jobs for that model first](queues.md#take-some-partitions-first).

## An import of many rows

One job for each row, so that a bad row does not stop the others and twenty workers can share the file:

```elixir
rows = for n <- 1..500, do: %{"id" => "row-#{n}", "name" => "Customer #{n}"}

imports = FerricStore.Queue.new(client, "import_row", codec: FerricStore.Codec.JSON)

for chunk <- Enum.chunk_every(rows, 100) do
  jobs = Enum.map(chunk, fn row -> {"import-7:" <> row["id"], row} end)

  # One answer for each row, in the same order.
  for {{id, _row}, answer} <- Enum.zip(jobs, FerricStore.Queue.enqueue_many(imports, jobs, independent: true)),
      answer != "ok" do
    IO.puts("#{id} is there already, or was refused: #{inspect(answer)}")
  end
end

{:ok, _worker} =
  FerricStore.Queue.Worker.start_link(
    queue: imports,
    handler: fn job -> "Customer " <> _number = job["payload"]["name"] end,
    concurrency: 20,
    batch_size: 100
  )
```

The ids hold the name of the file, so an import that is started twice does not make its rows twice.

To run something when all rows are done, make them the children of one Flow; see [Children](children.md).

## A command to many devices

Send a new version to a thousand doors. Each door is a Flow: it has its own retries, its own history, and one that is offline holds up
nobody. The door answers later, by another way, and a signal takes the Flow on:

```elixir
["ok", "ok", "ok"] =
  FerricStore.Flow.create_many(
    client,
    for door <- 1..3 do
      %{id: "update-7:door-#{door}", payload: "version 7", partition_key: "door-#{door}"}
    end,
    type: "door_update",
    state: "send",
    attributes: %{rollout: "7"},
    independent: true
  )

jobs = FerricStore.Flow.claim_due(client, "door_update", worker: "gateway-1", partition_key: :any, limit: 10)

for job <- jobs do
  # Sent. Now wait for the door, without a worker.
  "OK" =
    FerricStore.Flow.transition(client, job["id"],
      from_state: "running",
      to_state: "waiting",
      partition_key: job["partition_key"],
      lease_token: job["lease_token"],
      fencing_token: job["fencing_token"]
    )
end

# Later the door reports.
"OK" =
  FerricStore.Flow.signal(client, "update-7:door-2",
    partition_key: "door-2",
    signal: "installed",
    if_state: "waiting",
    transition_to: "installed"
  )
```

A `:run_at_ms` with the transition to `"waiting"`, and a worker for that state, take care of doors that never answer; see
[Signals](signals.md).

## A reminder that can be called off

"You have something in your cart", tomorrow, unless the customer buys it before:

```elixir
tomorrow = System.system_time(:millisecond) + 86_400_000

"OK" =
  FerricStore.Flow.create(client, "cart-reminder:42",
    type: "cart_reminder",
    payload: "ann@example.com",
    run_at_ms: tomorrow
  )

# The customer has bought. Read the Flow for its fencing token, and cancel it.
reminder = FerricStore.Flow.get(client, "cart-reminder:42")

"OK" =
  FerricStore.Flow.cancel(client, "cart-reminder:42",
    fencing_token: reminder["fencing_token"],
    reason: "bought"
  )
```

For something that comes back every day, use a [schedule](schedules.md).
