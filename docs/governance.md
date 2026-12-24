# Limits, budgets, circuits, approvals and effects

Rules that all workers share: how much may run at once, how much may be spent, when to leave a
service alone, what a person must allow, and what was already done outside.

| You want | Use |
| --- | --- |
| no more than 2 videos at a time, on all machines together | [a limit in the policy](#limit-how-many-flows-run) |
| no more than 20 connections to an old database | [a limit of its own](#limit-something-else) |
| no more than a million tokens an hour | [a budget](#budgets) |
| to stop calling a service that is down | [a circuit](#circuits) |
| somebody to say yes before a refund goes out | [an approval](#approvals) |
| never to charge a card twice | [an effect](#effects) |

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

ask_the_model = fn prompt ->
  call = %{scope: "llm-tokens", limit: 1_000_000, window_ms: 3_600_000, amount: 4_000}

  case FerricStore.SDK.Flow.budget_reserve(client, call) do
    {:ok, %{"reservation_id" => id}} ->
      answer = MyApp.Models.run(prompt)

      {:ok, _budget} =
        FerricStore.SDK.Flow.budget_commit(client, %{
          scope: "llm-tokens",
          reservation_id: id,
          actual_amount: 2_750
        })

      {:ok, answer}

    {:error, %{"code" => "GOVERNANCE_BUDGET_EXHAUSTED"} = refusal} ->
      {:wait_ms, refusal["retry_after_ms"]}
  end
end

{:ok, _answer} = ask_the_model.("Why is the sky blue?")
```

> #### The server keeps the books, your code acts on them {: .info}
>
> All of these but the first are records that your workers write and read. An approval that is granted
> moves no Flow, and an open circuit stops no claim. Your code asks, and does what the answer says.

The functions are in `FerricStore.SDK.Flow`. They take a map, and return `{:ok, answer}` or
`{:error, reason}`.

## Limit how many Flows run

A limit in the policy of a type. Claims then hand out no more than that, whichever workers ask, so
nothing in your handlers has to know about it.

```elixir
{:ok, _policy} =
  FerricStore.SDK.Flow.request(client, :flow_policy_set, %{
    type: "render",
    states: %{"queued" => %{governance: %{limits: %{running: %{limit: 2}}}}}
  })

renders = FerricStore.Queue.new(client, "render")
"OK" = FerricStore.Queue.enqueue_many(renders, ["r-1", "r-2", "r-3"])

[_first] = FerricStore.Queue.claim(renders)
[_second] = FerricStore.Queue.claim(renders)

# Two are running, so there is no third.
{:error, refusal} = FerricStore.Queue.claim(renders)
"GOVERNANCE_LIMIT_EXCEEDED" = refusal.raw["code"]
```

It goes through `FerricStore.SDK.Flow.request/4`, since `policy_set/3` of this SDK does not take
`:governance` at present. The workers of the SDK treat the refusal like an empty queue, and ask again.

## Limit something else

For things that are not Flows, such as connections. A limit is a number of credits. A process *leases*
some of them for a while, *spends* one for each thing that it starts, and *releases* it afterwards.

```elixir
{:ok, _lease} =
  FerricStore.SDK.Flow.limit_lease(client, %{
    scope: "old-db",
    limit: 20,
    shard_id: 0,
    amount: 5,
    ttl_ms: 60_000
  })

{:ok, %{"reservation_ids" => ids}} =
  FerricStore.SDK.Flow.limit_spend(client, %{
    scope: "old-db",
    shard_id: 0,
    amount: 1,
    ttl_ms: 60_000
  })

# ... use the database ...

{:ok, _limit} =
  FerricStore.SDK.Flow.limit_release(client, %{
    scope: "old-db",
    shard_id: 0,
    reservation_ids: ids
  })
```

`:shard_id` says who asks: give each of your processes a number of its own, below the number of shards of
the server. The credits of a process that dies come back when its lease ends.

## Budgets

So much of something in a window of time. Reserve what a call may cost at most, make the call, then
commit what it did cost, as in the first example. What was not used is free again. So ten workers stay
under the budget together, also while their calls still run.

If the call did not happen, give the reservation back:

```elixir
{:ok, %{"reservation_id" => id}} =
  FerricStore.SDK.Flow.budget_reserve(client, %{
    scope: "sms",
    limit: 500,
    window_ms: 86_400_000,
    amount: 1
  })

{:ok, %{"status" => "released"}} =
  FerricStore.SDK.Flow.budget_release(client, %{scope: "sms", reservation_id: id})
```

A handler that finds the budget used up puts its Flow off until the window starts anew, which costs no
attempt: `{:release, run_at_ms: System.system_time(:millisecond) + refusal["retry_after_ms"]}`.

## Circuits

A switch that all workers see. When a service is down, the first worker to notice opens the circuit, and
the others leave the service alone in place of waiting for a timeout each.

```elixir
charge = fn order_id ->
  case FerricStore.SDK.Flow.circuit_get(client, %{scope: "payments"}) do
    {:ok, %{"status" => "open"}} ->
      {:retry, error: "payments are down"}

    {:ok, _closed_or_never_opened} ->
      {:complete, MyApp.Payments.charge(order_id, idempotency_key: order_id)}
  end
end

{:complete, _charge_id} = charge.("order-1")

# Three timeouts in a row: leave it alone for a minute.
{:ok, _circuit} =
  FerricStore.SDK.Flow.circuit_open(client, %{scope: "payments", open_ms: 60_000})

{:retry, error: "payments are down"} = charge.("order-2")

# It answers again.
{:ok, _circuit} = FerricStore.SDK.Flow.circuit_close(client, %{scope: "payments"})
```

The server does not watch your calls. Your code opens the circuit and closes it.

## Approvals

A question to a person, on record: who asked, who answered, when and why. The Flow asks, and waits in a
state that no worker claims:

```elixir
refunds = FerricStore.Workflow.new(client, "refund", initial_state: "check")
"OK" = FerricStore.Workflow.start(refunds, "refund-7", payload: "250 EUR")

[job] = FerricStore.Workflow.claim(refunds, "check")

{:ok, %{"status" => "pending"}} =
  FerricStore.SDK.Flow.approval_request(client, %{
    id: "approve:refund-7",
    flow_id: "refund-7",
    scope: "refunds",
    reason: "over 100 EUR",
    timeout_ms: 86_400_000
  })

"OK" =
  FerricStore.Workflow.transition(refunds, "refund-7", "running", "awaiting_approval",
    partition_key: job["partition_key"],
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"]
  )

# The page of the team lead.
{:ok, [%{"id" => id}]} =
  FerricStore.SDK.Flow.approval_list(client, %{status: "pending", scope: "refunds"})

# The button on it: record the answer, then move the Flow on.
{:ok, %{"flow_id" => flow_id}} =
  FerricStore.SDK.Flow.approval_approve(client, %{id: id, approver: "team-lead"})

"OK" =
  FerricStore.Flow.signal(client, flow_id,
    signal: "approved",
    if_state: "awaiting_approval",
    transition_to: "pay_out",
    idempotency_key: id
  )
```

If the process dies between the answer and the signal, the Flow stays where it is. The `:idempotency_key`
makes it safe to press the button again. The first answer counts: a second one that differs is refused.

## Effects

Something that must happen once, at a system that has no idempotency keys. Write down that you are about
to do it, do it, then write down how it went. A worker that takes over sees what the one before it had
begun.

```elixir
payouts = FerricStore.Workflow.new(client, "payout")
"OK" = FerricStore.Workflow.start(payouts, "payout-3", payload: "40 EUR")

[job] = FerricStore.Workflow.claim(payouts, "queued")
held = Map.take(job, ["id", "partition_key", "lease_token", "fencing_token"])

{:ok, effect} =
  FerricStore.SDK.Flow.effect_reserve(
    client,
    Map.merge(held, %{
      "effect_key" => "transfer",
      "effect_type" => "bank_transfer",
      "operation_digest" => Base.encode16(:crypto.hash(:sha256, job["payload"])),
      "idempotency_key" => job["id"] <> ":transfer"
    })
  )

case effect do
  %{"decision" => "reserved"} ->
    # Nobody has tried yet. Do it, then say so.
    transfer_id = MyApp.Payments.charge(job["id"], idempotency_key: "none")

    {:ok, %{"status" => "confirmed"}} =
      FerricStore.SDK.Flow.effect_confirm(
        client,
        Map.merge(held, %{"effect_key" => "transfer", "external_id" => transfer_id})
      )

  %{"status" => "confirmed"} ->
    :done_before

  %{"status" => "reserved"} ->
    # Somebody began and died. Ask the bank before you do anything.
    :look_it_up
end
```

If the other system does take an idempotency key, you need none of this: use
[a step](workflow.md#step) and give it the key.

`FerricStore.SDK.Flow.governance_ledger/3` lists everything that was decided about one Flow, for an audit.

## One page for the operator

`FerricStore.SDK.Flow.governance_overview/3` reads pending approvals, open circuits, budgets and limits
with one call.
