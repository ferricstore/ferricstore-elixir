# Signals: wait for something outside

A Flow can wait for a payment, a person or a webhook, for a minute or for months, without a worker
and without a process. When it happens, any part of your application tells the Flow so.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

orders = FerricStore.Workflow.new(client, "order", initial_state: "awaiting_payment")
"OK" = FerricStore.Workflow.start(orders, "order-1001", payload: "3 books")

# In the controller that answers the webhook of the payment provider.
"OK" =
  FerricStore.Flow.signal(client, "order-1001",
    signal: "paid",
    if_state: "awaiting_payment",
    transition_to: "paid",
    idempotency_key: "evt_991",
    values: %{"receipt" => "R-556"}
  )

# In the worker.
[job] = FerricStore.Workflow.claim(orders, "paid", values: ["receipt"])
%{"receipt" => "R-556"} = job["values"]
```

The trick is a state that no worker claims. `"awaiting_payment"` has no handler, so the Flow stays
there until the signal moves it to `"paid"`, which has one.

## What a signal does

| Option | |
| --- | --- |
| `:signal` | What happened, in your own words. It goes into the [history](history.md). Required. |
| `:if_state` | With `:transition_to`: only if the Flow is in this state, or in one of a list. A signal that moves nothing is not checked. |
| `:transition_to` | Move it there. Needs `:if_state`. |
| `:idempotency_key` | The id of the event, for when it [comes twice](#a-webhook-comes-twice-or-late). |
| `:values` | Named values for the next step. |
| `:run_at_ms` | With a move: not to be claimed before this time. |

It needs no lease and no tokens: anybody who knows the id can send one. Without `:transition_to` a
signal is a note in the history, and can add values, while the Flow stays where it is. That works on
a Flow that a worker holds, too.

## A webhook comes twice, or late

Providers send an event again when they get no answer. Give the id of the event as the
`:idempotency_key`, and always name the `:if_state`. What the second one does depends on the server:

  * ferricstore2 returns `"OK"` and changes nothing, also when the Flow has moved on meanwhile.
  * The FerricStore server does not know the second one from a new signal. When the first one moved the
    Flow, the second one is refused with `ERR flow state mismatch`. Without a move it is written once
    more.

Both refuse a key that came with other content before: `ERR flow signal idempotency conflict`.

If the Flow is not in the state that you named, for example because somebody cancelled it, the answer
is an error:

```elixir
"OK" = FerricStore.Flow.create(client, "order-7", type: "order", state: "cancelled_by_shop")

{:error, %FerricStore.Error{} = error} =
  FerricStore.Flow.signal(client, "order-7",
    signal: "paid",
    if_state: "awaiting_payment",
    transition_to: "paid"
  )

true = Exception.message(error) =~ "state"
```

Decide what it means: here, money came in for an order that is gone, so somebody has to pay it back.

## Wait, but not for ever

A Flow in a state without a worker stays there. Let it end by itself with a `:max_active_ms`, or let a
worker look after what waited for too long:

```elixir
# Ends as "failed" when nobody has paid after three days.
"OK" =
  FerricStore.Flow.create(client, "order-1002",
    type: "order",
    state: "awaiting_payment",
    max_active_ms: 3 * 86_400_000
  )
```

To do something when the time is over, such as writing an e-mail, start a second Flow that is due then
and looks at the first one:

```elixir
reminders = FerricStore.Queue.new(client, "payment_reminder")
in_two_days = System.system_time(:millisecond) + 2 * 86_400_000

"OK" =
  FerricStore.Queue.enqueue(reminders, "remind:order-1002",
    payload: "order-1002",
    run_at_ms: in_two_days
  )

remind = fn job ->
  case FerricStore.Flow.get(client, job["payload"]) do
    %{"state" => "awaiting_payment"} -> MyApp.Mailer.deliver("please pay " <> job["payload"])
    _paid_or_gone -> :ok
  end
end

{:ok, _worker} = FerricStore.Queue.Worker.start_link(queue: reminders, handler: remind)
```

## Ask a person

When it matters who said yes, and when, keep the question on record with an
[approval](governance.md#approvals), and signal the Flow with the answer.
