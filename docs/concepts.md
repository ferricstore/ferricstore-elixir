# Concepts

The words that the rest of the documentation uses, in the order in which you meet them.
Everything here describes how this Elixir SDK works with the Rust `ferricstore2` workflow server.

One Flow, from its start to its end:

```elixir
"OK" =
  FerricStore.Flow.create(client, "order-1001",
    type: "order",
    state: "paid",
    partition_key: "shop-7",
    payload: "3 books"
  )

[job] =
  FerricStore.Flow.claim_due(client, "order",
    state: "paid",
    partition_key: "shop-7",
    worker: "packer-1",
    include_record: true
  )

"OK" =
  FerricStore.Flow.complete(client, job["id"],
    partition_key: job["partition_key"],
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"],
    result: "parcel 9Z"
  )
```

## Flow

A Flow is one piece of work that the server keeps on disk until it is done, and for a
while after: an order, an e-mail, a video to encode. It is not a process and not a
function. It is a record that says what the work is and how far it got; your own code
does the work.

You choose its **id**. Take one that says what it is, such as
`"order-1001"`: creating it a second time is then refused, and the work is not done twice.

## Type

The kind of work: `"order"`, `"email"`. Workers ask for work by type, and the rules for
retries belong to a type. The name of a `FerricStore.Queue` or `FerricStore.Workflow` *is*
the type of its Flows.

## State

Where the Flow is on its way. You name the states: `"paid"`, `"packed"`. The server knows
five of its own:

| State | Means |
| --- | --- |
| `"queued"` | Waits. The first state unless you name one. |
| `"running"` | A worker holds it. `"run_state"` says which state it was taken from. |
| `"completed"`, `"failed"`, `"cancelled"` | The end. Nobody gets it again. |

A state that no worker asks for is how a Flow waits for something: a payment, a person,
its children.

## Claim and lease

A worker *claims* a Flow and then holds it for a time, the **lease**, 30 seconds unless you
say otherwise. No other worker gets it meanwhile. The worker does the work and says how it
went: done, on to the next state, try again, failed.

If the worker says nothing before the lease ends, because it crashed or was too slow, the
Flow is due again and the next worker takes it. Nothing has to notice the crash.

So **work can be done twice**: a worker can charge a card and die before it says so. Make
what a handler does safe to repeat. [Retries and errors](retries.md#safe-to-repeat) shows
how.

## Lease token and fencing token

A claim returns two tokens, and every answer about the Flow needs them. They are how the
server knows that you still hold it. A worker that was too slow has old tokens, and its
answer is refused with `ERR stale flow lease`. It must then stop, and not redo the work,
since somebody else has the Flow.

The **fencing token** is a number that goes up with every claim. Pass it to a system that
can compare numbers, and that system can refuse a late write too.

`FerricStore.Queue` takes the whole job, so there you do not see the tokens. The other
modules want them as options, together with the partition.

## Partition

A name for Flows that belong together: a shop, a tenant, a conversation. It decides three
things:

  * **Finding.** Lists and queries look into one partition at a time.
  * **Order.** A state can be worked on one Flow at a time in each partition; see
    [One at a time](queues.md#one-at-a-time-in-order).
  * **All or nothing.** `FerricStore.Flow.create_many/3` with a partition makes all of its
    Flows or none.

> #### A Flow with a partition is only found with it {: .warning}
>
> If you create a Flow with a `:partition_key`, give the same one in every later call.
> `FerricStore.Flow.get/3` without it returns `nil`. A worker needs it in its claim too, or
> `partition_key: :any` for the work of all partitions.

Without a `:partition_key` the server picks one from the id. You then need not think about
it, but such Flows cannot be listed together.

## Attempts, retry and release

`"attempts"` counts how often the work failed and was tried again. A policy for the type
says how often that may be and how long to wait: 3 times, after 1, 2 and 4 seconds, unless
you set one.

Handing a Flow back because *you* cannot do it now is a **release**, and costs no attempt.

## Priority and time

`:priority` is `0`, `1` or `2`, and `2` goes first. Among equals, the one that is due
longest goes first. `:run_at_ms` says when a Flow is due at the earliest; that is how you
send a reminder tomorrow.

Times are in milliseconds since 1970. Whether a Flow is due, and whether a lease has ended,
is decided by the clock of the server, and so is the time from which a new Flow is due. Only the batch
calls, such as `create_many/3`, send the time of your machine.

## Payload, result, values and attributes

| | What for | Size |
| --- | --- | --- |
| **payload** | what the work is about | 64 KiB travels along, larger is fetched |
| **result**, **error** | what came out | the same |
| **named values** | content that a later step needs, such as an invoice | the same |
| **attributes** | facts to find Flows by: the region, the customer | 256 bytes each, 16 of them |

[Data](data.md) says more. How values become bytes is the job of a **codec**; unless you
choose one, payloads are binaries.

## History

Every change of a Flow is an event with a time: created, claimed, retried, completed. Read
it to find out why an order took four hours. See [History](history.md).

## Retention

A Flow that has ended stays readable for 7 days, and then goes away by itself with its
history. `:retention_ttl_ms` changes that for one Flow, and `:retention` in
`FerricStore.Flow.policy_set/3` for all of a type. Flows that have not ended stay for ever, unless you
give them a `:max_active_ms`.

## What the server does not do

It does not run your code, and it does not replay it. Many workflow engines run a function
again from the top to find out where it was; here the state says where it was. So a handler
is an ordinary function: it may read the clock, call an API and be changed at the next
deploy.
