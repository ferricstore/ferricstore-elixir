# Push subscriptions

The server sends Flows to a worker the moment they are due, over a connection that stays open.

You rarely need it. A worker with `claim_opts: [block_ms: 5_000]` waits at the server too, and gets work
at once. Push needs no request for each batch, which counts for a worker that does thousands of short
jobs a second. It works over the native protocol only, not over HTTP.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

clicks = FerricStore.Queue.new(client, "click")

{:ok, _supervisor} =
  Supervisor.start_link(
    [
      {FerricStore.Queue.Worker,
       queue: clicks,
       mode: :push,
       target: "ferric://127.0.0.1:6388",
       claim_opts: [payload: false, include_record: false],
       handler: fn job -> IO.puts("click " <> job["id"]) end,
       concurrency: 32}
    ],
    strategy: :one_for_one
  )

"OK" = FerricStore.Queue.enqueue(clicks, "click-1")
```

`:target` is needed because the subscription has a connection of its own. Pushed jobs come **without their
payloads**; `:claim_opts` says that you know. Put what the handler needs into the id, or read the payload
with `FerricStore.Flow.get/3`. If each job needs it, pull instead.

With `mode: :auto`, which is what a worker does unless told otherwise, it uses push when `:target` and
these `:claim_opts` are there and the server can push, and pulls when not.

## A loop of your own

```elixir
alias FerricStore.Flow.PushSubscription

"OK" = FerricStore.Flow.create(client, "image-1", type: "thumbnail")

{:ok, subscription} =
  FerricStore.Flow.open_push_subscription("ferric://127.0.0.1:6388", "thumbnail",
    worker: "w1",
    initial_credits: 32,
    max_batch: 16
  )

{:ok, jobs} = PushSubscription.recv(subscription)

"OK" = FerricStore.Flow.complete_many(client, jobs)
:ok = PushSubscription.grant_credits(subscription, length(jobs))

:ok = PushSubscription.close(subscription)
```

A **credit** is room for one job. The server sends jobs until the credits are used up, and then waits. Give
back as many as you have finished. That is how a slow worker keeps from being flooded, and forgetting it is
why a worker stops after its first 64 jobs.

`FerricStore.Flow.PushSubscription.stream/2` turns a subscription into a stream of batches.

## Mind the lease

The lease of a pushed job starts when the server sends it, and not when you get to it. Jobs that wait in the
subscription use up their time. So give no more credits than you can work off well within a lease.

## Switching preferences

Calling `FerricStore.Flow.PushSubscription.resubscribe/3` (or letting `FerricStore.Queue.Worker`
resubscribe on `:worker_pool` assignment updates or `:prefer_states` changes) opens the replacement
subscription with `0` initial credits and routes all subsequent `grant_credits/3` calls to it. Any
previous subscription that still holds remaining credits stays open until those credits are
consumed and is only unsubscribed once its remaining credits reach `0`.

Preferences are advisory: until the previous subscription's remaining credits are consumed, up to
that many Flows may still arrive under the previous preference. Keeping the previous subscription
open while its credits drain prevents overfilling beyond the credit budget and prevents dropping or
leaking leased Flows. If `:max_draining_subscriptions` (`16` by default) is reached while active
credits remain, the switch is deferred and applied automatically as soon as a slot frees up or
active credits reach `0`; in `FerricStore.Queue.Worker`, a refused pool switch is retried on
subsequent heartbeats.

## Stopping

A push worker that its supervisor stops ends its subscription, hands back the jobs that it has not started,
and lets running handlers finish.

A subscription of your own ends with the process that opened it. Jobs that were sent and that nobody received
then wait for their lease to end. `FerricStore.Flow.PushSubscription.drain/2` closes it and returns them, to
hand back with `FerricStore.Flow.release_many/3`.
