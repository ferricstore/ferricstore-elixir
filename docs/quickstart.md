# Quickstart

Ten minutes from nothing to an application that does work in the background, and
goes on with it after a crash. You need Elixir 1.20 and a server, which can run
inside your application.

## Install

```elixir
def deps do
  [
    {:ferricstore_sdk, "~> 0.22.1"}
  ]
end
```

```bash
mix deps.get
```

## Start a server

There are two servers. Both keep Flows, the units of work that this page is about.

| Server | Use it for |
| --- | --- |
| **ferricstore2** | Flows only. One program, which this SDK can start and stop for you. |
| **FerricStore** | Flows, and also keys, hashes, lists, locks and Pub/Sub. Runs on its own, or as a cluster. |

**ferricstore2, inside your application.** Download the program from the
[releases](https://github.com/ferricstore/ferricstore2/releases), and say where it is:

```bash
VERSION=0.2.14 PLATFORM=darwin-arm64  # or darwin-x64, linux-x64, linux-arm64
curl -L https://github.com/ferricstore/ferricstore2/releases/download/v$VERSION/ferricstore2-v$VERSION-$PLATFORM.tar.gz | tar -xz
export FERRICSTORE_BINARY=$PWD/ferricstore2-v$VERSION-$PLATFORM/ferricstore2
```

```elixir
{:ok, client} = FerricStore.embedded(data_dir: "./.ferricstore")
```

[An embedded node](embedded.md) has the details.

**FerricStore, in a container.** This SDK needs FerricStore `~> 0.11.4 or ~> 0.12.0`.
This is the image that the release was tested with:

```bash
docker run --rm \
  -e FERRICSTORE_PROTECTED_MODE=false \
  -e FERRICSTORE_NATIVE_ADVERTISE_HOST=127.0.0.1 \
  -e FERRICSTORE_NATIVE_ADVERTISE_PORT=6388 \
  -p 6388:6388 \
  quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d
```

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")
"PONG" = FerricStore.ping(client)
```

`FERRICSTORE_PROTECTED_MODE=false` lets anybody in who reaches the port. That is for
your own machine only; see [Sign in](configuration.md#sign-in).

Everything below is the same for both servers.

## Put work into a queue

A queue holds jobs until a worker has done them. The job is on disk before `enqueue/3`
returns.

```elixir
queue = FerricStore.Queue.new(client, "email")

"OK" = FerricStore.Queue.enqueue(queue, "mail-1001", payload: "to order 1001")
```

The id says what the job is. A second job with the same id is refused, so a double click
sends one e-mail.

## Let a worker do it

```elixir
["OK"] =
  FerricStore.Queue.run_once(queue, fn job ->
    MyApp.Mailer.deliver(job["payload"])
  end)
```

`run_once/3` takes what is there, runs the function on it and marks it done: right for a
script. An application puts a worker that never stops under its supervisor:

```elixir
children = [
  {FerricStore.Queue.Worker,
   queue: queue,
   handler: fn job -> MyApp.Mailer.deliver(job["payload"]) end,
   concurrency: 8}
]

Supervisor.start_link(children, strategy: :one_for_one)
```

If the machine loses power while an e-mail is being sent, another worker takes the job
after 30 seconds. [Queues and workers](queues.md) goes on from here.

## Work that has steps

An order is paid, packed and shipped. A workflow remembers which step was reached, and
what each step returned.

```elixir
workflow = FerricStore.Workflow.new(client, "order", initial_state: "placed")

"OK" = FerricStore.Workflow.start(workflow, "order-1001", payload: "3 books")

[job] = FerricStore.Workflow.claim(workflow, "placed")

{job, charge_id} =
  FerricStore.Workflow.step(workflow, job,
    name: "charge",
    to_state: "paid",
    run: fn ->
      MyApp.Payments.charge(job["id"], idempotency_key: job["id"] <> ":charge")
    end
  )

"OK" =
  FerricStore.Workflow.complete(workflow, job["id"],
    partition_key: job["partition_key"],
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"],
    result: charge_id
  )
```

If the worker dies after the step, the next one gets the stored `charge_id` back and does
not charge the card again. If it dies *during* the step, the function runs a second time;
the `idempotency_key` lets the payment provider see that it is the same charge.

[Workflows and states](workflow.md) goes on from here.

## See what happened

```elixir
%{"state" => "completed", "result" => _charge_id} =
  FerricStore.Flow.get(client, "order-1001", payload: true)

history = FerricStore.Flow.history(client, "order-1001")
for {_event_id, event} <- history, do: event["event"]
# ["created", "claimed", "step_continued", "step_continued", "completed"]
```

## Go on

  * [Concepts](concepts.md) - the ten words that the rest of the documentation uses.
  * [Retries and errors](retries.md) - what to do when work fails.
  * [Use cases](use-cases.md) - payments, imports, model calls, whole programs.
  * [Production](production.md) - before you go live.
