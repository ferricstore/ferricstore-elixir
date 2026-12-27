# FerricStore Elixir SDK

Background work that survives a crash. Put a job into a queue, or an order into a workflow, and the server keeps it on disk until it is done: if a worker
dies in the middle, another one goes on.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

queue = FerricStore.Queue.new(client, "email")

# In the web application: on disk before this returns.
"OK" = FerricStore.Queue.enqueue(queue, "welcome-42", payload: "ann@example.com")

# In the worker, on any number of machines.
{:ok, _worker} =
  FerricStore.Queue.Worker.start_link(
    queue: queue,
    handler: fn job -> MyApp.Mailer.deliver(job["payload"]) end,
    concurrency: 8
  )
```

It is used for e-mails and imports, for orders and payments that go through several steps, for calls to language models whose answers must not be
paid for twice, and for work that waits for a person or a timer without holding a process. With the FerricStore server it is also a client for keys,
hashes, lists, locks, rate limits and Pub/Sub.

## Install

```elixir
def deps do
  [
    {:ferricstore_sdk, "~> 0.22.0"}
  ]
end
```

You need Elixir 1.20 or newer, and one of two servers.

**ferricstore2** keeps Flows, the units of work. It is one program, and `FerricStore.embedded/1` starts and stops it for you.
Download it from the [releases](https://github.com/ferricstore/ferricstore2/releases) and say where it is; see
[An embedded node](docs/embedded.md).

```bash
export FERRICSTORE_BINARY=/opt/ferricstore2/ferricstore2
```

```elixir
{:ok, client} = FerricStore.embedded(data_dir: "./.ferricstore")
```

**FerricStore** has Flows and key-value data, and runs on its own:

```bash
docker run --rm \
  -e FERRICSTORE_PROTECTED_MODE=false \
  -e FERRICSTORE_NATIVE_ADVERTISE_HOST=127.0.0.1 \
  -e FERRICSTORE_NATIVE_ADVERTISE_PORT=6388 \
  -p 6388:6388 \
  quay.io/ferricstore/ferricstore:0.12.19@sha256:91364b8a9f1e20fc530154068c9a0dedbf11b2d134b92692b258feeb784eff7d
```

That is for your own machine: it lets in everybody who reaches the port. See [Sign in](docs/configuration.md#sign-in).

## Work that has steps

A workflow remembers which step was reached and what each step returned. A step that has finished is not run again after a crash:

```elixir
orders = FerricStore.Workflow.new(client, "order", initial_state: "placed")
"OK" = FerricStore.Workflow.start(orders, "order-1001", payload: "3 books")

[job] = FerricStore.Workflow.claim(orders, "placed")

{_job, _charge_id} =
  FerricStore.Workflow.step(orders, job,
    name: "charge",
    to_state: "paid",
    run: fn ->
      MyApp.Payments.charge(job["id"], idempotency_key: job["id"] <> ":charge")
    end
  )
```

If the worker dies *during* the step, the function runs a second time. So the work itself must be safe to repeat, here by the key that the payment
provider gets. [Retries and errors](docs/retries.md#safe-to-repeat) shows the ways to do that.

## Documentation

Every public module, function and option is described, with an example; read it in your editor, with `h FerricStore.Queue` in `iex`, or on
[HexDocs](https://hexdocs.pm/ferricstore_sdk).

| To learn | Read |
| --- | --- |
| the first ten minutes | [Quickstart](docs/quickstart.md) |
| the words: Flow, state, lease, partition | [Concepts](docs/concepts.md) |
| background jobs | [Queues and workers](docs/queues.md) |
| several steps, waiting | [Workflows](docs/workflow.md), [Children](docs/children.md), [Signals](docs/signals.md), [Schedules](docs/schedules.md) |
| finding mistakes in a workflow before it runs | [Check a workflow](docs/check.md) |
| what happens when work fails | [Retries and errors](docs/retries.md) |
| what to store, and finding it again | [Data](docs/data.md), [Queries](docs/queries.md), [History](docs/history.md) |
| how many at once, how much money, who must agree | [Limits, budgets and approvals](docs/governance.md) |
| keys, locks, caches, Pub/Sub | [Key-value stores](docs/key-value.md) |
| whole programs | [Use cases](docs/use-cases.md), [Web applications](docs/web.md) |
| addresses, TLS, passwords, timeouts | [Transports and configuration](docs/configuration.md) |
| going live | [Production](docs/production.md), [Testing](docs/testing.md), [Troubleshooting](docs/troubleshooting.md) |

All guides are in the [index](docs/index.md).

## Versions

SDK `0.22.0` requires FerricStore `~> 0.11.4 or ~> 0.12.0`, and is tested with 0.11.4 and 0.12.19. Handing work back without an attempt, and draining a worker,
need ferricstore2 0.2.11 or newer. Functions that need a newer server say so.

The SDK is a public beta: functions may change before `1.0`. The [changelog](CHANGELOG.md) lists what does.

## Work on the SDK

```bash
mix deps.get
mix test --exclude integration
```

[Development](docs/development.md) has the other checks, and the tests against real servers. The licence is Apache-2.0.
