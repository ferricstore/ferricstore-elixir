# FerricStore Elixir SDK

Official Elixir client SDK for the Rust **`ferricstore2`** workflow server (`~> 0.2.17`, tested against `v0.2.18`).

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
paid for twice, and for work that waits for a person or a timer without holding a process.

## Install

```elixir
def deps do
  [
    {:ferricstore_sdk, "~> 0.25.0"}
  ]
end
```

You need Elixir 1.20 or newer and the Rust **`ferricstore2`** workflow server (`~> 0.2.17`).

Download `ferricstore2` from the [releases](https://github.com/ferricstore/ferricstore2/releases) (Linux and macOS, x64 and arm64):

```bash
VERSION=0.2.18 PLATFORM=darwin-arm64  # or darwin-x64, linux-x64, linux-arm64
curl -L https://github.com/ferricstore/ferricstore2/releases/download/v$VERSION/ferricstore2-v$VERSION-$PLATFORM.tar.gz | tar -xz
export FERRICSTORE_BINARY=$PWD/ferricstore2-v$VERSION-$PLATFORM/ferricstore2
```

Run it inside your application with `FerricStore.embedded/1` (see [An embedded node](docs/embedded.md)):

```elixir
{:ok, client} = FerricStore.embedded(data_dir: "./.ferricstore")
```

Or run `ferricstore2` as a standalone server and connect over native TCP (`ferric://` / `ferrics://`) or HTTPS (`https://`):

```bash
"$FERRICSTORE_BINARY" --data-dir ./.ferricstore --host 127.0.0.1 --port 6388
```

That binds to loopback on your own machine. For production deployments, enable TLS and configure ACL users or short-lived [temporary logins](docs/configuration.md#temporary-logins) (which workers renew automatically until their `MAX` ceiling).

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
| what to store, finding it again, and S3 archive | [Data](docs/data.md), [Queries](docs/queries.md), [History](docs/history.md) |
| how many at once, how much money, who must agree | [Limits, budgets and approvals](docs/governance.md) |
| legacy key-value API compatibility notes | [Key-value stores](docs/key-value.md) |
| whole programs | [Use cases](docs/use-cases.md), [Web applications](docs/web.md) |
| addresses, TLS, passwords, timeouts | [Transports and configuration](docs/configuration.md) |
| going live | [Production](docs/production.md), [Testing](docs/testing.md), [Troubleshooting](docs/troubleshooting.md) |

All guides are in the [index](docs/index.md).

## Versions

SDK `0.25.0` requires `ferricstore2` `~> 0.2.17`, and is tested against `ferricstore2` `v0.2.18` over both native TCP and authenticated TLS HTTP/1.1. Preferred states (`:prefer_states`), worker heartbeat/pools (`:worker_pool`, `FerricStore.Flow.Workers`), and S3 Flow archive (`FerricStore.Flow.Archive`) require `ferricstore2` `v0.2.18` or newer.

The SDK is a public beta: functions may change before `1.0`. The [changelog](CHANGELOG.md) lists what does.

## Work on the SDK

```bash
mix deps.get
mix test --exclude integration
```

[Development](docs/development.md) has the other checks, and the tests against `ferricstore2`. The licence is Apache-2.0.
