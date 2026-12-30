# Production

What to settle before real work depends on it: how the parts are laid out, how a deploy does not lose
time, what to watch, and what to do when the server is busy.

```elixir
{:ok, client} =
  FerricStore.start_link(url: "ferric://127.0.0.1:6388", client_name: "mailer-1")

emails = FerricStore.Queue.new(client, "email", lease_ms: 60_000)

{:ok, worker} =
  FerricStore.Queue.Worker.start_link(
    queue: emails,
    handler: fn job -> MyApp.Mailer.deliver(job["payload"]) end,
    concurrency: 8,
    claim_opts: [block_ms: 5_000]
  )

# Before a deploy: finish what runs, hand back the rest.
{:ok, %{released: _released, timed_out: false}} =
  FerricStore.Queue.Worker.drain(worker, timeout: 25_000, reason: "deploy")
```

## A checklist

  * The producers and the workers are separate services, or at least separate supervisors.
  * One client for each application, under its supervisor. Not one for each request.
    Workers share it over native TCP (`ferric://`/`ferrics://`) and HTTP/2; over HTTP/1.1
    (`http2: false`, default 1 concurrent request per connection), give blocking workers
    `max_connections` above 1, `http2: true`, or a dedicated client.
  * The connection uses `ferrics://` or `https://`, and a user of its own or a scoped
    [temporary login](configuration.md#temporary-logins); see [Sign in](configuration.md#sign-in).
    Workers signed in with renewable temporary logins renew them automatically until
    `max_expires_at_ms`, then drain held Flows cleanly and invoke `:on_login_expiring`
    before stopping.
  * The lease says how soon others take over from a worker that died; see [Size the lease](queues.md#size-the-lease).
  * Every handler can run twice; see [Safe to repeat](retries.md#safe-to-repeat). [The checker](check.md) runs in
    your CI, and somebody looked at what it recommends.
  * Every type has a retry policy that somebody chose, and a state for what a person must look at.
  * The platform gives the workers time to stop: more than their `:drain_timeout`.
  * Somebody is told when work waits too long, or fails.
  * The data directory of the server is backed up, and somebody has restored it once.

## Producers and workers

```text
web application, cron, serverless  ->  server  ->  worker service
        makes Flows                               does the work
```

A web request makes the Flow and returns. The worker runs somewhere that lives long, not inside a request.
The two share nothing but the name of the type and the form of the payload.

**Jobs outlive a deploy.** When the new workers start, jobs of the old version still wait. So a worker must
understand the payloads that the version before it wrote.

## Stop without losing time

A worker that is killed loses no work: its leases end, and others take over. But that takes as long as the
lease, and the killed handlers have worked for nothing. So a worker that its supervisor stops *drains*:

  * It claims no more.
  * Handlers that run may go on for up to `:drain_timeout`, 25 seconds unless given. Then they are stopped.
  * Jobs whose handler has not started, or was stopped, go back at once with no attempt spent via `FLOW.RELEASE`.

Give the platform's own stop timeout more than that: Kubernetes calls it `terminationGracePeriodSeconds`, and
waits 30 seconds unless told otherwise. A worker that waits with `:block_ms` may need as much longer.

**A `Supervisor` stops its children one after another.** With several workers whose handlers are slow, tell all of
them at once in `prep_stop`, which runs before the supervision tree goes down:

```elixir
def prep_stop(state) do
  MyApp.Workers
  |> Supervisor.which_children()
  |> Enum.map(fn {_id, worker, _type, [module]} ->
    Task.async(fn -> module.drain(worker, timeout: 25_000, reason: "deploy") end)
  end)
  |> Task.await_many(40_000)

  state
end
```

`MyApp.Workers` is the supervisor that holds the `FerricStore.Queue.Worker` and
`FerricStore.Workflow.Worker` processes. `drain/2` is also for stopping work without stopping the worker, and its
`:reason` is kept in the history.

A drained worker stays alive and idle until its supervisor stops it. A Flow that was released more than 100
times without moving on is treated as a retry from then on; `:max_releases` in its policy changes that.

## When the server is busy

A server that has too much to do, or whose memory or disk is nearly full, refuses new Flows and says so. It
goes on with everything that finishes the ones it has. The client waits as long as the server asks and tries once
more. If the server is still busy, you get the error `{:retry_failed, first, last}` with the reason of each try.
Nothing was done then. Treat it as a sign to slow down, not as a failure:

```elixir
defmodule MyApp.Producer do
  def enqueue(queue, id, payload, tries \\ 5) do
    case FerricStore.Queue.enqueue(queue, id, payload: payload, idempotent: true) do
      "OK" ->
        :ok

      {:error, %FerricStore.Error{raw: {:retry_failed, _first, {:busy, _details}}}} when tries > 0 ->
        # Longer each time: 1, 2, 4, 8 and 16 seconds.
        Process.sleep(1_000 * 2 ** (5 - tries))
        enqueue(queue, id, payload, tries - 1)

      {:error, error} ->
        {:error, error}
    end
  end
end

emails = FerricStore.Queue.new(client, "newsletter")
:ok = MyApp.Producer.enqueue(emails, "news-1", "ann@example.com")
```

Call it from a process that may wait, not from a web request; there, say that you are busy too.

For many jobs at once use `enqueue_many`, some hundred at a time: one request in place of hundreds. Do not start
a process for each job without a limit; the client refuses with `:connection_backpressure` when more than 256
requests wait on a connection.

## What to watch

**How long work waits.** This one number tells of dead workers, of too few of them, and of a type that nobody
claims. ferricstore2 reports it on its metrics page as `ferricstore_oldest_due_age_seconds`. Set
`FERRICSTORE_HEALTH_PORT` on the server, and `GET /metrics` on that port answers in the text that Prometheus reads.
Others from the same page: `ferricstore_ready`, `ferricstore_short_of` (`1` while new Flows are refused),
`ferricstore_busy_refusals_total` and `ferricstore_backup_failing`.

**How many wait, run and have failed**, for one type. From the application:

```elixir
emails = FerricStore.Queue.new(client, "digest")
"OK" = FerricStore.Queue.enqueue(emails, "digest-1")

{:ok, counts} = FerricStore.SDK.Flow.info(client, %{type: "digest"})
%{waiting: counts["queued"], running: counts["running"], failed: counts["failed"]}
```

This counts the Flows without a partition; for the others add `partition_key:`.

**What your handlers do.** The SDK sends no telemetry events of its own. Measure in the handler:

```elixir
def measured(name, handler) do
  fn job ->
    :telemetry.span([:my_app, :job], %{type: name, attempts: job["attempts"]}, fn ->
      result = handler.(job)
      {result, %{type: name}}
    end)
  end
end
```

Watch the log for `lost the lease`: a worker could not reach the server for the time of a lease, and its jobs may be done twice.

**What gave up.** Let Flows that ran out of attempts go to a state with a name, such as `"needs_help"`
(`:exhausted_to`, see [Retries](retries.md)), and look at it every day.

**What got stuck.** `FerricStore.Flow.stuck/3` lists Flows whose lease ended long ago and that nobody took over.

## Is it healthy?

```elixir
healthy? = FerricStore.SDK.ping(client, "PONG", timeout: 1_000) == {:ok, "PONG"}
```

Use it to say whether *this* machine can do its work, and not to restart it: a server that is away for a minute does
not get better when all your applications restart. The client connects again by itself.

## Partitions and speed

The server spreads Flows over shards by their partition, or by their id when they have none. Work of one partition is
all on one shard. So do not put everything into one partition, unless it must be done in order. A partition for
each customer or each order is good; one named `"all"` is not.

## Versions

Upgrade `ferricstore2` first, then the SDK. `FerricStore.server_version_requirement/0` returns the `ferricstore2` versions that this SDK is
made for.
