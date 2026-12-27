# An embedded node

Runs the server as a child process of your application: one program, one directory, nothing to
install or look after. Right for development, for tests, and for an application on one
machine that needs durable work.

```elixir
{:ok, client} = FerricStore.embedded(data_dir: "./.ferricstore")

emails = FerricStore.Queue.new(client, "email")
"OK" = FerricStore.Queue.enqueue(emails, "welcome-42", payload: "ann@example.com")

:ok = FerricStore.close(client)

# Started again, the job is still there.
{:ok, client} = FerricStore.embedded(data_dir: "./.ferricstore")
emails = FerricStore.Queue.new(client, "email")

[%{"id" => "welcome-42"}] = FerricStore.Queue.claim(emails)
:ok = FerricStore.close(client)
```

The node is **ferricstore2**, the Rust workflow server. It has everything about Flows: queues,
workflows, queries, history, schedules, children, forks, governance limits, budgets, and approvals.
Like standalone `ferricstore2`, it is workflow-only and does not serve legacy key-value or Pub/Sub
commands.

## Get the program

The package does not contain it. Download it from the
[releases](https://github.com/ferricstore/ferricstore2/releases) (Linux and macOS, x64 and arm64):

```bash
VERSION=0.2.15 PLATFORM=darwin-arm64  # or darwin-x64, linux-x64, linux-arm64
curl -L https://github.com/ferricstore/ferricstore2/releases/download/v$VERSION/ferricstore2-v$VERSION-$PLATFORM.tar.gz | tar -xz
export FERRICSTORE_BINARY=$PWD/ferricstore2-v$VERSION-$PLATFORM/ferricstore2
```

The SDK looks for it in this order:

1. the option `:binary_path`
2. the environment variable `FERRICSTORE_BINARY`
3. `ferricstore2` on the `PATH`

If there is none, starting returns `{:error, {:binary_not_found, message}}`.

## In a supervision tree

`FerricStore.embedded/1` returns an ordinary client. A small module gives it a name, so that the
rest of the application finds it:

```elixir
defmodule MyApp.Store do
  use Agent

  def start_link(opts) do
    Agent.start_link(
      fn ->
        {:ok, client} = FerricStore.embedded(opts)
        client
      end,
      name: __MODULE__,
      timeout: 60_000
    )
  end

  def client, do: Agent.get(__MODULE__, & &1)
end
```

```elixir
children = [
  {MyApp.Store, data_dir: "./.ferricstore"}
]

Supervisor.start_link(children, strategy: :rest_for_one)
```

Put it before the workers that use it. With `:rest_for_one` they start anew when the node does.

## Options

| Option | Unless given | |
| --- | --- | --- |
| `:data_dir` | required | Where the Flows are kept. Made if it is not there. |
| `:binary_path` | see above | The path of the program. |
| `:start_timeout` | `30_000` | Milliseconds the node may take to start. A large directory takes longer. |
| `:stop_timeout` | `10_000` | Milliseconds it may take to stop. Then it is killed, which loses nothing that was answered. |
| `:max_in_flight_bytes` | 64 MiB | Bytes of requests the node holds at a time. Requests above it wait until others are answered. |
| `:client_clock` | `false` | `true` lets a test set the time with `:now_ms`. Never in production. |
| `:node_args` | `[]` | More arguments for the program, such as `["--shards", "2"]`. |

Every other option goes to the client; see [Transports and configuration](configuration.md).

Two arguments are worth knowing. `--max-memory` limits the memory of the node in bytes; without it the
node takes what the machine has, and shares that with your application. `--backup-dir` copies the data
to another disk while the node runs.

## How it starts and stops

The node listens on `127.0.0.1`, on a free port that it picks, so two applications never collide and
nobody outside the machine reaches it.

It stops with `FerricStore.close/1`, and also when your application ends in any other way, `kill -9`
included: it sees that the pipe to its parent has closed. It does not stay behind and keep the
directory locked.

**One directory belongs to one node.** A second one that wants the same directory waits for it, and after
the `:start_timeout` you get `{:error, {:start_timeout, 30_000, program, output}}`. That happens when you start
`iex -S mix` while the application is running. Connect to the running node instead:

```elixir
{:ok, owner} = FerricStore.embedded(data_dir: "./.ferricstore-shared")
address = FerricStore.Embedded.url(owner)

{:ok, second} = FerricStore.start_link(url: address)
"PONG" = FerricStore.ping(second)
```

## One node for several clients

`FerricStore.EmbeddedNode` starts the node alone, without a client. A test suite needs one node and a
client for each test:

```elixir
{:ok, node} = FerricStore.EmbeddedNode.start(data_dir: "./.ferricstore-test")
{:ok, first} = FerricStore.start_link(url: FerricStore.EmbeddedNode.url(node))
{:ok, second} = FerricStore.start_link(url: FerricStore.EmbeddedNode.url(node))

"PONG" = FerricStore.ping(first)
"PONG" = FerricStore.ping(second)

:ok = FerricStore.close(first)
:ok = FerricStore.close(second)
:ok = FerricStore.EmbeddedNode.stop(node)
```

[Testing](testing.md) shows the whole setup.

## When you outgrow it

Move to a server of its own when a second machine needs the same work, or when the work must go on while
your application is deployed. Change `FerricStore.embedded(data_dir: …)` to
`FerricStore.start_link(url: …)`; everything else stays as it is.
