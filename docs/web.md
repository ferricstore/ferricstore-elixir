# Web applications and serverless

How to start work from a web request: one client for the application, a function that puts the work into a queue, and the
worker somewhere else.

```elixir
defmodule MyApp.Ferric do
  use Agent

  def start_link(opts) do
    Agent.start_link(
      fn ->
        {:ok, client} = FerricStore.start_link(opts)
        client
      end,
      name: __MODULE__,
      timeout: 60_000
    )
  end

  def client, do: Agent.get(__MODULE__, & &1)
end

{:ok, _agent} = MyApp.Ferric.start_link(url: "ferric://127.0.0.1:6388")
"PONG" = FerricStore.ping(MyApp.Ferric.client())
```

Functions of the SDK take the pid of the client, not a name. This module gives it one. The client is linked to the
agent: if it ends, the agent ends with it, and the supervisor starts both again.

## In the supervision tree

```elixir
defmodule MyApp.Application do
  use Application

  @impl true
  def start(_type, _args) do
    children = [
      {MyApp.Ferric, url: System.get_env("FERRICSTORE_URL", "ferric://127.0.0.1:6388")}
    ]

    Supervisor.start_link(children, strategy: :rest_for_one, name: MyApp.Supervisor)
  end
end
```

Put `MyApp.Ferric` before everything that uses it, such as the endpoint of Phoenix. With `:rest_for_one` those start again when it does,
and ask for the new client.

If the server is away when the application starts, `start_link` fails and so does the application. After that the client
connects again by itself.

## In a controller

Keep the queue out of the controller. A module of your own says what the application can do:

```elixir
defmodule MyApp.Signup do
  def welcome(user) do
    queue = FerricStore.Queue.new(MyApp.Ferric.client(), "welcome_mail", codec: FerricStore.Codec.JSON)

    case FerricStore.Queue.enqueue(queue, "welcome:" <> user.id,
           payload: %{email: user.email},
           idempotent: true
         ) do
      "OK" -> :ok
      {:error, error} -> {:error, error}
    end
  end
end
```

`FerricStore.Queue.new/3` does not talk to the server. Make the queue where you need it.

The controller calls it and answers:

```text
def create(conn, params) do
  with {:ok, user} <- MyApp.Accounts.register(params),
       :ok <- MyApp.Signup.welcome(user) do
    conn |> put_status(:accepted) |> json(%{id: user.id})
  end
end
```

The id of the job comes from what it is about. When somebody presses the button twice, the second job finds the first, and
one mail goes out. Do not do the work itself in the request, and do not start a worker there.

> #### The database and the queue are two systems {: .info}
>
> If the transaction of your database is rolled back after the job was made, there is a job without a user. Make the job after
> the commit. If the application may die between the two, let a job that runs every few minutes look for users without a mail; the same id
> makes that harmless.

## Tell the browser how it goes

The Flow is the progress. Ask for it by its id:

```elixir
def progress(client, id) do
  case FerricStore.Flow.get(client, id, payload: false) do
    nil -> :not_found
    %{"state" => "completed"} -> :done
    %{"state" => "failed"} -> :failed
    %{"state" => state} -> {:working, state}
  end
end
```

## Run the worker

In the same release, under a supervisor that only some machines start, or as a release of its own:

```elixir
defmodule MyApp.Workers do
  use Supervisor

  def start_link(opts), do: Supervisor.start_link(__MODULE__, opts, name: __MODULE__)

  @impl true
  def init(_opts) do
    queue = FerricStore.Queue.new(MyApp.Ferric.client(), "welcome_mail", codec: FerricStore.Codec.JSON)

    children = [
      {FerricStore.Queue.Worker,
       queue: queue,
       handler: fn job -> MyApp.Mailer.deliver(job["payload"]["email"]) end,
       concurrency: 8}
    ]

    Supervisor.init(children, strategy: :one_for_one)
  end
end
```

This worker shares the client of the web application, and asks for work every 50 milliseconds. To let it wait at the server in
place of that, add `claim_opts: [block_ms: 5_000]` — over native TCP (`ferric://`/`ferrics://`) or HTTP/2 it can share the same
client, while over HTTP/1.1 (`http2: false`, default 1 concurrent request per connection) raise `:max_connections`, enable
`http2: true`, or use a dedicated client; see [Queues](queues.md#wait-for-work-without-asking-again-and-again).

When the application stops, it finishes what runs and hands back the rest; see [Production](production.md#stop-without-losing-time).

## Serverless

A function that lives for one request makes the job and ends. Workers need something that keeps running.

Where only HTTPS leaves the platform, use the HTTP transport. It has no session to set up beforehand:

```elixir
defmodule MyApp.Lambda do
  def handle(event) do
    {:ok, client} =
      FerricStore.start_link(
        url: System.fetch_env!("FERRICSTORE_URL"),
        username: "uploader",
        password: System.fetch_env!("FERRICSTORE_PASSWORD")
      )

    queue = FerricStore.Queue.new(client, "upload")
    result = FerricStore.Queue.enqueue(queue, event["id"], payload: event["file"], idempotent: true)

    FerricStore.close(client)
    result
  end
end
```

If the platform keeps the process between requests, keep the client too.
