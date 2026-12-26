# Testing your application

How to test code that uses the SDK: handlers without a server, and the rest against a real one that starts in a moment.

```elixir
{:ok, client} = FerricStore.embedded(data_dir: "./.ferricstore")

queue = FerricStore.Queue.new(client, "receipt")
"OK" = FerricStore.Queue.enqueue(queue, "receipt-1", payload: "ann@example.com")

["OK"] = FerricStore.Queue.run_once(queue, fn job -> MyApp.Mailer.deliver(job["payload"]) end)

%{"state" => "completed"} = FerricStore.Flow.get(client, "receipt-1")
```

## Handlers are functions

A handler takes a map and returns what shall happen. Test it with a map:

```elixir
defmodule MyApp.Receipts do
  def handle(%{"payload" => address}) do
    case MyApp.Mailer.deliver(address) do
      :ok -> :complete
      {:error, reason} -> {:retry, error: inspect(reason)}
    end
  end
end

:complete = MyApp.Receipts.handle(%{"payload" => "ann@example.com"})
```

Most of your tests can be of this kind. Call the handler twice with the same map too: that is what happens after a crash.

That the states of a workflow fit together is something that no such test shows. Let [the checker](check.md) run with them.

## With a real node

One [embedded node](embedded.md) serves the whole test run. Start it in `test/test_helper.exs`:

```elixir
data_dir = Path.join(System.tmp_dir!(), "my-app-test-#{System.unique_integer([:positive])}")

{:ok, node} = FerricStore.EmbeddedNode.start(data_dir: data_dir)
Application.put_env(:my_app, :ferricstore_url, FerricStore.EmbeddedNode.url(node))

ExUnit.after_suite(fn _result ->
  FerricStore.EmbeddedNode.stop(node)
  File.rm_rf!(data_dir)
end)
```

`FerricStore.EmbeddedNode.start/1` is not linked to the process that calls it, so the node stays when the helper is done. If the test
run is killed, the node ends as well.

Every test gets a client and names of its own, so tests can run at the same time:

```elixir
defmodule MyApp.ReceiptsTest do
  use ExUnit.Case, async: true

  setup do
    url = Application.fetch_env!(:my_app, :ferricstore_url)
    client = start_supervised!({FerricStore, url: url})
    %{queue: FerricStore.Queue.new(client, "receipt-#{System.unique_integer([:positive])}")}
  end

  test "a receipt goes out once", %{queue: queue} do
    assert "OK" = FerricStore.Queue.enqueue(queue, "r-1", payload: "ann@example.com")
    assert {:error, _exists} = FerricStore.Queue.enqueue(queue, "r-1", payload: "ann@example.com")

    assert ["OK"] = FerricStore.Queue.run_once(queue, fn _job -> :sent end)
    assert [] = FerricStore.Queue.run_once(queue, fn _job -> flunk("sent twice") end)
  end
end
```

The id of a Flow is unique in its partition, not in its type. If two tests use the id `"r-1"` at the same time, make the id unique as well,
or give each test a `:partition_key`.

Key-value functions and Pub/Sub need the FerricStore server. In CI that is a container; the
[quickstart](quickstart.md#start-a-server) has the command.

## Move the clock

A retry after an hour need not take an hour. A node with `client_clock: true` believes the `:now_ms` of a call:

```elixir
{:ok, client} = FerricStore.embedded(data_dir: "./.ferricstore-clock", client_clock: true)

"OK" = FerricStore.Flow.create(client, "later-1", type: "later", now_ms: 1_000, run_at_ms: 3_601_000)

[] = FerricStore.Flow.claim_due(client, "later", worker: "t", now_ms: 1_000)
[%{"id" => "later-1"}] = FerricStore.Flow.claim_due(client, "later", worker: "t", now_ms: 3_601_000)
```

Give `:now_ms` to every call of such a test. Never switch this on in production.

## What to test

  * The handler does no harm when it runs twice.
  * A handler that fails leads to where you want it: retried, failed, or in the hands of a person.
  * A job that was claimed and never finished comes back: claim it with `lease_ms: 50`, wait, and claim again.
  * A second `enqueue` with the same id does not make a second job.
