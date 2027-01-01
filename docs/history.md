# History, rewinding and forks

Everything that happened to a Flow is kept with it: who claimed it, when it was retried and why, when it
moved. Read it to find out why an order took four hours; go back to a point in it to run a Flow again; or
copy a Flow from there to try something else.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

mails = FerricStore.Workflow.new(client, "mail", worker: "mailer-1")
"OK" = FerricStore.Workflow.start(mails, "mail-1")

[job] = FerricStore.Workflow.claim(mails, "queued")

"OK" =
  FerricStore.Workflow.retry(mails, "mail-1",
    partition_key: job["partition_key"],
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"],
    error: "503 from the mail server"
  )

for {_event_id, event} <- FerricStore.Flow.history(client, "mail-1", values: true) do
  at = event["at"] |> String.to_integer() |> DateTime.from_unix!(:millisecond)
  IO.puts("#{at} #{event["event"]} #{event["error"]}")
end

# 2026-12-25 09:12:01.480Z created
# 2026-12-25 09:12:01.502Z claimed
# 2026-12-25 09:12:01.530Z retry 503 from the mail server
```

It is for people and for tools. Your handlers do not need it: what they need is in the job.

## Read a part of it

| Option | |
| --- | --- |
| `count: 20`, `rev: true` | the newest 20, the newest first |
| `event: "retry"` | one kind of event |
| `worker: "mailer-1"` | what one worker did |
| `from_ms:`, `to_ms:` | between two times |
| `from_event:`, `to_event:` | between two events |
| `values: true` | with payload, result and error of each event |

Every event is `{event_id, fields}`, and **every field is text**, numbers and times as well. The kinds of
events are listed at `FerricStore.Flow.history/3`.

For pages of chosen fields, ask with a query: `FROM events`, see [Queries](queries.md#the-events-of-one-flow).

A Flow keeps its last 100,000 events, unless you give it a `:history_max_events`. The history goes away together
with the Flow, 7 days after its end unless you say otherwise.

## Rewind: run it again from an earlier point

The Flow failed because of a bug, and the bug is gone. Put the Flow back to where it was before:

```elixir
"OK" = FerricStore.Flow.create(client, "invoice-7", type: "invoice", payload: "order 1001")
[job] = FerricStore.Flow.claim_due(client, "invoice", worker: "w1")

"OK" =
  FerricStore.Flow.fail(client, "invoice-7",
    partition_key: job["partition_key"],
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"],
    error: "no such font"
  )

[{created, _event} | _later] = FerricStore.Flow.history(client, "invoice-7")

{:ok, "OK"} =
  FerricStore.SDK.Flow.rewind(client, %{
    id: "invoice-7",
    to_event: created,
    expect_state: "failed",
    reason: "font installed"
  })

%{"state" => "queued"} = FerricStore.Flow.get(client, "invoice-7")
```

It gets the state and the payload that it had at that event. The history stays, and gains a `rewound` event.
What was done outside is not undone: if the step sent an e-mail, it sends it again. A Flow that a worker holds
cannot be rewound, and neither can one that has children or a parent.

## Fork: try it another way, and compare

Would the other prompt have given a better answer? Copy the Flow from the point where the question came in, and
let each copy take another way. The Flow itself is left alone, and no worker of your real work ever sees the
copies.

```elixir
alias FerricStore.Flow.Fork

"OK" = FerricStore.Flow.create(client, "chat-1", type: "chat", payload: "Where is my order?")
[{asked, _event} | _later] = FerricStore.Flow.history(client, "chat-1")

for arm <- ["short", "friendly"] do
  {:ok, _fork} =
    Fork.fork(client, "chat-1", to_event: asked, group: "tone", arm: arm, count: 3)
end

# One worker for each way. It names the type of the original, the group and the arm.
for arm <- ["short", "friendly"],
    job <-
      FerricStore.Flow.claim_due(client, "chat",
        worker: "try-" <> arm,
        fork_group: "tone",
        fork_arm: arm,
        limit: 3,
        include_record: true
      ) do
  "OK" =
    FerricStore.Flow.complete(client, job["id"],
      partition_key: job["partition_key"],
      lease_token: job["lease_token"],
      fencing_token: job["fencing_token"],
      result: arm <> " answer to: " <> job["payload"]
    )
end

{:ok, %{arms: arms}} = Fork.get(client, "tone")
%{"completed" => 3} = arms["short"].counts
```

A *group* is one experiment, an *arm* one of the ways that it tries. The copies go away after 7 days, or give them
a `:ttl_ms`. `FerricStore.Flow.Fork` has the rest.

## Archive finished Flows in S3

On `ferricstore2` `v0.2.18` or newer started with an S3 archive (`FERRICSTORE_ARCHIVE_URL` and
`FERRICSTORE_ARCHIVE_CLASSES`), set `:archive` on a type's policy (`archive: "audit"`, or
`archive: nil` / `:none` to clear) to keep finished Flows in S3 once their retention ends.
`FerricStore.Flow.get/3` never falls back to S3; use `FerricStore.Flow.Archive` (or the
short-style helpers `archive_status/2`, `archive_get/3`, `archive_list/3`, `archive_stream/3`,
`archive_restore/3`, `archive_erase/3` on `FerricStore.Flow`) to inspect, page, stream, restore,
or permanently erase archived Flows:

```elixir
alias FerricStore.Flow.Archive

%FerricStore.Flow.PolicySnapshot{archive: "audit"} =
  FerricStore.Flow.policy_set(client, "invoice", archive: "audit")

{:ok, status} = Archive.status(client, objects: false)
{:ok, archived} = Archive.get(client, "invoice-7", partition_key: "acme", history: 5)
{:ok, page} = Archive.list(client, "invoice", partition_key: "acme", limit: 100)
entries = client |> Archive.stream("invoice", partition_key: "acme") |> Enum.to_list()
{:ok, restored} = Archive.restore(client, "invoice-7", partition_key: "acme")
{:ok, erased} = Archive.erase(client, "invoice-7", partition_key: "acme")

_summary =
  {status.configured, archived, length(page.flows), length(entries), restored["state"],
   erased.flows}
```

`Archive.get/3` returns `{:ok, nil}` only when no pack holds the Flow and never converts errors
into `nil`. `Archive.stream/3` pages until `cursor == nil` (including across empty pages) and
deduplicates `{partition_key, id, version}`. Inspect restore failures with
`Archive.classify_restore_error/1`. `Archive.erase/3` defaults `:timeout` to `60_000` ms and never
treats errors or timeouts as done—retry with the same arguments until it returns `{:ok, result}`.
