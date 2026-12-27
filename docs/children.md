# Children: split work up and wait for it

One Flow starts others and goes on when they are done: a parcel for each warehouse, a chapter for
each translator, a question that three models answer at the same time.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

books = FerricStore.Workflow.new(client, "book", initial_state: "split")
"OK" = FerricStore.Workflow.start(books, "book-1", payload: "one;two")

# Split: one Flow for each chapter, and wait for all of them.
[job] = FerricStore.Workflow.claim(books, "split")

chapters =
  for {text, number} <- job["payload"] |> String.split(";") |> Enum.with_index(1) do
    %{id: "book-1:ch-#{number}", type: "chapter", payload: text}
  end

"OK" =
  FerricStore.Workflow.wait_for_children(books, job, chapters,
    wait_state: "translating",
    success: "bind",
    failure: "needs_help"
  )

# The translators. They need not know that there is a book.
for chapter <-
      FerricStore.Flow.claim_due(client, "chapter",
        worker: "translator-1",
        partition_key: :any,
        limit: 10,
        include_record: true
      ) do
  "OK" =
    FerricStore.Flow.complete(client, chapter["id"],
      partition_key: chapter["partition_key"],
      lease_token: chapter["lease_token"],
      fencing_token: chapter["fencing_token"],
      result: String.upcase(chapter["payload"])
    )
end

# Bind: the server moved the book here when the last chapter was done.
[job] = FerricStore.Workflow.claim(books, "bind")
group = FerricStore.Workflow.child_results(books, job)

["ONE", "TWO"] = Enum.map(group.children, & &1.result)
```

While the book waits it holds no worker and no lease. The children and the wait are one write: either
all of it happens or none, so a crash leaves no orphans.

With `FerricStore.Workflow.Worker` a handler returns the same:

```elixir
books = FerricStore.Workflow.new(client, "leaflet", initial_state: "split")

handlers = %{
  "split" => fn job ->
    children = for n <- 1..2, do: %{id: "#{job["id"]}:page-#{n}", type: "page"}

    {:wait_for_children, children,
     wait_state: "printing", success: "fold", failure: "give_up"}
  end,
  "fold" => fn _job -> :complete end,
  "give_up" => fn _job -> {:fail, "a page was not printed"} end
}

{:ok, _worker} =
  FerricStore.Workflow.Worker.start_link(workflow: books, handlers: handlers)
```

> #### Workers of the children need the partition {: .info}
>
> The children go into the partition of the parent. So the workers of the children claim with
> `partition_key: :any`, or with the partition of the parent. A child that names another partition is
> usually refused with `CROSSSLOT`, because the server keeps a family in one place.

## When does the parent go on?

| `:wait` | `:on_child_failed` | The parent goes to `:success` | … and to `:failure` |
| --- | --- | --- | --- |
| `:all` | `:fail_parent` | when all children are completed | as soon as one fails |
| `:all` | `:ignore` | when all have ended, failed ones too | never |
| `:any` | `:fail_parent` | as soon as one is completed | as soon as one fails before that |
| `:any` | `:ignore` | as soon as one is completed | when none was |

The first row is what you get unless you ask for something else. Choose names for the states that
say what happens there, and let no worker claim the `:wait_state`.

For "ask three models, take the first answer" use the last row:

```elixir
questions = FerricStore.Workflow.new(client, "question", initial_state: "asked")
"OK" = FerricStore.Workflow.start(questions, "q-1", payload: "Why is the sky blue?")

[job] = FerricStore.Workflow.claim(questions, "asked")

children =
  for model <- ["small", "medium", "large"],
      do: %{id: "q-1:" <> model, type: "model_call", payload: job["payload"]}

"OK" =
  FerricStore.Workflow.wait_for_children(questions, job, children,
    wait: :any,
    on_child_failed: :ignore,
    wait_state: "waiting",
    success: "answered",
    failure: "no_answer"
  )
```

## Read the results

`FerricStore.Workflow.child_results/3` returns every child with its `:status`, `:result` and `:error`,
sorted by id. When a failed child is allowed, look at the status first.

## More than one round

A Flow that splits up a second time gives the second group a name, `group_id: "proofreading"`, here
and in `child_results/3`. Without a name a group is called `"default"`.

## When the parent ends first

A parent that is cancelled, or that runs past its `:max_active_ms`, takes its children with it.
`on_parent_closed: :abandon_children` lets them go on.

## Many children

One call can start thousands. If nobody waits for them, they need not be children at all:
`FerricStore.Flow.create_many/3` starts up to 100,000 Flows at once, and `:parent_flow_id` notes where
they came from. List a family with `FerricStore.Flow.by_parent/3` and `FerricStore.Flow.by_root/3`.

Waiting for children needs ferricstore2, or FerricStore 0.11.19 and newer.
