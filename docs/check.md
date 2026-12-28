# Check a workflow

A state name with a typing mistake, a handler that returns `:ok`, a step to a state without a
handler: such mistakes show only when a Flow gets there, and then it stands still or fails for
good. The checker finds them before you run anything:

```bash
mix ferricstore.check
```

It reads your code. It never runs it, needs no server, and does not compile the project. It comes
with `ferricstore_sdk`, so its version is that of your SDK, and it adds no other library.

## An example

This workflow has two mistakes:

```elixir
defmodule MyApp.Orders do
  alias FerricStore.Workflow

  def child_spec(client) do
    orders = Workflow.new(client, "order", initial_state: "charge")
    handlers = %{"charge" => &charge/1, "pack" => &pack/1, "ship" => &ship/1}

    Supervisor.child_spec({Workflow.Worker, workflow: orders, handlers: handlers}, id: __MODULE__)
  end

  defp charge(_job), do: {:transition, "pack"}

  defp pack(_job), do: {:transition, "shipp"}

  defp ship(_job), do: :ok
end
```

The checker says:

```text
order (lib/my_app/orders.ex:5)
  charge -> pack
  pack -> shipp
  shipp  (no handler: nothing here moves it on)
  ship -> failed

lib/my_app/orders.ex:13: error FLOW001: "pack" goes to "shipp", which has no handler
  why: no worker takes a Flow in this state, so it stays there
  fix: write "ship" if that is what you mean, or add a handler for it. If the Flow waits there on purpose, for a signal or another program, add no handler, which would end the wait: write # flow: external above the line

lib/my_app/orders.ex:15: error FLOW007: "ship" returns :ok
  why: that says nothing about what comes next, so the worker fails the Flow for good
  fix: return :complete when the work is done, or {:retry, error: reason} to try again

1 workflow, 2 errors, 0 warnings, 0 recommendations, 0 suppressed, 0 not checked
```

**Read the first part too.** It shows each state and what can follow it. Compare it with what you
want the workflow to do: that a refund is missing is something only you can see.

Give it all the code of your program, and not only the file you changed. A handler or a signal in
a file that it does not see is missing for it.

## What it tells

An **error** can be shown from the code. A **warning** may be right: look at it and decide. When
some of the code cannot be read, an error becomes a warning. A **recommendation** is about work
that is [not safe to run twice](#work-that-may-run-twice). It is advice, and never fails a run.

| Code | It means | What to do |
| --- | --- | --- |
| FLOW001 | A Flow goes to a state without a handler, to one that only the server may put it in, such as `"completed"`, or to an atom, which the server refuses. | Correct the name, add the handler, or return `:complete`. When the state [waits](#states-that-wait), say so. |
| FLOW002 | New Flows start in a state without a handler. Without `initial_state:` that is `"queued"`, also for [children](children.md) and for `FerricStore.Flow.create/3`, which do not know the workflow. | Name the first state, or add the handler. |
| FLOW003 | The Flow goes round for ever: nothing on the way completes or fails it. An error when it never waits, and a warning when it does, because a subscription may be made like this. | Return `:complete` or `{:fail, reason}` at some point. |
| FLOW004 | A warning: no Flow comes to this state, or its handler never runs because it has a name such as `"failed"`, where only the server puts a Flow. | Go to it from another state, or change the name. Keep it as long as older Flows may be in it. |
| FLOW005 | A warning: the name of the next state is computed, so it cannot be checked. | Write the names out, for example with a `case`. |
| FLOW006 | A handler makes an outcome, such as `{:fail, "no card"}`, and does not return it, because more lines follow. Or it returns one after `FerricStore.Workflow.step/3` or `advance/3`, where [it does not count](workflow.md#step). | Make it the last value. After `step/3`, finish the Flow with the job that it gave back. |
| FLOW007 | A handler returns what is no outcome: `:ok`, `{:ok, value}`, `{:error, reason}`, the `nil` of an `if` without `else`, or what `Logger.info/1` gives. Or it completes with a map, and the workflow has no [codec](data.md#codecs) for one. The worker then fails the Flow for good. | Return `:complete` when the work is done, or `{:retry, error: reason}` to try again. |
| FLOW101 | A recommendation: a call that does something each time, such as a `POST`, without an idempotency key. | Send `job["id"] <> ":<state>"` as the key. When the service takes none, reserve an [effect](governance.md#effects). |
| FLOW102 | A recommendation: an idempotency key made with `Ecto.UUID.generate/0`, `:rand`, `DateTime.utc_now/0` or the like. A second run sends another key, so the call counts as a new one. | Make it from `job["id"]`, so that a second run sends the same key. |
| FLOW103 | A recommendation: a change of a number by an amount, such as `inc: [amount: -1]` of Ecto or `x = x + 1` in SQL. For an `INSERT` without a conflict clause in SQL it is a question: a unique constraint may protect it, and the checker does not see your tables. | [Save a key](#a-change-in-a-database) in the same transaction as the change. |
| FLOW000 | A warning: a `# flow:` comment that does nothing. | Write it as shown below. |

It follows what a handler returns through `case`, `with`, `if`, `cond`, `try` and functions of your
own, and it knows `step/3`, `advance/3`, `wait_for_children/4`, signals, and `exhausted_to:` of a
retry policy. Handlers may be `fn`, `&name/1`, or made by a function, and the map with them may be
put together from parts. Names of states may be module attributes, or come from a function that
returns text.

## Work that may run twice

A worker can stop after a handler charged a card and before the Flow moved on. The handler then
runs again. FLOW101, FLOW102 and FLOW103 show places where the second run does the work again.

The key is what makes the second run harmless, so it has to be right for the place:

  * **The same on each run.** `job["id"]` and the name of the state are. The attempts, the time
    and the fencing token are not.
  * **Another one for each piece of work.** Two calls in one state need two keys. In a loop, add
    the id of the item.
  * **With the round, when a Flow comes to a state again on purpose**, such as each month. Count
    the rounds in a [value](data.md#named-values) of the Flow, and add it to the key. Without it,
    the second month is taken for a repeat and is not billed.
  * **With `job["partition_key"]`, when you use partitions.** Two of them can have a Flow with the
    same id.

The `fix:` line says which of these count at that place.

### A change in a database

Save the key in the same transaction as the change, in a column where it is unique. Make the
change only when the key was new:

```elixir
defmodule MyApp.Packing do
  @moduledoc """
  Takes a cup from the stock once for each order, however often its handler runs. The table
  "done" has one column, "key", which is unique.
  """

  alias FerricStore.Workflow

  def child_spec(client) do
    packing = Workflow.new(client, "packing", initial_state: "pack")
    handlers = %{"pack" => &pack/1}

    Supervisor.child_spec({Workflow.Worker, workflow: packing, handlers: handlers}, id: __MODULE__)
  end

  def pack(job) do
    {:ok, _taken} =
      MyApp.Repo.transaction(fn ->
        if new?(job["id"] <> ":pack") do
          MyApp.Repo.update_all(MyApp.Stock.of("cup"), inc: [amount: -1])
        end
      end)

    :complete
  rescue
    error -> {:retry, error: Exception.message(error)}
  end

  # An earlier run has saved the key when no row was added.
  defp new?(key) do
    {added, _rows} = MyApp.Repo.insert_all("done", [[key: key]], on_conflict: :nothing)
    added == 1
  end
end
```

Two transactions would not do: a worker that stops between them has saved the key and not made the
change, or the other way round. The `rescue` is there because an exception fails the Flow for good,
and a database that is away for a moment is no reason for that.

### What it knows

**Calls.** The list is short, so that you can trust what is on it: `POST` and `PATCH` with Req,
HTTPoison, Tesla, Finch, `:httpc` and hackney; what Stripe's library creates; mail with a mailer
of Swoosh or Bamboo, gen_smtp, Amazon SES with ExAws, and Resend; messages and calls with ExTwilio;
`Slack.Web.Chat.post_message`. When a function that it cannot look into makes the request or its
options, it says nothing: that function may set the key. A module with `use Tesla` is not known.

**Changes in a database** with an `Ecto.Repo` and `Ecto.Multi`: `inc:` and `push:` of an update, and
a changeset that is made from the old value, such as `change(stock, amount: stock.amount - 1)`. An
insert with Ecto is not told, because most tables have a constraint for it. **SQL** is read when it
is written out in the call or in a module attribute, for `Repo.query`, `Ecto.Adapters.SQL`, Postgrex
and MyXQL. Text that is made while the program runs is not read.

It says nothing about calls in a function that calls `effect_reserve/3`, because they are there to
be made once. What `step/3` runs is checked as well: its result is stored after it ran, and a
worker can stop in between.

## States that wait

A Flow that [waits for a person or another system](signals.md) is in a state without a handler, and
that is right. When the signal that moves it on is in the code, the checker sees it. When another
program sends it, say so in the line above:

```elixir
transfer = FerricStore.Workflow.new(client, "transfer", initial_state: "ask")

handlers = %{
  "ask" => fn _job ->
    # flow: external
    {:transition, "waiting_for_bank"}
  end
}

{:ok, _worker} = FerricStore.Workflow.Worker.start_link(workflow: transfer, handlers: handlers)
```

Do not add a handler to such a state to silence the message. A worker would take the Flow at once,
and nobody would be waited for. `--external waiting_for_bank` does the same as the comment, for one
run.

A wait [with a time limit](signals.md#wait-but-not-for-ever) is different: there the state has a
handler, and the Flow goes to it with `run_at_ms:`. The handler runs when the time has come, unless
a signal moves the Flow before.

A state that your own code takes Flows from, with `FerricStore.Workflow.claim/3`, `claim_due/3` or
a queue, needs no handler either. The checker does not look at what that code does with them.

## Keep a message quiet

```elixir
plan = FerricStore.Workflow.new(client, "plan", initial_state: "bill")

handlers = %{
  # flow: ignore FLOW003 until it is cancelled
  "bill" => fn _job ->
    next_month = System.system_time(:millisecond) + 30 * 86_400_000
    {:transition, "bill", run_at_ms: next_month}
  end
}

{:ok, _worker} = FerricStore.Workflow.Worker.start_link(workflow: plan, handlers: handlers)
```

The comment names the rules, and counts for the line below it, or for its own line when code is
there. `# flow: ignore FLOW103 the id is unique` says that a table protects itself. The last line
of the output says how many messages were kept quiet. For FLOW002, FLOW003 and FLOW004 it belongs
to the line that the message points to: the one of the workflow, of the handler, or of the call that
starts the Flow.

## Which files it reads

Without a path it reads the folders that your project is compiled from, mostly `lib`, and in an
umbrella the `lib` of every application. A path is a file or a folder, and there can be several.
Names of modules are followed from file to file. Code that a macro of yours makes is not read.

## In your project and in CI

Put it into the alias that you run before a commit. In a new Phoenix project it is there already,
and is called `precommit`:

```exs
defp aliases do
  [precommit: ["compile --warnings-as-errors", "ferricstore.check", "format", "test"]]
end
```

In CI it is one more line, `mix ferricstore.check`. The exit code is 0 without errors, 1 with
errors, and 2 when a file is missing or is no Elixir. Warnings and recommendations do not fail the
run.

`--json` writes `workflows`, `errors`, `suppressed` and `not_checked` as numbers, `diagnostics` as a
list with `code`, `severity` (`error`, `warning` or `recommendation`), `file`, `line`, `workflow`,
`state`, `message`, `why` and `fix`, `unread` as a list with the `file` and `line` of each place that
is not checked and `what` is there, and `graph` with the states of each workflow. Run
`mix deps.compile` before it: Mix writes what it compiles to the same place, and that is no JSON.

## With an AI that writes code

An AI does not know of this command unless you tell it. Put this in the `AGENTS.md` or `CLAUDE.md`
of your project:

```markdown
## FerricStore workflows

After each change to a workflow, run `mix ferricstore.check`.

1. Compare the states it prints with what the workflow has to do. Look for a step that is missing.
2. Correct each error as its `fix:` line says, and look at each warning. Look at each
   recommendation too: a second run of the handler must not do the work twice. Do what `fix:`
   says when it fits the place. A key that is the same for two payments loses the second one.
3. A state that waits for a signal or a person has no handler. Write `# flow: external` above the
   line that goes there. Only when the wait has a time limit, go there with `run_at_ms:`, and write
   a handler for what happens when the time is over. This needs no second workflow.
4. When you add `# flow: ignore`, write the reason in the comment and tell me.
5. No errors means that the states fit together. It does not mean that the code is right: run
   the tests as well.
```

## What it cannot tell

  * **Whether a step can run twice without harm.** It recommends a key where it knows the call. It
    does not know every service, does not see your tables, and does not look at the handlers of a
    [queue](queues.md). No recommendations does not mean that a second run is safe. Give every
    outside service an [idempotency key](retries.md#safe-to-repeat).
  * **Whether a key is the right one.** It sees that a call gets a key and that the key stays the
    same, not that it belongs to this piece of work.
  * **Whether the workflow does the right thing.** It knows the way from state to state, not what
    you want.
  * **What is decided while the code runs.** It lists the places where it could not read on under
    `not checked`, such as a computed name or a function of another library, and shows a `?` as the
    way on. These are not mistakes: look at them yourself.
  * It follows both sides of every `if`, so it may show a way that never happens.

## Next

[Workflows and states](workflow.md) · [Signals](signals.md) · [Troubleshooting](troubleshooting.md)
