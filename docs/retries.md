# Retries and errors

What to do when work fails: try again later, give up, or hand it to a person. And how to
write a handler that can safely run twice.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

mails = FerricStore.Workflow.new(client, "welcome_mail")

# Five more tries, after 2, 4, 8, 16 and 32 seconds. Then a person looks at it.
%FerricStore.Flow.PolicySnapshot{} =
  FerricStore.Workflow.install_policy(mails,
    retry: [
      max_retries: 5,
      backoff: [kind: :exponential, base_ms: 2_000, max_ms: 60_000],
      exhausted_to: "needs_help"
    ]
  )

handler = fn job ->
  case MyApp.Mailer.deliver(job["payload"]) do
    :ok -> :complete
    {:error, :no_such_address} -> {:fail, "no such address"}
    {:error, reason} -> {:retry, error: inspect(reason)}
  end
end

{:ok, _worker} =
  FerricStore.Workflow.Worker.start_link(workflow: mails, handlers: %{"queued" => handler})

"OK" = FerricStore.Workflow.start(mails, "welcome-42", payload: "ann@example.com")
```

## Retry, fail or release

| What went wrong | Do | Then |
| --- | --- | --- |
| It may work later: no answer, 503, a deadlock | **retry** | It waits, and is claimed again from the same state. |
| It will never work: a wrong address, a stolen card | **fail** | It ends as `"failed"`, and the error stays readable. |
| Nothing is wrong with the job, *you* cannot do it now: shutting down, rate limit | **release** | It goes back and costs no attempt. ferricstore2 0.2.11 or newer. |

In a handler of `FerricStore.Workflow.Worker` that is `{:retry, error: reason}`,
`{:fail, reason}` and `{:release, reason: "…"}`.

> #### A crash is a failure, not a retry {: .warning}
>
> A handler that raises fails its Flow for good, in both workers. So catch what is worth
> another try, and return `{:retry, …}` for it. `FerricStore.Queue` has no retry at all: a
> handler that returns `{:error, reason}` fails the job.
>
> When the whole machine goes down nothing is said to the server. The lease ends, the Flow is
> claimed again, and **no attempt is counted**. So a Flow that takes the machine down each time
> comes back for ever. If that can happen, for example with files of strangers, look at
> `job["fencing_token"]`, which counts the claims, and fail the Flow after a few.

## How often, and how long to wait

A **policy** belongs to a type. Without one a Flow is retried 3 times, after 1, 2 and 4 seconds.

| Option of `:retry` | Unless given | |
| --- | --- | --- |
| `:max_retries` | `3` | 0 to 1,000. |
| `:backoff`, `:kind` | `:exponential` | also `:linear`, `:fixed`, `:none` |
| `:backoff`, `:base_ms` | `1_000` | the first wait |
| `:backoff`, `:max_ms` | `30_000` | the longest wait |
| `:backoff`, `:jitter_pct` | `20` | varies each wait by up to so many percent, so that a thousand Flows do not come back at the same moment |
| `:exhausted_to` | `"failed"` | the state after the last attempt |

A single state can have rules of its own. Here a payment is never tried twice by itself, while
everything else is:

```elixir
%FerricStore.Flow.PolicySnapshot{} =
  FerricStore.Flow.policy_set(client, "order",
    retry: [max_retries: 5],
    states: %{"charging" => [retry: [max_retries: 0, exhausted_to: "ask_a_person"]]}
  )
```

When the other side says how long to wait, take its word for it. `run_at_ms:` replaces the wait
of the policy:

```elixir
reports = FerricStore.Workflow.new(client, "sync")
"OK" = FerricStore.Workflow.start(reports, "sync-1")

[job] = FerricStore.Workflow.claim(reports, "queued")

"OK" =
  FerricStore.Workflow.retry(reports, job["id"],
    partition_key: job["partition_key"],
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"],
    error: "429, Retry-After: 120",
    run_at_ms: System.system_time(:millisecond) + 120_000
  )
```

## Give up after a while

Retries count attempts, not time. `:max_active_ms`, in the policy or for one Flow, ends it as
`"failed"` that long after it was made, wherever it is. Use it for work that is of no use when
it is late:

```elixir
"OK" =
  FerricStore.Flow.create(client, "code-8812",
    type: "login_code",
    payload: "4711",
    max_active_ms: 5 * 60_000
  )
```

## Look at what failed, and run it again

```elixir
"OK" = FerricStore.Flow.create(client, "inv-7", type: "invoice", partition_key: "shop-7")
[job] = FerricStore.Flow.claim_due(client, "invoice", worker: "w1", partition_key: "shop-7")

"OK" =
  FerricStore.Flow.fail(client, "inv-7",
    partition_key: "shop-7",
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"],
    error: "no such font"
  )

# What failed in this shop, and why?
failed = FerricStore.Flow.failures(client, "invoice", partition_key: "shop-7")

for %{"id" => id} <- failed do
  flow = FerricStore.Flow.get(client, id, partition_key: "shop-7", payload: true)
  {id, flow["error"]}
end

# The font is there now. Put the Flow back to where it began.
[{created, _event} | _later] =
  FerricStore.Flow.history(client, "inv-7", partition_key: "shop-7")

{:ok, "OK"} =
  FerricStore.SDK.Flow.rewind(client, %{
    id: "inv-7",
    partition_key: "shop-7",
    to_event: created,
    expect_state: "failed",
    reason: "font installed"
  })
```

Finding failures needs a partition. If you want to look at them, give your Flows one.

## Safe to repeat

A worker can do the work and die before it says so. Then the work is done again, and no system
can prevent that. What you can do is make the second time harmless:

  * **Writing to your own database.** Write with the id of the Flow under a unique key, so that
    the second write finds the first.
  * **Calling somebody else.** Give them an idempotency key that is the same every time, such as
    the id of the Flow with the name of the step. Payment providers take one.
  * **They take no key?** Write down that you are about to do it, and look before you do it
    again; see [Effects](governance.md#effects).
  * **It is slow or dear.** Put it into a step, so that it is done again only if the crash came in
    the middle; see [Step](workflow.md#step).

## Errors that a call returns

A call that did not work returns `{:error, %FerricStore.Error{}}`. Its `:raw` is for your code,
`Exception.message/1` for your log. The server's own refusals are maps:

| `raw["message"]` | What happened | What to do |
| --- | --- | --- |
| `ERR flow already exists` | The id is taken in this partition. | Usually fine: the work is known already. |
| `ERR flow not found` | No such Flow, or it has a partition that you did not name. | Give the `:partition_key`. |
| `ERR stale flow lease` | Your lease ended, or you used old tokens. | Stop. Do not redo the work. |
| `ERR flow wrong state` | The Flow is not in the state that you named. | For a claimed Flow that is `"running"`. |
| `ERR flow idempotency conflict` | `idempotent: true`, but the content differs. | Two different jobs have the same id. |
| `ERR flow signal idempotency conflict` | A signal with this `:idempotency_key` had other content. | Two different events have the same key. |

And these do not come from the server:

| `raw` | What happened | What to do |
| --- | --- | --- |
| `:timeout` | No answer in time. The write **may have happened**. | Repeat it, if that is safe. |
| `{:transport_failed, reason}` | The connection broke before the answer came. The same. | The same. |
| `{:retry_failed, _, {:connect_failed, reason}}` | The server cannot be reached. Nothing was done. | Wait, and repeat. |
| `{:retry_failed, _, {:busy, details}}` | The server has too much to do. Nothing was done. | Wait `details["retry_after_ms"]`, and repeat. |
| `:connection_backpressure` | This client has too many requests open. Nothing was sent. | Slow down. |
| a tuple such as `{:missing_flow_options, …}` | A mistake in the call. | Mend the code. |

```elixir
case FerricStore.Flow.create(client, "order-1001", type: "order") do
  "OK" -> :started
  {:error, %FerricStore.Error{raw: %{"message" => "ERR flow already exists"}}} -> :known
  {:error, %FerricStore.Error{raw: {:retry_failed, _first, _last}}} -> :try_again_later
  {:error, error} -> raise error
end
```

`:retry_failed` means that the client has tried twice itself, and holds the reason of each try.

After a `:timeout` or a broken connection you do not know whether the call arrived. Send it again as it
was. This is the answer if the first one did arrive:

| Call | The second one | So |
| --- | --- | --- |
| `complete/3`, `fail/3`, `retry/3`, `release/3`, `transition/3`, `complete_many/3`, `release_many/3` | `"OK"`, and nothing changes. | Safe, with the same tokens. |
| `create/3` | `ERR flow already exists` | It is there. With `idempotent: true` the answer is `"OK"`. |
| `signal/3` | A second signal in the history. | See [a webhook comes twice](signals.md#a-webhook-comes-twice-or-late). |
| `cancel/3` | `ERR flow is terminal; use FLOW.REWIND` | It is cancelled, or had ended before. |
| `claim_due/3` | *Other* jobs. | What the first one took comes back when its lease ends. |
| `advance/3`, `step/3` | `ERR stale flow lease` | The new tokens got lost. Stop; the Flow comes back when its lease ends, and `step/3` then returns the stored result. |
| `FerricStore.Flow.Children.wait_for_children/4` | `"OK"`, and no more children. | Safe, with the same children. |
| `FerricStore.SDK.Flow.extend_lease/3` | Extends the lease again. | Safe. |
| every read | The same. | Safe. |

The client itself repeats a request only when nothing can go wrong: when it could not connect, when
the server says that repeating is safe, and reads whose connection broke.
