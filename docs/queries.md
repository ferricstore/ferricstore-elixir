# Queries

Find Flows by what they are: the failed orders of a shop, the tickets of a customer, how many e-mails
wait. For the pages of a dashboard, for support, and for alarms.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

for {id, state} <- [{"order-1", "paid"}, {"order-2", "paid"}, {"order-3", "packed"}] do
  "OK" =
    FerricStore.Flow.create(client, id,
      type: "order",
      state: state,
      partition_key: "shop-7",
      attributes: %{region: "eu"}
    )
end

# The newest paid orders of this shop.
result =
  FerricStore.Flow.query(
    client,
    "FROM runs WHERE partition_key = @shop AND type = 'order' AND state = 'paid' " <>
      "ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS (run_id, updated_at_ms)",
    %{"shop" => "shop-7"}
  )

for order <- result.records, do: {order["id"], order["updated_at_ms"]}
```

> #### A Flow without a partition cannot be listed {: .warning}
>
> Every list, page and count looks into **one** partition, and you have to name it. If you want to see
> Flows together later on, give them the same `:partition_key` when you create them. To count the others,
> use `FerricStore.SDK.Flow.info/3`.

A query leases nothing. To take work, claim it.

## Which function

| You want | Use |
| --- | --- |
| one Flow whose id you know | `FerricStore.Flow.get/3` |
| the Flows in one state | `FerricStore.Flow.list/2` |
| Flows with an attribute | `FerricStore.Flow.search/2` |
| what has ended, what failed, what is stuck | `FerricStore.Flow.terminals/3`, `failures/3`, `stuck/3` |
| a family, or what one request started | `FerricStore.Flow.by_parent/3`, `by_root/3`, `by_correlation/3` |
| numbers for a whole type, without a partition | `FerricStore.SDK.Flow.info/3`, `stats/3` |
| another order, a count, pages, events | `FerricStore.Flow.query/4`, the rest of this page |

The functions in the middle write the query for you. They return a list of at most 100 maps.

```elixir
"OK" =
  FerricStore.Flow.create(client, "ticket-1",
    type: "ticket",
    partition_key: "support",
    attributes: %{customer: "41", urgent: true}
  )

FerricStore.Flow.search(client,
  type: "ticket",
  partition_key: "support",
  attributes: %{customer: "41"},
  fields: [:run_id, :state, {:attribute, "urgent"}]
)
```

`:fields` names what you want to have. Leave it out and whole records come, without payloads.

## The language

FQL1 looks like SQL and is not. A query starts with `FROM`, joins its conditions with `AND`, and says at the
end what to return. There are four kinds:

| To read | Write | It needs |
| --- | --- | --- |
| one Flow | `FROM runs WHERE … RETURN RECORD` | `run_id =`, and `partition_key =` if it has one |
| a page of Flows | `FROM runs WHERE … ORDER BY … LIMIT n RETURN RECORDS` | exactly one `partition_key =` |
| how many | `FROM runs WHERE … RETURN COUNT` | exactly one `partition_key =` |
| the events of a Flow | `FROM events WHERE … ORDER BY event_id … LIMIT n RETURN RECORDS` | `run_id =`, and `partition_key =` if it has one |

### Parameters

`@shop` in the text is filled from the map. The keys of the map are **text**, without the `@`. Always pass what
comes from a user this way: it can then never change the query.

```elixir
count = fn shop, state ->
  FerricStore.Flow.query(
    client,
    "FROM runs WHERE partition_key = @shop AND state = @state RETURN COUNT",
    %{"shop" => shop, "state" => state}
  ).count
end

2 = count.("shop-7", "paid")
0 = count.("shop-8", "paid")
```

`LIMIT` is a number in the text, never a parameter. `CURSOR` is always a parameter.

### Conditions

| Write | Means |
| --- | --- |
| `state = 'paid'` | equal; text stands in **single** quotes |
| `state IN ('queued', 'running')` | one of up to 20 values |
| `updated_at_ms BETWEEN @a AND @b` | from `a` to `b`, both included |
| `created_at_ms FROM @a TO @b` | from `a` up to `b`, `b` left out; for the four time fields |
| `parent_flow_id IS NULL` | the field is not set |
| `attribute.region IS MISSING` | the Flow was never given this attribute |

There is no `OR`, `NOT`, `<`, `>` or `LIKE`. For one of several values use `IN`; for "after a time" use `BETWEEN`
with a far end.

### Fields

| Field | |
| --- | --- |
| `run_id`, `type`, `state`, `run_state`, `partition_key`, `parent_flow_id`, `root_flow_id`, `correlation_id` | text. `run_id` is the id of the Flow, and comes back as `"id"`. |
| `created_at_ms`, `updated_at_ms`, `next_run_at_ms`, `lease_deadline_ms` | milliseconds since 1970 |
| `priority`, `attempts`, `version`, `max_active_ms` | numbers |
| `attribute.region`, `attribute['customer.id']` | an attribute; in brackets when the name has a dot or a space |
| `state_meta.review.score`, `state_meta['review']['score']` | a fact about a state |

The kind of a value counts: the text `'41'` does not find the number `41`.

`ORDER BY` takes one or two of the time and number fields, each with `ASC` or `DESC`, which you cannot leave out.

### Page by page

A page has at most 100 Flows. When more follow, `result.page.has_more` is `true`, and `result.page.cursor` gets you the
next page: the same query and parameters, with `CURSOR @cursor` before `RETURN`.

```elixir
defmodule MyApp.PaidOrders do
  @page "FROM runs WHERE partition_key = @shop AND state = 'paid' ORDER BY updated_at_ms DESC LIMIT 100"

  def stream(client, shop) do
    Stream.unfold(:first, fn
      :last ->
        nil

      cursor ->
        result = page(client, shop, cursor)
        next = if result.page.has_more, do: result.page.cursor, else: :last
        {result.records, next}
    end)
    |> Stream.concat()
  end

  defp page(client, shop, :first),
    do: FerricStore.Flow.query(client, @page <> " RETURN RECORDS", %{"shop" => shop})

  defp page(client, shop, cursor) do
    query = @page <> " CURSOR @cursor RETURN RECORDS"
    FerricStore.Flow.query(client, query, %{"shop" => shop, "cursor" => cursor})
  end
end
```

A cursor lasts 5 minutes, and until the server restarts. After that begin at the first page; the error has the code
`query_cursor_expired` or `query_cursor_invalid`. The pages show Flows as they are now, so one that changes while you read
can turn up twice or not at all.

### Only some fields

Name them after `RETURN RECORDS`, up to 32. `FerricStore.Flow.QueryProjection` writes that part for you, and puts the
quotes right when the name of an attribute comes from somewhere else:

```elixir
{:ok, query} =
  FerricStore.Flow.QueryProjection.project(
    "FROM runs WHERE partition_key = @shop AND state = 'paid' ORDER BY created_at_ms ASC LIMIT 50",
    :records,
    [:run_id, :created_at_ms, {:attribute, "customer.id"}]
  )

%FerricStore.Flow.QueryResult{records: records} =
  FerricStore.Flow.query(client, query, %{"shop" => "shop-7"})

2 = length(records)
```

Payloads, results and errors are never in an answer. Read them with `FerricStore.Flow.get/3`.

### The events of one Flow

```elixir
%FerricStore.Flow.QueryResult{records: events} =
  FerricStore.Flow.query(
    client,
    "FROM events WHERE run_id = @id AND partition_key = @shop " <>
      "ORDER BY event_id ASC LIMIT 100 RETURN RECORDS (event_id, fields['event'])",
    %{"id" => "order-1", "shop" => "shop-7"}
  )

1 = length(events)
```

`FerricStore.Flow.history/3` reads the same, and more of it at once; see [History](history.md).

## Is the answer up to date?

On ferricstore2, yes: a Flow is in the answer as soon as its write has returned. On FerricStore queries read an index that
is written a little later, so a new Flow can be missing for a second or two; `result.quality.freshness` says which it is. To
check a write, use `FerricStore.Flow.get/3`.

## Why is it slow?

`partition_key`, `type`, `state` and a range of `updated_at_ms` choose what is read. **Everything else is checked on each Flow
that was read.** So `attribute.region = 'eu'` alone reads the whole partition, and with a `type` and a `state` beside it only
the Flows of these. `ORDER BY updated_at_ms` alone stops when the page is full; any other order has to read everything first.

```elixir
report =
  FerricStore.Flow.explain_analyze(
    client,
    "FROM runs WHERE partition_key = @shop AND attribute.region = 'eu' " <>
      "ORDER BY updated_at_ms DESC LIMIT 25 RETURN RECORDS",
    %{"shop" => "shop-7"}
  )

# Read against returned, and what was checked one by one.
{report.actual.scanned_entries, report.actual.result_records,
 report.plan["residual_predicates"]}
```

`FerricStore.Flow.explain/4` shows the plan without running the query.

## When a query is refused

The answer is `{:error, %FerricStore.Flow.QueryError{}}`. Decide on its `:code`, and put `Exception.message/1` into your log:

```elixir
{:error, %FerricStore.Flow.QueryError{code: "unsupported_query_shape"} = error} =
  FerricStore.Flow.query(client, "FROM runs WHERE state = 'paid' RETURN COUNT")

IO.puts(Exception.message(error))
```

What people get wrong most often:

| This fails | with | Write |
| --- | --- | --- |
| `SELECT * FROM runs` | `invalid_syntax` | `FROM runs WHERE …`; there is no `SELECT` |
| no `partition_key = …` | `unsupported_query_shape` | add it: a page and a count need exactly one |
| `partition_key IN ('a', 'b')` | `unsupported_query_shape` | one query for each partition |
| `RETURN RECORDS` without `ORDER BY … LIMIT n` | `unsupported_query_shape` | add both, in this order |
| `ORDER BY updated_at_ms LIMIT 10` | `unsupported_query_shape` | `ORDER BY updated_at_ms DESC LIMIT 10` |
| `LIMIT @n`, `LIMIT 500` | `unsupported_query_shape` | the number itself, at most 100 |
| `state = "paid"` | `invalid_syntax` | single quotes, or a parameter |
| `updated_at_ms > 1000` | `invalid_syntax` | `updated_at_ms BETWEEN 1001 AND @now` |
| `id = 'order-1'` | `unsupported_field` | `run_id = 'order-1'` |
| `attr.region = 'eu'` | `unsupported_field` | `attribute.region = 'eu'` |
| `ORDER BY run_at_ms ASC` | `unsupported_field` | `next_run_at_ms` |
| `priority = '2'` | `invalid_parameter_type` | `priority = 2` |
| `%{shop: "shop-7"}` | refused by the SDK | `%{"shop" => "shop-7"}`: text keys |

And two that return nothing in place of an error:

  * **A Flow that you know is there is not found by its `run_id`.** It has a partition. Add `partition_key = @p`.
  * **An attribute finds nothing.** It was stored as text and is compared with a number, or the other way round.

## Limits

A query has at most 16,384 bytes, 12 conditions and 64 parameters. A value for an attribute has at most 256 bytes, any other text
1,024.
