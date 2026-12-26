# Data: payloads, values and attributes

What to store with a Flow, and where. The short answer: what the work is about goes into the
payload, what a later step needs into named values, and what you want to search by into
attributes.

```elixir
{:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:6388")

"OK" =
  FerricStore.Flow.create(client, "order-1001",
    type: "order",
    partition_key: "shop-7",
    payload: "3 books",
    values: %{"address" => "Example Street 1"},
    attributes: %{region: "eu", express: true}
  )

flow =
  FerricStore.Flow.get(client, "order-1001",
    partition_key: "shop-7",
    payload: true,
    values: ["address"]
  )

{"3 books", %{"address" => "Example Street 1"}} = {flow["payload"], flow["values"]}
```

| | Sent with a claim | Searchable | Up to |
| --- | --- | --- | --- |
| payload, result, error | when you ask for it | no | 16 MiB for the whole request, 1 MiB over HTTP |
| named values | when you name them | no | the same |
| attributes | yes | yes | 16, of 256 bytes each, 2,048 in all |
| facts of a state | when you ask for the record | yes | the same kind of values as attributes |

## Payload and result

The payload is the input, the result what came out. Both are bytes for the server.
`FerricStore.Queue` and `FerricStore.Workflow` send the payload with each job. In
`FerricStore.Flow` you ask for it: `include_record: true` in `claim_due/3`, `payload: true` in
`get/3`.

Each step can put a new payload in place of the old one, with `payload:` in the transition.

## Large content

Up to 64 KiB travel along with the Flow. More is kept on disk, and only its reference travels:

  * **A claim** fetches large payloads by itself with a second request. You always get the whole
    payload, unless you set a `:payload_max_bytes`.
  * **`FerricStore.Flow.get/3`** leaves it out and says so: `"payload_omitted"` is `true`, and
    `"payload_size"` and `"payload_ref"` tell how to get it.

```elixir
handbook = String.duplicate("Always wear a helmet. ", 20_000)
"OK" = FerricStore.Flow.create(client, "doc-1", type: "document", payload: handbook)

%{"payload_omitted" => true, "payload_ref" => ref, "payload_size" => _size} =
  FerricStore.Flow.get(client, "doc-1", payload: true)

[text] = FerricStore.Flow.value_mget(client, [ref])
true = text == handbook
```

Content beyond a few megabytes belongs into object storage. Store its address in the payload.

## Named values

Content that some steps need and others do not: the invoice, the text that a model returned. It
does not burden the steps that do not ask for it.

```elixir
orders = FerricStore.Workflow.new(client, "invoice", initial_state: "render")
"OK" = FerricStore.Workflow.start(orders, "inv-1", payload: "order 1001")

[job] = FerricStore.Workflow.claim(orders, "render")

"OK" =
  FerricStore.Workflow.transition(orders, job["id"], "running", "send",
    partition_key: job["partition_key"],
    lease_token: job["lease_token"],
    fencing_token: job["fencing_token"],
    values: %{"pdf" => "%PDF-1.7 …"}
  )

[job] = FerricStore.Workflow.claim(orders, "send", values: ["pdf"])
%{"pdf" => "%PDF-1.7 …"} = job["values"]
```

A name is written once. Writing it again with other content is refused, so that a step which runs
twice does not replace what others have read. When you do want to replace it, say so with
`override_values: ["pdf"]`.

### One value for many Flows

Store a large input once, and let all Flows point at it:

```elixir
%{"ref" => prices} =
  FerricStore.Flow.value_put(client, "books 10, pens 2", partition_key: "prices")

for shop <- ["shop-7", "shop-8"] do
  "OK" =
    FerricStore.Flow.create(client, "reprice:" <> shop,
      type: "reprice",
      partition_key: "prices",
      payload_ref: prices
    )
end
```

Such a value stays until its `:ttl_ms` is over, if you gave it one. A value with an
`:owner_flow_id` and a `:name` belongs to that Flow, and goes away with it.

## Attributes

Small facts to find Flows by. Values are text, numbers or booleans, and the kind counts: the text
`"41"` does not find the number `41`.

```elixir
"OK" =
  FerricStore.Flow.create(client, "ticket-9",
    type: "ticket",
    partition_key: "support",
    attributes: %{customer: "41", urgent: true}
  )

FerricStore.Flow.search(client,
  type: "ticket",
  partition_key: "support",
  attributes: %{customer: "41"}
)
```

A step can change them: `attributes_merge:` adds and replaces, `attributes_delete:` takes away. See
[Queries](queries.md) for what you can ask.

Do not put secrets into them. They show up in lists, in claims and in the pages of your operators.

## Facts about a state

`state_meta:` keeps facts for each state that the Flow was in, for example who reviewed it and with
which score. A later state does not overwrite those of an earlier one:

```elixir
"OK" =
  FerricStore.Flow.create(client, "text-1",
    type: "article",
    partition_key: "magazine",
    state: "review",
    state_meta: %{reviewer: "Ann", score: 7}
  )

%{"review" => %{"reviewer" => "Ann", "score" => 7}} =
  FerricStore.Flow.get(client, "text-1", partition_key: "magazine")["state_meta"]
```

## Codecs

The server stores bytes. A codec turns your values into bytes and back, for payloads, results,
errors and named values. Give it to the queue or the workflow once:

```elixir
orders = FerricStore.Queue.new(client, "json_order", codec: FerricStore.Codec.JSON)
"OK" = FerricStore.Queue.enqueue(orders, "order-1", payload: %{items: 3, total: 49.9})

[%{"payload" => %{"items" => 3, "total" => 49.9}}] = FerricStore.Queue.claim(orders)
```

| Codec | Takes | Use it when |
| --- | --- | --- |
| `FerricStore.Codec.Raw` | text, binaries, numbers, atoms; gives back text | your payloads are bytes already. The one used unless you choose. |
| `FerricStore.Codec.JSON` | what JSON can say; gives back maps with text keys | workers in other languages take part, or people read the data |
| `FerricStore.Codec.Term` | any Elixir term | Elixir is on both sides |

Everybody who works on a Flow must use the same codec. `FerricStore.Codec.JSON` sorts map keys
deterministically (encoding atom keys, including `nil` as `"nil"`, with `Atom.to_string/1`), and
`FerricStore.Codec.Term` uses deterministic term encoding, so the same payload produces the same
bytes for idempotency checks. To compress or encrypt, write one of your own: a module with
`c:FerricStore.Codec.encode/1` and `c:FerricStore.Codec.decode/1`, as `FerricStore.Codec` shows.

`FerricStore.Flow` has no place to keep a codec, so there you give `codec:` with each call.
