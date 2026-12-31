defmodule FerricStore.SDK.Flow do
  @moduledoc """
  Every Flow command of the server, with its fields as a map.

  Use it for what `FerricStore.Flow` has no function for: schedules, approvals, budgets,
  limits, circuits, effects, rewinding, counting. For the everyday work, creating, claiming
  and finishing Flows, `FerricStore.Flow`, `FerricStore.Queue` and `FerricStore.Workflow` are
  more comfortable.

      alias FerricStore.SDK.Flow

      # A report on weekdays at nine, Rome time.
      {:ok, schedule} =
        Flow.schedule_create(client, %{
          id: "daily-report",
          cron: "0 9 * * MON-FRI",
          timezone: "Europe/Rome",
          target: %{type: "report", payload: "sales"}
        })

      schedule["next_run_at_ms"]

  ## What is here

    * Schedules, which make Flows at a time or again and again: `schedule_create/3`,
      `schedule_get/3`, `schedule_list/3`, `schedule_pause/3`, `schedule_resume/3`,
      `schedule_fire/3`, `schedule_fire_due/3`, `schedule_delete/3`.
    * Effects, to do something outside once: `effect_reserve/3`, `effect_confirm/3`,
      `effect_fail/3`, `effect_compensate/3`, `effect_get/3`, `governance_ledger/3`.
    * Approvals, to ask a person first: `approval_request/3`, `approval_approve/3`,
      `approval_reject/3`, `approval_get/3`, `approval_list/3`.
    * Budgets, to spend no more than so much an hour: `budget_reserve/3`, `budget_commit/3`,
      `budget_release/3`, `budget_get/3`, `budget_list/3`.
    * Limits, to run no more than so many at once: `limit_lease/3`, `limit_spend/3`,
      `limit_release/3`, `limit_get/3`, `limit_list/3`.
    * Circuits, to leave a service alone that is down: `circuit_open/3`, `circuit_get/3`,
      `circuit_close/3`. `governance_overview/3` reads all of these together.
    * Leases: `extend_lease/3` for long work, `start_and_claim/3`, `reclaim/3`.
    * Counting: `info/3`, `stats/3`, `attributes/3`, `attribute_values/3`.
    * Going back: `rewind/3`, `fork/3`.
    * Worker pools (`ferricstore2` `v0.2.18`+): `worker_heartbeat/3`, `worker_leave/3`,
      `workers/3`.
    * S3 archive (`ferricstore2` `v0.2.18`+): `archive_status/3`, `archive_get/3`,
      `archive_list/3`, `archive_restore/3`, `archive_erase/3`.

  ## Arguments and answers

  Every function takes the client, a map of fields, and options. The keys of the map are
  atoms or texts, and its values go to the server as they are: there is no codec here, so
  payloads and results are binaries. Times are in milliseconds since 1970, and fields that
  end in `_ms` otherwise are durations in milliseconds.

  The options are the same everywhere:

    * `:timeout` - milliseconds to wait for the answer, `5_000` unless given, or
      `:infinity`.
    * `:call_timeout` - a limit in milliseconds for the whole call, with the time in the
      queue of the client.
    * `:key`, `:route_key` - a key whose shard shall answer, on a FerricStore cluster. The
      client finds it by itself from the partition and the id; leave it out.

  Every function returns `{:ok, answer}` or `{:error, reason}`, unlike `FerricStore.Flow`.
  Answers are maps with text keys. A refused command gives a map as the reason:

      call = %{scope: "llm-tokens", limit: 1_000_000, window_ms: 3_600_000, amount: 600}

      case FerricStore.SDK.Flow.budget_reserve(client, call) do
        {:ok, %{"reservation_id" => id}} -> {:go, id}
        {:error, %{"code" => "GOVERNANCE_BUDGET_EXHAUSTED"} = refusal} -> {:wait, refusal["retry_after_ms"]}
        {:error, reason} -> {:error, reason}
      end

  A field that the server does not know is refused, never ignored.

  ## The server keeps the books, your workers act on them

  Effects, approvals, budgets, limits and circuits are records that all workers share. The
  server does not act on them by itself: an approval that is granted moves no Flow, and an
  open circuit blocks no claim. Your code asks, and does what the answer says. The one
  exception is `:max_running` in a policy, see `policy_set/3`.
  """
  alias FerricStore.Flow.{PolicyCommand, PolicyRequest, PolicyResponse, QueryRequest}
  alias FerricStore.FlowRouting
  alias FerricStore.Protocol.Opcodes
  alias FerricStore.RequestContext
  alias FerricStore.SDK.Native.PreparedRequests
  alias FerricStore.Types

  @flow_commands FerricStore.SDK.FlowCommands.all()
  @opcodes Map.new(@flow_commands, fn {function, opcode_name} ->
             {function, Opcodes.fetch!(opcode_name)}
           end)
  @command_docs %{
    create: """
    Starts a Flow. The same as `FerricStore.Flow.create/3`, with the fields as a map.

    Takes `:id` and `:type`, both required, and the options of `FerricStore.Flow.create/3` as
    fields. Returns `{:ok, "OK"}`.

    ## Examples

        {:ok, "OK"} =
          FerricStore.SDK.Flow.create(client, %{id: "order-1001", type: "order", payload: "3 books"})
    """,
    get: """
    Reads one Flow. The same as `FerricStore.Flow.get/3`, with the fields as a map.

    Takes `:id` (required), `:partition_key`, `:payload`, `:full`, `:payload_max_bytes` and
    `:values`. Returns `{:ok, flow}`, or `{:ok, nil}` when there is none.

    ## Examples

        {:ok, flow} = FerricStore.SDK.Flow.get(client, %{id: "order-1001", payload: true})
        flow["state"]
    """,
    claim_due: """
    Takes Flows that are due, and holds them. The same as `FerricStore.Flow.claim_due/3`, with
    the fields as a map.

    Takes `:type` and `:worker`, both required, and `:state`, `:states`, `:partition_key`
    (`"any"` for all of them), `:partition_keys`, `:priority`, `:prefer_partitions`,
    `:prefer_states` (`ferricstore2` `v0.2.18`+), `:prefer_window_ms`, `:limit`,
    `:lease_ms`, `:block_ms`, `:payload`, `:values` and the others of
    `FerricStore.Flow.claim_due/3`.

    `:return` picks the form of each job: `"records"`, the default, is the whole Flow with its
    payload. `"jobs"` is a small map. `"jobs_compact"` is the list
    `[id, partition_key, lease_token, fencing_token]`; with `_state`, `_attrs` or
    `_state_attrs` at the end, it has the state it was claimed from and the attributes too.

    With `:block_ms` the call may take that much longer than others, unless you give a
    `:timeout`. Returns `{:ok, jobs}`.

    ## Examples

        {:ok, jobs} =
          FerricStore.SDK.Flow.claim_due(client, %{
            type: "order",
            worker: "packer-1",
            limit: 10,
            return: "jobs"
          })

        for job <- jobs, do: job["id"]
    """,
    complete: """
    Says that the work is done. The same as `FerricStore.Flow.complete/3`, with the fields as a
    map.

    Takes `:id`, `:lease_token` and `:fencing_token`, all required, `:partition_key`, `:result`
    and the other options of `FerricStore.Flow.complete/3`. Returns `{:ok, "OK"}`.

    ## Examples

        {:ok, "OK"} =
          FerricStore.SDK.Flow.complete(client, %{
            id: job["id"],
            partition_key: job["partition_key"],
            lease_token: job["lease_token"],
            fencing_token: job["fencing_token"],
            result: "parcel 9Z"
          })
    """,
    transition: """
    Moves a Flow to another state. The same as `FerricStore.Flow.transition/3`, with the fields
    as a map.

    Takes `:id`, `:from_state`, `:to_state` and `:fencing_token`, all required, `:lease_token`,
    which is needed when a worker holds the Flow, and the other options of
    `FerricStore.Flow.transition/3`. So unlike there you can move a Flow that nobody holds.
    Returns `{:ok, "OK"}`.

    ## Examples

        # An operator puts an order on hold. Nobody works on it.
        {:ok, flow} = FerricStore.SDK.Flow.get(client, %{id: "order-1001"})

        {:ok, "OK"} =
          FerricStore.SDK.Flow.transition(client, %{
            id: "order-1001",
            from_state: flow["state"],
            to_state: "on_hold",
            fencing_token: flow["fencing_token"]
          })
    """,
    retry: """
    Says that the work failed but is worth another try. The same as
    `FerricStore.Flow.retry/3`, with the fields as a map.

    Takes `:id`, `:lease_token` and `:fencing_token`, all required, `:partition_key`, `:error`,
    `:run_at_ms`, `:retry` and the other options of `FerricStore.Flow.retry/3`. Returns
    `{:ok, "OK"}`.

    ## Examples

        {:ok, "OK"} =
          FerricStore.SDK.Flow.retry(client, %{
            id: job["id"],
            partition_key: job["partition_key"],
            lease_token: job["lease_token"],
            fencing_token: job["fencing_token"],
            error: "503 from the carrier"
          })
    """,
    fail: """
    Says that the work failed for good. The same as `FerricStore.Flow.fail/3`, with the fields
    as a map.

    Takes `:id`, `:lease_token` and `:fencing_token`, all required, `:partition_key`, `:error`
    and the other options of `FerricStore.Flow.fail/3`. Returns `{:ok, "OK"}`.

    ## Examples

        {:ok, "OK"} =
          FerricStore.SDK.Flow.fail(client, %{
            id: job["id"],
            partition_key: job["partition_key"],
            lease_token: job["lease_token"],
            fencing_token: job["fencing_token"],
            error: "the address does not exist"
          })
    """,
    cancel: """
    Ends a Flow that nobody wants any more. The same as `FerricStore.Flow.cancel/3`, with the
    fields as a map and two more conditions.

    Takes `:id` and `:fencing_token`, both required, `:lease_token` when a worker holds the
    Flow, `:reason`, `:partition_key` and the other options of `FerricStore.Flow.cancel/3`.
    And:

      * `:expected_version` - only if the `"version"` of the Flow is still this.
      * `:expect_state` - only if it is in this state.

    Returns `{:ok, "OK"}`. `ERR flow changed concurrently` means that a condition did not hold.

    ## Examples

        {:ok, flow} = FerricStore.SDK.Flow.get(client, %{id: "order-1001"})

        # Only if nothing happened to it since we looked.
        {:ok, "OK"} =
          FerricStore.SDK.Flow.cancel(client, %{
            id: "order-1001",
            fencing_token: flow["fencing_token"],
            expected_version: flow["version"],
            reason: "customer changed their mind"
          })
    """,
    extend_lease: """
    Holds a claimed Flow for longer.

    For work that takes longer than a lease, such as encoding a video. Claim with a short
    lease, so that a crash is noticed soon, and call this now and then while you work: every
    10 seconds for a lease of 30. The workers of this SDK do it by themselves.

      * `:id`, `:lease_token`, `:fencing_token` - from the claim. Required.
      * `:partition_key` - the partition of the Flow.
      * `:lease_ms` - hold it this long from now, `30_000` unless given.
      * `:return` - `"ok_on_success"` returns `{:ok, "OK"}` in place of the whole Flow.

    Returns `{:ok, flow}`. The tokens stay the same. `ERR stale flow lease` means that the Flow
    is not yours any more: stop the work.

    ## Examples

        # Runs beside the encoder, in a process of its own.
        {:ok, "OK"} =
          FerricStore.SDK.Flow.extend_lease(client, %{
            id: job["id"],
            partition_key: job["partition_key"],
            lease_token: job["lease_token"],
            fencing_token: job["fencing_token"],
            lease_ms: 60_000,
            return: "ok_on_success"
          })
    """,
    history: """
    Reads what happened to one Flow. The same as `FerricStore.Flow.history/3`, with the fields
    as a map.

    Takes `:id` (required), `:partition_key`, `:count`, `:rev`, `:event` and the other options
    of `FerricStore.Flow.history/3`. Returns `{:ok, events}`, each a list `[event_id, fields]`
    and not a tuple as there. Every field is text.

    ## Examples

        {:ok, events} = FerricStore.SDK.Flow.history(client, %{id: "order-1001", count: 20})
        for [_event_id, fields] <- events, do: {fields["at"], fields["event"]}
    """,
    value_put: """
    Stores a value beside Flows. The same as `FerricStore.Flow.value_put/3`, with the fields as
    a map.

    Takes `:value` (required, a binary), `:partition_key`, `:ttl_ms`, `:owner_flow_id`, `:name`
    and `:override`. Returns `{:ok, stored}` with the `"ref"`.

    ## Examples

        {:ok, %{"ref" => ref}} =
          FerricStore.SDK.Flow.value_put(client, %{value: "books 10, pens 2", partition_key: "prices"})

        {:ok, "OK"} =
          FerricStore.SDK.Flow.create(client, %{
            id: "shop-7",
            type: "reprice",
            partition_key: "prices",
            payload_ref: ref
          })
    """,
    value_mget: """
    Reads values by their references. The same as `FerricStore.Flow.value_mget/3`, with the
    fields as a map.

    Takes `:refs` (required, a list) and `:max_bytes`, `65_536` unless given. Returns
    `{:ok, values}` in the same order: a binary, `nil` for one that is not there, or a map with
    `"value_omitted"` and `"value_size"` for one that is larger than `:max_bytes`.

    ## Examples

        {:ok, %{"ref" => ref}} = FerricStore.SDK.Flow.value_put(client, %{value: "a long report"})

        {:ok, ["a long report"]} =
          FerricStore.SDK.Flow.value_mget(client, %{refs: [ref], max_bytes: 1_000_000})
    """,
    signal: """
    Tells a Flow that something happened outside. The same as `FerricStore.Flow.signal/3`, with
    the fields as a map.

    Takes `:id` and `:signal`, both required, `:if_state`, `:transition_to`,
    `:idempotency_key`, `:values`, `:partition_key` and the other options of
    `FerricStore.Flow.signal/3`. Returns `{:ok, "OK"}`.

    ## Examples

        {:ok, "OK"} =
          FerricStore.SDK.Flow.signal(client, %{
            id: "order-1001",
            signal: "customer_wrote",
            values: %{"last_message" => "any news?"}
          })
    """,
    create_many: """
    Starts many Flows with one request, each with options of its own.

    `FerricStore.Flow.create_many/3` takes the same options for all of them. Here an item may
    be a map with any option of `FerricStore.Flow.create/3`, which wins over the shared one.

      * `:items` - up to 100,000 of: an id, `[id, payload]`, `[id, partition_key, payload]`, or
        a map with `:id`. Required.
      * `:type`, `:partition_key`, `:state` and so on - shared by all, as in
        `FerricStore.Flow.create/3`.
      * `:independent` - `true` decides each one on its own.
      * `:return` - `"ok_on_success"` returns `"OK"` in place of a list when all were made.

    Returns `{:ok, "OK"}`, or `{:ok, answers}` with `"ok"` or `["error", message]` for each.

    ## Examples

        {:ok, "OK"} =
          FerricStore.SDK.Flow.create_many(client, %{
            type: "email",
            partition_key: "newsletter-7",
            items: [
              %{id: "mail-1", payload: "to customer 41", priority: 2},
              %{id: "mail-2", payload: "to customer 42"}
            ]
          })
    """,
    complete_many: """
    Completes many claimed Flows with one request, each with a result of its own.

      * `:items` - for each Flow a map with `:id`, `:lease_token`, `:fencing_token`,
        `:partition_key` and, if you like, `:result`; or the list
        `[id, partition_key, lease_token, fencing_token]`, as compact claims return it.
        Required.
      * `:partition_key` - for items that do not name one. It makes the batch all or nothing.
      * `:independent` - `true` decides each one on its own.
      * `:result`, `:ttl_ms` and the other options of `FerricStore.Flow.complete/3` - shared by
        all.

    Returns `{:ok, "OK"}`, or `{:ok, answers}` with `"ok"` or `["error", message]` for each.

    ## Examples

        items =
          for job <- jobs do
            job
            |> Map.take(["id", "partition_key", "lease_token", "fencing_token"])
            |> Map.put("result", "sent " <> job["id"])
          end

        {:ok, _answers} =
          FerricStore.SDK.Flow.complete_many(client, %{items: items, independent: true})
    """,
    transition_many: """
    Moves many Flows from one state to another with one request.

    For a batch that finished a step together, or an operator who puts all orders of a shop on
    hold.

      * `:items` - for each Flow a map with `:id`, `:fencing_token`, `:partition_key`, and
        `:lease_token` if a worker holds it. Required.
      * `:from_state`, `:to_state` - the same for all. Required. `:from_state` is `"running"`
        for claimed Flows.
      * `:partition_key`, `:independent` - as in `complete_many/3`.
      * the other options of `FerricStore.Flow.transition/3` - shared by all.

    Returns `{:ok, "OK"}`, or `{:ok, answers}` with `"ok"` or `["error", message]` for each.

    ## Examples

        items = for job <- jobs, do: Map.take(job, ["id", "partition_key", "lease_token", "fencing_token"])

        {:ok, _answers} =
          FerricStore.SDK.Flow.transition_many(client, %{
            items: items,
            from_state: "running",
            to_state: "packed",
            independent: true
          })
    """,
    retry_many: """
    Says of many claimed Flows that they failed but are worth another try.

    For a batch that hit the same trouble: the gateway is down. `:items` is as in
    `complete_many/3`. `:error`, `:run_at_ms`, `:retry` and the other options of
    `FerricStore.Flow.retry/3` are shared by all, and `:partition_key` and `:independent` are as
    in `complete_many/3`.

    Returns `{:ok, "OK"}`, or `{:ok, answers}` with `"ok"` or `["error", message]` for each.

    ## Examples

        items = for job <- jobs, do: Map.take(job, ["id", "partition_key", "lease_token", "fencing_token"])

        {:ok, _answers} =
          FerricStore.SDK.Flow.retry_many(client, %{items: items, error: "the gateway is down"})
    """,
    fail_many: """
    Says of many claimed Flows that they failed for good.

    `:items` is as in `complete_many/3`. `:error`, `:ttl_ms` and the other options of
    `FerricStore.Flow.fail/3` are shared by all, and `:partition_key` and `:independent` are as
    in `complete_many/3`.

    Returns `{:ok, "OK"}`, or `{:ok, answers}` with `"ok"` or `["error", message]` for each.

    ## Examples

        items = for job <- jobs, do: Map.take(job, ["id", "partition_key", "lease_token", "fencing_token"])

        {:ok, _answers} =
          FerricStore.SDK.Flow.fail_many(client, %{items: items, error: "the scanner is broken"})
    """,
    cancel_many: """
    Ends many Flows that nobody wants any more.

      * `:items` - for each Flow a map with `:id`, `:fencing_token` (`0` before the first
        claim), `:partition_key`, and `:lease_token` if a worker holds it. Required.
      * `:reason`, `:ttl_ms` - shared by all.
      * `:partition_key`, `:independent` - as in `complete_many/3`.

    Returns `{:ok, "OK"}`, or `{:ok, answers}` with `"ok"` or `["error", message]` for each.

    ## Examples

        # The sale is over before these e-mails went out.
        {:ok, "OK"} =
          FerricStore.SDK.Flow.cancel_many(client, %{
            partition_key: "newsletter-7",
            items: [%{id: "mail-1", fencing_token: 0}, %{id: "mail-2", fencing_token: 0}],
            reason: "the sale is over"
          })
    """,
    reclaim: """
    Takes only Flows whose lease ran out, never fresh ones.

    `claim_due/3` takes those too, so most systems never need this. It is for a worker of its
    own that looks after what crashed workers left, for example to log it. Fields and answer
    are those of `claim_due/3`, except `:prefer_states`, which `FLOW.RECLAIM` does not accept.

    ## Examples

        {:ok, jobs} =
          FerricStore.SDK.Flow.reclaim(client, %{
            type: "video",
            worker: "janitor",
            limit: 10,
            return: "jobs"
          })

        for job <- jobs, do: job["id"]
    """,
    rewind: """
    Puts a Flow back to an earlier point of its history, to run it again.

    For Flows that failed because of a bug that you have fixed: the Flow gets the state and the
    payload that it had at that event. Its history stays, and gains a `rewound` event. To leave
    the Flow alone and try with copies, use `FerricStore.Flow.Fork`.

      * `:id` - required.
      * `:to_event` - the event to go back to: an event id from `history/3`. Required.
      * `:expect_state` - only if the Flow is in this state now, such as `"failed"`.
      * `:run_at_ms` - not to be claimed before this time.
      * `:reason` - why. Kept in the history.
      * `:partition_key` - the partition of the Flow.

    Returns `{:ok, "OK"}`. It is refused while a worker holds the Flow, and for a Flow that has
    children or a parent.

    ## Examples

        {:ok, [[created, _fields] | _later]} = FerricStore.SDK.Flow.history(client, %{id: "invoice-7"})

        {:ok, "OK"} =
          FerricStore.SDK.Flow.rewind(client, %{
            id: "invoice-7",
            to_event: created,
            expect_state: "failed",
            reason: "the font is installed now"
          })
    """,
    info: """
    Counts the Flows of a type: how many wait, run, are done or failed.

    The quick look at a queue. Takes `:type` (required) and `:partition_key`; without one it
    counts the Flows that were made without a partition.

    Returns `{:ok, counts}` with `"queued"`, `"running"`, `"completed"`, `"failed"`,
    `"cancelled"`, and `"inflight"`, which is how many are leased. States of your own, such as
    `paid`, are in none of them; count those with `stats/3`.

    ## Examples

        {:ok, counts} = FerricStore.SDK.Flow.info(client, %{type: "email"})
        {counts["queued"], counts["failed"]}
    """,
    spawn_children: """
    Makes children for a Flow, and says what the Flow does when they end.

    `FerricStore.Workflow.wait_for_children/4` does this for a claimed job. Use the command
    itself for a parent that nobody holds, or for children that nobody waits for.

      * `:id`, `:fencing_token`, `:partition_key` - the parent. Required; `:partition_key` is
        the one that `get/3` returns, also for a parent made without one.
      * `:lease_token` - needed when a worker holds the parent.
      * `:group_id` - a name for these children. Required.
      * `:children` - a list of maps with the fields of `create/3`. Required.
      * `:success`, `:failure` - the states that the parent goes to. Required.
      * `:wait_state` - the state that it waits in; required unless `:wait` is `"none"`.
      * `:wait` - `"all"` (the default), `"any"` or `"none"`.
      * `:from_state` - only if the parent is in this state.
      * `:on_child_failed`, `:on_parent_closed` - as in
        `FerricStore.Flow.Children.wait_for_children/4`, as texts.
      * `:type`, `:payload`, `:priority` and other fields of `create/3` - for every child that
        does not have its own.

    Returns `{:ok, "OK"}`.

    ## Examples

        {:ok, book} = FerricStore.SDK.Flow.get(client, %{id: "book-1"})

        {:ok, "OK"} =
          FerricStore.SDK.Flow.spawn_children(client, %{
            id: "book-1",
            partition_key: book["partition_key"],
            fencing_token: book["fencing_token"],
            group_id: "chapters",
            type: "translate",
            children: [%{id: "book-1:ch-1"}, %{id: "book-1:ch-2"}],
            wait_state: "translating",
            success: "translated",
            failure: "needs_help"
          })
    """,
    retention_cleanup: """
    Removes ended Flows that are past their retention now, without waiting.

    The server does this by itself. Use it in tests, or to free space at once. It also ends
    Flows that ran past their `:max_active_ms`.

      * `:limit` - at most this many, `100` unless given.
      * `:continuation` - the one of the last answer, to go on from there.

    Returns `{:ok, report}`: `"flows"`, `"history"` and `"values"` say how much was removed,
    `"active_timeouts"` how many were ended, and `"more?"` whether there is more to do, with a
    `"continuation"`.

    ## Examples

        {:ok, report} = FerricStore.SDK.Flow.retention_cleanup(client, %{limit: 1_000})
        {report["flows"], report["more?"]}
    """,
    step_continue: """
    Moves a claimed Flow to its next state and keeps hold of it.

    Use `FerricStore.Flow.advance/3` in its place, or `FerricStore.Flow.step/3` to store a
    result too. They do the same, and find out what happened when the answer gets lost.

    Takes `:id`, `:lease_token`, `:fencing_token`, `:from_state` (the `"run_state"` of the job)
    and `:to_state`, all required, `:partition_key`, `:lease_ms`, `:worker` and `:payload`.
    Returns `{:ok, flow}` with new tokens.

    ## Examples

        [job] = FerricStore.Flow.claim_due(client, "order", worker: "w1", include_state: true)
        job = FerricStore.Flow.advance(client, job, to_state: "packed")
        job["run_state"]
    """,
    start_and_claim: """
    Makes a Flow that you already hold.

    For work that starts where it is asked for, such as in a request handler, when you still
    want its steps on record and another worker to pick it up if you crash. It saves the round
    trip of a claim.

      * `:id`, `:type` - as in `create/3`. Required.
      * `:initial_state` - the first state. If the lease runs out, the Flow is due in it.
        Required.
      * `:worker` - your name. Required.
      * `:lease_ms` - how long you hold it, `30_000` unless given.
      * the other fields of `create/3`, except `:run_at_ms` and `:idempotent`.

    Returns `{:ok, flow}`, with the tokens to finish it.

    ## Examples

        {:ok, job} =
          FerricStore.SDK.Flow.start_and_claim(client, %{
            id: "chat-1",
            type: "chat",
            initial_state: "answer",
            worker: "web-1",
            payload: "Where is my order?"
          })

        "OK" =
          FerricStore.Flow.complete(client, job["id"],
            partition_key: job["partition_key"],
            lease_token: job["lease_token"],
            fencing_token: job["fencing_token"],
            result: "It arrives today."
          )
    """,
    run_steps_many: """
    Writes down many Flows that are already done, with their steps.

    Nothing works on them in between. Use it to load finished work with its history from
    another system, or to measure a server.

      * `:type`, `:worker` - as in the commands above. Required.
      * `:states` - the steps, in order; or `:steps`, a number up to 1,000, for steps named
        `step_1`, `step_2` and so on. One of the two is required.
      * `:items` - for each Flow a map with `:id` and `:partition_key`. The partition goes
        here and not beside `:items`. Up to 100,000 items, and as many items times steps.
        Required.
      * `:payload`, `:result` - the same for all.
      * `:lease_ms`, `:retention_ttl_ms` - as in the commands above.

    Returns `{:ok, "OK"}`.

    ## Examples

        {:ok, "OK"} =
          FerricStore.SDK.Flow.run_steps_many(client, %{
            type: "import",
            worker: "migration",
            states: ["extract", "load"],
            result: "ok",
            items: [%{id: "day-1", partition_key: "2026"}, %{id: "day-2", partition_key: "2026"}]
          })
    """,
    schedule_create: """
    Makes a schedule: a Flow every minute, every weekday at nine, or once next Tuesday.

    The server keeps it, so it goes on after a restart and needs no cron on some machine. Each
    time it is due it makes one Flow, the *target*, which a worker claims like any other. For
    one piece of work at a later time you need no schedule: give the Flow a `:run_at_ms`.

    When, one of these:

      * `:cron` - five fields: minute, hour, day of month, month, day of week.
        `"0 9 * * MON-FRI"` is nine o'clock on weekdays.
      * `:every_ms` - again and again, this far apart, from now or from `:start_at_ms`. For
        all the times that it missed while the server was down it makes one Flow.
      * `:delay_ms` - once, this long from now.
      * `:at_ms` - once, at this time.

    And:

      * `:id` - the name of the schedule. Required.
      * `:target` - the Flow to make, a map: `:type` (required), `:state`, `:payload`,
        `:values`, `:payload_ref`, `:partition_key`, `:priority`, `:correlation_id`, and
        `:id_prefix`. Its ids are `<prefix>:<time>:<count>`, where the prefix is the id of the
        schedule unless given. A schedule that runs once may give the `:id` itself. Payload and
        values together are at most 8 KiB.
      * `:timezone` - for `:cron`, such as `"Europe/Rome"`; it follows summer time.
        `"Etc/UTC"` unless given.
      * `:start_at_ms`, `:end_at_ms` - not before and not after these times.
      * `:max_fires` - end after this many.
      * `:overlap_policy` - when the last Flow has not ended yet: `"allow"` (the default) makes
        the next one all the same, `"skip"` leaves this time out, `"queue_after_previous"` makes
        it once the last one ended, `"fail_schedule"` stops the schedule for a person to look at.
      * `:overlap_retry_ms` - with `"queue_after_previous"`: how long to wait before looking
        again, `1_000` unless given. It doubles with each look, up to 30 seconds.
      * `:overwrite` - `true` replaces a schedule of this id. Otherwise that is refused, so give
        it when you create schedules at every start of your application.
      * `:expected_state`, `:expected_version` - with `:overwrite`: only if it is still this.

    Returns `{:ok, schedule}`; the fields are explained at `schedule_get/3`.

    ## Examples

        # Look into the mailbox every minute, but never twice at once.
        {:ok, schedule} =
          FerricStore.SDK.Flow.schedule_create(client, %{
            id: "mailbox",
            every_ms: 60_000,
            overlap_policy: "skip",
            overwrite: true,
            target: %{type: "check_mail"}
          })

        schedule["next_run_at_ms"]
    """,
    schedule_get: """
    Reads one schedule by its `:id`.

    Returns `{:ok, schedule}`, or `{:ok, nil}` when there is none. It has what the schedule was
    made with, and:

      * `"state"` - `active`, `paused`, `running` (making a Flow just now), `completed`,
        `failed` or `cancelled`.
      * `"next_run_at_ms"` - when it is next due.
      * `"fire_count"`, `"last_fire_at_ms"`, `"last_target_id"` - how many Flows it made, and
        the last one.
      * `"skipped_count"`, `"coalesced_count"` - how many times were left out because the last
        Flow had not ended, and how many missed ones were made up for by one Flow.
      * `"last_planning_error"` - why the next time could not be found.
      * `"end_reason"` - why it ended: `one_shot_fired`, `max_fires`, `end_at_ms` or
        `timestamp_limit`.
      * `"version"` - for `:expected_version`.

    ## Examples

        {:ok, schedule} = FerricStore.SDK.Flow.schedule_get(client, %{id: "daily-report"})
        {schedule["state"], schedule["last_fire_at_ms"]}
    """,
    schedule_delete: """
    Ends a schedule. The Flows that it made stay.

    Takes `:id` (required), `:expected_state` and `:expected_version`. Returns `{:ok, "OK"}`.
    It can still be read for a while, in the state `cancelled`. To stop it only for a while use
    `schedule_pause/3`.

    ## Examples

        {:ok, "OK"} = FerricStore.SDK.Flow.schedule_delete(client, %{id: "daily-report"})
    """,
    schedule_fire_due: """
    Makes the Flows of every schedule that is due.

    The server does this by itself, all the time; use it in tests.

      * `:limit` - at most this many schedules, `100` unless given.
      * `:worker` - your name, that of the server unless given.
      * `:lease_ms` - how long a schedule may take to make its Flow, `30_000` unless given.

    Returns `{:ok, report}`: how many it looked at (`"claimed"`), how many Flows it made
    (`"fired"`), left out (`"skipped"`) or made up for (`"coalesced"`), and the `"errors"`.

    ## Examples

        {:ok, report} = FerricStore.SDK.Flow.schedule_fire_due(client)
        {report["fired"], report["errors"]}
    """,
    schedule_list: """
    Lists schedules, the soonest due first.

      * `:state` - only this state, or `"all"`. `"active"` unless given.
      * `:kind`, `:target_type`, `:timezone` - only these. A kind is `"cron"`, `"interval"`,
        `"delay"` or `"one_shot"`.
      * `:from_ms`, `:to_ms` - due between two times.
      * `:count` - at most this many, up to 1,000, `100` unless given.
      * `:rev` - `true` puts the latest first.

    Returns `{:ok, schedules}`; the fields are explained at `schedule_get/3`.

    ## Examples

        {:ok, schedules} = FerricStore.SDK.Flow.schedule_list(client, %{target_type: "report"})
        for schedule <- schedules, do: {schedule["id"], schedule["next_run_at_ms"]}
    """,
    schedule_fire: """
    Makes the Flow of a schedule now, without waiting for its time.

    For a "run now" button, or to try a new schedule. Takes `:id` (required) and `:fire_at_ms`,
    to make it as if it were that time.

    Returns `{:ok, fired}` with `"target_id"`, the Flow that it made, `"fired"` and the
    `"schedule"`.

    ## Examples

        {:ok, %{"target_id" => flow_id}} =
          FerricStore.SDK.Flow.schedule_fire(client, %{id: "daily-report"})

        FerricStore.Flow.get(client, flow_id)["state"]
    """,
    schedule_pause: """
    Stops a schedule until `schedule_resume/3`, for example while the system it calls is down.

    Takes `:id` (required), `:expected_state` and `:expected_version`. Returns
    `{:ok, schedule}` in the state `paused`.

    ## Examples

        {:ok, %{"state" => "paused"}} =
          FerricStore.SDK.Flow.schedule_pause(client, %{id: "daily-report"})
    """,
    schedule_resume: """
    Lets a paused schedule go on, from the next time that it is due.

    Takes `:id` (required), `:expected_state` and `:expected_version`. Returns
    `{:ok, schedule}` in the state `active`.

    ## Examples

        {:ok, %{"state" => "active"}} =
          FerricStore.SDK.Flow.schedule_resume(client, %{id: "daily-report"})
    """,
    stats: """
    Counts the Flows of a type in one state, or with given attributes.

      * `:type` - required.
      * `:state` - any state, those of your own too, `"queued"` unless given. `"any"` counts all
        of them and needs `:attributes` that the policy of the type indexes; see
        `:indexed_attributes` in `FerricStore.Flow.policy_set/3`.
      * `:attributes` - a map: only Flows with these.
      * `:partition_key` - only this partition; unless given, the Flows made without one.

    Returns `{:ok, %{"count" => count}}`, with the `"type"`, the `"state"` and the
    `"attributes"` again.

    ## Examples

        {:ok, stats} = FerricStore.SDK.Flow.stats(client, %{type: "order", state: "paid"})
        stats["count"]
    """,
    attributes: """
    Lists the attributes that Flows of a type have, and how many have each.

    To fill the filter menu of a dashboard. Only attributes that the policy of the type indexes
    are listed; see `:indexed_attributes` in `FerricStore.Flow.policy_set/3`.

      * `:type` - required.
      * `:state` - `"queued"` unless given; `"any"` looks at every state.
      * `:count` - at most this many, up to 1,000, `100` unless given.
      * `:partition_key` - only this partition.

    Returns `{:ok, attributes}`, each a map with `"name"` and `"count"`, the most used first.

    ## Examples

        {:ok, attributes} = FerricStore.SDK.Flow.attributes(client, %{type: "ticket", state: "any"})
        for attribute <- attributes, do: {attribute["name"], attribute["count"]}
    """,
    attribute_values: """
    Lists the values of one attribute, and how many Flows have each: how many tickets for each
    region.

    Takes `:type` and `:attribute`, both required, and `:state`, `:count` and `:partition_key`
    as in `attributes/3`. The policy of the type must index the attribute.

    Returns `{:ok, values}`, each a map with `"value"` and `"count"`, the most used first.

    ## Examples

        {:ok, regions} =
          FerricStore.SDK.Flow.attribute_values(client, %{
            type: "ticket",
            attribute: "region",
            state: "any"
          })

        for region <- regions, do: {region["value"], region["count"]}
    """,
    effect_reserve: """
    Writes down that this Flow is about to do something outside, such as charging a card.

    A worker can crash after it charged the card and before it said so. The next worker then
    does the same Flow again, and must know. So reserve the effect, do it, and then call
    `effect_confirm/3` or `effect_fail/3`. The Flow must be claimed, by you.

      * `:id`, `:lease_token`, `:fencing_token` - from the claim. Required.
      * `:partition_key` - the partition of the Flow.
      * `:effect_key` - the name of the effect in this Flow, such as `"charge"`. Required.
      * `:effect_type` - what kind it is, such as `"payment"`. Required.
      * `:operation_digest` - a hash of what will be done: the amount, the address. The same key
        with another digest is refused. Required.
      * `:idempotency_key` - the key that you give the other system. Required.

    Returns `{:ok, effect}`. Its `"decision"` is `"reserved"` when you are the first: do it. It
    is `"already_reserved"` when an earlier try got this far; `"status"` tells how far, and if
    it is still `"reserved"`, ask the other system whether it happened.

    ## Examples

        {:ok, effect} =
          FerricStore.SDK.Flow.effect_reserve(client, %{
            id: job["id"],
            partition_key: job["partition_key"],
            lease_token: job["lease_token"],
            fencing_token: job["fencing_token"],
            effect_key: "charge",
            effect_type: "payment",
            operation_digest: Base.encode16(:crypto.hash(:sha256, "40 EUR")),
            idempotency_key: job["id"] <> ":charge"
          })

        if effect["decision"] == "reserved" do
          MyApp.Payments.charge(job["id"], idempotency_key: effect["idempotency_key"])
        end
    """,
    effect_confirm: """
    Says that a reserved effect was done.

    Takes `:id`, `:partition_key`, `:lease_token`, `:fencing_token` and `:effect_key` as in
    `effect_reserve/3`, and:

      * `:external_id` - what the other system calls it, such as the id of the charge.
      * `:latency_ms` - how long it took.

    Returns `{:ok, effect}`. Said twice, its `"decision"` is `"already_applied"`.

    ## Examples

        {:ok, %{"status" => "confirmed"}} =
          FerricStore.SDK.Flow.effect_confirm(client, %{
            id: job["id"],
            partition_key: job["partition_key"],
            lease_token: job["lease_token"],
            fencing_token: job["fencing_token"],
            effect_key: "charge",
            external_id: "ch_9"
          })
    """,
    effect_fail: """
    Says that a reserved effect was tried and did not happen.

    Takes the fields of `effect_confirm/3`, and `:error` for what went wrong. It is final: to
    try again, reserve an effect with another key. Returns `{:ok, effect}`.

    ## Examples

        {:ok, %{"status" => "failed"}} =
          FerricStore.SDK.Flow.effect_fail(client, %{
            id: job["id"],
            partition_key: job["partition_key"],
            lease_token: job["lease_token"],
            fencing_token: job["fencing_token"],
            effect_key: "charge",
            error: "the card was declined"
          })
    """,
    effect_compensate: """
    Says that a reserved effect was undone, such as a room that was held and let go.

    Takes the fields of `effect_confirm/3`, and `:reason`. Only for an effect that is still
    reserved: one that was confirmed or failed is final. To pay money back, reserve a new
    effect such as `"refund"`. Returns `{:ok, effect}`.

    ## Examples

        {:ok, %{"status" => "compensated"}} =
          FerricStore.SDK.Flow.effect_compensate(client, %{
            id: job["id"],
            partition_key: job["partition_key"],
            lease_token: job["lease_token"],
            fencing_token: job["fencing_token"],
            effect_key: "charge",
            reason: "the customer cancelled"
          })
    """,
    effect_get: """
    Reads one effect of a Flow. It needs no lease.

    Takes `:id` and `:effect_key`, both required, and `:partition_key`. Returns
    `{:ok, effect}`, or `{:ok, nil}` when it was never reserved. `"status"` is `reserved`,
    `confirmed`, `failed` or `compensated`.

    ## Examples

        case FerricStore.SDK.Flow.effect_get(client, %{id: "order-1001", effect_key: "charge"}) do
          {:ok, nil} -> :never_tried
          {:ok, effect} -> {effect["status"], effect["external_id"]}
        end
    """,
    governance_ledger: """
    Lists everything that was decided about the effects of one Flow, for an audit.

      * `:id` - required.
      * `:partition_key` - the partition of the Flow.
      * `:limit` - at most this many, up to 1,000, `100` unless given.
      * `:rev` - `true` puts the newest first.
      * `:from_ms`, `:to_ms` - between two times.

    Returns `{:ok, entries}`, each with `"kind"` (such as `effect_reserved`), `"effect_key"`,
    `"status"` and `"at_ms"`; refusals are in it too.

    ## Examples

        {:ok, entries} = FerricStore.SDK.Flow.governance_ledger(client, %{id: "order-1001"})
        for entry <- entries, do: {entry["at_ms"], entry["kind"], entry["effect_key"]}
    """,
    approval_request: """
    Asks a person something, on record: may this refund go out?

    Let the Flow ask, and move it to a state such as `awaiting_approval` that no worker claims.
    Your screen lists what is pending with `approval_list/3`, the person decides, and your code
    then moves the Flow on with `signal/3`; the approval itself moves nothing.

      * `:id` - the id of the approval itself. Required.
      * `:scope` - what it is about, such as `"refunds"`. Required.
      * `:flow_id` - the Flow that asks. Required.
      * `:reason`, `:requested_by` - why, and who asks.
      * `:assignees` - a list of who may decide. It is for your screen: the server does not
        check it.
      * `:timeout_ms` or `:expires_at_ms` - when it is too late to answer. Never unless given.
      * `:policy_hash`, `:policy_version` - notes on the rule that made you ask.

    Returns `{:ok, approval}` with the `"status"` `"pending"`.

    ## Examples

        {:ok, %{"status" => "pending"}} =
          FerricStore.SDK.Flow.approval_request(client, %{
            id: "refund-7",
            flow_id: "order-1001",
            scope: "refunds",
            reason: "over 100 EUR",
            assignees: ["ann", "bob"],
            timeout_ms: 86_400_000
          })
    """,
    approval_approve: """
    Records a yes to an approval.

    Takes `:id` and `:approver`, both required, and `:reason`. The first answer counts: a second
    one that differs is refused with the code `GOVERNANCE_CONFLICT`.

    Returns `{:ok, approval}`. It moves no Flow, so signal the Flow afterwards.

    ## Examples

        {:ok, %{"status" => "approved", "flow_id" => flow_id}} =
          FerricStore.SDK.Flow.approval_approve(client, %{id: "refund-7", approver: "ann"})

        FerricStore.Flow.signal(client, flow_id,
          signal: "refund_approved",
          if_state: "awaiting_approval",
          transition_to: "refund"
        )
    """,
    approval_reject: """
    Records a no to an approval.

    Takes `:id` and `:approver`, both required, and `:reason`. The first answer counts, as in
    `approval_approve/3`. Returns `{:ok, approval}`.

    ## Examples

        {:ok, %{"status" => "rejected"}} =
          FerricStore.SDK.Flow.approval_reject(client, %{
            id: "refund-7",
            approver: "bob",
            reason: "no receipt"
          })
    """,
    approval_get: """
    Reads one approval by its `:id`.

    Returns `{:ok, approval}`, or `{:ok, nil}` when there is none. `"status"` is `pending`,
    `approved`, `rejected` or `expired`; `"decided_by"`, `"decided_at_ms"` and
    `"decision_reason"` tell who decided.

    ## Examples

        {:ok, approval} = FerricStore.SDK.Flow.approval_get(client, %{id: "refund-7"})
        {approval["status"], approval["decided_by"]}
    """,
    approval_list: """
    Lists approvals, the newest first: what a person has to look at.

      * `:status`, `:scope`, `:flow_id` - only these.
      * `:limit` - at most this many, up to 1,000, `100` unless given.

    Returns `{:ok, approvals}`; the fields are explained at `approval_get/3`.

    ## Examples

        {:ok, pending} =
          FerricStore.SDK.Flow.approval_list(client, %{status: "pending", scope: "refunds"})

        for approval <- pending, do: {approval["id"], approval["reason"]}
    """,
    circuit_open: """
    Tells all workers to leave a service alone for a while.

    A circuit is a switch that all of them can see. Open it when a service is down; workers that
    look at it first with `circuit_get/3` then do not call the service. The server does not
    watch your calls: you open and close it.

      * `:scope` - the service, such as `"payments"`. Required.
      * `:open_ms` - how long until a worker may try again, `30_000` unless given.
      * `:failure_threshold`, `:window_ms`, `:min_calls`, `:failure_rate_pct`,
        `:latency_threshold_ms`, `:error_classes`, `:half_open_max_probes`,
        `:half_open_success_threshold` - your rules for opening it, kept with it so that every
        worker reads the same ones. The server does nothing with them.

    Returns `{:ok, circuit}`.

    ## Examples

        {:ok, %{"status" => "open"}} =
          FerricStore.SDK.Flow.circuit_open(client, %{scope: "payments", open_ms: 60_000})
    """,
    circuit_close: """
    Tells all workers that a service is back.

    Takes `:scope` (required). Returns `{:ok, circuit}`.

    ## Examples

        {:ok, %{"status" => "closed"}} =
          FerricStore.SDK.Flow.circuit_close(client, %{scope: "payments"})
    """,
    circuit_get: """
    Reads a circuit, before you call the service.

    Takes `:scope` (required). Returns `{:ok, circuit}`, or `{:ok, nil}` when it was never
    opened. `"status"` is `open` or `closed`.

    ## Examples

        case FerricStore.SDK.Flow.circuit_get(client, %{scope: "payments"}) do
          {:ok, %{"status" => "open"} = circuit} -> {:leave_it_alone_for, circuit["open_ms"]}
          {:ok, _closed_or_never_opened} -> :call_it
        end
    """,
    budget_reserve: """
    Sets some of a budget aside before you spend it, or says that it is used up.

    A budget is so much of something in a window of time: 100 EUR a day, a million tokens an
    hour. Reserve what a call may cost, make the call, then say with `budget_commit/3` what it
    did cost. So ten workers together stay under the budget, also while their calls still run.

      * `:scope` - the name of the budget. Required.
      * `:amount` - how much to set aside, 1 or more, in any whole unit: cents, tokens.
        Required.
      * `:limit`, `:window_ms` - how much there is, and in how long. Needed the first time.
      * `:reservation_id` - your name for this reservation. The same one again reserves nothing
        more, so it is safe to repeat. The server makes one up unless given.

    Returns `{:ok, budget}` with `"used"`, `"remaining"` and the `"reservation_id"`. When there
    is not that much left, it is `{:error, %{"code" => "GOVERNANCE_BUDGET_EXHAUSTED"}}`, with
    `"retry_after_ms"`: when the budget starts anew.

    ## Examples

        {:ok, budget} =
          FerricStore.SDK.Flow.budget_reserve(client, %{
            scope: "llm-tokens",
            limit: 1_000_000,
            window_ms: 3_600_000,
            amount: 4_000,
            reservation_id: "call-1"
          })

        budget["remaining"]
    """,
    budget_commit: """
    Says what a reserved call really cost. What was not used is free again.

      * `:scope`, `:reservation_id` - the reservation. Required.
      * `:actual_amount` - what it cost. It may be more than was reserved. Required.
      * `:usage` - notes of your own as a map, such as the model.

    Returns `{:ok, budget}`.

    ## Examples

        {:ok, budget} =
          FerricStore.SDK.Flow.budget_commit(client, %{
            scope: "llm-tokens",
            reservation_id: "call-1",
            actual_amount: 2_750
          })

        budget["remaining"]
    """,
    budget_release: """
    Gives a reservation back: the call was never made.

    Takes `:scope` and `:reservation_id`, both required. Returns `{:ok, budget}`.

    ## Examples

        {:ok, %{"status" => "released"}} =
          FerricStore.SDK.Flow.budget_release(client, %{scope: "llm-tokens", reservation_id: "call-1"})
    """,
    budget_get: """
    Reads one budget by its `:scope`.

    Returns `{:ok, budget}` with `"limit"`, `"used"`, `"remaining"`, `"window_ms"` and
    `"window_start_ms"`, or `{:ok, nil}` when nothing was ever reserved.

    ## Examples

        {:ok, budget} = FerricStore.SDK.Flow.budget_get(client, %{scope: "llm-tokens"})
        if budget["remaining"] < 10_000, do: MyApp.Alerts.send("tokens run out", budget)
    """,
    budget_list: """
    Lists budgets, for an operator's page.

    Takes `:limit` (up to 1,000, `100` unless given) and `:scope`. Returns `{:ok, budgets}`;
    the fields are explained at `budget_get/3`.

    ## Examples

        {:ok, budgets} = FerricStore.SDK.Flow.budget_list(client)
        for budget <- budgets, do: {budget["scope"], budget["remaining"]}
    """,
    limit_lease: """
    Takes credits of a limit for this process, or keeps those it has.

    A limit is how many of something may run at once, such as connections to an old database.
    It is a number of credits: a process leases some, spends one with `limit_spend/3` for each
    thing that it starts, and gives it back with `limit_release/3`. Credits of a process that
    dies come back when its lease runs out.

    To limit how many Flows of a type run at once, set a limit in the policy; see `policy_set/3`.

      * `:scope` - the name of the limit. Required.
      * `:shard_id` - who is asking: a number from 0, below the number of shards of the server.
        Required.
      * `:amount` - how many credits, 1 to 1,000. Required.
      * `:ttl_ms` - how long they are yours unless you ask again. Required.
      * `:limit` - how many there are in all. Needed the first time.

    Returns `{:ok, answer}`: `"lease"` is what this process has (`"available"`, `"in_use"`,
    `"expires_at_ms"`), `"owner"` the whole limit (`"limit"`, `"free"`).

    ## Examples

        {:ok, %{"lease" => lease}} =
          FerricStore.SDK.Flow.limit_lease(client, %{
            scope: "old-db",
            limit: 20,
            shard_id: 0,
            amount: 5,
            ttl_ms: 60_000
          })

        lease["available"]
    """,
    limit_spend: """
    Uses credits that `limit_lease/3` took, for something that starts now.

    Takes `:scope`, `:shard_id`, `:amount` and `:ttl_ms`, all required, as there. Returns
    `{:ok, answer}` with `"reservation_ids"`: keep them for `limit_release/3`. When no credit is
    left it is `{:error, %{"code" => "GOVERNANCE_LIMIT_EXCEEDED"}}`.

    ## Examples

        {:ok, %{"reservation_ids" => ids}} =
          FerricStore.SDK.Flow.limit_spend(client, %{
            scope: "old-db",
            shard_id: 0,
            amount: 1,
            ttl_ms: 60_000
          })

        # Use the database here, then give the credit back.
        FerricStore.SDK.Flow.limit_release(client, %{scope: "old-db", shard_id: 0, reservation_ids: ids})
    """,
    limit_release: """
    Gives spent credits back: the thing has ended.

    Takes `:scope`, `:shard_id` and `:reservation_ids` (from `limit_spend/3`), all required.
    Returns `{:ok, limit}`.

    ## Examples

        {:ok, %{"reservation_ids" => ids}} =
          FerricStore.SDK.Flow.limit_spend(client, %{
            scope: "old-db",
            shard_id: 0,
            amount: 1,
            ttl_ms: 60_000
          })

        {:ok, limit} =
          FerricStore.SDK.Flow.limit_release(client, %{
            scope: "old-db",
            shard_id: 0,
            reservation_ids: ids
          })

        limit["free"]
    """,
    limit_get: """
    Reads one limit by its `:scope`.

    Returns `{:ok, limit}` with `"limit"`, `"free"` and the `"leases"` by process, or
    `{:ok, nil}`.

    ## Examples

        {:ok, limit} = FerricStore.SDK.Flow.limit_get(client, %{scope: "old-db"})
        {limit["free"], limit["limit"]}
    """,
    limit_list: """
    Lists limits, those of policies too: their names start with `flow-running:`.

    Takes `:limit` (how many to list, up to 1,000, `100` unless given) and `:scope`. Returns
    `{:ok, limits}`; the fields are explained at `limit_get/3`.

    ## Examples

        {:ok, limits} = FerricStore.SDK.Flow.limit_list(client)
        for limit <- limits, do: {limit["scope"], limit["free"]}
    """,
    governance_overview: """
    Reads approvals, budgets, limits and circuits together, for an operator's page.

    Takes `:limit` (how many of each), `:scope`, `:status` and `:flow_id`. Returns
    `{:ok, overview}` with `"approvals"`, `"budgets"`, `"limits"`, `"circuits"` and their
    `"counts"`.

    ## Examples

        {:ok, overview} = FerricStore.SDK.Flow.governance_overview(client, %{limit: 20})
        {overview["counts"]["pending_approvals"], overview["counts"]["open_circuits"]}
    """,
    fork: """
    Makes copies of a Flow from an earlier point. `FerricStore.Flow.Fork.fork/3` is the
    comfortable form, and explains what it is for.

    Takes `:id`, `:to_event`, `:group` and `:arm`, all required, and `:count`, `:ttl_ms`,
    `:attributes`, `:run_at_ms`, `:expected_version` and `:partition_key`. Returns
    `{:ok, fork}` with the `"ids"`, the `"type"` and the `"partition_key"` of the copies.

    ## Examples

        {:ok, [[created, _fields] | _later]} = FerricStore.SDK.Flow.history(client, %{id: "chat-1"})

        {:ok, %{"ids" => [_copy]}} =
          FerricStore.SDK.Flow.fork(client, %{
            id: "chat-1",
            to_event: created,
            group: "tone",
            arm: "short"
          })
    """,
    fork_get: """
    Reads how far the copies of an experiment have come. `FerricStore.Flow.Fork.get/3` is the
    comfortable form.

    Takes `:group` (required). Returns `{:ok, experiment}`, whose `"arms"` have `"counts"` by
    state and `"runs"`.

    ## Examples

        {:ok, %{"arms" => arms}} = FerricStore.SDK.Flow.fork_get(client, %{group: "tone"})
        for {arm, %{"counts" => counts}} <- arms, do: {arm, counts}
    """,
    fork_cancel: """
    Cancels every copy of an experiment that has not ended. `FerricStore.Flow.Fork.cancel/3` is
    the comfortable form.

    Takes `:group` (required) and `:reason`. Returns `{:ok, report}` with `"cancelled"`, the
    ids, `"already_terminal"` and `"failed"`.

    ## Examples

        {:ok, %{"failed" => []}} =
          FerricStore.SDK.Flow.fork_cancel(client, %{group: "tone", reason: "short wins"})
    """,
    release: """
    Hands a claimed Flow back without spending an attempt. The same as
    `FerricStore.Flow.release/3`, with the fields as a map.

    Takes `:id`, `:lease_token` and `:fencing_token`, all required, `:partition_key`,
    `:reason` and `:run_at_ms`. Returns `{:ok, "OK"}`.

    ## Examples

        {:ok, "OK"} =
          FerricStore.SDK.Flow.release(client, %{
            id: job["id"],
            partition_key: job["partition_key"],
            lease_token: job["lease_token"],
            fencing_token: job["fencing_token"],
            reason: "shutting down"
          })
    """,
    release_many: """
    Hands many claimed Flows back at once. The same as `FerricStore.Flow.release_many/3`, with
    the fields as a map.

    Takes `:items` as in `complete_many/3` (required), `:partition_key`, `:independent`,
    `:reason` and `:run_at_ms`. Returns `{:ok, "OK"}`, or `{:ok, answers}` with `"ok"` or
    `["error", message]` for each.

    ## Examples

        items = for job <- jobs, do: Map.take(job, ["id", "partition_key", "lease_token", "fencing_token"])

        {:ok, _answers} =
          FerricStore.SDK.Flow.release_many(client, %{items: items, reason: "shutting down"})
    """,
    worker_heartbeat: """
    Registers a live worker in a pool and returns its assigned partitions (`FLOW.WORKER_HEARTBEAT`,
    `ferricstore2` `v0.2.18`+). `FerricStore.Flow.Workers.heartbeat/5` is the typed wrapper.

    Takes `:pool`, `:worker`, and `:partition_keys` (1..1,024 names), plus optional `:ttl_ms`
    (`1_000..600_000`). Leader-routed.

    ## Examples

        {:ok, beat} =
          FerricStore.SDK.Flow.worker_heartbeat(client, %{
            pool: "render",
            worker: "gpu-1",
            partition_keys: ["anime", "photo"],
            ttl_ms: 30_000
          })

        beat["assigned_partitions"]
    """,
    worker_leave: """
    Removes a worker from a pool immediately (`FLOW.WORKER_LEAVE`, `ferricstore2` `v0.2.18`+).
    `FerricStore.Flow.Workers.leave/4` is the typed wrapper.

    Takes `:pool` and `:worker`. Leader-routed. Returns `{:ok, "OK"}`.

    ## Examples

        {:ok, "OK"} =
          FerricStore.SDK.Flow.worker_leave(client, %{pool: "render", worker: "gpu-1"})
    """,
    workers: """
    Lists live workers in a pool (`FLOW.WORKERS`, `ferricstore2` `v0.2.18`+).
    `FerricStore.Flow.Workers.list/3` is the typed wrapper.

    Takes `:pool` and optional `:limit` (`1..1_000`). Leader-routed.

    ## Examples

        {:ok, pool} = FerricStore.SDK.Flow.workers(client, %{pool: "render", limit: 50})
        pool["count"]
    """,
    archive_status: """
    Reads S3 archive totals, waiting backlog, and last error (`FLOW.ARCHIVE.STATUS`,
    `ferricstore2` `v0.2.18`+). `FerricStore.Flow.Archive.status/2` is the typed wrapper.

    Takes optional `:objects` (`true`/`false`). Leader-routed.

    ## Examples

        {:ok, status} = FerricStore.SDK.Flow.archive_status(client, %{objects: false})
        status["configured"]
    """,
    archive_get: """
    Reads one archived Flow from S3 (`FLOW.ARCHIVE.GET`, `ferricstore2` `v0.2.18`+).
    `FerricStore.Flow.Archive.get/3` is the typed wrapper.

    Takes `:id` (required), `:partition_key`, `:from_ms`, `:to_ms`, `:history` (`0..10_000`),
    and `:max_bytes`. Returns `{:ok, nil}` only when no pack holds the Flow.

    ## Examples

        {:ok, flow} =
          FerricStore.SDK.Flow.archive_get(client, %{id: "invoice-7", partition_key: "acme"})

        flow["state"]
    """,
    archive_list: """
    Lists archived Flows of a type from pack indexes (`FLOW.ARCHIVE.LIST`, `ferricstore2`
    `v0.2.18`+). `FerricStore.Flow.Archive.list/3` and `stream/3` are the typed wrappers.

    Takes `:type` (required), `:partition_key`, `:state`, `:from_ms`, `:to_ms`, `:limit`
    (`1..1_000`), and `:cursor`.

    ## Examples

        {:ok, page} =
          FerricStore.SDK.Flow.archive_list(client, %{type: "invoice", limit: 100})

        _summary = {length(page["flows"]), page["cursor"]}
    """,
    archive_restore: """
    Restores one archived Flow back onto the node (`FLOW.ARCHIVE.RESTORE`, `ferricstore2`
    `v0.2.18`+). `FerricStore.Flow.Archive.restore/3` is the typed wrapper.

    Takes `:id` (required), `:partition_key`, `:from_ms`, `:to_ms`, and `:retention_ttl_ms`.
    Leader-routed.

    ## Examples

        {:ok, flow} =
          FerricStore.SDK.Flow.archive_restore(client, %{
            id: "invoice-7",
            partition_key: "acme",
            retention_ttl_ms: 86_400_000
          })

        flow["state"]
    """,
    archive_erase: """
    Permanently erases a Flow from every archive pack (`FLOW.ARCHIVE.ERASE`, `ferricstore2`
    `v0.2.18`+). `FerricStore.Flow.Archive.erase/3` is the typed wrapper.

    Takes `:id` (required), `:partition_key`, `:from_ms`, and `:to_ms`. Defaults `:timeout`
    to `60_000` ms. Leader-routed.

    ## Examples

        {:ok, erased} =
          FerricStore.SDK.Flow.archive_erase(client, %{id: "invoice-7", partition_key: "acme"})

        erased["flows"]
    """
  }

  for {function, opcode_name} <- @flow_commands,
      function not in [:policy_set, :policy_get, :query, :reclaim, :archive_erase] do
    if function == :step_continue,
      do: @deprecated("Use FerricStore.Flow.advance/3 or FerricStore.Flow.step/3")

    @doc Map.fetch!(@command_docs, function)
    def unquote(function)(client, payload \\ %{}, opts \\ []) do
      request(client, unquote(opcode_name), payload, opts)
    end
  end

  @doc Map.fetch!(@command_docs, :reclaim)
  @spec reclaim(pid(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def reclaim(client, payload \\ %{}, opts \\ []) do
    if is_map(payload) and
         (Map.has_key?(payload, :prefer_states) or Map.has_key?(payload, "prefer_states")) do
      {:error, {:invalid_flow_option, :reclaim, :prefer_states, :not_supported_for_reclaim}}
    else
      request(client, :flow_reclaim, payload, opts)
    end
  end

  @doc Map.fetch!(@command_docs, :archive_erase)
  @spec archive_erase(pid(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def archive_erase(client, payload \\ %{}, opts \\ []) do
    request(client, :flow_archive_erase, payload, Keyword.put_new(opts, :timeout, 60_000))
  end

  @doc """
  Finds or counts Flows with a query. The same as `FerricStore.Flow.query/4`, which explains
  it.

  Returns `{:ok, result}` with a `FerricStore.Flow.QueryResult`, or `{:error, reason}`; a
  `FerricStore.Flow.QueryError` when the server refuses the query.

  ## Examples

      {:ok, result} =
        FerricStore.SDK.Flow.query(
          client,
          "FROM runs WHERE partition_key = @shop AND state = 'paid' RETURN COUNT",
          %{"shop" => "shop-7"}
        )

      result.count
  """
  @spec query(pid(), binary(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def query(client, query, params \\ %{}, opts \\ []),
    do: QueryRequest.query(client, query, params, opts)

  @doc """
  Says how the server would answer a query. The same as `FerricStore.Flow.explain/4`.

  Returns `{:ok, plan}` with a `FerricStore.Flow.QueryExplainResult`, or `{:error, reason}`.

  ## Examples

      {:ok, plan} =
        FerricStore.SDK.Flow.explain(
          client,
          "FROM runs WHERE partition_key = @shop AND state = 'paid' RETURN COUNT",
          %{"shop" => "shop-7"}
        )

      plan.plan["residual_predicates"]
  """
  @spec explain(pid(), binary(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def explain(client, query, params \\ %{}, opts \\ []),
    do: QueryRequest.explain(client, query, params, opts)

  @doc """
  Runs a query and says what it cost. The same as `FerricStore.Flow.explain_analyze/4`.

  Returns `{:ok, report}` with a `FerricStore.Flow.QueryExplainResult`, or
  `{:error, reason}`.

  ## Examples

      {:ok, report} =
        FerricStore.SDK.Flow.explain_analyze(
          client,
          "FROM runs WHERE partition_key = @shop AND state = 'paid' RETURN COUNT",
          %{"shop" => "shop-7"}
        )

      report.actual.scanned_entries
  """
  @spec explain_analyze(pid(), binary(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def explain_analyze(client, query, params \\ %{}, opts \\ []),
    do: QueryRequest.explain_analyze(client, query, params, opts)

  @doc """
  Says which indexes answer queries. The same as `FerricStore.Flow.query_indexes/3`.

  `index_id` picks one; `nil` means all. Returns `{:ok, status}` with a
  `FerricStore.Flow.QueryIndexStatus`, or `{:error, reason}`.

  ## Examples

      {:ok, status} = FerricStore.SDK.Flow.query_indexes(client)
      for index <- status.indexes, do: {index.id, index.queryable}
  """
  @spec query_indexes(pid(), binary() | nil, keyword()) :: {:ok, term()} | {:error, term()}
  def query_indexes(client, index_id \\ nil, opts \\ []),
    do: QueryRequest.indexes(client, index_id, opts)

  @doc """
  Sets how all Flows of a type behave. The same as `FerricStore.Flow.policy_set/3`, which
  explains the fields, with the type and the options in one map.

  Takes `:type` (required), `:retry`, `:retention`, `:max_active_ms`, `:max_releases`,
  `:indexed_attributes`, `:indexed_state_meta`, `:states`, `:replace` and
  `:expected_generation`.

  Returns `{:ok, policy}` with a `FerricStore.Flow.PolicySnapshot`, or `{:error, reason}`; a
  `FerricStore.Flow.StalePolicyGenerationError` when `:expected_generation` is old.

  ## Examples

      {:ok, policy} =
        FerricStore.SDK.Flow.policy_set(client, %{
          type: "payment",
          retry: %{max_retries: 5, exhausted_to: "needs_help"}
        })

      policy.generation
  """
  @spec policy_set(pid(), map(), keyword()) ::
          {:ok, FerricStore.Flow.PolicySnapshot.t()}
          | {:error, FerricStore.Flow.StalePolicyGenerationError.t() | term()}
  def policy_set(client, payload \\ %{}, opts \\ []) do
    with :ok <- validate_payload(payload),
         {:ok, context} <- PreparedRequests.prepare(opts, [:key, :route_key]),
         {:ok, payload} <- normalize_payload(payload, context),
         {:ok, type} <- policy_type(payload),
         {:ok, normalized} <-
           PolicyCommand.set_payload(
             type,
             Map.delete(payload, "type"),
             RequestContext.budget(context)
           ),
         {:ok, opcode, command} <- PolicyRequest.build(normalized),
         :ok <- RequestContext.ensure_active(context) do
      client
      |> dispatch(opcode, command, opts, context)
      |> PolicyResponse.decode(type, normalized)
    end
  end

  @doc """
  Reads the policy of a type. The same as `FerricStore.Flow.policy_get/3`, with the fields as
  a map.

  Takes `:type` (required) and `:state`, for only what holds in that state. Returns
  `{:ok, policy}` with a `FerricStore.Flow.PolicySnapshot`, or `{:error, reason}`.

  ## Examples

      {:ok, policy} = FerricStore.SDK.Flow.policy_get(client, %{type: "payment"})
      policy.retry["max_retries"]
  """
  @spec policy_get(pid(), map(), keyword()) ::
          {:ok, FerricStore.Flow.PolicySnapshot.t()} | {:error, term()}
  def policy_get(client, payload \\ %{}, opts \\ []) do
    with :ok <- validate_payload(payload),
         {:ok, opcode} <- Opcodes.fetch(:flow_policy_get),
         {:ok, context} <- PreparedRequests.prepare(opts, [:key, :route_key]),
         {:ok, payload} <- normalize_payload(payload, context),
         {:ok, type} <- policy_type(payload),
         {:ok, normalized} <-
           PolicyCommand.get_payload(
             type,
             Map.delete(payload, "type"),
             RequestContext.budget(context)
           ),
         :ok <- RequestContext.ensure_active(context) do
      client
      |> dispatch(opcode, normalized, opts, context)
      |> PolicyResponse.decode(type, normalized)
    end
  end

  @doc """
  Sends any command with a map of fields, for one that this SDK has no function for.

  `opcode` is the name of a command, such as `:flow_policy_set`, or its number; `opcodes/0`
  lists those of the functions here. The fields go to the server as they are, without the
  checks of the other functions. The options are those of
  [every function](#module-arguments-and-answers).

  Returns `{:ok, answer}` or `{:error, reason}`, such as `{:unknown_opcode, name}`.

  ## Examples

      # The policy as the server sends it, not as a struct.
      {:ok, %{"generation" => _generation}} =
        FerricStore.SDK.Flow.request(client, :flow_policy_get, %{type: "render"})
  """
  @spec request(pid(), non_neg_integer() | atom() | binary(), term(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def request(client, opcode, payload, opts \\ []) do
    with :ok <- validate_payload(payload),
         {:ok, resolved_opcode} <- Opcodes.fetch(opcode),
         {:ok, context} <- PreparedRequests.prepare(opts, [:key, :route_key]),
         {:ok, payload} <- normalize_payload(payload, context) do
      dispatch(client, resolved_opcode, without_endless_wait(payload), opts, context)
    end
  end

  # A server that is sent a 0 waits until there is a Flow, however long that is.
  defp without_endless_wait(%{"block_ms" => 0} = payload), do: Map.delete(payload, "block_ms")
  defp without_endless_wait(payload), do: payload

  defp dispatch(client, opcode, payload, opts, context) do
    case FlowRouting.resolve_payload(opcode, payload, opts, RequestContext.budget(context)) do
      {:ok, key} ->
        PreparedRequests.request_by_key(client, opcode, key, payload, context)

      :none ->
        PreparedRequests.request(client, opcode, payload, context)

      {:error, reason} ->
        {:error, reason}
    end
  end

  @doc """
  Maps the functions of this module to the numbers of their commands in the protocol.

  For tools that read the protocol, such as a proxy or a trace. An application does not need
  it.

  ## Examples

      iex> FerricStore.SDK.Flow.opcodes()[:create]
      513
  """
  @spec opcodes() :: map()
  def opcodes, do: @opcodes

  defp validate_payload(payload) when is_map(payload), do: :ok
  defp validate_payload(payload), do: invalid_payload(payload)

  defp normalize_payload(payload, context),
    do: Types.normalize_map_keys_result(payload, RequestContext.budget(context))

  defp invalid_payload(payload),
    do: {:error, {:invalid_flow_payload, %{reason: :expected_map, value: payload}}}

  defp policy_type(%{"type" => type}) when is_binary(type) and type != "", do: {:ok, type}
  defp policy_type(payload), do: {:error, {:invalid_flow_type, Map.get(payload, "type")}}
end
