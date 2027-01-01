defmodule FerricStore.Flow do
  @moduledoc """
  Creates, claims, finishes and finds Flows.

  A Flow is one piece of work that the server keeps on disk until it is done: an
  order to ship, an e-mail to send, a video to encode. It has an id, a type and a
  state. A worker *claims* it, does the work and then says how it went.

      alias FerricStore.Flow

      "OK" = Flow.create(client, "order-1001", type: "order", payload: "3 books")

      [job] = Flow.claim_due(client, "order", worker: "packer-1", include_record: true)
      "3 books" = job["payload"]

      "OK" =
        Flow.complete(client, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"],
          result: "parcel 9Z"
        )

  `FerricStore.Queue` and `FerricStore.Workflow` do this loop for you, with
  workers that you can supervise. Use this module for what they leave out: signals,
  queries, history, policies, worker pools, S3 archive, cancelling, or a loop of your
  own. For schedules, approvals, budgets and other commands that have no function here,
  use `FerricStore.SDK.Flow`.

  Targets the Rust `ferricstore2` (`~> 0.2.17`) workflow server.

  ## What comes back

  Functions return the value itself, not `{:ok, value}`. A write returns the text
  `"OK"` (not the atom `:ok`), a read a map, a list or `nil`. What went wrong comes
  back as `{:error, error}`, where `error` is a `FerricStore.Error`:

      case FerricStore.Flow.create(client, "order-1001", type: "order") do
        "OK" -> :started
        {:error, %FerricStore.Error{raw: %{"message" => "ERR flow already exists"}}} -> :known
        {:error, error} -> raise error
      end

  These messages are worth handling:

    * `ERR flow already exists` - the id is taken in that partition.
    * `ERR stale flow lease` - the lease ran out, or the tokens are old. Stop, and do
      not repeat the work: another worker has the Flow, or has finished it.
    * `ERR flow wrong state` or `ERR flow state mismatch` - the Flow is not in the
      state that you named.
    * `ERR flow not found` - no Flow has this id in this partition.

  An option that is missing, unknown or of the wrong kind is found before anything
  is sent; `raw` is then a tuple such as `{:missing_flow_options, :complete, [:lease_token]}`.

  ## Finding what you just wrote

  `get/3`, `history/3`, and the functions that find Flows (`list/2`, `search/2`,
  `terminals/3`, `failures/3`, `by_parent/3`, `by_root/3`, `by_correlation/3`, `stuck/3`
  and `query/4`) see a write as soon as it returns, and so does a claim once the Flow is
  due.

  ## Options that every function takes

    * `:timeout` - milliseconds to wait for the answer, `5_000` unless given, or
      `:infinity`. After it a write may still have happened.
    * `:call_timeout` - a limit in milliseconds for the whole call, with the time in
      the queue of the client. Without it `:timeout` is the limit.
    * `:lane_id` - the lane of the connection, a number from 0; leave it out.

  And in functions that store or read content:

    * `:codec` - the module that turns payloads, results, errors and values into
      bytes and back; see `FerricStore.Codec`. Unless given it is
      `FerricStore.Codec.Raw`, which takes and returns binaries. Use the same one
      for writing and reading.
    * `:partition_key` - the partition that the Flow was made with. Leave it out for
      a Flow made without one. A Flow in a named partition is not found without it.
    * `:now_ms` - for tests with `--client-clock true`: the time that a write counts as,
      in milliseconds since 1970. Otherwise `ferricstore2` uses its own clock.

  ## Whose clock

  Whether a Flow is due, and whether a lease has ended, is decided by the clock of the
  server. A time that you give, such as `:run_at_ms`, comes from *this* machine. So do the
  times of `create_many/3` and `complete_many/3`: if this clock is a minute ahead of the
  server's, those new Flows are claimed a minute late. So keep the clocks of your
  machines in step.

  ## Changes that a write can make

  `create/3`, `transition/3`, `complete/3`, `retry/3`, `fail/3` and `cancel/3` can
  change what is stored with the Flow in the same write. So a step records what it
  found out and moves on together, or not at all.

    * `:attributes` - a map of facts to find Flows by, such as `%{region: "eu"}`.
      Others that the Flow has stay. Up to 16, with names of up to 64 bytes and
      values of up to 256 bytes, 2,048 bytes in all. A value is a text, a number, a
      boolean, or a list of up to 16 texts, of which a search finds each one.
    * `:attributes_merge` - the same, and wins where both name one. Not in `create/3`.
    * `:attributes_delete` - a list of names to take away. Not in `create/3`.
    * `:state_meta` - a map of facts about the state that the Flow goes to, such as
      `%{reviewer: "Ann"}`. Reading gives them back by state:
      `%{"review" => %{"reviewer" => "Ann"}}`.
    * `:values` - a map of named values to add: larger content beside the payload,
      for later steps. Not in `retry/3`, like the three below.
    * `:value_refs` - a map of names to references from `value_put/3`.
    * `:drop_values` - a list of names to take away. Not in `create/3`.
    * `:override_values` - a list of names that may be replaced. Without it a name
      that is set keeps its value, and the write is refused. Not in `create/3`.
  """

  alias FerricStore.Flow.{
    Archive,
    BatchCommands,
    CompleteAndClaim,
    DurableStep,
    LifecycleCommands,
    Payload,
    PolicyCommand,
    PolicyCommands,
    PushSubscription,
    QueryCommands,
    ValueCommands,
    Workers
  }

  @typep err :: {:error, FerricStore.Error.t()}

  @doc """
  Starts a Flow: one piece of work that a worker will claim.

  Use it where you would put a message on a queue or a row in a jobs table. The
  Flow is on disk before the function returns. Choose an id that says what it is,
  such as the order number: a second create with it is then refused, and the work
  is not done twice.

  ## Options

    * `:type` - what kind of work it is, up to 128 bytes. Workers claim by type.
      Required.
    * `:state` - the state it starts in, `"queued"` unless given, up to 64 bytes.
      Not `"running"`, which only a claim gives.
    * `:payload` - the input of the work, encoded with `:codec`.
    * `:payload_ref` - in place of a payload, the `"ref"` of a value that
      `value_put/3` stored.
    * `:partition_key` - the group it belongs to, such as a tenant. Give the same
      one in every later call about this Flow. Unless given, the server picks one
      from the id.
    * `:run_at_ms` - not to be claimed before this time, in milliseconds since 1970. Now,
      by the clock of this machine, unless given.
    * `:priority` - `0`, `1` or `2`, `0` unless given. Higher is claimed first.
    * `:idempotent` - `true` returns `"OK"` when the same Flow is already there with
      the same content, so that repeating a create after a timeout is safe. With
      other content it is refused with `ERR flow idempotency conflict`.
    * `:correlation_id` - an id of your own, such as the request; see
      `by_correlation/3`. Up to 256 bytes.
    * `:parent_flow_id`, `:root_flow_id` - notes of where it came from. They tie
      nothing together; for children that report back use `FerricStore.Workflow.wait_for_children/4`.
    * `:max_active_ms` - give up on it this long after it was made, 1 to
      31,536,000,000 (a year) or `:infinity`. It then ends as `"failed"`, at the next
      claim of its type or a few minutes later. Unless given, the policy of the type
      decides, else there is no limit.
    * `:retention_ttl_ms` - how long to keep it after it ends. Unless given, the
      policy decides, else 7 days.
    * `:history_max_events` - how many events of its history to keep, 1 to
      1,000,000. Unless given, the policy decides, else 100,000.
    * `:history_hot_max_events` - how many of them to keep in memory, 0 to 10,000;
      leave it out.
    * `:attributes`, `:state_meta`, `:values`, `:value_refs` - see
      [Changes that a write can make](#module-changes-that-a-write-can-make).
    * `:codec`, `:now_ms`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"`.

  ## Examples

      # An order that workers can find by region, first in line.
      "OK" =
        FerricStore.Flow.create(client, "order-1001",
          type: "order",
          state: "paid",
          payload: "3 books",
          priority: 2,
          attributes: %{region: "eu"}
        )

      # A reminder that nobody may claim for a day.
      tomorrow = System.system_time(:millisecond) + 86_400_000
      "OK" = FerricStore.Flow.create(client, "remind-7", type: "reminder", run_at_ms: tomorrow)
  """
  def create(client, id, opts), do: LifecycleCommands.create(client, id, opts)

  @doc """
  Starts a Flow. The same as `create/3`, for code that reads better with "enqueue".

  ## Examples

      "OK" = FerricStore.Flow.enqueue(client, "mail-1", type: "email", payload: "to order 1001")
  """
  def enqueue(client, id, opts), do: LifecycleCommands.enqueue(client, id, opts)

  @doc """
  Moves a Flow to another state and lets go of it.

  This is how work goes through steps that different workers do: an order from
  `paid` to `packed` to `shipped`. The Flow is free afterwards, and whoever claims
  the new state gets it. To keep hold of it for the next step, use `advance/3`.

  ## Options

    * `:from_state` - the state it must be in now. For a Flow that you claimed that
      is `"running"`, not the state you claimed it from. Required.
    * `:to_state` - the state it goes to. Not `"running"`, and not `"completed"`,
      `"failed"` or `"cancelled"`: use `complete/3`, `fail/3` or `cancel/3` for an
      end. Required.
    * `:lease_token`, `:fencing_token` - from the claim. Required.
    * `:payload` - a new payload for the next step. The old one stays unless given.
    * `:run_at_ms` - not to be claimed in the new state before this time. Now, by the
      clock of this machine, unless given.
    * `:priority` - a new priority, `0` to `2`.
    * `:attributes`, `:attributes_merge`, `:attributes_delete`, `:state_meta`,
      `:values`, `:value_refs`, `:drop_values`, `:override_values` - see
      [Changes that a write can make](#module-changes-that-a-write-can-make).
    * `:partition_key`, `:codec`, `:now_ms`, `:timeout`, `:call_timeout`,
      `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"`, and `"OK"` again when it is repeated with the same tokens.

  ## Examples

      # The order is packed. The shipping workers claim "packed".
      "OK" =
        FerricStore.Flow.transition(client, job["id"],
          partition_key: job["partition_key"],
          from_state: "running",
          to_state: "packed",
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"],
          values: %{"parcel" => "9Z"}
        )
  """
  def transition(client, id, opts), do: LifecycleCommands.transition(client, id, opts)

  @doc """
  Says that the work is done, and stores its result.

  The Flow ends in the state `"completed"`. No worker gets it again, and it stays
  readable until its retention is over.

  ## Options

    * `:lease_token`, `:fencing_token` - from the claim. Required.
    * `:result` - what came out, encoded with `:codec`.
    * `:payload` - a new payload. The old one stays unless given.
    * `:ttl_ms` - keep it this long from now, in place of its retention.
    * `:attributes`, `:attributes_merge`, `:attributes_delete`, `:state_meta`,
      `:values`, `:value_refs`, `:drop_values`, `:override_values` - see
      [Changes that a write can make](#module-changes-that-a-write-can-make).
    * `:partition_key`, `:codec`, `:now_ms`, `:timeout`, `:call_timeout`,
      `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"`, and `"OK"` again when it is repeated with the same tokens, so
  after a timeout you can send it once more. `ERR stale flow lease` means that the
  lease ran out and somebody else has the Flow: do not redo the work.

  ## Examples

      "OK" =
        FerricStore.Flow.complete(client, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"],
          result: "sent"
        )
  """
  def complete(client, id, opts), do: LifecycleCommands.complete(client, id, opts)

  @doc """
  Says that the work failed but is worth another try.

  For trouble that passes: the mail server did not answer, the API said 503. The
  Flow goes back to the state it was claimed from and waits before anyone gets it
  again. The wait grows with each attempt. When the attempts are used up, the Flow
  ends as `"failed"`, or goes to the state that `:exhausted_to` names.

  Set the rules once for the type with `policy_set/3` and leave them out here.
  Without a policy it is 3 retries, waiting 1, 2 and 4 seconds, each varied by up
  to 20 percent.

  ## Options

    * `:lease_token`, `:fencing_token` - from the claim. Required.
    * `:error` - what went wrong, encoded with `:codec`. Kept with the Flow.
    * `:run_at_ms` - try again at this time, in place of the wait of the policy.
    * `:retry` - rules for this call only: a keyword list or map as in
      `policy_set/3`, such as `[max_retries: 5, exhausted_to: "needs_help"]`.
    * `:payload` - a new payload for the next attempt.
    * `:attributes`, `:attributes_merge`, `:attributes_delete`, `:state_meta` - see
      [Changes that a write can make](#module-changes-that-a-write-can-make).
    * `:partition_key`, `:codec`, `:now_ms`, `:timeout`, `:call_timeout`,
      `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"`, also when this was the last attempt; `get/3` tells which. When it
  is repeated with the same tokens it is `"OK"` again, and no attempt is lost.

  ## Examples

      # The mail provider is down. The server tries again by itself.
      "OK" =
        FerricStore.Flow.retry(client, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"],
          error: "503 from the mail provider"
        )
  """
  def retry(client, id, opts), do: LifecycleCommands.retry(client, id, opts)

  @doc """
  Says that the work failed and another try would not help.

  For trouble that stays: the file is not an image, the card is stolen. The Flow
  ends in the state `"failed"`. To run it again after you mended the cause, use
  `FerricStore.SDK.Flow.rewind/3`. For trouble that passes use `retry/3`.

  ## Options

    * `:lease_token`, `:fencing_token` - from the claim. Required.
    * `:error` - what went wrong, encoded with `:codec`.
    * `:payload`, `:ttl_ms` - as in `complete/3`.
    * `:attributes`, `:attributes_merge`, `:attributes_delete`, `:state_meta`,
      `:values`, `:value_refs`, `:drop_values`, `:override_values` - see
      [Changes that a write can make](#module-changes-that-a-write-can-make).
    * `:partition_key`, `:codec`, `:now_ms`, `:timeout`, `:call_timeout`,
      `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"`, and `"OK"` again when it is repeated with the same tokens.

  ## Examples

      "OK" =
        FerricStore.Flow.fail(client, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"],
          error: "not an image"
        )
  """
  def fail(client, id, opts), do: LifecycleCommands.fail(client, id, opts)

  @doc """
  Hands a claimed Flow back without spending an attempt.

  For a worker that cannot do the work now although nothing is wrong with it: the
  worker is shutting down, or the account it needs is at its rate limit. The Flow
  goes back to the state it was claimed from. After 100 releases (`:max_releases`
  in `policy_set/3`) a further one counts as a retry, so that a Flow nobody can do
  does not go round for ever.

  Requires `ferricstore2` (`0.2.11` or newer).

  ## Options

    * `:lease_token`, `:fencing_token` - from the claim. Required.
    * `:reason` - why, 1 to 64 bytes. Kept in the history.
    * `:run_at_ms` - not to be claimed before this time. Now unless given.
    * `:partition_key`, `:codec`, `:now_ms`, `:timeout`, `:call_timeout`,
      `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"`, and `"OK"` again when it is repeated with the same tokens.

  ## Examples

      # This account may send no more e-mails for a minute.
      "OK" =
        FerricStore.Flow.release(client, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"],
          reason: "rate limited",
          run_at_ms: System.system_time(:millisecond) + 60_000
        )
  """
  def release(client, id, opts), do: LifecycleCommands.release(client, id, opts)

  @doc """
  Ends a Flow because nobody wants it any more.

  It works on a Flow that waits and on one that a worker holds; that worker learns
  of it when its next call returns `ERR stale flow lease`. The Flow ends in the
  state `"cancelled"`, and the children that it still has are cancelled with it.

  ## Options

    * `:fencing_token` - the one that the Flow has now, from `get/3`. It is `0`
      before the first claim. Required.
    * `:lease_token` - the one that the Flow has now. Needed when a worker holds
      it, else leave it out.
    * `:reason` - why, encoded with `:codec`. Reading gives it back as the
      `"error"` of the Flow.
    * `:ttl_ms` - keep it this long from now, in place of its retention.
    * `:attributes`, `:attributes_merge`, `:attributes_delete`, `:state_meta`,
      `:values`, `:value_refs`, `:drop_values`, `:override_values` - see
      [Changes that a write can make](#module-changes-that-a-write-can-make).
    * `:partition_key`, `:codec`, `:now_ms`, `:timeout`, `:call_timeout`,
      `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"`. `ERR stale flow lease` here means that a worker claimed the Flow
  since you read it: read it again and repeat. `ERR flow is terminal; use
  FLOW.REWIND` means that it had ended before, or was cancelled already.

  ## Examples

      # The customer cancelled the order. A worker may hold it just now.
      flow = FerricStore.Flow.get(client, "order-1001")

      "OK" =
        FerricStore.Flow.cancel(client, "order-1001",
          fencing_token: flow["fencing_token"],
          lease_token: flow["lease_token"],
          reason: "customer changed their mind"
        )
  """
  def cancel(client, id, opts), do: LifecycleCommands.cancel(client, id, opts)

  @doc """
  Tells a Flow that something happened outside, and may move it on.

  For the events that a Flow waits for: the customer paid, a person approved, the
  webhook came. Let the Flow wait in a state that no worker claims; the signal
  moves it to one that workers do claim. It needs no lease.

  ## Options

    * `:signal` - what happened, in a name of your own. It goes into the history.
      Required.
    * `:if_state` - with `:transition_to`: only if the Flow is in this state, or
      in one of a list. A signal that moves nothing is not checked.
    * `:transition_to` - move it to this state. Needs `:if_state`. Without it the
      Flow stays where it is.
    * `:run_at_ms` - with a move: not to be claimed before this time.
    * `:idempotency_key` - the id of the event itself, for a webhook that comes
      twice. A second signal with the same key and content changes nothing and returns
      `"OK"`. A second signal with other content is refused.
    * `:values`, `:value_refs`, `:drop_values`, `:override_values` - see
      [Changes that a write can make](#module-changes-that-a-write-can-make).
    * `:partition_key`, `:codec`, `:now_ms`, `:timeout`, `:call_timeout`,
      `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"`. In another state than `:if_state` it returns an error whose
  message is `ERR flow wrong state` or `ERR flow state mismatch`.

  ## Examples

      # The webhook of the payment provider. The order waits in "awaiting_payment".
      "OK" =
        FerricStore.Flow.signal(client, "order-1001",
          signal: "paid",
          if_state: "awaiting_payment",
          transition_to: "paid",
          idempotency_key: "evt_991",
          values: %{"receipt" => "R-556"}
        )
  """
  def signal(client, id, opts), do: LifecycleCommands.signal(client, id, opts)

  @doc """
  Moves a claimed Flow to its next state and keeps hold of it.

  For work of several steps that one worker does in a row. Each step is written
  down, so if the worker dies, the next one starts at the step that was reached and
  not at the beginning. To let any worker take the next step use `transition/3`; to
  store what the step returned as well, use `step/3`.

  `job` is a map from a claim that has `"run_state"`: claim with
  `include_state: true` or `include_record: true`, or through
  `FerricStore.Workflow.claim/3`.

  ## Options

    * `:to_state` - the next state. Not `"running"`. Required.
    * `:lease_ms` - hold the Flow this many milliseconds from now, `30_000` unless
      given.
    * `:now_ms`, `:timeout`, `:call_timeout` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns the job with **new tokens**: use the returned map from here on, the old
  tokens are refused. When the answer got lost and the SDK could not find out
  whether the Flow moved, it returns
  `{:error, %FerricStore.Flow.DurableMutationOutcomeUnknownError{}}`. Stop then, and
  let the lease run out; the next claim shows the state that was reached.

  ## Examples

      [job] = FerricStore.Flow.claim_due(client, "report", worker: "w1", include_state: true)

      job = FerricStore.Flow.advance(client, job, to_state: "render")

      "OK" =
        FerricStore.Flow.complete(client, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"]
        )
  """
  def advance(client, job, opts), do: DurableStep.advance(client, job, opts)

  @doc """
  Runs a function once, stores what it returned, and moves the Flow on.

  For steps that are slow or cost money: if the worker dies after this step, the
  next worker gets the stored result back and the function does not run again. The
  result is stored with the Flow in the same write that changes the state.

  The function itself can still run twice, when the worker dies while it runs or
  before its result is stored. So give a payment provider an idempotency key that
  is the same every time, such as the id of the Flow with the name of the step.

  `job` is a map from a claim that has `"run_state"`, as for `advance/3`.

  ## Options

    * `:name` - the name of the step. It is what the stored result is found by, so
      keep it the same in every release of your code, and use it once in a Flow.
      Required.
    * `:run` - a function without arguments that does the work and returns the
      result, encoded with `:codec`. If it raises, nothing is stored and the
      exception reaches you. Required.
    * `:to_state` - the state after this step. Not `"running"`. Required.
    * `:codec` - as everywhere; with `FerricStore.Codec.Raw`, the default, the
      function must return a binary.
    * `:lease_ms` - hold the Flow this many milliseconds, `30_000` unless given. It
      counts anew before the function runs and after its result is stored. In a
      handler the worker extends it. Elsewhere nothing does while the function runs,
      so give more than it takes.
    * `:now_ms`, `:timeout`, `:call_timeout` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `{job, result}`: the job with **new tokens** to go on with, and the stored
  result. An answer that got lost gives
  `{:error, %FerricStore.Flow.DurableMutationOutcomeUnknownError{}}`, as in
  `advance/3`.

  ## Examples

      [job] = FerricStore.Flow.claim_due(client, "order", worker: "w1", include_state: true)

      {job, charge_id} =
        FerricStore.Flow.step(client, job,
          name: "charge",
          to_state: "charged",
          run: fn -> MyApp.Payments.charge(job["id"], idempotency_key: job["id"] <> ":charge") end
        )
  """
  def step(client, job, opts), do: DurableStep.step(client, job, opts)

  @doc """
  Starts many Flows with one request.

  For imports, fan-outs and nightly jobs: one request with 1,000 Flows costs far
  less than 1,000 requests. Up to 100,000 Flows go into one call.

  Each of `items` is one of these:

    * an id, for a Flow without a payload,
    * `{id, payload}`,
    * a map with `:id` and, if you like, `:payload`, `:partition_key` and
      `:max_active_ms`.

  ## Options

  They hold for every Flow of the call.

    * `:type` - required.
    * `:independent` - `true` decides each Flow on its own. Without it a batch with
      a `:partition_key` is all or nothing: one id that is taken, and none is made.
      Without a `:partition_key` that holds only for the Flows that the server keeps
      together, so name a partition if you need all or nothing.
    * `:return_ok_on_success` - `true` returns `"OK"` in place of a list when all
      independent Flows were made.
    * `:state`, `:partition_key`, `:run_at_ms`, `:priority`, `:idempotent`,
      `:max_active_ms`, `:retention_ttl_ms`, `:attributes`, `:state_meta`,
      `:values`, `:value_refs` - as in `create/3`.
    * `:codec`, `:now_ms`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"` when all were made. With `independent: true` it is a list in the
  order of `items`, with `"ok"` or `["error", message]` for each.

  > #### A list can mean that Flows were refused {: .warning}
  >
  > Without a `:partition_key` a refusal comes back in such a list and not as
  > `{:error, error}`, also without `:independent`. Match on `"OK"`, and look
  > through the list otherwise.

  An empty list of items returns `[]` without asking the server.

  ## Examples

      # One e-mail for each customer.
      "OK" =
        FerricStore.Flow.create_many(
          client,
          [{"mail-1", "to customer 41"}, {"mail-2", "to customer 42"}],
          type: "email",
          partition_key: "newsletter-7"
        )

      # Import again after a crash: what is there already is refused, the rest is made.
      [["error", "ERR flow already exists"], "ok"] =
        FerricStore.Flow.create_many(client, ["mail-2", "mail-3"],
          type: "email",
          partition_key: "newsletter-7",
          independent: true
        )
  """
  def create_many(client, items, opts), do: BatchCommands.create_many(client, items, opts)

  @doc """
  Completes many claimed Flows with one request.

  For a worker that claims in batches. Each of `jobs` is a job from a claim, or
  `{id, lease_token, fencing_token}`, or
  `{id, partition_key, lease_token, fencing_token}`.

  ## Options

  They hold for every Flow of the call.

    * `:result` - the same result for all of them, encoded with `:codec`.
    * `:partition_key` - the partition of all of them, for jobs that do not say it.
      With it the batch is all or nothing.
    * `:independent` - `true` decides each Flow on its own.
    * `:return_ok_on_success` - `true` returns `"OK"` in place of a list when all
      independent Flows were completed.
    * `:payload`, `:ttl_ms` - as in `complete/3`.
    * `:attributes_merge`, `:attributes_delete`, `:state_meta`, `:values`,
      `:value_refs`, `:drop_values`, `:override_values` - see
      [Changes that a write can make](#module-changes-that-a-write-can-make).
    * `:codec`, `:now_ms`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"` when all were completed. Otherwise it is a list in the order of
  `jobs`, with `["error", message]` for each Flow that was refused; without
  `:independent` one refused Flow also refuses others in its partition. With a
  `:partition_key` of the call a refusal is `{:error, error}`.

  For a different result for each Flow use `complete/3`. An empty list of jobs
  returns `[]`.

  ## Examples

      jobs = FerricStore.Flow.claim_due(client, "sms", worker: "w1", limit: 100)

      # One late job must not hold up the others.
      FerricStore.Flow.complete_many(client, jobs, independent: true, return_ok_on_success: true)
  """
  def complete_many(client, jobs, opts \\ []), do: BatchCommands.complete_many(client, jobs, opts)

  @doc """
  Hands many claimed Flows back at once, without spending an attempt.

  For a worker that stops and still holds a batch; see `release/3` for what a
  release means and which server it needs. `jobs` are given as in `complete_many/3`.

  ## Options

    * `:independent` - `true` decides each Flow on its own: one that is refused
      stops no other.
    * `:reason` - why, 1 to 64 bytes.
    * `:run_at_ms` - not to be claimed before this time.
    * `:partition_key`, `:codec`, `:now_ms`, `:timeout`, `:call_timeout`,
      `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `"OK"`. With `independent: true` it is a list in the order of `jobs`, with
  `"OK"` or `["error", message]` for each. An empty list of jobs returns `[]`.

  ## Examples

      jobs = FerricStore.Flow.claim_due(client, "scan", worker: "w1", limit: 10)

      "OK" = FerricStore.Flow.release_many(client, jobs, reason: "shutting down")
  """
  def release_many(client, jobs, opts \\ []), do: BatchCommands.release_many(client, jobs, opts)

  @doc """
  Completes the jobs of the last claim and claims the next ones in one turn.

  It saves a busy worker a round trip for every batch. `FerricStore.Queue.Worker`
  uses it by itself; use it in a loop of your own. `jobs` are given as in
  `complete_many/3` and may be empty for the first turn. `type` is the type to claim
  next.

  On a server without this command, the SDK completes and then claims, and the
  result looks the same.

  ## Options

  For completing:

    * `:independent` - `true` decides each job on its own.
    * `:return_ok_on_success` - `true` unless given: `"OK"` in place of a list when
      all were completed.
    * `:complete_partition_key` - the partition of the jobs, if they do not say it.

  For claiming, as in `claim_due/3`: `:worker` (required), `:lease_ms`, `:limit`,
  `:state`, `:partition_key`, `:partition_keys`, `:priority`, `:block_ms`,
  `:reclaim_expired`, `:reclaim_ratio`, `:prefer_partitions`, `:prefer_states`,
  `:prefer_window_ms`, `:include_state` and `:include_attributes`, which is `false` here
  unless given.

  And:

    * `:fallback` - `true` unless given. `false` returns an error in place of two
      calls when the server does not have the command.
    * `:now_ms`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  There is no `:result`: to store one, use `complete/3` or `complete_many/3`. Nor
  does the claim bring payloads; use `get/3` with `payload: true`, or claim with
  `claim_due/3` and `include_record: true`.

  Returns `%{completed: completed, claimed: claimed}`. `completed` is what
  `complete_many/3` returns, `claimed` what `claim_due/3` returns, so look at both:
  either can be `{:error, error}` while the other worked.

  ## Examples

      jobs = FerricStore.Flow.claim_due(client, "thumbnail", worker: "w1", limit: 16)

      %{completed: "OK", claimed: next_jobs} =
        FerricStore.Flow.complete_and_claim(client, jobs, "thumbnail",
          worker: "w1",
          limit: 16,
          block_ms: 1_000
        )
  """
  def complete_and_claim(client, jobs, type, opts),
    do: CompleteAndClaim.run(client, jobs, type, opts)

  @doc """
  Opens a connection on which the server sends due Flows, in place of asking for them.

  For workers that must start the moment that work comes in, without a request for
  every look. `FerricStore.Queue.Worker` with `mode: :push` does this for you.

  `target` says where to connect: a URL or the options of `FerricStore.start_link/1`.
  A client is not accepted, since the subscription needs a connection of its own.
  See `FerricStore.Flow.PushSubscription` for the options and how to receive.

  Returns `{:ok, subscription}`, or `{:error, reason}`; `:flow_push_unsupported`
  means that this server cannot push.

  ## Examples

      {:ok, subscription} =
        FerricStore.Flow.open_push_subscription(url, "thumbnail", worker: "w1", max_batch: 16)
  """
  def open_push_subscription(target, type, opts \\ []),
    do: PushSubscription.start_link(target, type, opts)

  @doc """
  Reads one Flow: where it is, who holds it, what came out.

  Use it to answer "what happened to order 1001?", and to wait for a result. To
  find Flows whose id you do not know use `list/2`, `search/2` or `query/4`.

  ## Options

    * `:partition_key` - the partition that the Flow was made with. Without it a
      Flow in a named partition reads as `nil`.
    * `:payload` - `true` also sends the payload, the result and the error.
      Otherwise only their references come.
    * `:full` - `true` is the same as `payload: true`.
    * `:payload_max_bytes` - leave out content that is larger, at most `65_536`,
      which is also the default.
    * `:values` - which named values to send: a name, a list of names, or `true` for
      all of them.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns `nil` when there is no such Flow or its retention is over, else a map with
  text keys:

    * `"id"`, `"type"`, `"partition_key"` - what it is. A partition that starts with
      `__flow_auto__:` was picked from the id.
    * `"state"` - where it is now; `"running"` while a worker holds it.
    * `"run_state"` - while it runs: the state that it was claimed from.
    * `"version"` - goes up by one with every change.
    * `"attempts"`, `"releases"` - how many times it was retried and handed back.
    * `"priority"`, `"next_run_at_ms"` - when it is claimed.
    * `"lease_owner"`, `"lease_token"`, `"fencing_token"`, `"lease_deadline_ms"` -
      who holds it, and until when.
    * `"payload"`, `"result"`, `"error"` - the content, when asked for.
    * `"payload_omitted"` with `"payload_size"` - the payload is larger than
      `:payload_max_bytes`. Read it with `value_mget/3` and `"payload_ref"`. The same
      goes for the result and the error.
    * `"values"`, `"value_refs"` - the named values asked for, and the references of
      all of them.
    * `"attributes"`, `"state_meta"`, `"correlation_id"` - the facts given to it.
    * `"parent_flow_id"`, `"root_flow_id"`, `"child_groups"` - its family.
    * `"created_at_ms"`, `"updated_at_ms"`, `"terminal_retention_until_ms"` - when it
      was made, when it changed, and when it goes away.

  ## Examples

      case FerricStore.Flow.get(client, "order-1001", payload: true) do
        nil -> :unknown
        %{"state" => "completed", "result" => result} -> {:done, result}
        %{"state" => "failed", "error" => error} -> {:failed, error}
        %{"state" => state} -> {:working, state}
      end
  """
  def get(client, id, opts \\ []), do: QueryCommands.get(client, id, opts)

  @doc """
  Lists the Flows of one type and state in one partition, the oldest change first.

  For the pages of a dashboard: the orders that wait to be packed. To filter by a
  fact without a state, use `search/2`; for anything else `query/4`.

  ## Options

    * `:type` - required.
    * `:partition_key` - required.
    * `:state` - `"queued"` unless given. `:any` means every state and needs
      `:attributes`.
    * `:attributes` - only Flows with these attributes, as a map.
    * `:from_ms`, `:to_ms` - only Flows that changed between these times, both
      included, in milliseconds since 1970.
    * `:rev` - `true` puts the newest change first.
    * `:count` - at most this many, 1 to 100, `100` unless given.
    * `:fields` - which fields to send, as in `FerricStore.Flow.QueryProjection`.
      Name only what you show; whole records cost more.
    * `:return` - `:meta`, for older callers. It changes nothing.
    * `:include_cold`, `:consistent_projection` - for older callers; `true` is
      refused.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list of maps like those of `get/3`, without content. For the pages after
  the first hundred use `query/4`, which gives a cursor.

  ## Examples

      # The orders of this shop that wait for a packer, longest first.
      waiting =
        FerricStore.Flow.list(client,
          type: "order",
          partition_key: "shop-7",
          state: "paid",
          fields: [:run_id, :updated_at_ms]
        )

      for flow <- waiting, do: {flow["id"], flow["updated_at_ms"]}
  """
  def list(client, opts \\ []), do: QueryCommands.list(client, opts)

  @doc """
  Reads what happened to one Flow: every claim, move, retry and signal.

  Use it to answer "why did this order take four hours?", and to find the event that
  `FerricStore.SDK.Flow.rewind/3` or `FerricStore.Flow.Fork.fork/3` starts from.

  ## Options

    * `:partition_key` - the partition that the Flow was made with.
    * `:count` - at most this many: the newest ones, in the order they happened.
      `10_000` unless given, which is also the most.
    * `:rev` - `true` puts the newest first.
    * `:event` - only this kind, such as `"retry"`.
    * `:worker` - only what this worker did.
    * `:from_ms`, `:to_ms` - between two times, both included.
    * `:from_event`, `:to_event` - between two event ids, both included.
    * `:from_version`, `:to_version` - between two versions of the Flow, both
      included.
    * `:values` - `true` sends the payload, result and error of each event too.
    * `:payload_max_bytes` - leave out larger ones, at most `65_536`, which is also
      the default.
    * `:include_cold`, `:consistent_projection` - accepted for backwards compatibility;
      ignored by `ferricstore2`.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list of `{event_id, fields}`, `[]` for a Flow that is not there. An event
  id is `"<milliseconds>-<version>"`. **Every field is text**, numbers too. `"event"`
  says what happened: `created`, `claimed`, `lease_extended`, `step_continued`,
  `transitioned`, `retry`, `released`, `signaled`, `value_put`, `children_spawned`,
  `child_completed`, `child_failed`, `child_cancelled`, `children_cancelled`,
  `completed`, `failed`, `cancelled` or `rewound`.

  ## Examples

      # When did attempts fail, and why?
      events = FerricStore.Flow.history(client, "mail-1", event: "retry", values: true)
      attempts = for {_id, fields} <- events, do: {String.to_integer(fields["at"]), fields["error"]}
  """
  def history(client, id, opts \\ []), do: QueryCommands.history(client, id, opts)

  @doc """
  Takes Flows of a type that are due, and holds them for this worker.

  This is what a worker calls in a loop. It gets the highest priority first, and
  within a priority the one that is due longest. While the lease lasts no other
  worker gets these Flows. Finish each one with `complete/3`, `transition/3`,
  `retry/3`, `fail/3` or `release/3` before then. If you do not, because the worker
  crashed or was too slow, the next claim takes it, and the work is done again. So
  make its effects safe to repeat.

  ## Which Flows

    * `:state` - only Flows that wait in this state. `:any`, or leaving it out, means
      every state. Flows whose lease ran out come from any state all the same: look at
      `"run_state"` before you work on one, or give `reclaim_expired: false`.
    * `:states` - a list of states, up to 64.
    * `:partition_key` - only this partition; `:any` for all of them. Unless given,
      only Flows that were made **without** a partition. `:auto` says the same,
      `:global` is the partition without a name.
    * `:partition_keys` - a list of partitions, up to 64. States times partitions
      may come to 64.
    * `:priority` - only this priority.
    * `:reclaim_expired` - `false` leaves Flows alone whose lease ran out. `true`
      unless given.
    * `:reclaim_ratio` - how much of `:limit` goes to those first, in percent, `25`
      unless given.
    * `:prefer_partitions` - take from these first, best first, and from the others
      after: up to 16 names. For a GPU worker that has a model loaded.
    * `:prefer_states` - take from these states first, best first, up to 16 unique names
      (requires `ferricstore2` `v0.2.18` or newer; `"running"` and `"any"` are refused).
      When combined with `:prefer_partitions`, partition rank decides first and
      `max(1, length(prefer_partitions)) * max(1, length(prefer_states)) <= 64`.
    * `:prefer_window_ms` - how long a Flow may be passed over for a preferred one,
      `60_000` unless given. Shared by `:prefer_partitions` and `:prefer_states`.
    * `:fork_group`, `:fork_arm` - only the copies of one arm of a fork; see
      `FerricStore.Flow.Fork`.

  ## How to hold them

    * `:worker` - your name, up to 256 bytes. It is shown as `"lease_owner"`.
      Required.
    * `:lease_ms` - how long you hold them, `30_000` unless given. Take longer than
      the work usually does. `FerricStore.SDK.Flow.extend_lease/3` adds time.
    * `:limit` - at most this many, 1 to 10,000, `1` unless given.
    * `:block_ms` - when there is nothing, wait up to this many milliseconds for
      something. It returns as soon as there is. The call may take that much longer than
      others, unless you give a `:timeout`. Over native TCP (`ferric://`/`ferrics://`) and
      HTTP/2 it holds up no other call of the client; over HTTP/1.1 (`http2: false`, default
      1 concurrent request per connection) raise `:max_connections`, enable `http2: true`, or
      use a dedicated client. `0` is the same as leaving it out.

  ## What to return

  Unless you ask for more, a job is a small map with `"id"`, `"partition_key"`,
  `"lease_token"`, `"fencing_token"` and `"attributes"`.

    * `:include_state` - `true` adds `"run_state"`, the state it was claimed from.
      `advance/3` and `step/3` need it.
    * `:include_attributes` - `false` leaves `"attributes"` out.
    * `:include_record` - `true` returns the whole Flow as `get/3` does, **with its
      payload**, also when that is large: what the answer cannot carry, the SDK fetches
      with a second request.
    * `:payload` - with `include_record: true`: `false` leaves the payload out. Without
      `:include_record` it changes nothing, and `true` brings no payload.
    * `:payload_max_bytes` - leave out payloads that are larger.
    * `:values` - names of named values to add, together with `include_record: true`.
    * `:value_max_bytes` - leave out named values that are larger.
    * `:codec`, `:now_ms`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list of jobs, `[]` when nothing is due. `GOVERNANCE_LIMIT_EXCEEDED` in
  an error means that the policy of the type lets no more run at once.

  ## Examples

      # One turn of a worker: wait for up to five seconds, take up to ten.
      jobs =
        FerricStore.Flow.claim_due(client, "email",
          worker: "mailer-1",
          limit: 10,
          block_ms: 5_000,
          include_record: true
        )

      # Flows of every tenant, for a type whose Flows have partitions.
      FerricStore.Flow.claim_due(client, "invoice", worker: "w1", partition_key: :any)
  """
  def claim_due(client, type, opts), do: QueryCommands.claim_due(client, type, opts)

  @doc """
  Finds Flows of one type by their attributes or by the facts of a state.

  For questions such as "which tickets of customer 41 are open?". No index has to be set
  up first. Name a `:state` when you can: without one the server looks at every Flow of the
  type in the partition.

  ## Options

    * `:type` - required.
    * `:partition_key` - required.
    * `:attributes` - a map of attributes that the Flow must have.
    * `:state_meta` - a map of facts that the Flow must have, for `:state`. One of
      `:attributes` and `:state_meta` is required.
    * `:state` - only this state. Every state unless given.
    * `:terminal_only` - `true` finds only Flows that have ended.
    * `:from_ms`, `:to_ms`, `:rev`, `:count`, `:fields` - as in `list/2`.
    * `:consistent_projection` - for older callers; `true` is refused.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list of maps, as `list/2` does. The type of a value counts: the text `"41"`
  does not find the number `41`.

  ## Examples

      FerricStore.Flow.search(client,
        type: "ticket",
        partition_key: "support",
        attributes: %{customer: "41"},
        fields: [:run_id, :state]
      )
  """
  def search(client, opts \\ []), do: QueryCommands.search(client, opts)

  @doc """
  Lists the Flows of a type that have ended: completed, failed and cancelled.

  ## Options

    * `:partition_key` - required.
    * `:state` - only this end: `"completed"`, `"failed"` or `"cancelled"`.
    * `:from_ms`, `:to_ms`, `:rev`, `:count`, `:fields` - as in `list/2`.
    * `:include_cold`, `:consistent_projection` - for older callers; `true` is
      refused.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list of maps, as `list/2` does. A Flow whose retention is over is gone
  and is not listed.

  ## Examples

      # What finished in the last hour, newest first.
      FerricStore.Flow.terminals(client, "invoice",
        partition_key: "shop-7",
        from_ms: System.system_time(:millisecond) - 3_600_000,
        rev: true,
        fields: [:run_id, :state, :updated_at_ms]
      )
  """
  def terminals(client, type, opts \\ []), do: QueryCommands.terminals(client, type, opts)

  @doc """
  Lists the Flows of a type that failed: what a person has to look at.

  ## Options

    * `:partition_key` - required.
    * `:attributes` - only Flows with these attributes, as a map.
    * `:from_ms`, `:to_ms`, `:rev`, `:count`, `:fields` - as in `list/2`.
    * `:include_cold`, `:consistent_projection` - for older callers; `true` is
      refused.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list of maps, as `list/2` does, without the errors themselves. Read one
  with `get/3` and `payload: true`, and run it again with
  `FerricStore.SDK.Flow.rewind/3`.

  ## Examples

      failed = FerricStore.Flow.failures(client, "invoice", partition_key: "shop-7", fields: [:run_id])

      for %{"id" => id} <- failed do
        flow = FerricStore.Flow.get(client, id, partition_key: "shop-7", payload: true)
        {id, flow["error"]}
      end
  """
  def failures(client, type, opts \\ []), do: QueryCommands.failures(client, type, opts)

  @doc """
  Lists the children of a Flow.

  They are the Flows whose `"parent_flow_id"` is `id`, whether
  `FerricStore.Workflow.wait_for_children/4` made them or `create/3` with
  `:parent_flow_id`. For the results of children that a parent waits for use
  `FerricStore.Workflow.child_results/3`.

  ## Options

    * `:partition_key` - the partition of the children. Required.
    * `:state` - only this state. Every state unless given.
    * `:from_ms`, `:to_ms`, `:rev`, `:count`, `:fields` - as in `list/2`.
    * `:attributes`, `:include_cold`, `:consistent_projection` - for older callers;
      a value other than `false` is refused.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list of maps, as `list/2` does.

  ## Examples

      # Which parcels of the order are not packed yet?
      FerricStore.Flow.by_parent(client, "order-1001",
        partition_key: "shop-7",
        state: "queued",
        fields: [:run_id, :state]
      )
  """
  def by_parent(client, id, opts \\ []), do: QueryCommands.by_parent(client, id, opts)

  @doc """
  Lists a whole family: the Flow `id`, its children, their children and so on.

  They are the Flows whose `"root_flow_id"` is `id`. A Flow without a parent is its
  own root, so the first one is in the list too.

  ## Options

    * `:partition_key` - the partition of the family. Required.
    * `:state` - only this state. Every state unless given.
    * `:from_ms`, `:to_ms`, `:rev`, `:count`, `:fields` - as in `list/2`.
    * `:attributes`, `:include_cold`, `:consistent_projection` - for older callers;
      a value other than `false` is refused.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list of maps, as `list/2` does.

  ## Examples

      # Every step that this order started, for one page of a support tool.
      FerricStore.Flow.by_root(client, "order-1001",
        partition_key: "shop-7",
        fields: [:run_id, :type, :state]
      )
  """
  def by_root(client, id, opts \\ []), do: QueryCommands.by_root(client, id, opts)

  @doc """
  Lists the Flows that carry an id of yours, such as that of the web request.

  It finds what one request started, over all types. Give each of them the same
  `:correlation_id` in `create/3`.

  ## Options

    * `:partition_key` - required.
    * `:state` - only this state. Every state unless given.
    * `:from_ms`, `:to_ms`, `:rev`, `:count`, `:fields` - as in `list/2`.
    * `:attributes`, `:include_cold`, `:consistent_projection` - for older callers;
      a value other than `false` is refused.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list of maps, as `list/2` does.

  ## Examples

      FerricStore.Flow.by_correlation(client, "req-77",
        partition_key: "shop-7",
        fields: [:run_id, :type, :state]
      )
  """
  def by_correlation(client, id, opts \\ []), do: QueryCommands.by_correlation(client, id, opts)

  @doc """
  Lists Flows that are held although their lease ran out: work whose worker went away.

  The next claim takes them, so a Flow that stays in this list means that nobody
  claims its type or its state any more. That makes it a good alarm.

  ## Options

    * `:partition_key` - required.
    * `:older_than_ms` - only leases that ran out at least this long ago, `0`
      unless given.
    * `:now_ms` - the time to count from. The clock of this machine unless given.
    * `:count`, `:fields` - as in `list/2`.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list of maps, as `list/2` does.

  ## Examples

      # Alert when nobody took these videos back for five minutes.
      stuck = FerricStore.Flow.stuck(client, "video", partition_key: "studio", older_than_ms: 300_000)
      if stuck != [], do: MyApp.Alerts.send("videos are stuck", stuck)
  """
  def stuck(client, type, opts \\ []), do: QueryCommands.stuck(client, type, opts)

  @doc """
  Finds or counts Flows with a query in FQL1, a small query language.

  For what `list/2` and `search/2` cannot say: other orders, counts, pages with a
  cursor, the events of one Flow. The guide "Queries" has every clause. A page and a
  count need exactly one `partition_key = …`; there is no query over all partitions.

  `params` fills the `@names` in the query, with **text keys** such as
  `%{"tenant" => "shop-7"}`. Always pass input of a user this way and never build it
  into the text. Up to 64 of them; the query has at most 16 KiB.

  Options: `:timeout`, `:call_timeout` and `:lane_id`, see
  [Options that every function takes](#module-options-that-every-function-takes).

  Returns a `FerricStore.Flow.QueryResult`, with `records` or `count`. A query that
  the server refuses returns `{:error, %FerricStore.Flow.QueryError{}}`, whose `code` says
  what is wrong.

  ## Examples

      result =
        FerricStore.Flow.query(
          client,
          "FROM runs WHERE partition_key = @tenant AND type = 'order' AND state = 'failed' " <>
            "ORDER BY updated_at_ms DESC LIMIT 20 RETURN RECORDS (run_id, updated_at_ms)",
          %{"tenant" => "shop-7"}
        )

      for record <- result.records, do: record["id"]

      # How many orders wait?
      FerricStore.Flow.query(
        client,
        "FROM runs WHERE partition_key = @tenant AND state = 'paid' RETURN COUNT",
        %{"tenant" => "shop-7"}
      ).count
  """
  def query(client, query, params \\ %{}, opts \\ []),
    do: QueryCommands.query(client, query, params, opts)

  @doc """
  Says how the server would answer a query, without running it.

  Use it when a query is slow, to see what chooses the Flows that are read and what is
  checked on each of them. `query` and `params` are as in `query/4`, without `EXPLAIN` in
  the text.

  Options: `:timeout`, `:call_timeout` and `:lane_id`, see
  [Options that every function takes](#module-options-that-every-function-takes).

  Returns a `FerricStore.Flow.QueryExplainResult`, or `{:error, error}`.

  ## Examples

      plan =
        FerricStore.Flow.explain(
          client,
          "FROM runs WHERE partition_key = @tenant AND state = 'failed' " <>
            "ORDER BY updated_at_ms DESC LIMIT 20 RETURN RECORDS",
          %{"tenant" => "shop-7"}
        )

      # Predicates that are checked on every Flow that is read: the slow part.
      plan.plan["residual_predicates"]
  """
  def explain(client, query, params \\ %{}, opts \\ []),
    do: QueryCommands.explain(client, query, params, opts)

  @doc """
  Runs a query and says what it cost: how much was read for how many results.

  Use it to find out why a query is slow. Unlike `explain/4` it does the work, so do
  not call it for every request. `query` and `params` are as in `query/4`, without
  `EXPLAIN` in the text.

  Options: `:timeout`, `:call_timeout` and `:lane_id`, see
  [Options that every function takes](#module-options-that-every-function-takes).

  Returns a `FerricStore.Flow.QueryExplainResult` with `actual`, or `{:error, error}`.

  ## Examples

      report =
        FerricStore.Flow.explain_analyze(
          client,
          "FROM runs WHERE partition_key = @tenant AND state = 'failed' " <>
            "ORDER BY updated_at_ms DESC LIMIT 20 RETURN RECORDS",
          %{"tenant" => "shop-7"}
        )

      {report.actual.scanned_entries, report.actual.result_records}
  """
  def explain_analyze(client, query, params \\ %{}, opts \\ []),
    do: QueryCommands.explain_analyze(client, query, params, opts)

  @doc """
  Says which indexes answer queries, and whether they are ready.

  Use it after an upgrade, to see whether new indexes are complete. `index_id` picks one; `nil` means all.

  Options: `:timeout`, `:call_timeout` and `:lane_id`, see
  [Options that every function takes](#module-options-that-every-function-takes).

  Returns a `FerricStore.Flow.QueryIndexStatus`, or `{:error, error}`.

  ## Examples

      status = FerricStore.Flow.query_indexes(client)

      # Not empty while the server still builds one.
      for index <- status.indexes, not index.queryable, do: {index.id, index.state}
  """
  def query_indexes(client, index_id \\ nil, opts \\ []),
    do: QueryCommands.query_indexes(client, index_id, opts)

  @doc """
  Sets how all Flows of a type behave: retries, limits, order and what is indexed.

  Set it once when you deploy. What you do not name stays as it was. An option of a
  single Flow, such as `:retention_ttl_ms` in `create/3`, wins over the policy.

  ## Options

    * `:retry` - what `retry/3` does, as a keyword list or map with
      `:max_retries` (0 to 1,000, `3` unless given), `:backoff` and `:exhausted_to`
      (the state after the last attempt, `"failed"` unless given). `:backoff` has
      `:kind` (`:none`, `:fixed`, `:linear` or `:exponential`, which is the default),
      `:base_ms` (the first wait, `1_000`), `:max_ms` (the longest wait, `30_000`)
      and `:jitter_pct` (how much to vary each wait, `20` percent).
    * `:archive` - archive class for finished Flows once retention ends, 1..32 `[a-z0-9-]`
      bytes excluding `"none"` (requires `ferricstore2` `v0.2.18` or newer; type-level only).
      Pass `nil` or `:none` to clear; omit to leave unchanged.
    * `:max_active_ms` - give up on a Flow this long after it was made, up to a
      year, or `:infinity`. No limit unless given.
    * `:max_releases` - how often a Flow may be released before a release counts as a
      retry, 0 to 1,000,000, `100` unless given.
    * `:indexed_attributes` - up to 3 names of attributes that the server keeps counts
      of, for `FerricStore.SDK.Flow.stats/3`, `FerricStore.SDK.Flow.attributes/3` and
      `FerricStore.SDK.Flow.attribute_values/3`. `search/2` and `query/4` do not need it.
    * `:indexed_state_meta` - one name of a fact of the states, for the same.
    * `:states` - rules for single states: a map of state to a keyword list or map with
      * `:mode` - `:parallel` (the default), or `:fifo`: one Flow at a time in each
        partition, oldest first. Such Flows need a partition and take no priority.
      * `:max_running` - no more than so many Flows of this state are claimed at the same
        time, on all machines together. `nil` takes the limit away. The workers of the
        SDK then wait; `claim_due/3` returns an error with the code
        `"GOVERNANCE_LIMIT_EXCEEDED"` when there is no room. See
        [Limits](governance.md#limit-how-many-flows-run).
      * `:retry` - as for the whole type.
      * `:retention` - as for the whole type.
      * `:governance` - the limits in the form of the server, instead of `:max_running`.
    * `:retention` - how long Flows are kept: `:ttl_ms` after a Flow ends, and
      `:history_max_events`. It cannot be in one call with `:max_running` or
      `:governance` of a state: set them in separate calls (this client refuses them
      together so it stays compatible with `ferricstore2`'s wire format).
    * `:replace` - `true` puts everything that you do not name back to its default.
    * `:expected_generation` - change the policy only if its `generation` is still
      this, so that two deploys cannot overwrite each other. `0` means only if there
      is none yet. The SDK never repeats such a call by itself.
    * `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns the new policy as a `FerricStore.Flow.PolicySnapshot`. When
  `:expected_generation` is old, it returns
  `{:error, %FerricStore.Flow.StalePolicyGenerationError{}}`: read the policy again
  and decide anew.

  ## Examples

      # Try a payment five times, then leave it for a person.
      policy =
        FerricStore.Flow.policy_set(client, "payment",
          retry: [
            max_retries: 5,
            backoff: [kind: :exponential, base_ms: 2_000, max_ms: 60_000],
            exhausted_to: "needs_help"
          ],
          indexed_attributes: ["customer"]
        )

      policy.generation

      # One message at a time in each conversation.
      FerricStore.Flow.policy_set(client, "message", states: %{"queued" => [mode: :fifo]})

      # Never render more than two videos at once, on all machines together.
      FerricStore.Flow.policy_set(client, "render", states: %{"queued" => [max_running: 2]})

      # Keep what is done for a day only.
      FerricStore.Flow.policy_set(client, "ping", retention: [ttl_ms: 86_400_000])
  """
  @spec policy_set(pid(), binary(), keyword()) ::
          FerricStore.Flow.PolicySnapshot.t()
          | {:error, FerricStore.Error.t() | FerricStore.Flow.StalePolicyGenerationError.t()}
  def policy_set(client, type, opts \\ []), do: PolicyCommands.set(client, type, opts)

  @doc """
  Reads the policy of a type, with the defaults filled in.

  ## Options

    * `:state` - only what holds in this state. The whole policy unless given.
    * `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a `FerricStore.Flow.PolicySnapshot`. For a type that nobody set a policy for
  its `generation` is `0`.

  ## Examples

      # Change a policy only if nobody else did since.
      policy = FerricStore.Flow.policy_get(client, "payment")

      FerricStore.Flow.policy_set(client, "payment",
        max_releases: 10,
        expected_generation: policy.generation
      )
  """
  @spec policy_get(pid(), binary(), keyword()) ::
          FerricStore.Flow.PolicySnapshot.t() | {:error, FerricStore.Error.t()}
  def policy_get(client, type, opts \\ []), do: PolicyCommands.get(client, type, opts)

  @doc """
  Stores a value beside Flows, and returns its reference.

  It has two uses. Without an owner it is a *shared value*: store a large input once
  and let a thousand Flows point at it with `:payload_ref`. With `:owner_flow_id` and
  `:name` it is a *named value* of one Flow, which goes away with that Flow.

  ## Options

    * `:partition_key` - the partition of the Flows that use it. Flows of another
      partition that point at it are refused with `CROSSSLOT`.
    * `:ttl_ms` - remove a shared value after this many milliseconds. It stays
      unless given. Not for a named value.
    * `:owner_flow_id`, `:name` - the Flow it belongs to and its name there, up to
      256 bytes. Give both or none.
    * `:override` - `true` replaces a named value that is there. Otherwise storing
      other content under the name is refused.
    * `:local_cache` - accepted for backwards compatibility; ignored by `ferricstore2`.
    * `:codec`, `:now_ms`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a map with `"ref"`, and for a named value also `"name"`, `"version"` and
  `"created"`.

  ## Examples

      # One price list for all shops, stored once.
      %{"ref" => ref} = FerricStore.Flow.value_put(client, "books 10, pens 2", partition_key: "prices")

      "OK" =
        FerricStore.Flow.create(client, "shop-7",
          type: "reprice",
          partition_key: "prices",
          payload_ref: ref
        )
  """
  def value_put(client, value, opts \\ []), do: ValueCommands.put(client, value, opts)

  @doc """
  Reads values by their references.

  The references are those that `value_put/3` returned, and the `"payload_ref"`,
  `"result_ref"`, `"error_ref"` and `"value_refs"` of a Flow. Use it for content that
  is too large for `get/3`.

  ## Options

    * `:max_bytes` - the largest value to read. Every value comes whole unless given.
      With it, one that is larger makes the whole call an error:
      `{:flow_value_too_large, %{ref: ref, size: bytes}}`.
    * `:value_max_bytes`, `:payload_max_bytes` - older names of the same limit.
    * `:codec`, `:timeout`, `:call_timeout`, `:lane_id` - see
      [Options that every function takes](#module-options-that-every-function-takes).

  Returns a list in the order of `refs`, with `nil` for a value that is not there. An
  empty list of references returns `[]`.

  ## Examples

      # The result is a report of a few hundred kilobytes.
      flow = FerricStore.Flow.get(client, "report-1", payload: true)

      [_report] =
        FerricStore.Flow.value_mget(client, [flow["result_ref"]], timeout: 30_000)
  """
  def value_mget(client, refs, opts \\ []), do: ValueCommands.mget(client, refs, opts)

  @doc """
  Builds the request that `get/3` sends, without sending it.

  The functions that end in `_payload` are for tests, and for sending a command
  yourself with `FerricStore.command/4`. They take the options of the function they
  are named after, but do not check them.

  ## Examples

      iex> FerricStore.Flow.get_payload("order-1001", payload: true)
      %{"id" => "order-1001", "payload" => true}
  """
  def get_payload(id, opts \\ []), do: Payload.get_payload(id, opts)

  @doc """
  Builds the request that `history/3` sends, without sending it; see `get_payload/2`.

  ## Examples

      iex> FerricStore.Flow.history_payload("order-1001", count: 5, rev: true)
      %{"count" => 5, "id" => "order-1001", "rev" => true}
  """
  def history_payload(id, opts \\ []), do: Payload.history_payload(id, opts)

  @doc """
  Builds the request that `create/3` sends, without sending it; see `get_payload/2`.

  Give `:now_ms` in a test, so that the same request comes out every time. Without
  `:type` it raises a `KeyError`.

  ## Examples

      iex> FerricStore.Flow.create_payload("order-1001", type: "order", payload: "3 books", now_ms: 0)
      %{
        "id" => "order-1001",
        "now_ms" => 0,
        "payload" => "3 books",
        "run_at_ms" => 0,
        "state" => "queued",
        "type" => "order"
      }
  """
  def create_payload(id, opts), do: Payload.create_payload(id, opts)

  @doc """
  Builds the request that `create_many/3` sends, without sending it; see
  `get_payload/2`.

  An item that the server would not understand gives `{:error, reason}`.

  ## Examples

      iex> FerricStore.Flow.create_many_payload([{"mail-1", "to customer 41"}], type: "email", now_ms: 0)
      %{
        "items" => [["mail-1", "to customer 41"]],
        "now_ms" => 0,
        "run_at_ms" => 0,
        "state" => "queued",
        "type" => "email"
      }
  """
  def create_many_payload(items, opts), do: Payload.create_many_payload(items, opts)

  @doc """
  Builds the request that `claim_due/3` sends, without sending it; see
  `get_payload/2`.

  ## Examples

      iex> FerricStore.Flow.claim_due_payload("email", worker: "mailer-1", limit: 10)
      %{
        "lease_ms" => 30_000,
        "limit" => 10,
        "return" => "JOBS_COMPACT_ATTRS",
        "type" => "email",
        "worker" => "mailer-1"
      }
  """
  def claim_due_payload(type, opts), do: Payload.claim_due_payload(type, opts)

  @doc """
  Builds the request that `transition/3` sends, without sending it; see
  `get_payload/2`.

  ## Examples

      iex> FerricStore.Flow.transition_payload("order-1001",
      ...>   from_state: "running",
      ...>   to_state: "packed",
      ...>   lease_token: "packer-1:1:1",
      ...>   fencing_token: 1,
      ...>   now_ms: 0
      ...> )
      %{
        "fencing_token" => 1,
        "from_state" => "running",
        "id" => "order-1001",
        "lease_token" => "packer-1:1:1",
        "now_ms" => 0,
        "run_at_ms" => 0,
        "to_state" => "packed"
      }
  """
  def transition_payload(id, opts), do: Payload.transition_payload(id, opts)

  @doc """
  Builds the request that `complete/3` sends, without sending it; see
  `get_payload/2`.

  ## Examples

      iex> FerricStore.Flow.complete_payload("mail-1",
      ...>   lease_token: "w1:1:1",
      ...>   fencing_token: 1,
      ...>   result: "sent",
      ...>   now_ms: 0
      ...> )
      %{
        "fencing_token" => 1,
        "id" => "mail-1",
        "lease_token" => "w1:1:1",
        "now_ms" => 0,
        "result" => "sent"
      }
  """
  def complete_payload(id, opts), do: Payload.complete_payload(id, opts)

  @doc """
  Builds the request that `retry/3` sends, without sending it; see `get_payload/2`.

  ## Examples

      iex> FerricStore.Flow.retry_payload("mail-1",
      ...>   lease_token: "w1:1:1",
      ...>   fencing_token: 1,
      ...>   error: "503",
      ...>   now_ms: 0
      ...> )
      %{
        "error" => "503",
        "fencing_token" => 1,
        "id" => "mail-1",
        "lease_token" => "w1:1:1",
        "now_ms" => 0
      }
  """
  def retry_payload(id, opts), do: Payload.retry_payload(id, opts)

  @doc """
  Builds the request that `fail/3` sends, without sending it; see `get_payload/2`.

  ## Examples

      iex> FerricStore.Flow.fail_payload("photo-1",
      ...>   lease_token: "w1:1:1",
      ...>   fencing_token: 1,
      ...>   error: "not an image",
      ...>   now_ms: 0
      ...> )
      %{
        "error" => "not an image",
        "fencing_token" => 1,
        "id" => "photo-1",
        "lease_token" => "w1:1:1",
        "now_ms" => 0
      }
  """
  def fail_payload(id, opts), do: Payload.fail_payload(id, opts)

  @doc """
  Builds the request that `cancel/3` sends, without sending it; see `get_payload/2`.

  ## Examples

      iex> FerricStore.Flow.cancel_payload("order-1001",
      ...>   fencing_token: 0,
      ...>   reason: "customer changed their mind",
      ...>   now_ms: 0
      ...> )
      %{
        "fencing_token" => 0,
        "id" => "order-1001",
        "now_ms" => 0,
        "reason" => "customer changed their mind"
      }
  """
  def cancel_payload(id, opts), do: Payload.cancel_payload(id, opts)

  @doc """
  Builds the request that `signal/3` sends, without sending it; see `get_payload/2`.

  ## Examples

      iex> FerricStore.Flow.signal_payload("order-1001",
      ...>   signal: "paid",
      ...>   if_state: "awaiting_payment",
      ...>   transition_to: "paid",
      ...>   now_ms: 0
      ...> )
      %{
        "id" => "order-1001",
        "if_state" => "awaiting_payment",
        "now_ms" => 0,
        "signal" => "paid",
        "transition_to" => "paid"
      }
  """
  def signal_payload(id, opts), do: Payload.signal_payload(id, opts)

  @doc """
  Builds the request that `complete_many/3` sends, without sending it; see
  `get_payload/2`.

  ## Examples

      iex> jobs = [%{"id" => "mail-1", "lease_token" => "w1:1:1", "fencing_token" => 1}]
      iex> FerricStore.Flow.complete_many_payload(jobs, now_ms: 0)
      %{"items" => [["mail-1", "w1:1:1", 1]], "now_ms" => 0}
  """
  def complete_many_payload(jobs, opts \\ []), do: Payload.complete_many_payload(jobs, opts)

  @doc """
  Builds the request that `policy_set/3` sends, without sending it; see
  `get_payload/2`.

  Unlike the others it checks its options, and returns `{:error, reason}` for one
  that is wrong.

  ## Examples

      iex> FerricStore.Flow.policy_set_payload("payment", max_releases: 10)
      %{"max_releases" => 10, "type" => "payment"}

      iex> FerricStore.Flow.policy_set_payload("payment", max_releases: -1)
      {:error, {:invalid_policy_option, "max_releases"}}
  """
  def policy_set_payload(type, opts), do: Payload.ok(PolicyCommand.set_payload(type, opts))

  @doc """
  Builds the request that `policy_get/3` sends, without sending it; see
  `get_payload/2`.

  ## Examples

      iex> FerricStore.Flow.policy_get_payload("payment", state: "queued")
      %{"state" => "queued", "type" => "payment"}
  """
  def policy_get_payload(type, opts \\ []), do: Payload.ok(PolicyCommand.get_payload(type, opts))

  @doc """
  Registers a worker in a pool and returns its assigned partitions (`FLOW.WORKER_HEARTBEAT`,
  `ferricstore2` `v0.2.18`+). See `FerricStore.Flow.Workers.heartbeat/5` for options.

  ## Examples

      beat = FerricStore.Flow.worker_heartbeat(client, "render", "gpu-1", ["anime", "photo"])
      beat.assigned_partitions
  """
  @spec worker_heartbeat(pid(), binary(), binary(), [binary()], keyword()) :: map() | err()
  def worker_heartbeat(c, p, w, ks, o \\ []), do: Workers.heartbeat_value(c, p, w, ks, o)

  @doc """
  Removes a worker from a pool (`FLOW.WORKER_LEAVE`, `ferricstore2` `v0.2.18`+).
  See `FerricStore.Flow.Workers.leave/4`.

  ## Examples

      "OK" = FerricStore.Flow.worker_leave(client, "render", "gpu-1")
  """
  @spec worker_leave(pid(), binary(), binary(), keyword()) :: binary() | err()
  def worker_leave(c, p, w, o \\ []), do: Workers.leave_value(c, p, w, o)

  @doc """
  Lists live workers in a pool (`FLOW.WORKERS`, `ferricstore2` `v0.2.18`+).
  See `FerricStore.Flow.Workers.list/3`.

  ## Examples

      pool = FerricStore.Flow.list_workers(client, "render")
      pool.count
  """
  @spec list_workers(pid(), binary(), keyword()) :: map() | err()
  def list_workers(c, p, o \\ []), do: Workers.list_value(c, p, o)

  @doc """
  Reads S3 archive status (`FLOW.ARCHIVE.STATUS`, `ferricstore2` `v0.2.18`+).
  See `FerricStore.Flow.Archive.status/2`.

  ## Examples

      status = FerricStore.Flow.archive_status(client)
      status.configured
  """
  @spec archive_status(pid(), keyword()) :: map() | err()
  def archive_status(c, o \\ []), do: Archive.status_value(c, o)

  @doc """
  Reads one archived Flow (`FLOW.ARCHIVE.GET`, `ferricstore2` `v0.2.18`+). Returns `nil`
  only when no pack holds the Flow; errors never become `nil`. See
  `FerricStore.Flow.Archive.get/3`.

  ## Examples

      flow = FerricStore.Flow.archive_get(client, "invoice-7", partition_key: "acme")
      flow["state"]
  """
  @spec archive_get(pid(), binary(), keyword()) :: map() | nil | err()
  def archive_get(c, id, o \\ []), do: Archive.get_value(c, id, o)

  @doc """
  Lists one page of archived Flows (`FLOW.ARCHIVE.LIST`, `ferricstore2` `v0.2.18`+).
  See `FerricStore.Flow.Archive.list/3`.

  ## Examples

      page = FerricStore.Flow.archive_list(client, "invoice", limit: 100)
      _summary = {length(page.flows), page.cursor}
  """
  @spec archive_list(pid(), binary(), keyword()) :: map() | err()
  def archive_list(c, type, o \\ []), do: Archive.list_value(c, type, o)

  @doc """
  Lazily streams archived Flows, paging until `cursor == nil` and deduplicating
  `{partition_key, id, version}`. See `FerricStore.Flow.Archive.stream/3`.

  ## Examples

      entries = client |> FerricStore.Flow.archive_stream("invoice") |> Enum.take(10)
      _count = length(entries)
  """
  @spec archive_stream(pid(), binary(), keyword()) :: Enumerable.t()
  def archive_stream(c, type, o \\ []), do: Archive.stream(c, type, o)

  @doc """
  Restores an archived Flow back onto the node (`FLOW.ARCHIVE.RESTORE`, `ferricstore2`
  `v0.2.18`+). See `FerricStore.Flow.Archive.restore/3`.

  ## Examples

      restored = FerricStore.Flow.archive_restore(client, "invoice-7", partition_key: "acme")
      restored["state"]
  """
  @spec archive_restore(pid(), binary(), keyword()) :: map() | err()
  def archive_restore(c, id, o \\ []), do: Archive.restore_value(c, id, o)

  @doc """
  Permanently erases a Flow from every archive pack (`FLOW.ARCHIVE.ERASE`, `ferricstore2`
  `v0.2.18`+, default timeout `60_000` ms). See `FerricStore.Flow.Archive.erase/3`.

  ## Examples

      erased = FerricStore.Flow.archive_erase(client, "invoice-7", partition_key: "acme")
      erased.flows
  """
  @spec archive_erase(pid(), binary(), keyword()) :: map() | err()
  def archive_erase(c, id, o \\ []), do: Archive.erase_value(c, id, o)
end
