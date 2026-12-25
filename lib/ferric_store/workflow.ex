defmodule FerricStore.Workflow do
  @moduledoc """
  Work that goes through several states: an order that is paid, packed and shipped.

  Each state is a place where a Flow waits for whoever does the next step. What was
  reached is on disk, so a crash or a deploy continues there and not at the beginning.
  Use a workflow in place of `FerricStore.Queue` when the work has steps, waits for
  something, needs retries, or starts other work.

      orders = FerricStore.Workflow.new(client, "order", initial_state: "paid")

      "OK" = FerricStore.Workflow.start(orders, "order-1001", payload: "3 books")

      [job] = FerricStore.Workflow.claim(orders, "paid")
      {job, _label} =
        FerricStore.Workflow.step(orders, job,
          name: "pack",
          to_state: "packed",
          run: fn -> "label for " <> job["payload"] end
        )

      "OK" =
        FerricStore.Workflow.complete(orders, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"]
        )

  In an application let `FerricStore.Workflow.Worker` do the claiming and finishing: you
  give it a function for each state.

  ## Three ways to the next state

    * `transition/5` moves the Flow and lets go of it. Any worker may do the next step.
      For steps of different teams or machines, and for waiting.
    * `advance/3` moves it and keeps it. For several steps in a row by one worker.
    * `step/3` runs a function, stores its result, and advances. For steps that must not
      be done twice, such as a payment.

  To wait for something outside, move the Flow to a state that no worker claims, and let
  `FerricStore.Flow.signal/3` move it on. To wait for other work, use
  `wait_for_children/4`. To wait for a time, give `:run_at_ms`.

  ## Fields

  `new/3` makes this struct.

    * `:client` - the client that the calls go through.
    * `:type` - the name of the workflow: the type of its Flows.
    * `:initial_state` - the state that `start/3` begins in, `"queued"`.
    * `:worker` - the name shown as the owner of a claimed Flow, `"elixir-workflow"`.
    * `:lease_ms` - how long a claim holds a Flow, in milliseconds, `30_000`.
    * `:codec` - how payloads and results become bytes, `FerricStore.Codec.Raw`.
  """

  alias FerricStore.Flow
  alias FerricStore.Flow.Children
  alias FerricStore.Flow.ConsumerConfig
  alias FerricStore.Flow.Options
  alias FerricStore.Result

  defstruct [
    :client,
    :type,
    initial_state: "queued",
    worker: "elixir-workflow",
    lease_ms: 30_000,
    codec: FerricStore.Codec.Raw
  ]

  @typedoc """
  What `new/3` returns; see [Fields](#module-fields).
  """
  @type t :: %__MODULE__{
          client: pid(),
          type: binary(),
          initial_state: binary(),
          worker: binary(),
          lease_ms: pos_integer(),
          codec: module()
        }

  @config_defaults [
    initial_state: "queued",
    worker: "elixir-workflow",
    lease_ms: 30_000,
    codec: FerricStore.Codec.Raw
  ]

  @doc """
  Describes a workflow. It sends nothing, so make one wherever you need it.

  `type` is the name of the workflow. Programs that use the same name work on the same
  Flows.

  ## Options

    * `:initial_state` - the state that `start/3` begins in, `"queued"` unless given.
    * `:worker` - a name for this worker, `"elixir-workflow"` unless given. It shows up as
      the owner of a Flow, so put the machine into it.
    * `:lease_ms` - how long a claim holds a Flow, `30_000` unless given. A worker extends
      it while it works, so it says how soon others take over from one that died. In a loop
      of your own take longer than the longest step; only `step/3` and `advance/3` extend
      it there.
    * `:codec` - see `FerricStore.Codec`. `FerricStore.Codec.Raw`, which takes binaries,
      unless given. Every program that works on these Flows needs the same one.

  Raises an `ArgumentError` for an option that is unknown or wrong.

  ## Examples

      orders =
        FerricStore.Workflow.new(client, "order",
          initial_state: "paid",
          lease_ms: 60_000,
          codec: FerricStore.Codec.JSON
        )

      "OK" = FerricStore.Workflow.start(orders, "order-1001", payload: %{books: 3})
  """
  def new(client, type, opts \\ []) do
    config = ConsumerConfig.validate!(client, type, opts, @config_defaults)
    struct!(__MODULE__, [client: client, type: type] ++ config)
  end

  @doc """
  Starts a Flow of this workflow, in its first state.

  `id` names it. Take one that says what it is, such as `"order-1001"`: a second start
  with the same id is refused with `ERR flow already exists`.

  Options are those of `FerricStore.Flow.create/3`, among them `:payload`,
  `:partition_key`, `:run_at_ms`, `:attributes` and `:idempotent`. The workflow fills in
  `:type`, `:state` and `:codec`.

  Returns `"OK"` or `{:error, error}`.

  ## Examples

      "OK" =
        FerricStore.Workflow.start(workflow, "order-1001",
          payload: "3 books",
          attributes: %{region: "eu"}
        )
  """
  def start(%__MODULE__{} = workflow, id, opts \\ []) do
    with_flow_options(
      :create,
      [type: workflow.type, state: workflow.initial_state, codec: workflow.codec],
      opts,
      &Flow.create(workflow.client, id, &1)
    )
  end

  @doc """
  Takes Flows that wait in `state`, for a loop of your own.

  `FerricStore.Workflow.Worker` does this for you. Options are those of
  `FerricStore.Flow.claim_due/3`, among them `:limit` (`1` unless given), `:block_ms` (wait
  for work) and `:partition_key`. The workflow fills in the worker, the lease and the
  codec, and asks for whole records with their payloads.

  Returns a list of jobs, `[]` when nothing is due, or `{:error, error}`. A job is a map
  with text keys; `"run_state"` is the state it was claimed from. `advance/3` and `step/3`
  take it as it is.

  ## Examples

      case FerricStore.Workflow.claim(workflow, "paid", block_ms: 5_000) do
        [] -> :nothing_to_do
        [job] -> FerricStore.Workflow.advance(workflow, job, to_state: "packed")
      end
  """
  def claim(%__MODULE__{} = workflow, state, opts \\ []) do
    with_flow_options(
      :claim_due,
      [{:state, state} | claim_defaults(workflow)],
      opts,
      &Flow.claim_due(workflow.client, workflow.type, &1)
    )
  end

  @doc false
  @spec claim_defaults(t()) :: keyword()
  def claim_defaults(%__MODULE__{} = workflow) do
    [
      worker: workflow.worker,
      lease_ms: workflow.lease_ms,
      include_record: true,
      payload: true,
      codec: workflow.codec
    ]
  end

  @doc """
  Sets how the Flows of this workflow are retried, limited and indexed.

  Call it when your application starts. Options are those of
  `FerricStore.Flow.policy_set/3`. Unlike there, **what you do not name goes back to its
  default**, so that the code is the whole truth; `replace: false` keeps it.

  Returns the policy as a `FerricStore.Flow.PolicySnapshot`, or `{:error, error}`. With
  `:expected_generation` a policy that somebody changed since gives a
  `FerricStore.Flow.StalePolicyGenerationError`.

  ## Examples

      # Five tries, then a person looks at it.
      policy =
        FerricStore.Workflow.install_policy(workflow,
          retry: [max_retries: 5, exhausted_to: "needs_help"],
          states: %{"charging" => [retry: [max_retries: 0]]}
        )

      policy.generation
  """
  @spec install_policy(t(), keyword()) :: FerricStore.Flow.PolicySnapshot.t() | {:error, term()}
  def install_policy(%__MODULE__{} = workflow, opts \\ []) do
    with_flow_options(
      :policy_set,
      [replace: true],
      opts,
      &Flow.policy_set(workflow.client, workflow.type, &1)
    )
  end

  @doc """
  Moves a claimed Flow to another state and lets go of it, for any worker to go on.

  `from_state` is `"running"` for a Flow that you claimed, not the state you claimed it
  from. Options are those of `FerricStore.Flow.transition/3`: `:lease_token` and
  `:fencing_token` from the job are required, and `:partition_key` if it has one.

  Returns `"OK"` or `{:error, error}`.

  ## Examples

      [job] = FerricStore.Workflow.claim(workflow, "paid")

      # Another team packs it.
      "OK" =
        FerricStore.Workflow.transition(workflow, job["id"], "running", "to_pack",
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"]
        )
  """
  def transition(%__MODULE__{} = workflow, id, from_state, to_state, opts) do
    with_flow_options(
      :transition,
      [from_state: from_state, to_state: to_state, codec: workflow.codec],
      opts,
      &Flow.transition(workflow.client, id, &1)
    )
  end

  @doc """
  Moves a claimed Flow to its next state and keeps hold of it.

  For several steps in a row by one worker. Options are those of
  `FerricStore.Flow.advance/3`: `:to_state` is required, and `:lease_ms` is that of the
  workflow unless given.

  Returns the job with **new tokens**; go on with that one. For errors see
  `FerricStore.Flow.advance/3`.

  ## Examples

      [job] = FerricStore.Workflow.claim(workflow, "paid")
      job = FerricStore.Workflow.advance(workflow, job, to_state: "packed")
      "packed" = job["run_state"]
  """
  @spec advance(t(), map(), keyword()) ::
          map()
          | {:error,
             FerricStore.Error.t() | FerricStore.Flow.DurableMutationOutcomeUnknownError.t()}
  def advance(%__MODULE__{} = workflow, job, opts) do
    with_flow_options(
      :advance,
      [lease_ms: workflow.lease_ms],
      opts,
      &Flow.advance(workflow.client, job, &1)
    )
  end

  @doc """
  Runs a function once, stores its result with the Flow, and moves the Flow on.

  If the worker dies later, the next one gets the stored result and the function does not
  run again. While it runs, or before its result is stored, a crash can still make it run
  twice, so give a provider an idempotency key that stays the same.

  Options are those of `FerricStore.Flow.step/3`: `:name`, `:run` and `:to_state` are
  required. The codec and the lease are those of the workflow unless given.

  Returns `{job, result}` with **new tokens** in the job, or `{:error, error}`; see
  `FerricStore.Flow.step/3`.

  ## Examples

      [job] = FerricStore.Workflow.claim(workflow, "paid")

      {job, charge_id} =
        FerricStore.Workflow.step(workflow, job,
          name: "charge",
          to_state: "charged",
          run: fn -> MyApp.Payments.charge(job["id"], idempotency_key: job["id"] <> ":charge") end
        )

      {job["run_state"], charge_id}
  """
  @spec step(t(), map(), keyword()) ::
          {map(), term()}
          | {:error,
             FerricStore.Error.t() | FerricStore.Flow.DurableMutationOutcomeUnknownError.t()}
  def step(%__MODULE__{} = workflow, job, opts) do
    with_flow_options(
      :step,
      [codec: workflow.codec, lease_ms: workflow.lease_ms],
      opts,
      &Flow.step(workflow.client, job, &1)
    )
  end

  @doc """
  Starts other Flows and lets this one wait until they are done.

  For work that splits up: a parcel for each warehouse, a chapter for each translator. The
  children and the wait are one write. The parent holds no worker while it waits; the
  server moves it on when the last child ends.

  `job` is the claimed parent. `children` and the options are those of
  `FerricStore.Flow.Children.wait_for_children/4`; the codec is that of the workflow.

  Returns `"OK"` or `{:error, error}`.

  ## Examples

      [job] = FerricStore.Workflow.claim(workflow, "paid")

      "OK" =
        FerricStore.Workflow.wait_for_children(
          workflow,
          job,
          [
            %{id: "parcel-1", type: "parcel", payload: "3 books"},
            %{id: "parcel-2", type: "parcel", payload: "1 lamp"}
          ],
          wait_state: "packing",
          success: "packed",
          failure: "needs_help"
        )
  """
  @spec wait_for_children(t(), map(), [map() | keyword()], keyword()) ::
          term() | {:error, FerricStore.Error.t()}
  def wait_for_children(%__MODULE__{} = workflow, job, children, opts) do
    Children.wait_for_children(
      workflow.client,
      job,
      children,
      Keyword.put_new(opts, :codec, workflow.codec)
    )
  end

  @doc """
  Reads what the children of a Flow returned.

  Call it when the parent goes on after `wait_for_children/4`. `parent` is the claimed job
  or the id of the parent. Options are those of
  `FerricStore.Flow.Children.child_results/3`; the codec is that of the workflow.

  Returns a `FerricStore.Flow.ChildGroupResults`, or `nil` when the Flow has no such group.

  ## Examples

      group = FerricStore.Workflow.child_results(workflow, "order-1001")
      for child <- group.children, do: {child.id, child.status, child.result}
  """
  @spec child_results(t(), map() | binary(), keyword()) ::
          FerricStore.Flow.ChildGroupResults.t() | nil | {:error, FerricStore.Error.t()}
  def child_results(%__MODULE__{} = workflow, parent, opts \\ []) do
    opts = Keyword.put_new(opts, :codec, workflow.codec)

    case parent do
      %{} = job ->
        Children.child_results(
          workflow.client,
          job["id"],
          Keyword.put_new(opts, :partition_key, job["partition_key"])
        )

      id ->
        Children.child_results(workflow.client, id, opts)
    end
  end

  @doc """
  Completes jobs and claims the next ones in `state`, in one round trip.

  Options are those of `FerricStore.Flow.complete_and_claim/4`; the workflow fills in the
  worker, the lease and the codec. The claimed jobs come **without payloads**.

  Returns `%{completed: "OK", claimed: jobs}`; look at both.

  ## Examples

      jobs = FerricStore.Workflow.claim(workflow, "packed", limit: 16)

      %{completed: "OK", claimed: next_jobs} =
        FerricStore.Workflow.complete_and_claim(workflow, jobs, "packed", limit: 16)
  """
  def complete_and_claim(%__MODULE__{} = workflow, jobs, state, opts \\ []) do
    merged =
      [state: state, worker: workflow.worker, lease_ms: workflow.lease_ms, codec: workflow.codec]
      |> Keyword.merge(opts)

    Flow.complete_and_claim(workflow.client, jobs, workflow.type, merged)
  end

  @doc """
  Opens a connection on which the server sends the Flows that wait in `state`.

  `target` is a URL or the options of `FerricStore.start_link/1`, not a client. Options are
  those of `FerricStore.Flow.PushSubscription`; the workflow fills in the worker, the lease
  and the codec. Jobs come without their payloads.

  Returns `{:ok, subscription}` or `{:error, reason}`.

  ## Examples

      {:ok, subscription} =
        FerricStore.Workflow.open_push_subscription(workflow, url, "paid", include_state: true)
  """
  def open_push_subscription(%__MODULE__{} = workflow, target, state, opts \\ []) do
    merged =
      [state: state, worker: workflow.worker, lease_ms: workflow.lease_ms, codec: workflow.codec]
      |> Keyword.merge(opts)

    Flow.open_push_subscription(target, workflow.type, merged)
  end

  @doc """
  Says that a Flow is done, and stores its result.

  Options are those of `FerricStore.Flow.complete/3`: `:lease_token` and `:fencing_token`
  from the job are required, `:partition_key` if it has one, and `:result` is encoded with
  the codec of the workflow.

  Returns `"OK"` or `{:error, error}`.

  ## Examples

      [job] = FerricStore.Workflow.claim(workflow, "packed")

      "OK" =
        FerricStore.Workflow.complete(workflow, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"],
          result: "parcel 9Z"
        )
  """
  def complete(%__MODULE__{} = workflow, id, opts),
    do: settle(workflow, :complete, id, opts, &Flow.complete/3)

  @doc """
  Says that a step failed but is worth another try, after a wait.

  The policy of the workflow decides how long and how often; see `install_policy/2`.
  Options are those of `FerricStore.Flow.retry/3`: `:lease_token` and `:fencing_token` from
  the job are required, `:partition_key` if it has one, and `:error` says what went wrong.

  Returns `"OK"` or `{:error, error}`.

  ## Examples

      [job] = FerricStore.Workflow.claim(workflow, "packed")

      "OK" =
        FerricStore.Workflow.retry(workflow, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"],
          error: "the carrier does not answer"
        )
  """
  def retry(%__MODULE__{} = workflow, id, opts),
    do: settle(workflow, :retry, id, opts, &Flow.retry/3)

  @doc """
  Says that a Flow failed for good.

  Options are those of `FerricStore.Flow.fail/3`: `:lease_token` and `:fencing_token` from
  the job are required, `:partition_key` if it has one, and `:error` says what went wrong.

  Returns `"OK"` or `{:error, error}`.

  ## Examples

      [job] = FerricStore.Workflow.claim(workflow, "packed")

      "OK" =
        FerricStore.Workflow.fail(workflow, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"],
          error: "the address does not exist"
        )
  """
  def fail(%__MODULE__{} = workflow, id, opts),
    do: settle(workflow, :fail, id, opts, &Flow.fail/3)

  @doc """
  Hands a claimed Flow back to its state without spending an attempt.

  For a worker that has to stop, or an account at its rate limit. Options are those of
  `FerricStore.Flow.release/3`: `:lease_token` and `:fencing_token` from the job are
  required, `:partition_key` if it has one. Needs ferricstore2 0.2.11 or newer.

  Returns `"OK"` or `{:error, error}`.

  ## Examples

      [job] = FerricStore.Workflow.claim(workflow, "packed")

      "OK" =
        FerricStore.Workflow.release(workflow, job["id"],
          partition_key: job["partition_key"],
          lease_token: job["lease_token"],
          fencing_token: job["fencing_token"],
          reason: "shutting down"
        )
  """
  def release(%__MODULE__{} = workflow, id, opts),
    do: settle(workflow, :release, id, opts, &Flow.release/3)

  defp settle(workflow, operation, id, opts, function) do
    with_flow_options(
      operation,
      [codec: workflow.codec],
      opts,
      &function.(workflow.client, id, &1)
    )
  end

  defp with_flow_options(operation, defaults, opts, function) do
    case Options.merge(operation, defaults, opts) do
      {:ok, merged} -> function.(merged)
      {:error, reason} -> Result.error(reason)
    end
  end
end
