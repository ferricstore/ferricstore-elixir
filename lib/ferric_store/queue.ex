defmodule FerricStore.Queue do
  @moduledoc """
  A queue of jobs on disk: put work in, and let workers take it out one by one.

  For work that should not hold up a web request, or that must survive a restart:
  send this e-mail, make a thumbnail, tell the warehouse. A job is on disk before
  `enqueue/3` returns, each one goes to one worker at a time, and when a worker
  crashes its jobs go to another.

      queue = FerricStore.Queue.new(client, "email")

      "OK" = FerricStore.Queue.enqueue(queue, "mail-1001", payload: "to order 1001")

      FerricStore.Queue.run_once(queue, fn job ->
        MyApp.Mailer.deliver(job["payload"])
      end)

  `run_once/3` does one turn, which is right for a script or a test. In an
  application put a `FerricStore.Queue.Worker` under your supervisor.

  A job here is a Flow whose type is the name of the queue, so everything in
  `FerricStore.Flow` works on it too: `FerricStore.Flow.get/3` with the id of the
  job tells where it is. For work of several steps, for waiting, and for retries
  that the handler asks for, use `FerricStore.Workflow`.

  ## What happens to a job

    * The handler returns: the job is completed.
    * The handler returns `{:error, reason}` or raises: the job **fails for good**.
      A queue does not try again by itself. For another try later use
      `FerricStore.Workflow.Worker`, whose handlers can answer `{:retry, opts}`, or claim
      in a loop of your own and call `FerricStore.Flow.retry/3`.
    * The worker dies, or takes longer than the lease: the job is due again, and the
      next claim takes it. So a job can run twice; make its effects safe to repeat,
      for example with the id of the job as the idempotency key.

  ## Fields

  `new/3` makes this struct. Its fields can be read, and changed with `%{queue | …}`.

    * `:client` - the client that the calls go through.
    * `:type` - the name of the queue: the type of its Flows.
    * `:state` - the state that jobs wait in, `"queued"`.
    * `:worker` - the name shown as the owner of a claimed job, `"elixir-worker"`.
    * `:lease_ms` - how long a claim holds a job, in milliseconds, `30_000`.
    * `:codec` - how payloads and results become bytes, `FerricStore.Codec.Raw`.
  """

  alias FerricStore.FailureFormatter
  alias FerricStore.Flow
  alias FerricStore.Flow.{CodecError, ConsumerConfig}
  alias FerricStore.Flow.LeaseKeeper
  alias FerricStore.Flow.Options
  alias FerricStore.Queue.{BatchRunner, WorkerJobs}
  alias FerricStore.Result
  alias FerricStore.Types

  defstruct [
    :client,
    :type,
    state: "queued",
    worker: "elixir-worker",
    lease_ms: 30_000,
    codec: FerricStore.Codec.Raw
  ]

  @config_defaults [
    state: "queued",
    worker: "elixir-worker",
    lease_ms: 30_000,
    codec: FerricStore.Codec.Raw
  ]

  @doc """
  Describes a queue. It sends nothing, so make one wherever you need it.

  `type` is the name of the queue. Producers and workers that use the same name
  share it.

  ## Options

    * `:worker` - a name for this worker, `"elixir-worker"` unless given. It shows up
      as the owner of a job, so put the machine into it.
    * `:lease_ms` - how long a claim holds a job, `30_000` unless given. Workers and
      `run_once/3` extend it while they work, so it says how soon others take over from
      one that died. A job from `claim/2` you must finish in that time.
    * `:codec` - see `FerricStore.Codec`. `FerricStore.Codec.Raw`, which takes
      binaries, unless given. Producers and workers need the same one.
    * `:state` - the state that jobs wait in, `"queued"` unless given.

  Raises an `ArgumentError` for an option that is unknown or wrong.

  ## Examples

      queue =
        FerricStore.Queue.new(client, "email",
          worker: "mailer@" <> to_string(node()),
          lease_ms: 60_000,
          codec: FerricStore.Codec.JSON
        )

      "OK" = FerricStore.Queue.enqueue(queue, "mail-1001", payload: %{order: 1001})
  """
  def new(client, type, opts \\ []) do
    config = ConsumerConfig.validate!(client, type, opts, @config_defaults)
    struct!(__MODULE__, [client: client, type: type] ++ config)
  end

  @doc """
  Puts a job into the queue.

  `id` names the job. Take one that says what it is, such as `"mail-1001"`: a second
  job with the same id is refused with `ERR flow already exists`, so that a double
  click does not send two e-mails.

  Options are those of `FerricStore.Flow.create/3`, among them `:payload`,
  `:run_at_ms` (not before this time), `:priority` (`0` to `2`), `:idempotent` and
  `:partition_key`. The queue fills in `:type`, `:state` and `:codec`. Workers find
  jobs with a `:partition_key` only when they claim that partition or `:any`.

  Returns `"OK"` or `{:error, error}`.

  ## Examples

      # Ask for a review in three days.
      in_three_days = System.system_time(:millisecond) + 3 * 86_400_000

      "OK" =
        FerricStore.Queue.enqueue(queue, "review-1001",
          payload: "order 1001",
          run_at_ms: in_three_days
        )
  """
  def enqueue(%__MODULE__{} = queue, id, opts \\ []) do
    with_flow_options(
      :create,
      [type: queue.type, state: queue.state, codec: queue.codec],
      opts,
      &Flow.enqueue(queue.client, id, &1)
    )
  end

  @doc """
  Puts many jobs into the queue with one request.

  Much faster than one `enqueue/3` for each. An item is an id, `{id, payload}`, or a
  map with `:id`, `:payload`, `:partition_key` and `:max_active_ms`. Options are those
  of `FerricStore.Flow.create_many/3`, and hold for all of them.

  Returns `"OK"` when all were stored. If one was refused it returns a list that says
  so for each item; see `FerricStore.Flow.create_many/3`, also for `:independent`.

  ## Examples

      "OK" =
        FerricStore.Queue.enqueue_many(queue, [
          {"mail-1001", "to order 1001"},
          {"mail-1002", "to order 1002"}
        ])
  """
  def enqueue_many(%__MODULE__{} = queue, items, opts \\ []) do
    with_flow_options(
      :create_many,
      [type: queue.type, state: queue.state, codec: queue.codec],
      opts,
      &Flow.create_many(queue.client, items, &1)
    )
  end

  @doc """
  Takes jobs out of the queue, for a loop of your own.

  `run_once/3` and `FerricStore.Queue.Worker` do this for you. Finish each job with
  `complete/3`, `fail/3` or `release/3` before its lease runs out.

  Options are those of `FerricStore.Flow.claim_due/3`, among them `:limit` (`1` unless
  given), `:block_ms` (wait for work) and `:partition_key`. The queue fills in the
  state, the worker, the lease and the codec, and asks for whole records with their
  payloads.

  Returns a list of jobs, `[]` when nothing is due, or `{:error, error}`. A job is a
  map with text keys such as `"id"`, `"payload"`, `"attempts"` and `"attributes"`; all
  of them are listed at `FerricStore.Flow.get/3`.

  ## Examples

      case FerricStore.Queue.claim(queue, block_ms: 5_000) do
        [] -> :nothing_to_do
        [job] -> FerricStore.Queue.complete(queue, job, result: "sent")
      end
  """
  def claim(%__MODULE__{} = queue, opts \\ []) do
    with_flow_options(
      :claim_due,
      [
        state: queue.state,
        worker: queue.worker,
        lease_ms: queue.lease_ms,
        include_record: true,
        payload: true,
        codec: queue.codec
      ],
      opts,
      &Flow.claim_due(queue.client, queue.type, &1)
    )
  end

  @doc """
  Says that a claimed job is done.

  `job` is the map from `claim/2`, which carries the lease. Options are those of
  `FerricStore.Flow.complete/3`; `:result` stores what came out, encoded with the codec
  of the queue.

  Returns `"OK"` or `{:error, error}`. `ERR stale flow lease` means that the lease ran
  out and another worker has the job.

  ## Examples

      [job] = FerricStore.Queue.claim(queue)
      "OK" = FerricStore.Queue.complete(queue, job, result: MyApp.Images.thumbnail(job["payload"]))
  """
  def complete(%__MODULE__{} = queue, job, opts \\ []),
    do: settle(queue, :complete, job, opts, &Flow.complete/3)

  @doc """
  Says that many claimed jobs are done, with one request.

  Options are those of `FerricStore.Flow.complete_many/3`. A `:result` is the same for
  all of them.

  Returns `"OK"` when all were completed, else a list that says what was refused; see
  `FerricStore.Flow.complete_many/3`.

  ## Examples

      jobs = FerricStore.Queue.claim(queue, limit: 100)
      Enum.each(jobs, &MyApp.Mailer.deliver(&1["payload"]))

      FerricStore.Queue.complete_many(queue, jobs, independent: true, return_ok_on_success: true)
  """
  def complete_many(%__MODULE__{} = queue, jobs, opts \\ []) do
    with_flow_options(
      :complete_many,
      [codec: queue.codec],
      opts,
      &Flow.complete_many(queue.client, jobs, &1)
    )
  end

  @doc """
  Completes jobs and claims the next ones in one round trip, for a busy loop.

  Options are those of `FerricStore.Flow.complete_and_claim/4`; the queue fills in the
  state, the worker, the lease and the codec. The claimed jobs come **without their
  payloads**, unlike those of `claim/2`.

  Returns `%{completed: "OK", claimed: jobs}`. Look at both: either can be an
  `{:error, error}` while the other worked.

  ## Examples

      jobs = FerricStore.Queue.claim(queue, limit: 16)

      %{completed: "OK", claimed: next_jobs} =
        FerricStore.Queue.complete_and_claim(queue, jobs, limit: 16)
  """
  def complete_and_claim(%__MODULE__{} = queue, jobs, opts \\ []) do
    merged =
      [state: queue.state, worker: queue.worker, lease_ms: queue.lease_ms, codec: queue.codec]
      |> Keyword.merge(opts)

    Flow.complete_and_claim(queue.client, jobs, queue.type, merged)
  end

  @doc """
  Opens a connection on which the server sends the jobs of this queue as they come.

  `FerricStore.Queue.Worker` with `mode: :push` is the easy way to use it. `target` is
  a URL or the options of `FerricStore.start_link/1`, not a client. Options are those of
  `FerricStore.Flow.PushSubscription`; the queue fills in the state, the worker, the
  lease and the codec. Jobs come without their payloads.

  Returns `{:ok, subscription}` or `{:error, reason}`.

  ## Examples

      {:ok, subscription} = FerricStore.Queue.open_push_subscription(queue, url, max_batch: 16)
  """
  def open_push_subscription(%__MODULE__{} = queue, target, opts \\ []) do
    merged =
      [state: queue.state, worker: queue.worker, lease_ms: queue.lease_ms, codec: queue.codec]
      |> Keyword.merge(opts)

    Flow.open_push_subscription(target, queue.type, merged)
  end

  @doc """
  Says that a claimed job failed and must not be tried again.

  The job ends in the state `"failed"` and stays readable with its error. To try it
  again later, call `FerricStore.Flow.retry/3` with the tokens of the job in place of this.

  Options are those of `FerricStore.Flow.fail/3`; `:error` stores what went wrong,
  encoded with the codec of the queue. Returns `"OK"` or `{:error, error}`.

  ## Examples

      [job] = FerricStore.Queue.claim(queue)
      "OK" = FerricStore.Queue.fail(queue, job, error: "address does not exist")
  """
  def fail(%__MODULE__{} = queue, job, opts \\ []),
    do: settle(queue, :fail, job, opts, &Flow.fail/3)

  @doc """
  Hands a claimed job back without spending an attempt.

  For a worker that has to stop, or an account at its rate limit. Options are those of
  `FerricStore.Flow.release/3`: `:run_at_ms` delays the job and `:reason` goes into its
  history. Needs ferricstore2 0.2.11 or newer.

  Returns `"OK"` or `{:error, error}`.

  ## Examples

      [job] = FerricStore.Queue.claim(queue)

      "OK" =
        FerricStore.Queue.release(queue, job,
          reason: "rate limited",
          run_at_ms: System.system_time(:millisecond) + 60_000
        )
  """
  def release(%__MODULE__{} = queue, job, opts \\ []),
    do: settle(queue, :release, job, opts, &Flow.release/3)

  @doc """
  Hands many claimed jobs back with one request, without spending attempts.

  Options and answers are those of `FerricStore.Flow.release_many/3`. Needs ferricstore2
  0.2.11 or newer.

  ## Examples

      jobs = FerricStore.Queue.claim(queue, limit: 10)
      "OK" = FerricStore.Queue.release_many(queue, jobs, reason: "shutting down")
  """
  def release_many(%__MODULE__{} = queue, jobs, opts \\ []) do
    with_flow_options(
      :release_many,
      [codec: queue.codec],
      opts,
      &Flow.release_many(queue.client, jobs, &1)
    )
  end

  @doc """
  Claims jobs, runs a handler on each, and finishes them: one turn of a worker.

  For a script, a test or a cron job. In an application use `FerricStore.Queue.Worker`,
  which does this without end.

  The handler gets the job, a map as `claim/2` returns it. What it returns decides:

    * `{:error, reason}`, or an exception - the job fails for good, with the reason as
      its error.
    * `{:release, opts}` - the job goes back; see `release/3` for the options.
    * anything else - the job is completed, and the value is stored as its result.

  > #### The codec must be able to store the result {: .warning}
  >
  > `FerricStore.Codec.Raw`, the default, takes text, numbers and atoms. A handler that
  > returns `{:ok, "sent"}` or a map does its work, but the job **fails**, with
  > `what the handler returned cannot be stored` as its error. Return `:ok` or a binary, or
  > use another codec. A reason in `{:error, reason}` that the codec does not take is
  > stored as `inspect/1` prints it.

  ## Options

    * `:limit` - how many jobs to claim, `1` unless given.
    * `:max_concurrency` - how many handlers run at the same time, 1 to 256. As many as
      the machine has schedulers unless given.
    * `:lease_renewal` - `false` lets the leases end `:lease_ms` after the claim. Unless
      given they are extended until the handlers are done.
    * all others are those of `claim/2`.

  Returns a list with the answer for each job, `"OK"` or `{:error, error}`, and `[]` when
  nothing was due. If the claim itself fails, it returns `{:error, error}`.

  ## Examples

      # Work through what is there, twenty at a time.
      FerricStore.Queue.run_once(
        queue,
        fn job -> MyApp.Images.thumbnail(job["payload"]) end,
        limit: 20,
        max_concurrency: 4
      )
  """
  def run_once(%__MODULE__{} = queue, handler, opts \\ []) when is_function(handler, 1) do
    max_concurrency = BatchRunner.max_concurrency!(opts)

    claim_opts =
      opts |> Keyword.drop([:max_concurrency, :lease_renewal]) |> Keyword.put_new(:limit, 1)

    lease_ms = LeaseKeeper.lease_ms(opts, claim_opts, queue.lease_ms)

    case claim(queue, claim_opts) do
      {:error, _reason} = error ->
        error

      jobs when is_list(jobs) ->
        terminal_opts = Keyword.take(opts, [:timeout, :call_timeout, :lane_id])

        BatchRunner.map(
          jobs,
          &settle_job(queue, &1, handler, terminal_opts),
          &settle_task_exit(queue, &1, &2, terminal_opts),
          max_concurrency,
          {queue.client, lease_ms}
        )

      other ->
        {:error, {:invalid_claim_response, other}}
    end
  end

  defp settle_job(queue, job, handler, terminal_opts) do
    case invoke_handler(handler, job) do
      {:handler_error, reason} -> fail_with(queue, job, reason, terminal_opts)
      {:ok, {:error, reason}} -> fail_with(queue, job, reason, terminal_opts)
      {:ok, result} -> settle_result(queue, job, result, terminal_opts)
    end
  end

  defp settle_result(queue, job, result, terminal_opts) do
    answer =
      case WorkerJobs.release_opts(result) do
        {:ok, opts} -> release(queue, job, Keyword.merge(terminal_opts, opts))
        :error -> complete(queue, job, Keyword.put(terminal_opts, :result, result))
      end

    case CodecError.unstorable(answer) do
      nil -> answer
      unstorable -> fail_with(queue, job, unstorable, terminal_opts)
    end
  end

  defp fail_with(queue, job, reason, terminal_opts) do
    answer = fail(queue, job, Keyword.put(terminal_opts, :error, reason))

    if CodecError.unstorable(answer) && not is_binary(reason),
      do: fail_with(queue, job, FailureFormatter.inspect_term(reason), terminal_opts),
      else: answer
  end

  defp invoke_handler(handler, job) do
    {:ok, handler.(job)}
  rescue
    exception ->
      message = FailureFormatter.exception_message(exception, "unrenderable exception")
      {:handler_error, "handler exception: " <> message}
  catch
    kind, reason ->
      rendered = FailureFormatter.inspect_term(reason)
      {:handler_error, "handler #{kind}: " <> rendered}
  end

  defp settle_task_exit(queue, job, reason, terminal_opts) do
    message = "handler task exit: " <> task_exit_reason(reason)
    fail(queue, job, Keyword.put(terminal_opts, :error, message))
  end

  defp task_exit_reason(reason) when is_atom(reason), do: Atom.to_string(reason)
  defp task_exit_reason(reason), do: FailureFormatter.inspect_term(reason)

  defp settle(queue, operation, job, opts, function) do
    with_flow_options(
      operation,
      [
        partition_key: Types.get(job, :partition_key),
        lease_token: Types.get(job, :lease_token),
        fencing_token: Types.get(job, :fencing_token),
        codec: queue.codec
      ],
      opts,
      &function.(queue.client, Types.get(job, :id), &1)
    )
  end

  defp with_flow_options(operation, defaults, opts, function) do
    case Options.merge(operation, defaults, opts) do
      {:ok, merged} -> function.(merged)
      {:error, reason} -> Result.error(reason)
    end
  end
end
