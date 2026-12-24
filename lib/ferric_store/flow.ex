defmodule FerricStore.Flow do
  @moduledoc "High-level FerricFlow helpers using native commands and compact claim defaults. FQL1 query rules, pitfalls, and `history/3` options are in the README and `docs/client.md`."

  alias FerricStore.Flow.{
    BatchCommands,
    CompleteAndClaim,
    DurableStep,
    LifecycleCommands,
    Payload,
    PolicyCommand,
    PolicyCommands,
    PushSubscription,
    QueryCommands,
    ValueCommands
  }

  def create(client, id, opts), do: LifecycleCommands.create(client, id, opts)
  def enqueue(client, id, opts), do: LifecycleCommands.enqueue(client, id, opts)
  def transition(client, id, opts), do: LifecycleCommands.transition(client, id, opts)
  def complete(client, id, opts), do: LifecycleCommands.complete(client, id, opts)
  def retry(client, id, opts), do: LifecycleCommands.retry(client, id, opts)
  def fail(client, id, opts), do: LifecycleCommands.fail(client, id, opts)

  @doc "Hands a claimed Flow back, for a worker that must stop; no attempt is spent. `:run_at_ms` delays it, `:reason` (1 to 64 bytes) goes to its history. Needs ferricstore2 0.2.11+."
  def release(client, id, opts), do: LifecycleCommands.release(client, id, opts)
  def cancel(client, id, opts), do: LifecycleCommands.cancel(client, id, opts)
  def signal(client, id, opts), do: LifecycleCommands.signal(client, id, opts)

  @doc "Atomically advances a claim and returns its refreshed lease. Reads identity, run state, and fencing from `job`; pass `:to_state`. " <>
         "Uncertain commits return `FerricStore.Flow.DurableMutationOutcomeUnknownError`."
  def advance(client, job, opts), do: DurableStep.advance(client, job, opts)

  @doc "Runs and journals a stable named closure, advances the logical state, and returns `{refreshed_job, stored_result}`. Replays return the stored value. " <>
         "External effects still need provider idempotency; see `FerricStore.Flow.DurableMutationOutcomeUnknownError` for uncertain responses."
  def step(client, job, opts), do: DurableStep.step(client, job, opts)
  def create_many(client, items, opts), do: BatchCommands.create_many(client, items, opts)
  def complete_many(client, jobs, opts \\ []), do: BatchCommands.complete_many(client, jobs, opts)

  @doc "Releases claimed Flows, given as in `complete_many/3`. With `independent: true` one that is refused stops no other, and the answer has an entry for each Flow."
  def release_many(client, jobs, opts \\ []), do: BatchCommands.release_many(client, jobs, opts)

  def complete_and_claim(client, jobs, type, opts),
    do: CompleteAndClaim.run(client, jobs, type, opts)

  def open_push_subscription(target, type, opts \\ []),
    do: PushSubscription.start_link(target, type, opts)

  def get(client, id, opts \\ []), do: QueryCommands.get(client, id, opts)
  def list(client, opts \\ []), do: QueryCommands.list(client, opts)
  def history(client, id, opts \\ []), do: QueryCommands.history(client, id, opts)
  def claim_due(client, type, opts), do: QueryCommands.claim_due(client, type, opts)
  def search(client, opts \\ []), do: QueryCommands.search(client, opts)
  def terminals(client, type, opts \\ []), do: QueryCommands.terminals(client, type, opts)
  def failures(client, type, opts \\ []), do: QueryCommands.failures(client, type, opts)
  def by_parent(client, id, opts \\ []), do: QueryCommands.by_parent(client, id, opts)
  def by_root(client, id, opts \\ []), do: QueryCommands.by_root(client, id, opts)
  def by_correlation(client, id, opts \\ []), do: QueryCommands.by_correlation(client, id, opts)
  def stuck(client, type, opts \\ []), do: QueryCommands.stuck(client, type, opts)

  def query(client, query, params \\ %{}, opts \\ []),
    do: QueryCommands.query(client, query, params, opts)

  def explain(client, query, params \\ %{}, opts \\ []),
    do: QueryCommands.explain(client, query, params, opts)

  def explain_analyze(client, query, params \\ %{}, opts \\ []),
    do: QueryCommands.explain_analyze(client, query, params, opts)

  def query_indexes(client, index_id \\ nil, opts \\ []),
    do: QueryCommands.query_indexes(client, index_id, opts)

  @doc "Deep-patches a Flow type policy and returns its typed snapshot. Pass `replace: true` for full replacement, or `expected_generation` " <>
         "from a prior `FerricStore.Flow.PolicySnapshot` for compare-and-swap. CAS mutations are never retried automatically."
  @spec policy_set(pid(), binary(), keyword()) ::
          FerricStore.Flow.PolicySnapshot.t()
          | {:error, FerricStore.Error.t() | FerricStore.Flow.StalePolicyGenerationError.t()}
  def policy_set(client, type, opts \\ []), do: PolicyCommands.set(client, type, opts)

  @doc "Returns the typed policy snapshot and its monotonic `generation`."
  @spec policy_get(pid(), binary(), keyword()) ::
          FerricStore.Flow.PolicySnapshot.t() | {:error, FerricStore.Error.t()}
  def policy_get(client, type, opts \\ []), do: PolicyCommands.get(client, type, opts)
  def value_put(client, value, opts \\ []), do: ValueCommands.put(client, value, opts)
  def value_mget(client, refs, opts \\ []), do: ValueCommands.mget(client, refs, opts)
  def get_payload(id, opts \\ []), do: Payload.get_payload(id, opts)
  def history_payload(id, opts \\ []), do: Payload.history_payload(id, opts)
  def create_payload(id, opts), do: Payload.create_payload(id, opts)
  def create_many_payload(items, opts), do: Payload.create_many_payload(items, opts)
  def claim_due_payload(type, opts), do: Payload.claim_due_payload(type, opts)
  def transition_payload(id, opts), do: Payload.transition_payload(id, opts)
  def complete_payload(id, opts), do: Payload.complete_payload(id, opts)
  def retry_payload(id, opts), do: Payload.retry_payload(id, opts)
  def fail_payload(id, opts), do: Payload.fail_payload(id, opts)
  def cancel_payload(id, opts), do: Payload.cancel_payload(id, opts)
  def signal_payload(id, opts), do: Payload.signal_payload(id, opts)
  def complete_many_payload(jobs, opts \\ []), do: Payload.complete_many_payload(jobs, opts)
  def policy_set_payload(type, opts), do: Payload.ok(PolicyCommand.set_payload(type, opts))
  def policy_get_payload(type, opts \\ []), do: Payload.ok(PolicyCommand.get_payload(type, opts))
end
