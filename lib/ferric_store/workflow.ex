defmodule FerricStore.Workflow do
  @moduledoc """
  State-machine workflow convenience API.

  This layer keeps workflows explicit: start a flow in a state, claim due work,
  transition to the next state, or finish with complete/fail/retry.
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

  def new(client, type, opts \\ []) do
    config = ConsumerConfig.validate!(client, type, opts, @config_defaults)
    struct!(__MODULE__, [client: client, type: type] ++ config)
  end

  def start(%__MODULE__{} = workflow, id, opts \\ []) do
    with_flow_options(
      :create,
      [type: workflow.type, state: workflow.initial_state, codec: workflow.codec],
      opts,
      &Flow.create(workflow.client, id, &1)
    )
  end

  def claim(%__MODULE__{} = workflow, state, opts \\ []) do
    with_flow_options(
      :claim_due,
      [
        state: state,
        worker: workflow.worker,
        lease_ms: workflow.lease_ms,
        include_record: true,
        payload: true,
        codec: workflow.codec
      ],
      opts,
      &Flow.claim_due(workflow.client, workflow.type, &1)
    )
  end

  @doc "Installs this workflow's Flow policy (replaces by default; pass `replace: false` to deep-patch or `expected_generation` for CAS)."
  @spec install_policy(t(), keyword()) :: FerricStore.Flow.PolicySnapshot.t() | {:error, term()}
  def install_policy(%__MODULE__{} = workflow, opts \\ []) do
    with_flow_options(
      :policy_set,
      [replace: true],
      opts,
      &Flow.policy_set(workflow.client, workflow.type, &1)
    )
  end

  def transition(%__MODULE__{} = workflow, id, from_state, to_state, opts) do
    with_flow_options(
      :transition,
      [from_state: from_state, to_state: to_state, codec: workflow.codec],
      opts,
      &Flow.transition(workflow.client, id, &1)
    )
  end

  @doc "Atomically advances `job` and returns the refreshed claim (workflow lease applied)."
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

  @doc "Runs a named durable closure and returns `{refreshed_job, stored_result}`."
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

  @doc "Creates `children` and parks the claimed `job` in `:wait_state` in one fenced command."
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

  @doc "Reads a child group of `parent` (claimed job or Flow id) with the workflow codec."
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

  def complete_and_claim(%__MODULE__{} = workflow, jobs, state, opts \\ []) do
    merged =
      [state: state, worker: workflow.worker, lease_ms: workflow.lease_ms, codec: workflow.codec]
      |> Keyword.merge(opts)

    Flow.complete_and_claim(workflow.client, jobs, workflow.type, merged)
  end

  def open_push_subscription(%__MODULE__{} = workflow, target, state, opts \\ []) do
    merged =
      [state: state, worker: workflow.worker, lease_ms: workflow.lease_ms, codec: workflow.codec]
      |> Keyword.merge(opts)

    Flow.open_push_subscription(target, workflow.type, merged)
  end

  def complete(%__MODULE__{} = workflow, id, opts),
    do: settle(workflow, :complete, id, opts, &Flow.complete/3)

  def retry(%__MODULE__{} = workflow, id, opts),
    do: settle(workflow, :retry, id, opts, &Flow.retry/3)

  def fail(%__MODULE__{} = workflow, id, opts),
    do: settle(workflow, :fail, id, opts, &Flow.fail/3)

  @doc "Hands a claimed Flow back to its state with no attempt spent; see `FerricStore.Flow.release/3`."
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
