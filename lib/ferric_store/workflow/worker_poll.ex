defmodule FerricStore.Workflow.WorkerPoll do
  @moduledoc false
  # What a workflow worker claims in one round. Each state has its turn, so that a busy
  # one cannot starve the rest. When `:prefer_states` is active across multiple states,
  # one multi-state claim lets the server rank preferred states first. When none has work
  # and `:block_ms` is given, one claim waits at the server for all of them.

  alias FerricStore.Flow
  alias FerricStore.Flow.{ClaimPreference, LoginKeeper, LoginSchedule, PoolKeeper, WorkerClaim}
  alias FerricStore.Workflow

  # A server looks at so many pairs of state and partition for one claim.
  @widest_claim 64

  @type answer :: [map()] | {:refused, term()}

  @doc "The claims of a round: a state and a function each. The one for `:all` waits."
  @spec claims(map()) :: [{binary() | :all, (-> answer())}]
  def claims(%{states: [state]} = worker), do: [{state, fn -> claim(worker, [state], []) end}]

  def claims(%{states: states} = worker) do
    if Keyword.has_key?(worker.claim_opts, :prefer_states) and "running" not in states do
      prefer_states_claims(worker, states)
    else
      per_state_claims(worker, states)
    end
  end

  defp prefer_states_claims(worker, states) do
    asked = ask(worker)

    case Keyword.get(asked, :prefer_states) do
      nothing when nothing in [nil, []] ->
        per_state_claims(
          %{worker | claim_opts: Keyword.delete(worker.claim_opts, :prefer_states)},
          states
        )

      _preferred ->
        [{:all, fn -> claim_with_opts(worker, states, asked, []) end}]
    end
  end

  defp per_state_claims(worker, states) do
    turns =
      Enum.map(states, fn state -> {state, fn -> claim(worker, [state], block_ms: nil) end} end)

    if waits?(worker), do: turns ++ [{:all, fn -> wait(worker, states) end}], else: turns
  end

  # A claim for the state "running" brings what crashed in any state.
  defp waits?(worker) do
    Keyword.get(worker.claim_opts, :block_ms) not in [nil, 0] and "running" not in worker.states
  end

  defp wait(worker, states) do
    if length(states) * partitions(ask(worker)) > @widest_claim,
      do: [],
      else: claim(worker, states, [])
  end

  defp claim(worker, states, changes) do
    claim_with_opts(worker, states, ask(worker), changes)
  end

  defp claim_with_opts(worker, states, asked, changes) do
    claim_opts = asked |> Keyword.merge(changes) |> Keyword.reject(&none?/1)
    source = "#{worker.workflow.type}/#{Enum.join(states, ",")}"

    case WorkerClaim.run(claim_opts, source, &run(worker.workflow, states, &1)) do
      {:error, error} ->
        if LoginSchedule.auth_error?(error),
          do: LoginKeeper.notify_auth_error(worker.login_keeper)

        # It would be refused again on every poll.
        if ClaimPreference.refused?(error, claim_opts), do: {:refused, error}, else: []

      jobs ->
        jobs
    end
  end

  defp ask(worker) do
    worker.claim_opts
    |> Keyword.put_new(:limit, worker.batch_size)
    |> Keyword.put(:include_state, true)
    |> ClaimPreference.ask()
    |> PoolKeeper.apply_claim_opts(Map.get(worker, :pool_keeper))
  end

  defp run(workflow, [state], claim_opts), do: Workflow.claim(workflow, state, claim_opts)

  defp run(workflow, states, claim_opts) do
    defaults = Workflow.claim_defaults(workflow)

    Flow.claim_due(
      workflow.client,
      workflow.type,
      Keyword.merge([{:states, states} | defaults], claim_opts)
    )
  end

  defp partitions(claim_opts) do
    [:partition_keys, :prefer_partitions]
    |> Enum.map(&(claim_opts |> Keyword.get(&1) |> List.wrap() |> length()))
    |> Enum.max()
    |> max(1)
  end

  defp none?({name, value}), do: name == :block_ms and value == nil
end
