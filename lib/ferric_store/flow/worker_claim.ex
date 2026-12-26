defmodule FerricStore.Flow.WorkerClaim do
  @moduledoc false

  # A claim of a worker that asks again and again.
  #
  # Under a running limit a claim for more Flows than there are places is
  # refused as a whole, so the worker asks for as many as may run, and then for
  # one. When that is refused too, there is nothing to do at present. What else
  # is refused is logged, since the worker only tries again.

  alias FerricStore.{Error, Flow.WorkerLog}

  @limit_refusal "GOVERNANCE_LIMIT_EXCEEDED"
  # A completion and a claim in one command are refused without a code.
  @limit_message "Governance credits exhausted"

  @doc "The jobs that `claim` gets, or its error. `source` names what it claims from."
  @spec run(keyword(), binary(), (keyword() -> term())) :: [map()] | {:error, term()}
  def run(claim_opts, source, claim) do
    case claim.(claim_opts) do
      jobs when is_list(jobs) ->
        WorkerLog.claim_answered(source)
        jobs

      {:error, error} ->
        if limited?(error) do
          smaller(claim_opts, places(error), source, claim)
        else
          WorkerLog.claim_failed(error, source)
          {:error, error}
        end

      unreadable ->
        WorkerLog.claim_failed({:invalid_claim_response, unreadable}, source)
        []
    end
  end

  @doc "Whether `error` says that no more Flows may run."
  @spec limited?(term()) :: boolean()
  def limited?(%Error{raw: %{"code" => @limit_refusal}}), do: true
  def limited?(%Error{raw: %{error_code: @limit_refusal}}), do: true
  def limited?(%{error_code: @limit_refusal}), do: true

  def limited?(%Error{raw: message}) when is_binary(message),
    do: String.contains?(message, [@limit_refusal, @limit_message])

  def limited?(_error), do: false

  defp smaller(claim_opts, places, source, claim) do
    case Keyword.fetch!(claim_opts, :limit) do
      1 -> []
      asked when places in 2..(asked - 1)//1 -> ask(claim_opts, places, source, claim)
      _asked -> ask(claim_opts, 1, source, claim)
    end
  end

  defp ask(claim_opts, limit, source, claim),
    do: claim_opts |> Keyword.put(:limit, limit) |> run(source, claim)

  defp places(%Error{raw: %{"limit" => places}}), do: places
  defp places(_unknown), do: nil
end
