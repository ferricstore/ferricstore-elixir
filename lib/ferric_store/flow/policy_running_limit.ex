defmodule FerricStore.Flow.PolicyRunningLimit do
  @moduledoc false
  # How many Flows of a state may run at once: `:max_running` here, a limit in `governance` there.

  alias FerricStore.Flow.PolicyValidation

  @spec validate(map(), binary()) :: :ok | {:error, {:invalid_policy_option, binary()}}
  def validate(%{"max_running" => limit} = policy, path) do
    if limit?(limit) and not Map.has_key?(policy, "governance"),
      do: :ok,
      else: PolicyValidation.error(path <> ".max_running")
  end

  def validate(%{"governance" => governance}, path) when not is_map(governance) do
    if governance == nil or Keyword.keyword?(governance),
      do: :ok,
      else: PolicyValidation.error(path <> ".governance")
  end

  def validate(_policy, _path), do: :ok

  @spec to_governance(map()) :: map()
  def to_governance(%{"max_running" => limit} = policy),
    do: policy |> Map.delete("max_running") |> Map.put("governance", governance(limit))

  def to_governance(policy), do: policy

  defp governance(nil), do: nil
  defp governance(limit), do: %{"limits" => %{"running" => %{"limit" => limit}}}

  defp limit?(limit), do: limit == nil or (is_integer(limit) and limit > 0)
end
