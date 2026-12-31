defmodule FerricStore.Flow.PolicyRequest do
  @moduledoc false
  # FLOW.POLICY.SET has a form with a map and a form with words. ferricstore2 takes
  # the retention of a whole type only in words, and a limit on running Flows only in
  # the map.

  alias FerricStore.Protocol.Opcodes

  @type_options [
    {"archive", "ARCHIVE"},
    {"expected_generation", "EXPECTED_GENERATION"},
    {"replace", "REPLACE"},
    {"indexed_attributes", "INDEXED_ATTRIBUTES"},
    {"indexed_state_meta", "INDEXED_STATE_META"},
    {"max_active_ms", "MAX_ACTIVE_MS"},
    {"max_releases", "MAX_RELEASES"}
  ]
  @backoff_options [
    {"kind", "BACKOFF"},
    {"base_ms", "BASE_MS"},
    {"max_ms", "MAX_MS"},
    {"jitter_pct", "JITTER_PCT"}
  ]
  @retention_options [
    {"ttl_ms", "RETENTION_TTL_MS"},
    {"history_max_events", "HISTORY_MAX_EVENTS"}
  ]

  @doc "The command that sets this policy, which `PolicyCommand.set_payload/3` made."
  @spec build(map()) ::
          {:ok, non_neg_integer(), map()} | {:error, :policy_limit_and_type_retention}
  def build(%{"retention" => retention} = policy) when is_map(retention) and retention != %{} do
    if names_limits?(policy) do
      {:error, :policy_limit_and_type_retention}
    else
      {:ok, Opcodes.command_exec(), %{"command" => "FLOW.POLICY.SET", "args" => words(policy)}}
    end
  end

  def build(policy), do: {:ok, Opcodes.flow_policy_set(), Map.reject(policy, &not_given?/1)}

  defp not_given?({name, value}), do: name in ~w(retry retention states) and value in [nil, %{}]

  defp names_limits?(policy) do
    Enum.any?(policy["states"] || %{}, fn {_state, rules} -> Map.has_key?(rules, "governance") end)
  end

  defp words(%{"type" => type} = policy) do
    states =
      Enum.flat_map(policy["states"] || %{}, fn {state, rules} ->
        ["STATE", state] ++ given(rules, [{"mode", "MODE"}]) ++ rules(rules)
      end)

    [type] ++ given(policy, @type_options) ++ rules(policy) ++ states
  end

  defp rules(policy) do
    retry = policy["retry"] || %{}

    given(retry, [{"max_retries", "MAX_RETRIES"}]) ++
      given(retry["backoff"] || %{}, @backoff_options) ++
      given(retry, [{"exhausted_to", "EXHAUSTED_TO"}]) ++
      given(policy["retention"] || %{}, @retention_options)
  end

  defp given(options, names) do
    Enum.flat_map(names, fn {field, word} ->
      case options do
        %{^field => value} -> [word, text(field, value)]
        _not_given -> []
      end
    end)
  end

  defp text("archive", nil), do: "NONE"
  defp text("indexed_attributes", names), do: Jason.encode!(names || [])
  defp text("indexed_state_meta", [name | _none]), do: to_string(name)
  defp text("indexed_state_meta", none) when none in [nil, []], do: ""
  defp text("max_active_ms", nil), do: "infinity"
  defp text("max_releases", nil), do: "100"
  defp text("mode", mode), do: mode |> to_string() |> String.upcase()
  defp text(_field, value), do: to_string(value)
end
