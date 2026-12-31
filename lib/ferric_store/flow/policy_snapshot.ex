defmodule FerricStore.Flow.PolicySnapshot do
  @moduledoc """
  The rules that hold for all Flows of a type. `FerricStore.Flow.policy_get/3`,
  `FerricStore.Flow.policy_set/3` and `FerricStore.Workflow.install_policy/2` return it.

      policy = FerricStore.Flow.policy_get(client, "payment")

      {policy.generation, policy.retry["max_retries"], policy.max_active_ms}

  `:generation` goes up with every change. Give it back as `:expected_generation` to change a
  policy only if nobody else did since you read it.
  """

  alias FerricStore.Flow.PolicyUpdateValidator
  alias FerricStore.Types

  @max_generation PolicyUpdateValidator.max_generation()

  @known_fields ~w(
    type generation state version mode archive max_active_ms max_releases retry retention
    indexed_attributes indexed_state_meta governance states
  )
  @known_atom_fields ~w(
    type generation state version mode archive max_active_ms max_releases retry retention
    indexed_attributes indexed_state_meta governance states
  )a

  @enforce_keys [:type, :generation]
  defstruct [
    :type,
    :generation,
    :state,
    :version,
    :mode,
    :archive,
    :max_active_ms,
    :max_releases,
    :retry,
    :retention,
    :indexed_attributes,
    :indexed_state_meta,
    :governance,
    states: %{},
    extensions: %{}
  ]

  @typedoc """
  Goes up with every change of a policy, and is `0` before the first.
  """
  @type generation :: non_neg_integer()

  @typedoc """
  How the Flows of a state are given out: `:parallel` any that is due, `:fifo` one at a time
  in each partition, the oldest first. `nil` in a policy that was not read for one state.
  """
  @type state_mode :: :fifo | :parallel | nil

  @typedoc """
  The policy of a type, with the defaults filled in. The maps in it have text keys.

    * `:type` - the type that it is for.
    * `:generation` - how many times it was set; `0` when nobody did.
    * `:state` - the state that you asked for, or `nil` for the whole policy.
    * `:mode` - with a `:state`: `:parallel` or `:fifo`, else `nil`.
    * `:archive` - the S3 archive class configured for this type (requires `ferricstore2`
      `v0.2.18` or newer), or `nil` when finished Flows are not archived.
    * `:retry` - `"max_retries"`, `"backoff"` and `"exhausted_to"`; see
      `FerricStore.Flow.policy_set/3`.
    * `:retention` - `"ttl_ms"`, how long a Flow is kept after it ends, and
      `"history_max_events"`.
    * `:max_active_ms` - after how many milliseconds the server gives up on a Flow, or `nil`
      for never.
    * `:max_releases` - how often a Flow may be released before that counts as a retry, or
      `nil` when it was not set, which means 100.
    * `:indexed_attributes` - the attributes that the server counts by.
    * `:indexed_state_meta` - the fact of the states that it counts by, or `nil`.
    * `:governance` - with a `:state`: the limit on how many run at once, such as
      `%{"limits" => %{"running" => %{"limit" => 2}}}`, or `nil`.
    * `:states` - the rules of single states: a map of state to a map such as
      `%{"mode" => "fifo", "retry" => …, "governance" => …}`.
    * `:version` - a version that the server gives the policy, mostly `nil`.
    * `:extensions` - fields of a newer server that this SDK does not know.
  """
  @type t :: %__MODULE__{
          type: binary(),
          generation: generation(),
          state: binary() | nil,
          version: term(),
          mode: state_mode(),
          archive: binary() | nil,
          max_active_ms: pos_integer() | :infinity | nil,
          max_releases: non_neg_integer() | nil,
          retry: map() | nil,
          retention: map() | nil,
          indexed_attributes: [binary()] | nil,
          indexed_state_meta: binary() | [binary()] | nil,
          governance: map() | nil,
          states: %{optional(binary()) => map()},
          extensions: map()
        }

  @doc false
  @spec decode(term(), binary()) :: {:ok, t()} | {:error, term()}
  def decode(value, expected_type) when is_map(value) and is_binary(expected_type) do
    with {:ok, type} <- type(value, expected_type),
         {:ok, generation} <- generation(value),
         {:ok, state} <- optional_state(value),
         {:ok, mode} <- mode(value),
         {:ok, states} <- states(value) do
      {:ok,
       %__MODULE__{
         type: type,
         generation: generation,
         state: state,
         version: Types.get(value, "version"),
         mode: mode,
         archive: Types.get(value, "archive"),
         max_active_ms: normalize_infinity(Types.get(value, "max_active_ms")),
         max_releases: Types.get(value, "max_releases"),
         retry: Types.get(value, "retry"),
         retention: Types.get(value, "retention"),
         indexed_attributes: Types.get(value, "indexed_attributes"),
         indexed_state_meta: Types.get(value, "indexed_state_meta"),
         governance: Types.get(value, "governance"),
         states: states,
         extensions: Map.drop(value, @known_fields ++ @known_atom_fields)
       }}
    end
  end

  def decode(value, _expected_type), do: invalid(:snapshot, value)

  defp type(value, expected_type) do
    case Types.get(value, "type") do
      ^expected_type -> {:ok, expected_type}
      actual -> invalid(:type, actual)
    end
  end

  defp generation(value) do
    case Types.get(value, "generation") do
      generation
      when is_integer(generation) and generation >= 0 and
             generation <= @max_generation ->
        {:ok, generation}

      actual ->
        invalid(:generation, actual)
    end
  end

  defp optional_state(value) do
    case Types.get(value, "state") do
      nil -> {:ok, nil}
      binary when is_binary(binary) -> {:ok, binary}
      actual -> invalid(:state, actual)
    end
  end

  defp mode(value) do
    case Types.get(value, "mode") do
      nil -> {:ok, nil}
      :fifo -> {:ok, :fifo}
      :parallel -> {:ok, :parallel}
      "fifo" -> {:ok, :fifo}
      "parallel" -> {:ok, :parallel}
      actual -> invalid(:mode, actual)
    end
  end

  defp states(value) do
    case Types.get(value, "states", %{}) do
      states when is_map(states) -> {:ok, states}
      actual -> invalid(:states, actual)
    end
  end

  defp normalize_infinity("infinity"), do: :infinity
  defp normalize_infinity(value), do: value

  defp invalid(field, value),
    do: {:error, {:invalid_policy_snapshot, %{field: field, value: value}}}
end
