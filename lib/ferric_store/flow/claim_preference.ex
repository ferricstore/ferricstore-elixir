defmodule FerricStore.Flow.ClaimPreference do
  @moduledoc false

  # The partitions and states a claim takes Flows from first (ADR-050, ADR-066):
  # `:prefer_partitions`, `:prefer_states`, best first, and `:prefer_window_ms`.
  # `nil` and `[]` prefer nothing.

  alias FerricStore.{BoundedListValidator, DeadlineBudget, Error}

  @options [:prefer_partitions, :prefer_states, :prefer_window_ms]
  @max_partition_items 64
  @max_state_items 16
  @max_preference_pairs 64
  @max_window_ms 0xFFFF_FFFF

  @spec options() :: [atom()]
  def options, do: @options

  @spec validate(keyword(), DeadlineBudget.t() | nil) :: :ok | {:error, term()}
  def validate(opts, budget \\ nil) do
    with :ok <- validate_partitions(Keyword.get(opts, :prefer_partitions), budget),
         :ok <- validate_states(Keyword.get(opts, :prefer_states), opts, budget),
         :ok <- validate_pair_limit(opts),
         do: validate_window(opts)
  end

  @doc "Adds the preference of `opts` to a claim's payload."
  @spec put(map(), keyword()) :: map()
  def put(payload, opts) do
    partitions = non_empty_list(Keyword.get(opts, :prefer_partitions))
    states = non_empty_list(Keyword.get(opts, :prefer_states))
    window = Keyword.get(opts, :prefer_window_ms)

    if is_nil(partitions) and is_nil(states) do
      payload
    else
      payload
      |> maybe_put("prefer_partitions", partitions)
      |> maybe_put("prefer_states", states)
      |> maybe_put("prefer_window_ms", window)
    end
  end

  @doc "The options of a worker's next claim: 0-arity providers are asked now."
  @spec ask(keyword()) :: keyword()
  def ask(claim_opts) do
    claim_opts
    |> ask_option(:prefer_partitions)
    |> ask_option(:prefer_states)
  end

  @spec changes?(keyword()) :: boolean()
  def changes?(claim_opts) do
    is_function(Keyword.get(claim_opts, :prefer_partitions), 0) or
      is_function(Keyword.get(claim_opts, :prefer_states), 0)
  end

  @doc "Text command arguments for the preferences in `opts`."
  @spec text_args(keyword()) :: [binary()]
  def text_args(opts) do
    partitions = non_empty_list(Keyword.get(opts, :prefer_partitions))
    states = non_empty_list(Keyword.get(opts, :prefer_states))
    window = Keyword.get(opts, :prefer_window_ms)

    if is_nil(partitions) and is_nil(states) do
      []
    else
      counted_args("PREFER_PARTITIONS", partitions) ++
        counted_args("PREFER_STATES", states) ++
        window_args(window)
    end
  end

  @doc """
  Whether `error` refuses the preference of `claim_opts`. The server or the SDK
  names the option then, and refuses the next claim just the same.
  """
  @spec refused?(term(), keyword()) :: boolean()
  def refused?(%Error{} = error, claim_opts) do
    message = Exception.message(error)

    Enum.any?(@options, &Keyword.has_key?(claim_opts, &1)) and
      Enum.any?(@options, &String.contains?(message, Atom.to_string(&1)))
  end

  def refused?(_error, _claim_opts), do: false

  defp ask_option(opts, key) do
    if is_function(Keyword.get(opts, key), 0),
      do: Keyword.update!(opts, key, & &1.()),
      else: opts
  end

  defp validate_partitions(nil, _budget), do: :ok

  defp validate_partitions(partitions, budget) do
    case BoundedListValidator.validate(partitions, @max_partition_items, &name?/1, budget) do
      {:ok, _count} -> :ok
      {:error, :timeout} = error -> error
      {:error, :too_large} -> invalid(:prefer_partitions, {:maximum_items, @max_partition_items})
      {:error, _reason} -> invalid(:prefer_partitions, :expected_partition_list)
    end
  end

  defp validate_states(nil, _opts, _budget), do: :ok
  defp validate_states([], _opts, _budget), do: :ok

  defp validate_states(states, opts, budget) do
    case BoundedListValidator.validate(states, @max_state_items, &name?/1, budget) do
      {:ok, _count} -> validate_state_names(states, opts)
      {:error, :timeout} = error -> error
      {:error, :too_large} -> invalid(:prefer_states, {:maximum_items, @max_state_items})
      {:error, _reason} -> invalid(:prefer_states, :expected_state_list)
    end
  end

  defp validate_state_names(states, opts) do
    with :ok <- reject_reserved_states(states),
         :ok <- reject_duplicate_states(states),
         do: validate_against_claimed_states(states, opts)
  end

  defp reject_reserved_states(states) do
    Enum.reduce_while(states, :ok, fn state, :ok ->
      cond do
        state == "running" -> {:halt, invalid(:prefer_states, :reserved_running_state)}
        any_state?(state) -> {:halt, invalid(:prefer_states, :reserved_any_state)}
        true -> {:cont, :ok}
      end
    end)
  end

  defp reject_duplicate_states(states) do
    if MapSet.size(MapSet.new(states)) == length(states),
      do: :ok,
      else: invalid(:prefer_states, :duplicate_states)
  end

  defp validate_against_claimed_states(preferred, opts) do
    case claimed_state_filter(opts) do
      :any -> :ok
      allowed -> check_subset(preferred, allowed)
    end
  end

  defp claimed_state_filter(opts) do
    case {Keyword.get(opts, :states), Keyword.get(opts, :state)} do
      {[_ | _] = states, _state} ->
        if Enum.any?(states, &any_state?/1), do: :any, else: MapSet.new(states)

      {_states, state} when is_binary(state) ->
        if any_state?(state), do: :any, else: MapSet.new([state])

      _unfiltered ->
        :any
    end
  end

  defp check_subset(preferred, allowed) do
    case Enum.find(preferred, &(not MapSet.member?(allowed, &1))) do
      nil -> :ok
      missing -> invalid(:prefer_states, {:state_not_claimed, missing})
    end
  end

  defp validate_pair_limit(opts) do
    partitions = opts |> Keyword.get(:prefer_partitions) |> unique_count() |> max(1)
    states = opts |> Keyword.get(:prefer_states) |> unique_count() |> max(1)

    if partitions * states <= @max_preference_pairs,
      do: :ok,
      else: invalid(:prefer_states, {:maximum_preference_pairs, @max_preference_pairs})
  end

  defp validate_window(opts) do
    case Keyword.fetch(opts, :prefer_window_ms) do
      :error -> :ok
      {:ok, window} -> validate_window_value(window, opts)
    end
  end

  defp validate_window_value(window, opts)
       when is_integer(window) and window > 0 and window <= @max_window_ms do
    if Keyword.has_key?(opts, :prefer_partitions) or Keyword.has_key?(opts, :prefer_states),
      do: :ok,
      else: {:error, {:missing_flow_options, :claim_due, [:prefer_partitions, :prefer_states]}}
  end

  defp validate_window_value(window, _opts)
       when is_integer(window) and window > @max_window_ms,
       do: invalid(:prefer_window_ms, {:maximum, @max_window_ms})

  defp validate_window_value(_window, _opts),
    do: invalid(:prefer_window_ms, :expected_positive_exact_integer)

  defp unique_count(list) when is_list(list), do: list |> MapSet.new() |> MapSet.size()
  defp unique_count(_other), do: 0

  defp non_empty_list([_ | _] = list), do: list
  defp non_empty_list(_other), do: nil

  defp maybe_put(map, _key, nil), do: map
  defp maybe_put(map, key, value), do: Map.put(map, key, value)

  defp counted_args(_keyword, nil), do: []
  defp counted_args(keyword, items), do: [keyword, Integer.to_string(length(items)) | items]

  defp window_args(nil), do: []
  defp window_args(ms), do: ["PREFER_WINDOW_MS", Integer.to_string(ms)]

  defp any_state?(:any), do: true
  defp any_state?(<<a, n, y>>) when a in [?a, ?A] and n in [?n, ?N] and y in [?y, ?Y], do: true
  defp any_state?(_value), do: false

  defp name?(value), do: is_binary(value) and value != ""

  defp invalid(option, expectation),
    do: {:error, {:invalid_flow_option, :claim_due, option, expectation}}
end
