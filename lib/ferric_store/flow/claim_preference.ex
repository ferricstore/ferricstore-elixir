defmodule FerricStore.Flow.ClaimPreference do
  @moduledoc false

  # The partitions a claim takes Flows from first (ferricstore2 0.2.12+):
  # `:prefer_partitions`, best first, and `:prefer_window_ms`. `nil` and `[]`
  # prefer nothing. That there are at most 16, all of them ones the claim takes
  # from, is for the server to check.

  alias FerricStore.{BoundedListValidator, DeadlineBudget, Error}

  @options [:prefer_partitions, :prefer_window_ms]
  @max_items 64
  @max_window_ms 0xFFFF_FFFF

  @spec options() :: [atom()]
  def options, do: @options

  @spec validate(keyword(), DeadlineBudget.t() | nil) :: :ok | {:error, term()}
  def validate(opts, budget \\ nil) do
    with :ok <- validate_partitions(Keyword.get(opts, :prefer_partitions), budget),
         do: validate_window(opts)
  end

  @doc "Adds the preference of `opts` to a claim's payload."
  @spec put(map(), keyword()) :: map()
  def put(payload, opts) do
    case {Keyword.get(opts, :prefer_partitions), Keyword.get(opts, :prefer_window_ms)} do
      {nothing, _window} when nothing in [nil, []] -> payload
      {partitions, nil} -> Map.put(payload, "prefer_partitions", partitions)
      {names, ms} -> Map.merge(payload, %{"prefer_partitions" => names, "prefer_window_ms" => ms})
    end
  end

  @doc "The options of a worker's next claim: a function for `:prefer_partitions` is asked now."
  @spec ask(keyword()) :: keyword()
  def ask(claim_opts) do
    if changes?(claim_opts),
      do: Keyword.update!(claim_opts, :prefer_partitions, & &1.()),
      else: claim_opts
  end

  @spec changes?(keyword()) :: boolean()
  def changes?(claim_opts), do: is_function(Keyword.get(claim_opts, :prefer_partitions), 0)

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

  defp validate_partitions(nil, _budget), do: :ok

  defp validate_partitions(partitions, budget) do
    case BoundedListValidator.validate(partitions, @max_items, &name?/1, budget) do
      {:ok, _count} -> :ok
      {:error, :timeout} = error -> error
      {:error, :too_large} -> invalid(:prefer_partitions, {:maximum_items, @max_items})
      {:error, _reason} -> invalid(:prefer_partitions, :expected_partition_list)
    end
  end

  defp validate_window(opts) do
    case Keyword.fetch(opts, :prefer_window_ms) do
      :error ->
        :ok

      {:ok, window} when is_integer(window) and window > 0 and window <= @max_window_ms ->
        if Keyword.has_key?(opts, :prefer_partitions),
          do: :ok,
          else: {:error, {:missing_flow_options, :claim_due, [:prefer_partitions]}}

      {:ok, window} when is_integer(window) and window > @max_window_ms ->
        invalid(:prefer_window_ms, {:maximum, @max_window_ms})

      {:ok, _window} ->
        invalid(:prefer_window_ms, :expected_positive_exact_integer)
    end
  end

  defp name?(value), do: is_binary(value) and value != ""

  defp invalid(option, expectation),
    do: {:error, {:invalid_flow_option, :claim_due, option, expectation}}
end
