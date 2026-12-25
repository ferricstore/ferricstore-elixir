defmodule FerricStore.Queue.BatchRunner do
  @moduledoc false

  alias FerricStore.Flow.LeaseKeeper
  alias FerricStore.{OptionList, Result, Types}

  @max_concurrency 256
  @max_options 65

  @spec max_concurrency!(keyword()) :: pos_integer()
  def max_concurrency!(opts) do
    case OptionList.validate(opts, @max_options) do
      :ok -> concurrency_value!(Keyword.get(opts, :max_concurrency))
      {:error, {:options, {:too_many_options, _details}}} -> too_many_options!()
      {:error, {:options, {:duplicate_options, duplicates}}} -> duplicate_options!(duplicates)
      {:error, {:options, _invalid}} -> invalid_options!()
    end
  end

  @doc """
  Settles every job in a process of its own, and returns the results in the order
  of the jobs. The leases are kept until then.
  """
  @spec map([map()], (map() -> term()), (map(), term() -> term()), pos_integer(), lease) ::
          [term()]
        when lease: {pid(), pos_integer() | nil}
  def map([], _settle_job, _settle_task_exit, _max_concurrency, _lease), do: []

  def map(jobs, settle_job, settle_task_exit, max_concurrency, {client, lease_ms}) do
    {:ok, supervisor} = Task.Supervisor.start_link()
    leases = LeaseKeeper.hold(jobs, client, lease_ms)
    jobs = Enum.with_index(jobs)

    try do
      results =
        Task.Supervisor.async_stream_nolink(
          supervisor,
          jobs,
          fn {job, index} -> settle(leases, index, job, settle_job) end,
          max_concurrency: max_concurrency,
          ordered: true,
          timeout: :infinity
        )

      Enum.zip_with(jobs, results, fn
        _job, {:ok, result} ->
          result

        {job, index}, {:exit, reason} ->
          LeaseKeeper.settled(leases, index)
          settle_task_exit.(job, reason)
      end)
    after
      LeaseKeeper.release(leases)
      Supervisor.stop(supervisor)
    end
  end

  defp settle(leases, index, job, settle_job) do
    if LeaseKeeper.lost?(leases, index) do
      Result.error({:flow_lease_lost, Types.get(job, :id)})
    else
      LeaseKeeper.carry(leases, index, job)
      result = settle_job.(job)
      LeaseKeeper.settled(leases, index)
      result
    end
  end

  defp concurrency_value!(nil), do: System.schedulers_online() |> max(1) |> min(@max_concurrency)

  defp concurrency_value!(value)
       when is_integer(value) and value > 0 and value <= @max_concurrency,
       do: value

  defp concurrency_value!(value) when not is_integer(value) or value <= 0,
    do: raise(ArgumentError, "max_concurrency must be a positive integer")

  defp concurrency_value!(_value),
    do: raise(ArgumentError, "max_concurrency must be between 1 and #{@max_concurrency}")

  defp too_many_options!,
    do: raise(ArgumentError, "queue options exceed #{@max_options} entries")

  defp duplicate_options!(duplicates),
    do: raise(ArgumentError, "duplicate queue options: #{inspect(duplicates)}")

  defp invalid_options!, do: raise(ArgumentError, "queue options must be a keyword list")
end
