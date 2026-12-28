defmodule FerricStore.Flow.LeaseKeeper do
  @moduledoc false

  # Holds the claimed jobs of a batch while its handlers run: a process beside
  # the batch extends their leases, each third of their length, until they are
  # settled or the batch ends. It costs one idle process for a batch that is
  # done before the first extension is due.
  #
  # A step in a handler leases its Flow anew, maybe for less time than the worker
  # does, so the next turn comes early enough for that lease too.
  #
  # An extension that fails is asked for again at the next turn. The server says
  # who holds a Flow: after its second refusal a lease is lost, and a job that
  # was not started yet is left to the worker that has it now.

  require Logger

  alias FerricStore.Flow.{DurableStepClaim, LeaseExtender}
  alias FerricStore.Types

  @renewals 3
  @longest_turn_ms :timer.hours(8)
  @refusals_of_lost 2
  # What the server gives to a step that names no lease.
  @step_lease_ms 30_000
  @gone ["stale flow lease", "flow not found", "wrong state"]

  @lost 1
  @settled 2

  @carried {__MODULE__, :carried}

  defstruct [:keeper, :flags]

  @type t :: %__MODULE__{keeper: pid() | nil, flags: :atomics.atomics_ref() | nil}

  @doc "The lease that a worker with these options keeps up; `nil` for none."
  @spec lease_ms(keyword(), keyword(), pos_integer()) :: pos_integer() | nil
  def lease_ms(opts, claim_opts, default) do
    if Keyword.get(opts, :lease_renewal, true),
      do: Keyword.get(claim_opts, :lease_ms) || default
  end

  @doc "Starts to hold `jobs`, which are known by their index from here on."
  @spec hold([map()], pid(), pos_integer() | nil) :: t()
  def hold(jobs, client, lease_ms) when jobs != [] and is_integer(lease_ms) do
    owner = self()
    # One for each job, then `waiting` and `released`.
    flags = :atomics.new(length(jobs) + 2, signed: false)

    held =
      jobs |> Enum.map(&DurableStepClaim.credentials/1) |> Enum.with_index() |> Map.new(&flip/1)

    keeper =
      spawn(fn ->
        keep(%{
          owner: Process.monitor(owner),
          client: client,
          lease_ms: lease_ms,
          every: turn(lease_ms),
          flags: flags,
          held: held,
          moved: MapSet.new(),
          refusals: %{},
          turns: %{}
        })
      end)

    %__MODULE__{keeper: keeper, flags: flags}
  end

  def hold(_jobs, _client, _no_renewal), do: %__MODULE__{}

  @doc "Ends the renewal of the whole batch."
  @spec release(t()) :: :ok
  def release(%__MODULE__{keeper: nil}), do: :ok

  def release(%__MODULE__{keeper: keeper, flags: flags}) do
    if flags, do: :atomics.put(flags, :atomics.info(flags).size, 1)
    ref = Process.monitor(keeper)
    send(keeper, :release)

    receive do
      {:DOWN, ^ref, :process, ^keeper, _reason} -> :ok
    after
      500 ->
        Process.demonitor(ref, [:flush])
        :ok
    end
  end

  @doc """
  Runs `call`, which the client had no room for, and holds extensions back meanwhile: on a
  client that sends one request at a time they would leave no gap for it.
  """
  @spec ahead(t(), (-> answer)) :: answer when answer: term()
  def ahead(%__MODULE__{flags: nil}, call), do: call.()

  def ahead(%__MODULE__{flags: flags}, call) do
    waiting = LeaseExtender.waiting_index(flags)
    :atomics.add(flags, waiting, 1)

    try do
      call.()
    after
      :atomics.sub(flags, waiting, 1)
    end
  end

  @spec lost?(t(), non_neg_integer()) :: boolean()
  def lost?(%__MODULE__{flags: nil}, _index), do: false
  def lost?(%__MODULE__{flags: flags}, index), do: :atomics.get(flags, index + 1) == @lost

  @doc "The job is settled: its lease needs no more care."
  @spec settled(t(), non_neg_integer()) :: :ok
  def settled(%__MODULE__{flags: nil}, _index), do: :ok
  def settled(%__MODULE__{flags: flags}, index), do: :atomics.put(flags, index + 1, @settled)

  @doc "The calling process works on this job from here on."
  @spec carry(t(), non_neg_integer(), map()) :: :ok
  def carry(leases, index, job) do
    Process.put(@carried, %{leases: leases, index: index, id: Types.get(job, :id), moved?: false})
    :ok
  end

  @doc "The leases that the job of the calling process is held with."
  @spec carried() :: t()
  def carried do
    case Process.get(@carried) do
      %{leases: leases} -> leases
      nil -> %__MODULE__{}
    end
  end

  @doc "A step leases the calling process's job for `lease_ms` from now, `nil` for the default."
  @spec leased(map(), pos_integer() | nil) :: :ok
  def leased(job, lease_ms) do
    with %{id: id} = carried <- Process.get(@carried), ^id <- Types.get(job, :id) do
      tell(carried.leases.keeper, {:leased, carried.index, lease_ms || @step_lease_ms})
    end

    :ok
  end

  @doc "A step gave the calling process's job new tokens, which are held from here on."
  @spec moved(map(), pos_integer() | nil) :: :ok
  def moved(job, lease_ms) do
    with %{id: id} = carried <- Process.get(@carried), ^id <- Types.get(job, :id) do
      Process.put(@carried, %{carried | moved?: true})
      tell(carried.leases.keeper, {:moved, carried.index, DurableStepClaim.credentials(job)})
    end

    leased(job, lease_ms)
  end

  @doc "Whether a step gave the job of the calling process new tokens."
  @spec moved?() :: boolean()
  def moved?, do: match?(%{moved?: true}, Process.get(@carried))

  @doc "Whether the server refused because the Flow is not, or no longer, the caller's."
  @spec gone?(binary()) :: boolean()
  def gone?(message), do: String.contains?(message, @gone)

  defp tell(nil, _message), do: :ok
  defp tell(keeper, message), do: send(keeper, message)

  defp flip({job, index}), do: {index, job}

  defp keep(state), do: keep(state, now_ms() + state.every)

  defp keep(%{owner: owner} = state, due) do
    receive do
      {:moved, index, job} ->
        state = %{state | held: Map.put(state.held, index, job)}
        keep(%{state | moved: MapSet.put(state.moved, index)}, due)

      {:leased, index, lease_ms} ->
        step_every = turn(lease_ms)

        turns =
          if step_every < state.every,
            do: Map.put(state.turns, index, step_every),
            else: Map.delete(state.turns, index)

        keep(%{state | turns: turns}, min(due, now_ms() + step_every))

      :release ->
        :ok

      {:DOWN, ^owner, :process, _pid, _reason} ->
        :ok
    after
      max(due - now_ms(), 0) ->
        turn = now_ms()
        state = extend_all(state)
        keep(state, turn + next_every(state))
    end
  end

  defp extend_all(state) do
    held = Enum.filter(state.held, fn {index, _job} -> flag(state, index) == 0 end)

    state.client
    |> LeaseExtender.extend_all(state.lease_ms, state.flags, held, &gone?/1)
    |> Enum.reduce(state, &answered(&2, &1))
  end

  defp answered(state, {index, %{"lease_token" => token}, :ok}) do
    turns =
      case state.held do
        %{^index => %{"lease_token" => ^token}} -> Map.delete(state.turns, index)
        _moved -> state.turns
      end

    %{state | refusals: Map.delete(state.refusals, index), turns: turns}
  end

  defp answered(state, {_index, _job, result}) when result in [:failed, :settled], do: state

  defp answered(state, {index, %{"lease_token" => token} = job, {:refused, message}}) do
    refusals =
      case state.refusals do
        %{^index => {^token, refusals}} -> refusals + 1
        _first -> 1
      end

    if refusals >= @refusals_of_lost, do: lose(state, index, job, message)
    %{state | refusals: Map.put(state.refusals, index, {token, refusals})}
  end

  # Not for a job that was settled meanwhile. A handler that moved its Flow on
  # also settles it, and nobody tells the keeper.
  defp lose(state, index, job, message) do
    lost? = :atomics.compare_exchange(state.flags, index + 1, 0, @lost) == :ok

    if lost? and index not in state.moved do
      Logger.warning(
        "ferricstore: a worker lost the lease of #{inspect(job["id"])}, " <>
          "another one may have it: #{message}"
      )
    end
  end

  defp next_every(%{every: every, turns: turns}) when map_size(turns) == 0, do: every

  defp next_every(state) do
    Enum.reduce(state.turns, state.every, fn {index, every}, shortest ->
      if flag(state, index) == 0, do: min(shortest, every), else: shortest
    end)
  end

  defp turn(lease_ms), do: lease_ms |> div(@renewals) |> max(1) |> min(@longest_turn_ms)
  defp flag(state, index), do: :atomics.get(state.flags, index + 1)
  defp now_ms, do: System.monotonic_time(:millisecond)
end
