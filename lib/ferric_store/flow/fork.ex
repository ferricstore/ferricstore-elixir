defmodule FerricStore.Flow.Fork do
  @moduledoc """
  Makes copies of a Flow as it was at some point, to try other ways side by side.

  The same support question from the same point with two prompts, three runs of each: the
  real Flow is left alone, and the copies are set apart from real work. A *group* is one
  experiment, an *arm* one of the ways it tries.

      alias FerricStore.Flow.Fork

      # Start both from the moment the question came in.
      [{created, _fields} | _later] = FerricStore.Flow.history(client, "chat-1")

      {:ok, _short} = Fork.fork(client, "chat-1", to_event: created, group: "tone", arm: "short")
      {:ok, _long} = Fork.fork(client, "chat-1", to_event: created, group: "tone", arm: "long")

      # A worker for one arm names the type of the original.
      [job] =
        FerricStore.Flow.claim_due(client, "chat",
          worker: "w1",
          fork_group: "tone",
          fork_arm: "short"
        )

      {:ok, %{arms: arms}} = Fork.get(client, "tone")
      {job["id"], Map.keys(arms)}

  Ordinary claims never see the copies: each is of the type `<type>#fork:<group>:<arm>`, in
  the partition `__flow_fork__:<group>`. They go away by themselves after 7 days.

  To run the Flow itself again from an earlier point, use `FerricStore.SDK.Flow.rewind/3`.

  Needs ferricstore2, or FerricStore 0.12.25 and later.
  """

  import FerricStore.Flow.Payload.Normalize, only: [put_if_present: 3, stringify_map: 1]

  alias FerricStore.Flow.{ArgumentValidator, CommandRuntime, RequestRuntime}
  alias FerricStore.{Protocol, Result}

  @known_keys ~w(group arm type partition_key source_id event_id ids arms counts runs id state
                 version attempts updated_at_ms cancelled already_terminal failed)

  @doc """
  Makes copies of the Flow `id` for one arm of an experiment.

  The copies have the state and the payload that the Flow had at the event, and can be
  claimed at once.

  ## Options

    * `:to_event` - the event to start from: an event id from `FerricStore.Flow.history/3`.
      Required.
    * `:group` - the name of the experiment: up to 64 letters, digits, `.`, `_` and `-`.
      Required.
    * `:arm` - the way that these copies try: up to 32 of the same. Required.
    * `:count` - how many copies, 1 to 100, `1` unless given.
    * `:partition_key` - the partition of the original.
    * `:expected_version` - only if the `"version"` of the original is still this.
    * `:run_at_ms` - not to be claimed before this time, in milliseconds since 1970.
    * `:ttl_ms` - how long the copies are kept, up to a year. 7 days unless given.
    * `:attributes` - attributes for the copies, those of the original unless given.
    * `:now_ms` - for tests; leave it out.
    * `:timeout`, `:call_timeout`, `:lane_id` - as in every function of
      `FerricStore.Flow`.

  Returns `{:ok, fork}`, a map with `:ids` (those of the copies), `:type` and
  `:partition_key` (which they were given), `:group`, `:arm`, `:source_id` and `:event_id`.
  Calling it twice makes nothing new. Or `{:error, error}`, for example when the history
  does not have the event any more.

  ## Examples

      [{created, _fields} | _later] = FerricStore.Flow.history(client, "chat-1")

      {:ok, fork} =
        FerricStore.Flow.Fork.fork(client, "chat-1",
          to_event: created,
          group: "tone",
          arm: "friendly",
          count: 3
        )

      fork.ids
  """
  def fork(client, id, opts) do
    with :ok <- validate(:fork, :id, id) do
      execute(client, :fork, :flow_fork, opts, &fork_payload(id, &1))
    end
  end

  @doc """
  Reads an experiment: every arm with its copies, and how many are in which state.

  Options: `:timeout`, `:call_timeout` and `:lane_id`.

  Returns `{:ok, %{group: name, partition_key: key, arms: arms}}`. `arms` is a map of arm to
  `%{type: type, counts: counts, runs: runs}`: `counts` says how many copies are in each
  state, and each of `runs` has `:id`, `:state`, `:version`, `:attempts` and
  `:updated_at_ms`. A group that is not there has no arms. Up to 1,000 copies are listed.

  ## Examples

      {:ok, %{arms: arms, partition_key: partition}} = FerricStore.Flow.Fork.get(client, "tone")

      # What did each copy answer?
      for {arm, %{runs: runs}} <- arms, run <- runs do
        flow = FerricStore.Flow.get(client, run.id, partition_key: partition, payload: true)
        {arm, flow["result"]}
      end
  """
  def get(client, group, opts \\ []) do
    with :ok <- validate(:fork_get, :group, group) do
      execute(client, :fork_get, :flow_fork_get, opts, fn _opts -> %{"group" => group} end)
    end
  end

  @doc """
  Cancels every copy of an experiment that has not ended.

  ## Options

    * `:reason` - why. Kept with each copy.
    * `:timeout`, `:call_timeout`, `:lane_id` - as in every function of
      `FerricStore.Flow`.

  Returns `{:ok, %{group: name, cancelled: ids, already_terminal: count, failed: failed}}`.
  `:failed` lists copies that could not be cancelled; call it again for these.

  ## Examples

      {:ok, %{cancelled: _ids, failed: []}} =
        FerricStore.Flow.Fork.cancel(client, "tone", reason: "short wins")
  """
  def cancel(client, group, opts \\ []) do
    with :ok <- validate(:fork_cancel, :group, group) do
      execute(client, :fork_cancel, :flow_fork_cancel, opts, fn opts ->
        put_if_present(%{"group" => group}, "reason", Keyword.get(opts, :reason))
      end)
    end
  end

  @doc false
  def fork_payload(id, opts) do
    %{
      "id" => id,
      "to_event" => Keyword.fetch!(opts, :to_event),
      "group" => Keyword.fetch!(opts, :group),
      "arm" => Keyword.fetch!(opts, :arm)
    }
    |> put_if_present("count", Keyword.get(opts, :count))
    |> put_if_present("partition_key", Keyword.get(opts, :partition_key))
    |> put_if_present("expected_version", Keyword.get(opts, :expected_version))
    |> put_if_present("run_at_ms", Keyword.get(opts, :run_at_ms))
    |> put_if_present("ttl_ms", Keyword.get(opts, :ttl_ms))
    |> put_if_present("attributes", stringify_map(Keyword.get(opts, :attributes)))
    |> put_if_present("now_ms", Keyword.get(opts, :now_ms))
  end

  defp validate(operation, field, value) do
    case ArgumentValidator.validate(operation, field, value) do
      :ok -> :ok
      {:error, reason} -> Result.error(reason)
    end
  end

  defp execute(client, operation, opcode, opts, payload_builder) do
    CommandRuntime.with_options(operation, opts, fn opts, context ->
      client
      |> RequestRuntime.request(Protocol.opcode(opcode), payload_builder.(opts), opts, context)
      |> case do
        {:error, _reason} = error -> error
        value -> {:ok, normalize(value)}
      end
    end)
  end

  # Known reply fields become atoms; arm names, states and attribute names
  # stay strings.
  defp normalize(map) when is_map(map) do
    Map.new(map, fn {key, value} ->
      key = if is_binary(key) and key in @known_keys, do: String.to_atom(key), else: key

      case key do
        :arms -> {key, Map.new(value || %{}, fn {arm, summary} -> {arm, normalize(summary)} end)}
        :counts -> {key, value}
        _other -> {key, normalize(value)}
      end
    end)
  end

  defp normalize(list) when is_list(list), do: Enum.map(list, &normalize/1)
  defp normalize(value), do: value
end
