defmodule FerricStore.Flow.Fork do
  @moduledoc """
  Flow forks (server 0.12.25+): copies of a Flow as it stood at one of its
  history events, in an isolated lane of a fork group.

      {:ok, fork} =
        FerricStore.Flow.Fork.fork(client, "page-1270",
          to_event: "1764885720000-42",
          group: "bench-lettering",
          arm: "a",
          count: 5,
          partition_key: "realm-7"
        )

      FerricStore.Flow.claim_due(client, "comic_page",
        worker: "bench-v41",
        state: "lettering",
        fork_group: "bench-lettering",
        fork_arm: "a"
      )

      {:ok, %{arms: arms}} = FerricStore.Flow.Fork.get(client, "bench-lettering")

  A fork has the type `<type>#fork:<group>:<arm>` and lives in the partition
  `__flow_fork__:<group>`, so live claims of `type` never see it. The source
  is not changed. See the server's docs/flow-fork.md.
  """

  import FerricStore.Flow.Payload.Normalize, only: [put_if_present: 3, stringify_map: 1]

  alias FerricStore.Flow.{ArgumentValidator, CommandRuntime, RequestRuntime}
  alias FerricStore.{Protocol, Result}

  @known_keys ~w(group arm type partition_key source_id event_id ids arms counts runs id state
                 version attempts updated_at_ms cancelled already_terminal failed)

  @doc """
  Creates `:count` (default 1) forks of Flow `id` at history event
  `:to_event` in `:group`'s `:arm`. Options: `:partition_key` of the source,
  `:expected_version`, `:run_at_ms`, `:ttl_ms`, `:attributes`, `:now_ms`.
  Returns `{:ok, %{ids: [...], type: ..., partition_key: ...}}`.
  """
  def fork(client, id, opts) do
    with :ok <- validate(:fork, :id, id) do
      execute(client, :fork, :flow_fork, opts, &fork_payload(id, &1))
    end
  end

  @doc "A fork group's runs by arm: `{:ok, %{arms: %{arm => %{counts: ..., runs: ...}}}}`."
  def get(client, group, opts \\ []) do
    with :ok <- validate(:fork_get, :group, group) do
      execute(client, :fork_get, :flow_fork_get, opts, fn _opts -> %{"group" => group} end)
    end
  end

  @doc "Cancels every run of fork group `group` that is not terminal."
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
