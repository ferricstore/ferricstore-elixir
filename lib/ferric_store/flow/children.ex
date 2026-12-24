defmodule FerricStore.Flow.Children do
  @moduledoc """
  Lets a Flow start others and wait until they are done.

  An order with a parcel for each warehouse, a book with a Flow for each chapter, a
  question that three models answer. The server counts the children and moves the parent on
  when the last one ends, so nobody has to ask again and again.

      [job] = FerricStore.Flow.claim_due(client, "order", worker: "w1", state: "paid")

      "OK" =
        FerricStore.Flow.Children.wait_for_children(
          client,
          job,
          [%{id: "parcel-1", type: "parcel"}, %{id: "parcel-2", type: "parcel"}],
          wait_state: "packing",
          success: "packed",
          failure: "needs_help"
        )

  Workers claim the parcels like any other Flow. When both are completed, the order is in
  the state `packed`, and whoever claims it there reads the results with `child_results/3`.

  `FerricStore.Workflow.wait_for_children/4` and `FerricStore.Workflow.child_results/3` are
  the same with the codec of a workflow, and `FerricStore.Workflow.Worker` does it for a
  handler that returns `{:wait_for_children, children, opts}`.

  Needs ferricstore2, or FerricStore 0.11.19 and later.
  """

  alias FerricStore.Codec.Raw
  alias FerricStore.Flow
  alias FerricStore.Flow.{ChildGroupReader, ChildGroupResults, ChildSpecEncoder, ClaimNormalizer}
  alias FerricStore.{Result, SDK, Types}

  @transport [:timeout]

  @doc """
  Creates children for a claimed Flow, and lets it wait for them.

  Children and the wait are one write: all of it happens, or none. The parent gives up its
  lease and waits in `:wait_state` without a worker.

  `job` is the claimed parent, a map from a claim. `children` is a list with at least one,
  each a map or a keyword list:

    * `:id`, `:type` - required, as in `FerricStore.Flow.create/3`.
    * `:payload`, `:state`, `:partition_key`, `:priority`, `:run_at_ms`, `:attributes`,
      `:values`, `:value_refs` - as in `FerricStore.Flow.create/3`. Unless a child names a
      partition, it goes into that of the parent.

  ## Options

    * `:wait_state` - the state that the parent waits in. Choose one that no worker claims.
      Required.
    * `:success` - the state that the parent goes to when it need not wait any longer.
      Required.
    * `:failure` - the state that it goes to when a child failed and that counts. Required.
    * `:wait` - `:all`, the default, waits until every child has ended. `:any` waits until
      one is completed.
    * `:on_child_failed` - `:fail_parent`, the default: the first child that fails sends the
      parent to `:failure`. `:ignore`: a failed child counts as ended.
    * `:on_parent_closed` - what happens to the children when the parent ends first:
      `:cancel_children`, the default, or `:abandon_children`, which lets them go on.
    * `:group_id` - a name for these children, `"default"` unless given. A Flow that fans
      out a second time needs another name for it.
    * `:max_active_ms`, `:retention_ttl_ms`, `:attributes`, `:values`, `:value_refs` - for
      every child, as in `FerricStore.Flow.create/3`.
    * `:codec` - for the payloads and values of the children, `FerricStore.Codec.Raw` unless
      given.
    * `:now_ms` - for tests; leave it out.
    * `:timeout` - milliseconds to wait for the answer, `5_000` unless given.

  Returns `"OK"`. After a timeout you can call it again with the same children: that makes
  nothing new. These errors are worth knowing:

    * `ERR flow child group idempotency conflict` - this Flow has a group of that name
      already, with other children.
    * `ERR flow already exists` - the id of a child is taken.
    * `ERR stale flow lease` - the lease of the parent ran out.

  ## Examples

      # Ask two models. The first answer is enough.
      "OK" =
        FerricStore.Flow.Children.wait_for_children(
          client,
          job,
          for model <- ["small", "large"] do
            %{id: job["id"] <> ":" <> model, type: "model_call", payload: "Why is the sky blue?"}
          end,
          wait: :any,
          on_child_failed: :ignore,
          wait_state: "asked",
          success: "answered",
          failure: "no_answer"
        )
  """
  @spec wait_for_children(pid(), map(), [map() | keyword()], keyword()) ::
          term() | {:error, FerricStore.Error.t()}
  def wait_for_children(client, job, children, opts) do
    with {:ok, payload} <- spawn_payload(job, children, opts),
         {:ok, value} <-
           SDK.Flow.spawn_children(client, payload, Keyword.take(opts, @transport)) do
      value
    else
      {:error, reason} -> Result.error(reason)
    end
  end

  @doc """
  Reads a group of children: how each one ended, and its result or error.

  Call it when the parent goes on. It asks the server twice, for the parent and for the
  contents.

  ## Options

    * `:partition_key` - the partition of the parent.
    * `:group_id` - which group, `"default"` unless given.
    * `:codec` - for the results and errors, `FerricStore.Codec.Raw` unless given.
    * `:max_bytes` - the largest result to read, `65_536` unless given. One that is larger
      makes the whole call an error, so give enough.
    * `:timeout` - milliseconds to wait for each answer, `5_000` unless given.

  Returns a `FerricStore.Flow.ChildGroupResults`, or `nil` when there is no such Flow or it
  has no such group.

  ## Examples

      group = FerricStore.Flow.Children.child_results(client, "order-1001")
      labels = for %{status: "completed"} = child <- group.children, do: child.result
  """
  @spec child_results(pid(), binary(), keyword()) ::
          ChildGroupResults.t() | nil | {:error, FerricStore.Error.t()}
  def child_results(client, parent_id, opts \\ []) do
    get_opts = Keyword.take(opts, [:partition_key | @transport])
    mget_opts = Keyword.take(opts, [:codec, :max_bytes | @transport])

    with record when not is_tuple(record) <- Flow.get(client, parent_id, get_opts),
         {:ok, group, refs} when not is_nil(group) <-
           ChildGroupReader.read(record, Keyword.get(opts, :group_id, "default")),
         values when is_list(values) <- Flow.value_mget(client, refs, mget_opts) do
      ChildGroupReader.fill_values(group, values)
    else
      {:ok, nil, []} -> nil
      {:error, %FerricStore.Error{}} = error -> error
      {:error, reason} -> Result.error(reason)
    end
  end

  @doc false
  def spawn_payload(job, children, opts) do
    codec = Keyword.get(opts, :codec, Raw)

    with {:ok, claim} <- claim(job),
         {:ok, states} <- required_states(opts),
         {:ok, wait} <- wait_mode(Keyword.get(opts, :wait, :all)),
         {:ok, encoded} <- ChildSpecEncoder.encode_children(children, codec) do
      payload =
        claim
        |> Map.merge(states)
        |> Map.merge(%{
          "group_id" => Keyword.get(opts, :group_id, "default"),
          "wait" => wait,
          "children" => encoded
        })
        |> put_option("on_child_failed", Keyword.get(opts, :on_child_failed))
        |> put_option("on_parent_closed", Keyword.get(opts, :on_parent_closed))
        |> put_raw("max_active_ms", Keyword.get(opts, :max_active_ms))
        |> put_option("now_ms", Keyword.get(opts, :now_ms))
        |> ChildSpecEncoder.put_shared_options(opts, codec)

      {:ok, payload}
    end
  end

  defp claim(job) do
    with {:ok, job} <- ClaimNormalizer.normalize(job),
         id when is_binary(id) and id != "" <- Types.get(job, :id),
         lease when is_binary(lease) and lease != "" <- Types.get(job, :lease_token),
         fence when is_integer(fence) and fence > 0 <- Types.get(job, :fencing_token) do
      {:ok,
       %{
         "id" => id,
         "partition_key" => Types.get(job, :partition_key),
         "lease_token" => lease,
         "fencing_token" => fence
       }}
    else
      _invalid -> {:error, {:invalid_flow_claim, :wait_for_children, :expected_claimed_job}}
    end
  end

  defp required_states(opts) do
    Enum.reduce_while([:wait_state, :success, :failure], {:ok, %{}}, fn key, {:ok, acc} ->
      case Keyword.get(opts, key) do
        state when is_binary(state) and state != "" ->
          {:cont, {:ok, Map.put(acc, Atom.to_string(key), state)}}

        _missing ->
          {:halt, {:error, {:missing_child_wait_option, key}}}
      end
    end)
  end

  defp wait_mode(wait) when wait in [:all, "all"], do: {:ok, "all"}
  defp wait_mode(wait) when wait in [:any, "any"], do: {:ok, "any"}
  defp wait_mode(wait), do: {:error, {:invalid_child_wait, wait}}

  defp put_raw(map, _key, nil), do: map
  defp put_raw(map, key, value), do: Map.put(map, key, value)

  defp put_option(map, _key, nil), do: map

  defp put_option(map, key, value) when is_atom(value),
    do: Map.put(map, key, Atom.to_string(value))

  defp put_option(map, key, value), do: Map.put(map, key, value)
end
