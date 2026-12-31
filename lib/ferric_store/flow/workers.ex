defmodule FerricStore.Flow.Workers do
  @moduledoc """
  Coordinates partition preferences across a pool of workers (`FLOW.WORKER_HEARTBEAT`,
  `FLOW.WORKER_LEAVE`, and `FLOW.WORKERS`; requires `ferricstore2` `v0.2.18` or newer).

  Each worker sends a heartbeat naming its pool, its own unique worker name, and the
  partitions it can serve. The leader assigns every named partition via deterministic
  rendezvous hashing and returns the subset this worker should pass in
  `:prefer_partitions`.

      alias FerricStore.Flow.Workers

      {:ok, beat} =
        Workers.heartbeat(client, "render", "gpu-1", ["anime", "photo", "comic"], ttl_ms: 30_000)

      _jobs =
        FerricStore.Flow.claim_due(client, "render",
          worker: "gpu-1",
          partition_key: :any,
          prefer_partitions: Enum.take(beat.assigned_partitions, 16)
        )

      {:ok, _pool} = Workers.list(client, "render")
      {:ok, "OK"} = Workers.leave(client, "render", "gpu-1")

  For automatic periodic heartbeats, `settling` handling, dynamic push resubscription,
  and clean leave-on-drain, pass `worker_pool: [pool: ..., partition_keys: ...]` to
  `FerricStore.Queue.Worker` or `FerricStore.Workflow.Worker`.
  """

  alias FerricStore.{Error, Protocol, Result}
  alias FerricStore.Flow.Workers.Codec
  alias FerricStore.SDK.Native.PreparedRequests

  @typedoc """
  Response from `heartbeat/5`.

    * `:assigned_partitions` - subset of the worker's `partition_keys` assigned to it,
      in the worker's order.
    * `:epoch` - pool membership epoch, incremented when membership or partition sets
      change (`0` when empty).
    * `:settling` - `true` while a newly started or newly elected leader may not yet
      have heard from every live worker.
    * `:workers` - count of live workers in the pool.
  """
  @type heartbeat_result :: %{
          assigned_partitions: [binary()],
          epoch: non_neg_integer(),
          settling: boolean(),
          workers: non_neg_integer()
        }

  @typedoc """
  One live worker entry returned by `list/3`.

    * `:worker` - the worker's name.
    * `:expires_in_ms` - remaining milliseconds before the worker expires without
      another heartbeat.
    * `:assigned` - count of partitions currently assigned to this worker.
  """
  @type live_worker :: %{
          worker: binary(),
          expires_in_ms: non_neg_integer(),
          assigned: non_neg_integer()
        }

  @typedoc """
  Response from `list/3`.

    * `:count` - total number of live workers in the pool.
    * `:epoch` - pool membership epoch.
    * `:settling` - whether the leader is still settling after start or failover.
    * `:workers` - list of `t:live_worker/0` entries ordered by worker name.
  """
  @type list_result :: %{
          count: non_neg_integer(),
          epoch: non_neg_integer(),
          settling: boolean(),
          workers: [live_worker()]
        }

  @doc """
  Sends `FLOW.WORKER_HEARTBEAT` to register a live worker and receive its assigned
  partitions.

  `pool` and `worker` must be non-empty binaries of at most 256 bytes. `partition_keys`
  must be a non-empty list of 1 to 1,024 non-empty binaries of at most 256 bytes each.

  ## Options

    * `:ttl_ms` - heartbeat lease duration in milliseconds, `1_000..600_000`
      (server default: `30_000`).
    * `:timeout`, `:call_timeout`, `:lane_id`, `:endpoint` - standard request options.

  Returns `{:ok, heartbeat_result}` or `{:error, %FerricStore.Error{}}`.

  ## Examples

      {:ok, %{assigned_partitions: _assigned}} =
        FerricStore.Flow.Workers.heartbeat(client, "render", "gpu-1", ["model-a", "model-b"],
          ttl_ms: 15_000
        )
  """
  @spec heartbeat(pid(), binary(), binary(), [binary()], keyword()) ::
          {:ok, heartbeat_result()} | {:error, Error.t()}
  def heartbeat(client, pool, worker, partition_keys, opts \\ []) do
    case Codec.prepare_heartbeat(pool, worker, partition_keys, opts) do
      {:ok, payload, context} ->
        client
        |> PreparedRequests.request(Protocol.opcode(:flow_worker_heartbeat), payload, context)
        |> Codec.decode_heartbeat()

      {:error, reason} ->
        Result.error(reason)
    end
  end

  @doc """
  Sends `FLOW.WORKER_LEAVE` so the leader immediately reassigns the worker's partitions
  to remaining pool members.

  Returns `{:ok, "OK"}` (including when the worker is not registered) or
  `{:error, %FerricStore.Error{}}`.

  ## Examples

      {:ok, "OK"} = FerricStore.Flow.Workers.leave(client, "render", "gpu-1")
  """
  @spec leave(pid(), binary(), binary(), keyword()) :: {:ok, binary()} | {:error, Error.t()}
  def leave(client, pool, worker, opts \\ []) do
    case Codec.prepare_leave(pool, worker, opts) do
      {:ok, payload, context} ->
        case PreparedRequests.request(
               client,
               Protocol.opcode(:flow_worker_leave),
               payload,
               context
             ) do
          {:ok, reply} -> {:ok, reply}
          {:error, reason} -> Result.error(reason)
        end

      {:error, reason} ->
        Result.error(reason)
    end
  end

  @doc """
  Sends `FLOW.WORKERS` to list live workers in `pool`.

  ## Options

    * `:limit` - maximum number of workers to return, `1..1_000` (server default: `100`).
    * `:timeout`, `:call_timeout`, `:lane_id`, `:endpoint` - standard request options.

  Returns `{:ok, list_result}` or `{:error, %FerricStore.Error{}}`.

  ## Examples

      {:ok, %{count: count, workers: workers}} =
        FerricStore.Flow.Workers.list(client, "render", limit: 50)

      _summary = {count, length(workers)}
  """
  @spec list(pid(), binary(), keyword()) :: {:ok, list_result()} | {:error, Error.t()}
  def list(client, pool, opts \\ []) do
    case Codec.prepare_list(pool, opts) do
      {:ok, payload, context} ->
        client
        |> PreparedRequests.request(Protocol.opcode(:flow_workers), payload, context)
        |> Codec.decode_list()

      {:error, reason} ->
        Result.error(reason)
    end
  end

  @doc false
  @spec heartbeat_value(pid(), binary(), binary(), [binary()], keyword()) ::
          heartbeat_result() | {:error, Error.t()}
  def heartbeat_value(client, pool, worker, partition_keys, opts \\ []),
    do: client |> heartbeat(pool, worker, partition_keys, opts) |> Result.unwrap()

  @doc false
  @spec leave_value(pid(), binary(), binary(), keyword()) :: binary() | {:error, Error.t()}
  def leave_value(client, pool, worker, opts \\ []),
    do: client |> leave(pool, worker, opts) |> Result.unwrap()

  @doc false
  @spec list_value(pid(), binary(), keyword()) :: list_result() | {:error, Error.t()}
  def list_value(client, pool, opts \\ []),
    do: client |> list(pool, opts) |> Result.unwrap()

  @doc false
  @spec heartbeat_text_args(binary(), binary(), [binary()], keyword()) :: [binary()]
  def heartbeat_text_args(pool, worker, partition_keys, opts \\ []) do
    ttl_args =
      case Keyword.get(opts, :ttl_ms) do
        nil -> []
        ttl -> ["TTL", Integer.to_string(ttl)]
      end

    [pool, worker] ++
      ttl_args ++ ["PARTITIONS", Integer.to_string(length(partition_keys)) | partition_keys]
  end

  @doc false
  @spec leave_text_args(binary(), binary()) :: [binary()]
  def leave_text_args(pool, worker), do: [pool, worker]

  @doc false
  @spec list_text_args(binary(), keyword()) :: [binary()]
  def list_text_args(pool, opts \\ []) do
    case Keyword.get(opts, :limit) do
      nil -> [pool]
      limit -> [pool, "LIMIT", Integer.to_string(limit)]
    end
  end
end
