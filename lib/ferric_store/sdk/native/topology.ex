defmodule FerricStore.SDK.Native.Topology do
  @moduledoc ~S"""
  What a client knows about its cluster: which node holds which keys.

  `FerricStore.SDK.topology/1` returns it. It is a picture of one moment, for debugging
  and for status pages. Leave the choice of the node to the client; ask it with
  `FerricStore.SDK.route/2`.

      %FerricStore.SDK.Native.Topology{} = topology = FerricStore.SDK.topology(client)

      for {_id, endpoint} <- topology.endpoints do
        IO.puts("#{endpoint.host}:#{endpoint.native_port}")
      end

  A key belongs to one of 1,024 slots, a slot to a shard, and a shard to a node.

  ## Fields

    * `:route_epoch` - changes when shards move. Not a counter: only compare it.
    * `:shard_count` - how many shards the cluster has.
    * `:slots` - a tuple with the route of each of the 1,024 slots.
    * `:endpoints` - the nodes, by the identity of their connection.
    * `:control_endpoint` - the node that is asked about the cluster itself.
  """

  alias FerricStore.RouteKey
  alias FerricStore.RoutingSlot
  alias FerricStore.SDK.Native.{EndpointIdentity, Topology.Builder}

  @num_slots 1024
  @max_route_key_bytes RouteKey.max_bytes()
  defstruct route_epoch: 0,
            shard_count: 0,
            slots: List.to_tuple(List.duplicate(nil, @num_slots)),
            endpoints: %{},
            control_endpoint: nil

  @typedoc """
  The shards and nodes of a cluster. The fields are described [above](#module-fields).
  """
  @type t :: %__MODULE__{
          route_epoch: non_neg_integer(),
          shard_count: non_neg_integer(),
          slots: tuple(),
          endpoints: %{optional(connection_key()) => endpoint()},
          control_endpoint: endpoint() | nil
        }

  @typedoc """
  The address of a node: its `:host`, its `:native_port`, its name, and how to connect
  to it with TLS.
  """
  @type endpoint :: %{
          required(:node) => binary(),
          required(:host) => binary(),
          required(:native_port) => non_neg_integer(),
          optional(:native_tls_port) => non_neg_integer(),
          optional(:tls) => boolean(),
          optional(:server_name) => binary() | charlist(),
          optional(:verify) => boolean(),
          optional(:tls_verify) => boolean(),
          optional(:cacertfile) => binary() | charlist(),
          optional(:cacerts) => list() | struct()
        }

  @typedoc """
  What makes a connection to a node its own: transport, address, TLS settings and limits.
  """
  @type connection_key ::
          {:gen_tcp, binary(), non_neg_integer(), term()}
          | {:ssl, binary(), non_neg_integer(), term(), term()}

  @doc """
  Builds a topology from the reply of the server's `SHARDS` operation.

  The client does this. For tools that read the reply themselves with
  `FerricStore.SDK.request/4`. Options: `:default_endpoint`, a map that fills in what an
  endpoint leaves out. Returns `{:ok, topology}` or `{:error, reason}`.

  ## Examples

      {:ok, reply} = FerricStore.SDK.request(client, :shards)
      {:ok, topology} = FerricStore.SDK.Native.Topology.build(reply)
      true = topology.shard_count > 0
  """
  @spec build(map(), keyword()) :: {:ok, t()} | {:error, term()}
  def build(payload, opts \\ []) do
    case Builder.build(payload, opts) do
      {:ok, fields} -> {:ok, struct!(__MODULE__, fields)}
      {:error, _reason} = error -> error
    end
  end

  @doc false
  @spec prepare_endpoint(map()) :: map()
  def prepare_endpoint(endpoint) when is_map(endpoint), do: EndpointIdentity.prepare(endpoint)

  @doc """
  Says where a key lives, from the topology alone.

  Returns `{:ok, route}`, a map with `:slot`, `:lane_id` and `:endpoint`, or
  `{:error, {:unmapped_slot, slot}}` when no node holds that slot.
  `FerricStore.SDK.route/2` does the same with the newest topology of a client.

  ## Examples

      topology = FerricStore.SDK.topology(client)
      {:ok, route} = FerricStore.SDK.Native.Topology.route_key(topology, "session:8f2c")
      _node = route.endpoint.host
  """
  @spec route_key(t(), term()) :: {:ok, map()} | {:error, term()}
  def route_key(%__MODULE__{} = topology, key)
      when is_binary(key) and byte_size(key) <= @max_route_key_bytes do
    slot = RoutingSlot.for_key(key)

    case elem(topology.slots, slot) do
      nil -> {:error, {:unmapped_slot, slot}}
      route -> {:ok, Map.put(route, :slot, slot)}
    end
  end

  def route_key(%__MODULE__{} = topology, {:slot, slot})
      when is_integer(slot) and slot >= 0 and slot < @num_slots do
    case elem(topology.slots, slot) do
      nil -> {:error, {:unmapped_slot, slot}}
      route -> {:ok, Map.put(route, :slot, slot)}
    end
  end

  def route_key(%__MODULE__{}, key), do: RouteKey.validate(key)

  @doc """
  Returns the slot of a key, a number from 0 to 1,023.

  Keys with the same text in braces have the same slot, so commands can write them
  together.

  ## Examples

      iex> alias FerricStore.SDK.Native.Topology
      iex> Topology.slot_for_key("{cart:42}:items") == Topology.slot_for_key("{cart:42}:total")
      true
  """
  @spec slot_for_key(binary()) :: non_neg_integer()
  def slot_for_key(key), do: RoutingSlot.for_key(key)

  @doc """
  Returns the identity of the connection to an endpoint, the key of `:endpoints`.

  Two endpoints with the same identity share their connections.

  ## Examples

      iex> endpoint = %{node: "store-1", host: "10.0.0.7", native_port: 6388}
      iex> {:gen_tcp, "10.0.0.7", 6388, _limits} = FerricStore.SDK.Native.Topology.endpoint_key(endpoint)
      iex> :ok
      :ok
  """
  @spec endpoint_key(map()) :: connection_key()
  def endpoint_key(endpoint) when is_map(endpoint), do: EndpointIdentity.key(endpoint)
end
