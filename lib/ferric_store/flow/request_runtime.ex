defmodule FerricStore.Flow.RequestRuntime do
  @moduledoc false

  alias FerricStore.{ClientIdentity, FlowRouting, Protocol, RequestContext, Result}
  alias FerricStore.SDK.Native.PreparedRequests

  @spec request(pid(), non_neg_integer(), term(), keyword(), RequestContext.t()) :: term()
  def request(client, opcode, payload, opts, %RequestContext{} = context) do
    client
    |> request_result(opcode, payload, opts, context)
    |> Result.unwrap()
  end

  @spec request_value_mget(pid(), map(), keyword(), RequestContext.t()) :: term()
  def request_value_mget(client, payload, opts, %RequestContext{} = context) do
    request_compact(
      client,
      Protocol.opcode(:flow_value_mget),
      payload,
      opts,
      context,
      &Protocol.compact_flow_value_mget_iodata_payload/1
    )
  end

  @spec request_compact(
          pid(),
          non_neg_integer(),
          map(),
          keyword(),
          RequestContext.t(),
          (map() -> {:ok, iodata()} | :error)
        ) :: term()
  def request_compact(client, opcode, payload, opts, %RequestContext{} = context, compact_fun) do
    if ClientIdentity.type(client) == :topology_aware do
      case compact_fun.(payload) do
        {:ok, compact} ->
          send_routed(client, opcode, payload, Protocol.custom_payload(compact), opts, context)

        :error ->
          request(client, opcode, payload, opts, context)
      end
    else
      request(client, opcode, payload, opts, context)
    end
  end

  @spec request_result(pid(), non_neg_integer(), term(), keyword(), RequestContext.t()) ::
          {:ok, term()} | {:error, term()}
  def request_result(client, opcode, payload, opts, %RequestContext{} = context) do
    send_routed_result(client, opcode, payload, payload, opts, context)
  end

  defp send_routed(client, opcode, route_payload, wire_payload, opts, context) do
    client
    |> send_routed_result(opcode, route_payload, wire_payload, opts, context)
    |> Result.unwrap()
  end

  defp send_routed_result(client, opcode, route_payload, wire_payload, opts, context) do
    case FlowRouting.resolve_payload(opcode, route_payload, opts, RequestContext.budget(context)) do
      {:ok, key} -> PreparedRequests.request_by_key(client, opcode, key, wire_payload, context)
      :none -> PreparedRequests.request(client, opcode, wire_payload, context)
      {:error, reason} -> {:error, reason}
    end
  end
end
