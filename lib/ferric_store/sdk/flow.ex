defmodule FerricStore.SDK.Flow do
  @moduledoc """
  Native FerricStore Flow commands.
  Functions accept the native typed-map payload documented by the protocol.
  Id-addressed payloads are routed to the relevant shard leader; keyless
  aggregate commands use the control connection.
  """
  alias FerricStore.Flow.{PolicyCommand, PolicyResponse, QueryRequest}
  alias FerricStore.FlowRouting
  alias FerricStore.Protocol.Opcodes
  alias FerricStore.RequestContext
  alias FerricStore.SDK.Native.PreparedRequests
  alias FerricStore.Types

  @flow_commands FerricStore.SDK.FlowCommands.all()
  @opcodes Map.new(@flow_commands, fn {function, opcode_name} ->
             {function, Opcodes.fetch!(opcode_name)}
           end)
  for {function, opcode_name} <- @flow_commands,
      function not in [:policy_set, :policy_get, :query] do
    if function == :step_continue,
      do: @deprecated("Use FerricStore.Flow.advance/3 or FerricStore.Flow.step/3")

    def unquote(function)(client, payload \\ %{}, opts \\ []) do
      request(client, unquote(opcode_name), payload, opts)
    end
  end

  @spec query(pid(), binary(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def query(client, query, params \\ %{}, opts \\ []),
    do: QueryRequest.query(client, query, params, opts)

  @spec explain(pid(), binary(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def explain(client, query, params \\ %{}, opts \\ []),
    do: QueryRequest.explain(client, query, params, opts)

  @spec explain_analyze(pid(), binary(), map(), keyword()) :: {:ok, term()} | {:error, term()}
  def explain_analyze(client, query, params \\ %{}, opts \\ []),
    do: QueryRequest.explain_analyze(client, query, params, opts)

  @spec query_indexes(pid(), binary() | nil, keyword()) :: {:ok, term()} | {:error, term()}
  def query_indexes(client, index_id \\ nil, opts \\ []),
    do: QueryRequest.indexes(client, index_id, opts)

  @doc """
  Deep-patches a Flow policy and returns `{:ok, PolicySnapshot.t()}`.

  Set `replace` to `true` for full replacement. An `expected_generation` CAS
  mutation is never retried automatically.
  """
  @spec policy_set(pid(), map(), keyword()) ::
          {:ok, FerricStore.Flow.PolicySnapshot.t()}
          | {:error, FerricStore.Flow.StalePolicyGenerationError.t() | term()}
  def policy_set(client, payload \\ %{}, opts \\ []) do
    with :ok <- validate_payload(payload),
         {:ok, opcode} <- Opcodes.fetch(:flow_policy_set),
         {:ok, context} <- PreparedRequests.prepare(opts, [:key, :route_key]),
         {:ok, payload} <- normalize_payload(payload, context),
         {:ok, type} <- policy_type(payload),
         {:ok, normalized} <-
           PolicyCommand.set_payload(
             type,
             Map.delete(payload, "type"),
             RequestContext.budget(context)
           ),
         :ok <- RequestContext.ensure_active(context) do
      client
      |> dispatch(opcode, normalized, opts, context)
      |> PolicyResponse.decode(type, normalized)
    end
  end

  @doc "Returns `{:ok, PolicySnapshot.t()}` including its monotonic generation."
  @spec policy_get(pid(), map(), keyword()) ::
          {:ok, FerricStore.Flow.PolicySnapshot.t()} | {:error, term()}
  def policy_get(client, payload \\ %{}, opts \\ []) do
    with :ok <- validate_payload(payload),
         {:ok, opcode} <- Opcodes.fetch(:flow_policy_get),
         {:ok, context} <- PreparedRequests.prepare(opts, [:key, :route_key]),
         {:ok, payload} <- normalize_payload(payload, context),
         {:ok, type} <- policy_type(payload),
         {:ok, normalized} <-
           PolicyCommand.get_payload(
             type,
             Map.delete(payload, "type"),
             RequestContext.budget(context)
           ),
         :ok <- RequestContext.ensure_active(context) do
      client
      |> dispatch(opcode, normalized, opts, context)
      |> PolicyResponse.decode(type, normalized)
    end
  end

  @spec request(pid(), non_neg_integer() | atom() | binary(), term(), keyword()) ::
          {:ok, term()} | {:error, term()}
  def request(client, opcode, payload, opts \\ []) do
    with :ok <- validate_payload(payload),
         {:ok, resolved_opcode} <- Opcodes.fetch(opcode),
         {:ok, context} <- PreparedRequests.prepare(opts, [:key, :route_key]),
         {:ok, payload} <- normalize_payload(payload, context) do
      dispatch(client, resolved_opcode, payload, opts, context)
    end
  end

  defp dispatch(client, opcode, payload, opts, context) do
    case FlowRouting.resolve_payload(opcode, payload, opts, RequestContext.budget(context)) do
      {:ok, key} ->
        PreparedRequests.request_by_key(client, opcode, key, payload, context)

      :none ->
        PreparedRequests.request(client, opcode, payload, context)

      {:error, reason} ->
        {:error, reason}
    end
  end

  @spec opcodes() :: map()
  def opcodes, do: @opcodes

  defp validate_payload(payload) when is_map(payload), do: :ok
  defp validate_payload(payload), do: invalid_payload(payload)

  defp normalize_payload(payload, context),
    do: Types.normalize_map_keys_result(payload, RequestContext.budget(context))

  defp invalid_payload(payload),
    do: {:error, {:invalid_flow_payload, %{reason: :expected_map, value: payload}}}

  defp policy_type(%{"type" => type}) when is_binary(type) and type != "", do: {:ok, type}
  defp policy_type(payload), do: {:error, {:invalid_flow_type, Map.get(payload, "type")}}
end
