defmodule FerricStore.Flow.PolicyCommands do
  @moduledoc false

  alias FerricStore.Flow.{
    ArgumentValidator,
    CommandRuntime,
    PolicyCommand,
    PolicyRequest,
    PolicyResponse,
    RequestRuntime
  }

  alias FerricStore.{Protocol, RequestContext, Result}

  def set(client, type, opts \\ []), do: request(client, :policy_set, type, opts)
  def get(client, type, opts \\ []), do: request(client, :policy_get, type, opts)

  defp request(client, operation, type, opts) do
    case ArgumentValidator.validate(operation, :type, type) do
      :ok -> execute(client, operation, type, opts)
      {:error, reason} -> Result.error(reason)
    end
  end

  defp execute(client, operation, type, opts) do
    CommandRuntime.with_options(operation, opts, fn opts, context ->
      execute_payload(client, operation, type, opts, context)
    end)
  end

  defp execute_payload(client, operation, type, opts, context) do
    policy = policy_options(opts)

    with {:ok, payload} <- payload(operation, type, policy, RequestContext.budget(context)),
         {:ok, opcode, wire} <- command(operation, payload) do
      client
      |> RequestRuntime.request_result(opcode, wire, opts, context)
      |> PolicyResponse.decode(type, payload)
      |> Result.unwrap()
    else
      {:error, reason} -> Result.error(reason)
    end
  end

  defp payload(:policy_set, type, policy, budget),
    do: PolicyCommand.set_payload(type, policy, budget)

  defp payload(:policy_get, type, policy, budget),
    do: PolicyCommand.get_payload(type, policy, budget)

  defp command(:policy_set, payload), do: PolicyRequest.build(payload)
  defp command(:policy_get, payload), do: {:ok, Protocol.opcode(:flow_policy_get), payload}

  defp policy_options(opts), do: Keyword.drop(opts, [:timeout, :call_timeout, :lane_id])
end
