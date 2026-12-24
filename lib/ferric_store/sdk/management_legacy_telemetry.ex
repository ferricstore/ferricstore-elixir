defmodule FerricStore.SDK.ManagementLegacyTelemetry do
  @moduledoc false

  alias FerricStore.RequestContext
  alias FerricStore.SDK.ManagementInput
  alias FerricStore.SDK.Native.PreparedRequests

  @spec flow_query(pid(), term(), keyword()) :: {:ok, term()} | {:error, term()}
  def flow_query(client, attrs, opts) do
    with {:ok, context} <- read_context(opts),
         {:ok, args} <-
           ManagementInput.pair_args(
             attrs,
             :flow_query,
             :attrs,
             RequestContext.budget(context)
           ) do
      PreparedRequests.command_exec(
        client,
        "FERRICSTORE.TELEMETRY",
        ["FLOW_QUERY" | args],
        context
      )
    end
  end

  @spec flow_history(pid(), binary(), term(), keyword()) :: {:ok, term()} | {:error, term()}
  def flow_history(client, id, attrs, opts) do
    with {:ok, context} <- read_context(opts),
         {:ok, id} <- ManagementInput.nonempty_binary(id, :flow_history, :id),
         {:ok, args} <-
           ManagementInput.pair_args(
             attrs,
             :flow_history,
             :attrs,
             RequestContext.budget(context)
           ) do
      PreparedRequests.command_exec(
        client,
        "FERRICSTORE.TELEMETRY",
        ["FLOW_HISTORY", id | args],
        context
      )
    end
  end

  defp read_context(opts) do
    with {:ok, context} <- PreparedRequests.prepare_command_context(opts) do
      context =
        case RequestContext.option(context, :idempotent, :missing) do
          :missing -> RequestContext.put_option(context, :idempotent, true)
          _explicit -> context
        end

      {:ok, context}
    end
  end
end
