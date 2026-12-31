defmodule FerricStore.Result do
  @moduledoc false

  alias FerricStore.{Error, FailureFormatter}
  alias FerricStore.Flow.QueryError

  @spec unwrap(term()) :: term()
  def unwrap({:ok, value}), do: value
  def unwrap({:error, %Error{} = error}), do: {:error, error}
  def unwrap({:error, %{__exception__: true} = error}), do: {:error, error}
  def unwrap({:error, reason}), do: error(reason)
  def unwrap(value), do: value

  @spec error(term()) :: {:error, Error.t()}
  def error(%Error{} = error), do: {:error, error}
  def error(reason), do: {:error, to_error(reason)}

  defp to_error({:temporary_logins_unsupported, %{message: message}} = reason)
       when is_binary(message) do
    %Error{message: message, status: :error, raw: reason}
  end

  defp to_error({tag, message} = reason)
       when tag in [
              :claim_state_preference_unsupported,
              :worker_heartbeat_unsupported,
              :flow_archive_unsupported
            ] and is_binary(message) do
    %Error{message: message, status: :error, raw: reason}
  end

  defp to_error({status, value}) when status in [:error, :auth, :noperm, :busy, :bad_request] do
    %Error{message: format_reason(value), status: status, raw: value}
  end

  defp to_error(reason), do: %Error{message: format_reason(reason), raw: reason}

  defp format_reason(%QueryError{} = error) do
    FailureFormatter.exception_message(error, FailureFormatter.inspect_term(error))
  end

  defp format_reason({:invalid_flow_query, :empty_query}),
    do: "invalid flow query: query must be a non-empty UTF-8 string"

  defp format_reason({:invalid_flow_query, :invalid_utf8}),
    do: "invalid flow query: query must be valid UTF-8"

  defp format_reason({:invalid_flow_query, :too_large}),
    do: "invalid flow query: query exceeds the maximum allowed byte size"

  defp format_reason({:invalid_flow_query, :expected_binary}),
    do: "invalid flow query: query must be a binary string"

  defp format_reason({:invalid_flow_query, :explain_requires_dedicated_api}),
    do:
      "invalid flow query: EXPLAIN queries must use FerricStore.Flow.explain/4 " <>
        "or explain_analyze/4"

  defp format_reason({:invalid_flow_query, :already_explain}),
    do:
      "invalid flow query: pass the query without a leading EXPLAIN prefix to " <>
        "explain/4 or explain_analyze/4"

  defp format_reason({:invalid_flow_query, :too_many_predicates}),
    do: "invalid flow query: exceeds the maximum of 12 predicates"

  defp format_reason({:invalid_flow_query_parameters, :too_many}),
    do: "invalid flow query parameters: exceeds the maximum of 64 parameters"

  defp format_reason({:invalid_flow_query_parameters, :expected_map}),
    do: "invalid flow query parameters: params must be a map"

  defp format_reason({:invalid_flow_query_parameter, name, :name}),
    do:
      "invalid flow query parameter name #{FailureFormatter.inspect_term(name)}: " <>
        "must be 1..128 ASCII [A-Za-z0-9_.-] bytes"

  defp format_reason({:invalid_flow_query_parameter, name, :size}),
    do:
      "invalid flow query parameter #{FailureFormatter.inspect_term(name)}: " <>
        "binary value exceeds 65,535 bytes"

  defp format_reason({:invalid_flow_query_parameter, name, :type}),
    do:
      "invalid flow query parameter #{FailureFormatter.inspect_term(name)}: " <>
        "value must be a string, boolean, 64-bit integer, or finite float"

  defp format_reason({:invalid_flow_query_index_id, index_id}),
    do:
      "invalid flow query index id #{FailureFormatter.inspect_term(index_id)}: " <>
        "must be 1..64 ASCII [A-Za-z0-9_.:-] bytes"

  defp format_reason({:invalid_flow_query_option, :partition_key}),
    do: "invalid flow query option :partition_key: a non-empty string partition_key is required"

  defp format_reason({:invalid_flow_query_option, :bounded_source}),
    do:
      "invalid flow query options: collection query requires a concrete type/state " <>
        "or indexed attribute predicate"

  defp format_reason({:invalid_flow_query_option, :missing_metadata_predicate}),
    do:
      "invalid flow query options: search requires at least one :attributes or " <>
        ":state_meta predicate"

  defp format_reason({:invalid_flow_query_option, :state_meta_requires_type}),
    do: "invalid flow query options: :state_meta predicates require a concrete :type"

  defp format_reason({:flow_value_too_large, %{ref: ref, size: size}}) do
    "the value #{FailureFormatter.inspect_term(ref)} has #{size} bytes, " <>
      "more than :max_bytes allows"
  end

  defp format_reason(:policy_limit_and_type_retention) do
    "a policy with :max_running or :governance of a state and :retention of the type takes " <>
      "two calls: no server takes them together"
  end

  defp format_reason(reason), do: FailureFormatter.inspect_term(reason)
end
