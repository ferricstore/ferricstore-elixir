defmodule FerricStore.FailureFormatter do
  @moduledoc false

  @spec exception_message(Exception.t(), binary()) :: binary()
  def exception_message(exception, fallback) when is_binary(fallback) do
    Exception.message(exception)
  rescue
    _error -> fallback
  catch
    _kind, _reason -> fallback
  end

  @doc "What went wrong, for the record: text as it is, anything else printed."
  @spec reason(term()) :: binary()
  def reason(reason) when is_binary(reason), do: reason
  def reason(reason), do: inspect_term(reason)

  @spec inspect_term(term()) :: binary()
  def inspect_term(term) do
    inspect(term, limit: 20, printable_limit: 200)
  rescue
    _error -> "<unrenderable>"
  catch
    _kind, _reason -> "<unrenderable>"
  end
end
