defmodule FerricStore.Flow.QueryError do
  @moduledoc """
  Says why the server refused a query, and where.

  `FerricStore.Flow.query/4` and its relatives return it as
  `{:error, %FerricStore.Flow.QueryError{}}`. It is an exception, so you can also raise it;
  `Exception.message/1` puts all of it into one line for a log. The server leaves the values
  of your query out of it.

      case FerricStore.Flow.query(client, "FROM runs WHERE state = 'paid' RETURN COUNT") do
        %FerricStore.Flow.QueryResult{count: count} -> count
        # "unsupported_query_shape": this query names no partition.
        {:error, %FerricStore.Flow.QueryError{} = error} -> {:refused, error.code}
      end

  Sending the same query again does not help, except for `query_cursor_expired`: begin at the
  first page then.
  """

  defexception [
    :code,
    :message,
    :detail,
    :hint,
    :retryable,
    :safe_to_retry,
    :retry_after_ms,
    :position,
    :context,
    :raw
  ]

  @typedoc """
  A refused query.

    * `:code` - what is wrong, as a name that stays the same: decide on this one. For
      example `"invalid_syntax"`, `"unsupported_query_shape"`, `"unsupported_field"`,
      `"missing_parameter"`, `"invalid_parameter_type"` or `"query_cursor_expired"`. The
      guide "Queries" shows what to write instead for the common ones.
    * `:message` - the same for people.
    * `:detail` - what exactly is wrong, and `:hint` - what to write instead. Both are `nil`
      from servers that do not send them.
    * `:position` - where in the query, as `%{line: 1, column: 77, byte: 77}`, counted from
      1, or `nil`.
    * `:context` - limits and names that a program can use, such as the fields there are, or
      `nil`.
    * `:retryable` - whether the same query can work later.
    * `:safe_to_retry` - whether sending it twice does no harm.
    * `:retry_after_ms` - how long to wait before that, in milliseconds.
    * `:raw` - what the server sent.
  """
  @type t :: %__MODULE__{
          code: binary(),
          message: binary(),
          detail: binary() | nil,
          hint: binary() | nil,
          retryable: boolean(),
          safe_to_retry: boolean(),
          retry_after_ms: non_neg_integer(),
          position: %{byte: pos_integer(), line: pos_integer(), column: pos_integer()} | nil,
          context: map() | nil,
          raw: term()
        }

  @impl true
  def message(%__MODULE__{} = error) do
    error
    |> format_head()
    |> append_detail(non_empty(error.detail))
    |> append_hint(non_empty(error.hint))
  end

  defp format_head(error) do
    parts =
      [
        non_empty(error.message),
        format_code(non_empty(error.code)),
        format_position(error.position)
      ]
      |> Enum.reject(&is_nil/1)

    case parts do
      [] -> "FQL query error"
      items -> Enum.join(items, " ")
    end
  end

  defp format_code(nil), do: nil
  defp format_code(code), do: "[#{code}]"

  defp format_position(%{line: line, column: column, byte: byte})
       when is_integer(line) and is_integer(column) and is_integer(byte) do
    "(line #{line}, column #{column}, byte #{byte})"
  end

  defp format_position(_position), do: nil

  defp append_detail(base, nil), do: base
  defp append_detail(base, detail), do: base <> ": " <> detail

  defp append_hint(base, nil), do: base

  defp append_hint(base, hint) do
    separator = if String.ends_with?(base, [".", "!", "?"]), do: " ", else: ". "
    base <> separator <> "Hint: " <> hint
  end

  defp non_empty(value) when is_binary(value) do
    case String.trim(value) do
      "" -> nil
      trimmed -> trimmed
    end
  end

  defp non_empty(_value), do: nil
end
