defmodule FerricStore.Flow.QueryError do
  @moduledoc """
  Actionable, value-redacted FQL diagnostic returned by FerricStore.

  Implements `Exception.message/1` to format `message`, `[code]`, optional
  `(line, column, byte)` position, `detail`, and `Hint: <hint>` into a single
  actionable string while keeping the structured fields intact for programmatic
  inspection.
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
