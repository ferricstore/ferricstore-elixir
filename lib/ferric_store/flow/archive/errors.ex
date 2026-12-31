defmodule FerricStore.Flow.Archive.Errors do
  @moduledoc false

  alias FerricStore.{Error, Result}
  alias FerricStore.HTTP.Error, as: HTTPError

  @type restore_error_kind ::
          :already_exists
          | :not_found
          | :later_run_unreadable
          | :later_run_deleted
          | :busy
          | :value_reference_conflict
          | :too_large
          | :unsupported
          | :other

  @message_classifiers [
    {"flow already exists", :already_exists},
    {"flow not found", :not_found},
    {"the flow refers to", :value_reference_conflict},
    {"flow is too large", :too_large}
  ]

  @spec wrap_restore(term()) :: Error.t()
  def wrap_restore(reason) do
    {:error, %Error{} = error} = Result.error(reason)
    kind = classify_restore(error)

    if kind in [:other, :unsupported] do
      error
    else
      status = if kind == :busy, do: :busy, else: error.status || :error
      message = error_message(error) || error.message
      %Error{message: message, status: status, raw: {:archive_restore_error, kind, error.raw}}
    end
  end

  @spec classify_restore(term()) :: restore_error_kind()
  def classify_restore({:error, reason}), do: classify_restore(reason)
  def classify_restore(%Error{raw: {:archive_restore_error, kind, _orig}}), do: kind
  def classify_restore(%Error{raw: {:flow_archive_unsupported, _}}), do: :unsupported
  def classify_restore({:flow_archive_unsupported, _}), do: :unsupported
  def classify_restore(%Error{status: :busy}), do: :busy
  def classify_restore({:busy, _details}), do: :busy
  def classify_restore({:retry_failed, _first, last}), do: classify_restore(last)

  def classify_restore(reason) do
    case error_message(reason) do
      message when is_binary(message) -> classify_message(String.downcase(message), reason)
      nil -> :other
    end
  end

  defp classify_message(lower, reason) do
    with nil <- classify_later_run(lower),
         nil <- find_substring_class(lower) do
      if busy_reason?(lower, reason), do: :busy, else: :other
    end
  end

  defp classify_later_run(lower) do
    if String.contains?(lower, "later flow") do
      cond do
        String.contains?(lower, "is deleted") -> :later_run_deleted
        String.contains?(lower, "cannot be read") -> :later_run_unreadable
        true -> nil
      end
    end
  end

  defp find_substring_class(lower) do
    Enum.find_value(@message_classifiers, fn {needle, kind} ->
      if String.contains?(lower, needle), do: kind
    end)
  end

  defp busy_reason?(lower, reason) do
    String.contains?(lower, "busy") or String.contains?(lower, "overloaded") or
      http_busy?(reason) or map_busy?(reason)
  end

  defp http_busy?(%HTTPError{status_code: status}) when status in [429, 503], do: true
  defp http_busy?(%HTTPError{error_code: code}) when code in ["busy", "overloaded"], do: true
  defp http_busy?(%Error{raw: raw}), do: http_busy?(raw)
  defp http_busy?(_other), do: false

  defp map_busy?(%{"code" => code}) when code in ["busy", "overloaded"], do: true
  defp map_busy?(%Error{raw: raw}), do: map_busy?(raw)
  defp map_busy?({_status, raw}), do: map_busy?(raw)
  defp map_busy?(_other), do: false

  defp error_message(%Error{raw: raw, message: msg}), do: error_message(raw) || msg

  defp error_message(%HTTPError{details: details, message: msg}),
    do: error_message(details) || msg

  defp error_message({:archive_restore_error, _kind, raw}), do: error_message(raw)
  defp error_message({:retry_failed, _first, last}), do: error_message(last)
  defp error_message({_status, payload}), do: error_message(payload)
  defp error_message(%{"message" => msg}) when is_binary(msg), do: msg
  defp error_message(%{message: msg}) when is_binary(msg), do: msg
  defp error_message(msg) when is_binary(msg), do: msg
  defp error_message(_other), do: nil
end
