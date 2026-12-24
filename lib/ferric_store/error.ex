defmodule FerricStore.Error do
  @moduledoc """
  What went wrong with a call of `FerricStore`, `FerricStore.Flow`, `FerricStore.Queue`
  or `FerricStore.Workflow`.

  These functions return it as `{:error, %FerricStore.Error{}}`; only
  `FerricStore.connect!/1` raises it.

      case FerricStore.get(client, "session:8f2c") do
        {:error, %FerricStore.Error{raw: :timeout}} -> :try_again
        {:error, %FerricStore.Error{} = error} -> {:failed, Exception.message(error)}
        value -> {:ok, value}
      end

  ## Fields

    * `:message` - a text for logs. For an error that the server sent as a map it is
      that map as text, so take the sentence for people from `error.raw["message"]`.
    * `:status` - `:noperm`, `:auth`, `:bad_request` or `:busy` when the server
      answered with one of these at once, and otherwise `nil`. `:error` stands for a
      plain refusal without details. For a server that is still busy at the second try
      it is `nil`, so look at `:raw`.
    * `:raw` - the reason itself, for code to match on.

  ## What to look for in `:raw`

    * `:timeout` and `{:transport_failed, reason}` - no answer in time, or the
      connection broke before it came. A write may have happened.
    * `{:retry_failed, first, last}` - the client has tried twice. Both are reasons:
      `{:connect_failed, reason}` when the server cannot be reached, and
      `{:busy, details}` when it has too much to do. Nothing was done. Wait, for a busy
      server `details["retry_after_ms"]` milliseconds, and try again.
    * `:connection_backpressure` - the client has too many requests open. Nothing was
      sent.
    * A map with `"message"`, `"code"`, `"retryable"`, `"safe_to_retry"` and
      `"retry_after_ms"` - the server refused the command. Try again only when
      `"safe_to_retry"` is `true`, after that many milliseconds.
    * `{:invalid_request_option, option, value}` and others that start with
      `:invalid_` - a mistake in the call. Nothing was sent.
    * `%FerricStore.HTTP.Error{}` - the details of a failure over HTTP.
  """

  defexception [:message, :status, :raw]

  @typedoc """
  A failure: `:message` for people, `:status` and `:raw` for code. The fields are
  described [above](#module-fields).
  """
  @type t :: %__MODULE__{message: binary(), status: atom() | nil, raw: term()}
end
