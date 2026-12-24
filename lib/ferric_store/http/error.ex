defmodule FerricStore.HTTP.Error do
  @moduledoc """
  What went wrong with a request over HTTP.

  It is the `:raw` field of a `FerricStore.Error`, or the reason in `{:error, reason}`
  of a `FerricStore.SDK` function, when the client was made with an `http://` or
  `https://` URL.

  The field to look at first is `:safe_to_retry`. If it is `true`, the command did not
  run and can be sent again. If it is `false`, it may have run although no answer came.

      case FerricStore.SDK.set(client, "order:1001:status", "paid") do
        {:ok, :ok} -> :stored
        {:error, %FerricStore.HTTP.Error{safe_to_retry: true}} -> :send_it_again
        {:error, %FerricStore.HTTP.Error{delivery: :unknown}} -> :read_it_back_first
        {:error, _reason} -> :give_up
      end

  ## Fields

    * `:message` - what happened, as text.
    * `:status_code` - the HTTP status, such as `503`, or `nil` without an answer.
    * `:error_code` - the code the server gave, such as `"overloaded"`, or `nil`.
    * `:retry_after_ms` - how long the server asks you to wait, in milliseconds, or
      `nil`.
    * `:details` - more facts from the server, as a map, or `nil`.
    * `:reason` - the cause on this side, such as `:timeout` or a closed connection.
    * `:retryable` - whether another try can succeed at all.
    * `:safe_to_retry` - whether another try cannot do the work twice.
    * `:delivery` - `:not_sent` when the request never left, `:rejected` when the
      server refused it without running it, and `:unknown` when nobody can tell.
  """

  defexception [
    :message,
    :status_code,
    :error_code,
    :retry_after_ms,
    :details,
    :reason,
    retryable: false,
    safe_to_retry: false,
    delivery: :unknown
  ]

  @typedoc """
  A failure over HTTP. The fields are described [above](#module-fields).
  """
  @type t :: %__MODULE__{
          message: binary(),
          status_code: non_neg_integer() | nil,
          error_code: binary() | nil,
          retry_after_ms: non_neg_integer() | nil,
          details: map() | nil,
          reason: term(),
          retryable: boolean(),
          safe_to_retry: boolean(),
          delivery: :not_sent | :rejected | :unknown
        }

  @doc """
  Builds the error of a request that took too long, for tests of your error handling.

  `delivery` is `:unknown` unless given, as when the answer did not come. With
  `:not_sent` the request never left, so it is safe to send again. Returns
  `{:error, error}`, as the client does.

  ## Examples

      iex> {:error, error} = FerricStore.HTTP.Error.timeout(:not_sent)
      iex> {error.reason, error.safe_to_retry}
      {:timeout, true}
  """
  @spec timeout(:not_sent | :unknown) :: {:error, t()}
  def timeout(delivery \\ :unknown) when delivery in [:not_sent, :unknown] do
    {:error,
     %__MODULE__{
       message: "HTTP command request timed out",
       reason: :timeout,
       retryable: true,
       safe_to_retry: delivery == :not_sent,
       delivery: delivery
     }}
  end

  @doc """
  Builds the error of a connection that broke, for tests of your error handling.

  `reason` is any term, such as `:closed`. Returns `{:error, error}` with an unknown
  delivery: the command may have run.

  ## Examples

      iex> {:error, error} = FerricStore.HTTP.Error.network(:closed)
      iex> {error.delivery, error.safe_to_retry}
      {:unknown, false}
  """
  @spec network(term()) :: {:error, t()}
  def network(reason) do
    {:error,
     %__MODULE__{
       message: "HTTP command request failed",
       reason: reason,
       retryable: true,
       safe_to_retry: false,
       delivery: :unknown
     }}
  end

  @doc """
  Builds the error of a request that is wrong in itself, for tests of your error
  handling.

  `reason` is any term, and `delivery` is `:not_sent` unless given. Returns
  `{:error, error}`. Such an error is not `:retryable`: the same request fails again.

  ## Examples

      iex> {:error, error} = FerricStore.HTTP.Error.invalid(:too_many_commands)
      iex> {error.reason, error.retryable}
      {:too_many_commands, false}
  """
  @spec invalid(term(), :not_sent | :unknown) :: {:error, t()}
  def invalid(reason, delivery \\ :not_sent) when delivery in [:not_sent, :unknown] do
    {:error,
     %__MODULE__{
       message: "invalid HTTP command request",
       reason: reason,
       safe_to_retry: delivery == :not_sent,
       delivery: delivery
     }}
  end
end
