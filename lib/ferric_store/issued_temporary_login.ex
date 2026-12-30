defmodule FerricStore.IssuedTemporaryLogin do
  @moduledoc """
  Metadata for an active temporary login returned by `FerricStore.list_temporary_logins/2`
  or `FerricStore.ACL.TemporaryLogins.list/2`.

      logins = FerricStore.list_temporary_logins(client)
      Enum.map(logins, &{&1.username, &1.issuer, &1.expires_at_ms})

  Passwords are never stored or returned when listing issued logins.

  ## Fields

    * `:username` - the temporary login username.
    * `:issuer` - the username of the principal that issued this login.
    * `:expires_at_ms` - server Unix timestamp in milliseconds when the login expires.
    * `:max_expires_at_ms` - server Unix timestamp in milliseconds of the maximum renewal
      ceiling, or `nil` when self-renewal is disabled.
    * `:rules` - the ACL rules granted to the login, as returned by the server.
  """

  @enforce_keys [:username, :issuer, :expires_at_ms, :rules]
  defstruct [:username, :issuer, :expires_at_ms, :rules, max_expires_at_ms: nil]

  @typedoc """
  An entry returned by `ACL ISSUED`. See [Fields](#module-fields).
  """
  @type t :: %__MODULE__{
          username: binary(),
          issuer: binary(),
          expires_at_ms: integer(),
          max_expires_at_ms: integer() | nil,
          rules: binary() | [binary()]
        }

  @doc """
  Returns `true` when the listed login has a `:max_expires_at_ms` ceiling and can
  self-renew.

  ## Examples

      iex> item = %FerricStore.IssuedTemporaryLogin{
      ...>   username: "mailer.abc",
      ...>   issuer: "scaler",
      ...>   expires_at_ms: 20_000,
      ...>   max_expires_at_ms: 60_000,
      ...>   rules: "~acme:* +@worker"
      ...> }
      iex> FerricStore.IssuedTemporaryLogin.can_self_renew?(item)
      true
  """
  @spec can_self_renew?(t()) :: boolean()
  def can_self_renew?(%__MODULE__{max_expires_at_ms: max_expires_at_ms}),
    do: is_integer(max_expires_at_ms)
end
