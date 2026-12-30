defmodule FerricStore.TemporaryLoginRenewal do
  @moduledoc """
  Result returned by `FerricStore.renew_temporary_login/4` or
  `FerricStore.ACL.TemporaryLogins.renew/4` after extending a temporary login.

      renewal = FerricStore.renew_temporary_login(client, "mailer.abc", 600)
      FerricStore.TemporaryLoginRenewal.reached_max?(renewal)

  ## Fields

    * `:username` - the renewed temporary login username.
    * `:expires_at_ms` - the new server Unix expiration timestamp in milliseconds.
    * `:max_expires_at_ms` - the server Unix maximum lifetime ceiling in milliseconds, or
      `nil` if the login has no ceiling.
  """

  @enforce_keys [:username, :expires_at_ms]
  defstruct [:username, :expires_at_ms, max_expires_at_ms: nil]

  @typedoc """
  The updated expiration timestamps for a renewed temporary login. See
  [Fields](#module-fields).
  """
  @type t :: %__MODULE__{
          username: binary(),
          expires_at_ms: integer(),
          max_expires_at_ms: integer() | nil
        }

  @doc """
  Returns `true` when the login carries a maximum lifetime ceiling (`:max_expires_at_ms`)
  and can self-renew.

  ## Examples

      iex> renewal = %FerricStore.TemporaryLoginRenewal{
      ...>   username: "mailer.abc",
      ...>   expires_at_ms: 20_000,
      ...>   max_expires_at_ms: 60_000
      ...> }
      iex> FerricStore.TemporaryLoginRenewal.can_self_renew?(renewal)
      true
  """
  @spec can_self_renew?(t()) :: boolean()
  def can_self_renew?(%__MODULE__{max_expires_at_ms: max_expires_at_ms}),
    do: is_integer(max_expires_at_ms)

  @doc """
  Returns `true` when `:expires_at_ms` has reached `:max_expires_at_ms` (pure server-clock
  comparison), meaning no further renewal can extend the login.

  ## Examples

      iex> renewal = %FerricStore.TemporaryLoginRenewal{
      ...>   username: "mailer.abc",
      ...>   expires_at_ms: 60_000,
      ...>   max_expires_at_ms: 60_000
      ...> }
      iex> FerricStore.TemporaryLoginRenewal.reached_max?(renewal)
      true

      iex> active = %FerricStore.TemporaryLoginRenewal{
      ...>   username: "mailer.abc",
      ...>   expires_at_ms: 20_000,
      ...>   max_expires_at_ms: 60_000
      ...> }
      iex> FerricStore.TemporaryLoginRenewal.reached_max?(active)
      false
  """
  @spec reached_max?(t()) :: boolean()
  def reached_max?(%__MODULE__{expires_at_ms: expires_at_ms, max_expires_at_ms: max_ms})
      when is_integer(expires_at_ms) and is_integer(max_ms),
      do: expires_at_ms >= max_ms

  def reached_max?(%__MODULE__{}), do: false
end
