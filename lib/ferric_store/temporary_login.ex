defmodule FerricStore.TemporaryLogin do
  @moduledoc """
  Credentials returned when issuing a time-limited temporary login with
  `FerricStore.issue_temporary_login/2` or `FerricStore.ACL.TemporaryLogins.issue/2`.

  A temporary login carries a generated `:username` and `:password` that expire at
  `:expires_at_ms` (server Unix time in milliseconds). When issued with `:max_seconds`,
  `:max_expires_at_ms` is set and workers signed in with this login automatically renew
  it until that ceiling is reached.

      login =
        FerricStore.issue_temporary_login(client,
          ttl_seconds: 300,
          max_seconds: 3_600,
          name: "mailer",
          types: ["mail"],
          rules: ["~acme:*", "+@worker"]
        )

      FerricStore.TemporaryLogin.can_self_renew?(login)

  The `:password` field is redacted by both `Inspect` and `String.Chars` so logging,
  `inspect/1`, and error formatting never expose the secret.

  ## Fields

    * `:username` - the server-assigned username for `AUTH` (for example `"mailer.r1eD..."`).
    * `:password` - the generated password for `AUTH`. Redacted in `inspect/1` and
      `to_string/1`.
    * `:expires_at_ms` - server Unix timestamp in milliseconds when the login expires
      unless renewed.
    * `:max_expires_at_ms` - server Unix timestamp in milliseconds beyond which the login
      cannot be renewed, or `nil` if the login cannot self-renew.
  """

  @enforce_keys [:username, :password, :expires_at_ms]
  defstruct [:username, :password, :expires_at_ms, max_expires_at_ms: nil]

  @typedoc """
  A newly issued temporary login. See [Fields](#module-fields).
  """
  @type t :: %__MODULE__{
          username: binary(),
          password: binary(),
          expires_at_ms: integer(),
          max_expires_at_ms: integer() | nil
        }

  @doc """
  Returns `true` when the temporary login was issued with a maximum lifetime ceiling
  (`:max_expires_at_ms`) and can therefore self-renew.

  ## Examples

      iex> login = %FerricStore.TemporaryLogin{
      ...>   username: "mailer.abc",
      ...>   password: "secret",
      ...>   expires_at_ms: 10_000,
      ...>   max_expires_at_ms: 60_000
      ...> }
      iex> FerricStore.TemporaryLogin.can_self_renew?(login)
      true

      iex> fixed = %FerricStore.TemporaryLogin{
      ...>   username: "mailer.abc",
      ...>   password: "secret",
      ...>   expires_at_ms: 10_000,
      ...>   max_expires_at_ms: nil
      ...> }
      iex> FerricStore.TemporaryLogin.can_self_renew?(fixed)
      false
  """
  @spec can_self_renew?(t()) :: boolean()
  def can_self_renew?(%__MODULE__{max_expires_at_ms: max_expires_at_ms}),
    do: is_integer(max_expires_at_ms)
end

defimpl Inspect, for: FerricStore.TemporaryLogin do
  import Inspect.Algebra

  def inspect(%FerricStore.TemporaryLogin{} = login, opts) do
    fields = [
      username: login.username,
      password: "[REDACTED]",
      expires_at_ms: login.expires_at_ms,
      max_expires_at_ms: login.max_expires_at_ms
    ]

    container_doc(
      "%FerricStore.TemporaryLogin{",
      fields,
      "}",
      opts,
      fn {key, value}, inner_opts ->
        concat([Atom.to_string(key), ": ", to_doc(value, inner_opts)])
      end,
      separator: ",",
      break: :flex
    )
  end
end

defimpl String.Chars, for: FerricStore.TemporaryLogin do
  def to_string(%FerricStore.TemporaryLogin{} = login) do
    "FerricStore.TemporaryLogin<username=#{login.username}, " <>
      "expires_at_ms=#{login.expires_at_ms}, " <>
      "max_expires_at_ms=#{inspect(login.max_expires_at_ms)}>"
  end
end
