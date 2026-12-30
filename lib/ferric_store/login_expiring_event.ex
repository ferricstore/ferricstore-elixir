defmodule FerricStore.LoginExpiringEvent do
  @moduledoc """
  Event passed to a worker's `:on_login_expiring` callback when its self-renewing
  temporary login can no longer be extended and the worker begins draining.

      require Logger

      {:ok, _worker} =
        FerricStore.Queue.Worker.start_link(
          queue: queue,
          handler: fn job -> MyApp.Mailer.deliver(job["payload"]) end,
          on_login_expiring: fn %FerricStore.LoginExpiringEvent{} = event ->
            Logger.warning("worker login \#{event.username} ending: \#{event.reason}")
          end
        )

  This struct never contains a password.

  ## Fields

    * `:username` - the temporary login username whose lifetime is ending.
    * `:expires_at_ms` - the last known server Unix expiration timestamp in milliseconds,
      or `nil` if unavailable.
    * `:max_expires_at_ms` - the last known server Unix maximum lifetime ceiling in
      milliseconds, or `nil` if unavailable.
    * `:reason` - why the worker is draining: `:max_lifetime_reached` when the login
      reached its `MAX` ceiling, or `:revoked_or_expired` when the server rejected renewal
      because the login was revoked or expired.
  """

  @enforce_keys [:username, :reason]
  defstruct [:username, :expires_at_ms, :max_expires_at_ms, :reason]

  @typedoc """
  Why the worker's temporary login is ending.
  """
  @type reason :: :max_lifetime_reached | :revoked_or_expired

  @typedoc """
  Notification payload for `:on_login_expiring`. See [Fields](#module-fields).
  """
  @type t :: %__MODULE__{
          username: binary(),
          expires_at_ms: integer() | nil,
          max_expires_at_ms: integer() | nil,
          reason: reason()
        }
end
