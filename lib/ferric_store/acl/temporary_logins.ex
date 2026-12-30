defmodule FerricStore.ACL.TemporaryLogins do
  @moduledoc """
  Typed explicit-result (`{:ok, value}` / `{:error, reason}`) client API for
  `ferricstore2` temporary logins (`ACL ISSUE`, `ACL RENEW`, `ACL REVOKE`, `ACL ISSUED`).

  Temporary logins let a control plane or autoscaler mint short-lived, least-privilege
  worker credentials scoped by tenant key patterns, Flow types, and command categories,
  with optional self-renewal up to a hard maximum lifetime (`:max_seconds`).

      {:ok, login} =
        FerricStore.ACL.TemporaryLogins.issue(client,
          ttl_seconds: 300,
          max_seconds: 3_600,
          name: "mailer",
          types: ["mail", "sms"],
          rules: ["~acme:*", "+@worker"]
        )

      {:ok, renewal} = FerricStore.ACL.TemporaryLogins.renew(client, login.username, 600)
      {:ok, _logins} = FerricStore.ACL.TemporaryLogins.list(client)
      {:ok, 1} = FerricStore.ACL.TemporaryLogins.revoke(client, login.username)
      renewal.expires_at_ms

  For the short-result style (returning values directly or `{:error, %FerricStore.Error{}}`),
  use `FerricStore.issue_temporary_login/2`, `FerricStore.renew_temporary_login/4`,
  `FerricStore.revoke_temporary_logins/3`, and `FerricStore.list_temporary_logins/2`.

  Requires `ferricstore2` `v0.2.17` or newer (at cluster format level 4).
  """

  alias FerricStore.ACL.{TemporaryLoginInput, TemporaryLoginResponse}
  alias FerricStore.{IssuedTemporaryLogin, RequestContext, TemporaryLogin, TemporaryLoginRenewal}
  alias FerricStore.SDK.Native.PreparedRequests

  @typedoc """
  A client pid started by `FerricStore.start_link/1` or `FerricStore.SDK.start_link/1`.
  """
  @type client :: pid()

  @doc """
  Issues a new temporary login via `ACL ISSUE`.

  ## Options

    * `:ttl_seconds` - initial lifetime in seconds, `1..604_800`. Required.
    * `:rules` - non-empty list of ACL rule strings (for example `["~acme:*", "+@worker"]`).
      Required.
    * `:max_seconds` - optional maximum self-renewal lifetime in seconds,
      `ttl_seconds..604_800`. When given, workers signed in with the login automatically
      renew it until this ceiling is reached.
    * `:name` - optional username prefix, 1 to 64 ASCII `[A-Za-z0-9._-]+` bytes.
    * `:types` - optional list of Flow type names (each 1 to 128 UTF-8 bytes) restricting
      the login to those Flow types.
    * `:timeout`, `:call_timeout`, `:lane_id`, `:endpoint`, `:request_context` - standard
      request options.

  Returns `{:ok, %FerricStore.TemporaryLogin{}}` or `{:error, reason}`.

  ## Examples

      {:ok, login} =
        FerricStore.ACL.TemporaryLogins.issue(client,
          ttl_seconds: 300,
          max_seconds: 3_600,
          name: "mailer",
          types: ["mail"],
          rules: ["~acme:*", "+@worker"]
        )

      login.username
  """
  @spec issue(client(), keyword()) :: {:ok, TemporaryLogin.t()} | {:error, term()}
  def issue(client, opts) do
    with {:ok, args, req_opts} <- TemporaryLoginInput.issue_args(opts),
         {:ok, reply} <- run_acl(client, args, req_opts, :write),
         do: TemporaryLoginResponse.decode_issue(reply)
  end

  @doc """
  Extends the expiration of a temporary login via `ACL RENEW <username> TTL <ttl_seconds>`.

  `ttl_seconds` must be an integer in `1..604_800`. The server clamps the new expiration
  to the login's `max_expires_at_ms` ceiling when present.

  Returns `{:ok, %FerricStore.TemporaryLoginRenewal{}}` or `{:error, reason}`.

  ## Examples

      {:ok, renewal} =
        FerricStore.ACL.TemporaryLogins.renew(client, "mailer.abc", 600, timeout: 2_000)

      renewal.expires_at_ms
  """
  @spec renew(client(), binary(), pos_integer(), keyword()) ::
          {:ok, TemporaryLoginRenewal.t()} | {:error, term()}
  def renew(client, username, ttl_seconds, opts \\ []) do
    with {:ok, renewal, _clock_hint} <- renew_with_clock(client, username, ttl_seconds, opts),
         do: {:ok, renewal}
  end

  @doc false
  @spec renew_with_clock(client(), binary(), pos_integer(), keyword()) ::
          {:ok, TemporaryLoginRenewal.t(), map()} | {:error, term()}
  def renew_with_clock(client, username, ttl_seconds, opts \\ []) do
    with {:ok, args, req_opts} <- TemporaryLoginInput.renew_args(username, ttl_seconds, opts),
         {:ok, reply} <- run_acl(client, args, req_opts, :write),
         do: TemporaryLoginResponse.decode_renew(reply)
  end

  @doc """
  Revokes one or more temporary logins via `ACL REVOKE` and disconnects their active
  sessions.

  `target_or_opts` may be:

    * a single username binary (`"mailer.abc"`)
    * a non-empty list of username binaries (`["mailer.a", "mailer.b"]`)
    * `:all` to revoke all temporary logins issued by the caller (optionally with
      `issued_by: issuer` in `opts`)
    * a keyword list such as `[all: true]` or `[all: true, issued_by: "scaler"]`

  Returns `{:ok, revoked_count}` or `{:error, reason}`.

  ## Examples

      {:ok, _count} = FerricStore.ACL.TemporaryLogins.revoke(client, "mailer.abc")
      {:ok, _all_count} = FerricStore.ACL.TemporaryLogins.revoke(client, all: true, issued_by: "scaler")
  """
  @spec revoke(client(), binary() | [binary()] | :all | keyword(), keyword()) ::
          {:ok, non_neg_integer()} | {:error, term()}
  def revoke(client, target_or_opts, opts \\ []) do
    with {:ok, args, req_opts} <- TemporaryLoginInput.revoke_args(target_or_opts, opts),
         {:ok, reply} <- run_acl(client, args, req_opts, :write),
         do: TemporaryLoginResponse.decode_revoke(reply)
  end

  @doc """
  Lists active temporary logins via `ACL ISSUED`.

  ## Options

    * `:all` - `true` to list temporary logins issued by all issuers (`ACL ISSUED ALL`).
      Defaults to `false` (only logins issued by the caller).
    * `:issued_by` - username of a specific issuer (`ACL ISSUED BY <issuer>`). Mutually
      exclusive with `all: true`.
    * `:timeout`, `:call_timeout`, `:lane_id`, `:endpoint`, `:request_context` - standard
      request options.

  Returns `{:ok, [%FerricStore.IssuedTemporaryLogin{}]}` or `{:error, reason}`.

  ## Examples

      {:ok, mine} = FerricStore.ACL.TemporaryLogins.list(client)
      {:ok, by_scaler} = FerricStore.ACL.TemporaryLogins.list(client, issued_by: "scaler")
      _counts = {length(mine), length(by_scaler)}
  """
  @spec list(client(), keyword()) :: {:ok, [IssuedTemporaryLogin.t()]} | {:error, term()}
  def list(client, opts \\ []) do
    with {:ok, args, req_opts} <- TemporaryLoginInput.list_args(opts),
         {:ok, reply} <- run_acl(client, args, req_opts, :read),
         do: TemporaryLoginResponse.decode_list(reply)
  end

  defp run_acl(client, args, req_opts, mode) do
    with {:ok, context} <- prepare_context(req_opts, mode) do
      case PreparedRequests.command_exec(client, "ACL", args, context) do
        {:ok, reply} -> {:ok, reply}
        {:error, reason} -> {:error, TemporaryLoginResponse.translate_error(reason)}
      end
    end
  end

  defp prepare_context(opts, :read) do
    with {:ok, context} <- PreparedRequests.prepare_command_context(opts) do
      context =
        case RequestContext.option(context, :idempotent, :missing) do
          :missing -> RequestContext.put_option(context, :idempotent, true)
          _explicit -> context
        end

      {:ok, context}
    end
  end

  defp prepare_context(opts, :write), do: PreparedRequests.prepare_command_context(opts)
end
