defmodule FerricStore.ACL.TemporaryLoginResponse do
  @moduledoc false

  alias FerricStore.{
    Error,
    IssuedTemporaryLogin,
    TemporaryLogin,
    TemporaryLoginRenewal,
    Types
  }

  alias FerricStore.HTTP.Error, as: HTTPError

  @spec decode_issue(term()) :: {:ok, TemporaryLogin.t()} | {:error, term()}
  def decode_issue(value) when is_map(value) do
    with {:ok, username} <- require_binary(value, "username"),
         {:ok, password} <- require_binary(value, "password"),
         {:ok, expires_at_ms} <- require_integer(value, "expires_at_ms"),
         {:ok, max_expires_at_ms} <- optional_integer(value, "max_expires_at_ms") do
      {:ok,
       %TemporaryLogin{
         username: username,
         password: password,
         expires_at_ms: expires_at_ms,
         max_expires_at_ms: max_expires_at_ms
       }}
    end
  end

  def decode_issue(other), do: {:error, {:invalid_temporary_login_response, :issue, other}}

  @spec decode_renew(term()) :: {:ok, TemporaryLoginRenewal.t(), map()} | {:error, term()}
  def decode_renew(value) when is_map(value) do
    with {:ok, username} <- require_binary(value, "username"),
         {:ok, expires_at_ms} <- require_integer(value, "expires_at_ms"),
         {:ok, max_expires_at_ms} <- optional_integer(value, "max_expires_at_ms") do
      renewal = %TemporaryLoginRenewal{
        username: username,
        expires_at_ms: expires_at_ms,
        max_expires_at_ms: max_expires_at_ms
      }

      {:ok, renewal, extract_clock_hint(value)}
    end
  end

  def decode_renew(other), do: {:error, {:invalid_temporary_login_response, :renew, other}}

  @spec decode_revoke(term()) :: {:ok, non_neg_integer()} | {:error, term()}
  def decode_revoke(count) when is_integer(count) and count >= 0, do: {:ok, count}
  def decode_revoke(other), do: {:error, {:invalid_temporary_login_response, :revoke, other}}

  @spec decode_list(term()) :: {:ok, [IssuedTemporaryLogin.t()]} | {:error, term()}
  def decode_list(items) when is_list(items) do
    items
    |> Enum.reduce_while({:ok, []}, fn item, {:ok, acc} ->
      case decode_issued_item(item) do
        {:ok, entry} -> {:cont, {:ok, [entry | acc]}}
        {:error, _reason} = error -> {:halt, error}
      end
    end)
    |> case do
      {:ok, entries} -> {:ok, Enum.reverse(entries)}
      {:error, _reason} = error -> error
    end
  end

  def decode_list(other), do: {:error, {:invalid_temporary_login_response, :list, other}}

  @spec translate_error(term()) :: term()
  def translate_error(reason) do
    case error_message(reason) do
      message when is_binary(message) -> classify_server_message(message, reason)
      nil -> reason
    end
  end

  @spec error_message(term()) :: binary() | nil
  def error_message(%Error{raw: raw, message: msg}), do: error_message(raw) || msg
  def error_message(%HTTPError{details: details, message: msg}), do: error_message(details) || msg
  def error_message({:retry_failed, _first, last}), do: error_message(last)
  def error_message({status, payload}) when is_atom(status), do: error_message(payload)
  def error_message(%{"message" => msg}) when is_binary(msg), do: msg
  def error_message(%{message: msg}) when is_binary(msg), do: msg
  def error_message(msg) when is_binary(msg), do: msg
  def error_message(_other), do: nil

  defp classify_server_message(message, original) do
    lower = String.downcase(message)

    cond do
      String.contains?(lower, "unknown subcommand") ->
        {:temporary_logins_unsupported,
         %{
           reason: :server_too_old,
           message:
             "temporary logins require ferricstore2 v0.2.17 or newer (server returned: #{message})",
           server_message: message,
           retryable: false
         }}

      String.contains?(lower, "format level 4") or
          String.contains?(lower, "cluster.upgrade finalize") ->
        {:temporary_logins_unsupported,
         %{
           reason: :format_level_upgrade_required,
           message:
             "temporary logins require cluster format level 4; finalize the upgrade with " <>
               "CLUSTER.UPGRADE FINALIZE (server returned: #{message})",
           server_message: message,
           retryable: false
         }}

      true ->
        original
    end
  end

  defp decode_issued_item(item) when is_map(item) do
    with {:ok, username} <- require_binary(item, "username"),
         {:ok, issuer} <- require_binary(item, "issuer"),
         {:ok, expires_at_ms} <- require_integer(item, "expires_at_ms"),
         {:ok, max_expires_at_ms} <- optional_integer(item, "max_expires_at_ms"),
         {:ok, rules} <- decode_rules(Types.get(item, "rules")) do
      {:ok,
       %IssuedTemporaryLogin{
         username: username,
         issuer: issuer,
         expires_at_ms: expires_at_ms,
         max_expires_at_ms: max_expires_at_ms,
         rules: rules
       }}
    end
  end

  defp decode_issued_item(other), do: {:error, {:invalid_temporary_login_response, :item, other}}

  defp decode_rules(rules) when is_binary(rules), do: {:ok, rules}

  defp decode_rules(rules) when is_list(rules) do
    if Enum.all?(rules, &is_binary/1),
      do: {:ok, rules},
      else: {:error, {:invalid_temporary_login_response, :rules, rules}}
  end

  defp decode_rules(other), do: {:error, {:invalid_temporary_login_response, :rules, other}}

  defp extract_clock_hint(value) do
    %{}
    |> maybe_put_int(:remaining_ms, Types.get(value, "remaining_ms"))
    |> maybe_put_int(:server_now_ms, Types.get(value, "server_now_ms"))
    |> maybe_put_int(:ttl_ms, Types.get(value, "ttl_ms"))
  end

  defp maybe_put_int(map, key, val) when is_integer(val), do: Map.put(map, key, val)
  defp maybe_put_int(map, _key, _val), do: map

  defp require_binary(map, key) do
    case Types.get(map, key) do
      value when is_binary(value) and value != "" -> {:ok, value}
      value -> {:error, {:invalid_temporary_login_response, key, value}}
    end
  end

  defp require_integer(map, key) do
    case Types.get(map, key) do
      value when is_integer(value) -> {:ok, value}
      value -> {:error, {:invalid_temporary_login_response, key, value}}
    end
  end

  defp optional_integer(map, key) do
    case Types.get(map, key) do
      nil -> {:ok, nil}
      value when is_integer(value) -> {:ok, value}
      value -> {:error, {:invalid_temporary_login_response, key, value}}
    end
  end
end
