defmodule FerricStore.Flow.LoginErrorPolicy do
  @moduledoc false

  alias FerricStore.ACL.TemporaryLoginResponse
  alias FerricStore.Error
  alias FerricStore.HTTP.Error, as: HTTPError

  @backoff_base_ms 1_000
  @backoff_cap_ms 30_000

  @spec retry_backoff_ms(pos_integer()) :: pos_integer()
  def retry_backoff_ms(failures) when is_integer(failures) and failures >= 1 do
    exponent = min(failures - 1, 5)
    min(@backoff_cap_ms, @backoff_base_ms * Integer.pow(2, exponent))
  end

  @spec classify(term(), :probing | :active) ::
          :disable | :revoked_or_expired | :transient | :client_closed
  def classify(reason, phase) when phase in [:probing, :active] do
    cond do
      client_closed?(reason) -> :client_closed
      transient_error?(reason) -> :transient
      phase == :probing and permanent_probe_refusal?(reason) -> :disable
      phase == :active and active_revocation_error?(reason) -> :revoked_or_expired
      phase == :probing -> :disable
      true -> :transient
    end
  end

  @spec auth_error?(term()) :: boolean()
  def auth_error?(reason) do
    case unwrap_terminal(reason) do
      {:auth, _} ->
        true

      %Error{status: :auth} ->
        true

      %HTTPError{status_code: 401} ->
        true

      %HTTPError{error_code: code} when code in ["auth", "unauthenticated", "unauthorized"] ->
        true

      other ->
        message_contains_any?(other, ["wrongpass", "noauth"])
    end
  end

  defp client_closed?(reason) do
    case unwrap_terminal(reason) do
      :client_closed -> true
      {:client_unavailable, _} -> true
      _other -> false
    end
  end

  defp permanent_probe_refusal?(reason) do
    case unwrap_terminal(reason) do
      {:temporary_logins_unsupported, _} ->
        true

      {:noperm, _} ->
        true

      {:auth, _} ->
        true

      %Error{status: status} when status in [:noperm, :auth] ->
        true

      %HTTPError{status_code: status} when status in [401, 403] ->
        true

      other ->
        message_contains_any?(other, [
          "noperm",
          "no temporary login",
          "unknown subcommand",
          "format level 4",
          "cluster.upgrade finalize",
          "wrongpass",
          "noauth"
        ])
    end
  end

  defp active_revocation_error?(reason) do
    case unwrap_terminal(reason) do
      {:auth, _} ->
        true

      {:noperm, _} ->
        true

      %Error{status: status} when status in [:auth, :noperm] ->
        true

      %HTTPError{status_code: status} when status in [401, 403] ->
        true

      other ->
        message_contains_any?(other, ["wrongpass", "noauth", "no temporary login", "noperm"])
    end
  end

  @transient_atoms [
    :timeout,
    :connection_draining,
    :connection_drained,
    :connection_backpressure,
    :client_backpressure
  ]
  @transient_tags [:busy, :reroute, :transport_failed, :connect_failed, :send_failed]

  defp transient_error?(reason), do: reason |> unwrap_terminal() |> do_transient?()

  defp do_transient?(atom) when atom in @transient_atoms, do: true
  defp do_transient?({tag, _}) when tag in @transient_tags, do: true
  defp do_transient?(%Error{status: :busy}), do: true
  defp do_transient?(%HTTPError{retryable: true}), do: true
  defp do_transient?(%HTTPError{reason: :timeout}), do: true
  defp do_transient?(%HTTPError{reason: {:network, _}}), do: true
  defp do_transient?(%HTTPError{status_code: s}) when s in [408, 425, 429] or s >= 500, do: true

  defp do_transient?(other),
    do: message_contains_any?(other, ["busy", "reroute", "flow store unavailable"])

  defp unwrap_terminal({:retry_failed, _first, last}), do: unwrap_terminal(last)
  defp unwrap_terminal(%Error{raw: raw, status: nil}), do: unwrap_terminal(raw)
  defp unwrap_terminal(reason), do: reason

  defp message_contains_any?(reason, needles) do
    case TemporaryLoginResponse.error_message(reason) do
      msg when is_binary(msg) ->
        lower = String.downcase(msg)
        Enum.any?(needles, &String.contains?(lower, &1))

      nil ->
        false
    end
  end
end
