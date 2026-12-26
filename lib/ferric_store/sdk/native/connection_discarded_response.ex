defmodule FerricStore.SDK.Native.ConnectionDiscardedResponse do
  @moduledoc false

  alias FerricStore.Timeout

  alias FerricStore.SDK.Native.{
    Codec,
    ConnectionDiscardedControlResponse,
    ConnectionDrain,
    ConnectionEventHandler,
    ConnectionPendingLifecycle,
    ConnectionTimers
  }

  @grace_ms 5_000

  @spec cancel_target(map(), term()) :: map()
  def cancel_target(state, target) do
    case Map.fetch(state.pending_targets, target) do
      {:ok, request_id} ->
        state = %{state | pending_targets: Map.delete(state.pending_targets, target)}

        case Map.fetch(state.pending, request_id) do
          {:ok, %{target: ^target} = pending} -> abandon(state, request_id, pending)
          _missing_or_stale -> state
        end

      :error ->
        state
    end
  end

  @spec abandon(map(), non_neg_integer(), map()) :: map()
  def abandon(state, request_id, pending) do
    if retain_response?(pending),
      do: mark(state, request_id, pending),
      else: ConnectionPendingLifecycle.drop(state, request_id, pending)
  end

  @spec timeout(map(), non_neg_integer(), map()) :: map()
  def timeout(state, request_id, pending) do
    ConnectionPendingLifecycle.reply(pending.target, {:error, :timeout})
    abandon(state, request_id, pending)
  end

  @spec consume(map(), non_neg_integer(), map(), non_neg_integer(), binary()) ::
          {:ok, map()} | {:stop, term(), map()}
  def consume(state, request_id, pending, flags, body) do
    if ConnectionDiscardedControlResponse.authoritative?(pending) do
      ConnectionDiscardedControlResponse.consume(state, request_id, pending, flags, body)
    else
      consume_discarded(state, request_id, pending, flags, body)
    end
  end

  @spec expire(map(), non_neg_integer(), reference()) ::
          {:noreply, map()} | {:stop, :late_response_timeout, map()}
  def expire(state, request_id, token) do
    case Map.fetch(state.pending, request_id) do
      {:ok, %{phase: phase, late_response_token: ^token}}
      when phase in [:discarding, :discarding_decoding] ->
        failure = {:transport_failed, :late_response_timeout}
        {:stop, :late_response_timeout, ConnectionPendingLifecycle.fail_all(state, failure)}

      _missing_or_stale ->
        {:noreply, state}
    end
  end

  defp mark(state, request_id, pending) do
    ConnectionTimers.cancel(pending.timer)
    token = make_ref()
    target = pending.target

    {state, pending} = ConnectionDiscardedControlResponse.prepare_buffer(state, pending)

    timer = schedule_grace_timer(state, pending, request_id, token)

    pending =
      Map.merge(pending, %{
        target: :discard,
        phase: discard_phase(pending.phase),
        timer: timer,
        timeout_token: make_ref(),
        late_response_token: token,
        discarded_response_bytes: Map.get(pending, :discarded_response_bytes, 0),
        discarded_response_frames: Map.get(pending, :discarded_response_frames, 0)
      })

    state = %{
      state
      | pending: Map.put(state.pending, request_id, pending),
        pending_targets: delete_target(state.pending_targets, target, request_id)
    }

    maybe_retire_endless_wait(state, pending)
  end

  # The native protocol has no per-request cancel frame, so an abandoned endless
  # wait (e.g. BLPOP 0 / XREAD BLOCK 0 / FLOW.CLAIM_DUE BLOCK 0) stays blocked
  # on the server and would steal future items until the TCP socket closes.
  # Retiring/draining stops new traffic, lets sibling in-flight calls finish,
  # and closes the socket as soon as only abandoned endless waits remain.
  defp maybe_retire_endless_wait(state, %{phase: :discarding, server_wait: :infinity}) do
    ConnectionEventHandler.retiring(Map.get(state, :event_handler), self())
    ConnectionDrain.begin(state)
  end

  defp maybe_retire_endless_wait(state, _pending), do: state

  defp consume_discarded(state, request_id, pending, flags, body) do
    bytes = Map.get(pending, :discarded_response_bytes, 0) + byte_size(body)
    frames = Map.get(pending, :discarded_response_frames, 0) + 1

    cond do
      bytes > state.max_response_bytes ->
        {:stop, :response_too_large, state}

      frames > state.max_response_chunk_frames ->
        {:stop, :response_chunk_frames_too_large, state}

      Codec.more_chunks?(flags) ->
        pending = %{
          pending
          | discarded_response_bytes: bytes,
            discarded_response_frames: frames
        }

        {:ok, %{state | pending: Map.put(state.pending, request_id, pending)}}

      true ->
        state = ConnectionPendingLifecycle.drop(state, request_id, pending)
        {:ok, ConnectionDrain.maybe_stop(state)}
    end
  end

  defp retain_response?(%{phase: phase}) when phase in [:sending, :sent], do: true

  defp retain_response?(%{phase: :decoding} = pending),
    do: ConnectionDiscardedControlResponse.authoritative?(pending)

  defp retain_response?(_pending), do: false

  defp discard_phase(:decoding), do: :discarding_decoding
  defp discard_phase(_phase), do: :discarding

  defp schedule_grace_timer(state, pending, request_id, token) do
    case grace_timeout(state, pending) do
      :infinity -> nil
      ms -> Process.send_after(self(), {:late_response_timeout, request_id, token}, ms)
    end
  end

  # The server answers when its own wait is over, however short its caller's was.
  defp grace_timeout(_state, %{server_wait: :infinity}), do: :infinity

  defp grace_timeout(_state, %{timeout: timeout, server_wait: server_wait})
       when is_integer(timeout) and is_integer(server_wait) and server_wait > 0,
       do: timeout |> max(@grace_ms) |> Timeout.add_margin(server_wait)

  defp grace_timeout(_state, %{server_wait: server_wait})
       when is_integer(server_wait) and server_wait > 0,
       do: Timeout.add_margin(@grace_ms, server_wait)

  defp grace_timeout(_state, %{timeout: timeout}) when is_integer(timeout) and timeout > 0,
    do: timeout

  defp grace_timeout(%{drain: %{timeout: timeout}}, _pending)
       when is_integer(timeout) and timeout > 0,
       do: timeout

  defp grace_timeout(_state, _pending), do: @grace_ms

  defp delete_target(pending_targets, target, request_id) do
    case Map.fetch(pending_targets, target) do
      {:ok, ^request_id} -> Map.delete(pending_targets, target)
      _missing_or_newer -> pending_targets
    end
  end
end
