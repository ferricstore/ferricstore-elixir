defmodule FerricStore.SDK.Native.ConnectionDrain do
  @moduledoc false

  alias FerricStore.SDK.Native.ConnectionTimers

  @spec begin(map()) :: map()
  def begin(%{drain: %{active: true}} = state), do: maybe_stop(state)

  def begin(state) do
    state = ConnectionTimers.cancel_heartbeat(state)

    if drained?(state.pending) do
      send(self(), :stop_when_drained)
      %{state | drain: %{state.drain | active: true, token: nil, timer: nil}}
    else
      token = make_ref()
      timer = Process.send_after(self(), {:drain_timeout, token}, state.drain.timeout)
      %{state | drain: %{state.drain | active: true, token: token, timer: timer}}
    end
  end

  @spec maybe_stop(map()) :: map()
  def maybe_stop(%{drain: %{active: true} = drain, pending: pending} = state) do
    if drained?(pending) do
      ConnectionTimers.cancel(drain.timer)
      send(self(), :stop_when_drained)
      %{state | drain: %{drain | timer: nil, token: nil}}
    else
      state
    end
  end

  def maybe_stop(state), do: state

  # An abandoned endless wait (e.g. BLPOP 0) only cancels at the server when the
  # TCP socket closes, so it must not keep a retiring connection open once all
  # other in-flight requests have completed.
  @spec drained?(map()) :: boolean()
  def drained?(pending) when map_size(pending) == 0, do: true

  def drained?(pending) do
    Enum.all?(pending, fn {_request_id, req} ->
      req[:phase] == :discarding and req[:server_wait] == :infinity
    end)
  end
end
