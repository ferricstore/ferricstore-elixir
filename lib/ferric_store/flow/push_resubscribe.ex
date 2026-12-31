defmodule FerricStore.Flow.PushResubscribe do
  @moduledoc false

  # Per-subscription credit tracking and preference switching for
  # FerricStore.Flow.PushSubscription. Replacement subscriptions always open
  # with 0 initial credits and receive all subsequent credit grants while
  # superseded subscriptions drain their remaining credits before unsubscribing.

  require Logger

  alias FerricStore.FailureFormatter
  alias FerricStore.Flow.{PushConnection, PushOptions}

  @default_timeout 5_000
  @unknown_subscribe_reasons [
    :timeout,
    :truncated_response,
    :trailing_response_bytes,
    :unadvertised_compact_response,
    :compact_response_codec_mismatch
  ]

  @spec resubscribe_worker(pid(), keyword(), term(), keyword()) ::
          :ok | :deferred | {:error, term()}
  def resubscribe_worker(subscription, claim_opts, tag, opts \\ [])
      when is_pid(subscription) and is_list(claim_opts) and is_list(opts) do
    timeout = Keyword.get(opts, :timeout, @default_timeout)

    GenServer.call(
      subscription,
      {:resubscribe_worker, claim_opts, timeout, self(), tag},
      PushOptions.call_timeout(timeout)
    )
  catch
    :exit, _reason -> {:error, :closed}
  end

  @spec resubscribe(map(), keyword(), timeout(), {pid(), term()} | nil) ::
          {:reply, :ok | :deferred | {:error, term()}, map()}
  def resubscribe(state, claim_opts, timeout, notify \\ nil) do
    opts = Keyword.put_new(claim_opts, :max_batch, state.max_batch)

    case PushOptions.build_claim_payload(state.type, opts) do
      {:ok, claim} -> apply_or_defer(state, claim, timeout, notify)
      {:error, _reason} = error -> {:reply, error, state}
    end
  end

  @spec apply_pending(map()) :: map()
  def apply_pending(%{pending_resubscribe: nil} = state), do: state
  def apply_pending(%{closed: true} = state), do: %{state | pending_resubscribe: nil}

  def apply_pending(%{pending_resubscribe: %{claim: claim, timeout: timeout} = pending} = state) do
    if can_switch_now?(state) do
      notify = Map.get(pending, :notify)

      case perform_switch(state, claim, timeout) do
        {:ok, next_state} ->
          notify_worker(notify, :ok)
          next_state

        {:error, reason, next_state} ->
          handle_deferred_failure(next_state, notify, reason)
      end
    else
      state
    end
  end

  @spec grant_credits(map(), non_neg_integer(), boolean(), timeout()) ::
          {:reply, :ok | {:error, term()}, map()}
  def grant_credits(state, 0, _no_reply, _timeout), do: {:reply, :ok, state}

  def grant_credits(state, credits, no_reply, timeout) do
    conn = state.conn

    case PushConnection.grant_credits(conn, state.subscription_id, credits, no_reply, timeout) do
      :ok -> {:reply, :ok, %{state | active_credits: state.active_credits + credits}}
      {:error, _reason} = error -> {:reply, error, state}
    end
  end

  @spec consume_credits(map(), :active | {:draining, pos_integer()}, non_neg_integer()) :: map()
  def consume_credits(state, :active, count),
    do: %{state | active_credits: max(state.active_credits - count, 0)}

  def consume_credits(state, {:draining, sub_id}, count) do
    remaining = Map.fetch!(state.draining, sub_id) - count

    if remaining <= 0 do
      %{state | draining: Map.delete(state.draining, sub_id)}
      |> start_async_unsubscribe(sub_id, @default_timeout)
    else
      %{state | draining: Map.put(state.draining, sub_id, remaining)}
    end
  end

  @spec handle_draining_terminated(map(), pos_integer()) :: map()
  def handle_draining_terminated(state, sub_id) do
    case Map.pop(state.draining, sub_id) do
      {nil, _draining} ->
        state

      {remaining, draining} ->
        state = %{state | draining: draining}
        transfer = max(remaining, 0)

        state =
          if transfer > 0 and not state.closed,
            do: transfer_credits(state, transfer),
            else: state

        maybe_schedule_pending(state)
    end
  end

  @spec unsubscribe_completed(map(), reference()) :: map()
  def unsubscribe_completed(state, tag) do
    case Map.pop(state.unsubscribing, tag) do
      {nil, _unsubscribing} ->
        state

      {_sub_id, unsubscribing} ->
        %{state | unsubscribing: unsubscribing}
        |> maybe_schedule_pending()
    end
  end

  @spec maybe_schedule_pending(map()) :: map()
  def maybe_schedule_pending(%{pending_resubscribe: nil} = state), do: state
  def maybe_schedule_pending(%{closed: true} = state), do: state

  def maybe_schedule_pending(state) do
    if can_switch_now?(state), do: send(self(), :apply_pending_resubscribe)
    state
  end

  defp apply_or_defer(state, claim, timeout, notify) do
    if can_switch_now?(state) do
      case perform_switch(state, claim, timeout) do
        {:ok, next_state} -> {:reply, :ok, next_state}
        {:error, reason, next_state} -> {:reply, {:error, reason}, next_state}
      end
    else
      reply = if is_nil(notify), do: :ok, else: :deferred
      pending = %{claim: claim, timeout: timeout, notify: notify}
      {:reply, reply, %{state | pending_resubscribe: pending}}
    end
  end

  defp can_switch_now?(state) do
    state.active_credits <= 0 or
      map_size(state.draining) + map_size(state.unsubscribing) < state.max_draining
  end

  defp perform_switch(state, claim, timeout) do
    old_sub_id = state.subscription_id
    new_sub_id = Map.get(state, :next_subscription_id, old_sub_id + 1)
    state = %{state | next_subscription_id: new_sub_id + 1}

    # Open the replacement with 0 credits so in-flight jobs and remaining
    # draining credits never exceed the caller's credit budget.
    case PushConnection.subscribe(state.conn, new_sub_id, 0, state.max_batch, claim, timeout) do
      :ok ->
        next_state = %{
          state
          | subscription_id: new_sub_id,
            active_credits: 0,
            pending_resubscribe: nil,
            deferred_resubscribe_warned: false
        }

        {:ok, retire_old(next_state, old_sub_id, state.active_credits, timeout)}

      {:error, reason} ->
        maybe_cleanup_unknown_subscribe(state, new_sub_id, reason)
        {:error, reason, state}
    end
  end

  defp handle_deferred_failure(state, {worker, tag}, reason) when is_pid(worker) do
    send(worker, {:ferricstore_push_resubscribe, self(), {:error, tag, reason}})
    %{state | pending_resubscribe: nil}
  end

  defp handle_deferred_failure(state, nil, reason) do
    unless Map.get(state, :deferred_resubscribe_warned, false) do
      Logger.warning(
        "ferricstore: deferred push resubscribe failed for #{inspect(state.type)}: " <>
          FailureFormatter.inspect_term(reason)
      )
    end

    %{state | pending_resubscribe: nil, deferred_resubscribe_warned: true}
  end

  defp notify_worker({worker, tag}, :ok) when is_pid(worker),
    do: send(worker, {:ferricstore_push_resubscribe, self(), {:ok, tag}})

  defp notify_worker(_notify, _outcome), do: :ok

  defp maybe_cleanup_unknown_subscribe(state, new_sub_id, reason) do
    if unknown_subscribe_outcome?(reason) and is_pid(state.conn) and Process.alive?(state.conn) do
      PushConnection.unsubscribe_async(
        state.conn,
        new_sub_id,
        self(),
        make_ref(),
        @default_timeout
      )
    end

    :ok
  end

  defp unknown_subscribe_outcome?({:decode_failed, _reason}), do: true
  defp unknown_subscribe_outcome?(reason), do: reason in @unknown_subscribe_reasons

  defp retire_old(state, old_sub_id, old_credits, timeout) when old_credits <= 0 do
    PushConnection.unsubscribe(state.conn, old_sub_id, timeout)
    state
  end

  defp retire_old(state, old_sub_id, old_credits, _timeout),
    do: %{state | draining: Map.put(state.draining, old_sub_id, old_credits)}

  defp start_async_unsubscribe(%{closed: true} = state, _sub_id, _timeout), do: state

  defp start_async_unsubscribe(state, sub_id, timeout) do
    tag = make_ref()
    PushConnection.unsubscribe_async(state.conn, sub_id, self(), tag, timeout)
    %{state | unsubscribing: Map.put(state.unsubscribing, tag, sub_id)}
  end

  defp transfer_credits(state, transfer) do
    sub_id = state.subscription_id

    case PushConnection.grant_credits(state.conn, sub_id, transfer, true, @default_timeout) do
      :ok -> %{state | active_credits: state.active_credits + transfer}
      {:error, _reason} -> state
    end
  end
end
