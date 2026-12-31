defmodule FerricStore.Flow.PushDelivery do
  @moduledoc false

  # Who gets a pushed batch: the state of FerricStore.Flow.PushSubscription
  # that holds batches nobody has received yet and callers waiting for one.

  alias FerricStore.Flow.{PushOptions, PushResubscribe}
  alias FerricStore.Protocol.FlowPushCodec

  @push_batch_opcode FlowPushCodec.batch_opcode()

  @spec deliver_frame(map(), pos_integer(), list()) :: map()
  def deliver_frame(state, sub_id, rows) do
    cond do
      sub_id == state.subscription_id -> decode_and_deliver(state, rows, :active)
      Map.has_key?(state.draining, sub_id) -> decode_and_deliver(state, rows, {:draining, sub_id})
      true -> state
    end
  end

  @spec deliver(map(), [map()]) :: map()
  def deliver(%{waiters: [{_token, from, timer} | rest]} = state, jobs) do
    if timer, do: Process.cancel_timer(timer)
    GenServer.reply(from, {:ok, jobs})
    %{state | waiters: rest}
  end

  def deliver(state, jobs), do: %{state | queue: :queue.in(jobs, state.queue)}

  @spec wait(map(), GenServer.from(), timeout()) :: map()
  def wait(state, from, timeout) do
    token = make_ref()

    timer =
      if timeout != :infinity, do: Process.send_after(self(), {:recv_timeout, token}, timeout)

    %{state | waiters: state.waiters ++ [{token, from, timer}]}
  end

  @spec expire(map(), reference()) :: map()
  def expire(state, token) do
    case Enum.split_with(state.waiters, &(elem(&1, 0) == token)) do
      {[{^token, from, _timer}], waiters} ->
        GenServer.reply(from, {:error, :timeout})
        %{state | waiters: waiters}

      _other ->
        state
    end
  end

  @spec fail(map(), term()) :: map()
  def fail(state, error) do
    Enum.each(state.waiters, fn {_token, from, timer} ->
      if timer, do: Process.cancel_timer(timer)
      GenServer.reply(from, {:error, error})
    end)

    %{
      state
      | closed: true,
        terminal_error: state.terminal_error || error,
        pending_resubscribe: nil,
        waiters: []
    }
  end

  # The jobs of batches nobody received, those included that reached this
  # process while it ended the open subscriptions on `conn`.
  @spec undelivered(map(), pid() | nil) :: [map()]
  def undelivered(state, conn) do
    held = state.queue |> :queue.to_list() |> Enum.concat()

    sub_ids =
      [
        state.subscription_id
        | Map.keys(Map.get(state, :draining, %{})) ++
            Map.values(Map.get(state, :unsubscribing, %{}))
      ]
      |> MapSet.new()

    held ++ late(conn, sub_ids, state.codec)
  end

  defp decode_and_deliver(state, rows, source) do
    case PushOptions.decode_rows(rows, state.codec) do
      {:error, error} ->
        fail(state, error)

      jobs when is_list(jobs) ->
        state
        |> PushResubscribe.consume_credits(source, length(jobs))
        |> deliver(jobs)
        |> PushResubscribe.maybe_schedule_pending()
    end
  end

  defp late(conn, sub_ids, codec) do
    receive do
      {:ferricstore_server_frame, ^conn, @push_batch_opcode, {:jobs, sub_id, rows}} ->
        if MapSet.member?(sub_ids, sub_id) do
          decode_late(rows, codec) ++ late(conn, sub_ids, codec)
        else
          late(conn, sub_ids, codec)
        end
    after
      0 -> []
    end
  end

  defp decode_late(rows, codec) do
    case PushOptions.decode_rows(rows, codec) do
      jobs when is_list(jobs) -> jobs
      {:error, _reason} -> []
    end
  end
end
