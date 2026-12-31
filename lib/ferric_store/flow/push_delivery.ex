defmodule FerricStore.Flow.PushDelivery do
  @moduledoc false

  # Who gets a pushed batch: the state of FerricStore.Flow.PushSubscription
  # that holds batches nobody has received and callers that wait for one.

  alias FerricStore.Flow.{PushConnection, PushOptions}
  alias FerricStore.Protocol.FlowPushCodec

  @push_batch_opcode FlowPushCodec.batch_opcode()

  @spec resubscribe(map(), keyword(), timeout()) :: {:reply, :ok | {:error, term()}, map()}
  def resubscribe(state, claim_opts, timeout) do
    new_sub_id = state.subscription_id + 1
    old_sub_id = state.subscription_id
    opts = Keyword.put_new(claim_opts, :max_batch, state.max_batch)

    with {:ok, claim} <- PushOptions.build_claim_payload(state.type, opts),
         :ok <-
           PushConnection.subscribe(
             state.conn,
             new_sub_id,
             state.initial_credits,
             state.max_batch,
             claim,
             timeout
           ) do
      PushConnection.unsubscribe(state.conn, old_sub_id, timeout)

      next_state = %{
        state
        | subscription_id: new_sub_id,
          draining_sub_ids: MapSet.put(state.draining_sub_ids, old_sub_id)
      }

      {:reply, :ok, next_state}
    else
      {:error, _reason} = error -> {:reply, error, state}
    end
  end

  @spec grant_credits(map(), non_neg_integer(), boolean(), timeout()) ::
          {:reply, :ok | {:error, term()}, map()}
  def grant_credits(state, credits, no_reply, timeout) do
    skip = min(credits, state.draining_credit_skip)
    grant = credits - skip
    next_state = %{state | draining_credit_skip: state.draining_credit_skip - skip}

    reply =
      if grant > 0,
        do:
          PushConnection.grant_credits(
            state.conn,
            state.subscription_id,
            grant,
            no_reply,
            timeout
          ),
        else: :ok

    {:reply, reply, next_state}
  end

  @spec deliver_frame(map(), pos_integer(), list()) :: map()
  def deliver_frame(state, sub_id, rows) do
    cond do
      sub_id == state.subscription_id -> decode_and_deliver(state, rows, false)
      MapSet.member?(state.draining_sub_ids, sub_id) -> decode_and_deliver(state, rows, true)
      true -> state
    end
  end

  defp decode_and_deliver(state, rows, draining?) do
    case PushOptions.decode_rows(rows, state.codec) do
      {:error, error} ->
        fail(state, error)

      jobs when is_list(jobs) ->
        state =
          if draining?,
            do: %{state | draining_credit_skip: state.draining_credit_skip + length(jobs)},
            else: state

        deliver(state, jobs)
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

    %{state | closed: true, terminal_error: state.terminal_error || error, waiters: []}
  end

  # The jobs of batches nobody received, those included that reached this
  # process while it ended the subscription on `conn`.
  @spec undelivered(map(), pid() | nil) :: [map()]
  def undelivered(state, conn) do
    held = state.queue |> :queue.to_list() |> Enum.concat()
    sub_ids = MapSet.put(Map.get(state, :draining_sub_ids, MapSet.new()), state.subscription_id)
    held ++ late(conn, sub_ids, state.codec)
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
