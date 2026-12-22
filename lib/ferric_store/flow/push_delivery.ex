defmodule FerricStore.Flow.PushDelivery do
  @moduledoc false

  # Who gets a pushed batch: the state of FerricStore.Flow.PushSubscription
  # that holds batches nobody has received and callers that wait for one.

  alias FerricStore.Flow.PushOptions
  alias FerricStore.Protocol.FlowPushCodec

  @push_batch_opcode FlowPushCodec.batch_opcode()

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
    held ++ late(conn, state.subscription_id, state.codec)
  end

  defp late(conn, sub_id, codec) do
    receive do
      {:ferricstore_server_frame, ^conn, @push_batch_opcode, {:jobs, ^sub_id, rows}} ->
        case PushOptions.decode_rows(rows, codec) do
          jobs when is_list(jobs) -> jobs ++ late(conn, sub_id, codec)
          {:error, _reason} -> late(conn, sub_id, codec)
        end
    after
      0 -> []
    end
  end
end
