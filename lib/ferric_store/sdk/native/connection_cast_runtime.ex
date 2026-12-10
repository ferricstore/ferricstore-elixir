defmodule FerricStore.SDK.Native.ConnectionCastRuntime do
  @moduledoc false

  alias FerricStore.Protocol

  alias FerricStore.SDK.Native.{
    ConnectionCancellation,
    ConnectionDrain,
    ConnectionInfoRuntime,
    ConnectionPending,
    ConnectionRequest,
    ConnectionTermination
  }

  alias FerricStore.Transport.{SessionPolicy, Socket}

  @spec handle(term(), map()) :: {:noreply, map()} | {:stop, term(), map()}
  def handle(
        {:async_request, delivery, reply_to, tag, opcode, payload, lane_id, timeout, deadline},
        state
      ) do
    target = {delivery, reply_to, tag}

    case ConnectionRequest.submit(state, target, opcode, payload, lane_id, timeout, deadline) do
      {:ok, next_state} ->
        {:noreply, next_state}

      {:error, reason, next_state} ->
        ConnectionPending.reply(target, {:error, reason})
        {:noreply, next_state}
    end
  end

  def handle({:cancel, reply_to, tag}, state) do
    state = ConnectionCancellation.cancel_async_target(state, reply_to, tag)
    {:noreply, ConnectionDrain.maybe_stop(state)}
  end

  def handle({:acknowledge_response, reply_to, tag, delivery_token}, state) do
    message = {:ferricstore_response_delivered, reply_to, tag, delivery_token}
    ConnectionInfoRuntime.handle(message, state)
  end

  def handle(:drain, state), do: {:noreply, ConnectionDrain.begin(state)}

  def handle({:send_no_reply, _opcode, _payload, _lane_id}, %{drain: %{active: true}} = state),
    do: {:noreply, state}

  def handle({:send_no_reply, opcode, payload, lane_id}, state) do
    request_id = SessionPolicy.available_request_id(state.next_request_id, state.pending)
    next_state = %{state | next_request_id: SessionPolicy.next_request_id(request_id)}

    frame =
      Protocol.encode_request_iodata(opcode, request_id, Protocol.payload_or_empty(payload),
        lane_id: lane_id,
        flags: Protocol.flag_no_reply(),
        max_body_bytes: state.max_request_bytes
      )

    case Socket.send(state.transport, state.socket, frame) do
      :ok ->
        {:noreply, next_state}

      {:error, reason} ->
        failure = {:send_failed, reason}

        {:stop, failure, ConnectionRequest.fail_pending(next_state, failure)}
        |> ConnectionTermination.handle()
    end
  end

  def handle({:abort, reason}, state) do
    {:stop, :normal, ConnectionRequest.fail_pending(state, reason)}
    |> ConnectionTermination.handle()
  end
end
