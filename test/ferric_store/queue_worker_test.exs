defmodule FerricStore.QueueWorkerTest do
  use ExUnit.Case, async: false

  alias FerricStore.Queue
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Test.NativeServer

  @push_subscribe 0x025D
  @push_batch 0x0260

  @tag capture_log: true
  test "a push worker stops when the server ends its subscription" do
    {:ok, port_holder} = Agent.start_link(fn -> nil end)

    startup =
      update_in(
        NativeServer.startup_payload(),
        ["capabilities", "response_codecs", "compact_response_opcodes"],
        &Map.put(&1, "flow_push_batch_v1", [@push_batch])
      )

    {:ok, server} =
      NativeServer.start_link(
        owner: self(),
        response_fun: fn request ->
          case request.opcode do
            opcode when opcode in [0x0001, 0x000C] -> startup
            0x0007 -> NativeServer.topology_payload(Agent.get(port_holder, & &1))
            @push_subscribe -> "OK"
            _other -> "OK"
          end
        end
      )

    port = NativeServer.port(server)
    Agent.update(port_holder, fn _missing -> port end)
    {:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:#{port}")
    on_exit(fn -> FerricStore.close(client) end)

    Process.flag(:trap_exit, true)

    {:ok, worker} =
      QueueWorker.start_link(
        queue: Queue.new(client, "push-close"),
        target: "ferric://127.0.0.1:#{port}",
        mode: :push,
        claim_opts: [payload: false, include_record: false],
        handler: fn _job -> :ok end
      )

    assert_receive {:native_server_request, %{opcode: @push_subscribe}}, 2_000
    GenServer.stop(server)

    assert_receive {:EXIT, ^worker, {:push_closed, _reason}}, 5_000
  end

  test "a push worker needs compact claims, since push batches carry no payload" do
    Process.flag(:trap_exit, true)

    assert {:error, {:invalid_option, :claim_opts, _reason}} =
             QueueWorker.start_link(
               queue: Queue.new(self(), "push-payload"),
               target: "ferric://127.0.0.1:1",
               mode: :push,
               handler: fn _job -> :ok end
             )
  end
end
