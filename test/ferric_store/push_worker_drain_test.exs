defmodule FerricStore.PushWorkerDrainTest do
  # `drain/2` of a push worker, against a server whose pushes the test sends.
  use ExUnit.Case, async: true

  alias FerricStore.{Flow, Protocol, Queue}
  alias FerricStore.Flow.PushSubscription
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Test.NativeServer

  @release_many 0x0262
  @subscribe 0x025D
  @credit 0x025E
  @unsubscribe 0x025F
  @push_batch 0x0260

  setup do
    {:ok, ports} = Agent.start_link(fn -> nil end)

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
          case request do
            %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
              startup

            %{opcode: 0x0007} ->
              NativeServer.topology_payload(Agent.get(ports, & &1))

            %{opcode: @release_many, payload: %{"items" => items}} ->
              Enum.map(items, fn _item -> "OK" end)

            # A batch that was on its way when the subscription ended.
            %{opcode: @unsubscribe, socket: socket} ->
              push(socket, ["late"])
              "OK"

            %{opcode: @credit} ->
              :noreply

            _other ->
              "OK"
          end
        end
      )

    port = NativeServer.port(server)
    Agent.update(ports, fn _missing -> port end)
    {:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:#{port}")
    on_exit(fn -> FerricStore.close(client) end)
    {:ok, client: client, url: "ferric://127.0.0.1:#{port}"}
  end

  test "ends the subscription, then releases every job it was sent but did not start", context do
    worker = start_worker(context)
    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000
    push(socket, ["a", "b"])
    assert_receive {:started, "a", handler}, 2_000
    push(socket, ["c"])
    Process.sleep(20)

    drain = Task.async(fn -> QueueWorker.drain(worker, timeout: 5_000) end)

    assert_receive {:native_server_request, %{opcode: first}}
                   when first in [@unsubscribe, @release_many],
                   2_000

    assert first == @unsubscribe
    assert_receive {:native_server_request, %{opcode: @release_many, payload: payload}}, 2_000
    assert Enum.map(payload["items"], &hd/1) == ["b", "c", "late"]

    send(handler, :return)
    assert Task.await(drain) == {:ok, %{released: 3, timed_out: false}}
    assert_receive {:native_server_request, %{opcode: 0x0210, payload: completed}}, 2_000
    assert [["a" | _lease]] = completed["items"]
    refute_received {:started, _id, _handler}
    assert Process.alive?(worker)
  end

  test "an idle push worker ends its subscription and releases a late batch", context do
    worker = start_worker(context)
    assert_receive {:native_server_request, %{opcode: @subscribe}}, 2_000
    assert QueueWorker.drain(worker) == {:ok, %{released: 1, timed_out: false}}
    assert QueueWorker.drain(worker) == {:ok, %{released: 0, timed_out: false}}
    assert Process.alive?(worker)
    refute_received {:started, _id, _handler}
  end

  test "a push worker that is stopped hands back what it was sent", context do
    worker = start_worker(context)
    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000
    push(socket, ["a", "b"])
    assert_receive {:started, "a", handler}, 2_000
    push(socket, ["c"])
    Process.sleep(20)
    id = worker_id(worker)

    supervisor =
      Process.info(worker, :dictionary) |> elem(1) |> Keyword.fetch!(:"$ancestors") |> hd()

    stopping = Task.async(fn -> Supervisor.terminate_child(supervisor, id) end)
    assert_receive {:native_server_request, %{opcode: @release_many, payload: payload}}, 2_000
    assert Enum.map(payload["items"], &hd/1) == ["b", "c", "late"]
    send(handler, :return)
    assert Task.await(stopping) == :ok
  end

  for {how, stop} <- [supervisor: :stop_supervised, caller: :stop] do
    test "an idle push worker that its #{how} stops releases a late batch", context do
      worker = start_worker(context)
      assert_receive {:native_server_request, %{opcode: @subscribe}}, 2_000

      case unquote(stop) do
        :stop -> :ok = QueueWorker.stop(worker)
        :stop_supervised -> :ok = stop_supervised(worker_id(worker))
      end

      assert_receive {:native_server_request, %{opcode: @release_many, payload: payload}}, 2_000
      assert Enum.map(payload["items"], &hd/1) == ["late"]
    end
  end

  test "a batch that reaches the worker with the drain is released", context do
    for _round <- 1..20 do
      worker = start_worker(context)
      assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000
      push(socket, ["x"])
      {:ok, %{released: released}} = QueueWorker.drain(worker, timeout: 0)
      assert released == 2
      :ok = QueueWorker.stop(worker)
    end
  end

  test "draining a subscription returns what nobody received", context do
    {:ok, subscription} =
      Queue.open_push_subscription(Queue.new(context.client, "email"), context.url)

    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000
    push(socket, ["a", "b"])
    push(socket, ["c"])
    assert {:ok, [_a, _b]} = PushSubscription.recv(subscription, 2_000)
    assert ["c", "late"] == subscription |> PushSubscription.drain() |> Enum.map(& &1["id"])
    refute Process.alive?(subscription)
    assert [] == PushSubscription.drain(subscription)
  end

  test "jobs drained from a subscription with run_state and attributes pass directly to release_many",
       context do
    queue = Queue.new(context.client, "email")

    {:ok, subscription} =
      Queue.open_push_subscription(queue, context.url,
        include_state: true,
        include_attributes: true
      )

    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000
    push_with_state_attrs(socket, ["j1", "j2"])
    Process.sleep(20)

    drained = PushSubscription.drain(subscription)

    assert [
             %{
               "id" => "j1",
               "run_state" => "queued",
               "attributes" => %{"tier" => "gold"}
             },
             %{
               "id" => "j2",
               "run_state" => "queued",
               "attributes" => %{"tier" => "gold"}
             }
             | _late
           ] = drained

    assert is_list(Flow.release_many(context.client, drained, reason: "drain"))
    assert_receive {:native_server_request, %{opcode: @release_many, payload: payload}}, 2_000
    assert [["j1", "p", "lease", 1], ["j2", "p", "lease", 1] | _] = payload["items"]

    assert is_list(Queue.release_many(queue, drained, reason: "drain"))
    assert_receive {:native_server_request, %{opcode: @release_many, payload: payload}}, 2_000
    assert [["j1", "p", "lease", 1], ["j2", "p", "lease", 1] | _] = payload["items"]
  end

  defp start_worker(context) do
    test = self()

    child =
      {QueueWorker,
       queue: Queue.new(context.client, "email"),
       target: context.url,
       mode: :push,
       claim_opts: [payload: false, include_record: false],
       handler: fn job ->
         send(test, {:started, job["id"], self()})
         receive do: (:return -> :ok)
       end}

    id = make_ref()
    worker = start_supervised!(Supervisor.child_spec(child, id: id, restart: :temporary))
    Process.put({:worker_id, worker}, id)
    worker
  end

  defp worker_id(worker), do: Process.get({:worker_id, worker})

  defp push(socket, ids) do
    jobs =
      for id <- ids, into: <<>> do
        <<byte_size(id)::32, id::binary, 1::32, "p", 5::32, "lease", 1::signed-64>>
      end

    send_push_batch(socket, length(ids), jobs)
  end

  defp push_with_state_attrs(socket, ids) do
    attrs = Protocol.encode_value(%{"tier" => "gold"})

    jobs =
      for id <- ids, into: <<>> do
        <<byte_size(id)::32, id::binary, 1::32, "p", 5::32, "lease", 1::signed-64, 6::32,
          "queued", attrs::binary>>
      end

    send_push_batch(socket, length(ids), jobs)
  end

  defp send_push_batch(socket, count, jobs) do
    body = <<0::16, 0x8B, 1::64, 0, count::32, jobs::binary>>

    :ok =
      :gen_tcp.send(
        socket,
        <<"FSNP", 0x81, 0x02, 0::32, @push_batch::16, 0::64, byte_size(body)::32, body::binary>>
      )
  end
end
