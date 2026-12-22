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

  describe "compact claims over HTTP" do
    setup do
      # Supervised, so that it outlives the worker, which polls until it stops.
      store =
        start_supervised!({Agent, fn -> %{ready: ["job-1", "job-2", "job-3"], done: []} end})

      bypass = Bypass.open()

      Bypass.expect(bypass, "POST", "/v1/commands", fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        [%{"command" => command, "payload" => payload}] = Jason.decode!(body)["commands"]
        {status, envelope} = http_answer(store, command, inspect(payload))
        Plug.Conn.send_resp(conn, status, Jason.encode!(envelope))
      end)

      url = "http://127.0.0.1:#{bypass.port}"
      {:ok, client} = FerricStore.start_link(url: url)
      on_exit(fn -> FerricStore.close(client) end)
      %{queue: Queue.new(client, "http-compact"), url: url, store: store}
    end

    test "a pull worker completes each batch and claims the next", context do
      start_compact_worker(context, mode: :pull)

      for id <- ["job-1", "job-2", "job-3"], do: assert_receive({:handled, ^id}, 2_000)
      assert_eventually(fn -> done(context) == ["job-1", "job-2", "job-3"] end)
      refute_received {:handled, _again}
    end

    test "a completion that fails as a whole is retried", context do
      Agent.update(context.store, &Map.put(&1, :refuse_completions, 2))
      start_compact_worker(context, mode: :pull)

      for id <- ["job-1", "job-2", "job-3"], do: assert_receive({:handled, ^id}, 2_000)
      assert_eventually(fn -> done(context) == ["job-1", "job-2", "job-3"] end)
      assert Agent.get(context.store, & &1.refuse_completions) == 0
      refute_received {:handled, _again}
    end

    test "an auto worker pulls, since push needs the native protocol", context do
      start_compact_worker(context, mode: :auto, target: context.url)

      for id <- ["job-1", "job-2", "job-3"], do: assert_receive({:handled, ^id}, 2_000)
      assert_eventually(fn -> done(context) == ["job-1", "job-2", "job-3"] end)
    end
  end

  test "an auto worker still refuses a target URL no transport serves" do
    Process.flag(:trap_exit, true)

    assert {:error, {:invalid_url_scheme, "ferrik"}} =
             QueueWorker.start_link(
               queue: Queue.new(self(), "bad-target"),
               target: "ferrik://127.0.0.1:1",
               mode: :auto,
               claim_opts: [payload: false, include_record: false],
               handler: fn _job -> :ok end
             )
  end

  defp start_compact_worker(context, opts) do
    test = self()

    start_supervised!(
      {QueueWorker,
       [
         queue: context.queue,
         batch_size: 1,
         poll_interval: 5,
         claim_opts: [payload: false, include_record: false],
         handler: fn job -> send(test, {:handled, job["id"]}) end
       ] ++ opts}
    )
  end

  defp done(context), do: Agent.get(context.store, &Enum.sort(&1.done))

  defp http_answer(store, "FLOW.CLAIM_DUE", _payload) do
    rows =
      Agent.get_and_update(store, fn
        %{ready: [id | rest]} = state -> {[[id, "p", "lease", 1]], %{state | ready: rest}}
        state -> {[], state}
      end)

    {200, http_ok(rows)}
  end

  defp http_answer(store, "FLOW.COMPLETE_MANY", payload) do
    Agent.get_and_update(store, fn
      %{refuse_completions: left} = state when left > 0 ->
        error = %{"code" => "unavailable", "message" => "not now"}
        {{503, %{"error" => error}}, %{state | refuse_completions: left - 1}}

      state ->
        ids = Regex.scan(~r/job-\d/, payload) |> List.flatten()
        {{200, http_ok("OK")}, %{state | done: state.done ++ ids}}
    end)
  end

  defp http_ok(value),
    do: %{
      "encoding" => "ferricstore-json-v1",
      "results" => [%{"status" => "ok", "value" => value}]
    }

  defp assert_eventually(met, left \\ 200) do
    cond do
      met.() -> :ok
      left == 0 -> flunk("the condition never held")
      true -> Process.sleep(10) && assert_eventually(met, left - 1)
    end
  end
end
