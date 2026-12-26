defmodule FerricStore.WorkerLeasesTest do
  # What both workers do to keep the leases of their jobs while handlers run.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias FerricStore.Flow.LeaseKeeper
  alias FerricStore.HTTP.Envelope
  alias FerricStore.{Queue, Workflow}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Test.FlowStore
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @moduletag timeout: 20_000

  for kind <- [:queue, :workflow] do
    describe "#{kind} worker" do
      @describetag kind: kind

      test "extends the leases of its running and its waiting jobs", context do
        {store, _worker} = start(context, ~w(a b), lease_ms: 60)
        assert_receive {:started, "a", handler}
        Process.sleep(150)
        send(handler, {:return, done(context)})
        assert_receive {:started, "b", handler}

        assert [first | _more] = extensions = FlowStore.calls(store, :extend_lease)
        assert Enum.count(extensions, &(&1["id"] == "a")) >= 3
        assert Enum.count(extensions, &(&1["id"] == "b")) >= 3
        assert first["lease_ms"] == 60
        assert first["partition_key"] == "p"
        assert first["lease_token"] == "lease-1"

        send(handler, {:return, done(context)})
        assert_eventually(fn -> FlowStore.flow(store, "b").state == "completed" end)
        # One that was on its way may still arrive.
        Process.sleep(30)
        settled = length(FlowStore.calls(store, :extend_lease))
        Process.sleep(100)
        assert length(FlowStore.calls(store, :extend_lease)) == settled
      end

      test "takes the lease from the options of its claims", context do
        {store, _worker} = start(context, ~w(a), claim_opts: [lease_ms: 45])
        assert_receive {:started, "a", _handler}
        assert_eventually(fn -> FlowStore.calls(store, :extend_lease) != [] end)
        assert hd(FlowStore.calls(store, :extend_lease))["lease_ms"] == 45
      end

      test "lets them run out when it is told to", context do
        {store, _worker} = start(context, ~w(a), lease_ms: 30, lease_renewal: false)
        assert_receive {:started, "a", _handler}
        Process.sleep(80)
        assert FlowStore.calls(store, :extend_lease) == []
      end

      test "does not start a job whose lease is lost, and goes on with the others", context do
        log =
          capture_log(fn ->
            {store, _worker} = start(context, ~w(a b c), lease_ms: 30)
            assert_receive {:started, "a", handler}
            FlowStore.steal(store, "b")
            Process.sleep(100)
            send(handler, {:return, done(context)})
            assert_receive {:started, "c", _handler}
            refute_received {:started, "b", _handler}
          end)

        assert log =~ ~s(lost the lease of "b")
      end

      test "asks again after a failure that is not a refusal", context do
        {store, _worker} = start(context, ~w(a b), lease_ms: 30)
        assert_receive {:started, "a", handler}
        FlowStore.refuse(store, :extend_lease, :timeout)
        Process.sleep(100)
        assert length(FlowStore.calls(store, :extend_lease)) >= 4
        send(handler, {:return, done(context)})
        assert_receive {:started, "b", _handler}
      end
    end
  end

  test "a Flow that its handler moved on is held with its new lease" do
    context = %{kind: :workflow}
    {store, client} = FlowStore.start(self(), [{"a", "queued"}])
    workflow = Workflow.new(client, "order", lease_ms: 30)
    test = self()

    handler = fn job ->
      job = Workflow.advance(workflow, job, to_state: "packed")
      send(test, {:advanced, job["lease_token"]})
      wait(job)
      Workflow.complete(workflow, job["id"], job |> settle_opts())
    end

    log =
      capture_log(fn ->
        start_worker(context, client, [handlers: %{"queued" => handler}], lease_ms: 30)
        assert_receive {:advanced, "lease-2"}
        Process.sleep(100)
        tokens = for call <- FlowStore.calls(store, :extend_lease), do: call["lease_token"]
        assert Enum.count(tokens, &(&1 == "lease-2")) >= 2
        assert FlowStore.flow(store, "a").state == "running"
      end)

    refute log =~ "lost the lease"
  end

  test "a step that leases its Flow for less time than the worker is extended in that time" do
    context = %{kind: :workflow}
    {store, client} = FlowStore.start(self(), [{"a", "queued"}])
    workflow = Workflow.new(client, "order", lease_ms: 60)
    test = self()

    handler = fn job ->
      run = fn ->
        send(test, {:in_step, self()})
        wait(job)
      end

      {job, "charged"} =
        Workflow.step(workflow, job, name: "charge", to_state: "packed", run: run)

      send(test, {:after_step, self()})
      wait(job)
    end

    # On its own the worker would extend it after ten seconds.
    opts = [handlers: %{"queued" => handler}, claim_opts: [lease_ms: 30_000]]
    start_worker(context, client, opts, lease_ms: 60)

    extended = fn ->
      for %{"lease_ms" => 30_000} = call <- FlowStore.calls(store, :extend_lease), do: call
    end

    assert_receive {:in_step, handler}
    assert_eventually(fn -> extended.() != [] end, 60)
    assert %{"lease_token" => "lease-1"} = List.last(extended.())

    send(handler, {:return, "charged"})
    assert_receive {:after_step, handler}
    assert_eventually(fn -> List.last(extended.())["lease_token"] == "lease-2" end, 60)
    send(handler, {:return, :complete})
  end

  test "run_once extends the leases of its jobs" do
    {store, client} = FlowStore.start(self(), [{"a", "queued"}, {"b", "queued"}])
    queue = Queue.new(client, "email", lease_ms: 45)

    assert ["OK", "OK"] =
             Queue.run_once(queue, fn _job -> Process.sleep(60) end, limit: 2, max_concurrency: 1)

    ids = for call <- FlowStore.calls(store, :extend_lease), do: call["id"]
    assert "a" in ids and "b" in ids
  end

  test "extends leases through FlowRouting when partition_key is nil or explicit" do
    {store, client} =
      FlowStore.start(self(), [{"unpart", "queued", nil}, {"part", "queued", "p"}])

    queue = Queue.new(client, "email", lease_ms: 45)

    assert ["OK", "OK"] =
             Queue.run_once(queue, fn _job -> Process.sleep(60) end, limit: 2, max_concurrency: 1)

    extensions = FlowStore.calls(store, :extend_lease)
    unpart_calls = Enum.filter(extensions, &(&1["id"] == "unpart"))
    part_calls = Enum.filter(extensions, &(&1["id"] == "part"))

    assert unpart_calls != []
    assert part_calls != []
    refute Map.has_key?(hd(unpart_calls), "partition_key")
    assert hd(part_calls)["partition_key"] == "p"
  end

  test "retries at the step's shortened interval after a transient renewal failure" do
    context = %{kind: :workflow}
    {store, client} = FlowStore.start(self(), [{"a", "queued"}])
    workflow = Workflow.new(client, "order", lease_ms: 90)
    test = self()

    handler = fn job ->
      run = fn ->
        send(test, {:in_step, self()})
        wait(job)
      end

      {job, "charged"} =
        Workflow.step(workflow, job, name: "charge", to_state: "packed", run: run)

      FlowStore.refuse_once(store, :extend_lease, :timeout)
      send(test, {:after_step, self()})
      wait(job)
    end

    # Without per-job interval tracking, a transient failure falls back to 10_000 ms.
    opts = [handlers: %{"queued" => handler}, claim_opts: [lease_ms: 30_000]]
    start_worker(context, client, opts, lease_ms: 90)

    assert_receive {:in_step, handler}
    send(handler, {:return, "charged"})
    assert_receive {:after_step, handler}

    assert_eventually(
      fn ->
        FlowStore.calls(store, :extend_lease)
        |> Enum.count(&(&1["lease_token"] == "lease-2")) >= 2
      end,
      100
    )

    send(handler, {:return, :complete})
  end

  test "LeaseKeeper renews 16 held jobs on a single turn against a concurrency-1 HTTP/1.1 client" do
    state = start_supervised!({Agent, fn -> %{extended: []} end})
    bypass = Bypass.open()

    Bypass.expect(bypass, "POST", "/v1/commands", fn conn ->
      {:ok, body, conn} = Plug.Conn.read_body(conn)

      {:ok, %{"commands" => [%{"command" => "FLOW.EXTEND_LEASE", "payload" => payload}]}} =
        Envelope.decode(body)

      Process.sleep(5)
      Agent.update(state, fn acc -> %{acc | extended: [payload["id"] | acc.extended]} end)

      resp = %{
        "encoding" => "ferricstore-json-v1",
        "results" => [%{"status" => "ok", "value" => "OK"}]
      }

      Plug.Conn.send_resp(conn, 200, Jason.encode!(resp))
    end)

    {:ok, client} = FerricStore.start_link(url: "http://127.0.0.1:#{bypass.port}")
    on_exit(fn -> FerricStore.close(client) end)

    jobs =
      for i <- 1..16 do
        %{
          "id" => "job-#{i}",
          "partition_key" => nil,
          "lease_token" => "lease-1",
          "fencing_token" => 1
        }
      end

    # First turn fires at 200ms (600 / 3); second turn would not fire until 400ms.
    # On a concurrency-1 client, a 16-way burst drops 15 jobs to :client_backpressure;
    # serialized renewal completes all 16 cleanly on the very first turn.
    leases = LeaseKeeper.hold(jobs, client, 600)

    assert_eventually(
      fn -> state |> Agent.get(& &1.extended) |> Enum.uniq() |> length() == 16 end,
      100
    )

    assert state |> Agent.get(& &1.extended) |> Enum.uniq() |> length() == 16
    LeaseKeeper.release(leases)
  end

  for kind <- [:queue, :workflow] do
    test "HTTP/1.1 #{kind} worker with batch_size: 16 renews all 16 leases without backpressure" do
      jobs = for i <- 1..16, do: "job-#{i}"

      state =
        start_supervised!(
          {Agent, fn -> %{ready: jobs, extended: MapSet.new(), backpressure: 0} end}
        )

      bypass = Bypass.open()

      Bypass.expect(bypass, "POST", "/v1/commands", fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)

        {:ok, %{"commands" => [%{"command" => command, "payload" => payload}]}} =
          Envelope.decode(body)

        resp = http_lease_answer(state, command, payload)
        conn = Plug.Conn.send_resp(conn, 200, Jason.encode!(resp))

        if command == "FLOW.EXTEND_LEASE" do
          Agent.update(state, fn acc ->
            %{acc | extended: MapSet.put(acc.extended, payload["id"])}
          end)
        end

        conn
      end)

      {:ok, client} = FerricStore.start_link(url: "http://127.0.0.1:#{bypass.port}")
      on_exit(fn -> FerricStore.close(client) end)

      test = self()

      handler = fn job ->
        send(test, {:started, job["id"], self()})
        wait(job)
      end

      work =
        if unquote(kind) == :queue,
          do: [handler: handler],
          else: [handlers: %{"queued" => handler}]

      log =
        capture_log(fn ->
          worker =
            start_worker(
              %{kind: unquote(kind)},
              client,
              work ++ [batch_size: 16, concurrency: 1],
              lease_ms: 600
            )

          assert_receive {:started, "job-1", first_handler}, 2_000

          assert_eventually(
            fn -> MapSet.size(Agent.get(state, & &1.extended)) == 16 end,
            300
          )

          # Let the last HTTP response finish returning to LeaseKeeper before settling.
          Process.sleep(20)
          send(first_handler, {:return, done(%{kind: unquote(kind)})})
          assert_receive {:started, "job-2", _second_handler}, 2_000
          stop_supervised!(if(unquote(kind) == :queue, do: QueueWorker, else: WorkflowWorker))
          refute Process.alive?(worker)
        end)

      refute log =~ "client_backpressure"
      refute log =~ "lost the lease"
    end
  end

  defp http_lease_answer(state, "FLOW.CLAIM_DUE", _payload) do
    claimed =
      Agent.get_and_update(state, fn
        %{ready: []} = acc ->
          {[], acc}

        %{ready: ready} = acc ->
          records =
            Enum.map(ready, fn id ->
              %{
                "id" => id,
                "partition_key" => nil,
                "lease_token" => "lease-1",
                "fencing_token" => 1,
                "state" => "running",
                "run_state" => "queued",
                "payload" => "payload"
              }
            end)

          {records, %{acc | ready: []}}
      end)

    %{
      "encoding" => "ferricstore-json-v1",
      "results" => [%{"status" => "ok", "value" => claimed}]
    }
  end

  defp http_lease_answer(_state, "FLOW.EXTEND_LEASE", _payload) do
    # Small sleep widens any overlap so a concurrency-1 burst would hit :client_backpressure.
    Process.sleep(2)

    %{
      "encoding" => "ferricstore-json-v1",
      "results" => [%{"status" => "ok", "value" => "OK"}]
    }
  end

  defp http_lease_answer(_state, "FLOW.RELEASE_MANY", %{"items" => items}) do
    %{
      "encoding" => "ferricstore-json-v1",
      "results" => [%{"status" => "ok", "value" => List.duplicate("OK", length(items))}]
    }
  end

  defp http_lease_answer(_state, _command, _payload) do
    %{
      "encoding" => "ferricstore-json-v1",
      "results" => [%{"status" => "ok", "value" => "OK"}]
    }
  end

  defp settle_opts(job) do
    [
      partition_key: job["partition_key"],
      lease_token: job["lease_token"],
      fencing_token: job["fencing_token"]
    ]
  end

  defp start(context, ids, opts) do
    {store, client} = FlowStore.start(self(), Enum.map(ids, &{&1, "queued"}))
    test = self()

    handler = fn job ->
      send(test, {:started, job["id"], self()})
      wait(job)
    end

    {lease, opts} = Keyword.split(opts, [:lease_ms])

    work =
      if context.kind == :queue, do: [handler: handler], else: [handlers: %{"queued" => handler}]

    {store, start_worker(context, client, work ++ opts, lease)}
  end

  defp start_worker(%{kind: kind}, client, opts, lease) do
    {module, source} =
      case kind do
        :queue -> {QueueWorker, [queue: Queue.new(client, "email", lease)]}
        :workflow -> {WorkflowWorker, [workflow: Workflow.new(client, "order", lease)]}
      end

    # No handler is waited for when a test ends.
    child = {module, source ++ [poll_interval: 5, drain_timeout: 0] ++ opts}
    start_supervised!(Supervisor.child_spec(child, restart: :temporary))
  end

  defp done(%{kind: :queue}), do: :ok
  defp done(%{kind: :workflow}), do: :complete

  defp wait(_job) do
    receive do
      {:return, outcome} -> outcome
    end
  end

  defp assert_eventually(check, tries \\ 200) do
    cond do
      check.() -> :ok
      tries == 0 -> flunk("not in time")
      true -> Process.sleep(5) && assert_eventually(check, tries - 1)
    end
  end
end
