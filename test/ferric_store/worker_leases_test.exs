defmodule FerricStore.WorkerLeasesTest do
  # What both workers do to keep the leases of their jobs while handlers run.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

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
