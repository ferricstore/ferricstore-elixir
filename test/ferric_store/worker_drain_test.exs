defmodule FerricStore.WorkerDrainTest do
  # `drain/2` of both workers, against Flows held in memory.
  use ExUnit.Case, async: true

  alias FerricStore.{Queue, Workflow}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Test.FlowStore
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @moduletag timeout: 20_000

  for kind <- [:queue, :workflow] do
    describe "#{kind} worker" do
      @describetag kind: kind

      test "releases what has not started at once and lets a running handler finish", context do
        {store, worker} = start(context, ~w(a b c))
        assert_receive {:started, "a", handler}
        drain = drain(context, worker, timeout: 5_000, reason: "deploy")

        assert_receive {:flow, :release_many, "b"}
        assert_receive {:flow, :release_many, "c"}
        assert Task.yield(drain, 50) == nil

        send(handler, {:return, done(context)})
        assert Task.await(drain) == {:ok, %{released: 2, timed_out: false}}
        assert FlowStore.flow(store, "a").state == "completed"

        assert [%{"reason" => "deploy", "independent" => true}] =
                 FlowStore.calls(store, :release_many)
      end

      test "claims nothing after a drain, and drains again to no effect", context do
        {store, worker} = start(context, ~w(a b))
        assert_receive {:started, "a", handler}
        drain = drain(context, worker, timeout: 5_000)
        assert_receive {:flow, :release_many, "b"}
        send(handler, {:return, done(context)})
        assert {:ok, %{released: 1}} = Task.await(drain)

        claims = length(FlowStore.calls(store, :claim_due))
        Process.sleep(50)
        assert length(FlowStore.calls(store, :claim_due)) == claims
        assert Process.alive?(worker)
        assert worker_module(context).drain(worker) == {:ok, %{released: 0, timed_out: false}}
        refute_received {:started, "b", _handler}
      end

      test "stops a handler at the timeout and releases its Flow after it", context do
        {store, worker} = start(context, ~w(a b))
        assert_receive {:started, "a", handler}
        monitor = Process.monitor(handler)

        assert {:ok, %{released: 2, timed_out: true}} =
                 worker_module(context).drain(worker, timeout: 30)

        assert_receive {:DOWN, ^monitor, :process, ^handler, :shutdown}
        assert %{state: "queued", fence: 2} = FlowStore.flow(store, "a")
      end

      test "a handler that traps exits may clean up before its Flow is released", context do
        test = self()

        {_store, worker} =
          start(context, ~w(a), fn job ->
            Process.flag(:trap_exit, true)
            send(test, {:started, job["id"], self()})

            receive do
              {:EXIT, _worker, :shutdown} ->
                Process.sleep(50)
                send(test, :cleaned)
            end

            done(context)
          end)

        assert_receive {:started, "a", _handler}
        started = System.monotonic_time(:millisecond)

        assert {:ok, %{released: 1, timed_out: true}} =
                 worker_module(context).drain(worker, timeout: 0)

        assert System.monotonic_time(:millisecond) - started < 2_000

        # Both are messages to this process, so their order is the order of the acts.
        assert {:messages, messages} = Process.info(self(), :messages)
        cleaned = Enum.find_index(messages, &(&1 == :cleaned))
        released = Enum.find_index(messages, &(&1 == {:flow, :release_many, "a"}))
        assert cleaned < released
      end

      test "releases a claim answered after the drain began", context do
        {store, client} = FlowStore.start(self(), flows(~w(a b)))
        FlowStore.hold(store, :claim_due)
        worker = start_worker(context, client)
        assert_receive {:held, :claim_due}
        drain = drain(context, worker, timeout: 5_000)
        Process.sleep(20)
        FlowStore.resume(store)

        assert Task.await(drain) == {:ok, %{released: 2, timed_out: false}}
        refute_received {:started, _id, _handler}
      end

      test "an idle worker answers at once", context do
        {_store, worker} = start(context, [])
        assert worker_module(context).drain(worker) == {:ok, %{released: 0, timed_out: false}}
      end

      test "does not count a Flow whose lease is gone", context do
        {store, worker} = start(context, ~w(a b c))
        assert_receive {:started, "a", _handler}
        FlowStore.steal(store, "a")
        FlowStore.steal(store, "b")

        assert worker_module(context).drain(worker, timeout: 0) ==
                 {:ok, %{released: 1, timed_out: true}}
      end

      test "returns the server's refusal after the running handlers are done", context do
        {store, worker} = start(context, ~w(a b))
        assert_receive {:started, "a", handler}
        FlowStore.refuse(store, :release_many, {:error, "ERR unknown command"})
        drain = drain(context, worker, timeout: 5_000)
        assert Task.yield(drain, 50) == nil
        send(handler, {:return, done(context)})

        assert {:error, %FerricStore.Error{message: message}} = Task.await(drain)
        assert message =~ "unknown command"
        assert FlowStore.flow(store, "a").state == "completed"
      end

      test "a handler releases its Flow by its outcome", context do
        {store, _worker} =
          start(context, ~w(a), fn _job -> {:release, reason: "wrong model", run_at_ms: 9} end)

        assert_receive {:flow, :release, "a"}

        assert [%{"reason" => "wrong model", "run_at_ms" => 9} | _again] =
                 FlowStore.calls(store, :release)

        refute_received {:flow, :complete_many, "a"}
      end

      test "refuses options it cannot keep", context do
        {_store, worker} = start(context, [])

        for {name, value} <-
              [timeout: -1, timeout: 1.5, reason: "", reason: :deploy] ++
                [reason: String.duplicate("r", 65)] do
          assert {:error, {:invalid_option, ^name, ^value}} =
                   worker_module(context).drain(worker, [{name, value}])
        end
      end

      test "tells of a worker that is gone", context do
        {_store, worker} = start(context, [])
        :ok = worker_module(context).stop(worker)
        assert {:error, {:worker_down, :noproc}} = worker_module(context).drain(worker)
      end

      test "refuses a concurrency no batch can run with", context do
        Process.flag(:trap_exit, true)
        {_store, client} = FlowStore.start(self(), [])

        for value <- [0, -1, "2"] do
          assert {:error, {:invalid_option, :concurrency, ^value}} =
                   worker_module(context).start_link(
                     options(context, client, &wait/1, concurrency: value)
                   )
        end
      end

      test "settles every Flow once when the drain comes at any moment", context do
        for delay <- 0..15 do
          ids = for i <- 1..12, do: "#{delay}-#{i}"
          {store, client} = FlowStore.start(self(), flows(ids))

          worker =
            start_worker(context, client, fn _job -> Process.sleep(1) && done(context) end,
              concurrency: 3,
              batch_size: 5
            )

          Process.sleep(delay)
          assert {:ok, %{released: released}} = worker_module(context).drain(worker, timeout: 1)
          states = Enum.frequencies_by(ids, &FlowStore.flow(store, &1).state)
          assert Map.keys(states) -- ["completed", "queued"] == []
          assert released <= Map.get(states, "queued", 0)
          :ok = worker_module(context).stop(worker)
        end
      end
    end
  end

  test "a workflow worker leaves its other states alone once drained" do
    test = self()
    {store, client} = FlowStore.start(self(), [{"a", "first"}, {"b", "second"}])

    handler = fn job -> send(test, {:started, job["id"], self()}) && wait(job) end

    worker =
      start_supervised!(
        {WorkflowWorker,
         workflow: Workflow.new(client, "order"),
         poll_interval: 5,
         handlers: %{"first" => handler, "second" => handler}}
      )

    assert_receive {:started, "a", _handler}
    assert {:ok, %{released: 1, timed_out: true}} = WorkflowWorker.drain(worker, timeout: 0)
    refute_received {:flow, :claimed, "b"}
    assert FlowStore.flow(store, "b").fence == 0
  end

  test "a workflow outcome that is being applied at the timeout is let finish" do
    {store, client} = FlowStore.start(self(), flows(~w(a)))
    FlowStore.hold(store, :complete)

    worker = start_worker(%{kind: :workflow}, client, fn _job -> :complete end)
    assert_receive {:held, :complete}
    drain = Task.async(fn -> WorkflowWorker.drain(worker, timeout: 0) end)
    assert Task.yield(drain, 50) == nil
    FlowStore.resume(store)
    assert Task.await(drain) == {:ok, %{released: 0, timed_out: false}}
    assert FlowStore.flow(store, "a").state == "completed"
  end

  test "a queue worker's failed completion is reported and sent again when it stops" do
    {store, client} = FlowStore.start(self(), flows(~w(a)))
    FlowStore.refuse(store, :complete_many, {:error, "ERR not now"})
    test = self()

    worker =
      start_worker(%{kind: :queue}, client, fn job ->
        send(test, {:started, job["id"], self()})
        wait(job)
      end)

    assert_receive {:started, "a", handler}
    drain = Task.async(fn -> QueueWorker.drain(worker, timeout: 5_000) end)
    Process.sleep(20)
    send(handler, {:return, :ok})
    assert {:error, %FerricStore.Error{}} = Task.await(drain)
    sent = length(FlowStore.calls(store, :complete_many))
    :ok = QueueWorker.stop(worker)
    assert length(FlowStore.calls(store, :complete_many)) == sent + 1
  end

  test "run_once releases a job by its handler's outcome" do
    {store, client} = FlowStore.start(self(), flows(~w(a b)))
    Queue.run_once(Queue.new(client, "email"), fn _job -> {:release, reason: "later"} end)
    assert_received {:flow, :release, "a"}
    assert [%{"reason" => "later"}] = FlowStore.calls(store, :release)
    assert %{state: "queued", fence: 2} = FlowStore.flow(store, "a")
  end

  defp start(context, ids, handler \\ nil) do
    test = self()
    {store, client} = FlowStore.start(self(), flows(ids))

    handler =
      handler ||
        fn job ->
          send(test, {:started, job["id"], self()})
          wait(job)
        end

    {store, start_worker(context, client, handler)}
  end

  defp start_worker(context, client, handler \\ &wait/1, opts \\ []) do
    id = System.unique_integer()
    child = {worker_module(context), options(context, client, handler, opts)}
    start_supervised!(Supervisor.child_spec(child, id: id, restart: :temporary))
  end

  defp options(%{kind: :queue}, client, handler, opts),
    do:
      Keyword.merge([queue: Queue.new(client, "email"), handler: handler, poll_interval: 5], opts)

  defp options(%{kind: :workflow}, client, handler, opts) do
    Keyword.merge(
      [
        workflow: Workflow.new(client, "order"),
        handlers: %{"queued" => handler},
        poll_interval: 5
      ],
      opts
    )
  end

  defp worker_module(%{kind: :queue}), do: QueueWorker
  defp worker_module(%{kind: :workflow}), do: WorkflowWorker

  defp done(%{kind: :queue}), do: :ok
  defp done(%{kind: :workflow}), do: :complete

  defp drain(context, worker, opts),
    do: Task.async(fn -> worker_module(context).drain(worker, opts) end)

  defp wait(_job) do
    receive do
      {:return, outcome} -> outcome
    end
  end

  defp flows(ids), do: Enum.map(ids, &{&1, "queued"})
end
