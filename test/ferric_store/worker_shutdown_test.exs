defmodule FerricStore.WorkerShutdownTest do
  # What both workers do when their supervisor, or the process that started
  # them, ends.
  use ExUnit.Case, async: true

  alias FerricStore.{Queue, Workflow}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Queue.WorkerDrain
  alias FerricStore.Test.FlowStore
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @moduletag timeout: 20_000

  for kind <- [:queue, :workflow] do
    describe "a #{kind} worker that its supervisor stops" do
      @describetag kind: kind

      test "hands back what waits, and lets a running handler finish", context do
        {store, supervisor, worker} = start(context, ~w(a b c))
        assert_receive {:started, "a", handler}
        stopping = Task.async(fn -> Supervisor.stop(supervisor) end)
        assert_receive {:flow, :release_many, "b"}
        assert_receive {:flow, :release_many, "c"}
        assert [%{"reason" => "shutdown"}] = FlowStore.calls(store, :release_many)
        assert Task.yield(stopping, 50) == nil

        send(handler, {:return, done(context)})
        assert Task.await(stopping) == :ok
        refute Process.alive?(worker)
        assert FlowStore.flow(store, "a").state == "completed"
        refute_received {:started, "b", _handler}
      end

      test "stops a handler that takes too long, and hands its Flow back", context do
        {store, supervisor, _worker} = start(context, ~w(a), drain_timeout: 30)
        assert_receive {:started, "a", handler}
        monitor = Process.monitor(handler)
        assert Supervisor.stop(supervisor) == :ok
        assert_receive {:DOWN, ^monitor, :process, ^handler, :shutdown}
        assert FlowStore.flow(store, "a").state == "queued"
      end

      test "stops at once when it has nothing to do", context do
        {_store, supervisor, worker} = start(context, [])
        monitor = Process.monitor(worker)
        asked = System.monotonic_time(:millisecond)
        assert Supervisor.stop(supervisor) == :ok
        assert System.monotonic_time(:millisecond) - asked < 500
        assert_receive {:DOWN, ^monitor, :process, ^worker, :shutdown}
      end

      test "hands back a claim that is answered meanwhile", context do
        {store, client} = FlowStore.start(self(), [{"a", "queued"}])
        FlowStore.hold(store, :claim_due)
        {supervisor, _worker} = supervise(context, client, [])
        assert_receive {:held, :claim_due}
        stopping = Task.async(fn -> Supervisor.stop(supervisor) end)
        Process.sleep(20)
        FlowStore.resume(store)
        assert Task.await(stopping) == :ok
        assert FlowStore.flow(store, "a").state == "queued"
        refute_received {:started, "a", _handler}
      end

      test "has the time that its handlers and its waiting claim may take", context do
        for {opts, shutdown} <- [
              {[], 35_000},
              {[drain_timeout: 1_000], 11_000},
              {[drain_timeout: 1_000, claim_opts: [block_ms: 2_000]], 13_000},
              {[drain_timeout: 1_000, claim_opts: :invalid], 11_000},
              {[drain_timeout: 1_000, claim_opts: nil], 11_000},
              {[drain_timeout: 1_000, claim_opts: %{block_ms: 2_000}], 11_000},
              {[drain_timeout: 1_000, claim_opts: [block_ms: "2000"]], 11_000},
              {[drain_timeout: 1_000, claim_opts: [block_ms: :infinity]], 11_000},
              {[drain_timeout: 1_000, claim_opts: [block_ms: -5_000]], 11_000},
              {[drain_timeout: :infinity], :infinity}
            ] do
          assert module(context).child_spec(opts).shutdown == shutdown
        end

        assert WorkerDrain.child_shutdown(:not_a_list) == :infinity
      end

      test "refuses a time that is none", context do
        Process.flag(:trap_exit, true)
        {_store, client} = FlowStore.start(self(), [])

        for value <- [-1, 1.5, "5"] do
          assert {:error, {:invalid_option, :drain_timeout, ^value}} =
                   module(context).start_link(options(context, client, drain_timeout: value))
        end
      end
    end

    describe "a #{kind} worker without a supervisor" do
      @describetag kind: kind

      @tag capture_log: true
      test "ends with the process that started it", context do
        {store, client} = FlowStore.start(self(), [{"a", "queued"}, {"b", "queued"}])
        options = options(context, client, drain_timeout: 0)

        owner =
          spawn(fn ->
            {:ok, _worker} = module(context).start_link(options)
            receive do: (:end -> exit(:boom))
          end)

        assert_receive {:started, "a", _handler}
        send(owner, :end)
        assert_receive {:flow, :release_many, "a"}
        assert FlowStore.flow(store, "b").state == "queued"
      end

      @tag capture_log: true
      test "ends when a process that it is linked to fails", context do
        Process.flag(:trap_exit, true)
        {_store, client} = FlowStore.start(self(), [])
        {:ok, worker} = module(context).start_link(options(context, client, []))
        Process.exit(worker, :boom)
        assert_receive {:EXIT, ^worker, :boom}
      end
    end
  end

  defp start(context, ids, opts \\ []) do
    {store, client} = FlowStore.start(self(), Enum.map(ids, &{&1, "queued"}))
    {supervisor, worker} = supervise(context, client, opts)
    {store, supervisor, worker}
  end

  defp supervise(context, client, opts) do
    child = {module(context), options(context, client, opts)}
    {:ok, supervisor} = Supervisor.start_link([child], strategy: :one_for_one)
    [{_id, worker, _type, _modules}] = Supervisor.which_children(supervisor)
    {supervisor, worker}
  end

  defp options(%{kind: kind}, client, opts) do
    test = self()

    handler = fn job ->
      send(test, {:started, job["id"], self()})
      receive do: ({:return, outcome} -> outcome)
    end

    source =
      case kind do
        :queue -> [queue: Queue.new(client, "email"), handler: handler]
        :workflow -> [workflow: Workflow.new(client, "order"), handlers: %{"queued" => handler}]
      end

    source ++ [poll_interval: 5] ++ opts
  end

  defp module(%{kind: :queue}), do: QueueWorker
  defp module(%{kind: :workflow}), do: WorkflowWorker

  defp done(%{kind: :queue}), do: :ok
  defp done(%{kind: :workflow}), do: :complete
end
