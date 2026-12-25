defmodule FerricStore.WorkerRunningLimitTest do
  # Workers of a type whose policy says how many Flows may run at once. The
  # server refuses a claim for more than are free, and hands out none of them.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias FerricStore.{Queue, Workflow}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Test.FlowStore
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @moduletag timeout: 20_000

  for kind <- [:queue, :workflow] do
    test "a #{kind} worker claims what the limit allows, and says nothing when that is none" do
      log =
        capture_log(fn ->
          ids = ~w(a b c d e)
          {store, client} = FlowStore.start(self(), Enum.map(ids, &{&1, "queued"}))
          FlowStore.limit(store, 2)
          start_worker(unquote(kind), client)

          # Another worker holds one of the two places at times.
          for id <- ids, do: assert_receive({:flow, :claimed, ^id}, 1_000)
          assert_eventually(fn -> FlowStore.flow(store, "e").state == "completed" end)

          assert Enum.map(FlowStore.calls(store, :claim_due), & &1["limit"]) |> Enum.take(2) == [
                   16,
                   2
                 ]

          FlowStore.limit(store, 0)
          Process.sleep(30)
        end)

      refute log =~ "limited"
    end

    test "a #{kind} worker takes the one place that is left" do
      {store, client} = FlowStore.start(self(), [{"a", "elsewhere"}, {"b", "queued"}])
      FlowStore.limit(store, 2)
      assert [_job] = FerricStore.Flow.claim_due(client, "t", worker: "w", state: "elsewhere")
      start_worker(unquote(kind), client)
      assert_receive {:flow, :claimed, "b"}, 1_000

      assert Enum.map(FlowStore.calls(store, :claim_due), & &1["limit"]) |> Enum.take(4) == [
               1,
               16,
               2,
               1
             ]
    end
  end

  defp start_worker(:queue, client),
    do:
      start_worker(QueueWorker, queue: Queue.new(client, "limited"), handler: fn _job -> :ok end)

  defp start_worker(:workflow, client) do
    start_worker(WorkflowWorker,
      workflow: Workflow.new(client, "limited"),
      handlers: %{"queued" => fn _job -> :complete end}
    )
  end

  defp start_worker(module, opts) do
    child = {module, opts ++ [poll_interval: 5, drain_timeout: 0]}
    start_supervised!(Supervisor.child_spec(child, restart: :temporary))
  end

  defp assert_eventually(check, tries \\ 200) do
    cond do
      check.() -> :ok
      tries == 0 -> flunk("not in time")
      true -> Process.sleep(5) && assert_eventually(check, tries - 1)
    end
  end
end
