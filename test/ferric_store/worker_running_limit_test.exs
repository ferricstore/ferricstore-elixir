defmodule FerricStore.WorkerRunningLimitTest do
  # Workers of a type whose policy says how many Flows may run at once. The
  # server refuses a claim for more than are free, and hands out none of them.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias FerricStore.{Error, Queue, Workflow}
  alias FerricStore.Flow.WorkerClaim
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

  test "WorkerClaim.limited?/1 matches both GOVERNANCE_LIMIT_EXCEEDED and credit exhaustion text" do
    assert WorkerClaim.limited?(%Error{raw: %{"code" => "GOVERNANCE_LIMIT_EXCEEDED"}})
    assert WorkerClaim.limited?(%Error{raw: "ERR GOVERNANCE_LIMIT_EXCEEDED: flow-running:email"})

    assert WorkerClaim.limited?(%Error{
             raw: "Governance credits exhausted for flow-running:email"
           })

    assert WorkerClaim.limited?(%Error{
             raw: %FerricStore.HTTP.Error{error_code: "GOVERNANCE_LIMIT_EXCEEDED"}
           })

    refute WorkerClaim.limited?(%Error{raw: "ERR stale flow lease"})
  end

  for refusal <- [
        "Governance credits exhausted for flow-running:limited",
        "ERR GOVERNANCE_LIMIT_EXCEEDED: flow-running:limited"
      ] do
    test "compact-claim queue worker recovers from fused running-limit refusal (#{refusal})" do
      log =
        capture_log(fn ->
          ids = ~w(a b c d)
          {store, client} = FlowStore.start(self(), Enum.map(ids, &{&1, "queued"}))
          FlowStore.limit(store, 2)
          FlowStore.fused_claim_error(store, unquote(refusal))

          start_worker(QueueWorker,
            queue: Queue.new(client, "limited"),
            handler: fn _job -> :ok end,
            claim_opts: [payload: false, include_record: false]
          )

          for id <- ids, do: assert_receive({:flow, :claimed, ^id}, 2_000)

          assert_eventually(fn ->
            Enum.all?(ids, &(FlowStore.flow(store, &1).state == "completed"))
          end)

          assert FlowStore.calls(store, :complete_and_claim) != []
          stop_supervised!(QueueWorker)
        end)

      refute log =~ ~s(the claims from "limited")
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
