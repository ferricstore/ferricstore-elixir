defmodule FerricStore.WorkflowCrashedStateTest do
  # A claim for one state also brings Flows whose lease ran out in another one.
  use ExUnit.Case, async: true

  alias FerricStore.Test.FlowStore
  alias FerricStore.Workflow
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  test "a crashed Flow goes to the handler of the state it was in" do
    {store, client} = FlowStore.start(self(), [{"order-1", {:crashed, "ship"}}])
    start_worker(client, ["charge", "ship"])

    assert_receive {:handled, handler}
    assert handler == "ship"
    assert_receive {:flow, :complete, "order-1"}
    assert FlowStore.calls(store, :transition) == []
  end

  test "it goes back to a state that the worker does not do, and other work goes on" do
    {store, client} =
      FlowStore.start(self(), [{"order-1", {:crashed, "charge"}}, {"order-2", "ship"}])

    start_worker(client, ["ship"])

    assert_receive {:flow, :transition, "order-1"}
    assert_receive {:flow, :complete, "order-2"}
    assert_received {:handled, "ship"}
    refute_received {:handled, _}

    assert [%{"to_state" => "charge", "from_state" => "running", "lease_token" => "lease-2"}] =
             FlowStore.calls(store, :transition)

    assert %{state: "charge"} = FlowStore.flow(store, "order-1")
  end

  test "a claim of small jobs asks for their state too" do
    {store, client} = FlowStore.start(self(), [{"order-1", "ship"}])
    start_worker(client, ["ship"], claim_opts: [include_record: false])

    assert_receive {:flow, :complete, "order-1"}
    assert %{"return" => "JOBS_COMPACT_STATE" <> _} = hd(FlowStore.calls(store, :claim_due))
  end

  defp start_worker(client, states, opts \\ []) do
    test = self()

    handlers =
      Map.new(states, fn state ->
        {state,
         fn _job ->
           send(test, {:handled, state})
           :complete
         end}
      end)

    start_supervised!(
      {WorkflowWorker, [workflow: Workflow.new(client, "order"), handlers: handlers] ++ opts}
    )
  end
end
