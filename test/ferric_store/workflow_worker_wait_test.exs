defmodule FerricStore.WorkflowWorkerWaitTest do
  @moduledoc """
  With `:block_ms` the server holds a claim until there is work. A worker of several states
  waits for all of them at once, so that no state waits for another one.
  """
  use ExUnit.Case, async: true

  alias FerricStore.Test.{ClientRuntime, FlowStore}
  alias FerricStore.Workflow
  alias FerricStore.Workflow.Worker

  defp start(flows, states, claim_opts) do
    {store, client} = FlowStore.start(self(), flows)
    test = self()

    handlers =
      Map.new(states, fn state ->
        {state,
         fn job ->
           send(test, {:handled, state, job["id"]})
           :complete
         end}
      end)

    start_supervised!(
      {Worker,
       workflow: Workflow.new(client, "order"),
       handlers: handlers,
       poll_interval: 5,
       drain_timeout: 0,
       claim_opts: claim_opts}
    )

    store
  end

  defp claims(store) do
    for claim <- FlowStore.calls(store, :claim_due),
        do: Map.take(claim, ["state", "states", "block_ms"])
  end

  defp eventually(check, tries \\ 200) do
    cond do
      check.() -> :ok
      tries == 0 -> flunk("not in time")
      true -> Process.sleep(5) && eventually(check, tries - 1)
    end
  end

  test "asks for each state first, and then waits for all of them" do
    store = start([{"o-1", "packed"}], ["packed", "paid"], block_ms: 5_000)
    assert_receive {:handled, "packed", "o-1"}
    eventually(fn -> length(claims(store)) >= 5 end)

    each = [%{"state" => "packed"}, %{"state" => "paid"}]
    all = %{"states" => ["packed", "paid"], "block_ms" => 5_000}

    # The first round had work, so it did not wait.
    assert each ++ each ++ [all] == Enum.take(claims(store), 5)
  end

  test "runs the function of the state that the Flow waited in" do
    store = start([], ["packed", "paid"], block_ms: 5_000)
    eventually(fn -> length(claims(store)) >= 3 end)
    for {id, state} <- [{"o-1", "paid"}, {"o-2", "packed"}], do: FlowStore.add(store, id, state)
    assert_receive {:handled, "paid", "o-1"}
    assert_receive {:handled, "packed", "o-2"}
  end

  test "waits in the claim of its only state" do
    store = start([], ["paid"], block_ms: 5_000)
    eventually(fn -> claims(store) != [] end)
    assert hd(claims(store)) == %{"state" => "paid", "block_ms" => 5_000}
  end

  test "does not wait for more pairs of state and partition than a server looks at" do
    partitions = for n <- 1..33, do: "p-#{n}"
    store = start([], ["packed", "paid"], block_ms: 5_000, partition_keys: partitions)
    eventually(fn -> length(claims(store)) >= 6 end)
    assert Enum.uniq(claims(store)) == [%{"state" => "packed"}, %{"state" => "paid"}]
  end

  test "a multi-state :all claim missing run_state releases cleanly and never transitions to :all" do
    test = self()

    {:ok, fake} =
      GenServer.start_link(__MODULE__.MissingRunStateClient, test)
      |> ClientRuntime.wrap()

    handlers = %{
      "packed" => fn _job -> flunk("packed handler should not run without run_state") end,
      "paid" => fn _job -> flunk("paid handler should not run without run_state") end
    }

    start_supervised!(
      {Worker,
       workflow: Workflow.new(fake, "order"),
       handlers: handlers,
       poll_interval: 5,
       drain_timeout: 0,
       claim_opts: [block_ms: 5_000]}
    )

    assert_receive {:claimed_all, "o-missing"}, 2_000
    assert_receive {:released, "o-missing"}, 2_000
    refute_receive {:transitioned, _payload}, 100
  end
end

defmodule FerricStore.WorkflowWorkerWaitTest.MissingRunStateClient do
  use GenServer

  alias FerricStore.Protocol
  alias FerricStore.Test.ClientRuntime

  @claim Protocol.opcode(:flow_claim_due)
  @release Protocol.opcode(:flow_release)
  @transition Protocol.opcode(:flow_transition)

  @impl true
  def init(owner), do: {:ok, %{owner: owner, served?: false}}

  @impl true
  def handle_call({:admitted_submission, gate, request}, from, state) do
    :ok = ClientRuntime.release_submission(gate)
    handle_call(request, from, state)
  end

  def handle_call({:command, opcode, _key, payload, context}, from, state),
    do: handle_call({:request, opcode, payload, context}, from, state)

  def handle_call(
        {:request, @claim, %{"states" => _states}, _context},
        _from,
        %{served?: false} = state
      ) do
    job = %{
      "id" => "o-missing",
      "partition_key" => "p",
      "lease_token" => "lease-1",
      "fencing_token" => 1,
      "state" => "running",
      "payload" => "payload"
    }

    send(state.owner, {:claimed_all, "o-missing"})
    {:reply, {:ok, [job]}, %{state | served?: true}}
  end

  def handle_call({:request, @claim, _payload, _context}, _from, state),
    do: {:reply, {:ok, []}, state}

  def handle_call({:request, @release, payload, _context}, _from, state) do
    send(state.owner, {:released, payload["id"]})
    {:reply, {:ok, "OK"}, state}
  end

  def handle_call({:request, @transition, payload, _context}, _from, state) do
    send(state.owner, {:transitioned, payload})
    {:reply, {:ok, "OK"}, state}
  end

  def handle_call({:request, _other, _payload, _context}, _from, state),
    do: {:reply, {:ok, "OK"}, state}
end
