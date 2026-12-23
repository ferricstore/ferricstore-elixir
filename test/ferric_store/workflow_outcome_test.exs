defmodule FerricStore.WorkflowOutcomeTest do
  # What a workflow worker sends for each outcome a handler may return.
  use ExUnit.Case, async: true

  alias FerricStore.Test.FlowStore
  alias FerricStore.Workflow
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  for {outcome, command, fields} <- [
        {:complete, :complete, %{}},
        {{:complete, "done"}, :complete, %{"result" => "done"}},
        {{:complete, "done", ttl_ms: 5}, :complete, %{"result" => "done", "ttl_ms" => 5}},
        {{:transition, "next"}, :transition, %{"to_state" => "next"}},
        {{:transition, "next", priority: 2}, :transition,
         %{"to_state" => "next", "priority" => 2}},
        {{:retry, error: "busy"}, :retry, %{"error" => "busy"}},
        {{:release, []}, :release, %{}},
        {{:release, reason: "deploy"}, :release, %{"reason" => "deploy"}},
        {{:fail, :broken}, :fail, %{"error" => ":broken"}},
        {{:fail, "broken", ttl_ms: 5}, :fail, %{"error" => "broken", "ttl_ms" => 5}},
        {:nonsense, :fail, %{"error" => "invalid workflow handler outcome: :nonsense"}}
      ] do
    test "#{inspect(outcome)} is a #{command}" do
      sent = send_outcome(fn _job -> unquote(Macro.escape(outcome)) end, unquote(command))
      fields = unquote(Macro.escape(fields))
      assert Map.take(sent, Map.keys(fields)) == fields

      assert %{"id" => "a", "lease_token" => "lease-1", "fencing_token" => 1} = sent
      assert sent["partition_key"] == "p"
    end
  end

  test "a handler that raises, throws or dies fails its Flow" do
    assert %{"error" => "handler exception: no" <> _} =
             send_outcome(fn _ -> raise "no" end, :fail)

    assert %{"error" => "handler throw: :no"} = send_outcome(fn _ -> throw(:no) end, :fail)

    assert %{"error" => "handler exit: :killed"} =
             send_outcome(fn _ -> Process.exit(self(), :kill) end, :fail)
  end

  describe "refreshed lease and fencing tokens supplied by handler" do
    @refreshed [lease_token: "fresh-lease", fencing_token: 9, partition_key: "p2"]

    for {outcome, command} <- [
          {{:complete, "done", @refreshed}, :complete},
          {{:transition, "next", @refreshed}, :transition},
          {{:retry, [error: "busy"] ++ @refreshed}, :retry},
          {{:release, [reason: "deploy"] ++ @refreshed}, :release},
          {{:fail, "broken", @refreshed}, :fail}
        ] do
      test "override stale initial claim tokens for #{command}" do
        sent =
          send_recorded_outcome(fn _job -> unquote(Macro.escape(outcome)) end, unquote(command))

        assert %{
                 "id" => "a",
                 "lease_token" => "fresh-lease",
                 "fencing_token" => 9,
                 "partition_key" => "p2"
               } = sent
      end
    end
  end

  describe "non-keyword outcome options" do
    for invalid <- [
          {:release, [:bad]},
          {:release, ["deploy"]},
          {:release, "deploy"},
          {:complete, "done", [:bad]},
          {:transition, "next", [:bad]},
          {:advance, "next", [:bad]},
          {:retry, [:bad]},
          {:fail, "broken", [:bad]},
          {:wait_for_children, [], [:bad]}
        ] do
      test "falls through to invalid-outcome handling for #{inspect(invalid)}" do
        expected = "invalid workflow handler outcome: #{inspect(unquote(Macro.escape(invalid)))}"
        sent = send_outcome(fn _job -> unquote(Macro.escape(invalid)) end, :fail)
        assert sent["error"] == expected
      end
    end
  end

  defp send_outcome(handler, command) do
    {store, client} = FlowStore.start(self(), [{"a", "queued"}])

    start_supervised!(
      Supervisor.child_spec(
        {WorkflowWorker,
         workflow: Workflow.new(client, "order"), handlers: %{"queued" => handler}},
        id: make_ref()
      )
    )

    assert_receive {:flow, ^command, "a"}
    store |> FlowStore.calls(command) |> hd()
  end

  defp send_recorded_outcome(handler, command) do
    {store, client} = FlowStore.start(self(), [{"a", "queued"}])

    start_supervised!(
      Supervisor.child_spec(
        {WorkflowWorker,
         workflow: Workflow.new(client, "order"), handlers: %{"queued" => handler}},
        id: make_ref()
      )
    )

    assert_receive {:flow, :claimed, "a"}
    await_call(store, command)
  end

  defp await_call(store, command, left \\ 200) do
    case FlowStore.calls(store, command) do
      [sent | _rest] ->
        sent

      [] when left == 0 ->
        flunk("never recorded #{inspect(command)} call")

      [] ->
        Process.sleep(5)
        await_call(store, command, left - 1)
    end
  end
end
