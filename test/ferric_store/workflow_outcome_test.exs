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
end
