defmodule FerricStore.BlockingBudgetTest do
  use ExUnit.Case, async: true

  alias FerricStore.BlockingBudget
  alias FerricStore.Protocol.Opcodes

  test "FETCH_OR_COMPUTE ttl_ms: 0 is not an infinite wait" do
    assert {:extend, 0} =
             BlockingBudget.for_request(Opcodes.fetch_or_compute(), %{
               "key" => "page",
               "ttl_ms" => 0
             })

    assert {:extend, 1_000} =
             BlockingBudget.for_request(Opcodes.fetch_or_compute(), %{
               "key" => "page",
               "ttl_ms" => 1_000
             })

    assert {:extend, 0} =
             BlockingBudget.for_request(Opcodes.command_exec(), %{
               "command" => "FETCH_OR_COMPUTE",
               "args" => ["page", "0"]
             })

    assert {:extend, 1_000} =
             BlockingBudget.for_request(Opcodes.command_exec(), %{
               "command" => "FETCH_OR_COMPUTE",
               "args" => ["page", "1000"]
             })
  end

  test "FLOW.CLAIM_DUE and FLOW.SCHEDULE.FIRE_DUE do not misread positional or value args named block" do
    # Positional type named "block"
    assert {:extend, 0} =
             BlockingBudget.for_request(Opcodes.command_exec(), %{
               "command" => "FLOW.CLAIM_DUE",
               "args" => ["block", "1000"]
             })

    assert {:extend, 0} =
             BlockingBudget.for_request(Opcodes.command_exec(), %{
               "command" => "FLOW.CLAIM_DUE",
               "args" => ["block", "0"]
             })

    # Option value named "block"
    assert {:extend, 0} =
             BlockingBudget.for_request(Opcodes.command_exec(), %{
               "command" => "FLOW.CLAIM_DUE",
               "args" => ["email", "WORKER", "block", "1000"]
             })

    assert {:extend, 0} =
             BlockingBudget.for_request(Opcodes.command_exec(), %{
               "command" => "FLOW.SCHEDULE.FIRE_DUE",
               "args" => ["WORKER", "block", "1000"]
             })

    # Actual BLOCK option after positional type and option values named "block"
    assert {:extend, 250} =
             BlockingBudget.for_request(Opcodes.command_exec(), %{
               "command" => "FLOW.CLAIM_DUE",
               "args" => ["block", "WORKER", "block", "BLOCK", "250"]
             })

    assert :disable_default =
             BlockingBudget.for_request(Opcodes.command_exec(), %{
               "command" => "FLOW.CLAIM_DUE",
               "args" => ["block", "WORKER", "block", "BLOCK", "0"]
             })

    assert {:extend, 250} =
             BlockingBudget.for_request(Opcodes.command_exec(), %{
               "command" => "FLOW.SCHEDULE.FIRE_DUE",
               "args" => ["WORKER", "block", "BLOCK", "250"]
             })
  end
end
