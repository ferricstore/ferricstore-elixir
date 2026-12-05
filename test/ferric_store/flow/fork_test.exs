defmodule FerricStore.Flow.ForkTest do
  use ExUnit.Case, async: true

  alias FerricStore.Flow.{Fork, Options, Payload}
  alias FerricStore.Protocol

  test "fork opcodes follow the server's native table" do
    assert Protocol.opcode(:flow_fork) == 0x0259
    assert Protocol.opcode(:flow_fork_get) == 0x025A
    assert Protocol.opcode(:flow_fork_cancel) == 0x025B
  end

  test "a fork payload carries the event, group, arm and options" do
    assert Fork.fork_payload("page-1270",
             to_event: "1764885720000-42",
             group: "bench-lettering",
             arm: "a",
             count: 5,
             partition_key: "realm-7",
             expected_version: 47,
             ttl_ms: 604_800_000,
             attributes: %{"code" => "v41"}
           ) == %{
             "id" => "page-1270",
             "to_event" => "1764885720000-42",
             "group" => "bench-lettering",
             "arm" => "a",
             "count" => 5,
             "partition_key" => "realm-7",
             "expected_version" => 47,
             "ttl_ms" => 604_800_000,
             "attributes" => %{"code" => "v41"}
           }
  end

  test "fork options require the event, group and arm" do
    assert :ok = Options.validate(:fork, to_event: "1-2", group: "g", arm: "a", count: 2)

    assert {:error, {:missing_flow_options, :fork, [:arm, :group]}} =
             Options.validate(:fork, to_event: "1-2")

    assert {:error, {:unsupported_flow_options, :fork, [:payload]}} =
             Options.validate(:fork, to_event: "1-2", group: "g", arm: "a", payload: "x")
  end

  test "a claim names a fork arm with fork_group and fork_arm, never with a partition" do
    assert %{"fork_group" => "bench", "fork_arm" => "b"} =
             Payload.claim_due_payload("page",
               worker: "bench-v42",
               fork_group: "bench",
               fork_arm: "b"
             )

    assert :ok = Options.validate(:claim_due, worker: "w", fork_group: "bench", fork_arm: "b")

    assert {:error, {:missing_flow_options, :claim_due, [:fork_arm, :fork_group]}} =
             Options.validate(:claim_due, worker: "w", fork_group: "bench")

    assert {:error, {:conflicting_flow_options, :claim_due, [:fork_group, :partition_key]}} =
             Options.validate(:claim_due,
               worker: "w",
               fork_group: "bench",
               fork_arm: "b",
               partition_key: "realm-7"
             )
  end

  test "the low-level SDK exposes the fork commands" do
    Code.ensure_loaded!(FerricStore.SDK.Flow)
    assert function_exported?(FerricStore.SDK.Flow, :fork, 3)
    assert function_exported?(FerricStore.SDK.Flow, :fork_get, 3)
    assert function_exported?(FerricStore.SDK.Flow, :fork_cancel, 3)
  end
end
