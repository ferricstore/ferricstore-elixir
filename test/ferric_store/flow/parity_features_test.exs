defmodule FerricStore.Flow.ParityFeaturesTest do
  use ExUnit.Case, async: true

  alias FerricStore.Codec.JSON
  alias FerricStore.Flow.{Children, PushSubscription}
  alias FerricStore.Protocol.FlowCompleteClaimPipeline
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  test "wait_for_children encodes per-child attributes, values, value_refs, priority, state, and shared values" do
    job = %{
      "id" => "parent-1",
      "partition_key" => "p1",
      "lease_token" => "lease-1",
      "fencing_token" => 2
    }

    children = [
      %{
        id: "child-1",
        type: "worker",
        state: "ready",
        payload: %{step: 1},
        partition_key: "cp1",
        priority: 5,
        run_at_ms: 1_700_000_000_000,
        attributes: %{region: "eu", tier: 1},
        values: %{input: %{a: 1}},
        value_refs: %{blob: "vref-1"}
      }
    ]

    assert {:ok, payload} =
             Children.spawn_payload(job, children,
               wait_state: "waiting",
               success: "joined",
               failure: "failed",
               codec: JSON,
               attributes: %{batch: "b1"},
               values: %{shared: %{k: "v"}},
               value_refs: %{shared_ref: "vref-shared"},
               retention_ttl_ms: 60_000
             )

    assert payload["attributes"] == %{"batch" => "b1"}
    assert payload["values"] == %{"shared" => ~s({"k":"v"})}
    assert payload["value_refs"] == %{"shared_ref" => "vref-shared"}
    assert payload["retention_ttl_ms"] == 60_000

    assert [child] = payload["children"]
    assert child["id"] == "child-1"
    assert child["type"] == "worker"
    assert child["state"] == "ready"
    assert child["payload"] == ~s({"step":1})
    assert child["partition_key"] == "cp1"
    assert child["priority"] == 5
    assert child["run_at_ms"] == 1_700_000_000_000
    assert child["attributes"] == %{"region" => "eu", "tier" => 1}
    assert child["values"] == %{"input" => ~s({"a":1})}
    assert child["value_refs"] == %{"blob" => "vref-1"}
  end

  test "pipeline auto-fusion encodes [FLOW.COMPLETE_MANY, FLOW.CLAIM_DUE] to 0x9F and unpacks 0x8A" do
    complete_body = %{
      "items" => [["j1", "p1", "lease-1", 1]],
      "now_ms" => 1_700_000_000_000,
      "return" => "OK_ON_SUCCESS"
    }

    claim_body = %{
      "type" => "emails",
      "worker" => "w1",
      "lease_ms" => 30_000,
      "limit" => 10,
      "return" => "JOBS_COMPACT"
    }

    assert {:ok, {:custom_payload, <<0x9F, 0x93, _rest::binary>>}} =
             FlowCompleteClaimPipeline.build(
               [{:flow_complete_many, complete_body}, {:flow_claim_due, claim_body}],
               []
             )

    assert {:ok, {:custom_payload, <<0x9F, 0x93, _rest::binary>>}} =
             FlowCompleteClaimPipeline.build(
               [
                 %{opcode: 0x0210, body: complete_body},
                 %{"opcode" => 0x0203, "body" => claim_body}
               ],
               []
             )

    assert :fallback =
             FlowCompleteClaimPipeline.build(
               [
                 %{opcode: 0x0210, body: complete_body, lane_id: 2},
                 %{opcode: 0x0203, body: claim_body}
               ],
               []
             )

    assert :fallback =
             FlowCompleteClaimPipeline.build(
               [
                 %{opcode: 0x0210, body: complete_body, request_id: 99},
                 %{opcode: 0x0203, body: claim_body}
               ],
               []
             )

    assert :fallback = FlowCompleteClaimPipeline.build([{:get, %{"key" => "k"}}], [])

    assert [["ok", "OK"], ["ok", [["j2", "p1", "l2", 2]]]] =
             FlowCompleteClaimPipeline.unpack_result(
               {{:ok, "OK"}, {:ok, [["j2", "p1", "l2", 2]]}},
               []
             )

    assert [["busy", "overloaded"], ["error", "boom"]] =
             FlowCompleteClaimPipeline.unpack_result(
               {{:error, {4, "overloaded"}}, {:error, {1, "boom"}}},
               []
             )

    assert ["OK", %{"error" => "boom"}] =
             FlowCompleteClaimPipeline.unpack_result(
               {{:ok, "OK"}, {:error, {1, "boom"}}},
               return: :compact
             )
  end

  test "FerricStore.Codec.JSON round-trips structured data" do
    encoded = JSON.encode(%{"ok" => true, "nums" => [1, 2, 3]})
    assert is_binary(encoded)
    assert JSON.decode(encoded) == %{"ok" => true, "nums" => [1, 2, 3]}
  end

  test "PushSubscription.stream/2 halts cleanly on local close" do
    {:ok, sub} = Agent.start_link(fn -> :ok end)
    Agent.stop(sub)
    assert [] == sub |> PushSubscription.stream(timeout: 50) |> Enum.to_list()
  end

  test "Queue.Worker and Workflow.Worker validate required options without crashing caller" do
    assert {:error, {:invalid_option, :queue, nil}} = QueueWorker.start_link([])
    assert {:error, {:invalid_option, :workflow, nil}} = WorkflowWorker.start_link([])
  end
end
