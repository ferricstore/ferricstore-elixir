defmodule FerricStore.Architecture.RefreshCiPerformanceTest do
  use FerricStore.Test.ArchitectureCase

  test "topology refresh callers own a finite default deadline" do
    requests = source("../../lib/ferric_store/sdk/native/topology_refresh_requests.ex")

    refute requests =~ ":infinity"
    assert requests =~ "{:refresh_topology, context}"
    assert requests =~ "RequestContext.remaining"

    assert source_line_count("../../lib/ferric_store/sdk/native/topology_refresh_requests.ex") <=
             40

    assert source_line_count("../../lib/ferric_store/sdk/native/topology_refresh_call.ex") <= 65
  end

  test "native pipeline validation is bounded and outside request and protocol facades", %{
    calls: calls
  } do
    source = source("../../lib/ferric_store/sdk/native/pipeline_requests.ex")

    assert source =~ "@pipeline_option_keys [:request_context, :return]"
    refute source("../../lib/ferric_store/protocol.ex") =~ "List.wrap(command)"

    for {caller, callee, function} <- [
          {FerricStore.SDK.Native.PipelineRequests, FerricStore.SDK.Native.PipelineAdmission,
           :admit},
          {FerricStore.SDK.Native.PipelineAdmission, FerricStore.Protocol.PipelineCommand,
           :validate},
          {FerricStore.Protocol.PipelinePayload, FerricStore.Protocol.PipelineCommand, :normalize}
        ] do
      assert Enum.any?(calls, fn call ->
               call.caller_module == caller and call.callee_module == callee and
                 call.callee_function == function
             end)
    end

    assert source_line_count("../../lib/ferric_store/sdk/native/pipeline_requests.ex") <= 125
    assert source_line_count("../../lib/ferric_store/sdk/native/pipeline_admission.ex") <= 60
    assert source_line_count("../../lib/ferric_store/protocol/pipeline_command.ex") <= 140
    assert source_line_count("../../lib/ferric_store/protocol/pipeline_raw_command.ex") <= 45
    assert source_line_count("../../lib/ferric_store/protocol.ex") <= 160

    for caller <- [
          FerricStore.Protocol.CommandPayload,
          FerricStore.SDK.Native.ClientRequestAdmission
        ] do
      assert Enum.any?(calls, fn call ->
               call.caller_module == caller and
                 call.callee_module == FerricStore.Protocol.CommandName and
                 call.callee_function == :normalize
             end)
    end

    assert Enum.any?(calls, fn call ->
             call.caller_module == FerricStore.Protocol.PipelineCommand and
               call.callee_module == FerricStore.Protocol.PipelineRawCommand and
               call.callee_function == :fields
           end)

    assert Enum.any?(calls, fn call ->
             call.caller_module == FerricStore.Protocol.PipelineRawCommand and
               call.callee_module == FerricStore.Protocol.CommandName and
               call.callee_function == :normalize
           end)

    assert source_line_count("../../lib/ferric_store/protocol/command_name.ex") <= 35
  end

  test "topology refresh completion scheduling is outside the coordinator", %{calls: calls} do
    callers = %{
      enqueue: FerricStore.SDK.Native.CoordinatorTopologyRefreshRuntime,
      resume: FerricStore.SDK.Native.CoordinatorInfoRuntime,
      cancel: FerricStore.SDK.Native.CoordinatorTopologyRefreshRuntime
    }

    Enum.each(callers, fn {function, caller} ->
      assert Enum.any?(calls, fn call ->
               call.caller_module == caller and
                 call.callee_module == FerricStore.SDK.Native.TopologyRefreshCompletions and
                 call.callee_function == function
             end)
    end)

    assert source_line_count("../../lib/ferric_store/sdk/native/coordinator.ex") <= 2_200

    assert source_line_count("../../lib/ferric_store/sdk/native/topology_refresh_completions.ex") <=
             100

    assert Enum.any?(calls, fn call ->
             call.caller_module == FerricStore.SDK.Native.CoordinatorInfoRuntime and
               call.callee_module == FerricStore.SDK.Native.CoordinatorConnectionCleanup and
               call.callee_function == :discard_refresh
           end)

    assert source_line_count(
             "../../lib/ferric_store/sdk/native/coordinator_connection_cleanup.ex"
           ) <=
             40
  end

  test "topology refresh state transitions are outside the coordinator", %{calls: calls} do
    owners = %{
      initialize: FerricStore.SDK.Native.CoordinatorLifecycleOrchestration,
      start: FerricStore.SDK.Native.CoordinatorLifecycleOrchestration,
      finish: FerricStore.SDK.Native.CoordinatorInfoRuntime,
      finish_waiter: FerricStore.SDK.Native.CoordinatorLifecycleOrchestration,
      cancel: FerricStore.SDK.Native.CoordinatorLifecycleOrchestration,
      operation: FerricStore.SDK.Native.CoordinatorInfoRuntime
    }

    for {function, owner} <- owners do
      assert Enum.any?(calls, fn call ->
               call.caller_module == owner and
                 call.callee_module == FerricStore.SDK.Native.CoordinatorTopologyRefreshRuntime and
                 call.callee_function == function
             end),
             "#{inspect(owner)} must delegate topology refresh #{function}/N"
    end

    assert source_line_count("../../lib/ferric_store/sdk/native/coordinator_runtime.ex") <= 160

    assert source_line_count(
             "../../lib/ferric_store/sdk/native/coordinator_topology_refresh_runtime.ex"
           ) <= 180

    assert Enum.any?(calls, fn call ->
             call.caller_module == FerricStore.SDK.Native.CoordinatorTopologyRefreshRuntime and
               call.callee_module == FerricStore.SDK.Native.TopologyRefreshWaiter and
               call.callee_function == :finish
           end)

    assert source_line_count("../../lib/ferric_store/sdk/native/topology_refresh_waiter.ex") <= 60
  end

  test "native connections contain no obsolete deferred GOAWAY stop path" do
    refute source_contains?(
             "../../lib/ferric_store/sdk/native/connection.ex",
             ":stop_after_goaway"
           )
  end

  test "public protocol helpers do not expose trusted batch cardinality envelopes" do
    refute source_contains?("../../lib/ferric_store/protocol.ex", "def custom_batch_payload")
  end

  test "topology unit tests do not use wall-clock performance ratios" do
    topology_test = source("../../test/ferric_store/sdk/native/topology_test.exs")

    refute topology_test =~ ":timer.tc"
    refute topology_test =~ "monotonic_time"
  end

  test "CI and release validate against the pinned ferricstore2 v0.2.17 binary" do
    ensure_script =
      File.read!(Path.expand("../../../scripts/ensure_ferricstore2.sh", __DIR__))

    integration_script =
      File.read!(Path.expand("../../../scripts/test_integration.sh", __DIR__))

    assert ensure_script =~ ~s(VERSION="0.2.17")
    assert ensure_script =~ "https://github.com/ferricstore/ferricstore2/releases/download"
    assert ensure_script =~ "44d339b9c078e80094b7c913dd74d457ba94ef4b19f0607218b28d474d3351b0"
    assert ensure_script =~ "ff10e8c7c29c35ff45ce2760dbe4ab33f70991533d6970c02f02119c80bce3fb"
    assert ensure_script =~ "9aa4dda45d706ce1f0cf7cc487d08b529b9eb5017b1b521f6f2a144377789746"
    assert ensure_script =~ "82923f77740c5f6aa7a13191b7559825867390bcb6ce4857880547914438bf72"

    refute File.exists?(Path.expand("../../../scripts/server_build_compat.patch", __DIR__))
    refute File.exists?(Path.expand("../../../scripts/build_integration_server.sh", __DIR__))

    ci = File.read!(Path.expand("../../../.github/workflows/ci.yml", __DIR__))
    release = File.read!(Path.expand("../../../.github/workflows/release.yml", __DIR__))

    for source <- [ci, release] do
      assert source =~ "scripts/test_integration.sh"
      assert source =~ "scripts/test_http_integration.sh"
      refute source =~ "quay.io/ferricstore"
      refute source =~ "ghcr.io/ferricstore"
      refute source =~ "docker run"
      refute source =~ "repository: ferricstore/ferricstore"
      refute source =~ "scripts/build_integration_server.sh"
    end

    assert integration_script =~ "ensure_ferricstore2.sh"
    refute integration_script =~ "docker"
    refute integration_script =~ "build_integration_server.sh"
  end

  test "branch CI does not duplicate the complete release gate on tag pushes" do
    workflow = File.read!(Path.expand("../../../.github/workflows/ci.yml", __DIR__))

    assert workflow =~ ~s|push:\n    branches:\n      - "**"|
    assert workflow =~ "pull_request:"
  end

  test "connection capacity resumes only explicitly indexed waiting batches" do
    refute function_exported?(FerricStore.SDK.Native.ConnectionPool, :attempt_keys, 1)

    refute source_contains?(
             "../../lib/ferric_store/sdk/native/coordinator.ex",
             "Map.keys(state.pending_batches)"
           )

    refute source_contains?(
             "../../lib/ferric_store/sdk/native/coordinator.ex",
             "ConnectionPool.attempt_keys(state.connection_pool)"
           )
  end

  test "batch routing carries its index without materializing an indexed copy" do
    refute source_contains?(
             "../../lib/ferric_store/sdk/native/batch_preparer.ex",
             "Enum.with_index"
           )
  end

  test "the SDK hot-path benchmark exercises trusted KV preparation" do
    benchmark = File.read!(Path.expand("../../../bench/sdk_hot_path_benchmark.exs", __DIR__))

    assert benchmark =~ "{:topology,"
    assert benchmark =~ ":kv_preparation_admission"
    assert benchmark =~ ":prepared_command_items"
    assert benchmark =~ ":submission_admission"
    assert benchmark =~ ":admitted_submission"
    assert benchmark =~ "{:client, self()}"
    assert benchmark =~ "@shard_count 16"
    assert benchmark =~ "|> Enum.reverse()"
    assert benchmark =~ "operation: :mset"
    assert benchmark =~ "{benchmark-mset}:key-"
    assert benchmark =~ "PreparedMap.metadata"
    assert benchmark =~ ~s(enforce_budget("mset_prepare")

    for workflow <- [
          "../../../.github/workflows/ci.yml",
          "../../../.github/workflows/release.yml"
        ] do
      workflow = workflow |> Path.expand(__DIR__) |> File.read!()

      assert workflow =~ "--max-mget-reductions 70000"
      assert workflow =~ "--max-mset-reductions 250000"
    end

    refute benchmark =~ "{:command_items,"
    refute benchmark =~ ":mget, _items, item_count"
    refute benchmark =~ "atomicity: :per_slot"
    refute benchmark =~ "atomicity: :per_shard"
  end

  test "CI guards compact Flow query decode and validation allocations" do
    benchmark =
      File.read!(Path.expand("../../../bench/flow_query_client_benchmark.exs", __DIR__))

    heap_benchmark =
      File.read!(Path.expand("../../../bench/support/flow_query_heap_benchmark.exs", __DIR__))

    assert benchmark =~ "full_decode"
    assert benchmark =~ "projected_decode"
    assert benchmark =~ "raw_validation"
    assert benchmark =~ "max_full_decode_reductions"
    assert benchmark =~ "max_count_decode_reductions"
    assert heap_benchmark =~ "ResponseDecoderSpawnPolicy"

    assert source_line_count("../../bench/flow_query_client_benchmark.exs") <= 170
    assert source_line_count("../../bench/support/flow_query_benchmark_options.exs") <= 55
    assert source_line_count("../../bench/support/flow_query_benchmark_payload.exs") <= 80
    assert source_line_count("../../bench/support/flow_query_heap_benchmark.exs") <= 105

    for workflow <- [
          "../../../.github/workflows/ci.yml",
          "../../../.github/workflows/release.yml"
        ] do
      workflow = workflow |> Path.expand(__DIR__) |> File.read!()

      assert workflow =~ "mix run bench/flow_query_client_benchmark.exs"
      assert workflow =~ "--max-full-decode-reductions 24000"
      assert workflow =~ "--max-projected-decode-reductions 10000"
      assert workflow =~ "--max-count-decode-reductions 1000"
      assert workflow =~ "--max-raw-validation-reductions 300"
    end
  end

  test "legacy KV benchmark retains explicit connect deadlines and is not run against ferricstore2 in CI" do
    benchmark = File.read!(Path.expand("../../../bench/kv_benchmark.exs", __DIR__))

    assert benchmark =~ "connect_timeout: 30_000"
    assert benchmark =~ "topology_refresh_timeout: 30_000"
    assert benchmark =~ "min_throughput"
    refute Regex.match?(~r/connect!\([^\n]*\btimeout:/, benchmark)

    for workflow <- [
          "../../../.github/workflows/ci.yml",
          "../../../.github/workflows/release.yml"
        ] do
      workflow = workflow |> Path.expand(__DIR__) |> File.read!()
      refute workflow =~ "mix run bench/kv_benchmark.exs"
    end
  end

  test "the workflow benchmark uses configured deadlines throughout" do
    benchmark = File.read!(Path.expand("../../../bench/queue_benchmark.exs", __DIR__))

    assert benchmark =~ "connect_timeout: timeout"
    assert benchmark =~ "topology_refresh_timeout: timeout"

    refute Regex.match?(
             ~r/FerricStore\.connect!\([^)]*\btimeout:/s,
             benchmark
           )

    assert Regex.match?(
             ~r/Flow\.claim_due\(.*?timeout: timeout\s*\)\s*case jobs do/s,
             benchmark
           )

    assert Regex.match?(
             ~r/Flow\.complete_many\(.*?timeout: timeout\s*\)\s*\|>/s,
             benchmark
           )

    assert benchmark =~ "submit_completion(client, cursor, jobs, timeout)"

    assert Regex.match?(
             ~r/FerricStore\.async_native\(.*?timeout: timeout\s*\)\s*\{\{ref/s,
             benchmark
           )

    refute benchmark =~ "length(jobs), 30_000"
  end
end
