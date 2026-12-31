defmodule FerricStore.V0218IntegrationTest do
  # End-to-end integration tests against ferricstore2 v0.2.18 (both native TCP and HTTP):
  # ADR-066 (Preferred States), ADR-067 (Worker Heartbeat), and ADR-068 (Archive status/policy).
  use ExUnit.Case, async: false

  alias FerricStore.{Flow, Queue, SDK, Workflow}
  alias FerricStore.Flow.{Archive, PushSubscription, Workers}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @moduletag :integration
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")
  @compact [payload: false, include_record: false]

  setup do
    {:ok, client} = FerricStore.start_link([url: @url] ++ http_credentials())
    on_exit(fn -> FerricStore.close(client) end)

    suffix = "#{System.os_time()}-#{System.unique_integer([:positive])}"
    {:ok, client: client, suffix: suffix}
  end

  describe "preferred states (ADR-066)" do
    test "claim_due prefers named states and ranks partition before state", %{
      client: client,
      suffix: suffix
    } do
      type = "v0218-pref-#{suffix}"

      assert "OK" ==
               Flow.create(client, "p1", type: type, state: "letter", partition_key: "book-a")

      assert "OK" == Flow.create(client, "p2", type: type, state: "draw", partition_key: "book-a")

      assert "OK" ==
               Flow.create(client, "p3", type: type, state: "letter", partition_key: "book-b")

      assert "OK" == Flow.create(client, "p4", type: type, state: "draw", partition_key: "book-b")

      # Partition rank decides first ("book-b" before "book-a"), then state rank ("draw" before "letter")!
      # Claiming one at a time exercises global cross-shard ranking on every pick.
      jobs =
        for _ <- 1..4 do
          [job] =
            Flow.claim_due(client, type,
              worker: "artist-1",
              partition_key: :any,
              prefer_partitions: ["book-b"],
              prefer_states: ["draw"],
              limit: 1,
              include_state: true
            )

          job
        end

      assert Enum.map(jobs, & &1["id"]) == ["p4", "p3", "p2", "p1"]
      assert Enum.map(jobs, & &1["run_state"]) == ["draw", "letter", "draw", "letter"]

      # Text form PREFER_STATES works end-to-end
      type_text = "v0218-text-pref-#{suffix}"

      assert "OK" ==
               Flow.create(client, "t1", type: type_text, state: "letter", partition_key: "b1")

      assert "OK" ==
               Flow.create(client, "t2", type: type_text, state: "draw", partition_key: "b1")

      assert {:ok, [["t2" | _], ["t1" | _]]} =
               SDK.command_exec(client, "FLOW.CLAIM_DUE", [
                 type_text,
                 "WORKER",
                 "artist-text",
                 "PARTITION",
                 "ANY",
                 "PREFER_STATES",
                 "1",
                 "draw",
                 "LIMIT",
                 "2",
                 "RETURN",
                 "jobs_compact_state"
               ])

      # FLOW.RECLAIM refuses prefer_states locally
      assert {:error,
              {:invalid_flow_option, :reclaim, :prefer_states, :not_supported_for_reclaim}} =
               SDK.Flow.reclaim(client, %{type: type, worker: "w", prefer_states: ["draw"]})
    end

    test "complete_and_claim and push subscription honor prefer_states", %{
      client: client,
      suffix: suffix
    } do
      type = "v0218-cac-#{suffix}"
      assert "OK" == Flow.create(client, "seed", type: type, state: "queued", partition_key: "b1")
      [seed] = Flow.claim_due(client, type, worker: "w1", partition_key: "b1")

      assert "OK" ==
               Flow.create(client, "f-letter", type: type, state: "letter", partition_key: "b1")

      assert "OK" == Flow.create(client, "f-draw", type: type, state: "draw", partition_key: "b1")

      %{completed: "OK", claimed: claimed} =
        Flow.complete_and_claim(client, [seed], type,
          worker: "w1",
          partition_key: :any,
          prefer_states: ["draw"],
          limit: 2,
          include_state: true
        )

      assert Enum.map(claimed, & &1["id"]) == ["f-draw", "f-letter"]

      if native?() do
        push_type = "v0218-push-pref-#{suffix}"

        assert "OK" ==
                 Flow.create(client, "ps-1",
                   type: push_type,
                   state: "letter",
                   partition_key: "b1"
                 )

        assert "OK" ==
                 Flow.create(client, "ps-2", type: push_type, state: "draw", partition_key: "b1")

        {:ok, sub} =
          Flow.open_push_subscription(@url, push_type,
            worker: "push-artist",
            partition_key: :any,
            prefer_states: ["draw"],
            max_batch: 2,
            include_state: true
          )

        {:ok, pushed} = PushSubscription.recv(sub, 5_000)
        assert Enum.map(pushed, & &1["id"]) == ["ps-2", "ps-1"]
        :ok = PushSubscription.close(sub)
      end
    end

    test "Workflow.Worker honors prefer_states across multiple handlers", %{
      client: client,
      suffix: suffix
    } do
      type = "v0218-wf-pref-#{suffix}"
      workflow = Workflow.new(client, type, initial_state: "letter")

      assert "OK" == Workflow.start(workflow, "wf-1", state: "letter", partition_key: "b1")
      assert "OK" == Workflow.start(workflow, "wf-2", state: "draw", partition_key: "b1")
      assert "OK" == Workflow.start(workflow, "wf-3", state: "letter", partition_key: "b1")
      assert "OK" == Workflow.start(workflow, "wf-4", state: "draw", partition_key: "b1")

      test_pid = self()

      worker =
        start_supervised!(
          {WorkflowWorker,
           workflow: workflow,
           batch_size: 1,
           concurrency: 1,
           poll_interval: 10,
           claim_opts: [partition_key: :any, prefer_states: fn -> ["draw"] end],
           handlers: %{
             "draw" => fn job ->
               send(test_pid, {:handled, "draw", job["id"]})
               :complete
             end,
             "letter" => fn job ->
               send(test_pid, {:handled, "letter", job["id"]})
               :complete
             end
           }}
        )

      handled = for _ <- 1..4, do: assert_receive({:handled, _state, _id}, 5_000)
      assert Enum.map(handled, &elem(&1, 1)) == ["draw", "draw", "letter", "letter"]
      WorkflowWorker.stop(worker)
    end
  end

  describe "worker heartbeat (ADR-067)" do
    test "heartbeat, list, and leave coordinate partitions via rendezvous hashing", %{
      client: client,
      suffix: suffix
    } do
      pool = "pool-#{suffix}"
      parts = for i <- 1..12, do: "part-#{i}"

      {:ok, b1} = Workers.heartbeat(client, pool, "w-1", parts, ttl_ms: 15_000)
      assert b1.assigned_partitions == parts
      assert b1.workers == 1
      assert is_integer(b1.epoch) and b1.epoch > 0
      assert is_boolean(b1.settling)

      {:ok, b2} = Workers.heartbeat(client, pool, "w-2", parts, ttl_ms: 15_000)
      {:ok, b1_after} = Workers.heartbeat(client, pool, "w-1", parts, ttl_ms: 15_000)

      assert b2.workers == 2
      assert b1_after.workers == 2
      assert b1_after.epoch == b2.epoch

      # Disjoint assignments covering all 12 partitions
      assert MapSet.disjoint?(
               MapSet.new(b1_after.assigned_partitions),
               MapSet.new(b2.assigned_partitions)
             )

      assert Enum.sort(b1_after.assigned_partitions ++ b2.assigned_partitions) == Enum.sort(parts)

      {:ok, listed} = Workers.list(client, pool, limit: 10)
      assert listed.count == 2
      assert Enum.map(listed.workers, & &1.worker) == ["w-1", "w-2"]
      assert Enum.sum(Enum.map(listed.workers, & &1.assigned)) == 12

      # Leave immediately reassigns all partitions back to w-1
      assert {:ok, "OK"} == Workers.leave(client, pool, "w-2")
      {:ok, b1_solo} = Workers.heartbeat(client, pool, "w-1", parts, ttl_ms: 15_000)
      assert b1_solo.assigned_partitions == parts
      assert b1_solo.workers == 1
      assert {:ok, "OK"} == Workers.leave(client, pool, "w-1")

      # Text commands work end-to-end
      assert {:ok, %{"workers" => 1}} =
               SDK.command_exec(
                 client,
                 "FLOW.WORKER_HEARTBEAT",
                 Workers.heartbeat_text_args(pool, "w-text", ["p-1", "p-2"], ttl_ms: 10_000)
               )

      assert {:ok, %{"count" => 1}} =
               SDK.command_exec(client, "FLOW.WORKERS", Workers.list_text_args(pool, limit: 5))

      assert {:ok, "OK"} =
               SDK.command_exec(
                 client,
                 "FLOW.WORKER_LEAVE",
                 Workers.leave_text_args(pool, "w-text")
               )
    end

    test "Queue.Worker (pull and push) and Workflow.Worker join pool, handle jobs, and leave on drain",
         %{client: client, suffix: suffix} do
      {:ok, observer} = FerricStore.start_link([url: @url] ++ http_credentials())
      on_exit(fn -> FerricStore.close(observer) end)

      pool = "worker-pool-#{suffix}"
      type = "v0218-wp-#{suffix}"
      parts = for i <- 1..8, do: "p-#{i}"
      queue = Queue.new(client, type)
      observer_queue = Queue.new(observer, type)
      test_pid = self()

      for i <- 1..4 do
        assert "OK" ==
                 Queue.enqueue(observer_queue, "j-#{i}", partition_key: Enum.at(parts, i - 1))
      end

      mode_opts =
        if native?(),
          do: [mode: :push, target: @url, claim_opts: [partition_key: :any] ++ @compact],
          else: [mode: :pull, claim_opts: [partition_key: :any]]

      worker =
        start_supervised!(
          {QueueWorker,
           [
             queue: queue,
             concurrency: 2,
             batch_size: 4,
             poll_interval: 50,
             worker_pool: [
               pool: pool,
               worker: "qw-1",
               partition_keys: parts,
               ttl_ms: 1_500
             ],
             handler: fn job ->
               send(test_pid, {:q_handled, job["id"]})
               :ok
             end
           ] ++ mode_opts}
        )

      # Worker is registered in the pool
      {:ok, listed} = Workers.list(observer, pool)
      assert listed.count == 1
      assert [%{worker: "qw-1", assigned: 8}] = listed.workers

      handled = for _ <- 1..4, do: assert_receive({:q_handled, _id}, 5_000)
      assert length(handled) == 4

      # Introduce a second worker in the pool so push worker rebalances & resubscribes!
      {:ok, _b2} = Workers.heartbeat(observer, pool, "qw-2", parts, ttl_ms: 10_000)
      Process.sleep(700)

      assert "OK" == Queue.enqueue(observer_queue, "j-after-rebalance", partition_key: "p-1")
      assert_receive {:q_handled, "j-after-rebalance"}, 5_000

      # Clean drain sends FLOW.WORKER_LEAVE and removes qw-1 immediately
      assert {:ok, %{released: 0, timed_out: false}} = QueueWorker.drain(worker)
      {:ok, after_drain} = Workers.list(observer, pool)
      assert Enum.map(after_drain.workers, & &1.worker) == ["qw-2"]
      assert {:ok, "OK"} == Workers.leave(observer, pool, "qw-2")

      # Workflow.Worker with worker_pool
      wf_type = "v0218-wfw-#{suffix}"
      wf_pool = "wf-pool-#{suffix}"
      workflow = Workflow.new(client, wf_type, initial_state: "step1")
      observer_workflow = Workflow.new(observer, wf_type, initial_state: "step1")
      assert "OK" == Workflow.start(observer_workflow, "wf-pool-1", partition_key: "p-1")

      wf_worker =
        start_supervised!(
          {WorkflowWorker,
           workflow: workflow,
           concurrency: 2,
           poll_interval: 50,
           claim_opts: [partition_key: :any],
           worker_pool: [pool: wf_pool, worker: "wfw-1", partition_keys: parts, ttl_ms: 2_000],
           handlers: %{
             "step1" => fn job ->
               send(test_pid, {:wf_handled, job["id"]})
               :complete
             end
           }}
        )

      assert_receive {:wf_handled, "wf-pool-1"}, 5_000
      assert {:ok, %{count: 1}} = Workers.list(observer, wf_pool)
      assert {:ok, %{released: 0, timed_out: false}} = WorkflowWorker.drain(wf_worker)
      assert {:ok, %{count: 0}} = Workers.list(observer, wf_pool)
    end
  end

  describe "archive baseline without S3 configured (ADR-068)" do
    test "archive_status returns configured: false and policy archive reports server refusal", %{
      client: client,
      suffix: suffix
    } do
      assert {:ok, %{configured: false, classes: [], last_error: nil}} = Archive.status(client)

      assert {:error, %FerricStore.Error{message: msg}} =
               Flow.policy_set(client, "v0218-no-arch-#{suffix}", archive: "audit")

      assert msg =~ "no archive"
    end
  end

  defp native?, do: String.starts_with?(@url, ["ferric://", "ferrics://"])

  defp http_credentials do
    if native?() do
      []
    else
      [
        username: System.get_env("FERRICSTORE_USERNAME"),
        password: System.get_env("FERRICSTORE_PASSWORD"),
        http2: System.get_env("FERRICSTORE_HTTP2") == "true"
      ]
      |> Enum.reject(fn {_k, v} -> is_nil(v) end)
    end
  end
end
