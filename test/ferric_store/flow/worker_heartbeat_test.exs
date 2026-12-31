defmodule FerricStore.Flow.WorkerHeartbeatTest do
  # Worker heartbeat (ADR-067): client commands, capability gating, routing,
  # PoolKeeper settling/slicing/failure semantics, push resubscribe, and drain leave.
  use ExUnit.Case, async: true

  alias FerricStore.{Flow, FlowRouting, Protocol, Queue, Workflow}
  alias FerricStore.Flow.{PoolKeeper, PoolKeeperConfig, PushSubscription, Workers}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Test.NativeServer
  alias FerricStore.Transport.CapabilityErrors
  alias FerricStore.Workflow.Worker, as: WorkflowWorker
  import ExUnit.CaptureLog

  @heartbeat_op Protocol.opcode(:flow_worker_heartbeat)
  @leave_op Protocol.opcode(:flow_worker_leave)
  @workers_op Protocol.opcode(:flow_workers)
  @claim_due Protocol.opcode(:flow_claim_due)
  @complete Protocol.opcode(:flow_complete)
  @complete_many Protocol.opcode(:flow_complete_many)
  @release_many Protocol.opcode(:flow_release_many)
  @subscribe 0x025D
  @unsubscribe 0x025F
  @push_batch 0x0260

  describe "client validation, routing, and text forms" do
    test "validates pool, worker, partition_keys, ttl_ms, and limit locally" do
      %{client: client} = start_client(startup(true))
      too_long = String.duplicate("x", 257)
      too_many = for i <- 1..1_025, do: "p-#{i}"

      assert {:error, %FerricStore.Error{}} = Workers.heartbeat(client, "", "w1", ["p1"])
      assert {:error, %FerricStore.Error{}} = Workers.heartbeat(client, too_long, "w1", ["p1"])
      assert {:error, %FerricStore.Error{}} = Workers.heartbeat(client, "pool", "", ["p1"])
      assert {:error, %FerricStore.Error{}} = Workers.heartbeat(client, "pool", too_long, ["p1"])
      assert {:error, %FerricStore.Error{}} = Workers.heartbeat(client, "pool", "w1", [])
      assert {:error, %FerricStore.Error{}} = Workers.heartbeat(client, "pool", "w1", [""])
      assert {:error, %FerricStore.Error{}} = Workers.heartbeat(client, "pool", "w1", [too_long])
      assert {:error, %FerricStore.Error{}} = Workers.heartbeat(client, "pool", "w1", too_many)

      assert {:error, %FerricStore.Error{}} =
               Workers.heartbeat(client, "pool", "w1", ["p1"], ttl_ms: 999)

      assert {:error, %FerricStore.Error{}} =
               Workers.heartbeat(client, "pool", "w1", ["p1"], ttl_ms: 600_001)

      assert {:error, %FerricStore.Error{}} = Workers.leave(client, "", "w1")
      assert {:error, %FerricStore.Error{}} = Workers.leave(client, "pool", too_long)
      assert {:error, %FerricStore.Error{}} = Workers.list(client, "")
      assert {:error, %FerricStore.Error{}} = Workers.list(client, "pool", limit: 0)
      assert {:error, %FerricStore.Error{}} = Workers.list(client, "pool", limit: 1_001)
    end

    test "routes heartbeat with 1,024 partition_keys as leader control command" do
      keys = for i <- 1..1_024, do: "p-#{i}"

      assert :none ==
               FlowRouting.resolve_payload(
                 @heartbeat_op,
                 %{"pool" => "render", "worker" => "gpu-1", "partition_keys" => keys},
                 []
               )

      assert :none ==
               FlowRouting.resolve_payload(
                 @leave_op,
                 %{"pool" => "render", "worker" => "gpu-1"},
                 []
               )

      assert :none == FlowRouting.resolve_payload(@workers_op, %{"pool" => "render"}, [])
    end

    test "builds canonical text forms" do
      assert Workers.heartbeat_text_args("render", "gpu-1", ["a", "b"], ttl_ms: 15_000) == [
               "render",
               "gpu-1",
               "TTL",
               "15000",
               "PARTITIONS",
               "2",
               "a",
               "b"
             ]

      assert Workers.leave_text_args("render", "gpu-1") == ["render", "gpu-1"]
      assert Workers.list_text_args("render", limit: 50) == ["render", "LIMIT", "50"]
      assert Workers.list_text_args("render") == ["render"]
    end

    test "slices assigned partitions to min(16, div(64, max(1, length(prefer_states))))" do
      parts = for i <- 1..30, do: "p-#{i}"

      assert length(PoolKeeper.slice_partitions(parts, nil)) == 16
      assert length(PoolKeeper.slice_partitions(parts, [])) == 16
      assert length(PoolKeeper.slice_partitions(parts, ["s1"])) == 16
      assert length(PoolKeeper.slice_partitions(parts, ["s1", "s2", "s3", "s4"])) == 16
      assert length(PoolKeeper.slice_partitions(parts, for(i <- 1..5, do: "s#{i}"))) == 12
      assert length(PoolKeeper.slice_partitions(parts, for(i <- 1..8, do: "s#{i}"))) == 8
      assert length(PoolKeeper.slice_partitions(parts, for(i <- 1..16, do: "s#{i}"))) == 4
    end
  end

  describe "capability gating" do
    test "refuses all three worker commands locally when worker_heartbeat is absent" do
      %{client: client} = start_client(startup(false))

      assert {:error, %FerricStore.Error{raw: {:worker_heartbeat_unsupported, msg1}}} =
               Workers.heartbeat(client, "render", "gpu-1", ["a"])

      assert msg1 =~ "requires ferricstore2 0.2.18 or newer"

      assert {:error, %FerricStore.Error{raw: {:worker_heartbeat_unsupported, msg2}}} =
               Workers.leave(client, "render", "gpu-1")

      assert msg2 =~ "requires ferricstore2 0.2.18 or newer"

      assert {:error, %FerricStore.Error{raw: {:worker_heartbeat_unsupported, msg3}}} =
               Workers.list(client, "render")

      assert msg3 =~ "requires ferricstore2 0.2.18 or newer"

      for op <- [@heartbeat_op, @leave_op, @workers_op] do
        refute_receive {:native_server_request, %{opcode: ^op}}, 50
      end
    end

    test "maps HTTP unknown-command refusals for older servers cleanly" do
      for name <- ["FLOW.WORKER_HEARTBEAT", "FLOW.WORKER_LEAVE", "FLOW.WORKERS"] do
        cmd = %{"command" => name, "opcode" => @heartbeat_op, "payload" => %{}}

        assert {:error, {:worker_heartbeat_unsupported, msg}} =
                 CapabilityErrors.translate_http(
                   cmd,
                   {:error, %{"message" => "ERR unknown command '#{name}'"}}
                 )

        assert msg =~ "requires ferricstore2 0.2.18 or newer"
      end
    end

    test "executes typed worker commands when server advertises worker_heartbeat" do
      %{client: client} =
        start_client(startup(true), fn
          %{opcode: @heartbeat_op, payload: %{"partition_keys" => keys}} ->
            %{
              "assigned_partitions" => Enum.take(keys, 2),
              "epoch" => 42,
              "settling" => false,
              "workers" => 2
            }

          %{opcode: @leave_op} ->
            "OK"

          %{opcode: @workers_op} ->
            %{
              "count" => 1,
              "epoch" => 42,
              "settling" => false,
              "workers" => [%{"worker" => "gpu-1", "expires_in_ms" => 25_000, "assigned" => 2}]
            }

          _other ->
            "OK"
        end)

      assert %{assigned_partitions: ["a", "b"], epoch: 42, settling: false, workers: 2} =
               Flow.worker_heartbeat(client, "render", "gpu-1", ["a", "b", "c"], ttl_ms: 15_000)

      assert %{
               count: 1,
               epoch: 42,
               settling: false,
               workers: [%{worker: "gpu-1", expires_in_ms: 25_000, assigned: 2}]
             } = Flow.list_workers(client, "render", limit: 10)

      assert "OK" == Flow.worker_leave(client, "render", "gpu-1")
    end
  end

  describe "worker_pool opt-in on Queue.Worker and Workflow.Worker" do
    test "workers without worker_pool send zero heartbeat commands" do
      %{client: client} = start_client(startup(true))

      worker =
        start_supervised!(
          {QueueWorker,
           queue: Queue.new(client, "gen"),
           mode: :pull,
           poll_interval: 10,
           handler: fn _job -> :ok end}
        )

      assert_receive {:native_server_request, %{opcode: @claim_due}}, 1_000
      refute_received {:native_server_request, %{opcode: @heartbeat_op}}
      QueueWorker.stop(worker)
      refute_receive {:native_server_request, %{opcode: @leave_op}}, 100
    end

    test "refuses combining worker_pool with explicit prefer_partitions" do
      %{client: client} = start_client(startup(true))

      assert {:error, {:conflicting_option, :worker_pool, :prefer_partitions}} =
               QueueWorker.start_link(
                 queue: Queue.new(client, "gen"),
                 handler: fn _job -> :ok end,
                 claim_opts: [prefer_partitions: ["a"]],
                 worker_pool: [pool: "render", partition_keys: ["a", "b"]]
               )

      assert {:error, {:conflicting_option, :worker_pool, :prefer_partitions}} =
               WorkflowWorker.start_link(
                 workflow: Workflow.new(client, "gen"),
                 handlers: %{"queued" => fn _job -> :complete end},
                 claim_opts: [prefer_partitions: ["a"]],
                 worker_pool: [pool: "render", partition_keys: ["a", "b"]]
               )
    end

    test "fails fast on older servers without worker_heartbeat" do
      %{client: client} = start_client(startup(false))

      assert {:error, %FerricStore.Error{raw: {:worker_heartbeat_unsupported, msg}}} =
               QueueWorker.start_link(
                 queue: Queue.new(client, "gen"),
                 handler: fn _job -> :ok end,
                 worker_pool: [pool: "render", partition_keys: ["a", "b"]]
               )

      assert msg =~ "requires ferricstore2 0.2.18 or newer"

      assert {:error, %FerricStore.Error{raw: {:worker_heartbeat_unsupported, msg2}}} =
               WorkflowWorker.start_link(
                 workflow: Workflow.new(client, "gen"),
                 handlers: %{"queued" => fn _job -> :complete end},
                 worker_pool: [pool: "render", partition_keys: ["a", "b"]]
               )

      assert msg2 =~ "requires ferricstore2 0.2.18 or newer"
    end

    @tag capture_log: true
    test "handles settling, unchanged epoch adoption, periodic failure tolerance, slicing, and drain leave" do
      # Sequence of heartbeat answers:
      # 1. initial (settling: true, no prior) -> adopt ["p-1".."p-10"]
      # 2. periodic (settling: true, has prior) -> KEEP ["p-1".."p-10"], ignore ["p-99"]
      # 3. periodic (settling: false, SAME epoch: 10) -> ADOPT ["p-20", "p-21"]!
      # 4. periodic (error) -> KEEP ["p-20", "p-21"], keep claiming!
      {:ok, seq} =
        Agent.start_link(fn ->
          [
            {:ok,
             %{
               "assigned_partitions" => for(i <- 1..10, do: "p-#{i}"),
               "epoch" => 10,
               "settling" => true,
               "workers" => 1
             }},
            {:ok,
             %{
               "assigned_partitions" => ["p-99"],
               "epoch" => 10,
               "settling" => true,
               "workers" => 2
             }},
            {:ok,
             %{
               "assigned_partitions" => ["p-20", "p-21"],
               "epoch" => 10,
               "settling" => false,
               "workers" => 2
             }},
            {:error, "ERR temporary blip"}
          ]
        end)

      test_pid = self()
      {:ok, claims_log} = Agent.start_link(fn -> [] end)

      %{client: client} =
        start_client(startup(true), fn
          %{opcode: @heartbeat_op, payload: payload} ->
            send(test_pid, {:hb_worker_name, payload["worker"]})

            case Agent.get_and_update(seq, fn
                   [last] -> {last, [last]}
                   [head | tail] -> {head, tail}
                 end) do
              {:ok, reply} -> reply
              {:error, msg} -> {:reply, msg, status: 1}
            end

          %{opcode: @claim_due, payload: payload} ->
            Agent.update(claims_log, &[payload["prefer_partitions"] | &1])
            []

          %{opcode: @leave_op} ->
            # Leave returns an error: worker drain MUST swallow it and succeed!
            send(test_pid, :leave_received)
            {:reply, "ERR transient leave error", status: 1}

          _other ->
            "OK"
        end)

      # 8 preferred states -> slice cap = min(16, div(64, 8)) = 8!
      eight_states = for i <- 1..8, do: "s-#{i}"

      worker =
        start_supervised!(
          {WorkflowWorker,
           workflow: Workflow.new(client, "page"),
           poll_interval: 15,
           claim_opts: [partition_key: :any, prefer_states: eight_states],
           worker_pool: [
             pool: "page-pool",
             partition_keys: for(i <- 1..25, do: "p-#{i}"),
             ttl_ms: 1_000,
             leave_timeout: 500
           ],
           handlers: Map.new(eight_states, fn s -> {s, fn _job -> :complete end} end)}
        )

      # Unique default worker name was generated
      assert_receive {:hb_worker_name, generated_name}, 1_000
      assert String.starts_with?(generated_name, "elixir-workflow:")

      # Initial settling=true adopted and sliced to 8 (not 10!)
      eventually(fn ->
        seen = Agent.get(claims_log, & &1)
        expected = for i <- 1..8, do: "p-#{i}"
        assert expected in seen
      end)

      # After ~333ms: beat #2 (settling: true) must NOT adopt ["p-99"]
      # After ~666ms: beat #3 (settling: false, SAME epoch: 10) MUST adopt ["p-20", "p-21"]!
      eventually(
        fn ->
          seen = Agent.get(claims_log, & &1)
          refute ["p-99"] in seen
          assert ["p-20", "p-21"] in seen
        end,
        2_000
      )

      # After ~1000ms: beat #4 fails, worker stays alive and keeps claiming with ["p-20", "p-21"]
      Process.sleep(450)
      assert Process.alive?(worker)
      assert hd(Agent.get(claims_log, & &1)) == ["p-20", "p-21"]

      # Clean drain: stops keeper, sends FLOW.WORKER_LEAVE, swallows leave error!
      assert {:ok, %{released: 0, timed_out: false}} = WorkflowWorker.drain(worker)
      assert_receive :leave_received, 1_000
    end

    test "push worker opens replacement with 0 credits, delays old unsubscribe until credits drain, and never drops old-sub jobs" do
      {:ok, beats} =
        Agent.start_link(fn ->
          [
            %{
              "assigned_partitions" => ["p-a"],
              "epoch" => 1,
              "settling" => false,
              "workers" => 1
            },
            %{"assigned_partitions" => ["p-b"], "epoch" => 2, "settling" => false, "workers" => 2}
          ]
        end)

      test_pid = self()
      {:ok, sub_events} = Agent.start_link(fn -> [] end)

      %{client: client, url: url} =
        start_client(startup(true), fn
          %{opcode: @heartbeat_op} ->
            Agent.get_and_update(beats, fn
              [last] -> {last, [last]}
              [head | tail] -> {head, tail}
            end)

          %{opcode: @subscribe, payload: body, socket: socket} ->
            <<0xA1, sub_id::64, credits::32, _rest::binary>> = body
            Agent.update(sub_events, &(&1 ++ [{:subscribe, sub_id, credits, body}]))

            if sub_id == 1 do
              # Push 1 of the 2 initial credits on sub_id 1; 1 credit stays open on sub 1.
              spawn(fn ->
                Process.sleep(20)
                :gen_tcp.send(socket, push_batch_frame(1, [["job-old-1", "p-a", "l1", 1]]))
              end)
            end

            if sub_id == 2 do
              # Sub 1 had initial_credits=2, received job-old-1 (-1) and got +1 granted before
              # resubscribe, so sub 1 entered draining with 2 remaining credits. Sending 2 jobs on
              # sub 1 drains its credits to 0 and triggers UNSUBSCRIBE(1).
              spawn(fn ->
                :gen_tcp.send(
                  socket,
                  push_batch_frame(1, [
                    ["job-old-inflight-1", "p-a", "l2", 2],
                    ["job-old-inflight-2", "p-a", "l3", 3]
                  ])
                )

                Process.sleep(40)
                :gen_tcp.send(socket, push_batch_frame(2, [["job-new-1", "p-b", "l4", 4]]))
              end)
            end

            "OK"

          %{opcode: 0x025E, payload: <<0xA2, sub_id::64, granted::32>>} ->
            Agent.update(sub_events, &(&1 ++ [{:credit, sub_id, granted}]))
            :noreply

          %{opcode: @unsubscribe, payload: <<0xA3, sub_id::64>>} ->
            Agent.update(sub_events, &(&1 ++ [{:unsubscribe, sub_id}]))
            "OK"

          %{opcode: op} when op in [@complete, @complete_many, @release_many] ->
            "OK"

          %{opcode: @leave_op} ->
            send(test_pid, :push_leave_sent)
            "OK"

          _other ->
            "OK"
        end)

      worker =
        start_supervised!(
          {QueueWorker,
           queue: Queue.new(client, "render"),
           target: url,
           mode: :push,
           batch_size: 4,
           initial_credits: 2,
           claim_opts: [partition_key: :any, payload: false, include_record: false],
           worker_pool: [
             pool: "render",
             worker: "gpu-push-1",
             partition_keys: ["p-a", "p-b"],
             ttl_ms: 1_000
           ],
           handler: fn job ->
             send(test_pid, {:handled, job["id"]})
             :ok
           end}
        )

      assert_receive {:handled, "job-old-1"}, 2_000
      assert_receive {:handled, "job-old-inflight-1"}, 2_000
      assert_receive {:handled, "job-old-inflight-2"}, 2_000
      assert_receive {:handled, "job-new-1"}, 2_000

      eventually(fn ->
        events = Agent.get(sub_events, & &1)

        assert {:subscribe, 1, 2, body1} =
                 Enum.find(events, &match?({:subscribe, 1, _, _}, &1))

        assert {:subscribe, 2, 0, body2} =
                 Enum.find(events, &match?({:subscribe, 2, _, _}, &1))

        assert String.ends_with?(body1, <<1::32, 3::32, "p-a">>)
        assert String.ends_with?(body2, <<1::32, 3::32, "p-b">>)

        sub2_idx = Enum.find_index(events, &match?({:subscribe, 2, 0, _}, &1))
        unsub1_idx = Enum.find_index(events, &(&1 == {:unsubscribe, 1}))
        assert is_integer(unsub1_idx) and unsub1_idx > sub2_idx
        assert {:credit, 2, 2} in events
      end)

      # Clean drain releases/completes first, then leaves pool
      assert {:ok, %{released: 0, timed_out: false}} = QueueWorker.drain(worker)
      assert_receive :push_leave_sent, 1_000
    end

    test "drain releases held jobs BEFORE sending FLOW.WORKER_LEAVE" do
      test_pid = self()
      {:ok, order} = Agent.start_link(fn -> [] end)

      %{client: client} =
        start_client(startup(true), fn
          %{opcode: @heartbeat_op} ->
            %{"assigned_partitions" => ["p-a"], "epoch" => 1, "settling" => false, "workers" => 1}

          %{opcode: @claim_due} ->
            if Agent.get(order, &(:claimed in &1)) do
              []
            else
              Agent.update(order, &(&1 ++ [:claimed]))

              [
                %{
                  "id" => "held-1",
                  "partition_key" => "p-a",
                  "lease_token" => "l1",
                  "fencing_token" => 1,
                  "state" => "running",
                  "run_state" => "queued"
                },
                %{
                  "id" => "held-2",
                  "partition_key" => "p-a",
                  "lease_token" => "l2",
                  "fencing_token" => 1,
                  "state" => "running",
                  "run_state" => "queued"
                }
              ]
            end

          %{opcode: @release_many} ->
            Agent.update(order, &(&1 ++ [:released]))
            ["OK"]

          %{opcode: @complete_many} ->
            Agent.update(order, &(&1 ++ [:completed]))
            "OK"

          %{opcode: @leave_op} ->
            Agent.update(order, &(&1 ++ [:left]))
            "OK"

          _other ->
            "OK"
        end)

      worker =
        start_supervised!(
          {QueueWorker,
           queue: Queue.new(client, "render"),
           mode: :pull,
           concurrency: 1,
           batch_size: 2,
           poll_interval: 10,
           worker_pool: [pool: "render", worker: "w-drain", partition_keys: ["p-a"]],
           handler: fn job ->
             send(test_pid, {:in_handler, job["id"], self()})
             receive do: (:finish -> :ok)
           end}
        )

      assert_receive {:in_handler, "held-1", handler_pid}, 2_000
      drain_task = Task.async(fn -> QueueWorker.drain(worker, reason: "deploy") end)
      Process.sleep(50)
      send(handler_pid, :finish)
      assert {:ok, %{released: 1, timed_out: false}} = Task.await(drain_task, 2_000)

      events = Agent.get(order, & &1)
      # Both release (for unstarted held-2) and complete (for held-1) happened BEFORE leave!
      assert Enum.find_index(events, &(&1 == :released)) < Enum.find_index(events, &(&1 == :left))

      assert Enum.find_index(events, &(&1 == :completed)) <
               Enum.find_index(events, &(&1 == :left))
    end

    test "refused push pool switch keeps old sub running, retries once per heartbeat, logs once per streak, and recovers when room opens" do
      unique_type = "refused-pool-#{System.unique_integer([:positive])}"

      {:ok, control} =
        Agent.start_link(fn ->
          %{assigned: ["p-a"], refuse_subscribe: false, attempts: [], socket: nil}
        end)

      test_pid = self()

      %{client: client, url: url} =
        start_client(startup(true), fn
          %{opcode: @heartbeat_op} ->
            assigned = Agent.get(control, & &1.assigned)

            %{
              "assigned_partitions" => assigned,
              "epoch" => 1,
              "settling" => false,
              "workers" => 2
            }

          %{opcode: @subscribe, payload: body, socket: socket} ->
            <<0xA1, sub_id::64, credits::32, _rest::binary>> = body

            refuse? =
              Agent.get_and_update(control, fn state ->
                next = %{
                  state
                  | socket: socket,
                    attempts: state.attempts ++ [{sub_id, credits, body}]
                }

                {state.refuse_subscribe, next}
              end)

            if refuse? do
              {:reply,
               %{
                 "code" => "error",
                 "message" => "ERR too many active push subscriptions",
                 "retry_after_ms" => 0,
                 "retryable" => false,
                 "safe_to_retry" => false
               }, status: 1}
            else
              "OK"
            end

          %{opcode: 0x025E, flags: flags} ->
            if Bitwise.band(flags, Protocol.flag_no_reply()) != 0, do: :noreply, else: "OK"

          %{opcode: op}
          when op in [@unsubscribe, @complete, @complete_many, @release_many, @leave_op] ->
            "OK"

          _other ->
            "OK"
        end)

      log =
        capture_log(fn ->
          worker =
            start_supervised!(
              {QueueWorker,
               queue: Queue.new(client, unique_type),
               target: url,
               mode: :push,
               batch_size: 2,
               initial_credits: 2,
               claim_opts: [partition_key: :any, payload: false, include_record: false],
               worker_pool: [
                 pool: "refused-pool",
                 worker: "gpu-refused-1",
                 partition_keys: ["p-a", "p-b", "p-c"],
                 ttl_ms: 1_000
               ],
               handler: fn job ->
                 send(test_pid, {:handled_refused, job["id"]})
                 :ok
               end}
            )

          sub = :sys.get_state(worker).subscription
          assert :sys.get_state(sub).subscription_id == 1

          # Start refusing switches and change pool assignment to ["p-b"].
          Agent.update(control, &%{&1 | refuse_subscribe: true, assigned: ["p-b"]})

          # Wait across ~3 heartbeats (ttl_ms=1000 -> interval=333ms).
          eventually(
            fn ->
              attempts = Agent.get(control, & &1.attempts)
              assert length(attempts) >= 4
            end,
            2_500
          )

          attempts_while_refused = Agent.get(control, & &1.attempts)
          # 1 initial + 3..5 heartbeat retries (bounded, never a tight spin loop!).
          assert length(attempts_while_refused) in 4..7
          # Every attempted subscription id is strictly monotonic (never reused!).
          ids_tried = Enum.map(attempts_while_refused, &elem(&1, 0))
          assert ids_tried == Enum.uniq(ids_tried)
          assert :sys.get_state(sub).subscription_id == 1
          assert :sys.get_state(worker).push_resubscribe_warned == true

          # Old subscription 1 must stay alive and keep delivering jobs while refused!
          socket = Agent.get(control, & &1.socket)
          :ok = :gen_tcp.send(socket, push_batch_frame(1, [["still-alive-1", "p-a", "l1", 1]]))
          assert_receive {:handled_refused, "still-alive-1"}, 2_000

          # Room opens up -> worker retries on next heartbeat, switches cleanly, resets warned flag!
          Agent.update(control, &%{&1 | refuse_subscribe: false})

          eventually(
            fn ->
              assert :sys.get_state(sub).subscription_id > 1
              assert :sys.get_state(worker).push_resubscribe_warned == false
            end,
            2_000
          )

          switched_id = :sys.get_state(sub).subscription_id
          {_id, 0, body_ok} = List.last(Agent.get(control, & &1.attempts))
          assert String.ends_with?(body_ok, <<1::32, 3::32, "p-b">>)

          # Trigger a SECOND consecutive refusal streak for ["p-c"] to verify warning flag reset!
          count_before_streak2 = length(Agent.get(control, & &1.attempts))
          Agent.update(control, &%{&1 | refuse_subscribe: true, assigned: ["p-c"]})

          eventually(
            fn ->
              assert length(Agent.get(control, & &1.attempts)) >= count_before_streak2 + 2
            end,
            2_000
          )

          assert :sys.get_state(sub).subscription_id == switched_id
          assert :sys.get_state(worker).push_resubscribe_warned == true

          # Allow recovery for ["p-c"] too.
          Agent.update(control, &%{&1 | refuse_subscribe: false})

          eventually(
            fn ->
              assert :sys.get_state(sub).subscription_id > switched_id
              assert :sys.get_state(worker).push_resubscribe_warned == false
            end,
            2_000
          )

          assert {:ok, %{released: 0, timed_out: false}} = QueueWorker.drain(worker)
        end)

      # Exact 1 warning for streak 1 + exact 1 warning for streak 2 = exact 2 warnings total!
      matches =
        Regex.scan(
          ~r/push resubscribe failed for "#{Regex.escape(unique_type)}"/,
          log
        )

      assert length(matches) == 2
    end

    test "deferred push pool switch failure logs once and recovers on subsequent heartbeat" do
      unique_type = "deferred-pool-#{System.unique_integer([:positive])}"

      {:ok, control} =
        Agent.start_link(fn ->
          %{assigned: ["p-a"], refuse_subscribe: false, sub_count: 0, socket: nil}
        end)

      %{client: client, url: url} =
        start_client(startup(true), fn
          %{opcode: @heartbeat_op} ->
            %{
              "assigned_partitions" => Agent.get(control, & &1.assigned),
              "epoch" => 1,
              "settling" => false,
              "workers" => 2
            }

          %{opcode: @subscribe, payload: <<0xA1, sub_id::64, _rest::binary>>, socket: socket} ->
            refuse? =
              Agent.get_and_update(control, fn state ->
                {state.refuse_subscribe,
                 %{state | socket: socket, sub_count: state.sub_count + 1}}
              end)

            if refuse? and sub_id >= 3 do
              {:reply, "ERR too many active push subscriptions", status: 1}
            else
              "OK"
            end

          %{opcode: 0x025E, flags: flags} ->
            if Bitwise.band(flags, Protocol.flag_no_reply()) != 0, do: :noreply, else: "OK"

          %{opcode: op}
          when op in [@unsubscribe, @complete, @complete_many, @release_many, @leave_op] ->
            "OK"

          _other ->
            "OK"
        end)

      log =
        capture_log(fn ->
          worker =
            start_supervised!(
              {QueueWorker,
               queue: Queue.new(client, unique_type),
               target: url,
               mode: :push,
               batch_size: 1,
               initial_credits: 1,
               claim_opts: [
                 partition_key: :any,
                 payload: false,
                 include_record: false,
                 max_draining_subscriptions: 1
               ],
               worker_pool: [
                 pool: "deferred-pool",
                 worker: "gpu-def-1",
                 partition_keys: ["p-a", "p-b", "p-c"],
                 ttl_ms: 1_000
               ],
               handler: fn _job -> :ok end}
            )

          sub = :sys.get_state(worker).subscription
          assert :sys.get_state(sub).subscription_id == 1

          # Switch once to ["p-b"] -> sub 1 (1 credit) fills the single draining slot;
          # sub 2 becomes active with 0 credits, then grant 1 credit so sub 2 holds active_credits=1.
          Agent.update(control, &%{&1 | assigned: ["p-b"]})

          eventually(fn ->
            assert :sys.get_state(sub).subscription_id == 2
          end)

          assert :ok = PushSubscription.grant_credits(sub, 1, no_reply: false)

          # Now draining is full (%{1 => 1}) and active sub 2 has 1 credit.
          # Refuse subscribes and change assignment to ["p-c"] -> worker defers the switch!
          Agent.update(control, &%{&1 | refuse_subscribe: true, assigned: ["p-c"]})

          eventually(fn ->
            assert :sys.get_state(sub).pending_resubscribe != nil
            assert match?({:pending, _}, :sys.get_state(worker).push_preference)
          end)

          # Drain sub 1 so apply_pending fires and gets refused by server!
          socket = Agent.get(control, & &1.socket)
          :ok = :gen_tcp.send(socket, push_batch_frame(1, [["drain-1", "p-a", "l1", 1]]))

          eventually(
            fn ->
              assert :sys.get_state(sub).draining == %{}
              assert :sys.get_state(sub).pending_resubscribe == nil
              assert :sys.get_state(worker).push_resubscribe_warned == true
            end,
            2_000
          )

          # Hold for another refused heartbeat -> must NOT log a second warning!
          Process.sleep(500)
          assert :sys.get_state(sub).subscription_id == 2

          # Allow switches -> next heartbeat recovers cleanly!
          Agent.update(control, &%{&1 | refuse_subscribe: false})

          eventually(
            fn ->
              assert :sys.get_state(sub).subscription_id > 2
              assert :sys.get_state(worker).push_resubscribe_warned == false
            end,
            2_000
          )

          assert {:ok, %{released: 0, timed_out: false}} = QueueWorker.drain(worker)
        end)

      matches =
        Regex.scan(~r/push resubscribe failed for "#{Regex.escape(unique_type)}"/, log)

      assert length(matches) == 1
    end
  end

  describe "PoolKeeperConfig naming and PoolKeeper settling/error resilience" do
    test "generates cryptographically random UTF-8-safe names unless explicit worker is given" do
      names = for _ <- 1..20, do: PoolKeeperConfig.unique_worker_name("render")
      assert length(Enum.uniq(names)) == 20

      for name <- names do
        assert Regex.match?(~r/\Arender:[0-9a-f]{16}\z/, name)
        refute name =~ "nonode@nohost"
        assert byte_size(name) <= 256
      end

      assert Regex.match?(
               ~r/\Aelixir-worker:[0-9a-f]{16}\z/,
               PoolKeeperConfig.unique_worker_name("")
             )

      assert Regex.match?(
               ~r/\Aelixir-worker:[0-9a-f]{16}\z/,
               PoolKeeperConfig.unique_worker_name(nil)
             )

      # Multibyte UTF-8 prefixes (2-byte, 3-byte, 4-byte codepoints) never split a codepoint
      for prefix <- [
            String.duplicate("é", 150),
            String.duplicate("日", 100),
            String.duplicate("🚀", 80),
            "a" <> String.duplicate("é", 140),
            String.duplicate("x", 300)
          ] do
        generated = PoolKeeperConfig.unique_worker_name(prefix)
        assert String.valid?(generated), "invalid UTF-8 produced: #{inspect(generated)}"
        assert byte_size(generated) <= 256
        assert Regex.match?(~r/:[0-9a-f]{16}\z/, generated)
      end

      # Explicit worker in worker_pool is used verbatim; invalid explicit worker is rejected
      assert {:ok, %{worker: "explicit-gpu-7"}} =
               PoolKeeperConfig.parse(self(), self(), "render", [],
                 pool: "p",
                 worker: "explicit-gpu-7",
                 partition_keys: ["k1"]
               )

      assert {:error, {:invalid_option, :worker_pool, {:invalid_worker, ""}}} =
               PoolKeeperConfig.parse(self(), self(), "render", [],
                 pool: "p",
                 worker: "",
                 partition_keys: ["k1"]
               )

      assert {:error, {:invalid_option, :worker_pool, {:invalid_worker, false}}} =
               PoolKeeperConfig.parse(self(), self(), "render", [],
                 pool: "p",
                 worker: false,
                 partition_keys: ["k1"]
               )
    end

    @tag capture_log: true
    test "PoolKeeper adopts settling: true when current assigned is [] even after an earlier [] and survives unexpected heartbeat exits" do
      {:ok, seq} =
        Agent.start_link(fn ->
          [
            # 1. initial: assigned ["p-1"]
            {:ok,
             %{
               "assigned_partitions" => ["p-1"],
               "epoch" => 1,
               "settling" => false,
               "workers" => 1
             }},
            # 2. periodic: settling=false assigns [] (e.g., all partitions moved away)
            {:ok,
             %{
               "assigned_partitions" => [],
               "epoch" => 2,
               "settling" => false,
               "workers" => 2
             }},
            # 3. periodic: settling=true while current is [] MUST adopt ["p-2"]!
            {:ok,
             %{
               "assigned_partitions" => ["p-2"],
               "epoch" => 3,
               "settling" => true,
               "workers" => 2
             }},
            # 4. periodic: unexpected malformed reply / error must not crash PoolKeeper!
            {:reply, "ERR transient surprise", status: 1}
          ]
        end)

      %{client: client} =
        start_client(startup(true), fn
          %{opcode: @heartbeat_op} ->
            case Agent.get_and_update(seq, fn
                   [last] -> {last, [last]}
                   [head | tail] -> {head, tail}
                 end) do
              {:ok, reply} -> reply
              {:reply, msg, opts} -> {:reply, msg, opts}
            end

          _other ->
            "OK"
        end)

      {:ok, {keeper_pid, _table} = handle} =
        PoolKeeper.maybe_start_link(
          client,
          self(),
          "w",
          [],
          worker_pool: [pool: "p", partition_keys: ["p-1", "p-2"], ttl_ms: 1_000]
        )

      assert PoolKeeper.assigned_partitions(handle) == ["p-1"]

      assert_receive {:ferricstore_pool_assignment, []}, 1_500
      assert PoolKeeper.assigned_partitions(handle) == []

      assert_receive {:ferricstore_pool_assignment, ["p-2"]}, 1_500
      assert PoolKeeper.assigned_partitions(handle) == ["p-2"]

      # Survives error on beat #4 and keeps ["p-2"]
      Process.sleep(450)
      assert Process.alive?(keeper_pid)
      assert PoolKeeper.assigned_partitions(handle) == ["p-2"]

      # Survives an exit when client dies during a periodic heartbeat!
      FerricStore.close(client)
      send(keeper_pid, :heartbeat)
      Process.sleep(100)
      assert Process.alive?(keeper_pid)
      assert PoolKeeper.assigned_partitions(handle) == ["p-2"]

      PoolKeeper.leave_and_stop(handle)
    end
  end

  defp push_batch_frame(sub_id, rows) do
    encoded_rows =
      Enum.map(rows, fn [id, pk, lease, fence] ->
        <<byte_size(id)::32, id::binary, byte_size(pk)::32, pk::binary, byte_size(lease)::32,
          lease::binary, fence::signed-64>>
      end)

    # status 0, tag 0x8B (push batch), sub_id u64, kind 0 (jobs), count u32, rows
    body = IO.iodata_to_binary([<<0::16, 0x8B, sub_id::64, 0, length(rows)::32>> | encoded_rows])
    <<"FSNP", 0x81, 0x02, 0::32, @push_batch::16, 0::64, byte_size(body)::32, body::binary>>
  end

  defp startup(heartbeat?) do
    path = ["capabilities", "response_codecs", "compact_response_opcodes"]

    NativeServer.startup_payload()
    |> update_in(path, fn codecs ->
      Map.merge(codecs, %{
        "flow_complete_and_claim_v1" => [0x025C],
        "flow_push_batch_v1" => [@push_batch]
      })
    end)
    |> put_in(["capabilities", "claim_preference"], true)
    |> put_in(["capabilities", "claim_state_preference"], true)
    |> put_in(["capabilities", "worker_heartbeat"], heartbeat?)
  end

  defp start_client(startup, handler \\ fn _req -> "OK" end) do
    {:ok, port_holder} = Agent.start_link(fn -> nil end)

    response_fun = fn request ->
      case request.opcode do
        opcode when opcode in [0x0001, 0x000C] -> startup
        0x0007 -> NativeServer.topology_payload(Agent.get(port_holder, & &1))
        _other -> handler.(request)
      end
    end

    {:ok, server} = NativeServer.start_link(owner: self(), response_fun: response_fun)
    port = NativeServer.port(server)
    Agent.update(port_holder, fn _ -> port end)
    url = "ferric://127.0.0.1:#{port}"
    {:ok, client} = FerricStore.start_link(url: url)
    on_exit(fn -> FerricStore.close(client) end)
    %{client: client, url: url, server: server}
  end

  defp eventually(fun, timeout_ms \\ 1_000) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_eventually(fun, deadline)
  end

  defp do_eventually(fun, deadline) do
    fun.()
  rescue
    error in [ExUnit.AssertionError] ->
      if System.monotonic_time(:millisecond) < deadline do
        Process.sleep(15)
        do_eventually(fun, deadline)
      else
        reraise error, __STACKTRACE__
      end
  end
end
