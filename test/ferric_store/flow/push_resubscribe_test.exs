defmodule FerricStore.Flow.PushResubscribeTest do
  # Unit tests for per-subscription credit accounting across PushSubscription.resubscribe/3:
  # 0-credit replacement, delayed unsubscribe, immediate unsubscribe at 0 credits,
  # early server termination credit transfer, draining cap deferral, and full teardown.
  use ExUnit.Case, async: true

  alias FerricStore.{Flow, Protocol}
  alias FerricStore.Flow.PushSubscription
  alias FerricStore.Test.NativeServer
  import ExUnit.CaptureLog

  @subscribe 0x025D
  @credit 0x025E
  @unsubscribe 0x025F
  @push_batch 0x0260

  test "opens replacement with 0 credits, routes grants to active, and unsubscribes old only when its credits reach 0" do
    {:ok, events} = Agent.start_link(fn -> [] end)
    %{url: url} = start_server(events)

    {:ok, sub} =
      Flow.open_push_subscription(url, "render",
        worker: "w1",
        partition_key: :any,
        prefer_partitions: ["p-a"],
        initial_credits: 3,
        max_batch: 2
      )

    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000

    # Deliver 1 of 3 initial credits on sub 1 -> 2 credits remain on sub 1.
    push_jobs(socket, 1, [["j1", "p-a", "l1", 1]])
    assert {:ok, [%{"id" => "j1"}]} = PushSubscription.recv(sub, 2_000)

    # Resubscribe -> sub 2 opens with 0 credits; sub 1 stays open in draining with 2 credits.
    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-b"]
             )

    state = :sys.get_state(sub)
    assert state.subscription_id == 2
    assert state.active_credits == 0
    assert state.draining == %{1 => 2}

    # Sub 1 must NOT be unsubscribed yet!
    refute {:unsubscribe, 1} in Agent.get(events, & &1)

    # Granting 1 credit goes to active sub 2, NOT sub 1.
    assert :ok = PushSubscription.grant_credits(sub, 1, no_reply: false)
    assert :sys.get_state(sub).active_credits == 1

    # Deliver 1 of the 2 remaining credits on sub 1 -> 1 credit still remains, still NO unsubscribe!
    push_jobs(socket, 1, [["j2", "p-a", "l2", 2]])
    assert {:ok, [%{"id" => "j2"}]} = PushSubscription.recv(sub, 2_000)
    assert :sys.get_state(sub).draining == %{1 => 1}
    refute {:unsubscribe, 1} in Agent.get(events, & &1)

    # Deliver the final credit on sub 1 -> credits hit 0 -> UNSUBSCRIBE(1) sent asynchronously!
    push_jobs(socket, 1, [["j3", "p-a", "l3", 3]])
    assert {:ok, [%{"id" => "j3"}]} = PushSubscription.recv(sub, 2_000)

    eventually(fn ->
      assert {:unsubscribe, 1} in Agent.get(events, & &1)
      assert :sys.get_state(sub).draining == %{}
      assert :sys.get_state(sub).unsubscribing == %{}
    end)

    # Wire check: sub 1 opened with 3, sub 2 opened with 0, credit(2, 1), unsubscribe(1).
    recorded = Agent.get(events, & &1)
    assert {:subscribe, 1, 3} in recorded
    assert {:subscribe, 2, 0} in recorded
    assert {:credit, 2, 1} in recorded

    assert :ok = PushSubscription.close(sub)
  end

  test "unsubscribes old subscription immediately when active already has 0 credits" do
    {:ok, events} = Agent.start_link(fn -> [] end)
    %{url: url} = start_server(events)

    {:ok, sub} =
      Flow.open_push_subscription(url, "render",
        worker: "w1",
        partition_key: :any,
        prefer_partitions: ["p-a"],
        initial_credits: 1,
        max_batch: 1
      )

    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000

    # Consume the single credit so active_credits == 0.
    push_jobs(socket, 1, [["j1", "p-a", "l1", 1]])
    assert {:ok, [%{"id" => "j1"}]} = PushSubscription.recv(sub, 2_000)
    assert :sys.get_state(sub).active_credits == 0

    # Switch while active_credits == 0 -> old sub 1 unsubscribed immediately, draining stays empty.
    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-b"]
             )

    state = :sys.get_state(sub)
    assert state.subscription_id == 2
    assert state.active_credits == 0
    assert state.draining == %{}
    assert {:subscribe, 2, 0} in Agent.get(events, & &1)
    assert {:unsubscribe, 1} in Agent.get(events, & &1)

    assert :ok = PushSubscription.close(sub)
  end

  test "early server termination of a draining subscription keeps subscription alive and transfers remaining credits to active" do
    {:ok, events} = Agent.start_link(fn -> [] end)
    %{url: url} = start_server(events)

    {:ok, sub} =
      Flow.open_push_subscription(url, "render",
        worker: "w1",
        partition_key: :any,
        prefer_partitions: ["p-a"],
        initial_credits: 5,
        max_batch: 2
      )

    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000

    # Deliver 2 of 5 credits on sub 1 -> 3 remaining.
    push_jobs(socket, 1, [["j1", "p-a", "l1", 1], ["j2", "p-a", "l2", 2]])
    assert {:ok, [_, _]} = PushSubscription.recv(sub, 2_000)

    # Switch -> sub 2 active with 0, sub 1 draining with 3.
    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-b"]
             )

    assert :ok = PushSubscription.grant_credits(sub, 2, no_reply: false)
    assert %{subscription_id: 2, active_credits: 2, draining: %{1 => 3}} = :sys.get_state(sub)

    # Server closes draining sub 1 early! Subscription MUST stay open and grant 3 credits to sub 2!
    push_terminated(socket, 1, 1, "server closed draining sub")

    eventually(fn ->
      st = :sys.get_state(sub)
      refute st.closed
      assert st.draining == %{}
      assert st.active_credits == 5
      assert {:credit, 2, 3} in Agent.get(events, & &1)
    end)

    # Duplicate/late termination for unknown sub 1 is a safe no-op (no extra transfer).
    push_terminated(socket, 1, 1, "duplicate")
    Process.sleep(40)
    assert %{closed: false, active_credits: 5} = :sys.get_state(sub)

    # Active sub 2 continues receiving normally.
    push_jobs(socket, 2, [["j3", "p-b", "l3", 3]])
    assert {:ok, [%{"id" => "j3"}]} = PushSubscription.recv(sub, 2_000)
    assert :sys.get_state(sub).active_credits == 4

    assert :ok = PushSubscription.close(sub)
  end

  test "caps draining subscriptions and applies deferred resubscribe automatically when a slot frees" do
    {:ok, events} = Agent.start_link(fn -> [] end)
    %{url: url} = start_server(events)

    {:ok, sub} =
      Flow.open_push_subscription(url, "render",
        worker: "w1",
        partition_key: :any,
        prefer_partitions: ["p-1"],
        initial_credits: 2,
        max_batch: 1,
        max_draining_subscriptions: 2
      )

    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000

    # Switch 1: sub 1 (2 credits) -> draining %{1 => 2}, sub 2 active (0 credits).
    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-2"]
             )

    # Grant 1 credit to sub 2 so it has active_credits = 1.
    assert :ok = PushSubscription.grant_credits(sub, 1, no_reply: false)

    # Switch 2: sub 2 (1 credit) -> draining %{1 => 2, 2 => 1} (at cap 2!), sub 3 active (0).
    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-3"]
             )

    # Grant 1 credit to sub 3 so active_credits = 1 while draining is full (size 2 == cap 2).
    assert :ok = PushSubscription.grant_credits(sub, 1, no_reply: false)

    # Invalid claim_opts are still rejected eagerly even when at cap.
    assert {:error, {:invalid_flow_option, :worker, nil}} =
             PushSubscription.resubscribe(sub, partition_key: :any)

    # Switch 3 & 4 while at cap: deferred and coalesced without blocking or opening sub 4 yet!
    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-4-superseded"]
             )

    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-5-latest"]
             )

    st = :sys.get_state(sub)
    assert st.subscription_id == 3
    assert st.draining == %{1 => 2, 2 => 1}
    assert st.pending_resubscribe != nil
    refute {:subscribe, 4, 0} in Agent.get(events, & &1)

    # Drain sub 2's 1 credit -> UNSUBSCRIBE(2) completes -> deferred switch applies automatically!
    push_jobs(socket, 2, [["j-drain-2", "p-2", "l2", 2]])
    assert {:ok, [%{"id" => "j-drain-2"}]} = PushSubscription.recv(sub, 2_000)

    eventually(fn ->
      st_after = :sys.get_state(sub)
      assert st_after.subscription_id == 4
      assert st_after.active_credits == 0
      assert st_after.draining == %{1 => 2, 3 => 1}
      assert st_after.pending_resubscribe == nil
      assert {:subscribe, 4, 0} in Agent.get(events, & &1)
      assert {:unsubscribe, 2} in Agent.get(events, & &1)
    end)

    # Closing unsubscribes active (4) AND all draining subscriptions (1 and 3)!
    assert :ok = PushSubscription.close(sub)

    eventually(fn ->
      unsubs =
        events
        |> Agent.get(& &1)
        |> Enum.filter(&match?({:unsubscribe, _}, &1))
        |> Enum.map(&elem(&1, 1))
        |> MapSet.new()

      assert MapSet.subset?(MapSet.new([1, 2, 3, 4]), unsubs)
    end)
  end

  test "deferred resubscribe also applies when active credits drop to 0" do
    {:ok, events} = Agent.start_link(fn -> [] end)
    %{url: url} = start_server(events)

    {:ok, sub} =
      Flow.open_push_subscription(url, "render",
        worker: "w1",
        partition_key: :any,
        prefer_partitions: ["p-1"],
        initial_credits: 2,
        max_batch: 1,
        max_draining_subscriptions: 1
      )

    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000

    # Fill the single draining slot with sub 1.
    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-2"]
             )

    assert :ok = PushSubscription.grant_credits(sub, 1, no_reply: false)

    # At cap (draining %{1 => 2}, active 2 with 1 credit) -> deferred!
    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-3"]
             )

    assert :sys.get_state(sub).subscription_id == 2
    assert :sys.get_state(sub).pending_resubscribe != nil

    # Delivering active sub 2's 1 credit brings active_credits to 0 -> deferred switch runs
    # immediately without waiting for sub 1, unsubscribing sub 2!
    push_jobs(socket, 2, [["j-active", "p-2", "l1", 1]])
    assert {:ok, [%{"id" => "j-active"}]} = PushSubscription.recv(sub, 2_000)

    eventually(fn ->
      st = :sys.get_state(sub)
      assert st.subscription_id == 3
      assert st.active_credits == 0
      assert st.draining == %{1 => 2}
      assert st.pending_resubscribe == nil
      assert {:unsubscribe, 2} in Agent.get(events, & &1)
    end)

    assert :ok = PushSubscription.close(sub)
  end

  test "drain returns undelivered jobs from both active and draining subscriptions" do
    {:ok, events} = Agent.start_link(fn -> [] end)
    %{url: url} = start_server(events)

    {:ok, sub} =
      Flow.open_push_subscription(url, "render",
        worker: "w1",
        partition_key: :any,
        prefer_partitions: ["p-1"],
        initial_credits: 2,
        max_batch: 2
      )

    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000

    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-2"]
             )

    assert :ok = PushSubscription.grant_credits(sub, 1, no_reply: false)

    push_jobs(socket, 1, [["old-queued", "p-1", "l1", 1]])
    push_jobs(socket, 2, [["new-queued", "p-2", "l2", 2]])
    Process.sleep(30)

    drained = PushSubscription.drain(sub)
    assert Enum.map(drained, & &1["id"]) == ["old-queued", "new-queued"]
  end

  test "timed-out replacement SUBSCRIBE advances monotonic id, sends best-effort UNSUBSCRIBE, and allows later switches" do
    {:ok, events} = Agent.start_link(fn -> [] end)

    %{url: url} =
      start_custom_server(events, fn
        %{opcode: @subscribe, payload: <<0xA1, sub_id::64, credits::32, _rest::binary>>}
        when sub_id in [2, 4] ->
          Agent.update(events, &(&1 ++ [{:subscribe, sub_id, credits}]))

          # Reply late (140ms) after the caller's 100ms timeout, within the 100ms grace period.
          {:reply_after, 140, "OK"}

        %{opcode: @subscribe, payload: <<0xA1, sub_id::64, credits::32, _rest::binary>>} ->
          Agent.update(events, &(&1 ++ [{:subscribe, sub_id, credits}]))
          "OK"
      end)

    {:ok, sub} =
      Flow.open_push_subscription(url, "render",
        worker: "w1",
        partition_key: :any,
        prefer_partitions: ["p-1"],
        initial_credits: 1,
        max_batch: 1
      )

    # First switch (sub_id=2) times out -> must keep sub 1 active, advance next_subscription_id to 3,
    # and dispatch best-effort async UNSUBSCRIBE(2).
    assert {:error, :timeout} =
             PushSubscription.resubscribe(
               sub,
               [worker: "w1", partition_key: :any, prefer_partitions: ["p-2"]],
               timeout: 100
             )

    st_after_timeout = :sys.get_state(sub)
    assert st_after_timeout.subscription_id == 1
    assert st_after_timeout.next_subscription_id == 3

    eventually(fn ->
      assert {:unsubscribe, 2} in Agent.get(events, & &1)
    end)

    # Next switch MUST use sub_id=3 (never reuse 2) and succeed!
    assert :ok =
             PushSubscription.resubscribe(
               sub,
               [worker: "w1", partition_key: :any, prefer_partitions: ["p-2"]],
               timeout: 2_000
             )

    st_after_ok = :sys.get_state(sub)
    assert st_after_ok.subscription_id == 3
    assert st_after_ok.next_subscription_id == 4

    # A second timeout (sub_id=4) also advances monotonically and cleans up with UNSUBSCRIBE(4).
    assert {:error, :timeout} =
             PushSubscription.resubscribe(
               sub,
               [worker: "w1", partition_key: :any, prefer_partitions: ["p-3"]],
               timeout: 100
             )

    assert :sys.get_state(sub).subscription_id == 3
    assert :sys.get_state(sub).next_subscription_id == 5

    eventually(fn ->
      assert {:unsubscribe, 4} in Agent.get(events, & &1)
    end)

    # Subsequent switch uses sub_id=5 and succeeds cleanly.
    assert :ok =
             PushSubscription.resubscribe(
               sub,
               [worker: "w1", partition_key: :any, prefer_partitions: ["p-3"]],
               timeout: 2_000
             )

    assert :sys.get_state(sub).subscription_id == 5
    assert :sys.get_state(sub).next_subscription_id == 6

    subscribed_ids =
      events
      |> Agent.get(& &1)
      |> Enum.filter(&match?({:subscribe, _, _}, &1))
      |> Enum.map(&elem(&1, 1))

    assert subscribed_ids == [1, 2, 3, 4, 5]
    assert :ok = PushSubscription.close(sub)
  end

  test "definitive server refusal advances monotonic id and does NOT dispatch UNSUBSCRIBE" do
    {:ok, events} = Agent.start_link(fn -> [] end)

    %{url: url} =
      start_custom_server(events, fn
        %{opcode: @subscribe, payload: <<0xA1, 2::64, credits::32, _rest::binary>>} ->
          Agent.update(events, &(&1 ++ [{:subscribe, 2, credits}]))

          {:reply,
           %{
             "code" => "error",
             "message" => "ERR too many active push subscriptions",
             "retry_after_ms" => 0,
             "retryable" => false,
             "safe_to_retry" => false
           }, status: 1}

        %{opcode: @subscribe, payload: <<0xA1, 3::64, credits::32, _rest::binary>>} ->
          Agent.update(events, &(&1 ++ [{:subscribe, 3, credits}]))
          {:reply, "ERR busy", status: 4}

        %{opcode: @subscribe, payload: <<0xA1, sub_id::64, credits::32, _rest::binary>>} ->
          Agent.update(events, &(&1 ++ [{:subscribe, sub_id, credits}]))
          "OK"
      end)

    {:ok, sub} =
      Flow.open_push_subscription(url, "render",
        worker: "w1",
        partition_key: :any,
        prefer_partitions: ["p-1"],
        initial_credits: 1,
        max_batch: 1
      )

    # Status 1 map refusal -> error returned, id 2 never reused, NO UNSUBSCRIBE(2) sent.
    assert {:error, %{"message" => "ERR too many active push subscriptions"}} =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-2"]
             )

    assert %{subscription_id: 1, next_subscription_id: 3} = :sys.get_state(sub)

    # Status 4 (:busy) refusal -> error returned, id 3 never reused, NO UNSUBSCRIBE(3) sent.
    assert {:error, {:busy, "ERR busy"}} =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-2"]
             )

    assert %{subscription_id: 1, next_subscription_id: 4} = :sys.get_state(sub)

    # Next attempt uses sub_id=4 and succeeds cleanly.
    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-2"]
             )

    assert %{subscription_id: 4, next_subscription_id: 5} = :sys.get_state(sub)
    Process.sleep(50)

    recorded = Agent.get(events, & &1)
    refute {:unsubscribe, 2} in recorded
    refute {:unsubscribe, 3} in recorded

    assert :ok = PushSubscription.close(sub)
  end

  test "closed TCP connection during replacement SUBSCRIBE returns error without dispatching UNSUBSCRIBE" do
    {:ok, events} = Agent.start_link(fn -> [] end)

    %{url: url} =
      start_custom_server(events, fn
        %{opcode: @subscribe, payload: <<0xA1, 2::64, credits::32, _rest::binary>>} ->
          Agent.update(events, &(&1 ++ [{:subscribe, 2, credits}]))
          :close

        %{opcode: @subscribe, payload: <<0xA1, sub_id::64, credits::32, _rest::binary>>} ->
          Agent.update(events, &(&1 ++ [{:subscribe, sub_id, credits}]))
          "OK"
      end)

    {:ok, sub} =
      Flow.open_push_subscription(url, "render",
        worker: "w1",
        partition_key: :any,
        prefer_partitions: ["p-1"],
        initial_credits: 1,
        max_batch: 1
      )

    assert {:error, _reason} =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-2"]
             )

    Process.sleep(50)
    refute {:unsubscribe, 2} in Agent.get(events, & &1)
    assert :ok = PushSubscription.close(sub)
  end

  test "deferred resubscribe failure advances monotonic id, logs once per streak, and resets on success" do
    {:ok, events} = Agent.start_link(fn -> [] end)
    {:ok, mode} = Agent.start_link(fn -> :refuse_after_2 end)
    unique_type = "deferred-fail-#{System.unique_integer([:positive])}"

    %{url: url} =
      start_custom_server(events, fn
        %{opcode: @subscribe, payload: <<0xA1, sub_id::64, credits::32, _rest::binary>>} ->
          Agent.update(events, &(&1 ++ [{:subscribe, sub_id, credits}]))

          if Agent.get(mode, & &1) == :refuse_after_2 and sub_id >= 3 do
            {:reply, "ERR too many active push subscriptions", status: 1}
          else
            "OK"
          end
      end)

    {:ok, sub} =
      Flow.open_push_subscription(url, unique_type,
        worker: "w1",
        partition_key: :any,
        prefer_partitions: ["p-1"],
        initial_credits: 2,
        max_batch: 1,
        max_draining_subscriptions: 1
      )

    assert_receive {:native_server_request, %{opcode: @subscribe, socket: socket}}, 2_000

    # Fill the single draining slot with sub 1 (2 credits), active sub 2 gets 2 credits.
    assert :ok =
             PushSubscription.resubscribe(sub,
               worker: "w1",
               partition_key: :any,
               prefer_partitions: ["p-2"]
             )

    assert :ok = PushSubscription.grant_credits(sub, 2, no_reply: false)

    # First deferred switch (at cap) -> when sub 2 drains active credits to 0, sub 3 is refused.
    log =
      capture_log(fn ->
        assert :ok =
                 PushSubscription.resubscribe(sub,
                   worker: "w1",
                   partition_key: :any,
                   prefer_partitions: ["p-3"]
                 )

        push_jobs(socket, 2, [["j1", "p-2", "l1", 1], ["j2", "p-2", "l2", 2]])
        assert {:ok, [_, _]} = PushSubscription.recv(sub, 2_000)

        eventually(fn ->
          st = :sys.get_state(sub)
          assert st.subscription_id == 2
          assert st.next_subscription_id == 4
          assert st.pending_resubscribe == nil
          assert st.deferred_resubscribe_warned == true
        end)

        # Grant 1 credit to sub 2 so it again defers at cap, then drain it -> sub 4 refused too,
        # must NOT emit a second warning during the same consecutive failure streak!
        assert :ok = PushSubscription.grant_credits(sub, 1, no_reply: false)

        assert :ok =
                 PushSubscription.resubscribe(sub,
                   worker: "w1",
                   partition_key: :any,
                   prefer_partitions: ["p-4"]
                 )

        push_jobs(socket, 2, [["j3", "p-2", "l3", 3]])
        assert {:ok, [_]} = PushSubscription.recv(sub, 2_000)

        eventually(fn ->
          st = :sys.get_state(sub)
          assert st.subscription_id == 2
          assert st.next_subscription_id == 5
          assert st.pending_resubscribe == nil
        end)

        # Allow switches again -> immediate switch to sub 5 succeeds and resets warned flag.
        Agent.update(mode, fn _ -> :ok end)

        assert :ok =
                 PushSubscription.resubscribe(sub,
                   worker: "w1",
                   partition_key: :any,
                   prefer_partitions: ["p-5"]
                 )

        assert %{subscription_id: 5, next_subscription_id: 6, deferred_resubscribe_warned: false} =
                 :sys.get_state(sub)
      end)

    matches =
      Regex.scan(~r/deferred push resubscribe failed for "#{Regex.escape(unique_type)}"/, log)

    assert length(matches) == 1
    assert :ok = PushSubscription.close(sub)
  end

  defp start_server(events), do: start_custom_server(events, nil)

  defp start_custom_server(events, custom_subscribe_fun) do
    {:ok, port_holder} = Agent.start_link(fn -> nil end)

    startup =
      NativeServer.startup_payload()
      |> update_in(
        ["capabilities", "response_codecs", "compact_response_opcodes"],
        &Map.put(&1, "flow_push_batch_v1", [@push_batch])
      )
      |> put_in(["capabilities", "claim_preference"], true)
      |> put_in(["capabilities", "claim_state_preference"], true)

    response_fun = fn request ->
      if request.opcode == @subscribe and is_function(custom_subscribe_fun, 1) do
        custom_subscribe_fun.(request)
      else
        handle_server_request(request, startup, port_holder, events)
      end
    end

    {:ok, server} = NativeServer.start_link(owner: self(), response_fun: response_fun)
    port = NativeServer.port(server)
    Agent.update(port_holder, fn _ -> port end)
    %{url: "ferric://127.0.0.1:#{port}", server: server}
  end

  defp handle_server_request(%{opcode: opcode}, startup, _port_holder, _events)
       when opcode in [0x0001, 0x000C],
       do: startup

  defp handle_server_request(%{opcode: 0x0007}, _startup, port_holder, _events),
    do: NativeServer.topology_payload(Agent.get(port_holder, & &1))

  defp handle_server_request(
         %{opcode: @subscribe, payload: <<0xA1, sub_id::64, credits::32, _rest::binary>>},
         _startup,
         _port_holder,
         events
       ) do
    Agent.update(events, &(&1 ++ [{:subscribe, sub_id, credits}]))
    "OK"
  end

  defp handle_server_request(
         %{opcode: @credit, payload: <<0xA2, sub_id::64, credits::32>>, flags: flags},
         _startup,
         _port_holder,
         events
       ) do
    Agent.update(events, &(&1 ++ [{:credit, sub_id, credits}]))
    if Bitwise.band(flags, Protocol.flag_no_reply()) != 0, do: :noreply, else: "OK"
  end

  defp handle_server_request(
         %{opcode: @unsubscribe, payload: <<0xA3, sub_id::64>>},
         _startup,
         _port_holder,
         events
       ) do
    Agent.update(events, &(&1 ++ [{:unsubscribe, sub_id}]))
    "OK"
  end

  defp handle_server_request(_request, _startup, _port_holder, _events), do: "OK"

  defp push_jobs(socket, sub_id, rows) do
    encoded_rows =
      Enum.map(rows, fn [id, pk, lease, fence] ->
        <<byte_size(id)::32, id::binary, byte_size(pk)::32, pk::binary, byte_size(lease)::32,
          lease::binary, fence::signed-64>>
      end)

    body = IO.iodata_to_binary([<<0::16, 0x8B, sub_id::64, 0, length(rows)::32>> | encoded_rows])

    :ok =
      :gen_tcp.send(
        socket,
        <<"FSNP", 0x81, 0x02, 0::32, @push_batch::16, 0::64, byte_size(body)::32, body::binary>>
      )
  end

  defp push_terminated(socket, sub_id, status, message) do
    body = <<0::16, 0x8B, sub_id::64, 1, status::16, byte_size(message)::32, message::binary>>

    :ok =
      :gen_tcp.send(
        socket,
        <<"FSNP", 0x81, 0x02, 0::32, @push_batch::16, 0::64, byte_size(body)::32, body::binary>>
      )
  end

  defp eventually(fun, timeout_ms \\ 1_500) do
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
