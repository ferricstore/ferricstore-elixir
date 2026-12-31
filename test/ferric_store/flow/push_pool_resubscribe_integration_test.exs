defmodule FerricStore.Flow.PushPoolResubscribeIntegrationTest do
  # Live ferricstore2 v0.2.18 integration tests verifying:
  # 1. Push Queue.Worker across repeated worker_pool membership changes never overfills
  #    past initial_credits and leaks zero leased Flows.
  # 2. Rapid raw PushSubscription.resubscribe switches with initial_credits: 1, max_batch: 1
  #    never overfill and leak zero leased Flows.
  # 3. Multiple separate BEAM VMs starting workers with the same base worker name and no
  #    explicit worker_pool :worker register distinct pool members in FLOW.WORKERS.
  # 4. Workflow.Worker with worker_pool shares partitions across multiple workers cleanly.
  use ExUnit.Case, async: false

  alias FerricStore.{Flow, Queue, SDK, Workflow}
  alias FerricStore.Flow.{PushSubscription, Workers}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @moduletag :integration
  @moduletag timeout: 120_000
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")

  setup do
    {:ok, client} = FerricStore.start_link(url: @url)
    {:ok, observer} = FerricStore.start_link(url: @url)

    on_exit(fn ->
      FerricStore.close(observer)
      FerricStore.close(client)
    end)

    suffix = "#{System.os_time()}-#{System.unique_integer([:positive])}"
    {:ok, client: client, observer: observer, suffix: suffix}
  end

  test "Queue.Worker push mode never overfills past initial_credits across 10 pool changes and leaks 0 Flows",
       %{client: client, observer: observer, suffix: suffix} do
    type = "ex-overfill-#{suffix}"
    pool = "pool-overfill-#{suffix}"
    parts = for i <- 1..8, do: "p-#{i}"
    queue = Queue.new(client, type, lease_ms: 60_000)

    # Sized so the worker stays busy across all 10 pool changes (~5.5s at ~50 jobs/s = ~275 jobs)
    # and then naturally completes every single Flow shortly after.
    items =
      for i <- 1..320 do
        %{id: "#{type}-j#{i}", partition_key: Enum.at(parts, rem(i, 8))}
      end

    assert "OK" == Flow.create_many(observer, items, type: type, state: "queued")

    wait_until_settled(observer, pool, parts, 1_200)

    {:ok, worker} =
      QueueWorker.start_link(
        queue: queue,
        concurrency: 4,
        batch_size: 4,
        initial_credits: 8,
        mode: :push,
        target: @url,
        claim_opts: [partition_key: :any, payload: false, include_record: false, lease_ms: 60_000],
        worker_pool: [pool: pool, worker: "w1", partition_keys: parts, ttl_ms: 1_200],
        handler: fn _job ->
          Process.sleep(80)
          :ok
        end
      )

    on_exit(fn ->
      if Process.alive?(worker), do: QueueWorker.stop(worker, 5_000)
      _ = Workers.leave(observer, pool, "other")
    end)

    Process.sleep(300)
    at_start = total_running(observer, type, parts)

    per_change =
      for round <- 1..10 do
        if rem(round, 2) == 1 do
          {:ok, hb} = Workers.heartbeat(observer, pool, "other", parts, ttl_ms: 1_200)
          refute hb.settling
        else
          {:ok, "OK"} = Workers.leave(observer, pool, "other")
        end

        Process.sleep(520)
        total_running(observer, type, parts)
      end

    final_sub_id =
      worker
      |> :sys.get_state()
      |> Map.fetch!(:subscription)
      |> :sys.get_state()
      |> Map.fetch!(:subscription_id)

    max_running = Enum.max([at_start | per_change])

    # Wait for the finite workload to finish completely without forcing an early mid-batch cancel:
    # any Flow leaked during the 10 switches would remain running until its 60s lease expires.
    {after_work_running, after_work_queued} =
      wait_until_idle(observer, type, parts, 15_000)

    assert {:ok, %{released: 0, timed_out: false}} = QueueWorker.drain(worker, timeout: 10_000)
    :ok = QueueWorker.stop(worker)

    final_running = total_running(observer, type, parts)

    assert final_sub_id >= 10,
           "expected >= 10 push subscription switches during 10 pool changes, got sub_id=#{final_sub_id}"

    assert max_running <= 8,
           "push Queue.Worker overfilled beyond initial_credits=8: max_running=#{max_running}, at_start=#{at_start}, sub_id=#{final_sub_id}, per_change=#{inspect(per_change)}"

    assert {after_work_running, after_work_queued} == {0, 0},
           "push Queue.Worker left unfinished or leaked Flows: running=#{after_work_running}, queued=#{after_work_queued}"

    assert final_running == 0,
           "push Queue.Worker leaked leased Flows after drain: final_running=#{final_running}"
  end

  test "rapid PushSubscription.resubscribe with initial_credits=1, max_batch=1 never overfills or leaks Flows",
       %{client: client, observer: observer, suffix: suffix} do
    type = "ex-rapid-sub-#{suffix}"
    parts = for i <- 0..3, do: "p-#{i}"

    for chunk <- Enum.chunk_every(1..400, 200) do
      items =
        Enum.map(chunk, fn i ->
          %{id: "#{type}-#{i}", partition_key: Enum.at(parts, rem(i, 4))}
        end)

      assert "OK" == Flow.create_many(observer, items, type: type, state: "queued")
    end

    {:ok, sub} =
      Flow.open_push_subscription(@url, type,
        worker: "rapid-w",
        partition_key: :any,
        prefer_partitions: ["p-0"],
        lease_ms: 60_000,
        initial_credits: 1,
        max_batch: 1
      )

    switcher =
      Task.async(fn ->
        switch_loop(sub, parts, 1, 0)
      end)

    # Check stationary FLOW.INFO running count while holding each received job (before completing
    # or granting credits) so snapshots across the 4 partitions never race with completions.
    {done, max_running} = consume_and_check_for_ms(client, observer, type, parts, sub, 2_000)

    send(switcher.pid, :stop)
    switches = Task.await(switcher, 5_000)

    # Receive and complete the final 1 in-flight credit without granting more, leaving 0 credits
    # outstanding on the server before closing.
    case PushSubscription.recv(sub, 1_000) do
      {:ok, jobs} ->
        assert Flow.complete_many(client, jobs) in [:ok, "OK"]

      {:error, :timeout} ->
        :ok
    end

    undelivered = PushSubscription.drain(sub)

    if undelivered != [] do
      assert is_list(Flow.release_many(client, undelivered, independent: true, reason: "test"))
    end

    final_running = total_running(observer, type, parts)

    assert done > 0, "expected progress during rapid resubscribes (switches=#{switches})"
    assert switches > 10, "expected many rapid switches, got #{switches}"

    assert max_running <= 1,
           "rapid resubscribe overfilled past initial_credits=1: max_running=#{max_running}, final_running=#{final_running}, switches=#{switches}, done=#{done}"

    assert final_running == 0,
           "rapid resubscribe leaked leased Flows: final_running=#{final_running}, switches=#{switches}, done=#{done}"
  end

  test "three separate BEAM VMs with the same default worker name register 3 distinct pool members",
       %{observer: observer, suffix: suffix} do
    pool = "multi-vm-pool-#{suffix}"
    type = "multi-vm-type-#{suffix}"
    parts = for i <- 1..8, do: "p-#{i}"

    script = """
    {:ok, _} = Application.ensure_all_started(:ferricstore_sdk)
    {:ok, c} = FerricStore.start_link(url: System.fetch_env!("TEST_URL"))
    q = FerricStore.Queue.new(c, System.fetch_env!("TEST_TYPE"), worker: "render")
    {:ok, w} = FerricStore.Queue.Worker.start_link(
      queue: q,
      mode: :pull,
      claim_opts: [partition_key: :any],
      handler: fn _ -> :ok end,
      worker_pool: [
        pool: System.fetch_env!("TEST_POOL"),
        partition_keys: for(i <- 1..8, do: "p-\#{i}"),
        ttl_ms: 30_000
      ]
    )
    IO.puts("READY")
    _ = IO.gets("")
    FerricStore.Queue.Worker.drain(w)
    FerricStore.close(c)
    """

    ebin_args =
      Path.wildcard("_build/#{Mix.env()}/lib/*/ebin")
      |> Enum.flat_map(fn dir -> ["-pa", dir] end)

    env = [
      {~c"TEST_URL", String.to_charlist(@url)},
      {~c"TEST_POOL", String.to_charlist(pool)},
      {~c"TEST_TYPE", String.to_charlist(type)}
    ]

    elixir_exe = System.find_executable("elixir")
    assert is_binary(elixir_exe)

    ports =
      for _ <- 1..3 do
        Port.open({:spawn_executable, elixir_exe}, [
          :binary,
          :exit_status,
          :stderr_to_stdout,
          args: ebin_args ++ ["-e", script],
          env: env
        ])
      end

    on_exit(fn ->
      Enum.each(ports, fn port ->
        if Port.info(port) != nil, do: Port.close(port)
      end)
    end)

    listed = wait_for_pool(observer, pool, 3, 20_000)

    Enum.each(ports, fn port ->
      if Port.info(port) != nil, do: Port.command(port, "stop\n")
    end)

    for port <- ports do
      {output, code} = await_port_exit(port, "", 15_000)
      assert code == 0, "VM subprocess failed (#{code}): #{output}"
    end

    worker_names = Enum.map(listed.workers, & &1.worker)

    assert listed.count == 3,
           "expected FLOW.WORKERS to see 3 distinct BEAM VM workers, saw #{listed.count}: #{inspect(worker_names)}"

    assert length(Enum.uniq(worker_names)) == 3
    assert Enum.all?(worker_names, &String.starts_with?(&1, "render:"))
    assert Enum.sum(Enum.map(listed.workers, & &1.assigned)) == length(parts)
  end

  test "Workflow.Worker shares a worker_pool across 3 workers and leaves 0 Flows running",
       %{client: client, observer: observer, suffix: suffix} do
    pool = "wf-3pool-#{suffix}"
    type = "wf-3type-#{suffix}"
    parts = for i <- 1..9, do: "p-#{i}"
    workflow = Workflow.new(client, type, initial_state: "queued", worker: "wf-shared")
    observer_wf = Workflow.new(observer, type, initial_state: "queued")

    for i <- 1..27 do
      assert "OK" ==
               Workflow.start(observer_wf, "#{type}-#{i}",
                 partition_key: Enum.at(parts, rem(i, 9))
               )
    end

    test_pid = self()

    workers =
      for _ <- 1..3 do
        {:ok, w} =
          WorkflowWorker.start_link(
            workflow: workflow,
            concurrency: 2,
            batch_size: 3,
            poll_interval: 20,
            claim_opts: [partition_key: :any],
            worker_pool: [pool: pool, partition_keys: parts, ttl_ms: 10_000],
            handlers: %{
              "queued" => fn job ->
                send(test_pid, {:wf_done, job["id"]})
                :complete
              end
            }
          )

        w
      end

    on_exit(fn ->
      Enum.each(workers, fn w ->
        if Process.alive?(w), do: WorkflowWorker.stop(w, 5_000)
      end)
    end)

    {:ok, listed} = Workers.list(observer, pool)
    assert listed.count == 3
    assert Enum.sum(Enum.map(listed.workers, & &1.assigned)) == 9

    for _ <- 1..27 do
      assert_receive {:wf_done, _id}, 10_000
    end

    for w <- workers do
      assert {:ok, %{released: 0, timed_out: false}} = WorkflowWorker.drain(w)
      :ok = WorkflowWorker.stop(w)
    end

    assert total_running(observer, type, parts) == 0
    assert {:ok, %{count: 0}} = Workers.list(observer, pool)
  end

  defp switch_loop(sub, parts, index, count) do
    receive do
      :stop -> count
    after
      5 ->
        pref = Enum.at(parts, rem(index, length(parts)))

        _ =
          PushSubscription.resubscribe(sub,
            worker: "rapid-w",
            partition_key: :any,
            prefer_partitions: [pref],
            lease_ms: 60_000
          )

        switch_loop(sub, parts, index + 1, count + 1)
    end
  end

  defp consume_and_check_for_ms(client, observer, type, parts, sub, duration_ms) do
    deadline = System.monotonic_time(:millisecond) + duration_ms
    do_consume_and_check(client, observer, type, parts, sub, deadline, 0, 0)
  end

  defp do_consume_and_check(client, observer, type, parts, sub, deadline, done, max_running) do
    remaining = deadline - System.monotonic_time(:millisecond)

    if remaining <= 0 do
      {done, max_running}
    else
      case PushSubscription.recv(sub, min(remaining, 250)) do
        {:ok, jobs} ->
          running = total_running(observer, type, parts)
          assert Flow.complete_many(client, jobs) in [:ok, "OK"]
          assert :ok = PushSubscription.grant_credits(sub, length(jobs), no_reply: true)

          do_consume_and_check(
            client,
            observer,
            type,
            parts,
            sub,
            deadline,
            done + length(jobs),
            max(max_running, running)
          )

        {:error, :timeout} ->
          do_consume_and_check(client, observer, type, parts, sub, deadline, done, max_running)
      end
    end
  end

  defp wait_until_idle(observer, type, parts, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_until_idle(observer, type, parts, deadline)
  end

  defp do_wait_until_idle(observer, type, parts, deadline) do
    {running, queued} = total_counts(observer, type, parts)

    if (running == 0 and queued == 0) or System.monotonic_time(:millisecond) >= deadline do
      {running, queued}
    else
      Process.sleep(100)
      do_wait_until_idle(observer, type, parts, deadline)
    end
  end

  defp await_port_exit(port, acc, timeout_ms) do
    receive do
      {^port, {:data, chunk}} ->
        await_port_exit(port, acc <> chunk, timeout_ms)

      {^port, {:exit_status, code}} ->
        {acc, code}
    after
      timeout_ms ->
        {acc, :timeout}
    end
  end

  defp wait_for_pool(observer, pool, want, timeout_ms) do
    deadline = System.monotonic_time(:millisecond) + timeout_ms
    do_wait_for_pool(observer, pool, want, deadline)
  end

  defp do_wait_for_pool(observer, pool, want, deadline) do
    {:ok, listed} = Workers.list(observer, pool)

    if listed.count >= want or System.monotonic_time(:millisecond) >= deadline do
      listed
    else
      Process.sleep(100)
      do_wait_for_pool(observer, pool, want, deadline)
    end
  end

  defp wait_until_settled(observer, pool, parts, ttl_ms) do
    deadline = System.monotonic_time(:millisecond) + 10_000
    probe_worker = "settle-probe-#{System.unique_integer([:positive])}"
    do_wait_until_settled(observer, pool, probe_worker, parts, ttl_ms, deadline)
    _ = Workers.leave(observer, pool, probe_worker)
    :ok
  end

  defp do_wait_until_settled(observer, pool, worker, parts, ttl_ms, deadline) do
    {:ok, hb} = Workers.heartbeat(observer, pool, worker, parts, ttl_ms: ttl_ms)

    if not hb.settling or System.monotonic_time(:millisecond) >= deadline do
      :ok
    else
      Process.sleep(100)
      do_wait_until_settled(observer, pool, worker, parts, ttl_ms, deadline)
    end
  end

  defp total_running(observer, type, parts) do
    {running, _queued} = total_counts(observer, type, parts)
    running
  end

  defp total_counts(observer, type, parts) do
    Enum.reduce(parts, {0, 0}, fn p, {running, queued} ->
      {:ok, info} = SDK.command_exec(observer, "FLOW.INFO", [type, "PARTITION", p])
      {running + info["running"], queued + info["queued"]}
    end)
  end
end
