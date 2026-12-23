defmodule FerricStore.Queue.WorkerBatchTest do
  use ExUnit.Case, async: true

  alias FerricStore.{Queue, Workflow}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Queue.WorkerBatch
  alias FerricStore.Test.FlowStore
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  for kind <- [:queue, :workflow] do
    test "#{kind} worker reuses one linked Task.Supervisor across batches and stops it on shutdown" do
      test_pid = self()

      {store, client} =
        FlowStore.start(self(), [{"j1", "queued"}, {"j2", "queued"}, {"j3", "queued"}])

      handler = fn job ->
        [parent | _] = Process.get(:"$ancestors")
        send(test_pid, {:handled, job["id"], parent})
        if unquote(kind) == :queue, do: :ok, else: :complete
      end

      worker =
        case unquote(kind) do
          :queue ->
            start_supervised!(
              Supervisor.child_spec(
                {QueueWorker,
                 queue: Queue.new(client, "email"),
                 handler: handler,
                 batch_size: 1,
                 poll_interval: 5},
                id: {__MODULE__, :queue, make_ref()},
                restart: :temporary
              )
            )

          :workflow ->
            start_supervised!(
              Supervisor.child_spec(
                {WorkflowWorker,
                 workflow: Workflow.new(client, "order"),
                 handlers: %{"queued" => handler},
                 batch_size: 1,
                 poll_interval: 5},
                id: {__MODULE__, :workflow, make_ref()},
                restart: :temporary
              )
            )
        end

      supervisor = :sys.get_state(worker).task_supervisor
      assert is_pid(supervisor) and Process.alive?(supervisor)
      sup_monitor = Process.monitor(supervisor)

      assert_receive {:handled, "j1", ^supervisor}, 2_000
      assert_receive {:handled, "j2", ^supervisor}, 2_000
      assert_receive {:handled, "j3", ^supervisor}, 2_000
      assert :sys.get_state(worker).task_supervisor == supervisor
      assert length(FlowStore.calls(store, :claim_due)) >= 3

      module = if unquote(kind) == :queue, do: QueueWorker, else: WorkflowWorker
      :ok = module.stop(worker)
      assert_receive {:DOWN, ^sup_monitor, :process, ^supervisor, :normal}, 2_000
    end
  end

  test "WorkerBatch.run/2 works without a pre-started supervisor in plan" do
    test_pid = self()
    jobs = for i <- 1..5, do: %{"id" => "job-#{i}"}

    plan = %{
      client: self(),
      concurrency: 3,
      handle: fn job ->
        [parent | _] = Process.get(:"$ancestors")
        send(test_pid, {:supervisor, parent})
        {:ok, job["id"]}
      end,
      settle: nil,
      exit: fn job, reason -> {:exit, job["id"], reason} end,
      take_back: fn -> [] end
    }

    assert {results, nil} = WorkerBatch.run(jobs, plan)
    assert results == Enum.map(1..5, &{:ok, "job-#{&1}"})

    assert_receive {:supervisor, temp_sup}
    refute Process.alive?(temp_sup)
  end

  test "WorkerBatch.run/2 settles concurrent jobs via pid index and ignores unknown/stale handled messages" do
    supervisor = start_supervised!(Task.Supervisor)

    jobs = for i <- 1..20, do: %{"id" => "job-#{i}"}
    # Pre-queue a stale message for an unknown pid to verify let_settle ignores it cleanly.
    send(self(), {:ferricstore_job_handled, spawn(fn -> :ok end)})

    plan = %{
      client: self(),
      concurrency: 8,
      supervisor: supervisor,
      handle: fn job -> {:handled, job["id"]} end,
      settle: fn job, {:handled, id} -> {:settled, job["id"], id} end,
      exit: fn job, reason -> {:exit, job["id"], reason} end,
      take_back: fn -> [] end
    }

    assert {results, nil} = WorkerBatch.run(jobs, plan)
    assert results == Enum.map(1..20, &{:settled, "job-#{&1}", "job-#{&1}"})
    assert Process.alive?(supervisor)
  end
end
