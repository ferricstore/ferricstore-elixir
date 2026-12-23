defmodule FerricStore.ReleaseIntegrationTest do
  # FLOW.RELEASE and `drain/2` against a live server. Servers without the
  # command (before ferricstore2 0.2.11) must refuse it and change nothing.
  use ExUnit.Case, async: false

  alias FerricStore.{Flow, Queue, Workflow}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @moduletag :integration
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")
  @compact [payload: false, include_record: false]

  setup do
    {:ok, client} = FerricStore.start_link([url: @url] ++ http_credentials())
    on_exit(fn -> FerricStore.close(client) end)
    type = "ex-release-#{System.os_time()}-#{System.unique_integer([:positive])}"
    queue = Queue.new(client, type)
    assert "OK" == Queue.enqueue(queue, type <> "-probe")
    assert [job] = Queue.claim(queue)

    case Queue.release(queue, job, reason: "probe") do
      "OK" ->
        assert [again] = Queue.claim(queue)
        assert again["attempts"] == 0
        assert Queue.complete(queue, again) == "OK"
        {:ok, released?: true, client: client, queue: queue, type: type}

      # The lease is untouched: the job can still be completed.
      {:error, %FerricStore.Error{}} ->
        assert Queue.complete(queue, job) == "OK"
        {:ok, released?: false, client: client, queue: queue, type: type}
    end
  end

  test "a released Flow is due again with its attempts kept, and shows why", context do
    if context.released? do
      id = context.type <> "-1"
      assert %{max_releases: 5} = Flow.policy_set(context.client, context.type, max_releases: 5)
      assert "OK" == Queue.enqueue(context.queue, id)
      assert [job] = Queue.claim(context.queue)
      assert "OK" == Queue.release(context.queue, job, reason: "deploy")
      assert "OK" == Queue.release(context.queue, job, reason: "deploy")

      assert %{"state" => "queued", "attempts" => 0, "releases" => 1} = get(context, job)
      assert {:error, %FerricStore.Error{message: stale}} = Queue.complete(context.queue, job)
      assert stale =~ "stale flow lease"

      assert [next] = Queue.claim(context.queue)
      later = System.system_time(:millisecond) + 60_000
      assert "OK" == Queue.release(context.queue, next, run_at_ms: later)
      assert %{"next_run_at_ms" => ^later} = get(context, job)
      assert [] == Queue.claim(context.queue)
    end
  end

  test "release_many answers for each job", context do
    if context.released? do
      enqueue(context, 3)
      [first | _rest] = jobs = Queue.claim(context.queue, limit: 10)
      assert length(jobs) == 3
      assert Queue.complete(context.queue, first) == "OK"

      assert [["error", stale], "OK", "OK"] =
               Queue.release_many(context.queue, Enum.map(jobs, &lease/1), independent: true)

      assert stale =~ "stale flow lease"
      assert length(Queue.claim(context.queue, limit: 10)) == 2
    end
  end

  for {name, opts} <- [
        pull: [mode: :pull],
        compact_pull: [mode: :pull, claim_opts: @compact],
        push: [mode: :auto, target: @url, claim_opts: @compact]
      ] do
    test "a drained queue worker (#{name}) leaves every job to the next one", context do
      if context.released? do
        ids = enqueue(context, 8)
        test = self()

        worker =
          start_supervised!(
            {QueueWorker,
             [
               queue: context.queue,
               batch_size: 4,
               poll_interval: 10,
               handler: fn job ->
                 send(test, {:started, job["id"], self()})
                 receive do: (:return -> :ok)
               end
             ] ++ unquote(opts)}
          )

        assert_receive {:started, finished, handler}, 5_000
        if unquote(name) == :push and native?(), do: await_pushed(context, ids)
        drain = Task.async(fn -> QueueWorker.drain(worker, reason: "deploy") end)
        Process.sleep(100)
        others = claim_all(context.queue, 7)
        assert Enum.sort([finished | Enum.map(others, & &1["id"])]) == ids

        send(handler, :return)
        assert {:ok, %{released: released, timed_out: false}} = Task.await(drain)
        assert released in 3..7
        assert %{"state" => "completed"} = Flow.get(context.client, finished)
        refute_received {:started, _id, _handler}
      end
    end
  end

  test "a drained workflow worker hands back the Flow of a handler it stops", context do
    if context.released? do
      workflow = Workflow.new(context.client, context.type, initial_state: "a")
      id = context.type <> "-order"
      assert "OK" == Workflow.start(workflow, id)
      test = self()

      worker =
        start_supervised!(
          {WorkflowWorker,
           workflow: workflow,
           poll_interval: 10,
           handlers: %{
             "a" => fn _job ->
               send(test, :started)
               Process.sleep(:infinity)
             end
           }}
        )

      assert_receive :started, 5_000

      assert {:ok, %{released: 1, timed_out: true}} =
               WorkflowWorker.drain(worker, timeout: 50, reason: "spot notice")

      assert [%{"id" => ^id, "attempts" => 0} = job] = Workflow.claim(workflow, "a")
      assert %{"releases" => 1} = get(context, job)
      assert Workflow.complete(workflow, id, Keyword.new(lease_opts(job))) == "OK"
    end
  end

  defp enqueue(context, count) do
    for i <- 1..count do
      id = "#{context.type}-#{i}"
      assert "OK" == Queue.enqueue(context.queue, id)
      id
    end
  end

  # Over HTTP a worker that may use push polls, and claims one batch at a time.
  defp native?, do: String.starts_with?(@url, "ferric")

  # The server does not send a batch it is still claiming when a subscription
  # ends, and its Flows wait for their leases to end.
  defp await_pushed(context, ids) do
    if Enum.all?(ids, &(Flow.get(context.client, &1)["state"] == "running")),
      do: Process.sleep(50),
      else: Process.sleep(10) && await_pushed(context, ids)
  end

  defp claim_all(queue, want, jobs \\ [], left \\ 100)
  defp claim_all(_queue, want, jobs, left) when length(jobs) >= want or left == 0, do: jobs

  defp claim_all(queue, want, jobs, left) do
    Process.sleep(10)
    claim_all(queue, want, jobs ++ Queue.claim(queue, limit: want), left - 1)
  end

  defp get(context, job),
    do: Flow.get(context.client, job["id"], partition_key: job["partition_key"])

  defp lease(job),
    do: {job["id"], job["partition_key"], job["lease_token"], job["fencing_token"]}

  defp lease_opts(job) do
    [
      partition_key: job["partition_key"],
      lease_token: job["lease_token"],
      fencing_token: job["fencing_token"]
    ]
  end

  defp http_credentials do
    if String.starts_with?(@url, ["http://", "https://"]),
      do: [
        username: System.fetch_env!("FERRICSTORE_USERNAME"),
        password: System.fetch_env!("FERRICSTORE_PASSWORD")
      ],
      else: []
  end
end
