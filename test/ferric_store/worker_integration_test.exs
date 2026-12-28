defmodule FerricStore.WorkerIntegrationTest do
  # Queue.Worker and Workflow.Worker against a live server.
  use ExUnit.Case, async: false

  alias FerricStore.{Queue, Workflow}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @moduletag :integration
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")

  setup do
    {:ok, client} = FerricStore.start_link([url: @url] ++ http_credentials())
    on_exit(fn -> FerricStore.close(client) end)

    {:ok,
     client: client, type: "ex-worker-" <> Integer.to_string(System.unique_integer([:positive]))}
  end

  test "a pull worker hands every batch's payload to its handler", %{client: client, type: type} do
    queue = Queue.new(client, type)

    for i <- 1..4 do
      assert "OK" == Queue.enqueue(queue, "#{type}-#{i}", payload: "payload-#{i}")
    end

    test_pid = self()

    start_supervised!(
      {QueueWorker,
       queue: queue,
       mode: :pull,
       batch_size: 1,
       poll_interval: 10,
       handler: fn job -> send(test_pid, {:handled, job["id"], job["payload"]}) end}
    )

    handled = for _ <- 1..4, do: assert_receive({:handled, _id, _payload}, 5_000)
    assert Enum.sort(handled) == for(i <- 1..4, do: {:handled, "#{type}-#{i}", "payload-#{i}"})
  end

  for mode <- [:pull, :auto] do
    test "a #{mode} worker with compact claims handles every job once", %{
      client: client,
      type: type
    } do
      queue = Queue.new(client, type)
      ids = for i <- 1..6, do: "#{type}-#{i}"
      Enum.each(ids, &assert("OK" == Queue.enqueue(queue, &1)))
      test_pid = self()

      start_supervised!(
        {QueueWorker,
         queue: queue,
         target: @url,
         mode: unquote(mode),
         batch_size: 2,
         poll_interval: 10,
         claim_opts: [payload: false, include_record: false],
         handler: fn job -> send(test_pid, {:handled, job["id"]}) end}
      )

      handled = for _ <- ids, do: assert_receive({:handled, _id}, 5_000)
      assert Enum.sort(handled) == Enum.map(ids, &{:handled, &1})
      refute_receive {:handled, _id}, 300
    end
  end

  # Over HTTP/1.1 a client takes one request at a time and refuses the others. All the
  # handlers end at once here, while leases are renewed.
  test "handlers that end together settle all their Flows at the first try", %{
    client: client,
    type: type
  } do
    {:ok, own_client} = FerricStore.start_link([url: @url] ++ http_credentials())
    on_exit(fn -> FerricStore.close(own_client) end)
    workflow = Workflow.new(own_client, type, initial_state: "work", lease_ms: 2_000)
    ids = for i <- 1..32, do: "#{type}-#{i}"
    for id <- ids, do: assert("OK" == Workflow.start(workflow, id))
    test_pid = self()

    handler = fn _job ->
      send(test_pid, {:ready, self()})
      receive do: (:go -> :complete)
    end

    log =
      ExUnit.CaptureLog.capture_log(fn ->
        start_supervised!(
          {WorkflowWorker,
           workflow: workflow,
           handlers: %{"work" => handler},
           batch_size: 32,
           concurrency: 32,
           poll_interval: 10}
        )

        ready = for _ <- ids, do: assert_receive({:ready, _handler}, 5_000)
        Process.sleep(660)
        for {:ready, handler} <- ready, do: send(handler, :go)
        assert completed?(client, ids, 200)
      end)

    refute log =~ "was not settled"
    for id <- ids, do: assert(%{"fencing_token" => 1} = FerricStore.Flow.get(client, id))
  end

  test "a workflow worker serves every state while the first one stays busy", %{
    client: client,
    type: type
  } do
    workflow = Workflow.new(client, type, initial_state: "a")

    for i <- 1..20 do
      assert "OK" == Workflow.start(workflow, "#{type}-a-#{i}")
    end

    assert "OK" == Workflow.start(workflow, "#{type}-b", state: "b")
    test_pid = self()

    start_supervised!(
      {WorkflowWorker,
       workflow: workflow,
       batch_size: 1,
       poll_interval: 10,
       handlers: %{
         "a" => fn job ->
           send(test_pid, {:handled, "a", job["id"]})
           :complete
         end,
         "b" => fn job ->
           send(test_pid, {:handled, "b", job["id"]})
           :complete
         end
       }}
    )

    handled = for _ <- 1..21, do: assert_receive({:handled, _state, _id}, 5_000)
    b_position = Enum.find_index(handled, &match?({:handled, "b", _id}, &1))
    assert b_position < 3, "state b waited behind #{b_position} jobs of state a"
  end

  # A worker dies with an order in "ship". The next claim is for "charge", and brings the
  # order all the same.
  test "a crashed Flow goes on in the state it was in", %{client: client, type: type} do
    workflow = Workflow.new(client, type, initial_state: "ship")
    test_pid = self()

    handler = fn state ->
      fn job ->
        send(test_pid, {:handled, state, job["id"]})
        :complete
      end
    end

    die = fn ->
      assert [_job] = Workflow.claim(workflow, "ship", lease_ms: 50)
      Process.sleep(200)
    end

    assert "OK" == Workflow.start(workflow, "#{type}-order")
    die.()

    start_supervised!(
      {WorkflowWorker,
       workflow: workflow, poll_interval: 10, handlers: %{"charge" => handler.("charge")}},
      id: :cashier
    )

    refute_receive {:handled, _state, _id}, 500
    # Stopped before the client is used again: over HTTP/1.1 it takes one request at a time.
    :ok = stop_supervised!(:cashier)
    assert %{"state" => "ship"} = FerricStore.Flow.get(client, "#{type}-order")
    die.()

    start_supervised!(
      {WorkflowWorker,
       workflow: workflow,
       poll_interval: 10,
       handlers: Map.new(["charge", "ship"], &{&1, handler.(&1)})},
      id: :all
    )

    assert_receive {:handled, state, _id}, 5_000
    assert state == "ship"
    refute_receive {:handled, _state, _id}, 300
  end

  test "a workflow worker applies transition outcomes", %{client: client, type: type} do
    workflow = Workflow.new(client, type, initial_state: "a")
    assert "OK" == Workflow.start(workflow, "#{type}-moving")
    test_pid = self()

    start_supervised!(
      {WorkflowWorker,
       workflow: workflow,
       poll_interval: 10,
       handlers: %{
         "a" => fn _job -> {:transition, "b"} end,
         "b" => fn job ->
           send(test_pid, {:reached_b, job["id"]})
           :complete
         end
       }}
    )

    moving = "#{type}-moving"
    assert_receive {:reached_b, ^moving}, 5_000
  end

  defp completed?(_client, _ids, 0), do: false

  defp completed?(client, ids, tries) do
    done? = &match?(%{"state" => "completed"}, FerricStore.Flow.get(client, &1))

    if Enum.all?(ids, done?),
      do: true,
      else: Process.sleep(50) && completed?(client, ids, tries - 1)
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
