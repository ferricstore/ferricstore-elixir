defmodule FerricStore.Flow.BigPayloadsIntegrationTest do
  # Payloads above the 64 KiB a read returns inline, against a live server.
  use ExUnit.Case, async: false

  alias FerricStore.{Flow, Queue, Workflow}

  @moduletag :integration
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")

  setup do
    {:ok, client} = FerricStore.start_link(url: @url)
    on_exit(fn -> FerricStore.close(client) end)
    {:ok, client: client, suffix: Integer.to_string(System.unique_integer([:positive]))}
  end

  defp big(marker), do: marker <> ":" <> String.duplicate("x", 200_000)

  test "a queue worker gets every payload whole", %{client: client, suffix: suffix} do
    queue = Queue.new(client, "ex-big-queue-" <> suffix, worker: "ex-big-worker")

    sent = %{
      ("small-" <> suffix) => "small",
      ("big-a-" <> suffix) => big("a"),
      ("big-b-" <> suffix) => big("b")
    }

    Enum.each(sent, fn {id, payload} -> Queue.enqueue(queue, id, payload: payload) end)

    me = self()

    for _attempt <- 1..10 do
      Queue.run_once(
        queue,
        fn job ->
          send(me, {:seen, job["id"], job["payload"]})
          "ok"
        end,
        limit: 2
      )
    end

    seen = collect(%{}, map_size(sent))
    assert seen == sent
  end

  test "a workflow claim gets a payload above the inline limit whole", %{
    client: client,
    suffix: suffix
  } do
    workflow = Workflow.new(client, "ex-big-flow-" <> suffix, initial_state: "received")
    payload = big("workflow")
    Workflow.start(workflow, "doc-" <> suffix, payload: payload)

    assert [job] = Workflow.claim(workflow, "received", limit: 1)
    assert job["payload"] == payload
  end

  test "a claim capped with payload_max_bytes keeps the omission and names the reference", %{
    client: client,
    suffix: suffix
  } do
    type = "ex-big-capped-" <> suffix
    payload = big("capped")
    Flow.enqueue(client, "doc-" <> suffix, type: type, state: "queued", payload: payload)

    assert [job] =
             Flow.claim_due(client, type,
               state: "queued",
               worker: "ex-big-capped-worker",
               include_record: true,
               payload_max_bytes: 1_000,
               limit: 1
             )

    assert job["payload_omitted"] == true
    assert job["payload"] == nil
    assert job["payload_size"] > 200_000

    assert Flow.value_mget(client, [job["payload_ref"]], max_bytes: job["payload_size"]) == [
             payload
           ]
  end

  test "values are read whole unless the caller sets a limit", %{client: client} do
    value = big("value")
    %{"ref" => ref} = Flow.value_put(client, value, partition_key: "ex-big")

    assert Flow.value_mget(client, [ref]) == [value]

    assert {:error, %FerricStore.Error{raw: {:flow_value_too_large, %{ref: ^ref, size: size}}}} =
             Flow.value_mget(client, [ref], max_bytes: 1_000)

    assert size == byte_size(value)
  end

  test "a step is not done again, however large its result", %{client: client, suffix: suffix} do
    workflow = Workflow.new(client, "ex-big-step-" <> suffix, worker: "ex-big-step")
    result = big("result")
    Workflow.start(workflow, "doc-" <> suffix)
    [job] = Workflow.claim(workflow, "queued")
    step = [name: "draw", to_state: "drawn"]

    assert {next, ^result} = Workflow.step(workflow, job, [{:run, fn -> result end} | step])

    # A crash after the step: the next worker starts it anew.
    again = [{:run, fn -> flunk("done twice") end} | step]
    assert {_next, ^result} = Workflow.step(workflow, next, again)
  end

  test "a parent reads the large results of its children", %{client: client, suffix: suffix} do
    workflow = Workflow.new(client, "ex-big-parent-" <> suffix, worker: "ex-big-parent")
    parcels = Workflow.new(client, "ex-big-child-" <> suffix, worker: "ex-big-child")
    Workflow.start(workflow, "parent-" <> suffix)
    [job] = Workflow.claim(workflow, "queued")

    assert "OK" =
             Workflow.wait_for_children(
               workflow,
               job,
               [%{id: "child-" <> suffix, type: "ex-big-child-" <> suffix}],
               wait_state: "waiting",
               success: "ready",
               failure: "failed-children"
             )

    [child] = Workflow.claim(parcels, "queued", partition_key: :any)

    assert "OK" =
             Workflow.complete(parcels, child["id"],
               partition_key: child["partition_key"],
               lease_token: child["lease_token"],
               fencing_token: child["fencing_token"],
               result: big("child")
             )

    group = Workflow.child_results(workflow, "parent-" <> suffix)
    assert [%{status: "completed", result: result}] = group.children
    assert result == big("child")
  end

  defp collect(seen, count) when map_size(seen) >= count, do: seen

  defp collect(seen, count) do
    receive do
      {:seen, id, payload} -> collect(Map.put(seen, id, payload), count)
    after
      1_000 -> seen
    end
  end
end
