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

  defp collect(seen, count) when map_size(seen) >= count, do: seen

  defp collect(seen, count) do
    receive do
      {:seen, id, payload} -> collect(Map.put(seen, id, payload), count)
    after
      1_000 -> seen
    end
  end
end
