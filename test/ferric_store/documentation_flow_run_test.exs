defmodule FerricStore.DocumentationFlowRunTest do
  # Runs the Flow, queue and workflow examples against ferricstore2, each on an
  # embedded node of its own. Needs the program: set `FERRICSTORE_BINARY` and run
  # `mix test --only embedded_node`.
  use ExUnit.Case, async: false

  alias FerricStore.{EmbeddedNode, Flow, Queue, Workflow}
  alias FerricStore.SDK.Flow, as: Command
  alias FerricStore.Test.ExampleRunner

  @moduletag :embedded_node
  @moduletag :capture_log
  @moduletag timeout: 180_000

  @modules [
    FerricStore.Codec,
    FerricStore.Compatibility,
    FerricStore.Embedded,
    FerricStore.EmbeddedNode,
    FerricStore.Flow,
    FerricStore.Flow.Children,
    FerricStore.Flow.DurableMutationOutcomeUnknownError,
    FerricStore.Flow.Fork,
    FerricStore.Flow.PolicySnapshot,
    FerricStore.Flow.PushSubscription,
    FerricStore.Flow.QueryError,
    FerricStore.Flow.QueryIndexStatus,
    FerricStore.Flow.QueryProjection,
    FerricStore.Flow.QueryResult,
    FerricStore.Flow.StalePolicyGenerationError,
    FerricStore.Flow.Workers,
    FerricStore.Protocol,
    FerricStore.Queue,
    FerricStore.Queue.Worker,
    FerricStore.SDK.Flow,
    FerricStore.Types,
    FerricStore.Workflow,
    FerricStore.Workflow.Worker
  ]

  # Examples that show a piece of a module, or require an S3 archive bucket
  # (FERRICSTORE_ARCHIVE_URL / FERRICSTORE_ARCHIVE_CLASSES, covered by :archive_s3 tests).
  @not_run [
    "FerricStore.Codec.decode/1",
    "FerricStore.Codec.encode/1",
    "FerricStore.Flow.archive_erase/3",
    "FerricStore.Flow.archive_get/3",
    "FerricStore.Flow.archive_list/3",
    "FerricStore.Flow.archive_restore/3",
    "FerricStore.Flow.archive_stream/3",
    "FerricStore.SDK.Flow.archive_erase/3",
    "FerricStore.SDK.Flow.archive_get/3",
    "FerricStore.SDK.Flow.archive_list/3",
    "FerricStore.SDK.Flow.archive_restore/3"
  ]

  # Guides whose examples run from top to bottom, as a reader would try them.
  @guides ~w(quickstart concepts queues workflow check retries data children signals schedules governance push
             queries history use-cases web client configuration embedded production testing
             troubleshooting)

  # Examples in them that need another server than an embedded node, or a test suite
  # of their own.
  @elsewhere [
    ".internal",
    "store.example.com",
    "SDK.Invocation",
    "Management.set_user",
    "subscribe_events",
    "ExUnit.",
    "FerricStore.Flow.Archive"
  ]

  for module <- @modules do
    test "the examples of #{inspect(module)} do what they show" do
      unquote(module)
      |> ExampleRunner.examples()
      |> Enum.reject(fn {label, _codes} -> label in @not_run end)
      |> assert_all_run()
    end
  end

  test "the examples of the guides do what they show" do
    assert_all_run(
      for guide <- @guides do
        path = "docs/#{guide}.md"
        {path, path |> ExampleRunner.guide() |> Enum.reject(&String.contains?(&1, @elsewhere))}
      end
    )
  end

  defp assert_all_run(examples) do
    problems =
      examples
      |> Task.async_stream(&run/1, max_concurrency: 8, timeout: 60_000)
      |> Enum.flat_map(fn
        {:ok, {_label, {:ok, _value}}} -> []
        {:ok, {label, {:error, reason}}} -> ["#{label}: #{reason}"]
      end)

    assert examples != []
    assert problems == [], Enum.join(problems, "\n\n")
  end

  defp run({label, codes}) do
    dir = Path.join(System.tmp_dir!(), "ferricstore-docs-#{System.unique_integer([:positive])}")
    {:ok, node} = EmbeddedNode.start_link(data_dir: Path.join(dir, "node"))
    url = EmbeddedNode.url(node)
    {:ok, client} = FerricStore.start_link(url: url)

    known = [client: client, sdk: client, url: url, node: node]

    known =
      Keyword.merge(
        known,
        label |> String.replace_prefix("FerricStore.", "") |> given(client, url)
      )

    codes =
      for code <- codes do
        code
        |> String.replace("./.ferricstore", Path.join(dir, "example"))
        |> String.replace("ferric://127.0.0.1:6388", url)
      end

    result = ExampleRunner.run(codes, "", known)

    if System.get_env("SHOW_EXAMPLES"), do: IO.puts("#{label} -> #{inspect(result, limit: 30)}")
    if Process.alive?(client), do: FerricStore.close(client)
    if Process.alive?(node), do: EmbeddedNode.stop(node)
    File.rm_rf!(dir)
    {label, result}
  end

  # What is there before an example starts: the variables it uses, and the Flows
  # it finds on the server.
  defp given("Flow.advance/3", client, _url), do: create(client, "report-1", type: "report")

  defp given("Flow.by_correlation/3", client, _url),
    do: create(client, "o-1", type: "order", partition_key: "shop-7", correlation_id: "req-77")

  defp given("Flow.by_parent/3", client, _url),
    do:
      create(client, "p-1", type: "parcel", partition_key: "shop-7", parent_flow_id: "order-1001")

  defp given("Flow.by_root/3", client, _url),
    do: create(client, "p-1", type: "parcel", partition_key: "shop-7", root_flow_id: "order-1001")

  defp given("Flow." <> call, client, _url) when call in ["cancel/3", "get/3", "step/3"],
    do: create(client, "order-1001", type: "order")

  defp given("Flow.claim_due/3", client, _url) do
    create(client, "mail-1", type: "email", payload: "to order 1001")
    create(client, "invoice-1", type: "invoice", partition_key: "shop-7")
  end

  defp given("Flow." <> call, client, _url)
       when call in ["complete/3", "fail/3", "release/3", "retry/3", "transition/3"],
       do: claimed(client)

  defp given("Flow.complete_and_claim/4", client, _url) do
    create(client, "image-1", type: "thumbnail")
    create(client, "image-2", type: "thumbnail")
  end

  defp given("Flow.complete_many/3", client, _url), do: create(client, "sms-1", type: "sms")
  defp given("Flow.release_many/3", client, _url), do: create(client, "scan-1", type: "scan")

  defp given("Flow." <> call, client, _url) when call in ["failures/3", "terminals/3"] do
    create(client, "invoice-7", type: "invoice", partition_key: "shop-7")
    [job] = Flow.claim_due(client, "invoice", worker: "w0", partition_key: "shop-7")
    "OK" = Flow.fail(client, "invoice-7", [{:error, "no such font"} | held(job)])
    []
  end

  defp given("Flow.history/3", client, _url) do
    [job: job, jobs: _jobs] = claimed(client)
    "OK" = Flow.retry(client, job["id"], [{:error, "503"} | held(job)])
    []
  end

  defp given("Flow.list/2", client, _url),
    do: create(client, "o-1", type: "order", state: "paid", partition_key: "shop-7")

  defp given("Flow.query/4", client, _url) do
    create(client, "o-1", type: "order", state: "failed", partition_key: "shop-7")
    create(client, "o-2", type: "order", state: "paid", partition_key: "shop-7")
  end

  defp given(label, client, _url)
       when label in [
              "Flow.PolicySnapshot",
              "Flow.StalePolicyGenerationError",
              "Flow.policy_get/3"
            ] do
    Flow.policy_set(client, "payment", retry: [max_retries: 5])
    []
  end

  defp given("Flow.search/2", client, _url) do
    create(client, "t-1", type: "ticket", partition_key: "support", attributes: %{customer: "41"})
  end

  defp given("Flow.signal/3", client, _url),
    do: create(client, "order-1001", type: "order", state: "awaiting_payment")

  defp given("Flow.value_mget/3", client, _url) do
    create(client, "report-1", type: "report")
    [job] = Flow.claim_due(client, "report", worker: "w0")
    report = String.duplicate("sales went up. ", 20_000)
    "OK" = Flow.complete(client, "report-1", [{:result, report} | held(job)])
    []
  end

  defp given("Flow.Children" <> call, client, _url) do
    create(client, "order-1001", type: "order", state: "paid")
    if call == "", do: [], else: family(client, call)
  end

  defp given("Flow.Fork" <> call, client, _url), do: chat(client, call)
  defp given("SDK.Flow.fork" <> call, client, _url), do: chat(client, call)

  defp given("Flow.PushSubscription" <> call, client, url) do
    create(client, "image-1", type: "thumbnail")

    if call in ["", ".start_link/3"] do
      []
    else
      {:ok, subscription} = Flow.open_push_subscription(url, "thumbnail", worker: "w0")
      [subscription: subscription]
    end
  end

  defp given("Queue" <> call, client, _url) do
    queue = Queue.new(client, "email")

    if call not in ["", ".new/3"] do
      "OK" = Queue.enqueue_many(queue, [{"mail-7", "to order 7"}, {"mail-8", "to order 8"}])
    end

    if call in [".Worker.drain/2", ".Worker.stop/2"] do
      {:ok, worker} = Queue.Worker.start_link(queue: queue, handler: fn _job -> :ok end)
      [queue: queue, worker: worker]
    else
      [queue: queue]
    end
  end

  defp given(label, client, _url)
       when label in ["Workflow", "Workflow.new/3", "Workflow.start/3"],
       do: [workflow: Workflow.new(client, "order", initial_state: "paid")]

  defp given("Workflow.child_results/3", client, url) do
    known = given("Workflow.step/3", client, url)
    family(client, ".child_results/3")
    known
  end

  defp given("Workflow" <> call, client, _url), do: orders(client, call)

  defp given("Flow.DurableMutationOutcomeUnknownError", client, _url),
    do: orders(client, ".claim/3")

  defp given("SDK.Flow." <> call, client, _url), do: command(call, client)
  defp given(_label, _client, _url), do: []

  defp orders(client, call) do
    workflow = Workflow.new(client, "order", initial_state: "paid")
    create(client, "order-1001", type: "order", state: "paid", payload: "3 books")
    create(client, "order-1002", type: "order", state: "packed", payload: "1 lamp")

    if call in [".Worker.drain/2", ".Worker.stop/2"] do
      handlers = %{"paid" => fn _job -> :complete end}
      {:ok, worker} = Workflow.Worker.start_link(workflow: workflow, handlers: handlers)
      [workflow: workflow, worker: worker]
    else
      [workflow: workflow]
    end
  end

  # An order with a finished parcel.
  defp family(client, ".child_results/3") do
    [job] = Flow.claim_due(client, "order", worker: "w0", state: "paid")

    "OK" =
      Flow.Children.wait_for_children(client, job, [%{id: "parcel-1", type: "parcel"}],
        wait_state: "packing",
        success: "packed",
        failure: "needs_help"
      )

    [parcel] = Flow.claim_due(client, "parcel", worker: "w0", partition_key: :any)
    "OK" = Flow.complete(client, "parcel-1", [{:result, "label 1"} | held(parcel)])
    []
  end

  # An order that its worker holds.
  defp family(client, ".wait_for_children/4") do
    [job] = Flow.claim_due(client, "order", worker: "w0", state: "paid")
    [job: job]
  end

  defp chat(client, call) do
    create(client, "chat-1", type: "chat", payload: "Why is the sky blue?")

    if call in [".cancel/3", ".get/3", "_cancel/3", "_get/3"] do
      [{created, _fields} | _later] = Flow.history(client, "chat-1")
      {:ok, _fork} = Flow.Fork.fork(client, "chat-1", to_event: created, group: "tone", arm: "a")
    end

    []
  end

  defp command(call, client)
       when call in ["claim_due/3", "get/3", "transition/3", "cancel/3", "history/3"] or
              call in ["signal/3", "step_continue/3", "approval_request/3"],
       do: create(client, "order-1001", type: "order")

  defp command("cancel_many/3", client) do
    for id <- ["mail-1", "mail-2"],
        do: create(client, id, type: "email", partition_key: "newsletter-7")

    []
  end

  defp command("effect_" <> call, client) when call not in ["reserve/3", "get/3"] do
    [job: job, jobs: jobs] = claimed(client)
    reserve(client, job)
    [job: job, jobs: jobs]
  end

  defp command(call, client) when call in ["effect_get/3", "governance_ledger/3"] do
    create(client, "order-1001", type: "order")
    [job] = Flow.claim_due(client, "order", worker: "w0")
    reserve(client, job)
    []
  end

  defp command("approval_" <> _call, client) do
    create(client, "order-1001", type: "order", state: "awaiting_approval")
    request = %{id: "refund-7", flow_id: "order-1001", scope: "refunds", reason: "over 100 EUR"}
    {:ok, _approval} = Command.approval_request(client, request)
    []
  end

  defp command("budget_" <> call, client) do
    if call != "reserve/3" do
      budget = %{scope: "llm-tokens", limit: 1_000_000, window_ms: 3_600_000, amount: 4_000}
      {:ok, _budget} = Command.budget_reserve(client, Map.put(budget, :reservation_id, "call-1"))
    end

    []
  end

  defp command("limit_" <> call, client) do
    if call != "lease/3" do
      lease = %{scope: "old-db", limit: 20, shard_id: 0, amount: 5, ttl_ms: 60_000}
      {:ok, _lease} = Command.limit_lease(client, lease)
    end

    []
  end

  defp command("schedule_" <> call, client) do
    if call != "create/3" do
      schedule = %{id: "daily-report", every_ms: 86_400_000, target: %{type: "report"}}
      {:ok, _schedule} = Command.schedule_create(client, schedule)
    end

    if call == "resume/3", do: Command.schedule_pause(client, %{id: "daily-report"})
    []
  end

  defp command("spawn_children/3", client), do: create(client, "book-1", type: "book")

  defp command("reclaim/3", client) do
    create(client, "video-1", type: "video")
    [_job] = Flow.claim_due(client, "video", worker: "gone", lease_ms: 1)
    Process.sleep(20)
    []
  end

  defp command("rewind/3", client) do
    create(client, "invoice-7", type: "invoice")
    [job] = Flow.claim_due(client, "invoice", worker: "w0")
    "OK" = Flow.fail(client, "invoice-7", [{:error, "no such font"} | held(job)])
    []
  end

  defp command(call, client) when call in ["attributes/3", "attribute_values/3"] do
    Flow.policy_set(client, "ticket", indexed_attributes: ["region"])
    create(client, "t-1", type: "ticket", attributes: %{region: "eu"})
  end

  defp command(_call, client), do: claimed(client)

  defp create(client, id, opts) do
    "OK" = Flow.create(client, id, opts)
    []
  end

  defp claimed(client) do
    create(client, "mail-1", type: "email", payload: "to order 1001")
    [job] = Flow.claim_due(client, "email", worker: "w0", payload: true)
    [job: job, jobs: [job]]
  end

  defp reserve(client, job) do
    {:ok, _effect} =
      Command.effect_reserve(
        client,
        Map.merge(named(job), %{
          effect_key: "charge",
          effect_type: "payment",
          operation_digest: "40 EUR",
          idempotency_key: "charge:1"
        })
      )
  end

  defp named(job), do: job |> held() |> Map.new() |> Map.put(:id, job["id"])

  defp held(job) do
    [
      partition_key: job["partition_key"],
      lease_token: job["lease_token"],
      fencing_token: job["fencing_token"]
    ]
  end
end
