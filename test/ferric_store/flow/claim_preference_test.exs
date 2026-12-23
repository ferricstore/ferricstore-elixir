defmodule FerricStore.Flow.ClaimPreferenceTest do
  # Claims that prefer partitions (ferricstore2 0.2.12+, its ADR-050).
  use ExUnit.Case, async: true

  alias FerricStore.{Flow, Protocol, Queue, Workflow}
  alias FerricStore.Flow.ClaimPreference
  alias FerricStore.Protocol.{FlowCompleteClaimPipeline, FlowPushCodec}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Test.{FlowStore, NativeServer}
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  @complete_and_claim 0x025C
  @subscribe 0x025D
  @push_batch 0x0260
  @complete_many Protocol.opcode(:flow_complete_many)
  @claim_due Protocol.opcode(:flow_claim_due)
  @pipeline Protocol.opcode(:pipeline)

  @job {"job-1", "tenant-a", "lease-1", 3}
  @prefers [prefer_partitions: ["m-b", "m-a"], prefer_window_ms: 5_000]
  # What a compact claim with @prefers ends with.
  @preferred <<5_000::64, 2::32, 3::32, "m-b", 3::32, "m-a">>

  describe "a claim" do
    test "names what it prefers" do
      assert %{"prefer_partitions" => ["m-b", "m-a"], "prefer_window_ms" => 5_000} =
               Flow.claim_due_payload("gen", [worker: "w"] ++ @prefers)

      payload = Flow.claim_due_payload("gen", worker: "w", prefer_partitions: ["m-b"])
      assert payload["prefer_partitions"] == ["m-b"]
      refute Map.has_key?(payload, "prefer_window_ms")
    end

    test "that prefers nothing says nothing" do
      plain = Flow.claim_due_payload("gen", worker: "w")

      for nothing <- [[], nil] do
        opts = [worker: "w", prefer_partitions: nothing, prefer_window_ms: 5_000]
        assert Flow.claim_due_payload("gen", opts) == plain
      end
    end

    test "with an impossible preference is refused before it is sent" do
      {store, client} = FlowStore.start(self(), [])

      for {opts, reason} <- [
            {[prefer_partitions: "m-a"], invalid(:prefer_partitions, :expected_partition_list)},
            {[prefer_partitions: ["a", ""]],
             invalid(:prefer_partitions, :expected_partition_list)},
            {[prefer_partitions: ["a" | "b"]],
             invalid(:prefer_partitions, :expected_partition_list)},
            {[prefer_partitions: List.duplicate("a", 65)],
             invalid(:prefer_partitions, {:maximum_items, 64})},
            {[prefer_partitions: ["a"], prefer_window_ms: 0],
             invalid(:prefer_window_ms, :expected_positive_exact_integer)},
            {[prefer_partitions: ["a"], prefer_window_ms: 4_294_967_296],
             invalid(:prefer_window_ms, {:maximum, 4_294_967_295})},
            {[prefer_window_ms: 5_000], {:missing_flow_options, :claim_due, [:prefer_partitions]}}
          ] do
        opts = [worker: "w", state: "queued"] ++ opts
        assert {:error, %FerricStore.Error{raw: ^reason}} = Flow.claim_due(client, "gen", opts)

        assert {:error, %FerricStore.Error{raw: ^reason}} =
                 Flow.complete_and_claim(client, [@job], "gen", opts)

        assert {:error, ^reason} =
                 Flow.open_push_subscription("ferric://127.0.0.1:1", "gen", opts)
      end

      assert FlowStore.calls(store, :claim_due) == []

      assert :ok ==
               ClaimPreference.validate(prefer_partitions: ["a"], prefer_window_ms: 0xFFFF_FFFF)

      missing_partitions_err = %FerricStore.Error{
        message: "{:missing_flow_options, :claim_due, [:prefer_partitions]}",
        raw: {:missing_flow_options, :claim_due, [:prefer_partitions]}
      }

      assert ClaimPreference.refused?(missing_partitions_err, prefer_window_ms: 5_000)
      refute ClaimPreference.refused?(missing_partitions_err, limit: 1)
    end

    test "in its compact form ends with what it prefers" do
      for {partitions, mode, encoded} <- [
            {%{}, 0, ""},
            {%{"partition_key" => "ANY"}, 1, <<3::32, "ANY">>},
            {%{"partition_keys" => ["m-a", "m-b"]}, 2, <<2::32, 3::32, "m-a", 3::32, "m-b">>}
          ],
          {preference, bit, tail} <- [
            {%{}, 0, ""},
            {%{"prefer_partitions" => []}, 0, ""},
            {%{"prefer_partitions" => ["m-b", "m-a"], "prefer_window_ms" => 5_000}, 0x80,
             @preferred},
            {%{"prefer_partitions" => ["m-b"], "prefer_window_ms" => 4_294_967_295}, 0x80,
             <<4_294_967_295::64, 1::32, 3::32, "m-b">>},
            {%{"prefer_partitions" => ["m-b"]}, 0x80, <<-1::64, 1::32, 3::32, "m-b">>}
          ] do
        claim =
          %{"type" => "gen", "worker" => "w"} |> Map.merge(partitions) |> Map.merge(preference)

        assert {:ok, body} = FlowPushCodec.claim_due_iodata(claim)
        ending = <<mode + bit>> <> encoded <> tail
        assert String.ends_with?(IO.iodata_to_binary(body), <<1>> <> ending)
      end

      for wrong <- [
            %{"prefer_partitions" => "m-b"},
            %{"prefer_partitions" => [1]},
            %{"prefer_partitions" => ["m-b"], "prefer_window_ms" => 0},
            %{"prefer_partitions" => ["m-b"], "prefer_window_ms" => 4_294_967_296},
            %{"prefer_window_ms" => 5_000},
            %{"prefer_partitions" => [], "prefer_window_ms" => 5_000},
            %{"prefer_partitions" => nil, "prefer_window_ms" => 0},
            %{"prefer_partitions" => [], "prefer_window_ms" => "bad"}
          ] do
        claim = Map.merge(%{"type" => "gen", "worker" => "w"}, wrong)
        assert FlowPushCodec.claim_due_iodata(claim) == :error

        complete_cmd = %{
          opcode: @complete_many,
          body: %{"items" => [Tuple.to_list(@job)], "now_ms" => 1}
        }

        claim_cmd = %{opcode: @claim_due, body: claim}
        assert :fallback == FlowCompleteClaimPipeline.build([complete_cmd, claim_cmd], [])
      end
    end
  end

  describe "a server that reads preferences" do
    setup do: start_client(startup(true))

    test "gets them in its compact claims", %{client: client, url: url} do
      opts = [worker: "w", partition_key: "ANY", fallback: false] ++ @prefers
      assert %{claimed: _} = Flow.complete_and_claim(client, [@job], "gen", opts)
      FerricStore.pipeline(client, pipeline_commands())
      {:ok, subscription} = Flow.open_push_subscription(url, "gen", opts)

      requests = requests(3)
      assert [@complete_and_claim, @complete_and_claim, @subscribe] = opcodes(requests)
      for request <- requests, do: assert(String.ends_with?(request.payload, @preferred))
      Flow.PushSubscription.close(subscription)
    end
  end

  describe "a server that cannot prefer partitions" do
    setup do: start_client(startup(false))

    test "gets no compact claim that prefers, but two commands", %{client: client} do
      opts = [worker: "w", partition_key: "ANY"] ++ @prefers

      assert {:error, %FerricStore.Error{raw: :flow_complete_and_claim_unsupported}} =
               Flow.complete_and_claim(client, [@job], "gen", [fallback: false] ++ opts)

      assert %{completed: "OK"} = Flow.complete_and_claim(client, [@job], "gen", opts)
      FerricStore.pipeline(client, pipeline_commands())

      requests = requests(3)
      assert [@complete_many, @claim_due, @pipeline] = opcodes(requests)
      assert %{"prefer_partitions" => ["m-b", "m-a"]} = Enum.at(requests, 1).payload
    end

    test "is not asked to push what it cannot prefer", %{url: url} do
      opts = [worker: "w", partition_key: "ANY"] ++ @prefers

      assert {:error, :claim_preference_unsupported} =
               Flow.open_push_subscription(url, "gen", opts)

      assert requests(0) == []
    end
  end

  for kind <- [:queue, :workflow] do
    describe "a #{kind} worker" do
      @describetag kind: kind

      test "prefers the partitions it was started with", context do
        {store, _worker} = start_worker(context, [], @prefers)

        assert [%{"prefer_partitions" => ["m-b", "m-a"], "prefer_window_ms" => 5_000} | _] =
                 claims(store, 1)
      end

      test "asks before each claim when it was given a function", context do
        {:ok, loaded} = Agent.start_link(fn -> [["m-a"], ["m-b"], [], nil] end)

        next = fn ->
          Agent.get_and_update(loaded, fn
            [last] -> {last, [last]}
            [first | rest] -> {first, rest}
          end)
        end

        {store, _worker} =
          start_worker(context, ["job-1"], prefer_partitions: next, prefer_window_ms: 5_000)

        assert [["m-a"], ["m-b"], nil, nil | _] =
                 store |> claims(4) |> Enum.map(& &1["prefer_partitions"])
      end

      @tag capture_log: true
      test "stops when what it prefers is refused, instead of polling for nothing", context do
        Process.flag(:trap_exit, true)
        refusal = {:error, "ERR native unknown flow option prefer_partitions"}
        {_store, worker} = start_worker(context, [], @prefers, refusal)

        assert_receive {:EXIT, ^worker, {:claim_refused, %FerricStore.Error{} = error}}, 2_000
        assert Exception.message(error) =~ "prefer_partitions"
      end

      @tag capture_log: true
      test "stops cleanly when prefer_window_ms is configured without prefer_partitions",
           context do
        Process.flag(:trap_exit, true)
        {_store, worker} = start_worker(context, [], prefer_window_ms: 5_000)

        assert_receive {:EXIT, ^worker, {:claim_refused, %FerricStore.Error{} = error}}, 2_000
        assert Exception.message(error) =~ "prefer_partitions"
      end

      test "polls on when a claim fails for another reason", context do
        {store, worker} = start_worker(context, [], @prefers, {:error, "ERR not now"})
        claims(store, 3)
        assert Process.alive?(worker)
      end
    end
  end

  test "a push worker cannot change what it prefers, so an auto worker pulls" do
    {store, client} = FlowStore.start(self(), [])
    compact = [payload: false, include_record: false, prefer_partitions: fn -> ["m-a"] end]

    opts = [
      queue: Queue.new(client, "gen"),
      target: "ferric://127.0.0.1:1",
      claim_opts: compact,
      handler: fn _job -> :ok end
    ]

    start_supervised!({QueueWorker, [mode: :auto, poll_interval: 5] ++ opts})
    assert [%{"prefer_partitions" => ["m-a"]} | _] = claims(store, 1)

    Process.flag(:trap_exit, true)

    assert {:error, {:invalid_option, :claim_opts, :push_needs_fixed_preference}} =
             QueueWorker.start_link([mode: :push] ++ opts)
  end

  defp invalid(option, expected), do: {:invalid_flow_option, :claim_due, option, expected}

  defp start_worker(context, ids, claim_opts, refusal \\ nil) do
    {store, client} = FlowStore.start(self(), Enum.map(ids, &{&1, "queued"}))
    if refusal, do: FlowStore.refuse(store, :claim_due, refusal)
    opts = [poll_interval: 5, batch_size: 1, claim_opts: claim_opts]

    {:ok, worker} =
      case context.kind do
        :queue ->
          handler = fn _job -> :ok end
          QueueWorker.start_link([queue: Queue.new(client, "gen"), handler: handler] ++ opts)

        :workflow ->
          handlers = %{"queued" => fn _job -> :complete end}
          workflow = Workflow.new(client, "gen")
          WorkflowWorker.start_link([workflow: workflow, handlers: handlers] ++ opts)
      end

    {store, worker}
  end

  defp claims(store, count, left \\ 400) do
    case FlowStore.calls(store, :claim_due) do
      calls when length(calls) >= count -> calls
      _fewer when left == 0 -> flunk("the worker did not claim #{count} times")
      _fewer -> Process.sleep(5) && claims(store, count, left - 1)
    end
  end

  defp startup(prefers?) do
    path = ["capabilities", "response_codecs", "compact_response_opcodes"]

    NativeServer.startup_payload()
    |> update_in(path, fn codecs ->
      Map.merge(codecs, %{
        "flow_complete_and_claim_v1" => [@complete_and_claim],
        "flow_push_batch_v1" => [@push_batch]
      })
    end)
    |> put_in(["capabilities", "claim_preference"], prefers?)
  end

  defp start_client(startup) do
    {:ok, port_holder} = Agent.start_link(fn -> nil end)

    response_fun = fn request ->
      case request.opcode do
        opcode when opcode in [0x0001, 0x000C] -> startup
        0x0007 -> NativeServer.topology_payload(Agent.get(port_holder, & &1))
        @complete_and_claim -> nothing_claimed(request)
        @claim_due -> []
        @pipeline -> [["ok", "OK"], ["ok", []]]
        _other -> "OK"
      end
    end

    {:ok, server} = NativeServer.start_link(owner: self(), response_fun: response_fun)
    port = NativeServer.port(server)
    Agent.update(port_holder, fn _missing -> port end)
    url = "ferric://127.0.0.1:#{port}"
    {:ok, client} = FerricStore.start_link(url: url)
    on_exit(fn -> FerricStore.close(client) end)
    %{client: client, url: url}
  end

  # The completion went through and no job was due.
  defp nothing_claimed(%{opcode: opcode, lane_id: lane, request_id: id}) do
    body = <<0::16, 0x8A, 0, 1::32, 0, 0::32>>
    size = byte_size(body)
    {:raw, <<"FSNP", 0x81, 0x02, lane::32, opcode::16, id::64, size::32, body::binary>>}
  end

  defp pipeline_commands do
    [
      %{opcode: @complete_many, body: %{"items" => [Tuple.to_list(@job)], "now_ms" => 1}},
      %{opcode: @claim_due, body: Flow.claim_due_payload("gen", [worker: "w"] ++ @prefers)}
    ]
  end

  defp opcodes(requests), do: Enum.map(requests, & &1.opcode)

  # The Flow requests the server got: `count` of them, and no more.
  defp requests(count) do
    flow = [@complete_and_claim, @subscribe, @complete_many, @claim_due, @pipeline]

    seen =
      Stream.repeatedly(fn ->
        receive do
          {:native_server_request, request} -> request
        after
          100 -> nil
        end
      end)
      |> Enum.take_while(& &1)
      |> Enum.filter(&(&1.opcode in flow))

    assert length(seen) == count
    seen
  end
end
