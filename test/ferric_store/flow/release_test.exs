defmodule FerricStore.Flow.ReleaseTest do
  use ExUnit.Case, async: true

  alias FerricStore.{Flow, Protocol, Queue, Workflow}
  alias FerricStore.Flow.{Options, Payload, PolicyCommand, PolicySnapshot}
  alias FerricStore.Test.NativeServer

  @release 0x0261
  @release_many 0x0262
  @claim_due Protocol.opcode(:flow_claim_due)

  setup do
    {:ok, port_holder} = Agent.start_link(fn -> nil end)

    {:ok, server} =
      NativeServer.start_link(
        owner: self(),
        response_fun: fn
          %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
            NativeServer.startup_payload()

          %{opcode: 0x0007} ->
            NativeServer.topology_payload(Agent.get(port_holder, & &1))

          %{opcode: @claim_due, payload: %{"return" => "RECORDS"}} ->
            [
              %{
                "id" => "job-rec",
                "type" => "email",
                "state" => "running",
                "run_state" => "queued",
                "partition_key" => "p",
                "lease_token" => "lease-rec",
                "fencing_token" => 7,
                "version" => 2,
                "priority" => 1,
                "attempts" => 1,
                "releases" => 0,
                "payload" => "hello",
                "payload_size" => 5,
                "payload_ref" => "ref-p",
                "result_ref" => nil,
                "error_ref" => nil,
                "created_at_ms" => 1_000,
                "updated_at_ms" => 1_001,
                "next_run_at_ms" => nil,
                "lease_deadline_ms" => 31_000,
                "lease_owner" => "elixir-worker",
                "attributes" => %{"tenant" => "acme"},
                "child_groups" => %{},
                "parent_flow_id" => nil,
                "parent_partition_key" => nil,
                "root_flow_id" => "job-rec",
                "correlation_id" => nil,
                "retention_ttl_ms" => 86_400_000,
                "terminal_retention_until_ms" => nil,
                "history_hot_max_events" => 64,
                "history_max_events" => 1_000,
                "ttl_ms" => nil
              }
            ]

          %{opcode: @claim_due} ->
            [["job-compact", "p", "lease-compact", 3, "queued", %{"tenant" => "acme"}]]

          %{opcode: @release_many, payload: %{"independent" => true, "items" => items}} ->
            for {_item, index} <- Enum.with_index(items),
                do: if(index == 0, do: "ok", else: ["error", "ERR stale flow lease"])

          _other ->
            "OK"
        end
      )

    port = NativeServer.port(server)
    Agent.update(port_holder, fn _missing -> port end)
    {:ok, client} = FerricStore.start_link(url: "ferric://127.0.0.1:#{port}")
    on_exit(fn -> FerricStore.close(client) end)
    {:ok, client: client}
  end

  test "the opcodes follow the server's native table" do
    assert Protocol.opcode(:flow_release) == @release
    assert Protocol.opcode(:flow_release_many) == @release_many
  end

  test "the low-level SDK exposes both commands" do
    Code.ensure_loaded!(FerricStore.SDK.Flow)
    assert function_exported?(FerricStore.SDK.Flow, :release, 3)
    assert function_exported?(FerricStore.SDK.Flow, :release_many, 3)
  end

  test "a release carries the lease, the time and the reason", %{client: client} do
    assert "OK" ==
             Flow.release(client, "job-1",
               lease_token: "lease",
               fencing_token: 3,
               partition_key: "p",
               run_at_ms: 2_000,
               reason: "deploy",
               now_ms: 1_000
             )

    assert_receive {:native_server_request, %{opcode: @release, payload: payload}}

    assert Map.delete(payload, "deadline_ms") == %{
             "id" => "job-1",
             "lease_token" => "lease",
             "fencing_token" => 3,
             "partition_key" => "p",
             "run_at_ms" => 2_000,
             "reason" => "deploy",
             "now_ms" => 1_000
           }
  end

  test "a release without a time or a reason sends neither" do
    payload = Payload.release_payload("job-1", lease_token: "lease", fencing_token: 3)
    assert Enum.sort(Map.keys(payload)) == ~w(fencing_token id lease_token now_ms)
  end

  test "the reason is plain text, whatever the codec" do
    payload =
      Payload.release_payload("job-1",
        lease_token: "lease",
        fencing_token: 3,
        reason: "deploy",
        codec: FerricStore.Codec.Json
      )

    assert payload["reason"] == "deploy"
  end

  test "a release needs the lease, and a reason of 1 to 64 bytes" do
    lease = [lease_token: "lease", fencing_token: 1]

    assert {:error, {:missing_flow_options, :release, [:fencing_token, :lease_token]}} =
             Options.validate(:release, [])

    assert :ok = Options.validate(:release, lease ++ [reason: String.duplicate("r", 64)])

    for reason <- ["", String.duplicate("r", 65), :deploy, 7] do
      assert {:error, {:invalid_flow_option, :release, :reason, _expected}} =
               Options.validate(:release, lease ++ [reason: reason])

      assert {:error, {:invalid_flow_option, :release_many, :reason, _expected}} =
               Options.validate(:release_many, reason: reason)
    end

    for run_at <- [-1, "1", 1.5] do
      assert {:error, {:invalid_flow_option, :release, :run_at_ms, _expected}} =
               Options.validate(:release, lease ++ [run_at_ms: run_at])
    end

    assert {:error, {:invalid_flow_option, :release, :lease_token, _expected}} =
             Options.validate(:release, lease_token: "", fencing_token: 1)

    assert {:error, {:unsupported_flow_options, :release, [:error]}} =
             Options.validate(:release, lease ++ [error: "no"])
  end

  test "release_many answers for each job when they are independent", %{client: client} do
    jobs = [
      {"job-1", "p", "lease-1", 1},
      %{id: "job-2", partition_key: "p", lease_token: "lease-2", fencing_token: 2}
    ]

    assert ["OK", ["error", "ERR stale flow lease"]] ==
             Flow.release_many(client, jobs, independent: true, reason: "deploy", now_ms: 1_000)

    assert_receive {:native_server_request, %{opcode: @release_many, payload: payload}}

    assert Map.delete(payload, "deadline_ms") == %{
             "items" => [["job-1", "p", "lease-1", 1], ["job-2", "p", "lease-2", 2]],
             "independent" => true,
             "reason" => "deploy",
             "now_ms" => 1_000
           }
  end

  test "release_many refuses a job without its lease and sends nothing for none",
       %{client: client} do
    assert [] == Flow.release_many(client, [])

    assert {:error, %FerricStore.Error{raw: {:invalid_flow_release_many_item, %{id: "job-1"}}}} =
             Flow.release_many(client, [%{id: "job-1"}])

    refute_receive {:native_server_request, %{opcode: @release_many}}, 50
  end

  test "a queue and a workflow release the jobs they claimed", %{client: client} do
    job = %{"id" => "job-1", "partition_key" => "p", "lease_token" => "l", "fencing_token" => 4}

    assert "OK" == Queue.release(Queue.new(client, "email"), job, reason: "deploy")

    assert_receive {:native_server_request, %{opcode: @release, payload: payload}}

    assert %{"id" => "job-1", "partition_key" => "p", "fencing_token" => 4, "reason" => "deploy"} =
             payload

    assert "OK" ==
             Workflow.release(Workflow.new(client, "order"), "order-1",
               lease_token: "l",
               fencing_token: 5,
               run_at_ms: 9
             )

    assert_receive {:native_server_request, %{opcode: @release, payload: payload}}
    assert %{"id" => "order-1", "fencing_token" => 5, "run_at_ms" => 9} = payload

    assert "OK" == Queue.release_many(Queue.new(client, "email"), [{"job-1", "l", 4}])
    assert_receive {:native_server_request, %{opcode: @release_many, payload: payload}}
    assert payload["items"] == [["job-1", "l", 4]]
  end

  test "release_many accepts claimed job maps from Flow.claim_due and Queue.claim and still rejects typo keys",
       %{client: client} do
    queue = Queue.new(client, "email")

    compact_jobs = Flow.claim_due(client, "email", worker: "w1")

    assert [
             %{
               "id" => "job-compact",
               "run_state" => "queued",
               "attributes" => %{"tenant" => "acme"}
             }
           ] =
             compact_jobs

    assert "OK" == Flow.release_many(client, compact_jobs, reason: "drain")
    assert_receive {:native_server_request, %{opcode: @release_many, payload: payload}}
    assert payload["items"] == [["job-compact", "p", "lease-compact", 3]]

    full_jobs = Queue.claim(queue, limit: 1)
    assert [%{"id" => "job-rec", "payload" => "hello", "releases" => 0}] = full_jobs

    assert "OK" == Queue.release_many(queue, full_jobs, reason: "drain")
    assert_receive {:native_server_request, %{opcode: @release_many, payload: payload}}
    assert payload["items"] == [["job-rec", "p", "lease-rec", 7]]

    assert "OK" == Flow.release_many(client, full_jobs, reason: "drain")
    assert_receive {:native_server_request, %{opcode: @release_many, payload: payload}}
    assert payload["items"] == [["job-rec", "p", "lease-rec", 7]]

    typo = %{
      "id" => "job-1",
      "lease_token" => "lease-1",
      "fencing_token" => 1,
      "fencing_tokn" => 1
    }

    assert {:error, %FerricStore.Error{raw: {:invalid_flow_release_many_item, ^typo}}} =
             Flow.release_many(client, [typo])

    assert {:error, %FerricStore.Error{raw: {:invalid_flow_release_many_item, ^typo}}} =
             Queue.release_many(queue, [typo])

    refute_receive {:native_server_request, %{opcode: @release_many}}, 50
  end

  test "a policy bounds the releases" do
    for value <- [0, 100, 1_000_000, nil] do
      assert {:ok, %{"max_releases" => ^value}} =
               PolicyCommand.set_payload("email", max_releases: value)
    end

    assert {:ok, %{"max_releases" => nil, "replace" => false}} =
             PolicyCommand.set_payload("email", replace: false, max_releases: nil)

    for value <- [-1, 1_000_001, 1.0, "5", :infinity] do
      assert {:error, {:invalid_policy_option, "max_releases"}} =
               PolicyCommand.set_payload("email", max_releases: value)
    end

    assert {:error, {:unsupported_policy_options, ["max_releases"]}} =
             PolicyCommand.set_payload("email", states: %{"queued" => [max_releases: 1]})

    answer = %{"type" => "email", "generation" => 1, "max_releases" => 5, "states" => %{}}
    assert {:ok, %PolicySnapshot{max_releases: 5}} = PolicySnapshot.decode(answer, "email")
  end
end
