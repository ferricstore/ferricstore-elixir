defmodule FerricStore.Flow.ArchiveTest do
  # S3 Flow Archive (ADR-068): policy :archive, handshake schema bypass,
  # capability gating, all 5 commands, codec decoding, lazy deduplicating stream,
  # restore error classification, and erase timeout/error safety.
  use ExUnit.Case, async: true

  alias FerricStore.{Codec, Error, Flow, Protocol}
  alias FerricStore.Flow.{Archive, PolicyRequest, PolicySnapshot}
  alias FerricStore.Test.NativeServer
  alias FerricStore.Transport.CapabilityErrors

  @policy_set Protocol.opcode(:flow_policy_set)
  @command_exec Protocol.opcode(:command_exec)
  @archive_status Protocol.opcode(:flow_archive_status)
  @archive_get Protocol.opcode(:flow_archive_get)
  @archive_list Protocol.opcode(:flow_archive_list)
  @archive_restore Protocol.opcode(:flow_archive_restore)
  @archive_erase Protocol.opcode(:flow_archive_erase)

  describe "policy :archive option" do
    test "validates 1..32 [a-z0-9-] != none, accepts nil and :none, rejects state-level" do
      assert %{"type" => "invoice", "archive" => "audit"} ==
               Flow.policy_set_payload("invoice", archive: "audit")

      assert %{"type" => "invoice", "archive" => "tier-1-cold"} ==
               Flow.policy_set_payload("invoice", archive: "tier-1-cold")

      assert %{"type" => "invoice", "archive" => nil} ==
               Flow.policy_set_payload("invoice", archive: nil)

      assert %{"type" => "invoice", "archive" => nil} ==
               Flow.policy_set_payload("invoice", archive: :none)

      omitted = Flow.policy_set_payload("invoice", max_releases: 5)
      refute Map.has_key?(omitted, "archive")

      for bad <- [
            "",
            "none",
            "Audit",
            "bad_name",
            "bad.name",
            String.duplicate("a", 33),
            :audit,
            123
          ] do
        assert {:error, {:invalid_policy_option, "archive"}} ==
                 Flow.policy_set_payload("invoice", archive: bad)
      end

      assert {:error, {:unsupported_policy_options, ["archive"]}} ==
               Flow.policy_set_payload("invoice", states: %{"queued" => [archive: "audit"]})
    end

    test "emits ARCHIVE in text form when type-level retention is set and preserves nil in map form" do
      {:ok, @policy_set, map_payload} =
        PolicyRequest.build(%{"type" => "invoice", "archive" => nil})

      assert Map.has_key?(map_payload, "archive")
      assert map_payload["archive"] == nil

      {:ok, @command_exec, %{"command" => "FLOW.POLICY.SET", "args" => set_args}} =
        PolicyRequest.build(%{
          "type" => "invoice",
          "archive" => "audit",
          "retention" => %{"ttl_ms" => 86_400_000}
        })

      assert ["invoice", "ARCHIVE", "audit", "RETENTION_TTL_MS", "86400000"] == set_args

      {:ok, @command_exec, %{"command" => "FLOW.POLICY.SET", "args" => clear_args}} =
        PolicyRequest.build(%{
          "type" => "invoice",
          "archive" => nil,
          "retention" => %{"ttl_ms" => 86_400_000}
        })

      assert ["invoice", "ARCHIVE", "NONE", "RETENTION_TTL_MS", "86400000"] == clear_args
    end

    test "decodes archive on PolicySnapshot" do
      assert {:ok, %PolicySnapshot{archive: "audit"}} =
               PolicySnapshot.decode(
                 %{"type" => "invoice", "generation" => 1, "archive" => "audit"},
                 "invoice"
               )

      assert {:ok, %PolicySnapshot{archive: nil}} =
               PolicySnapshot.decode(
                 %{"type" => "invoice", "generation" => 0},
                 "invoice"
               )
    end

    test "connects to v0.2.18 handshake lacking archive in FLOW.POLICY.SET schema and gates on flow_archive" do
      # Real v0.2.18 handshake does NOT list "archive" in schemas["FLOW.POLICY.SET"]["fields"]!
      v0218_startup = startup(true)
      refute "archive" in v0218_startup["capabilities"]["schemas"]["FLOW.POLICY.SET"]["fields"]

      %{client: client} =
        start_client(v0218_startup, fn
          %{opcode: @policy_set, payload: %{"archive" => archive}} ->
            %{"type" => "invoice", "generation" => 1, "archive" => archive}

          %{opcode: @command_exec, payload: %{"command" => "FLOW.POLICY.SET"}} ->
            %{"type" => "invoice", "generation" => 2, "archive" => "audit"}

          _other ->
            "OK"
        end)

      assert %PolicySnapshot{archive: "audit", generation: 1} =
               Flow.policy_set(client, "invoice", archive: "audit")

      assert %PolicySnapshot{archive: nil, generation: 1} =
               Flow.policy_set(client, "invoice", archive: :none)

      assert %PolicySnapshot{archive: "audit", generation: 2} =
               Flow.policy_set(client, "invoice", archive: "audit", retention: [ttl_ms: 1_000])
    end

    test "refuses policy :archive locally on older server without flow_archive while allowing non-archive policies" do
      %{client: client} =
        start_client(startup(false), fn
          %{opcode: @policy_set} -> %{"type" => "invoice", "generation" => 1}
          _other -> "OK"
        end)

      assert {:error, %Error{raw: {:flow_archive_unsupported, msg1}}} =
               Flow.policy_set(client, "invoice", archive: "audit")

      assert msg1 =~ "requires ferricstore2 0.2.18 or newer"

      assert {:error, %Error{raw: {:flow_archive_unsupported, msg2}}} =
               Flow.policy_set(client, "invoice", archive: nil)

      assert msg2 =~ "requires ferricstore2 0.2.18 or newer"

      assert {:error, %Error{raw: {:flow_archive_unsupported, msg3}}} =
               Flow.policy_set(client, "invoice", archive: "audit", retention: [ttl_ms: 1_000])

      assert msg3 =~ "requires ferricstore2 0.2.18 or newer"

      for op <- [@policy_set, @command_exec] do
        refute_receive {:native_server_request, %{opcode: ^op}}, 50
      end

      # Policies without :archive continue working on older servers!
      assert %PolicySnapshot{generation: 1} =
               Flow.policy_set(client, "invoice", max_releases: 10)
    end
  end

  describe "capability gating and validation for archive commands" do
    test "refuses all 5 archive commands locally when flow_archive is absent" do
      %{client: client} = start_client(startup(false))

      for call <- [
            fn -> Archive.status(client) end,
            fn -> Archive.get(client, "inv-1") end,
            fn -> Archive.list(client, "invoice") end,
            fn -> Archive.restore(client, "inv-1") end,
            fn -> Archive.erase(client, "inv-1") end
          ] do
        assert {:error, %Error{raw: {:flow_archive_unsupported, msg}}} = call.()
        assert msg =~ "requires ferricstore2 0.2.18 or newer"
      end

      for op <- [@archive_status, @archive_get, @archive_list, @archive_restore, @archive_erase] do
        refute_receive {:native_server_request, %{opcode: ^op}}, 50
      end
    end

    test "maps HTTP older-server refusals for archive commands and policy archive" do
      for name <- [
            "FLOW.ARCHIVE.STATUS",
            "FLOW.ARCHIVE.GET",
            "FLOW.ARCHIVE.LIST",
            "FLOW.ARCHIVE.RESTORE",
            "FLOW.ARCHIVE.ERASE"
          ] do
        assert {:error, {:flow_archive_unsupported, msg}} =
                 CapabilityErrors.translate_http(
                   %{"command" => name, "opcode" => @archive_status, "payload" => %{}},
                   {:error, %{"message" => "ERR unknown command '#{name}'"}}
                 )

        assert msg =~ "requires ferricstore2 0.2.18 or newer"
      end

      assert {:error, {:flow_archive_unsupported, msg}} =
               CapabilityErrors.translate_http(
                 %{
                   "command" => "FLOW.POLICY.SET",
                   "opcode" => @policy_set,
                   "payload" => %{"type" => "invoice", "archive" => "audit"}
                 },
                 {:error, %{"message" => "ERR flow policy has no option archive"}}
               )

      assert msg =~ "requires ferricstore2 0.2.18 or newer"
    end

    test "validates option bounds before sending" do
      %{client: client} = start_client(startup(true))

      assert {:error, %Error{}} = Archive.status(client, objects: "yes")
      assert {:error, %Error{}} = Archive.get(client, "")
      assert {:error, %Error{}} = Archive.get(client, "inv-1", history: -1)
      assert {:error, %Error{}} = Archive.get(client, "inv-1", history: 10_001)
      assert {:error, %Error{}} = Archive.get(client, "inv-1", from_ms: 200, to_ms: 100)
      assert {:error, %Error{}} = Archive.get(client, "inv-1", max_bytes: -1)
      assert {:error, %Error{}} = Archive.list(client, "")
      assert {:error, %Error{}} = Archive.list(client, "invoice", limit: 0)
      assert {:error, %Error{}} = Archive.list(client, "invoice", limit: 1_001)
      assert {:error, %Error{}} = Archive.list(client, "invoice", from_ms: 50, to_ms: 10)
      assert {:error, %Error{}} = Archive.restore(client, "inv-1", retention_ttl_ms: 0)
      assert {:error, %Error{}} = Archive.erase(client, "inv-1", from_ms: 10, to_ms: 5)
    end
  end

  describe "status, get, list, stream, restore, and erase behavior" do
    test "status decodes classes and optional objects" do
      %{client: client} =
        start_client(startup(true), fn
          %{opcode: @archive_status, payload: payload} ->
            base = %{
              "configured" => true,
              "last_error" => nil,
              "last_error_at_ms" => nil,
              "classes" => [
                %{
                  "class" => "audit",
                  "packs" => 2,
                  "flows" => 10,
                  "bytes" => 4096,
                  "raw_bytes" => 16_384,
                  "finished_from_ms" => 1_000,
                  "finished_to_ms" => 2_000,
                  "begun" => 0,
                  "waiting" => 1,
                  "waiting_bytes" => 512,
                  "waiting_since_ms" => 2_500,
                  "unreadable" => 0
                }
              ]
            }

            if payload["objects"], do: Map.put(base, "objects", ["audit/flows/a.fpk"]), else: base

          _other ->
            "OK"
        end)

      assert {:ok, %{configured: true, objects: nil, classes: [%{class: "audit", packs: 2}]}} =
               Archive.status(client)

      assert {:ok, %{objects: ["audit/flows/a.fpk"]}} = Archive.status(client, objects: true)
    end

    test "get decodes payload/result/values/history with codec, returns nil only on nil, never swallows errors" do
      %{client: client} =
        start_client(startup(true), fn
          %{opcode: @archive_get, payload: %{"id" => "found"}} ->
            %{
              "id" => "found",
              "type" => "invoice",
              "state" => "completed",
              "payload" => Jason.encode!(%{"books" => 3}),
              "result" => Jason.encode!(%{"paid" => true}),
              "values" => %{"meta" => Jason.encode!(%{"tier" => "gold"})},
              "history" => [
                [
                  "1000-1",
                  %{"event" => "completed", "result" => Jason.encode!(%{"paid" => true})}
                ]
              ],
              "archive" => %{"class" => "audit", "pack" => "pack-1", "unreadable" => []}
            }

          %{opcode: @archive_get, payload: %{"id" => "missing"}} ->
            nil

          %{opcode: @archive_get, payload: %{"id" => "frozen"}} ->
            {:reply, "ERR object audit/flows/pack.fpk must be thawed", status: 1}

          _other ->
            "OK"
        end)

      assert {:ok, flow} =
               Archive.get(client, "found", partition_key: "acme", history: 5, codec: Codec.JSON)

      assert flow["payload"] == %{"books" => 3}
      assert flow["result"] == %{"paid" => true}
      assert flow["values"]["meta"] == %{"tier" => "gold"}
      assert [["1000-1", %{"result" => %{"paid" => true}}]] = flow["history"]
      assert flow["archive"]["class"] == "audit"

      assert {:ok, nil} == Archive.get(client, "missing")
      assert nil == Flow.archive_get(client, "missing")

      # Errors MUST NEVER become nil!
      assert {:error, %Error{message: msg}} = Archive.get(client, "frozen")
      assert msg =~ "thawed"
    end

    test "stream is lazy, pages across empty pages with non-nil cursor, and deduplicates {partition_key, id, version}" do
      {:ok, fetched_pages} = Agent.start_link(fn -> 0 end)
      test_pid = self()

      %{client: client} =
        start_client(startup(true), fn
          %{opcode: @archive_list, payload: payload} ->
            Agent.update(fetched_pages, &(&1 + 1))

            case payload["cursor"] do
              nil ->
                %{
                  "flows" => [
                    entry("acme", "f-1", 3, "p1"),
                    entry("acme", "f-2", 2, "p1")
                  ],
                  "cursor" => "p1:2",
                  "unreadable" => []
                }

              "p1:2" ->
                # Empty page with non-nil cursor! Must keep paging!
                %{
                  "flows" => [],
                  "cursor" => "p2:0",
                  "unreadable" => [%{"pack" => "bad-pack", "why" => "damaged"}]
                }

              "p2:0" ->
                # Duplicate {acme, f-2, 2} must be deduplicated, while {acme, f-2, 5}
                # (reused id/new version) and {other, f-2, 2} are kept.
                %{
                  "flows" => [
                    entry("acme", "f-2", 2, "p2"),
                    entry("acme", "f-2", 5, "p2"),
                    entry("other", "f-2", 2, "p2")
                  ],
                  "cursor" => nil,
                  "unreadable" => []
                }
            end

          _other ->
            "OK"
        end)

      # Laziness: taking 1 element only fetches page 1!
      assert [%{id: "f-1"}] = client |> Archive.stream("invoice", limit: 2) |> Enum.take(1)
      assert Agent.get(fetched_pages, & &1) == 1

      # Full stream: crosses empty page, calls on_unreadable, deduplicates {partition_key, id, version}
      Agent.update(fetched_pages, fn _ -> 0 end)

      items =
        client
        |> Archive.stream("invoice",
          limit: 2,
          on_unreadable: fn list -> send(test_pid, {:unreadable, list}) end
        )
        |> Enum.to_list()

      assert Agent.get(fetched_pages, & &1) == 3

      assert Enum.map(items, &{&1.partition_key, &1.id, &1.version}) == [
               {"acme", "f-1", 3},
               {"acme", "f-2", 2},
               {"acme", "f-2", 5},
               {"other", "f-2", 2}
             ]

      assert_received {:unreadable, [%{pack: "bad-pack", why: "damaged"}]}
    end

    test "restore decodes with codec and classifies all restore error categories" do
      %{client: client} =
        start_client(startup(true), fn
          %{opcode: @archive_restore, payload: %{"id" => "ok"}} ->
            %{
              "id" => "ok",
              "type" => "invoice",
              "state" => "completed",
              "result" => Jason.encode!(%{"ok" => 1}),
              "archive" => %{"class" => "audit", "pack" => "p1", "unreadable" => []}
            }

          %{opcode: @archive_restore, payload: %{"id" => "exists"}} ->
            {:reply, "ERR flow already exists", status: 1}

          %{opcode: @archive_restore, payload: %{"id" => "missing"}} ->
            {:reply, "ERR flow not found", status: 1}

          %{opcode: @archive_restore, payload: %{"id" => "damaged"}} ->
            {:reply, "ERR a later Flow of the id may be in a pack that cannot be read, p9",
             status: 1}

          %{opcode: @archive_restore, payload: %{"id" => "deleted"}} ->
            {:reply,
             "ERR a later Flow of the id was in p9 and is deleted; TO says which one is meant",
             status: 1}

          %{opcode: @archive_restore, payload: %{"id" => "busy"}} ->
            {:reply,
             %{
               "code" => "busy",
               "message" => "ERR server busy",
               "retryable" => true,
               "safe_to_retry" => true,
               "retry_after_ms" => 0
             }, status: 4}

          _other ->
            "OK"
        end)

      assert {:ok, %{"result" => %{"ok" => 1}}} =
               Archive.restore(client, "ok", codec: Codec.JSON, retention_ttl_ms: 60_000)

      for {id, expected_kind} <- [
            {"exists", :already_exists},
            {"missing", :not_found},
            {"damaged", :later_run_unreadable},
            {"deleted", :later_run_deleted},
            {"busy", :busy}
          ] do
        assert {:error, %Error{raw: {:archive_restore_error, ^expected_kind, _}} = err} =
                 Archive.restore(client, id)

        assert Archive.classify_restore_error(err) == expected_kind
        if expected_kind == :busy, do: assert(err.status == :busy)
      end
    end

    test "erase decodes node state, uses 60_000ms default timeout, and never treats errors/timeouts as done" do
      %{client: client} =
        start_client(startup(true), fn
          %{opcode: @archive_erase, payload: %{"id" => "ok-fin"}} ->
            %{"flows" => 1, "packs" => 1, "node" => "finished"}

          %{opcode: @archive_erase, payload: %{"id" => "ok-run"}} ->
            %{"flows" => 0, "packs" => 0, "node" => "running"}

          %{opcode: @archive_erase, payload: %{"id" => "ok-nil"}} ->
            %{"flows" => 0, "packs" => 0, "node" => nil}

          %{opcode: @archive_erase, payload: %{"id" => "partial"}} ->
            {:reply, "ERR not all is erased: pack-9: frozen", status: 1}

          %{opcode: @archive_erase, payload: %{"id" => "slow"}} ->
            :noreply

          _other ->
            "OK"
        end)

      assert {:ok, %{flows: 1, packs: 1, node: :finished}} = Archive.erase(client, "ok-fin")
      assert {:ok, %{flows: 0, packs: 0, node: :running}} = Archive.erase(client, "ok-run")
      assert {:ok, %{flows: 0, packs: 0, node: nil}} = Archive.erase(client, "ok-nil")

      # Verify default deadline_ms is ~60_000 ms (far above standard 5_000 ms)
      assert_receive {:native_server_request,
                      %{opcode: @archive_erase, payload: %{"id" => "ok-fin"} = wire_payload}}

      assert is_integer(wire_payload["deadline_ms"]) and wire_payload["deadline_ms"] > 30_000

      # Partial erase error and timeout MUST return {:error, %Error{}}, NEVER {:ok, ...}
      assert {:error, %Error{message: msg}} = Archive.erase(client, "partial")
      assert msg =~ "not all is erased"

      assert {:error, %Error{raw: :timeout}} = Archive.erase(client, "slow", timeout: 100)
    end
  end

  defp entry(pk, id, version, pack) do
    %{
      "id" => id,
      "partition_key" => pk,
      "type" => "invoice",
      "state" => "completed",
      "created_at_ms" => 1_000,
      "finished_at_ms" => 2_000,
      "version" => version,
      "class" => "audit",
      "pack" => pack
    }
  end

  defp startup(archive?) do
    NativeServer.startup_payload()
    |> put_in(["capabilities", "flow_archive"], archive?)
  end

  defp start_client(startup, handler \\ fn _req -> "OK" end) do
    {:ok, port_holder} = Agent.start_link(fn -> nil end)

    response_fun = fn request ->
      case request.opcode do
        opcode when opcode in [0x0001, 0x000C] -> startup
        0x0007 -> NativeServer.topology_payload(Agent.get(port_holder, & &1))
        _other -> handler.(request)
      end
    end

    {:ok, server} = NativeServer.start_link(owner: self(), response_fun: response_fun)
    port = NativeServer.port(server)
    Agent.update(port_holder, fn _ -> port end)
    url = "ferric://127.0.0.1:#{port}"
    {:ok, client} = FerricStore.start_link(url: url)
    on_exit(fn -> FerricStore.close(client) end)
    %{client: client, url: url, server: server}
  end
end
