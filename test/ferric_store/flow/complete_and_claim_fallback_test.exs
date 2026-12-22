defmodule FerricStore.Flow.CompleteAndClaimFallbackTest do
  use ExUnit.Case, async: false

  alias FerricStore.Protocol
  alias FerricStore.SDK
  alias FerricStore.Test.NativeServer

  @complete_and_claim 0x025C
  @complete_many Protocol.opcode(:flow_complete_many)
  @claim_due Protocol.opcode(:flow_claim_due)
  @pipeline Protocol.opcode(:pipeline)

  @job %{
    "id" => "job-1",
    "partition_key" => "tenant-a",
    "lease_token" => "lease-1",
    "fencing_token" => 3
  }

  describe "a server that does not advertise flow_complete_and_claim_v1" do
    setup do
      start_client(NativeServer.startup_payload(), fn _request ->
        {:reply, "ERR native custom request payload is unsupported", status: 6}
      end)
    end

    test "complete_and_claim never sends the fused request and runs both commands", %{
      client: client
    } do
      assert %{completed: "OK", claimed: [_claimed]} =
               FerricStore.Flow.complete_and_claim(client, [@job], "emails", worker: "w1")

      opcodes = seen_opcodes()
      refute @complete_and_claim in opcodes
      assert @complete_many in opcodes
      assert @claim_due in opcodes
    end

    test "fallback: false reports the server cannot run it, without sending it", %{
      client: client
    } do
      assert {:error, %FerricStore.Error{raw: :flow_complete_and_claim_unsupported}} =
               FerricStore.Flow.complete_and_claim(client, [@job], "emails",
                 worker: "w1",
                 fallback: false
               )

      refute @complete_and_claim in seen_opcodes()
    end

    test "a COMPLETE_MANY + CLAIM_DUE pipeline is sent as a plain pipeline", %{client: client} do
      FerricStore.pipeline(client, pipeline_commands())

      opcodes = seen_opcodes()
      refute @complete_and_claim in opcodes
      assert @pipeline in opcodes
    end
  end

  describe "a server that advertises flow_complete_and_claim_v1" do
    setup do
      start_client(advertising_startup(), fn _request ->
        {:reply, "ERR unsupported claim option after partial work", status: 1}
      end)
    end

    test "a server error from the fused request is returned, never resent as two commands", %{
      client: client
    } do
      assert {:error, _reason} =
               FerricStore.Flow.complete_and_claim(client, [@job], "emails", worker: "w1")

      opcodes = seen_opcodes()
      assert @complete_and_claim in opcodes
      refute @complete_many in opcodes
      refute @claim_due in opcodes
    end

    test "a server error from a fused pipeline is not resent as a plain pipeline", %{
      client: client
    } do
      assert {:error, _reason} = FerricStore.pipeline(client, pipeline_commands())

      opcodes = seen_opcodes()
      assert @complete_and_claim in opcodes
      refute @pipeline in opcodes
    end
  end

  # The fused request is a compact native frame, which HTTP has no form for.
  describe "an HTTP client" do
    setup do
      test = self()
      bypass = Bypass.open()

      Bypass.expect(bypass, "POST", "/v1/commands", fn conn ->
        {:ok, body, conn} = Plug.Conn.read_body(conn)
        [%{"command" => command}] = Jason.decode!(body)["commands"]
        send(test, {:http_command, command})

        value =
          if command == "FLOW.CLAIM_DUE", do: [["job-2", "tenant-a", "lease-2", 4]], else: "OK"

        results = [%{"status" => "ok", "value" => value}]
        envelope = %{"encoding" => "ferricstore-json-v1", "results" => results}
        Plug.Conn.send_resp(conn, 200, Jason.encode!(envelope))
      end)

      {:ok, client} = FerricStore.start_link(url: "http://127.0.0.1:#{bypass.port}")
      on_exit(fn -> FerricStore.close(client) end)
      %{client: client}
    end

    test "complete_and_claim runs both commands", %{client: client} do
      assert %{completed: "OK", claimed: [%{"id" => "job-2", "lease_token" => "lease-2"}]} =
               FerricStore.Flow.complete_and_claim(client, [@job], "emails", worker: "w1")

      assert_received {:http_command, "FLOW.COMPLETE_MANY"}
      assert_received {:http_command, "FLOW.CLAIM_DUE"}
      refute_received {:http_command, _more}
    end

    test "fallback: false reports the transport cannot run it, without sending anything", %{
      client: client
    } do
      assert {:error, %FerricStore.Error{raw: %{error_code: "native_only"}}} =
               FerricStore.Flow.complete_and_claim(client, [@job], "emails",
                 worker: "w1",
                 fallback: false
               )

      refute_received {:http_command, _any}
    end
  end

  defp start_client(startup, fused_reply) do
    {:ok, port_holder} = Agent.start_link(fn -> nil end)

    response_fun = fn request ->
      case request.opcode do
        opcode when opcode in [0x0001, 0x000C] -> startup
        0x0007 -> NativeServer.topology_payload(Agent.get(port_holder, & &1))
        @complete_and_claim -> fused_reply.(request)
        @complete_many -> "OK"
        @claim_due -> [["job-2", "tenant-a", "lease-2", 4]]
        @pipeline -> [["ok", "OK"], ["ok", []]]
        _other -> "OK"
      end
    end

    {:ok, server} = NativeServer.start_link(owner: self(), response_fun: response_fun)
    Agent.update(port_holder, fn _missing -> NativeServer.port(server) end)

    {:ok, client} =
      SDK.start_link(
        seeds: [{"127.0.0.1", NativeServer.port(server)}],
        connections_per_endpoint: 1
      )

    on_exit(fn ->
      SDK.close(client)
      if Process.alive?(server), do: GenServer.stop(server)
    end)

    flush_requests()
    %{client: client}
  end

  defp advertising_startup do
    startup = NativeServer.startup_payload()
    path = ["capabilities", "response_codecs", "compact_response_opcodes"]
    update_in(startup, path, &Map.put(&1, "flow_complete_and_claim_v1", [@complete_and_claim]))
  end

  defp pipeline_commands do
    [
      %{
        opcode: @complete_many,
        body: %{"items" => [["job-1", "tenant-a", "lease-1", 3]], "now_ms" => 1_700_000_000_000}
      },
      %{opcode: @claim_due, body: %{"type" => "emails", "worker" => "w1", "limit" => 1}}
    ]
  end

  defp seen_opcodes do
    Process.sleep(50)
    flush_requests()
  end

  defp flush_requests(acc \\ []) do
    receive do
      {:native_server_request, %{opcode: opcode}} -> flush_requests([opcode | acc])
    after
      0 -> Enum.reverse(acc)
    end
  end
end
