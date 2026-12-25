defmodule FerricStore.SDK.Native.ClientWaitingLanesTest do
  use ExUnit.Case, async: true

  alias FerricStore.{Flow, SDK}
  alias FerricStore.SDK.Flow, as: SDKFlow
  alias FerricStore.SDK.Native.Client
  alias FerricStore.Test.NativeServer

  @first_lane 0x100000
  @claim FerricStore.Protocol.Opcodes.flow_claim_due()
  @command FerricStore.Protocol.Opcodes.command_exec()
  @compute FerricStore.Protocol.Opcodes.fetch_or_compute()
  @pipeline FerricStore.Protocol.Opcodes.pipeline()
  @get FerricStore.Protocol.Opcodes.get()

  # As the servers do it: the commands of a lane run one after the other.
  test "a claim that waits holds up no other call" do
    client = start(fn _request -> {:reply_after, 400, []} end)
    claim = Task.async(fn -> claim(client, block_ms: 400) end)
    assert_receive {:native_server_request, %{opcode: @claim, lane_id: waiting}}, 1_000

    assert {:ok, _value} = SDK.get(client, "key", timeout: 300)
    assert_receive {:native_server_request, %{opcode: @get, lane_id: 1}}

    assert waiting == @first_lane
    assert Task.await(claim) == []
  end

  test "claims that wait at the same time wait side by side, and the lanes are used again" do
    client = start(fn _request -> {:reply_after, 150, []} end)

    for _round <- 1..2 do
      claims = for _claim <- 1..3, do: Task.async(fn -> claim(client, block_ms: 150) end)
      lanes = for _claim <- claims, do: lane_of(@claim)
      assert Enum.sort(lanes) == [@first_lane, @first_lane + 1, @first_lane + 2]
      assert Task.await_many(claims) == [[], [], []]
    end
  end

  test "a claim that does not wait keeps to the lane of its connection" do
    client = start(fn _request -> [] end)
    assert claim(client, []) == []
    assert lane_of(@claim) == 1
    assert claim(client, block_ms: 200, lane_id: 7) == []
    assert lane_of(@claim) == 7
  end

  # Both servers wait without end when they are sent a 0.
  test "a claim with block_ms: 0 does not wait" do
    client = start(fn _request -> [] end)
    assert claim(client, block_ms: 0) == []
    assert_receive {:native_server_request, %{opcode: @claim, lane_id: 1, payload: payload}}
    refute Map.has_key?(payload, "block_ms")

    SDKFlow.claim_due(client, %{type: "email", worker: "w", block_ms: 0})
    assert_receive {:native_server_request, %{opcode: @claim, lane_id: 1, payload: payload}}
    refute Map.has_key?(payload, "block_ms")
  end

  test "commands that wait have a lane of their own too" do
    client = start(fn _request -> nil end)

    for {command, args} <- [
          {"BLPOP", ["jobs", "1"]},
          {"XREAD", ["BLOCK", "0", "STREAMS", "orders", "$"]},
          {"WAIT", ["1", "100"]},
          {"FETCH_OR_COMPUTE", ["page", "1000"]},
          {"FLOW.CLAIM_DUE", ["email", "WORKER", "w", "BLOCK", "100"]}
        ] do
      SDK.command(client, command, args)
      assert {command, lane_of(@command)} == {command, @first_lane}
    end

    for {command, args} <- [{"LPOP", ["jobs"]}, {"XREAD", ["STREAMS", "orders", "0"]}] do
      SDK.command(client, command, args)
      assert {command, lane_of(@command)} == {command, 1}
    end

    SDK.fetch_or_compute(client, "page", 1_000)
    assert lane_of(@compute) == @first_lane
  end

  test "a pipeline waits as long as its commands do" do
    client = start(fn _request -> {:reply, ["OK", nil]} end)
    Client.pipeline(client, [["SET", "key", "value"], ["BLPOP", "jobs", "1"]], [], [])
    assert lane_of(@pipeline) == @first_lane
    Client.pipeline(client, [["SET", "key", "value"], ["LPOP", "jobs"]], [], [])
    assert lane_of(@pipeline) == 1
  end

  test "the client keeps within the lanes that the server allows a connection" do
    limits = %{"capabilities" => %{"multiplexing" => %{"max_lanes_per_connection" => 4}}}
    client = start(fn _request -> {:reply_after, 150, []} end, limits)
    claims = for _claim <- 1..3, do: Task.async(fn -> claim(client, block_ms: 150) end)
    lanes = for _claim <- claims, do: lane_of(@claim)
    assert Enum.sort(lanes) == [1, @first_lane, @first_lane + 1]
    Task.await_many(claims)
  end

  test "the client waits for the answer as long as the server may take, and its own time" do
    client = start(fn _request -> {:reply_after, 5_200, []} end)
    asked = System.monotonic_time(:millisecond)

    commands = [
      Task.async(fn -> claim(client, block_ms: 5_100) end),
      Task.async(fn ->
        SDKFlow.claim_due(client, %{type: "email", worker: "w", block_ms: 5_100})
      end),
      Task.async(fn -> SDK.command(client, "BLPOP", ["jobs", "5"]) end),
      Task.async(fn -> SDK.command(client, "BLPOP", ["jobs", "0"]) end),
      # A timeout that the caller names holds.
      Task.async(fn -> claim(client, block_ms: 5_100, timeout: 200) end),
      Task.async(fn -> claim(client, block_ms: 5_100, call_timeout: 300) end)
    ]

    assert [[], {:ok, []}, {:ok, []}, {:ok, []}, {:error, timeout}, {:error, call_timeout}] =
             Task.await_many(commands, 9_000)

    assert System.monotonic_time(:millisecond) - asked < 7_000
    assert timeout.raw == :timeout
    assert call_timeout.raw == :timeout
  end

  # The connection would close at the end of the caller's own time, and take the
  # other calls with it.
  test "a claim that its caller gives up on leaves the other calls alone" do
    client = start(fn _request -> {:reply_after, 600, []} end)
    others = for _call <- 1..2, do: Task.async(fn -> claim(client, block_ms: 500) end)
    assert {:error, %{raw: :timeout}} = claim(client, block_ms: 500, timeout: 50)
    assert Task.await_many(others) == [[], []]
  end

  defp claim(client, opts), do: Flow.claim_due(client, "email", [worker: "w"] ++ opts)

  defp lane_of(opcode) do
    assert_receive {:native_server_request, %{opcode: ^opcode, lane_id: lane}}, 1_000
    lane
  end

  defp start(answer, startup \\ %{}) do
    {:ok, port} = Agent.start_link(fn -> nil end)

    response = fn
      %{opcode: opcode} when opcode in [0x0001, 0x000C] ->
        NativeServer.startup_payload(startup)

      %{opcode: 0x0007} ->
        NativeServer.topology_payload(Agent.get(port, & &1))

      %{opcode: opcode} = request when opcode in [@claim, @command, @compute, @pipeline] ->
        answer.(request)

      _request ->
        "value"
    end

    {:ok, server} = NativeServer.start_link(owner: self(), response_fun: response)
    Agent.update(port, fn _unknown -> NativeServer.port(server) end)
    seeds = [{"127.0.0.1", NativeServer.port(server)}]
    {:ok, client} = SDK.start_link(seeds: seeds, connections_per_endpoint: 1)
    on_exit(fn -> SDK.close(client) end)
    client
  end
end
