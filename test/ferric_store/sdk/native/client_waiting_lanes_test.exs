defmodule FerricStore.SDK.Native.ClientWaitingLanesTest do
  use ExUnit.Case, async: true

  alias FerricStore.{Flow, SDK}
  alias FerricStore.SDK.Flow, as: SDKFlow
  alias FerricStore.SDK.Native.Client
  alias FerricStore.Test.{ClientRuntime, NativeServer}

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

  test "cancelling a timeout: :infinity blocking call keeps the server_wait grace period" do
    client = start(fn _request -> :noreply end)

    request =
      FerricStore.Client.async_native(
        client,
        @claim,
        %{"type" => "email", "worker" => "w", "block_ms" => 30_000},
        timeout: :infinity
      )

    assert_receive {:native_server_request, %{opcode: @claim, request_id: request_id}}, 1_000
    connection = only_connection(client)
    assert :ok = FerricStore.Client.cancel_async(request)

    assert_eventually(fn ->
      case :sys.get_state(connection).pending[request_id] do
        %{phase: :discarding} -> true
        _other -> false
      end
    end)

    pending = :sys.get_state(connection).pending[request_id]
    assert pending.server_wait == 30_000
    assert is_reference(pending.timer)
    remaining = Process.read_timer(pending.timer)
    assert is_integer(remaining) and remaining > 25_000
    refute :sys.get_state(connection).drain.active
    assert Process.alive?(connection)
    assert {:ok, "value"} = SDK.get(client, "key", timeout: 500)
    assert only_connection(client) == connection
  end

  test "timing out a BLOCK 0 call retires the connection after sibling calls finish so future items are not stolen" do
    store = start_supervised!({Agent, fn -> %{lists: %{}, waiters: []} end})

    client =
      start(fn
        %{opcode: @command, payload: %{"command" => "BLPOP", "args" => [key, "0"]}} ->
          handler = self()

          Agent.update(store, fn state -> %{state | waiters: [{handler, key} | state.waiters]} end)

          :noreply

        %{opcode: @command, payload: %{"command" => "RPUSH", "args" => [key, item]}} ->
          server_rpush(store, key, item)

        %{opcode: @command, payload: %{"command" => "LRANGE", "args" => [key, "0", "-1"]}} ->
          Agent.get(store, fn state -> Map.get(state.lists, key, []) end)

        _request ->
          {:reply_after, 250, []}
      end)

    other = Task.async(fn -> claim(client, block_ms: 250) end)
    assert_receive {:native_server_request, %{opcode: @claim}}, 1_000
    old_connection = only_connection(client)
    old_monitor = Process.monitor(old_connection)

    assert {:error, :timeout} = SDK.command(client, "BLPOP", ["mailbox", "0"], timeout: 50)
    assert_receive {:native_server_request, %{opcode: @command}}, 1_000

    # New callers immediately route to a fresh connection while the sibling finishes draining.
    assert {:ok, "value"} = SDK.get(client, "concurrent", timeout: 1_000)
    assert only_connection(client) != old_connection

    # Sibling in-flight request completes cleanly instead of dying with :late_response_timeout.
    assert Task.await(other, 2_000) == []

    # Once the sibling finishes, the old connection closes so the server tears down BLPOP 0.
    assert_receive {:DOWN, ^old_monitor, :process, ^old_connection, :normal}, 1_000
    assert_receive {:native_server_disconnected, _handler, _reason}, 1_000

    # New requests seamlessly open a fresh connection and future items are not stolen.
    assert {:ok, 1} = SDK.command(client, "RPUSH", ["mailbox", "letter"], timeout: 1_000)

    assert {:ok, ["letter"]} =
             SDK.command(client, "LRANGE", ["mailbox", "0", "-1"], timeout: 1_000)

    assert only_connection(client) != old_connection
  end

  test "timing out a solo BLOCK 0 call closes the connection immediately without stealing future items" do
    store = start_supervised!({Agent, fn -> %{lists: %{}, waiters: []} end})

    client =
      start(fn
        %{opcode: @command, payload: %{"command" => "BLPOP", "args" => [key, "0"]}} ->
          handler = self()

          Agent.update(store, fn state -> %{state | waiters: [{handler, key} | state.waiters]} end)

          :noreply

        %{opcode: @command, payload: %{"command" => "RPUSH", "args" => [key, item]}} ->
          server_rpush(store, key, item)

        %{opcode: @command, payload: %{"command" => "LRANGE", "args" => [key, "0", "-1"]}} ->
          Agent.get(store, fn state -> Map.get(state.lists, key, []) end)

        _request ->
          []
      end)

    assert {:ok, "value"} = SDK.get(client, "warmup", timeout: 500)
    old_connection = only_connection(client)
    old_monitor = Process.monitor(old_connection)

    assert {:error, :timeout} = SDK.command(client, "BLPOP", ["solo", "0"], timeout: 50)

    # Closes right away instead of waiting for drain_timeout (5s).
    assert_receive {:DOWN, ^old_monitor, :process, ^old_connection, :normal}, 500
    assert_receive {:native_server_disconnected, _handler, _reason}, 500

    assert {:ok, 1} = SDK.command(client, "RPUSH", ["solo", "letter"], timeout: 1_000)
    assert {:ok, ["letter"]} = SDK.command(client, "LRANGE", ["solo", "0", "-1"], timeout: 1_000)
    assert only_connection(client) != old_connection
  end

  defp server_rpush(store, key, item) do
    Agent.get_and_update(store, &apply_rpush(&1, key, item))
  end

  defp apply_rpush(state, key, item) do
    live_waiters = Enum.filter(state.waiters, fn {pid, _key} -> Process.alive?(pid) end)

    case Enum.split_with(live_waiters, fn {_pid, k} -> k == key end) do
      {[_stolen | rest_for_key], others} ->
        # Simulates a real server handing the item to an abandoned live BLPOP connection.
        {1, %{state | waiters: rest_for_key ++ others}}

      {[], _others} ->
        lists = Map.update(state.lists, key, [item], &(&1 ++ [item]))
        {length(lists[key]), %{state | lists: lists, waiters: live_waiters}}
    end
  end

  defp only_connection(client) do
    ClientRuntime.state(client)
    |> Map.fetch!(:connection_pool)
    |> Map.fetch!(:connections)
    |> Map.values()
    |> then(fn [connection] -> connection end)
  end

  defp assert_eventually(check, tries \\ 200) do
    cond do
      check.() -> :ok
      tries == 0 -> flunk("condition not met in time")
      true -> Process.sleep(5) && assert_eventually(check, tries - 1)
    end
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
