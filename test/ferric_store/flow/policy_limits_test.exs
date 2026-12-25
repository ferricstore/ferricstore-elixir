defmodule FerricStore.Flow.PolicyLimitsTest do
  @moduledoc """
  A limit on how many Flows of a state run at once, and how long a type keeps its Flows.
  """
  use ExUnit.Case, async: true

  alias FerricStore.Flow
  alias FerricStore.Flow.{PolicyCommand, PolicySnapshot}
  alias FerricStore.Protocol.Opcodes
  alias FerricStore.Test.ClientRuntime

  defmodule Client do
    use GenServer

    def start_link(owner), do: GenServer.start_link(__MODULE__, owner) |> ClientRuntime.wrap()

    @impl true
    def init(owner), do: {:ok, owner}

    @impl true
    def handle_call({:admitted_submission, gate, request}, from, owner) do
      :ok = ClientRuntime.release_submission(gate)
      handle_call(request, from, owner)
    end

    def handle_call({:request, opcode, payload, _context}, _from, owner),
      do: answer(opcode, payload, owner)

    def handle_call({:command, opcode, _key, payload, _context}, _from, owner),
      do: answer(opcode, payload, owner)

    defp answer(opcode, payload, owner) do
      send(owner, {:sent, opcode, payload})
      {:reply, {:ok, %{"type" => "render", "generation" => 1, "states" => %{}}}, owner}
    end
  end

  setup do
    {:ok, client} = Client.start_link(self())
    {:ok, client: client}
  end

  describe "how many Flows of a state run at once" do
    test "a number is sent as the limit that the server knows", %{client: client} do
      assert %PolicySnapshot{} =
               Flow.policy_set(client, "render", states: [queued: [mode: :fifo, max_running: 2]])

      opcode = Opcodes.flow_policy_set()
      assert_received {:sent, ^opcode, %{"states" => %{"queued" => state}}}

      assert state == %{
               "mode" => :fifo,
               "governance" => %{"limits" => %{"running" => %{"limit" => 2}}}
             }
    end

    test "the server's own form is taken as well" do
      limits = %{limits: %{running: %{limit: 3}}}

      assert {:ok, %{"states" => %{"queued" => state}}} =
               PolicyCommand.set_payload("render", states: %{"queued" => [governance: limits]})

      assert state == %{"governance" => %{"limits" => %{"running" => %{"limit" => 3}}}}
    end

    test "nil takes the limit away" do
      assert {:ok, %{"states" => %{"queued" => %{"governance" => nil}}}} =
               PolicyCommand.set_payload("render", states: %{"queued" => [max_running: nil]})
    end

    test "what no server would take is refused before it is sent" do
      for {policy, field} <- [
            {[max_running: 0], "states.queued.max_running"},
            {[max_running: -1], "states.queued.max_running"},
            {[max_running: 1.5], "states.queued.max_running"},
            {[max_running: "2"], "states.queued.max_running"},
            {[governance: 2], "states.queued.governance"},
            {[max_running: 2, governance: %{limits: %{}}], "states.queued.max_running"}
          ] do
        assert {:error, {:invalid_policy_option, ^field}} =
                 PolicyCommand.set_payload("render", states: %{"queued" => policy})
      end
    end

    test "a limit belongs to a state, not to the type" do
      assert {:error, {:unsupported_policy_options, ["max_running"]}} =
               PolicyCommand.set_payload("render", max_running: 2)
    end
  end

  describe "how long a type keeps its Flows" do
    test "goes in the form of the command that servers take it in", %{client: client} do
      assert %PolicySnapshot{type: "render"} =
               Flow.policy_set(client, "render",
                 expected_generation: 3,
                 replace: false,
                 max_active_ms: :infinity,
                 max_releases: 5,
                 indexed_attributes: ["customer", :region],
                 indexed_state_meta: ["tenant"],
                 retry: [
                   max_retries: 4,
                   exhausted_to: "stuck",
                   backoff: [kind: :fixed, base_ms: 10, max_ms: 100, jitter_pct: 1]
                 ],
                 retention: [ttl_ms: 60_000, history_max_events: 50],
                 states: [
                   queued: [
                     mode: :fifo,
                     retry: %{max_retries: 1},
                     retention: %{ttl_ms: 5_000}
                   ]
                 ]
               )

      opcode = Opcodes.command_exec()
      assert_received {:sent, ^opcode, %{"command" => "FLOW.POLICY.SET", "args" => args}}

      assert args ==
               ["render", "EXPECTED_GENERATION", "3", "REPLACE", "false"] ++
                 ["INDEXED_ATTRIBUTES", ~s(["customer","region"]), "INDEXED_STATE_META", "tenant"] ++
                 ["MAX_ACTIVE_MS", "infinity", "MAX_RELEASES", "5"] ++
                 ["MAX_RETRIES", "4", "BACKOFF", "fixed", "BASE_MS", "10", "MAX_MS", "100"] ++
                 ["JITTER_PCT", "1", "EXHAUSTED_TO", "stuck"] ++
                 ["RETENTION_TTL_MS", "60000", "HISTORY_MAX_EVENTS", "50"] ++
                 ["STATE", "queued", "MODE", "FIFO", "MAX_RETRIES", "1"] ++
                 ["RETENTION_TTL_MS", "5000"]
    end

    test "works through the module with maps too", %{client: client} do
      assert {:ok, %PolicySnapshot{}} =
               FerricStore.SDK.Flow.policy_set(client, %{
                 type: "render",
                 retention: %{ttl_ms: 60_000}
               })

      opcode = Opcodes.command_exec()

      assert_received {:sent, ^opcode, %{"args" => ["render", "RETENTION_TTL_MS", "60000"]}}
    end

    test "nothing given is nothing sent", %{client: client} do
      none = [states: nil, retry: nil, retention: nil]
      assert %PolicySnapshot{} = Flow.policy_set(client, "render", [max_releases: 5] ++ none)

      opcode = Opcodes.flow_policy_set()
      assert_received {:sent, ^opcode, payload}
      assert payload == %{"type" => "render", "max_releases" => 5}
    end

    test "without one the policy is sent as before", %{client: client} do
      Flow.policy_set(client, "render", max_releases: 5, states: %{"queued" => [retention: nil]})
      opcode = Opcodes.flow_policy_set()
      assert_received {:sent, ^opcode, %{"type" => "render", "max_releases" => 5}}
    end

    test "back to the default is said in words too", %{client: client} do
      Flow.policy_set(client, "render",
        max_releases: nil,
        indexed_attributes: nil,
        indexed_state_meta: nil,
        retention: [ttl_ms: 60_000]
      )

      assert_received {:sent, _opcode, %{"args" => args}}

      assert args ==
               ["render", "INDEXED_ATTRIBUTES", "[]", "INDEXED_STATE_META", ""] ++
                 ["MAX_RELEASES", "100", "RETENTION_TTL_MS", "60000"]
    end

    test "cannot go together with a limit of a state, and says so", %{client: client} do
      for rules <- [[max_running: 2], [governance: %{limits: %{}}], [max_running: nil]] do
        assert {:error, %FerricStore.Error{message: message}} =
                 Flow.policy_set(client, "render",
                   retention: [ttl_ms: 60_000],
                   states: [queued: rules]
                 )

        assert message =~ "two calls"
      end

      refute_received {:sent, _opcode, _payload}
    end
  end
end
