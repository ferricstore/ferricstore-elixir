defmodule FerricStore.Test.FlowStore do
  @moduledoc false

  # A client whose Flows live in this process. A claim gives a lease and raises
  # the fence, and whatever ends a lease is refused when it is stale, as on the
  # server. Each command that changed a Flow is told to the owner as
  # `{:flow, command, id}`.
  #
  # `hold/2` keeps the next answer of a command back until `resume/1`;
  # `refuse/3` answers a command with an error from then on. `limit/2` sets how
  # many Flows may run; a claim for more than are free is refused as a whole.
  #
  # A Flow that starts in `{:crashed, state}` was left there by a worker whose
  # lease ran out: a claim for any state brings it.

  use GenServer

  alias FerricStore.Protocol
  alias FerricStore.Test.ClientRuntime

  @commands Map.new(
              ~w(claim_due complete complete_many transition retry fail release release_many
                 extend_lease step_continue)a,
              &{Protocol.opcode(:"flow_#{&1}"), &1}
            )

  @spec start(pid(), [{binary(), binary() | {:crashed, binary()}}]) :: {pid(), pid()}
  def start(owner, flows) do
    {:ok, store} = GenServer.start_link(__MODULE__, {owner, flows})
    {:ok, client} = ClientRuntime.wrap({:ok, store})
    {store, client}
  end

  def hold(store, command), do: GenServer.call(store, {:hold, command})
  def resume(store), do: GenServer.call(store, :resume)
  def refuse(store, command, reason), do: GenServer.call(store, {:refuse, command, reason})
  def limit(store, running), do: GenServer.call(store, {:limit, running})
  def flow(store, id), do: GenServer.call(store, {:flow, id})
  def calls(store, command), do: GenServer.call(store, {:calls, command})

  # What another worker does once the lease ran out.
  def steal(store, id), do: GenServer.call(store, {:steal, id})

  def add(store, id, state), do: GenServer.call(store, {:add, id, state})

  @impl true
  def init({owner, flows}) do
    flows = Map.new(flows, fn {id, state} -> {id, waiting(state)} end)

    {:ok,
     %{owner: owner, flows: flows, calls: [], hold: nil, held: nil, refused: %{}, limit: nil}}
  end

  @impl true
  def handle_call({:admitted_submission, gate, request}, from, state) do
    :ok = ClientRuntime.release_submission(gate)
    handle_call(request, from, state)
  end

  def handle_call({:command, opcode, _key, payload, context}, from, state),
    do: handle_call({:request, opcode, payload, context}, from, state)

  def handle_call({:request, opcode, payload, _context}, from, state) do
    command = Map.fetch!(@commands, opcode)
    state = %{state | calls: [{command, payload} | state.calls]}
    {reply, state} = answer(command, payload, state)

    if state.hold == command do
      send(state.owner, {:held, command})
      {:noreply, %{state | hold: nil, held: {from, reply}}}
    else
      {:reply, reply, state}
    end
  end

  def handle_call({:hold, command}, _from, state), do: {:reply, :ok, %{state | hold: command}}

  def handle_call(:resume, _from, %{held: {from, reply}} = state) do
    GenServer.reply(from, reply)
    {:reply, :ok, %{state | held: nil}}
  end

  def handle_call({:refuse, command, reason}, _from, state),
    do: {:reply, :ok, put_in(state.refused[command], reason)}

  def handle_call({:limit, running}, _from, state),
    do: {:reply, :ok, %{state | limit: running}}

  def handle_call({:add, id, flow_state}, _from, state),
    do: {:reply, :ok, put_in(state.flows[id], waiting(flow_state))}

  def handle_call({:flow, id}, _from, state), do: {:reply, state.flows[id], state}

  def handle_call({:calls, command}, _from, state),
    do: {:reply, for({^command, payload} <- Enum.reverse(state.calls), do: payload), state}

  def handle_call({:steal, id}, _from, state),
    do: {:reply, :ok, update_in(state.flows[id].fence, &(&1 + 1))}

  defp answer(command, _payload, %{refused: refused} = state) when is_map_key(refused, command),
    do: {{:error, refused[command]}, state}

  defp answer(:claim_due, %{"limit" => asked}, %{limit: limit} = state)
       when is_integer(limit) and asked > limit,
       do: {limit_refusal(asked, limit), state}

  defp answer(:claim_due, payload, state) do
    asked = payload["states"] || [payload["state"]]
    running = Enum.count(state.flows, fn {_id, flow} -> flow.state == "running" end)

    if state.limit && running + payload["limit"] > state.limit,
      do: {limit_refusal(payload["limit"], state.limit), state},
      else: claim_due(asked, payload, state)
  end

  defp answer(:extend_lease, %{"id" => id, "fencing_token" => fence} = payload, state) do
    case state.flows[id] do
      %{state: "running", fence: ^fence, from: from} ->
        short? = payload["return"] == "OK_ON_SUCCESS"
        {{:ok, if(short?, do: "OK", else: claim(id, from, fence))}, state}

      _stale ->
        {{:error, {:error, "ERR stale flow lease"}}, state}
    end
  end

  defp answer(:step_continue, %{"id" => id, "fencing_token" => fence, "to_state" => to}, state) do
    case state.flows[id] do
      %{state: "running", fence: ^fence} = flow ->
        state = put_in(state.flows[id], %{flow | from: to, fence: fence + 1})
        {{:ok, claim(id, to, fence + 1)}, state}

      _stale ->
        {{:error, {:error, "ERR stale flow lease"}}, state}
    end
  end

  defp answer(command, %{"items" => items}, state) do
    {answers, state} =
      Enum.map_reduce(items, state, fn item, state ->
        [id | rest] = item
        settle(command, id, List.last(rest), %{}, state)
      end)

    # As the server answers a batch with a refusal in it.
    mixed? = Enum.any?(answers, &is_list/1)
    {{:ok, Enum.map(answers, &if(mixed? and &1 == "OK", do: "ok", else: &1))}, state}
  end

  defp answer(command, payload, state) do
    case settle(command, payload["id"], payload["fencing_token"], payload, state) do
      {"OK", state} -> {{:ok, "OK"}, state}
      {["error", message], state} -> {{:error, {:error, message}}, state}
    end
  end

  defp claim_due(asked, payload, state) do
    due = for {id, flow} <- Enum.sort(state.flows), claimable?(flow, asked), do: id

    Enum.map_reduce(Enum.take(due, payload["limit"]), state, fn id, state ->
      flow = state.flows[id]
      from = flow.from || flow.state
      fence = flow.fence + 1
      state = put_in(state.flows[id], %{state: "running", from: from, fence: fence})
      send(state.owner, {:flow, :claimed, id})
      {claim(id, from, fence), state}
    end)
    |> then(fn {jobs, state} -> {{:ok, jobs}, state} end)
  end

  defp limit_refusal(asked, limit) do
    {:error,
     {:error,
      %{
        "code" => "GOVERNANCE_LIMIT_EXCEEDED",
        "limit" => limit,
        "free" => 0,
        "requested" => asked,
        "message" => "Governance credits exhausted for flow-running:email"
      }}}
  end

  defp settle(command, id, fence, payload, state) do
    case state.flows[id] do
      %{state: "running", fence: ^fence, from: from} = flow ->
        send(state.owner, {:flow, command, id})
        next = next(command, from, payload)
        {"OK", put_in(state.flows[id], %{flow | state: next, from: nil, fence: fence + 1})}

      nil ->
        {["error", "ERR flow not found"], state}

      _stale ->
        {["error", "ERR stale flow lease"], state}
    end
  end

  defp next(command, _from, _payload) when command in [:complete, :complete_many],
    do: "completed"

  defp next(:fail, _from, _payload), do: "failed"
  defp next(:transition, _from, payload), do: payload["to_state"]
  defp next(_back, from, _payload), do: from

  defp waiting({:crashed, from}), do: %{state: "running", from: from, fence: 1, expired: true}
  defp waiting(state), do: %{state: state, from: nil, fence: 0}

  defp claimable?(%{expired: true}, _asked), do: true
  defp claimable?(flow, asked), do: flow.state in asked

  defp claim(id, from, fence) do
    %{
      "id" => id,
      "partition_key" => "p",
      "lease_token" => "lease-#{fence}",
      "fencing_token" => fence,
      "state" => "running",
      "run_state" => from,
      "payload" => "payload"
    }
  end
end
