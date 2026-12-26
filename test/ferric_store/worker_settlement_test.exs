defmodule FerricStore.WorkerSettlementTest do
  # What becomes of a job when what ends it cannot be sent, or is refused.
  use ExUnit.Case, async: true

  import ExUnit.CaptureLog

  alias FerricStore.{Queue, Workflow}
  alias FerricStore.Queue.Worker, as: QueueWorker
  alias FerricStore.Test.FlowStore
  alias FerricStore.Workflow.Worker, as: WorkflowWorker

  defmodule PrintingCodec do
    @behaviour FerricStore.Codec

    @impl true
    def encode(value), do: inspect(value)
    @impl true
    def decode(bytes), do: bytes
  end

  @moduletag timeout: 20_000

  @lost ~s(ferricstore: "a" was not settled: ERR stale flow lease)
  @unstorable "what the handler returned cannot be stored: FerricStore.Codec.Raw cannot encode it"

  describe "a result that the codec cannot store fails the job" do
    for outcome <- [
          {:complete, %{sum: 3}},
          {:complete, {:ok, 3}, ttl_ms: 5},
          {:transition, "next", payload: %{sum: 3}}
        ] do
      test "of a workflow worker, for #{inspect(outcome)}" do
        assert %{"error" => @unstorable, "lease_token" => "lease-1"} =
                 workflow_failure(unquote(Macro.escape(outcome)))
      end
    end

    test "with the tokens that the handler gave" do
      tokens = [lease_token: "fresh", fencing_token: 9, partition_key: "p2"]

      assert %{
               "error" => @unstorable,
               "lease_token" => "fresh",
               "fencing_token" => 9,
               "partition_key" => "p2"
             } = workflow_failure({:complete, %{sum: 3}, tokens})
    end

    test "of run_once" do
      {store, client} = FlowStore.start(self(), [{"a", "queued"}])
      assert ["OK"] = Queue.run_once(Queue.new(client, "email"), fn _job -> {:ok, "sent"} end)
      assert FlowStore.flow(store, "a").state == "failed"
      assert [%{"error" => @unstorable}] = FlowStore.calls(store, :fail)
    end
  end

  describe "a reason that the codec cannot store is stored as text" do
    test "of run_once" do
      {store, client} = FlowStore.start(self(), [{"a", "queued"}])
      queue = Queue.new(client, "email")
      assert ["OK"] = Queue.run_once(queue, fn _job -> {:error, {:smtp, 550}} end)
      assert [%{"error" => "{:smtp, 550}"}] = FlowStore.calls(store, :fail)
    end

    test "of a workflow worker that tries again" do
      {store, _worker} = start(:workflow, ~w(a), fn _job -> {:retry, error: {:smtp, 550}} end)
      assert_receive {:flow, :retry, "a"}
      assert [%{"error" => "{:smtp, 550}"} | _more] = FlowStore.calls(store, :retry)
      assert FlowStore.calls(store, :fail) == []
    end

    test "of a workflow worker retry whose payload is also unstorable fails the Flow cleanly" do
      assert %{"error" => @unstorable, "lease_token" => "lease-1"} =
               workflow_failure({:retry, error: {:smtp, 550}, payload: %{not_raw: true}})
    end

    test "of a workflow worker retry with unstorable payload preserves explicit tokens when failing" do
      tokens = [lease_token: "fresh", fencing_token: 9, partition_key: "p2"]

      assert %{
               "error" => @unstorable,
               "lease_token" => "fresh",
               "fencing_token" => 9,
               "partition_key" => "p2"
             } =
               workflow_failure({:retry, [{:error, {:smtp, 550}}, {:payload, %{a: 1}} | tokens]})
    end
  end

  test "a queue worker stores a reason that is text as it is" do
    {store, _worker} = start(:queue, ~w(a), fn _job -> {:error, "mailbox full"} end)
    assert_receive {:flow, :fail, "a"}
    assert [%{"error" => "mailbox full"}] = FlowStore.calls(store, :fail)
  end

  test "a codec that takes them stores results that are no text" do
    {store, client} = FlowStore.start(self(), [{"a", "queued"}])
    queue = Queue.new(client, "email", codec: PrintingCodec)

    assert ["OK"] = Queue.run_once(queue, fn _job -> {:ok, "sent"} end)
    assert FlowStore.flow(store, "a").state == "completed"
  end

  describe "a refusal is logged" do
    test "when a handler's Flow is not its worker's any more" do
      log = refused_log(:workflow, fn _job -> :complete end)
      assert log =~ @lost
    end

    test "for a job among those completed together" do
      log = refused_log(:queue, fn _job -> :ok end)
      assert log =~ @lost
      refute log =~ ~s("b" was not settled)
    end

    test "for a job that fails" do
      log = refused_log(:queue, fn _job -> {:error, :broken} end)
      assert log =~ @lost
    end
  end

  for kind <- [:queue, :workflow] do
    test "a #{kind} worker says once why its claims fail, and goes on asking" do
      log =
        capture_log(fn ->
          {store, client} = FlowStore.start(self(), [])
          FlowStore.refuse(store, :claim_due, {:error, "ERR not today"})
          start_worker(unquote(kind), client, fn _job -> :ok end)
          assert_eventually(fn -> length(FlowStore.calls(store, :claim_due)) > 5 end)
        end)

      assert [_before, _after] = String.split(log, "fail: ERR not today")
    end
  end

  defp workflow_failure(outcome) do
    {store, _worker} = start(:workflow, ~w(a), fn _job -> outcome end)
    assert_eventually(fn -> FlowStore.calls(store, :fail) != [] end)
    store |> FlowStore.calls(:fail) |> hd()
  end

  # The lease of "a" goes to another worker while its handler runs.
  defp refused_log(kind, handler) do
    test = self()

    capture_log(fn ->
      {store, _worker} =
        start(kind, ~w(a b), fn job ->
          send(test, {:started, job["id"], self()})
          receive(do: (:go -> handler.(job)))
        end)

      assert_receive {:started, "a", a}
      FlowStore.steal(store, "a")
      send(a, :go)
      assert_receive {:started, "b", b}
      send(b, :go)
      assert_eventually(fn -> FlowStore.flow(store, "b").state != "running" end)
      Process.sleep(20)
    end)
  end

  defp start(kind, ids, handler) do
    {store, client} = FlowStore.start(self(), Enum.map(ids, &{&1, "queued"}))
    {store, start_worker(kind, client, handler)}
  end

  defp start_worker(:queue, client, handler),
    do: start_worker(QueueWorker, queue: Queue.new(client, "email"), handler: handler)

  defp start_worker(:workflow, client, handler) do
    start_worker(WorkflowWorker,
      workflow: Workflow.new(client, "order"),
      handlers: %{"queued" => handler}
    )
  end

  defp start_worker(module, opts) do
    child = {module, opts ++ [poll_interval: 5, drain_timeout: 0]}
    start_supervised!(Supervisor.child_spec(child, restart: :temporary))
  end

  defp assert_eventually(check, tries \\ 200) do
    cond do
      check.() -> :ok
      tries == 0 -> flunk("not in time")
      true -> Process.sleep(5) && assert_eventually(check, tries - 1)
    end
  end
end
