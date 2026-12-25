defmodule FerricStore.Flow.ServerClockTest do
  # The server says what time it is: whether a Flow is due and whether a lease
  # has ended is decided there, and the clock of a client may differ from it.
  use ExUnit.Case, async: true

  alias FerricStore.Flow
  alias FerricStore.Flow.Payload
  alias FerricStore.Test.FlowStore

  @lease [lease_token: "lease", fencing_token: 1]

  @payloads [
    create_payload: [type: "email"],
    transition_payload: [from_state: "queued", to_state: "sent"] ++ @lease,
    complete_payload: @lease,
    retry_payload: @lease,
    fail_payload: @lease,
    cancel_payload: @lease,
    signal_payload: [signal: "paid"],
    release_payload: @lease
  ]

  for {function, opts} <- @payloads do
    test "#{function} leaves the time to the server" do
      payload = apply(Payload, unquote(function), ["a", unquote(opts)])
      refute Map.has_key?(payload, "now_ms")
      refute Map.has_key?(payload, "run_at_ms")
    end

    test "#{function} sends the time that it is given" do
      payload = apply(Payload, unquote(function), ["a", [now_ms: 7] ++ unquote(opts)])
      assert payload["now_ms"] == 7
      assert Map.get(payload, "run_at_ms", 7) == 7
    end
  end

  test "a time to run at does not need the present one" do
    for function <- [:create_payload, :transition_payload] do
      payload = apply(Payload, function, ["a", [run_at_ms: 9] ++ @payloads[function]])
      assert payload["run_at_ms"] == 9
      refute Map.has_key?(payload, "now_ms")
    end
  end

  test "release_many leaves the time to the server" do
    {store, client} = FlowStore.start(self(), [{"a", "queued"}])
    jobs = Flow.claim_due(client, "email", worker: "w", state: "queued")
    assert [_job] = jobs
    Flow.release_many(client, jobs)
    assert [payload] = FlowStore.calls(store, :release_many)
    refute Map.has_key?(payload, "now_ms")
  end
end
