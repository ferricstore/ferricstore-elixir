defmodule FerricStore.Flow.ForkIntegrationTest do
  # FLOW.FORK against a live server; skipped on servers without it (< 0.12.25).
  use ExUnit.Case, async: false

  alias FerricStore.Flow
  alias FerricStore.Flow.Fork

  @moduletag :integration
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")

  setup do
    {:ok, client} = FerricStore.start_link(url: @url)
    on_exit(fn -> FerricStore.close(client) end)
    {:ok, client: client, suffix: Integer.to_string(System.unique_integer([:positive]))}
  end

  # A server with FLOW.FORK reads an unknown group as an empty one.
  defp fork_supported?(client, suffix) do
    match?({:ok, %{arms: arms}} when arms == %{}, Fork.get(client, "probe-" <> suffix))
  end

  test "forks a run into an arm only fork claims see", %{client: client, suffix: suffix} do
    if fork_supported?(client, suffix) do
      type = "ex-fork-" <> suffix
      id = "page-" <> suffix
      group = "bench-" <> suffix

      assert Flow.create(client, id, type: type, state: "lettering", payload: "request-v1") in [
               :ok,
               "OK"
             ]

      [{event, _fields} | _] = history_events(client, id)

      assert {:ok, fork} =
               Fork.fork(client, id, to_event: event, group: group, arm: "b", count: 2)

      assert fork.type == type <> "#fork:" <> group <> ":b"
      assert length(fork.ids) == 2

      # A live claim of the type takes the source, still due, and never a fork.
      assert [live] =
               Flow.claim_due(client, type,
                 worker: "live",
                 state: "lettering",
                 limit: 10,
                 include_record: true
               )

      assert live["id"] == id

      claimed =
        Flow.claim_due(client, type,
          worker: "bench",
          state: "lettering",
          fork_group: group,
          fork_arm: "b",
          limit: 10,
          include_record: true
        )

      assert length(claimed) == 2

      assert {:ok, %{arms: %{"b" => %{counts: %{"running" => 2}}}}} = Fork.get(client, group)
      assert {:ok, %{cancelled: cancelled}} = Fork.cancel(client, group)
      assert Enum.sort(cancelled) == Enum.sort(fork.ids)
    end
  end

  defp history_events(client, id) do
    case Flow.history(client, id, count: 10) do
      {:ok, events} -> events
      events when is_list(events) -> events
    end
    |> Enum.map(fn
      {event, fields} -> {event, fields}
      %{"event_id" => event} = fields -> {event, fields}
      %{event_id: event} = fields -> {event, fields}
      [event, fields] -> {event, fields}
    end)
  end
end
