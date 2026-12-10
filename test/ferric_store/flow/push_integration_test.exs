defmodule FerricStore.Flow.PushIntegrationTest do
  # Push delivery and FLOW.COMPLETE_AND_CLAIM against a live server. Servers
  # without flow_push_batch_v1 must refuse a subscription with
  # :flow_push_unsupported.
  use ExUnit.Case, async: false

  alias FerricStore.Flow
  alias FerricStore.Flow.PushSubscription

  @moduletag :integration
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")

  setup do
    {:ok, client} = FerricStore.start_link(url: @url)
    on_exit(fn -> FerricStore.close(client) end)

    {:ok,
     client: client, type: "ex-push-" <> Integer.to_string(System.unique_integer([:positive]))}
  end

  test "pushes queued flows within the granted credits", %{client: client, type: type} do
    opened =
      Flow.open_push_subscription(@url, type,
        worker: type <> "-worker",
        state: "queued",
        initial_credits: 3,
        max_batch: 3
      )

    case opened do
      {:error, :flow_push_unsupported} ->
        :ok

      {:ok, subscription} ->
        first_ids = create(client, type, 0..2)
        first = receive_jobs(subscription, 3)
        assert ids(first) == first_ids

        later_ids = create(client, type, 3..4)
        assert {:error, :timeout} = PushSubscription.recv(subscription, 300)

        assert Flow.complete_many(client, first) in [:ok, "OK", [:ok, :ok, :ok]]
        assert :ok = PushSubscription.grant_credits(subscription, 2)
        assert ids(receive_jobs(subscription, 2)) == later_ids
        assert :ok = PushSubscription.close(subscription)
    end
  end

  defp create(client, type, range) do
    for index <- range do
      id = "#{type}-#{index}"
      assert Flow.create(client, id, type: type, state: "queued") in [:ok, "OK"]
      id
    end
    |> Enum.sort()
  end

  defp receive_jobs(subscription, want, jobs \\ [])
  defp receive_jobs(_subscription, want, jobs) when length(jobs) >= want, do: jobs

  defp receive_jobs(subscription, want, jobs) do
    assert {:ok, batch} = PushSubscription.recv(subscription, 5_000)
    receive_jobs(subscription, want, jobs ++ batch)
  end

  defp ids(jobs), do: jobs |> Enum.map(& &1["id"]) |> Enum.sort()
end
