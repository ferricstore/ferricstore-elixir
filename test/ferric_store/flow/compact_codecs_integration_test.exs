defmodule FerricStore.Flow.CompactCodecsIntegrationTest do
  use ExUnit.Case, async: false

  alias FerricStore.Flow

  @moduletag :integration
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")

  setup do
    {:ok, client} = FerricStore.start_link(url: @url)
    on_exit(fn -> FerricStore.close(client) end)

    suffix = Integer.to_string(System.unique_integer([:positive]))
    {:ok, client: client, partition: "ex-compact-" <> suffix, type: "ex-compact-t-" <> suffix}
  end

  test "round-trips compact create_many, get, value_mget, query, claim_due, and complete_many", %{
    client: client,
    partition: partition,
    type: type
  } do
    # 1-item batch (no payload -> compact path) and 2-item batch with payloads.
    created_one =
      Flow.create_many(
        client,
        ["#{type}-0"],
        partition_key: partition,
        type: type,
        state: "queued",
        independent: true
      )

    assert created_one in [["OK"], ["ok"]]

    created_two =
      Flow.create_many(
        client,
        [%{id: "#{type}-1", payload: "p1"}, %{id: "#{type}-2", payload: "p2"}],
        partition_key: partition,
        type: type,
        state: "queued",
        independent: true
      )

    assert created_two in [["OK", "OK"], ["ok", "ok"]]

    record = Flow.get(client, "#{type}-1", partition_key: partition)
    assert is_map(record)
    assert record["id"] == "#{type}-1"
    assert record["type"] == type
    assert record["state"] == "queued"
    assert is_binary(record["payload_ref"])

    assert ["p1"] = Flow.value_mget(client, [record["payload_ref"]], max_bytes: 1024)

    page =
      eventually(fn ->
        res =
          Flow.query(
            client,
            "FROM runs WHERE partition_key = @p AND type = @t ORDER BY updated_at_ms DESC LIMIT 10 RETURN RECORDS",
            %{"p" => partition, "t" => type}
          )

        if length(res.records) == 3, do: {:ok, res}, else: {:retry, res}
      end)

    assert length(page.records) == 3

    count =
      eventually(fn ->
        res =
          Flow.query(
            client,
            "FROM runs WHERE partition_key = @p AND type = @t RETURN COUNT",
            %{"p" => partition, "t" => type}
          )

        if res.count == 3, do: {:ok, res}, else: {:retry, res}
      end)

    assert count.count == 3

    claimed =
      Flow.claim_due(client, type,
        state: "queued",
        partition_key: partition,
        worker: "#{type}-worker",
        lease_ms: 30_000,
        limit: 3,
        include_attributes: false
      )

    assert length(claimed) == 3

    [first_job | rest_jobs] = claimed

    # 1-item complete_many exercises <<0x81, 1::32>> -> ["OK"], never scalar "OK".
    assert Flow.complete_many(client, [first_job], partition_key: partition, independent: true) in [
             ["OK"],
             ["ok"]
           ]

    assert Flow.complete_many(client, rest_jobs, partition_key: partition, independent: true) in [
             ["OK", "OK"],
             ["ok", "ok"]
           ]
  end

  defp eventually(fun, attempts \\ 200)

  defp eventually(fun, attempts) when attempts > 0 do
    case fun.() do
      {:ok, result} ->
        result

      {:retry, _last} ->
        Process.sleep(50)
        eventually(fun, attempts - 1)
    end
  end

  defp eventually(fun, 0) do
    case fun.() do
      {:ok, result} -> result
      {:retry, last} -> last
    end
  end
end
