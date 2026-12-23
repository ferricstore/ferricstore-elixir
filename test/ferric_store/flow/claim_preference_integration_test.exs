defmodule FerricStore.Flow.ClaimPreferenceIntegrationTest do
  # Claims that prefer partitions, against a live server. Servers older than
  # ferricstore2 0.2.12 must refuse the option; none may claim without it.
  use ExUnit.Case, async: false

  alias FerricStore.{Error, Flow, Queue}
  alias FerricStore.Flow.PushSubscription
  alias FerricStore.Queue.Worker

  @moduletag :integration
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")

  setup do
    {:ok, client} = FerricStore.start_link(url: @url)
    on_exit(fn -> FerricStore.close(client) end)

    probe = [worker: "w", partition_key: "ANY", prefer_partitions: ["p"]]

    case Flow.claim_due(client, unique("none"), probe) do
      jobs when is_list(jobs) ->
        {:ok, client: client, prefers?: true}

      {:error, %Error{} = error} ->
        assert Exception.message(error) =~ "prefer_partitions"
        {:ok, client: client, prefers?: false}
    end
  end

  test "claims what it prefers first, and the rest oldest first", context do
    if context.prefers? do
      {type, [_a, _b, c, d] = keys} = create(context.client, 100, ~w(a b c d))
      claim = [worker: "w", state: "queued", partition_key: "ANY", prefer_partitions: [d, c]]

      order = Enum.flat_map(keys, fn _claim -> claim_due(context.client, type, claim) end)
      assert taken_from(order, type) == ~w(d c a b)
    end
  end

  test "passes no Flow over for one that fell due a window later", context do
    if context.prefers? do
      for {window, first} <- [{5_000, "old"}, {5_001, "warm"}] do
        {type, [_old, warm] = keys} = create(context.client, 5_000, ~w(old warm))
        claim = [worker: "w", state: "queued", partition_keys: keys]
        prefer = [prefer_partitions: [warm], prefer_window_ms: window]

        assert context.client |> claim_due(type, claim ++ prefer) |> taken_from(type) == [first]
      end
    end
  end

  test "refuses a preference the claim does not take from", context do
    if context.prefers? do
      claim = [worker: "w", partition_keys: ["a"], prefer_partitions: ["b"]]
      assert {:error, %Error{} = error} = Flow.claim_due(context.client, "t", claim)
      assert Exception.message(error) =~ "prefer_partitions"
    end
  end

  test "completes and claims what it prefers", context do
    if context.prefers? do
      {type, [a, _b, c]} = create(context.client, 100, ~w(a b c))
      held = claim_due(context.client, type, worker: "w", state: "queued", partition_key: a)
      claim = [worker: "w", state: "queued", partition_key: "ANY", prefer_partitions: [c]]

      Enum.reduce(~w(c b), held, fn next, held ->
        result = Flow.complete_and_claim(context.client, held, type, claim)
        assert %{completed: completed, claimed: claimed} = result
        assert completed in ["OK", ["OK"]]
        assert taken_from(claimed, type) == [next]
        claimed
      end)
    end
  end

  test "is pushed what it prefers", context do
    if context.prefers? and String.starts_with?(@url, "ferric") do
      {type, [_a, b, c]} = create(context.client, 100, ~w(a b c))
      claim = [worker: "w", state: "queued", partition_key: "ANY", prefer_partitions: [c, b]]

      assert {:ok, subscription} =
               Flow.open_push_subscription(
                 @url,
                 type,
                 [initial_credits: 1, max_batch: 1] ++ claim
               )

      assert {:ok, jobs} = PushSubscription.recv(subscription, 5_000)
      assert taken_from(jobs, type) == ["c"]
      assert :ok = PushSubscription.close(subscription)
    end
  end

  for compact? <- [true, false] do
    test "a worker prefers what it holds now (compact claims: #{compact?})", context do
      if context.prefers? do
        {type, [_a, b, _c, d] = keys} = create(context.client, 100, ~w(a b c d))
        test = self()
        loaded = start_supervised!({Agent, fn -> [d] end})

        handler = fn job ->
          Agent.update(loaded, fn _before -> [b] end)
          send(test, {:handled, job})
          :ok
        end

        prefer = [partition_keys: keys, prefer_partitions: fn -> Agent.get(loaded, & &1) end]

        shape =
          if unquote(compact?), do: [payload: false, include_record: false], else: []

        start_supervised!(
          {Worker,
           queue: Queue.new(context.client, type),
           handler: handler,
           batch_size: 1,
           poll_interval: 5,
           claim_opts: prefer ++ shape}
        )

        handled =
          for _job <- keys do
            assert_receive {:handled, job}, 5_000
            job
          end

        assert taken_from(handled, type) == ~w(d b a c)
      end
    end
  end

  test "a worker that is refused later completes what it finished", context do
    if context.prefers? do
      {type, [key]} = create(context.client, 100, ["a"])
      prefers = start_supervised!({Agent, fn -> [key] end})
      Process.flag(:trap_exit, true)

      {:ok, worker} =
        Worker.start_link(
          queue: Queue.new(context.client, type),
          handler: fn _job -> Agent.update(prefers, fn _before -> ["elsewhere"] end) end,
          claim_opts: [
            payload: false,
            include_record: false,
            partition_key: key,
            prefer_partitions: fn -> Agent.get(prefers, & &1) end
          ]
        )

      assert_receive {:EXIT, ^worker, {:claim_refused, %Error{} = error}}, 5_000
      assert Exception.message(error) =~ "prefer_partitions"

      assert %{"state" => "completed"} =
               Flow.get(context.client, "#{key}-flow", partition_key: key)
    end
  end

  for mode <- [:auto, :pull] do
    test "a worker stops on a server that cannot prefer partitions (#{mode})", context do
      unless context.prefers? do
        Process.flag(:trap_exit, true)

        started =
          Worker.start_link(
            queue: Queue.new(context.client, unique("none")),
            target: @url,
            mode: unquote(mode),
            handler: fn _job -> :ok end,
            claim_opts: [payload: false, include_record: false, prefer_partitions: ["p"]]
          )

        case started do
          {:ok, worker} ->
            assert_receive {:EXIT, ^worker, {:claim_refused, %Error{} = error}}, 5_000
            assert Exception.message(error) =~ "prefer_partitions"

          # Only a worker that would use push is refused as it starts.
          {:error, reason} ->
            assert reason == :claim_preference_unsupported
            assert unquote(to_string(mode)) =~ "auto"
        end
      end
    end
  end

  # One Flow in each partition, each due `apart` milliseconds after the one before.
  defp create(client, apart, names) do
    type = unique("prefer")
    now = System.os_time(:millisecond)

    keys =
      for {name, index} <- Enum.with_index(names) do
        key = "#{type}-#{name}"
        due = now - apart * (length(names) - index)
        opts = [type: type, state: "queued", partition_key: key, run_at_ms: due]
        assert Flow.create(client, "#{key}-flow", opts) in [:ok, "OK"]
        key
      end

    {type, keys}
  end

  defp claim_due(client, type, opts) do
    jobs = Flow.claim_due(client, type, [limit: 1] ++ opts)
    assert is_list(jobs), "the claim returned #{inspect(jobs)}"
    jobs
  end

  defp taken_from(jobs, type),
    do: Enum.map(jobs, &String.replace_prefix(&1["partition_key"], type <> "-", ""))

  defp unique(name), do: "ex-#{name}-#{System.unique_integer([:positive])}-#{System.os_time()}"
end
