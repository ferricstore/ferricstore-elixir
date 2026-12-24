defmodule FerricStore.DocumentationServerRunTest do
  # Runs the examples of the key-value, event and administration modules against a
  # live FerricStore server and compares the results they show. The Flow examples
  # run in `documentation_flow_run_test.exs`.
  use ExUnit.Case, async: false

  alias FerricStore.Test.ExampleRunner

  @moduletag :integration
  @moduletag :capture_log
  @url System.get_env("FERRICSTORE_TEST_URL", "ferric://127.0.0.1:6388")

  @modules [
    FerricStore,
    FerricStore.AsyncRequest,
    FerricStore.Client,
    FerricStore.Error,
    FerricStore.HTTP.Error,
    FerricStore.PubSub,
    FerricStore.PubSub.Message,
    FerricStore.PubSub.Session,
    FerricStore.SDK,
    FerricStore.SDK.Admin,
    FerricStore.SDK.KV,
    FerricStore.SDK.Management,
    FerricStore.SDK.Native.Client,
    FerricStore.SDK.Native.Topology
  ]

  # Examples that need more than one FerricStore server, with what they need.
  @not_run %{
    "FerricStore.embedded/1" => "a ferricstore2 program",
    "FerricStore.SDK.start_link/1" => "a cluster of two nodes",
    "FerricStore.SDK.Admin.cluster_join/3" => "a cluster of two nodes",
    "FerricStore.SDK.Admin.cluster_leave/3" => "a cluster of two nodes",
    "FerricStore.SDK.Admin.cluster_failover/3" => "a cluster of two nodes",
    "FerricStore.SDK.Admin.cluster_promote/3" => "a cluster of two nodes",
    "FerricStore.SDK.Admin.cluster_demote/3" => "a cluster of two nodes",
    "FerricStore.SDK.Admin.cluster_features_raise/3" => "a server to change for good",
    "FerricStore.SDK.ensure_namespace/4" => "a server with namespace management",
    "FerricStore.SDK.get_namespace/3" => "a server with namespace management",
    "FerricStore.SDK.list_namespaces/2" => "a server with namespace management",
    "FerricStore.SDK.delete_namespace/3" => "a server with namespace management",
    "FerricStore.SDK.set_quota/4" => "a server with quota management",
    "FerricStore.SDK.get_quota/3" => "a server with quota management",
    "FerricStore.SDK.Management.ensure_namespace/4" => "a server with namespace management",
    "FerricStore.SDK.Management.get_namespace/3" => "a server with namespace management",
    "FerricStore.SDK.Management.list_namespaces/2" => "a server with namespace management",
    "FerricStore.SDK.Management.delete_namespace/3" => "a server with namespace management",
    "FerricStore.SDK.Management.set_quota/4" => "a server with quota management",
    "FerricStore.SDK.Management.get_quota/3" => "a server with quota management",
    "FerricStore.SDK.invocation_definition_put/3" => "FerricStore Enterprise",
    "FerricStore.SDK.invocation_definition_get/3" => "FerricStore Enterprise",
    "FerricStore.SDK.invocation_definition_list/2" => "FerricStore Enterprise",
    "FerricStore.SDK.invocation_create/4" => "FerricStore Enterprise",
    "FerricStore.SDK.invocation_get/3" => "FerricStore Enterprise",
    "FerricStore.SDK.invocation_partition_list/3" => "FerricStore Enterprise"
  }

  # Commands that came with FerricStore 0.12.
  @since_0_12 [
    "FerricStore.SDK.Admin.cluster_features/3",
    "FerricStore.PubSub.spublish/4",
    "FerricStore.PubSub.shard_channels/3",
    "FerricStore.PubSub.shard_numsub/3",
    "FerricStore.PubSub.Session.ssubscribe/3",
    "FerricStore.PubSub.Session.sunsubscribe/3"
  ]

  # What has to be there before an example, by function name or `Module.function`.
  # Keys that an example names are deleted first.
  @setup %{
    "get" => ~s|FerricStore.set(client, "session:8f2c", "user-42")|,
    "del" => ~s|FerricStore.mset(client, %{"{cart:42}:items" => "2", "{cart:42}:total" => "9"})|,
    "mget" => ~s|for key <- ["price:mug", "stock:mug"], do: FerricStore.set(client, key, "1")|,
    "cas" => ~s|FerricStore.set(client, "order:1001:status", "paid")|,
    "unlock" =>
      ~s|FerricStore.SDK.lock(client, "lock:nightly-report", "server-1:run-881", 9_000)|,
    "extend" =>
      ~s|FerricStore.SDK.lock(client, "lock:nightly-report", "server-1:run-881", 9_000)|,
    "acl_get_user" => ~s|FerricStore.SDK.acl_set_user(client, "reports", ["on"])|,
    "acl_del_user" => ~s|FerricStore.SDK.acl_set_user(client, "reports", ["on"])|,
    "get_user" => ~s|FerricStore.SDK.acl_set_user(client, "reports", ["on"])|,
    "del_user" => ~s|FerricStore.SDK.acl_set_user(client, "reports", ["on"])|,
    "ferricstore_key_info" => ~s|FerricStore.set(client, "price:mug", "9.90")|,
    "unsubscribe_events" => ~s|FerricStore.SDK.subscribe_events(client, ["FLOW_WAKE"])|,
    "await_event" => ~s|FerricStore.SDK.subscribe_events(client, ["FLOW_WAKE"])|,
    "hget" => ~s|FerricStore.hset(client, "customer:42", "plan", "pro")|,
    "hmget" => ~s|FerricStore.hset(client, "customer:42", "plan", "pro")|,
    "FerricStore.SDK" => ~s|FerricStore.set(client, "session:8f2c", "user-42")|,
    "FerricStore.PubSub.Message" => ~s|{:ok, session} = FerricStore.PubSub.open_session(url)
         FerricStore.PubSub.Session.subscribe(session, "prices")
         FerricStore.PubSub.publish(client, "prices", "mug")|
  }

  @open_session "{:ok, session} = FerricStore.PubSub.open_session(url)"

  setup_all do
    System.put_env("FERRICSTORE_URL", @url)
    {:ok, client} = FerricStore.start_link(url: @url)
    on_exit(fn -> FerricStore.close(client) end)
    {:ok, client: client, unknown: unknown_commands(client)}
  end

  for module <- @modules do
    test "the examples of #{inspect(module)} do what they show", %{
      client: client,
      unknown: unknown
    } do
      problems =
        for {label, codes} <- ExampleRunner.examples(unquote(module)),
            not is_map_key(@not_run, label),
            label not in unknown,
            codes = Enum.map(codes, &at_test_server/1),
            {:error, reason} <- [run(client, label, codes)],
            do: "#{label}: #{reason}"

      assert problems == [], Enum.join(problems, "\n\n")
    end
  end

  test "the examples of the key-value guide do what they show", %{client: client} do
    codes = "docs/key-value.md" |> ExampleRunner.guide() |> Enum.map(&at_test_server/1)
    assert {:ok, _value} = run(client, "docs/key-value.md", codes)
  end

  test "every example that is not run exists" do
    labels = for module <- @modules, {label, _codes} <- ExampleRunner.examples(module), do: label
    assert Map.keys(@not_run) -- labels == []
    assert @since_0_12 -- labels == []
  end

  defp unknown_commands(client) do
    info = FerricStore.command(client, "INFO", ["server"])
    [_line, version] = Regex.run(~r/ferricstore_version:(\S+)/, info)
    if Version.match?(version, ">= 0.12.0"), do: [], else: @since_0_12
  end

  defp at_test_server(code) do
    %URI{port: port} = URI.parse(@url)

    code
    |> String.replace("ferric://127.0.0.1:6388", @url)
    |> String.replace(~s({"127.0.0.1", 6388}), ~s({"127.0.0.1", #{port || 6388}}))
  end

  defp run(client, label, codes) do
    forget_keys(client, codes)

    # Some examples close their client or change its events, so each has its own.
    {:ok, own} = FerricStore.start_link(url: @url)
    result = ExampleRunner.run(codes, setup_code(label), client: own, sdk: own, url: @url)
    :ok = FerricStore.close(own)

    # A server with a user of its own asks every new connection to sign in.
    FerricStore.SDK.acl_del_user(client, "reports")
    result
  end

  defp setup_code("FerricStore.PubSub.Session." <> function)
       when function not in ["start_link/2"],
       do: @open_session

  defp setup_code(label) do
    function = String.replace(label, ~r"/\d+$", "")
    name = function |> String.split(".") |> List.last()
    Map.get(@setup, function) || Map.get(@setup, name, "")
  end

  defp forget_keys(client, codes) do
    keys =
      for code <- codes,
          [_quoted, text] <- Regex.scan(~r/"([^"\s]+)"/, code),
          uniq: true,
          do: text

    if keys != [], do: FerricStore.delete(client, keys, atomicity: :per_shard)
  end
end
